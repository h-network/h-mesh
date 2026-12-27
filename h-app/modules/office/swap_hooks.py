"""The actual-state half of a live tmux <-> headless port swap (see `lib.port_switch`).

`switch_port` decides WHEN each step runs and under which locks; this module does the steps that need the
tmux session, the CLI transcripts and the memory stores:

* tmux -> headless: read the pane's transcript once, index every exchange not yet rolled over into the
  agent's private vector memory, and seed the newest ones into ChatMemory's ``office`` context so the first
  headless turn already sees them as history.
* headless -> tmux: index the hot turns of every active context into private vector memory, then (once the
  reconciler has opened the window) queue one handoff message in the same shape a session rollover sends.

Every step is best effort: a missing indexer, an unreadable transcript or an absent window is logged and
the swap goes on, because the hot tier already keeps what the new port needs.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable

from core.envelope import build as build_envelope, encode as encode_envelope
from core.keys import prefix
from core.logging import log_record
from core.queues import admit_ingress
from lib.chat_memory import HOT_KEEP_COUNT, TTL_SECONDS_MAX, ChatMemory
from lib.paths import get_agent_workdir
from lib.port_memory import enqueue_exchange_memory
from lib.port_switch import SwitchHooks
from lib.vector_memory import MemoryClient
from modules.tmux import context_monitor as cm
from modules.tmux.ops import list_windows
from services.memory_indexer import default_run_dir

OFFICE_CONTEXT = cm.OFFICE_CONTEXT
SWAP_SOURCE = "port-swap"
WINDOW_POLL_SECONDS = 0.25


def _warn(agent: str, reason: str) -> None:
    try:
        log_record("office", "warning", destination=agent, reason=reason)
    except Exception:
        pass


def _setting(r, pod: str, tenant: str, agent: str, resource: str) -> str | None:
    return cm._text(r.get(prefix(pod, tenant, agent=agent, resource=resource))) or None


def _seed_id(*parts: str) -> str:
    """A deterministic 32-hex id: a rerun of the same swap commits and indexes nothing twice."""
    digest = hashlib.sha256("\x00".join(parts).encode("utf-8", "surrogatepass")).hexdigest()
    return digest[:32]


def _exchange_sides(exchange: dict) -> tuple[str, str]:
    sides = {"user": "", "assistant": ""}
    for pair in exchange.get("pairs") or ():
        if isinstance(pair, dict) and pair.get("role") in sides and isinstance(pair.get("content"), str):
            sides[pair["role"]] = pair["content"]
    return sides["user"], sides["assistant"]


def _session_id(r, pod: str, tenant: str, agent: str, *, cli: str, cwd: str, profile, session_name, socket) -> str | None:
    """The pane's live session: a fresh probe if the pane resolves, else the monitor's last reading."""
    pane = cm.resolve_unique_agent_pane(session_name, agent, socket=socket)
    if pane is not None:
        reading = cm.probe_session_context(cli, cwd, account=None if cli == "agy" else profile, pid=pane[1])
        if reading is not None:
            return reading["session_id"]
    stored = cm.read_agent_context(r, pod, tenant, agent)
    return stored["session_id"] if stored else None


def flush_tmux_hot_tail(
    r, pod: str, tenant: str, agent: str, *, session_name: str, socket: str | None,
    memory_client: MemoryClient | None = None,
) -> dict:
    """tmux -> headless: archive the pane's exchanges and seed the newest into the ``office`` context.

    Returns ``{"exchanges", "indexed", "seeded"}`` for the log; never raises.
    """
    result = {"exchanges": 0, "indexed": False, "seeded": 0}
    try:
        cli = _setting(r, pod, tenant, agent, "launch")
        if cli not in cm.SUPPORTED_CLIS:
            return result
        profile = _setting(r, pod, tenant, agent, "profile")
        cwd = get_agent_workdir(agent)
        session_id = _session_id(
            r, pod, tenant, agent, cli=cli, cwd=cwd, profile=profile, session_name=session_name, socket=socket,
        )
        if session_id is None:
            return result
        exchanges = cm.extract_session_exchanges(cli, cwd, session_id, profile=profile)
        result["exchanges"] = len(exchanges)
        if not exchanges:
            return result
        if _setting(r, pod, tenant, agent, cm.ROLLED_SESSION_RESOURCE) == session_id:
            result["indexed"] = True  # a rollover already archived this session
        else:
            client = memory_client or MemoryClient.from_run_dir(default_run_dir(tenant))
            ok, detail = cm._index_exchanges(
                client, agent=agent, session_id=session_id, cli=cli, exchanges=exchanges, context=OFFICE_CONTEXT,
            )
            result["indexed"] = ok
            if not ok:
                _warn(agent, f"port swap: indexing the pane transcript failed ({detail}); the hot tail is still seeded")
        memory = ChatMemory(r, pod, tenant, agent, ttl_seconds_max=TTL_SECONDS_MAX)
        for exchange in exchanges[-(HOT_KEEP_COUNT // 2):]:
            user, assistant = _exchange_sides(exchange)
            if not user and not assistant:
                continue
            try:
                committed = memory.commit_exchange(
                    OFFICE_CONTEXT, user, assistant, stream_id=_seed_id(session_id, exchange["source_id"]),
                    ttl_seconds=TTL_SECONDS_MAX, hot_keep_count=HOT_KEEP_COUNT,
                    # the id the archive indexed this exchange under, so the way back never indexes it twice
                    source_id=exchange["source_id"],
                )
            except Exception as exc:
                _warn(agent, f"port swap: seeding the office context failed: {type(exc).__name__}")
                break
            result["seeded"] += 1 if committed else 0
    except Exception as exc:
        _warn(agent, f"port swap: tmux hot-tail flush failed: {type(exc).__name__}")
    return result


def flush_headless_hot_tail(r, pod: str, tenant: str, agent: str) -> dict:
    """headless -> tmux: queue every complete hot exchange of every live context for private-memory indexing.

    Idempotent. A hot exchange is indexed under the ``source_id`` stored on its turns (a pane archive's, or the
    ``s<stream_id>`` a port indexed it under), so one already in the index is a no-op; only a turn written before
    that was stored falls back to an id derived from its text, both timestamps and its rank among identical
    exchanges (so identical legacy twins stay distinct and a repeated flush is idempotent).
    Returns ``{"queued"}``; never raises.
    """
    result = {"queued": 0}
    try:
        cli = _setting(r, pod, tenant, agent, "launch")
        memory = ChatMemory(r, pod, tenant, agent, ttl_seconds_max=TTL_SECONDS_MAX)
        for context in memory.list_chat_ids():
            pending = None
            pending_id = None
            pending_ts = None
            seen: dict[tuple, int] = {}  # identical legacy exchanges of this context, to tell same-second twins apart
            for turn in memory.read_turns(context):
                content = turn.get("content")
                turn_id = turn.get("source_id")
                turn_id = turn_id if isinstance(turn_id, str) and turn_id else None
                if not isinstance(content, str):
                    pending = pending_id = pending_ts = None
                elif turn.get("role") == "user":
                    pending, pending_id, pending_ts = content, turn_id, turn.get("ts")
                elif turn.get("role") == "assistant" and pending is not None:
                    # both halves carry the id of their exchange; disagreeing (or absent) ids are a legacy turn
                    source_id = turn_id if turn_id == pending_id else None
                    legacy = (pending, content, str(pending_ts), str(turn.get("ts")))
                    occurrence = seen[legacy] = seen.get(legacy, -1) + 1
                    if enqueue_exchange_memory(
                        r, pod, tenant, agent, context=context,
                        # a legacy turn has no stored id: derive a stable one from what distinguishes the exchange
                        # (text, both timestamps, and its rank among identical ones) so twins stay distinct and a
                        # repeated flush derives the same ids
                        stream_id=_seed_id(context, *legacy, str(occurrence)),
                        source_id=source_id, user_text=pending, assistant_text=content, cli=cli, source=SWAP_SOURCE,
                    ):
                        result["queued"] += 1
                    pending = pending_id = pending_ts = None
                else:
                    pending = pending_id = pending_ts = None
    except Exception as exc:
        _warn(agent, f"port swap: headless hot-tail flush failed: {type(exc).__name__}")
    return result


def admit_handoff(r, pod: str, tenant: str, agent: str) -> bool:
    """headless -> tmux: queue the compact handoff message (open ticket, recent notes, how to recall)."""
    text = cm._build_handoff_message(r, pod=pod, tenant=tenant, agent=agent, session_id="headless")
    envelope = build_envelope(
        kind="Message", source="watchdog", destination=agent, payload={"text": text}, pod=pod, tenant=tenant,
    )
    admitted, _, _ = admit_ingress(
        r, pod=pod, tenant=tenant, destinations=[agent], raw=encode_envelope(envelope), limit=cm._parse_ingress_max(),
    )
    return bool(admitted)


def wait_for_window(
    agent: str, timeout: float, *, session_name: str, socket: str | None,
    sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic,
) -> bool:
    """True once the tmux reconciler has opened `agent`'s window, False after `timeout` seconds."""
    deadline = clock() + timeout
    while True:
        try:
            if agent in list_windows(session_name, socket=socket):
                return True
        except Exception:
            pass
        if clock() >= deadline:
            return False
        sleep(WINDOW_POLL_SECONDS)


def build_hooks(
    r, pod: str, tenant: str, *, session_name: str, socket: str | None,
    kill_window: Callable[[str], object], kick_agent: Callable[[str], object],
) -> SwitchHooks:
    return SwitchHooks(
        flush_tmux=lambda agent: flush_tmux_hot_tail(r, pod, tenant, agent, session_name=session_name, socket=socket),
        flush_headless=lambda agent: flush_headless_hot_tail(r, pod, tenant, agent),
        kill_window=kill_window,
        await_window=lambda agent, timeout: wait_for_window(agent, timeout, session_name=session_name, socket=socket),
        hand_off=lambda agent: admit_handoff(r, pod, tenant, agent),
        kick_agent=kick_agent,
    )
