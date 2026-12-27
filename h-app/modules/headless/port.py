"""Headless port: one ``h-agent run`` process per delivered Message.

For agents whose ``port_type`` is ``headless``. Nothing persistent stays on
the other end -- no pane, no sandbox -- so the opener runs the vendor CLI
through ``h-agent run`` (contract pinned in ``lib/h_agent_contract.py``) and
sends the reply itself, the same reply-inside-the-opener shape
``modules/openshell/port.py`` uses.

Memory is h-mesh's, not h-agent's and not the vendor's: a ``Message`` whose
payload names a ``context`` gets that context's recent turns from
``lib/chat_memory.py`` handed to ``h-agent run --input-format json`` as
structured history, and the raw ``(text, response)`` exchange is committed
back with ``ChatMemory.commit_exchange`` (deduplicated by ``stream_id``) only
after a ``completed`` run. A ``Message`` with no ``context`` is a genuine
one-off: plain-text stdin, no memory read, no memory write. The port never
passes ``--session`` and never resumes a vendor session.

Any envelope kind other than ``Message``/``AddTicket``/``Attachment``/``ListContexts``
is dead-lettered by ``core.channels``' own unknown-kind handling.
"""

from __future__ import annotations

import json
import os
import select
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

import redis

from core.channels import DeadLetter, receive, send
from core.dispatch import delivery_lock
from core.keys import prefix, validate_segment
from core.logging import configure_logging, log_record
from core.registry import members
from lib.attachment_schema import validate_attachment_payload
from lib.board_interaction import add_ticket
from lib.chat_memory import HOT_KEEP_COUNT as CHAT_MEMORY_HOT_KEEP_COUNT
from lib.chat_memory import TTL_SECONDS_MAX as CHAT_MEMORY_TTL_SECONDS
from lib.chat_memory import ChatMemory
from lib.git_identity import git_identity_env, restore_unmanaged_git_config_system
from lib.h_agent_contract import (
    STREAM_LINE_MAX_BYTES,
    HeadlessResult,
    StreamAccumulator,
    build_headless_command,
    build_json_stdin,
    live_event,
    parse_json_result,
    safe_error,
)
from lib.paths import build_pane_path, ensure_workdir_ownership, get_agent_workdir
from lib.port_memory import (
    enqueue_exchange_memory,
    exchange_source_id,
    maybe_rollover_hot_memory,
    recall_for_turn,
    with_recalled_context,
)
from lib.presence_events import decode_presence_state, publish_presence_transition
from lib.provider_config import ProviderConfigError, env_key, resolve_provider
from lib.profile_env import (
    agent_account_conflict_vars,
    effective_xdg_config_home,
    resolve_claude_profile_env,
    unrelated_cli_env_vars,
)
from lib.reply_correlation import record_delivered
from lib.reply_policy import reply_fields, should_auto_reply
from lib.run_control import cancel_key
from modules.tmux.ops import write_agent_guide

MODULE = "headless"

# Raw per-run usage rows kept per agent (newest first); `office usage` reads
# them. Bounded by count, not age, like every other capped list here.
USAGE_RESOURCE = "headless.usage"
USAGE_MAX_ENTRIES = 500

# A hung vendor CLI must not hold the delivery lock forever.
RUN_TIMEOUT_SECONDS = 3600

# Live run events: a bounded stream per agent and one office-wide stream that
# also carries message and alert events (see modules/api/server.py /events/stream).
RUNS_STREAM_RESOURCE = "runs.stream"
EVENTS_RESOURCE = "events"
EVENTS_MAXLEN = 1000
# `POST /agents/{agent}/runs/{id}/cancel` sets the marker `lib.run_control.cancel_key` names.
CANCEL_POLL_SECONDS = 0.5
KILL_GRACE_SECONDS = 5.0
STDERR_KEEP_BYTES = 65536


def _text(raw) -> str | None:
    return raw.decode() if isinstance(raw, bytes) else raw


def _agent_setting(r, pod: str, tenant: str, agent: str, resource: str) -> str | None:
    return _text(r.get(prefix(pod, tenant, agent=agent, resource=resource)))


def _agent_provider(r, pod: str, tenant: str, agent: str) -> dict | None:
    """The agent's local model provider, or None for the vendor's.

    The NAME lives per agent in Redis; the address lives outside it, resolved
    on every call by ``lib.provider_config`` so ``provider-add`` / ``provider-rm``
    take effect without a restart. A named provider that resolves to nothing
    is refused before spawning, unlike the reconciler's old fall-through: an
    agent that believes it is local must never silently bill and talk to the
    vendor.
    """
    name = (_agent_setting(r, pod, tenant, agent, "provider") or "").strip()
    if not name:
        return None
    try:
        provider = resolve_provider(tenant, name)
    except ProviderConfigError as exc:
        raise DeadLetter(f"provider '{name}' cannot be resolved: {exc}") from None
    if provider is None:
        raise DeadLetter(f"provider '{name}' has no {env_key(name)}_URL")
    return provider


def _turn_env(turn: dict | None) -> dict[str, str]:
    """H_MESH_TURN_* for the delivered envelope; each variable only when its field is valid."""
    out: dict[str, str] = {}
    if not isinstance(turn, dict):
        return out
    for field, name in (("ttl", "H_MESH_TURN_TTL"), ("hops", "H_MESH_TURN_HOPS")):
        value = turn.get(field)
        if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 999:
            out[name] = str(value)
    correlation_id = turn.get("correlation_id")
    if isinstance(correlation_id, str) and len(correlation_id) == 32 and set(correlation_id) <= set("0123456789abcdef"):
        out["H_MESH_TURN_CORRELATION_ID"] = correlation_id
    return out


def _build_env(
    r, pod: str, tenant: str, agent: str, profile: str | None, provider: dict | None,
    venv_bin: str | None = None,
    cli: str | None = None,
    turn: dict | None = None,
) -> dict[str, str]:
    """Subprocess environment; this process's own ``os.environ`` is never touched.

    The port is started by the switch/daemons from a minimal environment, so
    the child's PATH is rebuilt (venv bin, user bin dirs, the caller's own
    entries, system dirs) rather than inherited as-is: ``h-agent`` and
    ``h-mesh-agent`` must resolve without any shell startup file. POD/TENANT
    and AGENT_NAME address the child's own office commands at this exact
    agent, and OFFICE_TOOLS names the command it should use to reach the
    office (an explicit caller value that is not blank wins). `turn` is the delivered envelope: its remaining
    `ttl`/`hops` and `correlation_id` are exported as H_MESH_TURN_TTL / _HOPS / _CORRELATION_ID so an explicit
    send made inside the turn can continue the same bounded chain instead of starting a fresh one.
    """
    env = dict(os.environ)
    env["PATH"] = build_pane_path(venv_bin=venv_bin)
    env["OFFICE_TOOLS"] = (os.environ.get("OFFICE_TOOLS") or "").strip() or "h-mesh-agent"
    env["POD"] = pod
    env["TENANT"] = tenant
    env["AGENT_NAME"] = agent
    env.pop("AGENT_ACCOUNT", None)
    for name in ("H_MESH_TURN_TTL", "H_MESH_TURN_HOPS", "H_MESH_TURN_CORRELATION_ID"):
        env.pop(name, None)
    env.update(_turn_env(turn))
    profile_env = resolve_claude_profile_env(
        profile, cli=cli, has_local_provider=bool(provider), environ=os.environ,
    )
    if "AGENT_ACCOUNT" in profile_env:
        for conflict_var in agent_account_conflict_vars(cli):
            env.pop(conflict_var, None)
        env["XDG_CONFIG_HOME"] = str(effective_xdg_config_home(environ=os.environ))
    else:
        for unrelated_var in unrelated_cli_env_vars(cli):
            if unrelated_var not in profile_env:
                env.pop(unrelated_var, None)
    if cli in ("codex", "grok", "agy"):
        for tok_var in [k for k in env if k.startswith("CLAUDE_OAUTH_TOKEN_")]:
            env.pop(tok_var, None)
    env.update(profile_env)
    if provider:
        env["AGENT_PROVIDER_URL"] = provider["url"]
        if provider.get("token"):
            env["AGENT_PROVIDER_TOKEN"] = provider["token"]
        if provider.get("model"):
            env["AGENT_PROVIDER_MODEL"] = provider["model"]
            if provider.get("small_model"):
                env["AGENT_PROVIDER_SMALL_MODEL"] = provider["small_model"]
    skip = _agent_setting(r, pod, tenant, agent, "skip-permissions")
    if skip is not None:
        env["AGENT_SKIP_PERMISSIONS"] = "1" if skip == "1" else "0"
    # ⚠ "" (published, unrestricted) differs from absent (h-agent's limited
    # default): only a configured key sets the variable.
    tools = _agent_setting(r, pod, tenant, agent, "claude-tools")
    if tools is not None:
        env["AGENT_CLAUDE_TOOLS"] = tools
    try:
        env.update(git_identity_env(tenant, agent, base_env=env))
    except OSError as exc:
        log_record(
            MODULE,
            "git_identity_config_failed",
            destination=agent,
            reason=str(exc),
        )
        scrub, restored = restore_unmanaged_git_config_system(env)
        if scrub:
            if restored is None:
                env.pop("GIT_CONFIG_SYSTEM", None)
            else:
                env["GIT_CONFIG_SYSTEM"] = restored
    return env


def _agent_cwd(r, pod: str, tenant: str, agent: str) -> tuple[str, bool]:
    """The workspace and whether the operator chose it, from ONE read of ``cwd``.

    A workspace that cannot be prepared (for instance a non-directory path or
    permission error) is a provable pre-effect failure and dead-letters cleanly.
    """
    custom = _agent_setting(r, pod, tenant, agent, "cwd") or None
    workdir = get_agent_workdir(agent, custom)
    try:
        os.makedirs(workdir, exist_ok=True)
        if not os.path.isdir(workdir):
            raise NotADirectoryError(f"workspace is not a directory: {workdir!r}")
    except OSError as exc:
        raise DeadLetter(f"workspace unavailable: {exc}") from exc
    ensure_workdir_ownership(workdir)
    return workdir, custom is not None


def _seed_guide(
    r, pod: str, tenant: str, agent: str, cwd: str, custom: bool, profile: str | None, cli: str,
) -> None:
    """Write the headless AGENTS.md into the agent's workspace; never fails a delivery.

    A custom ``--cwd`` is the operator's own project: ``write_agent_guide(managed=False)``
    leaves any AGENTS.md or CLAUDE.md there that h-mesh did not generate.
    """
    try:
        lead = _text(r.get(prefix(pod, tenant, resource="lead"))) or None
        try:
            enrolled = {m.decode() if isinstance(m, bytes) else m for m in members(r, pod=pod, tenant=tenant)}
        except Exception:
            enrolled = None
        write_agent_guide(
            cwd, agent, tenant, lead=lead, profile=profile, cli=cli,
            enrolled_entrances=enrolled, port_type="headless", managed=not custom,
        )
    except Exception as exc:
        log_record(MODULE, "warning", destination=agent, reason=f"guide seeding failed: {exc}")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _set_presence(r, pod: str, tenant: str, agent: str, state: str) -> None:
    """Best-effort live presence: ``working`` while a run is in flight, else ``idle``."""
    now = _now_iso()
    key = prefix(pod, tenant, agent=agent, resource="presence")
    previous_state: str | None = None
    previous_known = False
    try:
        previous_state = decode_presence_state(r.hget(key, "state"))
        previous_known = True
    except Exception as exc:  # read failure must not block updating presence hash
        log_record(MODULE, "warning", destination=agent, reason=f"presence read failed: {type(exc).__name__}")
    try:
        r.hset(key, mapping={"state": state, "since": now, "last_activity": now})
    except Exception as exc:  # presence is advisory; it must never fail a delivery
        log_record(MODULE, "warning", destination=agent, reason=f"presence write failed: {type(exc).__name__}")
        return
    if previous_known:
        publish_presence_transition(
            r,
            pod=pod,
            tenant=tenant,
            agent=agent,
            state=state,
            previous_state=previous_state,
            since=now,
            last_activity=now,
            ts=now,
        )


class _RunEvents:
    """Publishes a run's privacy-reduced events, best effort, to both live streams.

    Non-terminal events go out as they arrive. The terminal one is HELD: a
    ``run.completed`` line can still turn out wrong (non-zero exit, a result that
    does not validate, a timeout, a cancel), so ``finish`` publishes exactly one
    terminal event, built from the final ``HeadlessResult``.
    """

    TERMINAL = ("run.completed", "run.failed", "run.cancelled")

    def __init__(self, r, pod: str, tenant: str, agent: str, *, stream_id, correlation_id, context):
        self.r, self.agent = r, agent
        self.runs_key = prefix(pod, tenant, agent=agent, resource=RUNS_STREAM_RESOURCE)
        self.events_key = prefix(pod, tenant, resource=EVENTS_RESOURCE)
        self.base = {"agent": agent, "stream_id": stream_id, "correlation_id": correlation_id, "context": context}
        self.last_sequence = 0
        self.run_id: str | None = None
        self.provider: str | None = None
        self.held: dict | None = None
        self.finished = False

    def publish(self, event: dict) -> None:
        """`event` is already `live_event`-reduced."""
        self.last_sequence = max(self.last_sequence, event.get("sequence", 0))
        self.run_id = self.run_id or event.get("run_id")
        self.provider = self.provider or event.get("provider")
        if event.get("type") in self.TERMINAL:
            self.held = event
            return
        self._send(event)

    def _send(self, event: dict) -> None:
        record = {"ts": _now_iso(), **self.base, **event}
        try:
            pipe = self.r.pipeline(transaction=False)
            pipe.xadd(self.runs_key, {"event": json.dumps(record, separators=(",", ":"))},
                      maxlen=EVENTS_MAXLEN, approximate=True)
            pipe.xadd(self.events_key, {"data": json.dumps({"event": "run", **record}, separators=(",", ":"))},
                      maxlen=EVENTS_MAXLEN, approximate=True)
            pipe.execute()
        except Exception as exc:
            log_record(MODULE, "warning", destination=self.agent, reason=f"run event publish failed: {type(exc).__name__}")

    def finish(self, result: HeadlessResult) -> None:
        """Publish the one terminal event that matches the final outcome."""
        if self.finished:
            return
        self.finished = True
        if result.ok:
            kind = "run.completed"
        elif result.status == "cancelled":
            kind = "run.cancelled"
        else:
            kind = "run.failed"
        held = self.held or {}
        event = {
            "run_id": result.run_id or self.run_id or "unknown",
            "provider": result.provider or self.provider or "h-mesh",
            "sequence": held.get("sequence", self.last_sequence + 1),
            "type": kind, "status": kind.split(".", 1)[1],
        }
        duration = result.duration_ms
        if isinstance(duration, int) and not isinstance(duration, bool) and duration >= 0:
            event["duration_ms"] = duration
        if isinstance(result.usage, dict):
            event["usage"] = result.usage
        if kind == "run.failed":
            # result.error was already reduced to typed, bounded fields by lib.h_agent_contract.safe_error.
            event["error"] = safe_error(result.error) or {"code": "run_failed"}
        self._send(event)


def _leader_exited(proc: subprocess.Popen) -> bool:
    """Whether the h-agent leader has exited, WITHOUT reaping it.

    Left as a zombie its pid stays ours, so the group kill that follows cannot
    hit an unrelated process that reused the number.
    """
    try:
        return os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None
    except ChildProcessError:
        return True


def _signal_leader(proc: subprocess.Popen, sig: int) -> None:
    """Signal h-agent itself: it stops the vendor (which runs in a separate session) and reports."""
    try:
        os.kill(proc.pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def _kill_group(proc: subprocess.Popen) -> None:
    """SIGKILL everything left in h-agent's process group (and the leader)."""
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def _drive_h_agent(proc: subprocess.Popen, pending: bytes, cli: str, on_event, cancelled):
    """Feed stdin and read the stream until the leader is done; returns (outcome, accumulator, stderr bytes).

    Everything that can fail after the spawn lives here, under the caller's
    cleanup guard.
    """
    out_fd, err_fd, in_fd = proc.stdout.fileno(), proc.stderr.fileno(), proc.stdin.fileno()
    for fd in (out_fd, err_fd, in_fd):
        os.set_blocking(fd, False)
    out_open = err_open = True
    stderr_parts: list[bytes] = []
    stderr_kept = 0
    acc = StreamAccumulator(expected_provider=cli)
    outcome = None  # "timeout" | "cancelled"
    buf = b""
    skipping = False
    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
    term_deadline = None
    # The caller already checked ``cancelled`` immediately before ``Popen``,
    # so start the periodic poll window from now.
    last_cancel_check = time.monotonic()

    def close_stdin() -> None:
        nonlocal pending
        pending = b""
        try:
            proc.stdin.close()
        except OSError:
            pass

    def handle(line: bytes) -> None:
        event = acc.feed(line)
        if event is not None and on_event is not None:
            try:
                on_event(event)
            except Exception as exc:  # live view is advisory
                log_record(MODULE, "warning", reason=f"run event handler failed: {type(exc).__name__}")

    def check_cancel() -> bool:
        if cancelled is None:
            return False
        try:
            return bool(cancelled(acc.run_id))
        except Exception:
            return False

    def read_stdout() -> None:
        nonlocal buf, skipping, out_open
        try:
            chunk = os.read(out_fd, 65536)
        except BlockingIOError:
            return
        except OSError:
            out_open = False
            return
        if not chunk:
            out_open = False
            return
        buf += chunk
        while True:
            newline = buf.find(b"\n")
            if newline < 0:
                break
            line, buf = buf[:newline], buf[newline + 1:]
            if skipping:
                skipping = False  # the tail of an oversized line
            else:
                handle(line)
        if len(buf) > STREAM_LINE_MAX_BYTES:
            buf, skipping = b"", True

    def read_stderr() -> None:
        nonlocal err_open, stderr_kept
        try:
            chunk = os.read(err_fd, 65536)
        except BlockingIOError:
            return
        except OSError:
            err_open = False
            return
        if not chunk:
            err_open = False
            return
        if stderr_kept < STDERR_KEEP_BYTES:  # always drained, only a bounded part is kept
            stderr_parts.append(chunk[: STDERR_KEEP_BYTES - stderr_kept])
            stderr_kept += len(chunk)

    def drain_now() -> None:
        """Read whatever is already buffered, never waiting on a pipe a descendant holds."""
        for _ in range(64):
            ready, _, _ = select.select([fd for fd, open_ in ((out_fd, out_open), (err_fd, err_open)) if open_], [], [], 0)
            if not ready:
                return
            if out_fd in ready:
                read_stdout()
            if err_fd in ready:
                read_stderr()

    if True:
        while True:
            now = time.monotonic()
            if outcome is None:
                if now >= deadline:
                    outcome, term_deadline = "timeout", now + KILL_GRACE_SECONDS
                    _signal_leader(proc, signal.SIGTERM)
                elif cancelled is not None and now - last_cancel_check >= CANCEL_POLL_SECONDS:
                    last_cancel_check = now
                    if check_cancel():
                        outcome, term_deadline = "cancelled", now + KILL_GRACE_SECONDS
                        _signal_leader(proc, signal.SIGTERM)
            elif now >= term_deadline:
                break  # the grace is over: whatever is left is killed below
            if _leader_exited(proc):
                drain_now()
                break
            rlist = [fd for fd, open_ in ((out_fd, out_open), (err_fd, err_open)) if open_]
            wlist = [in_fd] if pending else []
            ready_r, ready_w, _ = select.select(rlist, wlist, [], 0.2)
            if out_fd in ready_r:
                read_stdout()
            if err_fd in ready_r:
                read_stderr()
            if in_fd in ready_w:
                try:
                    sent = os.write(in_fd, pending[:65536])
                    pending = pending[sent:]
                    if not pending:
                        close_stdin()
                except BlockingIOError:
                    pass
                except OSError:  # the child closed its stdin
                    close_stdin()
        if buf and not skipping:
            handle(buf)
        if outcome is None and check_cancel():
            outcome = "cancelled"  # a marker that arrived between polls still wins
    return outcome, acc, b"".join(stderr_parts)


def _encode_stdin(stdin: str) -> bytes:
    """The prompt as UTF-8 bytes. A message may carry a JSON-escaped lone surrogate that
    cannot be encoded: refuse it before anything is spawned (a clean, pre-effect dead letter)."""
    try:
        return stdin.encode("utf-8")
    except UnicodeEncodeError:
        raise DeadLetter("message text is not valid Unicode and cannot be sent to h-agent") from None


def _run_h_agent(
    command: list[str], stdin: str, env: dict[str, str], cwd: str, cli: str,
    *, on_event=None, cancelled=None,
) -> HeadlessResult:
    """Spawn ``h-agent run --stream`` in its own process group; the outcome is always a HeadlessResult.

    One ``select`` loop drives raw nonblocking stdin/stdout/stderr, so no thread
    can be left holding a pipe a descendant keeps open. Each accepted event goes
    to ``on_event``. ``cancelled(run_id)`` is polled while output is read and
    once more before a completion is accepted. On cancel or timeout h-agent gets
    ``SIGTERM`` (it stops the vendor and can still report ``run.cancelled`` with
    usage), the output keeps draining for ``KILL_GRACE_SECONDS``, then the whole
    group is killed. The group is also swept on every normal exit so no
    descendant outlives the run.
    """
    pending = _encode_stdin(stdin)  # before the spawn: nothing to clean up if it fails
    if cancelled is not None:
        try:
            pre_cancelled = bool(cancelled(None))
        except Exception:
            pre_cancelled = False
        if pre_cancelled:
            return HeadlessResult(
                returncode=0, status="cancelled", run_id=None, provider=cli,
                error={"code": "cancelled", "message": "cancelled by request"}, stderr="",
            )
    try:
        proc = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=env, cwd=cwd, start_new_session=True, bufsize=0,
        )
    except FileNotFoundError as exc:
        # Nothing was spawned: provably no effect.
        raise DeadLetter(f"h-agent not found: {exc}") from exc

    try:
        outcome, acc, stderr_bytes = _drive_h_agent(proc, pending, cli, on_event, cancelled)
    finally:
        # Every exit path: sweep the group so no descendant outlives the run, reap, close.
        _kill_group(proc)
        try:
            proc.wait(timeout=KILL_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            _kill_group(proc)
        for pipe in (proc.stdin, proc.stdout, proc.stderr):
            try:
                pipe.close()
            except OSError:
                pass

    stderr = stderr_bytes.decode("utf-8", "replace")
    returncode = proc.returncode if proc.returncode is not None else 1
    if outcome == "timeout":
        return acc.keep_reported(parse_json_result("", 124, "timed out"))
    if outcome == "cancelled":
        return acc.keep_reported(HeadlessResult(
            returncode=returncode, status="cancelled", run_id=acc.run_id, provider=acc.provider,
            error={"code": "cancelled", "message": "cancelled by request"}, stderr=stderr,
        ))
    return acc.finalize(returncode, stderr)


def _record_usage(r, pod: str, tenant: str, agent: str, cli: str, stream_id, result: HeadlessResult) -> None:
    """Append the run's raw, unmodified usage to a bounded per-agent list.

    Recorded on every outcome that reports usage; nothing is translated,
    zero-filled or priced. Best effort -- a Redis fault here must not
    reclassify a delivery whose run already happened.
    """
    if result.usage is None:
        return
    row = {
        "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "agent": agent,
        "cli": cli,
        "stream_id": stream_id,
        "run_id": result.run_id,
        "provider": result.provider,
        "model": result.model,
        "requested_model": result.requested_model,
        "duration_ms": result.duration_ms,
        "status": result.status,
        "usage": result.usage,
        "usage_is_incomplete": result.usage_is_incomplete,
    }
    key = prefix(pod, tenant, agent=agent, resource=USAGE_RESOURCE)
    try:
        pipe = r.pipeline(transaction=True)
        pipe.lpush(key, json.dumps(row, separators=(",", ":")))
        pipe.ltrim(key, 0, USAGE_MAX_ENTRIES - 1)
        pipe.execute()
    except redis.RedisError as exc:
        log_record(MODULE, "headless_usage_record_failed", stream_id=stream_id, reason=type(exc).__name__)


# The rolling context a message that names none is bound to: the agent's one continuing "office" conversation
# (hot turns, pre-turn vector recall, rollover), as opposed to a client's own explicit `payload.context`, which
# stays a separate ChatMemory context. Kept equal to modules/openshell/port.py's (a test pins that).
DEFAULT_CONTEXT = "office"
# Fire-and-forget: the watchdog's escalations run a turn like any other message but are never answered, because
# `watchdog` is not an enrolled mailbox (a reply to it would only dead-letter).
WATCHDOG_SOURCE = "watchdog"


def _usable_stream_id(stream_id) -> bool:
    """A stream_id ChatMemory can dedup an exchange on (what an explicit context also needs)."""
    try:
        if not isinstance(stream_id, str) or not stream_id or "." in stream_id:
            return False
        validate_segment(f"s{stream_id}")
    except KeyError:
        return False
    return True


def _valid_context(payload) -> str | None:
    raw_context = payload.get("context") if isinstance(payload, dict) else None
    if raw_context is None:
        return None
    try:
        if not isinstance(raw_context, str) or not raw_context or "." in raw_context:
            raise KeyError(raw_context)
        validate_segment(f"c{raw_context}")
    except KeyError:
        raise DeadLetter(f"invalid context: {raw_context!r}")
    return raw_context


def _prepare_run_config(
    r, pod: str, tenant: str, agent: str, *, has_context: bool
) -> tuple[str, str | None, dict | None, list[str]]:
    """Resolve agent CLI/profile/provider/command pre-effect (DeadLetter on config errors)."""
    cli = _agent_setting(r, pod, tenant, agent, "launch") or "claude"
    profile = _agent_setting(r, pod, tenant, agent, "profile")
    model = _agent_setting(r, pod, tenant, agent, "model") or None
    effort = _agent_setting(r, pod, tenant, agent, "effort") or None
    provider = _agent_provider(r, pod, tenant, agent)
    try:
        command = build_headless_command(
            cli, input_json=has_context, model=model, effort=effort, provider=provider,
            stream=True,
        )
    except ValueError as exc:
        raise DeadLetter(str(exc)) from exc
    return cli, profile, provider, command


def _is_cancelled(r, pod: str, tenant: str, agent: str, *idents) -> bool:
    for ident in idents:
        if not isinstance(ident, str) or not ident:
            continue
        try:
            key = cancel_key(pod, tenant, agent, ident)
        except ValueError:
            continue
        try:
            if r.exists(key):
                return True
        except Exception:
            continue
    return False


def _abort_if_pre_cancelled(
    r,
    pod: str,
    tenant: str,
    agent: str,
    *,
    stream_id: str | None,
    correlation_id: str | None,
    source: str,
    cli: str,
    context: str | None = None,
) -> None:
    """If ``stream_id`` is already marked cancelled, emit one ``run.cancelled`` and DeadLetter pre-effect."""
    if not _is_cancelled(r, pod, tenant, agent, stream_id):
        return
    result = HeadlessResult(
        returncode=0,
        status="cancelled",
        run_id=None,
        provider=cli,
        error={"code": "cancelled", "message": "cancelled by request"},
    )
    events = _RunEvents(
        r, pod, tenant, agent,
        stream_id=stream_id, correlation_id=correlation_id, context=context,
    )
    events.finish(result)
    log_record(
        MODULE, "headless_run_finished", stream_id=stream_id, correlation_id=correlation_id,
        source=source, destination=agent, evidence=result.status,
        reason="exit=0 run_id=None error=cancelled",
    )
    raise DeadLetter("h-agent run cancelled by request; no reply was produced")


def _run_headless_turn(
    r,
    pod: str,
    tenant: str,
    agent: str,
    *,
    source: str,
    stream_id: str | None,
    correlation_id: str | None,
    prompt: str,
    cli: str,
    profile: str | None,
    provider: dict | None,
    command: list[str],
    context: str | None = None,
    raw_text: str | None = None,
    cwd_info: tuple[str, bool] | None = None,
    envelope: dict | None = None,
) -> None:
    """Execute one ``h-agent run --stream`` turn with events, presence, cancel, usage, memory, and reply."""
    memory = None
    if context is not None:
        memory = ChatMemory(r, pod, tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS)
        hot_turns = memory.read_turns(context)
        # Older exchanges of this (agent, context) that the hot buffer no longer holds, as ONE quoted
        # untrusted block in front of the prompt (never as history, never stored: `raw_text` is committed).
        _, recalled = recall_for_turn(
            raw_text if raw_text is not None else prompt, agent=agent, context=context, hot_turns=hot_turns, tenant=tenant,
        )
        stdin = build_json_stdin(with_recalled_context(prompt, recalled), hot_turns)
    else:
        stdin = prompt

    env = _build_env(r, pod, tenant, agent, profile, provider, cli=cli, turn=envelope)
    cwd, custom_cwd = cwd_info if cwd_info is not None else _agent_cwd(r, pod, tenant, agent)
    _seed_guide(r, pod, tenant, agent, cwd, custom_cwd, profile, cli)

    log_record(
        MODULE, "headless_run_started", stream_id=stream_id, correlation_id=correlation_id,
        source=source, destination=agent, evidence=cli,
    )
    events = _RunEvents(r, pod, tenant, agent, stream_id=stream_id, correlation_id=correlation_id, context=context)

    def cancel_requested(run_id) -> bool:
        return _is_cancelled(r, pod, tenant, agent, stream_id, run_id)

    _set_presence(r, pod, tenant, agent, "working")
    try:
        result = _run_h_agent(
            command, stdin, env, cwd, cli,
            on_event=lambda event: events.publish(live_event(event)), cancelled=cancel_requested,
        )
        events.finish(result)
    finally:
        _set_presence(r, pod, tenant, agent, "idle")
    _record_usage(r, pod, tenant, agent, cli, stream_id, result)
    log_record(
        MODULE, "headless_run_finished", stream_id=stream_id, correlation_id=correlation_id,
        source=source, destination=agent, evidence=result.status,
        reason=f"exit={result.returncode} run_id={result.run_id}"
        + (f" error={result.error.get('code')}" if result.error else ""),
    )
    if result.status == "cancelled":
        raise DeadLetter("h-agent run cancelled by request; no reply was produced")
    if not result.ok:
        code = (result.error or {}).get("code", "run_failed")
        raise DeadLetter(f"h-agent run did not complete: status={result.status} exit={result.returncode} code={code}")

    if memory is not None and raw_text is not None:
        committed = memory.commit_exchange(
            context, raw_text, result.response,
            stream_id=stream_id,
            ttl_seconds=CHAT_MEMORY_TTL_SECONDS,
            hot_keep_count=CHAT_MEMORY_HOT_KEEP_COUNT,
            source_id=exchange_source_id(stream_id),
        )
        # Only a NEW exchange is indexed (a replayed stream_id wrote nothing, so its reply is not the one in
        # ChatMemory). Best effort: index it, and only once it is queued may the opt-in rollover trim.
        if committed is True and enqueue_exchange_memory(
            r, pod, tenant, agent, context=context, stream_id=stream_id, user_text=raw_text,
            assistant_text=result.response, cli=cli, source=MODULE,
        ):
            maybe_rollover_hot_memory(memory, context, result)

    # Only after a completed run: an in_reply_to claim must not validate for
    # a delivery whose model call never finished.
    if stream_id:
        record_delivered(r, pod=pod, tenant=tenant, agent=agent, stream_id=stream_id, source=source)
    if not result.response.strip():
        return
    if source == WATCHDOG_SOURCE:
        log_record(
            MODULE, "watchdog_alert_handled", stream_id=stream_id, correlation_id=correlation_id,
            source=source, destination=agent, reason="no reply is sent to the watchdog",
        )
        return
    envelope = envelope if isinstance(envelope, dict) else {}
    reply, reason = should_auto_reply(r, pod=pod, tenant=tenant, envelope=envelope, source=source)
    if not reply:
        log_record(
            MODULE, "auto_reply_suppressed", stream_id=stream_id, correlation_id=correlation_id,
            source=source, destination=agent, reason=reason,
        )
        return
    # The answer continues the delivered flow: same correlation_id, and the remaining ttl/hops of the
    # switch-stamped header (not a fresh 16/0), so a chain of answers shares one bounded budget.
    send(
        r, pod=pod, tenant=tenant, source=agent, destination=source,
        payload={"text": result.response}, kind="Message",
        module=MODULE, **reply_fields(envelope, stream_id),
    )


def _deliver_message(r, pod: str, tenant: str, agent: str, envelope: dict) -> None:
    source = envelope.get("l2", {}).get("source", "unknown")
    payload = envelope.get("payload", {})
    text = payload.get("text", "") if isinstance(payload, dict) else str(payload)
    if not text:
        raise DeadLetter("empty message text")
    # Everything below up to the spawn is provably pre-effect: a clean
    # DeadLetter, not an unresolved delivery.
    context = _valid_context(payload)
    stream_id = envelope.get("stream_id")
    correlation_id = envelope.get("correlation_id")
    if context is None and _usable_stream_id(stream_id):
        # No context named: the rolling "office" conversation (needs the stream_id its dedup is keyed on).
        context = DEFAULT_CONTEXT
    if context is not None and not stream_id:
        raise DeadLetter("remembered message has no stream_id")

    cli, profile, provider, command = _prepare_run_config(
        r, pod, tenant, agent, has_context=context is not None
    )
    _abort_if_pre_cancelled(
        r, pod, tenant, agent,
        stream_id=stream_id, correlation_id=correlation_id,
        source=source, cli=cli, context=context,
    )
    prompt = f"[from {source}] {text}"
    _run_headless_turn(
        r, pod, tenant, agent,
        source=source, stream_id=stream_id, correlation_id=correlation_id,
        prompt=prompt, cli=cli, profile=profile, provider=provider, command=command,
        context=context, raw_text=text, envelope=envelope,
    )


def _deliver_list_contexts(r, pod: str, tenant: str, agent: str, envelope: dict) -> None:
    """Reply with the contexts `agent` currently has live memory for."""
    source = envelope.get("l2", {}).get("source", "unknown")
    stream_id = envelope.get("stream_id")
    memory = ChatMemory(r, pod, tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS)
    # Provenance for the reply's in_reply_to: without it the api port strips
    # the correlation from a reply to an api client.
    if stream_id:
        record_delivered(r, pod=pod, tenant=tenant, agent=agent, stream_id=stream_id, source=source)
    send(
        r, pod=pod, tenant=tenant, source=agent, destination=source,
        payload={"contexts": memory.list_chat_ids()}, kind="Message",
        correlation_id=stream_id, module=MODULE, in_reply_to=stream_id,
    )


def _valid_attachment_stream_id(envelope: dict) -> str:
    if not isinstance(envelope, dict):
        raise DeadLetter("envelope must be a dict")
    l2 = envelope.get("l2")
    stream_id = envelope.get("stream_id") or (l2.get("stream_id") if isinstance(l2, dict) else None)
    if not stream_id or not isinstance(stream_id, str):
        raise DeadLetter("missing stream_id for attachment delivery")
    try:
        stream_bytes = stream_id.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise DeadLetter(f"invalid stream_id for attachment delivery: {exc}") from exc
    if (
        not (1 <= len(stream_bytes) <= 255)
        or stream_id in (".", "..")
        or "/" in stream_id
        or "\\" in stream_id
        or any(ord(c) < 32 or ord(c) == 127 for c in stream_id)
    ):
        raise DeadLetter("invalid stream_id for attachment delivery")
    return stream_id


def _open_sub_dir_nofollow(parent_fd: int, name: str) -> int:
    try:
        os.mkdir(name, 0o755, dir_fd=parent_fd)
    except FileExistsError:
        pass
    return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)


def _write_attachment_file(cwd: str, stream_id: str, filename: str, data: bytes) -> str:
    """Write attachment bytes safely into ``<cwd>/attachments/<stream_id>/<filename>``.

    Traverses subdirectories with ``O_DIRECTORY | O_NOFOLLOW``, writes to an
    exclusive temp file created with ``O_CREAT | O_EXCL | O_NOFOLLOW``, fsyncs,
    and publishes via ``os.link`` so symlinks are never followed and neither an
    existing file nor an existing symlink is ever clobbered.
    """
    cwd_fd = attachments_fd = target_dir_fd = -1
    created_tmp_name: str | None = None
    try:
        cwd_fd = os.open(cwd, os.O_RDONLY | os.O_DIRECTORY)
        attachments_fd = _open_sub_dir_nofollow(cwd_fd, "attachments")
        target_dir_fd = _open_sub_dir_nofollow(attachments_fd, stream_id)
        candidate_tmp = f".tmp.{os.urandom(8).hex()}"
        file_fd = os.open(
            candidate_tmp,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o644,
            dir_fd=target_dir_fd,
        )
        created_tmp_name = candidate_tmp
        try:
            handle = os.fdopen(file_fd, "wb")
        except BaseException:
            os.close(file_fd)
            raise
        with handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.link(
            created_tmp_name,
            filename,
            src_dir_fd=target_dir_fd,
            dst_dir_fd=target_dir_fd,
        )
        try:
            os.fsync(target_dir_fd)
        except OSError:
            pass
    except FileExistsError as exc:
        what = filename if created_tmp_name is not None else "temp file"
        raise DeadLetter(f"attachment target already exists: {what!r}") from exc
    except OSError as exc:
        raise DeadLetter(f"attachment file write failed: {exc}") from exc
    finally:
        if created_tmp_name is not None and target_dir_fd >= 0:
            try:
                os.unlink(created_tmp_name, dir_fd=target_dir_fd)
            except OSError:
                pass
        for fd in (target_dir_fd, attachments_fd, cwd_fd):
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
    target_dir = os.path.join(cwd, "attachments", stream_id)
    ensure_workdir_ownership(target_dir)
    return os.path.join(target_dir, filename)


def _deliver_attachment(r, pod: str, tenant: str, agent: str, envelope: dict) -> None:
    """Validate, store, and deliver an Attachment notice through ``h-agent run --stream``."""
    stream_id = _valid_attachment_stream_id(envelope)
    validated = validate_attachment_payload(envelope.get("payload"))
    context = _valid_context(envelope.get("payload"))
    cli, profile, provider, command = _prepare_run_config(
        r, pod, tenant, agent, has_context=context is not None
    )

    l2 = envelope.get("l2") if isinstance(envelope.get("l2"), dict) else {}
    source = l2.get("source", "unknown")
    correlation_id = envelope.get("correlation_id") or l2.get("correlation_id")

    _abort_if_pre_cancelled(
        r, pod, tenant, agent,
        stream_id=stream_id, correlation_id=correlation_id,
        source=source, cli=cli, context=context,
    )

    cwd, custom_cwd = _agent_cwd(r, pod, tenant, agent)
    final_path = _write_attachment_file(cwd, stream_id, validated.filename, validated.data)

    try:
        log_record(
            MODULE,
            "headless_attachment_saved",
            stream_id=stream_id,
            correlation_id=correlation_id,
            source=source,
            destination=agent,
            byte_count=len(validated.data),
            evidence=validated.mime_type,
            reason=f"path={final_path}",
        )
    except Exception:
        pass

    notice = (
        f"[attachment from {source}] saved to {final_path} "
        f"({validated.mime_type}, {len(validated.data)} bytes)"
    )
    if validated.caption:
        notice += f"\n[attachment caption] {validated.caption}"

    _run_headless_turn(
        r, pod, tenant, agent,
        source=source, stream_id=stream_id, correlation_id=correlation_id,
        prompt=notice, cli=cli, profile=profile, provider=provider, command=command,
        context=context, raw_text=notice, cwd_info=(cwd, custom_cwd), envelope=envelope,
    )


def deliver_headless(
    r, pod: str, tenant: str, agent: str, timeout: int = 0, blocking: bool = False, **kwargs
) -> None:
    """Drain one agent's ingress, handling Message, AddTicket, Attachment, and ListContexts."""
    openers = {
        "Message": lambda env: _deliver_message(r, pod, tenant, agent, env),
        "AddTicket": lambda env: add_ticket(
            r=r, pod=pod, tenant=tenant, agent=agent, envelope=env
        ),
        "Attachment": lambda env: _deliver_attachment(r, pod, tenant, agent, env),
        "ListContexts": lambda env: _deliver_list_contexts(r, pod, tenant, agent, env),
    }
    receive(
        r, pod=pod, tenant=tenant, agent=agent, openers=openers,
        timeout=timeout, blocking=blocking, module=MODULE,
    )


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    args = sys.argv[1:] if argv is None else argv
    if not args:
        print("usage: python -m modules.headless.port <agent>", file=sys.stderr)
        sys.exit(1)
    agent = args[0]
    pod = os.environ["POD"]
    tenant = os.environ["TENANT"]
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")

    r = redis.Redis.from_url(redis_url)
    with delivery_lock(r, pod=pod, tenant=tenant, agent=agent):
        if r.get(prefix(pod, tenant, agent=agent, resource="paused")):
            return
        deliver_headless(r, pod=pod, tenant=tenant, agent=agent)


if __name__ == "__main__":
    main()
