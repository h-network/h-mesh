"""Live tmux <-> headless port swap: the in-flight marker, its outcome record and the atomic flip.

`lib.agentlifecycle.lifecycle.switch_port` drives the swap; this module holds the pieces every caller shares.

* ``<pod>:<tenant>:<agent>:switching`` -- ``{"from", "to", "since", "stream_id"}`` while a swap is in
  flight (TTL :data:`MARKER_TTL_SECONDS`, a safety net for a host that died mid-swap). The REST API reads
  it (`GET /agents`, `GET /agents/{agent}`) and refuses a racing Pause/Resume/Stop/SwitchPort with 409.
* ``<pod>:<tenant>:switch-port.o<stream_id>`` -- the terminal outcome of one SwitchPort envelope, so
  `GET /deliveries/{stream_id}` can name WHY it failed (:data:`FAILURE_REASONS`). Kept 24 h.
* One Lua script flips the registry row and every key that belongs to only one port type, atomically.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone

from core.keys import prefix

PORT_TYPES = ("tmux", "headless")
EFFORTS = ("low", "medium", "high")
FAILURE_REASONS = ("drain_timeout", "invalid_state", "host_error")

MARKER_RESOURCE = "switching"
MARKER_TTL_SECONDS = 300
OUTCOME_TTL_SECONDS = 86_400

DRAIN_TIMEOUT_VAR = "SWITCH_PORT_DRAIN_TIMEOUT_S"
DEFAULT_DRAIN_TIMEOUT_S = 60.0
MAX_DRAIN_TIMEOUT_S = MARKER_TTL_SECONDS / 2
WINDOW_TIMEOUT_VAR = "SWITCH_PORT_WINDOW_TIMEOUT_S"
DEFAULT_WINDOW_TIMEOUT_S = 30.0

_STREAM_ID = re.compile(r"[0-9a-f]{32}")

# Deleted by a tmux -> headless flip: the tmux-only state of the agent. `resume` is set (not deleted) by a
# headless -> tmux flip. Everything else -- incarnation, board, workspace, private memory, lead -- is untouched.
_FLIP_LUA = """
-- port swap flip v1
-- KEYS: 1 registry, 2 marker, 3 model, 4 effort, 5 context, 6 tmux.fresh-session, 7 tmux.rolled-session, 8 resume
-- ARGV: 1 agent, 2 from, 3 to, 4 marker json, 5 model, 6 effort
-- HGET type-checks the registry before the first write; DEL and SET accept a key of any type.
if redis.call('GET', KEYS[2]) ~= ARGV[4] then
    return 'marker_lost'
end
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then
    return 'type_changed'
end
if ARGV[3] == 'headless' then
    redis.call('DEL', KEYS[5], KEYS[6], KEYS[7])
    if ARGV[5] ~= '' then redis.call('SET', KEYS[3], ARGV[5]) else redis.call('DEL', KEYS[3]) end
    if ARGV[6] ~= '' then redis.call('SET', KEYS[4], ARGV[6]) else redis.call('DEL', KEYS[4]) end
else
    redis.call('DEL', KEYS[3], KEYS[4])
    redis.call('SET', KEYS[8], '0')
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 'ok'
"""

_PUBLISH_MARKER_LUA = """
-- port swap marker v1
-- KEYS: 1 registry, 2 marker. ARGV: 1 agent, 2 from, 3 marker json, 4 ttl seconds.
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then
    return 'type_changed'
end
if redis.call('EXISTS', KEYS[2]) == 1 then
    return 'in_progress'
end
redis.call('SET', KEYS[2], ARGV[3], 'EX', tonumber(ARGV[4]))
return 'ok'
"""

_CLEAR_MARKER_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class SwitchPortError(ValueError):
    """A SwitchPort envelope that did not complete: `reason` is one of :data:`FAILURE_REASONS`."""

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else reason)


@dataclass(frozen=True)
class SwitchRequest:
    agent: str
    port_type: str
    model: str | None
    effort: str | None


@dataclass
class SwitchHooks:
    """The actual-state actions of a swap, supplied by the port that owns the tmux session.

    A failing hook is logged and never fails the swap: a flush runs before the flip but the hot tier already
    keeps what the new port reads, and the rest run after it, when the swap is committed.
    """

    flush_tmux: Callable[[str], object] = lambda agent: None
    flush_headless: Callable[[str], object] = lambda agent: None
    kill_window: Callable[[str], object] = lambda agent: None
    await_window: Callable[[str, float], bool] = lambda agent, timeout: True
    hand_off: Callable[[str], object] = lambda agent: None
    kick_agent: Callable[[str], object] = lambda agent: None


def _positive_seconds(raw: str | None, default: float) -> float:
    try:
        value = float(raw) if raw is not None else default
    except (TypeError, ValueError):
        return default
    return value if value > 0 and value == value and value != float("inf") else default


def drain_timeout_s(environ: Mapping[str, str] | None = None) -> float:
    """How long a swap waits for the agent's active turn: ``SWITCH_PORT_DRAIN_TIMEOUT_S``, default 60 s.

    Capped at half the marker's TTL: the marker and the swap's own pause must outlive the wait."""
    value = _positive_seconds((environ if environ is not None else os.environ).get(DRAIN_TIMEOUT_VAR), DEFAULT_DRAIN_TIMEOUT_S)
    return min(value, MAX_DRAIN_TIMEOUT_S)


def window_timeout_s(environ: Mapping[str, str] | None = None) -> float:
    """How long a headless -> tmux swap waits for the reconciler's new window: default 30 s."""
    return _positive_seconds((environ if environ is not None else os.environ).get(WINDOW_TIMEOUT_VAR), DEFAULT_WINDOW_TIMEOUT_S)


def marker_key(pod: str, tenant: str, agent: str) -> str:
    return prefix(pod, tenant, agent=agent, resource=MARKER_RESOURCE)


def outcome_key(pod: str, tenant: str, stream_id: str) -> str:
    # The "o" prefix keeps an all-digit id a valid resource segment.
    return prefix(pod, tenant, resource=f"switch-port.o{stream_id}")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def is_stream_id(value: object) -> bool:
    return isinstance(value, str) and _STREAM_ID.fullmatch(value) is not None


def _single_line(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip()) and not any(ord(c) < 32 or ord(c) == 127 for c in value)


def parse_request(payload: object) -> SwitchRequest:
    """Validate a SwitchPort payload. Raises :class:`SwitchPortError` (``invalid_state``) before any mutation.

    `model` and `effort` apply to ``headless`` only; omitted or null means "clear it" (the provider default),
    never "keep the previous value".
    """
    if not isinstance(payload, dict):
        raise SwitchPortError("invalid_state", "payload must be an object")
    unknown = sorted(set(payload) - {"agent", "port_type", "model", "effort"})
    if unknown:
        raise SwitchPortError("invalid_state", f"unknown payload key {unknown[0]!r}")
    agent = payload.get("agent")
    try:
        prefix("check", "check", agent=agent, resource="launch")
    except KeyError:
        raise SwitchPortError("invalid_state", "payload.agent must be an agent name") from None
    target = payload.get("port_type")
    if target not in PORT_TYPES:
        raise SwitchPortError("invalid_state", f"payload.port_type must be one of: {', '.join(PORT_TYPES)}")
    model, effort = payload.get("model"), payload.get("effort")
    if model is not None and not _single_line(model):
        raise SwitchPortError("invalid_state", "payload.model must be a non-empty single-line string or null")
    if effort is not None and effort not in EFFORTS:
        raise SwitchPortError("invalid_state", f"payload.effort must be one of: {', '.join(EFFORTS)} or null")
    if target == "tmux" and (model is not None or effort is not None):
        raise SwitchPortError("invalid_state", "model and effort only apply to port_type 'headless'")
    return SwitchRequest(agent=agent, port_type=target, model=model, effort=effort)


def _text(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return value if isinstance(value, str) else None


def parse_marker(raw: object) -> dict | None:
    """The marker as ``{"from", "to", "since", "stream_id"}``, or None for anything missing or corrupt."""
    text = _text(raw)
    if not text:
        return None
    try:
        data = json.loads(text)
    except (ValueError, RecursionError):
        return None
    if not isinstance(data, dict) or set(data) != {"from", "to", "since", "stream_id"}:
        return None
    if data["from"] not in PORT_TYPES or data["to"] not in PORT_TYPES or data["from"] == data["to"]:
        return None
    since, stream_id = data["since"], data["stream_id"]
    if not isinstance(since, str) or not since or len(since) > 40 or not is_stream_id(stream_id):
        return None
    return {"from": data["from"], "to": data["to"], "since": since, "stream_id": stream_id}


def read_marker(r, pod: str, tenant: str, agent: str) -> dict | None:
    """The agent's in-flight swap, or None. Fail-closed: a corrupt value or a Redis error reads None."""
    try:
        return parse_marker(r.get(marker_key(pod, tenant, agent)))
    except Exception:
        return None


def marker_present(r, pod: str, tenant: str, agent: str) -> bool:
    """True while a swap marker exists, even a corrupt one: a mutation must not race an unreadable swap."""
    try:
        count = r.exists(marker_key(pod, tenant, agent))
    except Exception:
        return False
    return isinstance(count, int) and count > 0


def marker_json(from_type: str, to_type: str, stream_id: str, since: str | None = None) -> str:
    return json.dumps(
        {"from": from_type, "to": to_type, "since": since or now_iso(), "stream_id": stream_id},
        separators=(",", ":"),
    )


def publish_marker(r, *, pod: str, tenant: str, agent: str, from_type: str, marker: str) -> str:
    """Atomically publish the marker: ``ok``, ``in_progress`` (one exists) or ``type_changed``."""
    return _text(r.eval(
        _PUBLISH_MARKER_LUA, 2, prefix(pod, tenant, resource="registry"), marker_key(pod, tenant, agent),
        agent, from_type, marker, str(MARKER_TTL_SECONDS),
    )) or ""


def clear_marker(r, *, pod: str, tenant: str, agent: str, marker: str) -> None:
    """Delete the marker only if it is still this swap's own."""
    r.eval(_CLEAR_MARKER_LUA, 1, marker_key(pod, tenant, agent), marker)


def flip_registry(
    r, *, pod: str, tenant: str, agent: str, from_type: str, to_type: str, marker: str,
    model: str | None, effort: str | None,
) -> str:
    """The atomic flip: ``ok``, ``type_changed`` or ``marker_lost``. Nothing is written unless it is ``ok``."""
    return _text(r.eval(
        _FLIP_LUA, 8,
        prefix(pod, tenant, resource="registry"),
        marker_key(pod, tenant, agent),
        prefix(pod, tenant, agent=agent, resource="model"),
        prefix(pod, tenant, agent=agent, resource="effort"),
        prefix(pod, tenant, agent=agent, resource="context"),
        prefix(pod, tenant, agent=agent, resource="tmux.fresh-session"),
        prefix(pod, tenant, agent=agent, resource="tmux.rolled-session"),
        prefix(pod, tenant, agent=agent, resource="resume"),
        agent, from_type, to_type, marker, model or "", effort or "",
    )) or ""


def record_outcome(r, *, pod: str, tenant: str, stream_id: str, state: str, reason: str | None, detail: str = "") -> None:
    """Keep the terminal outcome of one SwitchPort envelope for `GET /deliveries/{stream_id}`."""
    record = {"state": state, "reason": reason}
    if detail:
        record["detail"] = detail[:300]
    r.set(outcome_key(pod, tenant, stream_id), json.dumps(record, separators=(",", ":")), ex=OUTCOME_TTL_SECONDS)


def read_outcome(r, pod: str, tenant: str, stream_id: str) -> dict | None:
    """``{"state": "delivered"|"failed", "reason": str|None}`` of a SwitchPort, or None. Never raises."""
    try:
        text = _text(r.get(outcome_key(pod, tenant, stream_id)))
        data = json.loads(text) if text else None
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    state, reason = data.get("state"), data.get("reason")
    if state == "delivered" and reason is None:
        return {"state": "delivered", "reason": None}
    if state == "failed" and reason in FAILURE_REASONS:
        return {"state": "failed", "reason": reason}
    return None
