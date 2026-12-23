"""Best-effort publisher for low-volume presence transitions onto the office events stream."""

from __future__ import annotations

import json

from core.keys import prefix

PRESENCE_EVENTS_MAXLEN = 1000
EVENTS_RESOURCE = "events"


def decode_presence_state(raw: object) -> str | None:
    """Decode a stored presence state value cleanly; invalid UTF-8 or empty -> None."""
    if raw is None:
        return None
    if isinstance(raw, bytes):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    else:
        text = str(raw)
    return text or None


def publish_presence_transition(
    r,
    *,
    pod: str,
    tenant: str,
    agent: str,
    state: str,
    previous_state: str | None,
    since: str,
    last_activity: str,
    ts: str,
) -> bool:
    """Emit one ``event: presence`` record onto the office ``events`` stream on state change.

    Strictly transition-only: steady-state heartbeats (``state == previous_state``)
    do not write to Redis and return ``False``.

    Advisory / best-effort: any exception during stream publication is caught so
    watchdog polling and headless/openshell delivery are never disrupted.
    """
    prev = decode_presence_state(previous_state)
    if not isinstance(state, str) or not state or state == prev:
        return False
    payload = {
        "event": "presence",
        "agent": agent,
        "state": state,
        "previous_state": prev,
        "since": since,
        "last_activity": last_activity,
        "ts": ts,
    }
    try:
        r.xadd(
            prefix(pod, tenant, resource=EVENTS_RESOURCE),
            {"data": json.dumps(payload, separators=(",", ":"))},
            maxlen=PRESENCE_EVENTS_MAXLEN,
            approximate=True,
        )
        return True
    except Exception:
        return False


def publish_switching(r, *, pod: str, tenant: str, agent: str, switching: dict | None, ts: str) -> bool:
    """Emit one ``event: presence`` frame carrying ``switching`` (the in-flight port swap, or ``None`` at its end).

    Same frame shape as a presence transition, with ``state`` / ``previous_state`` read from the agent's
    presence hash (no transition happened) and an extra ``"switching"`` key. Best effort, like
    :func:`publish_presence_transition`: a failed publish never disturbs the swap.
    """
    try:
        raw = r.hgetall(prefix(pod, tenant, agent, "presence")) or {}

        def field(name: str) -> str:
            value = decode_presence_state(raw.get(name.encode(), raw.get(name)))
            return value or ""

        state = field("state")
        state = state if state in ("working", "idle", "unknown") else "unknown"
        payload = {
            "event": "presence",
            "agent": agent,
            "state": state,
            "previous_state": state,
            "since": field("since"),
            "last_activity": field("last_activity"),
            "ts": ts,
            "switching": switching,
        }
        r.xadd(
            prefix(pod, tenant, resource=EVENTS_RESOURCE),
            {"data": json.dumps(payload, separators=(",", ":"))},
            maxlen=PRESENCE_EVENTS_MAXLEN,
            approximate=True,
        )
        return True
    except Exception:
        return False
