"""Should a headless/openshell port send its stdout back to the sender?

Both ports answer every delivered Message by sending the turn's stdout back to whoever sent it. Between two
such agents that is a loop: each answer is itself a Message that wakes the peer, which answers it. This module
is the one gate in front of that automatic answer. It reads only fields the envelope already carries --
the switch-stamped `ttl`, and the sender's `in_reply_to` -- so nothing new travels on the wire and nothing
depends on what the text says.

  * watchdog alerts are never answered;
  * `ttl <= 1` is never answered: the answer would be forwarded with ttl 0 and dead-lettered anyway, and it is
    what makes a one-way notice (sent with ttl=2, delivered with ttl=1) genuinely one-way;
  * an envelope that is itself a reply (a valid `in_reply_to`) is not answered, except for a direct api client
    -- a human or an operator tool always gets its answer. A relay (inter-office) or a colleague does not.

A malformed `in_reply_to` is ignored (ttl still bounds the chain); a Redis fault while classifying the sender
fails open to the answer, since an unanswered human is worse than one more bounded hop.
"""

from core.registry import is_interoffice, port_type

WATCHDOG_SOURCE = "watchdog"
_IDENTIFIER_WIDTH = 32
_HEX = frozenset("0123456789abcdef")


def _is_valid_id(value) -> bool:
    return isinstance(value, str) and len(value) == _IDENTIFIER_WIDTH and _HEX.issuperset(value)


def should_auto_reply(r, *, pod: str, tenant: str, envelope: dict, source: str) -> tuple[bool, str]:
    """(send the stdout back?, short reason) for one delivered envelope from `source`."""
    if source == WATCHDOG_SOURCE:
        return False, "watchdog"
    ttl = envelope.get("ttl")
    if isinstance(ttl, int) and not isinstance(ttl, bool) and ttl <= 1:
        return False, "ttl_exhausted"
    if not _is_valid_id(envelope.get("in_reply_to")):
        return True, "ok"
    try:
        direct_api = (
            port_type(r, pod=pod, tenant=tenant, agent=source) == "api"
            and not is_interoffice(r, pod=pod, tenant=tenant, agent=source)
        )
    except Exception:
        return True, "classify_failed"
    return (True, "direct_api") if direct_api else (False, "reply_to_reply")


def reply_fields(envelope: dict, stream_id) -> dict:
    """`send()` keyword arguments that make an answer continue the delivered flow.

    The flow's own correlation_id (the stream_id when it has none) and the remaining ttl/hops of the
    switch-stamped header, each only when valid -- an answer is never lost to a malformed counter.
    """
    correlation_id = envelope.get("correlation_id")
    fields = {
        "correlation_id": correlation_id if _is_valid_id(correlation_id) else stream_id,
        "in_reply_to": stream_id,
    }
    for name in ("ttl", "hops"):
        value = envelope.get(name)
        if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 999:
            fields[name] = value
    return fields
