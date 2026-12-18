"""Run-cancel marker keys, shared by the API (writer) and the headless port (poller).

``POST /agents/{agent}/runs/{id}/cancel`` sets the marker and the port that is
running the message looks for it, so both must derive the identical Redis key.
The id is a run id or a stream id, and a 32-hex id can be all digits, which
``core.keys`` rejects as a resource segment. The marker therefore carries the
id behind a ``c`` prefix (the same device ``lib/chat_memory.py`` uses), and
``core.keys``' own rules stay as they are.
"""
from __future__ import annotations

from core.keys import prefix, validate_segment

CANCEL_TTL_SECONDS = 300
_MAX_ID = 62


def cancel_key(pod: str, tenant: str, agent: str, ident: object) -> str:
    """The marker key for ``ident``; ValueError when it is not a usable id."""
    if not isinstance(ident, str) or not ident or "." in ident or len(ident) > _MAX_ID:
        raise ValueError("invalid run id")
    try:
        validate_segment(f"c{ident}")
    except KeyError:
        raise ValueError("invalid run id") from None
    return prefix(pod, tenant, agent=agent, resource=f"run.cancel.c{ident}")
