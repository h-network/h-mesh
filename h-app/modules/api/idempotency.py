"""Idempotency-Key support for ``POST /agents/{agent}/envelopes``.

A caller that lost the ``202`` can retry with the same key and get the same
``{stream_id, correlation_id}`` back instead of a second message. The key is
reserved only after every validation, auth and size check passed, so a rejected
request never burns one.

One Redis key per (tenant, caller principal, Idempotency-Key). The principal is
``coop:<participant>`` or ``operator:<source>``, so two callers can never see
each other's keys. The value records the request fingerprint and whether the
send has completed.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Any

from core.keys import prefix

KEY_RE = re.compile(r"[!-~]{1,128}")  # printable ASCII, no space, 1..128
TTL_SECONDS = 86400
IN_PROGRESS_WAIT_SECONDS = 0.5
_POLL_SECONDS = 0.025


class IdempotencyConflict(Exception):
    """The key is already bound to a different request, or its send has not finished."""


def validate_header_values(values: list[str]) -> str | None:
    """The one usable key, None when the header is absent; ValueError when it is not valid."""
    if not values:
        return None
    if len(values) != 1:
        raise ValueError("Idempotency-Key must be sent once")
    if not KEY_RE.fullmatch(values[0]):
        raise ValueError("Idempotency-Key must be 1-128 printable ASCII characters without spaces")
    return values[0]


def fingerprint(*, destination: str, source: str, kind: Any, payload: Any) -> str:
    canonical = json.dumps(
        {"destination": destination, "source": source, "kind": kind, "payload": payload},
        sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


def redis_key(pod: str, tenant: str, principal: str, key: str) -> str:
    """Both secrets-ish parts are hashed: the key is caller-chosen text, the principal has ':'."""
    scope = hashlib.sha256(principal.encode("utf-8")).hexdigest()[:16]
    digest = hashlib.sha256(key.encode("ascii")).hexdigest()[:62]
    return prefix(pod, tenant, resource=f"idem.p{scope}.k{digest}")


def _decode(raw: Any) -> dict[str, Any] | None:
    try:
        record = json.loads(raw.decode() if isinstance(raw, bytes) else raw)
    except (ValueError, AttributeError):
        return None
    return record if isinstance(record, dict) else None


def begin(client: Any, key: str, fp: str) -> dict[str, str] | None:
    """Reserve ``key`` for this request.

    Returns None when this caller now owns the send, or the original response
    body when the same request already completed. Raises IdempotencyConflict
    for a different request, or for the same one still in progress after a
    short bounded wait.
    """
    pending = json.dumps({"fp": fp, "state": "pending"}, separators=(",", ":"))
    deadline = time.monotonic() + IN_PROGRESS_WAIT_SECONDS
    while True:
        if client.set(key, pending, nx=True, ex=TTL_SECONDS):
            return None
        raw = client.get(key)
        if raw is not None:
            record = _decode(raw)
            if record is None:
                raise IdempotencyConflict("idempotency key conflict: stored reservation is unreadable")
            if record.get("fp") != fp:
                raise IdempotencyConflict(
                    "idempotency key conflict: this key was already used for a different request"
                )
            if record.get("state") == "done":
                # The whole original answer: `{stream_id, correlation_id}` of an envelope, or a route's own body.
                return {name: value for name, value in record.items() if name not in ("fp", "state")}
        if time.monotonic() >= deadline:
            raise IdempotencyConflict(
                "idempotency key conflict: the original request with this key is still in progress"
            )
        time.sleep(_POLL_SECONDS)  # in progress, or the reservation vanished: look again


def complete(client: Any, key: str, fp: str, response: dict[str, str]) -> None:
    """Keep the answer under the key for 24 h; a replay returns it unchanged."""
    record = {"fp": fp, "state": "done", **response}
    client.set(key, json.dumps(record, separators=(",", ":")), ex=TTL_SECONDS)


def release(client: Any, key: str) -> None:
    """The send was refused before anything was enqueued: let a corrected request retry."""
    client.delete(key)
