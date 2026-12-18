"""Centralized board/ticket operations. Any port type that needs to touch an
agent's board -- write a ticket, and whatever else the board grows to need --
calls into this, rather than reimplementing its own board logic.
"""

import json
import os
from datetime import datetime, timezone

from core.keys import prefix
from core.logging import log_record, record_task_event


# Longest directive text a ticket will carry. Longer instructions belong in
# `description` or an attachment; this field is the short, authoritative line.
AUTHORITY_MAX_CHARS = 2000


class BoardError(ValueError):
    """A stored board entry could not be read as a ticket."""


def _text(value) -> str:
    if value is None:
        return ""
    return value.decode() if isinstance(value, bytes) else str(value)


NOTE_MAX_CHARS = 2000
NOTES_MAX = 50


def valid_notes(value) -> list[dict]:
    """The well-formed progress notes in a stored ticket's ``notes`` field.

    A note is ``{"ts", "by", "text"}``, all strings. Anything else in the list is
    dropped rather than guessed at, the way every other optional field is.
    """
    if not isinstance(value, list):
        return []
    return [
        {"ts": item["ts"], "by": item["by"], "text": item["text"]}
        for item in value
        if isinstance(item, dict)
        and all(isinstance(item.get(key), str) for key in ("ts", "by", "text"))
    ]


def authority_block(text, *, by: str, ts: str) -> dict | None:
    """The ticket's authoritative directive, or None if ``text`` is not one.

    ``by`` and ``ts`` come from the receiving side (the switch-stamped L2
    source and the creation time), never from the payload: the field exists so
    an agent can tell who actually issued the instruction, and a creator-supplied
    "by" would let the field lie about exactly that.
    """
    if not isinstance(text, str):
        return None
    text = text.strip()
    if not text or len(text) > AUTHORITY_MAX_CHARS:
        return None
    return {"text": text, "by": by, "ts": ts}


def _valid_authority(value) -> dict | None:
    if not isinstance(value, dict):
        return None
    text, by, ts = value.get("text"), value.get("by"), value.get("ts")
    if not (isinstance(text, str) and text and isinstance(by, str) and isinstance(ts, str)):
        return None
    return {"text": text, "by": by, "ts": ts}


def normalize_ticket(raw, *, state: str | None = None) -> dict:
    """Normalize a raw board-list entry (or an already-parsed dict) into the
    one ticket shape every board caller reads and writes.

    ``state`` is the fallback ``status`` for an entry that predates that
    field, and (for callers that track it) the board list the entry was read
    from -- callers reading a specific list already know which one.
    """
    if isinstance(raw, dict):
        ticket = raw
    else:
        try:
            ticket = json.loads(_text(raw))
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
            raise BoardError("board entry is not a valid ticket") from exc
    if not isinstance(ticket, dict):
        raise BoardError("board entry is not a valid ticket")
    task_id = ticket.get("id")
    title = ticket.get("title")
    if not isinstance(task_id, str) or not task_id:
        raise BoardError("board entry has no valid task id")
    if not isinstance(title, str):
        raise BoardError("board entry has no valid title")
    normalized = {
        "v": ticket.get("v", 1),
        "id": task_id,
        "title": title,
        "description": ticket.get("description", ""),
        "created_by": ticket.get("created_by", ticket.get("from", "unknown")),
        "status": ticket.get("status", state),
        "created_ts": ticket.get("created_ts", ticket.get("created_at", "")),
        "started_ts": ticket.get("started_ts"),
        "done_ts": ticket.get("done_ts"),
        "held_ts": ticket.get("held_ts"),
    }
    if isinstance(ticket.get("hold_reason"), str) and ticket["hold_reason"]:
        normalized["hold_reason"] = ticket["hold_reason"]
    if ticket.get("outcome") in ("completed", "passed", "failed"):
        normalized["outcome"] = ticket["outcome"]
    if ticket.get("priority") is not None:
        normalized["priority"] = ticket["priority"]
    notes = valid_notes(ticket.get("notes"))
    if notes:
        # Kept so take/done/hold/return/reopen carry the durable progress
        # record through every re-serialization instead of silently dropping it.
        normalized["notes"] = notes
    authority = _valid_authority(ticket.get("authority"))
    if authority is not None:
        normalized["authority"] = authority
    raw_related = ticket.get("related")
    if isinstance(raw_related, list):
        related = [value for value in raw_related if isinstance(value, str)]
        if related:
            normalized["related"] = related
    return normalized


def serialize_ticket(ticket: dict) -> str:
    """Compact JSON for a board-list entry -- not pretty-printed, not a file."""
    return json.dumps(ticket, separators=(",", ":"))


def reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict:
    """``json.loads`` ``object_pairs_hook`` refusing duplicate keys at any object level."""
    keys = [key for key, _ in pairs]
    if len(keys) != len(set(keys)):
        raise BoardError("stored ticket has duplicate fields; refusing to rewrite it")
    return dict(pairs)


def replace_top_level_title(raw, title: str):
    """Replace exactly one top-level ``title`` token, preserving every other byte."""
    was_bytes = isinstance(raw, bytes)
    try:
        text = raw.decode() if was_bytes else raw
    except UnicodeDecodeError as exc:
        raise BoardError("stored ticket is not valid UTF-8") from exc
    if not isinstance(text, str):
        raise BoardError("stored ticket is not text")
    decoder = json.JSONDecoder()

    def skip_space(position: int) -> int:
        while position < len(text) and text[position].isspace():
            position += 1
        return position

    position = skip_space(0)
    if position >= len(text) or text[position] != "{":
        raise BoardError("stored ticket is not a JSON object")
    position += 1
    title_spans = []
    while True:
        position = skip_space(position)
        if position < len(text) and text[position] == "}":
            position += 1
            break
        try:
            key, position = decoder.raw_decode(text, position)
        except (json.JSONDecodeError, ValueError, RecursionError) as exc:
            raise BoardError("cannot safely locate stored ticket title") from exc
        if not isinstance(key, str):
            raise BoardError("cannot safely locate stored ticket title")
        position = skip_space(position)
        if position >= len(text) or text[position] != ":":
            raise BoardError("cannot safely locate stored ticket title")
        value_start = skip_space(position + 1)
        try:
            value, value_end = decoder.raw_decode(text, value_start)
        except (json.JSONDecodeError, ValueError, RecursionError) as exc:
            raise BoardError("cannot safely locate stored ticket title") from exc
        if key == "title":
            title_spans.append((value_start, value_end, value))
        position = skip_space(value_end)
        if position < len(text) and text[position] == ",":
            position += 1
            continue
        if position < len(text) and text[position] == "}":
            position += 1
            break
        raise BoardError("cannot safely locate stored ticket title")

    if skip_space(position) != len(text) or len(title_spans) != 1:
        raise BoardError("stored ticket must contain exactly one top-level title")
    value_start, value_end, old_title = title_spans[0]
    if not isinstance(old_title, str):
        raise BoardError("stored ticket title is not text")
    replacement_token = json.dumps(title, ensure_ascii=False)
    rewritten = text[:value_start] + replacement_token + text[value_end:]

    try:
        expected = json.loads(text)
        expected["title"] = title
        if json.loads(rewritten) != expected:
            # Refusal is the safety behavior. Never fall back to re-serializing a
            # document whose one-field edit could not be proved.
            raise BoardError("could not verify title-only ticket rewrite")
    except (json.JSONDecodeError, ValueError, RecursionError) as exc:
        raise BoardError("could not verify title-only ticket rewrite") from exc
    return rewritten.encode() if was_bytes else rewritten


def add_ticket(r, *, pod: str, tenant: str, agent: str, envelope: dict) -> None:
    """Write an AddTicket envelope to the recipient's board.

    An exception from RPUSH is outcome-unknown: Redis may have committed the
    ticket and lost the response. Preserve that generic exception so receive
    custody routes the exact envelope to ``unresolved``. A dead letter is
    reserved for failures proven to reject the envelope before any effect.
    """
    corr_id = envelope.get("correlation_id")
    source = envelope.get("l2", {}).get("source", "unknown")
    payload = envelope.get("payload", {})

    def _related(source_dict) -> list[str]:
        # Stored, never validated: a related id may live on another agent's
        # board entirely, and this has no cross-board lookup.
        raw = source_dict.get("related") if isinstance(source_dict, dict) else None
        return [value for value in raw if isinstance(value, str)] if isinstance(raw, list) else []

    if isinstance(payload, dict) and "v" in payload and "id" in payload:
        ticket_obj = dict(payload)
    elif isinstance(payload, dict) and "id" in payload:
        ticket_obj = {
            "v": 1,
            "id": payload.get("id", corr_id or os.urandom(4).hex()),
            "title": payload.get("title", ""),
            "description": payload.get("description", ""),
            "created_by": payload.get("created_by", payload.get("from", source)),
            "status": payload.get("status", "todo"),
            "created_ts": payload.get("created_ts", payload.get("created_at", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z")),
            "started_ts": payload.get("started_ts", ""),
            "done_ts": payload.get("done_ts", ""),
            "priority": payload.get("priority", "normal"),
        }
        related = _related(payload)
        if related:
            ticket_obj["related"] = related
    else:
        title = payload.get("title", "") if isinstance(payload, dict) else str(payload)
        description = payload.get("description", "") if isinstance(payload, dict) else ""
        priority = payload.get("priority", "normal") if isinstance(payload, dict) else "normal"
        task_id = corr_id or os.urandom(4).hex()
        created_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        ticket_obj = {
            "v": 1,
            "id": task_id,
            "title": title,
            "description": description,
            "created_by": source,
            "status": "todo",
            "created_ts": created_ts,
            "started_ts": "",
            "done_ts": "",
            "priority": priority,
        }
        related = _related(payload)
        if related:
            ticket_obj["related"] = related

    # Whatever the payload claimed, `authority` is rebuilt from the requested
    # text with receiver-stamped provenance (see authority_block).
    requested = payload.get("authority") if isinstance(payload, dict) else None
    requested_text = requested.get("text") if isinstance(requested, dict) else requested
    ticket_obj.pop("authority", None)
    authority = authority_block(requested_text, by=source, ts=ticket_obj.get("created_ts") or "")
    if authority is not None:
        ticket_obj["authority"] = authority

    todo_key = prefix(pod, tenant, agent=agent, resource="tasks.todo")
    try:
        depth = r.rpush(todo_key, serialize_ticket(ticket_obj))
    except Exception as exc:
        log_record(
            "board_interaction", "board_write_unknown", correlation_id=corr_id,
            destination=agent, reason=f"board write outcome UNKNOWN after {exc}",
            task_id=ticket_obj.get("id", ""),
        )
        raise
    if not isinstance(depth, int) or depth < 1:
        log_record(
            "board_interaction", "board_write_unknown", correlation_id=corr_id,
            destination=agent,
            reason="board write outcome UNKNOWN: RPUSH did not return a positive list length",
            task_id=ticket_obj.get("id", ""),
        )
        raise RuntimeError("board_write_unknown")

    # The positive RPUSH result proves creation. Contain each observation at
    # this boundary, independently: neither observer may downgrade known
    # success to unresolved custody, and one failing must not suppress the
    # other attempt. This is deliberately local rather than a global
    # log_record policy -- only this caller knows its effect is committed.
    try:
        log_record(
            "board_interaction", "board_write_confirmed", correlation_id=corr_id,
            destination=agent, count=depth, task_id=ticket_obj.get("id", ""),
        )
    except Exception:
        pass

    try:
        record_task_event(
            "add",
            id=ticket_obj.get("id", ""),
            title=ticket_obj.get("title", ""),
            agent=agent,
            actor=source,
            timestamp=ticket_obj.get("created_ts"),
        )
    except Exception:
        pass
