"""Wave 3 REST API helpers: documents, federation (/coops, /offices), and task board writes.

All validation here is fail-closed, lone-surrogate-safe, secret-safe (never
echoing URLs, tokens, or unknown keys in error messages), and performs zero
outbound network calls.
"""
from __future__ import annotations

import base64
import ipaddress
import json
import math
import mimetypes
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

import redis
from fastapi import HTTPException, status

from core.channels import send
from core.envelope import EnvelopeError
from core.keys import (
    interoffice_participants_key,
    office_tokens_key,
    offices_key,
    prefix,
    validate_segment,
)
from core.logging import log_record, record_task_event
from core.registry import COLLEAGUE_PORT_TYPES, RELAY_PARTICIPANT, is_member, port_type
from lib import coop_tokens, doc_store
from lib.attachment_schema import (
    ATTACHMENT_MAX_BASE64_CHARS,
    ATTACHMENT_MAX_BYTES,
    BASE64_CHARS_REGEX,
)
from lib.board_interaction import (
    AUTHORITY_MAX_CHARS,
    NOTE_MAX_CHARS,
    NOTES_MAX,
    BoardError,
    authority_block,
    normalize_ticket,
    serialize_ticket,
    valid_notes,
)
from lib.reply_correlation import is_valid_reply_id

_COOP_TOKEN_ID_RE = re.compile(r"^[0-9a-f]{16}$")
_TICKET_REF_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_RESERVED_COOP_PARTICIPANTS = frozenset({"api", "host", RELAY_PARTICIPANT})
_RESERVED_OFFICE_PARTICIPANTS = frozenset({"api", "host"})

# Same preflighted Lua scripts as modules/office/cli.py so REST and CLI share
# identical atomic board-transition and one-doing-ticket invariants.
_PREFLIGHTED_TRANSITION = """
-- api preflighted task transition v2
local source_type = redis.call('TYPE', KEYS[1]).ok
if source_type == 'none' then
    return {0, 'changed'}
end
if source_type ~= 'list' then
    return {0, 'source_type'}
end
local destination_type = redis.call('TYPE', KEYS[2]).ok
if destination_type ~= 'none' and destination_type ~= 'list' then
    return {0, 'destination_type'}
end
if ARGV[3] == '1' and redis.call('LLEN', KEYS[2]) > 0 then
    return {0, 'busy'}
end
if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 0 then
    return {0, 'changed'}
end
redis.call('RPUSH', KEYS[2], ARGV[2])
return {1, 'ok'}
"""

_ATOMIC_REWRITE = """
-- api atomic task rewrite v1
local entries = redis.call('LRANGE', KEYS[1], 0, -1)
for index, value in ipairs(entries) do
    if value == ARGV[1] then
        redis.call('LSET', KEYS[1], index - 1, ARGV[2])
        return 1
    end
end
return 0
"""


def has_lone_surrogate(value: Any) -> bool:
    """Return True if ``value`` (or any nested key/item) contains a lone UTF-16 surrogate."""
    if isinstance(value, str):
        try:
            value.encode("utf-8")
            return False
        except UnicodeEncodeError:
            return True
    if isinstance(value, list):
        return any(has_lone_surrogate(item) for item in value)
    if isinstance(value, dict):
        return any(has_lone_surrogate(k) or has_lone_surrogate(v) for k, v in value.items())
    return False


def _now_iso_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _safe_decode(value: Any) -> str | None:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, str):
        return None if has_lone_surrogate(value) else value
    return None


def _bad_request(detail: str) -> HTTPException:
    return HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=detail)


def _is_loopback_host(host: str) -> bool:
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _validate_office_url_redacted(raw: Any, *, allow_http: bool) -> str:
    """Validate remote office URL matching ``_validated_office_url`` without ever echoing it."""
    if not isinstance(raw, str) or not raw or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in raw):
        raise _bad_request("invalid office url")
    try:
        parts = urlsplit(raw)
        host = parts.hostname
        parts.port  # noqa: B018 -- raises ValueError on invalid port
    except ValueError:
        raise _bad_request("invalid office url") from None
    if parts.scheme not in ("http", "https") or not host:
        raise _bad_request("office url must be http(s)://host[:port][/prefix]")
    if parts.username is not None or parts.password is not None or parts.query or parts.fragment:
        raise _bad_request("office url must not carry credentials, query, or fragment")
    plaintext = parts.scheme == "http" and not _is_loopback_host(host)
    if plaintext and not (allow_http or os.environ.get("H_MESH_ALLOW_PLAINTEXT") == "1"):
        raise _bad_request("plaintext http to a non-loopback host requires allow_http=true")
    return raw.rstrip("/")


# ---------------------------------------------------------------------------
# 1. Documents (/documents)
# ---------------------------------------------------------------------------


def _normalize_doc_row(doc_hash: str, meta: dict[str, Any], names: list[str]) -> dict[str, Any]:
    filename = meta.get("filename") if isinstance(meta.get("filename"), str) else None
    mime_type = meta.get("mime_type") if isinstance(meta.get("mime_type"), str) else None
    raw_size = meta.get("size")
    size = raw_size if isinstance(raw_size, int) and not isinstance(raw_size, bool) and raw_size >= 0 else None
    author = meta.get("author") if isinstance(meta.get("author"), str) else None
    created = meta.get("created") if isinstance(meta.get("created"), str) else None
    clean_names = sorted(n for n in names if isinstance(n, str) and n)
    return {
        "hash": doc_hash,
        "short": doc_store.short(doc_hash),
        "ref": f"{doc_store.REF_SCHEME}{doc_hash}",
        "name": clean_names[0] if clean_names else filename,
        "names": clean_names,
        "filename": filename,
        "mime_type": mime_type,
        "size": size,
        "by": author,
        "ts": created,
    }


def create_document(client: Any, *, pod: str, tenant: str, body: dict[str, Any]) -> dict[str, Any]:
    if has_lone_surrogate(body):
        raise _bad_request("request contains invalid Unicode")
    if set(body) - {"name", "content_base64", "text"}:
        raise _bad_request("unknown field in document payload")

    raw_name = body.get("name")
    if not isinstance(raw_name, str):
        raise _bad_request("name must be a string")
    try:
        name = doc_store.validate_name(raw_name)
    except doc_store.DocError as exc:
        raise _bad_request(str(exc)) from None

    has_b64 = "content_base64" in body and body["content_base64"] is not None
    has_text = "text" in body and body["text"] is not None
    if has_b64 == has_text:
        raise _bad_request("provide exactly one of content_base64 or text")

    if has_text:
        text = body["text"]
        if not isinstance(text, str):
            raise _bad_request("text must be a string")
        data = text.encode("utf-8")
        if len(data) > ATTACHMENT_MAX_BYTES:
            raise _bad_request(f"document exceeds maximum size of {ATTACHMENT_MAX_BYTES} bytes")
        guessed, _ = mimetypes.guess_type(name)
        mime_type = guessed or "text/plain"
    else:
        raw_b64 = body["content_base64"]
        if not isinstance(raw_b64, str):
            raise _bad_request("content_base64 must be a string")
        if len(raw_b64) > ATTACHMENT_MAX_BASE64_CHARS:
            raise _bad_request("content_base64 exceeds maximum allowed length")
        if len(raw_b64) % 4 != 0 or not BASE64_CHARS_REGEX.fullmatch(raw_b64):
            raise _bad_request("content_base64 must be valid padded RFC 4648 base64")
        try:
            data = base64.b64decode(raw_b64, validate=True)
        except Exception:
            raise _bad_request("content_base64 decode failed") from None
        if len(data) > ATTACHMENT_MAX_BYTES:
            raise _bad_request(f"document exceeds maximum size of {ATTACHMENT_MAX_BYTES} bytes")
        guessed, _ = mimetypes.guess_type(name)
        mime_type = guessed or "application/octet-stream"

    try:
        doc_hash, _created = doc_store.put(
            client,
            pod=pod,
            tenant=tenant,
            author="api",
            data=data,
            filename=name,
            mime_type=mime_type,
            name=name,
        )
    except doc_store.DocError as exc:
        raise _bad_request(str(exc)) from None

    _, metas_key, _ = doc_store._keys(pod, tenant)
    by = "api"
    ts = _now_iso_utc()
    raw_meta = client.hget(metas_key, doc_hash)
    if raw_meta is not None:
        meta_text = _safe_decode(raw_meta)
        if meta_text is not None:
            try:
                parsed_meta = json.loads(meta_text)
                if isinstance(parsed_meta, dict):
                    if isinstance(parsed_meta.get("author"), str):
                        by = parsed_meta["author"]
                    if isinstance(parsed_meta.get("created"), str):
                        ts = parsed_meta["created"]
            except json.JSONDecodeError:
                pass

    return {
        "hash": doc_hash,
        "short": doc_store.short(doc_hash),
        "ref": f"{doc_store.REF_SCHEME}{doc_hash}",
        "name": name,
        "size": len(data),
        "by": by,
        "ts": ts,
    }


def list_documents(client: Any, *, pod: str, tenant: str) -> list[dict[str, Any]]:
    try:
        rows = doc_store.listing(client, pod=pod, tenant=tenant)
        return [
            _normalize_doc_row(
                row["hash"],
                row,
                row.get("names", []) if isinstance(row.get("names"), list) else [],
            )
            for row in rows
            if isinstance(row, dict) and isinstance(row.get("hash"), str)
        ]
    except (ValueError, TypeError, KeyError, UnicodeDecodeError):
        pass

    # Fallback when Redis holds a malformed docs.meta / docs.names record.
    _, metas_key, names_key = doc_store._keys(pod, tenant)
    by_hash: dict[str, list[str]] = {}
    for raw_name, raw_hash in (client.hgetall(names_key) or {}).items():
        name_str = _safe_decode(raw_name)
        hash_str = _safe_decode(raw_hash)
        if name_str and hash_str:
            by_hash.setdefault(hash_str, []).append(name_str)

    results: list[dict[str, Any]] = []
    for raw_hash, raw_meta in (client.hgetall(metas_key) or {}).items():
        hash_str = _safe_decode(raw_hash)
        meta_str = _safe_decode(raw_meta)
        if not hash_str or meta_str is None:
            continue
        try:
            meta = json.loads(meta_str)
        except json.JSONDecodeError:
            continue
        if not isinstance(meta, dict):
            continue
        results.append(_normalize_doc_row(hash_str, meta, by_hash.get(hash_str, [])))
    return sorted(results, key=lambda row: (row.get("ts") or "", row["hash"]))


def _resolve_document_ref(client: Any, *, pod: str, tenant: str, ref: str) -> tuple[str, dict[str, Any], bytes, list[str]]:
    if not isinstance(ref, str) or has_lone_surrogate(ref):
        raise _bad_request("invalid document reference")
    stripped = ref.strip()
    if not stripped or any(ord(c) < 32 or ord(c) == 127 for c in stripped):
        raise _bad_request("invalid document reference")
    has_scheme = stripped.startswith(doc_store.REF_SCHEME)
    bare = stripped[len(doc_store.REF_SCHEME):] if has_scheme else stripped
    if not bare:
        raise _bad_request("invalid document reference")
    if has_scheme and (len(bare) < doc_store.MIN_PREFIX or not doc_store._HEX.fullmatch(bare.lower())):
        raise _bad_request("invalid document reference")

    try:
        doc_hash = doc_store.resolve(client, pod=pod, tenant=tenant, ref=stripped)
    except doc_store.DocError as exc:
        msg = str(exc)
        if "ambiguous" in msg:
            raise _bad_request("ambiguous document reference") from None
        if "empty" in msg:
            raise _bad_request("invalid document reference") from None
        if "no document matches" in msg:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="document not found") from None
        if "no document named" in msg:
            try:
                doc_store.validate_name(bare)
            except doc_store.DocError:
                raise _bad_request("invalid document reference") from None
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="document not found") from None
        raise _bad_request("invalid document reference") from None

    docs_key, metas_key, names_key = doc_store._keys(pod, tenant)
    raw_data = client.hget(docs_key, doc_hash)
    if raw_data is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="document not found")
    data = bytes(raw_data) if isinstance(raw_data, (bytes, bytearray)) else str(raw_data).encode("utf-8")

    meta: dict[str, Any] = {}
    raw_meta = client.hget(metas_key, doc_hash)
    if raw_meta is not None:
        meta_str = _safe_decode(raw_meta)
        if meta_str is not None:
            try:
                parsed = json.loads(meta_str)
                if isinstance(parsed, dict):
                    meta = parsed
            except json.JSONDecodeError:
                meta = {}

    names: list[str] = []
    for raw_name, raw_target in (client.hgetall(names_key) or {}).items():
        name_str = _safe_decode(raw_name)
        target_str = _safe_decode(raw_target)
        if name_str and target_str == doc_hash:
            names.append(name_str)
    return doc_hash, meta, data, sorted(names)


def get_document_detail(client: Any, *, pod: str, tenant: str, ref: str) -> dict[str, Any]:
    doc_hash, meta, data, names = _resolve_document_ref(client, pod=pod, tenant=tenant, ref=ref)
    summary = _normalize_doc_row(doc_hash, meta, names)
    summary["size"] = len(data)
    return {
        **summary,
        "content_base64": base64.b64encode(data).decode("ascii"),
    }


def get_document_raw(client: Any, *, pod: str, tenant: str, ref: str) -> tuple[bytes, str]:
    doc_hash, meta, data, names = _resolve_document_ref(client, pod=pod, tenant=tenant, ref=ref)
    raw_name = (
        names[0]
        if names
        else (meta.get("filename") if isinstance(meta.get("filename"), str) else None)
    )
    safe = _SAFE_FILENAME_RE.sub("_", raw_name or "").lstrip(".")[:128]
    if not safe:
        safe = f"{doc_store.short(doc_hash)}.bin"
    return data, safe


# ---------------------------------------------------------------------------
# 2A. Cooperation tokens (/coops)
# ---------------------------------------------------------------------------


def _format_coop_row(token_id: str, record: dict[str, Any]) -> dict[str, Any] | None:
    if record.get("revoked"):
        return None
    participant = record.get("participant")
    if not isinstance(token_id, str) or not token_id or not isinstance(participant, str) or not participant:
        return None
    raw_kinds = record.get("kinds")
    kinds = [k for k in raw_kinds if isinstance(k, str)] if isinstance(raw_kinds, list) else []
    raw_ts = record.get("created_ts")
    created_ts: float | None = None
    created_at: str | None = None
    if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool) and math.isfinite(raw_ts):
        created_ts = float(raw_ts)
        try:
            created_at = datetime.fromtimestamp(created_ts, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        except (OverflowError, OSError, ValueError):
            created_at = None
    return {
        "id": token_id,
        "participant": participant,
        "kinds": kinds,
        "created_at": created_at,
        "created_ts": created_ts,
    }


def list_active_coops(client: Any, *, pod: str, tenant: str) -> list[dict[str, Any]]:
    try:
        raw_rows = coop_tokens.list_tokens(client, pod, tenant)
        rows: list[dict[str, Any]] = []
        for raw_row in raw_rows:
            if not isinstance(raw_row, dict):
                continue
            formatted = _format_coop_row(raw_row.get("token_id"), raw_row)
            if formatted is not None:
                rows.append(formatted)
        return rows
    except (TypeError, ValueError, UnicodeDecodeError):
        pass

    # Fallback when a stored coop-tokens entry has malformed field types (e.g. non-list kinds or string created_ts).
    rows = []
    for raw_id, raw_val in (client.hgetall(coop_tokens.coop_tokens_key(pod, tenant)) or {}).items():
        token_id = _safe_decode(raw_id)
        val_str = _safe_decode(raw_val)
        if not token_id or val_str is None:
            continue
        try:
            record = json.loads(val_str)
        except json.JSONDecodeError:
            continue
        if not isinstance(record, dict):
            continue
        formatted = _format_coop_row(token_id, record)
        if formatted is not None:
            rows.append(formatted)
    return sorted(rows, key=lambda row: (row["created_ts"] if row["created_ts"] is not None else 0.0, row["id"]))


def grant_coop(client: Any, *, pod: str, tenant: str, body: dict[str, Any]) -> dict[str, Any]:
    if has_lone_surrogate(body):
        raise _bad_request("invalid cooperation token payload")
    if set(body) - {"participant", "kinds"}:
        raise _bad_request("unknown field in cooperation token payload")

    participant = body.get("participant")
    try:
        if not isinstance(participant, str):
            raise KeyError(participant)
        validate_segment(participant)
    except KeyError:
        raise _bad_request("invalid participant name") from None
    if participant in _RESERVED_COOP_PARTICIPANTS:
        raise _bad_request("participant name is reserved")

    raw_kinds = body.get("kinds")
    if raw_kinds is None:
        kinds = ["Message"]
    else:
        if not isinstance(raw_kinds, list) or not raw_kinds or not all(isinstance(k, str) for k in raw_kinds):
            raise _bad_request("kinds must be a non-empty list of allowed envelope kinds")
        if not set(raw_kinds) <= coop_tokens.ALLOWED_KINDS:
            raise _bad_request("kinds must be a non-empty list of allowed envelope kinds")
        kinds = sorted(set(raw_kinds))

    enrolled = is_member(client, pod=pod, tenant=tenant, agent=participant)
    if enrolled and port_type(client, pod=pod, tenant=tenant, agent=participant) != "api":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="participant is already enrolled as a non-api agent",
        )

    client.hset(interoffice_participants_key(pod, tenant), participant, "coop")
    if not enrolled:
        try:
            send(
                client,
                pod=pod,
                tenant=tenant,
                source="api",
                destination="host",
                payload={"agent": participant, "port_type": "api"},
                kind="StartAgent",
                module="api",
            )
        except EnvelopeError:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="failed to enroll participant") from None

    try:
        token_id, token = coop_tokens.grant(client, pod, tenant, participant, kinds=tuple(kinds))
    except ValueError:
        raise _bad_request("invalid cooperation token payload") from None

    try:
        log_record("api", "coop_granted", source="api", destination=participant, evidence=token_id)
    except Exception:
        pass
    return {"id": token_id, "participant": participant, "kinds": kinds, "token": token}


def revoke_coop(client: Any, *, pod: str, tenant: str, token_id: str) -> dict[str, Any]:
    if not isinstance(token_id, str) or has_lone_surrogate(token_id) or not _COOP_TOKEN_ID_RE.fullmatch(token_id):
        raise _bad_request("token_id must be 16 lowercase hex characters")
    if not coop_tokens.revoke(client, pod, tenant, token_id):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="unknown cooperation token")
    try:
        log_record("api", "coop_revoked", source="api", evidence=token_id)
    except Exception:
        pass
    return {"id": token_id, "revoked": True}


# ---------------------------------------------------------------------------
# 2B. Remote offices address book (/offices)
# ---------------------------------------------------------------------------


def list_offices(client: Any, *, pod: str, tenant: str) -> list[dict[str, Any]]:
    raw_entries = client.hgetall(offices_key(pod, tenant)) or {}
    rows: list[dict[str, Any]] = []
    decoded_items: list[tuple[str, Any]] = []
    for raw_name, raw_val in raw_entries.items():
        name = _safe_decode(raw_name)
        if name:
            decoded_items.append((name, raw_val))
    for name, raw_val in sorted(decoded_items, key=lambda pair: pair[0]):
        val_str = _safe_decode(raw_val)
        if val_str is None:
            continue
        try:
            rec = json.loads(val_str)
        except json.JSONDecodeError:
            continue
        if not isinstance(rec, dict):
            continue
        url = rec.get("url")
        participant = rec.get("participant")
        if not isinstance(url, str) or not url or not isinstance(participant, str) or not participant:
            continue
        rows.append(
            {
                "name": name,
                "url": url,
                "participant": participant,
                "added_by": rec["added_by"] if isinstance(rec.get("added_by"), str) else None,
                "added_ts": rec["added_ts"] if isinstance(rec.get("added_ts"), str) else None,
                "has_ca_cert": isinstance(rec.get("ca_cert"), str) and bool(rec["ca_cert"]),
            }
        )
    return rows


def add_office(client: Any, *, pod: str, tenant: str, body: dict[str, Any]) -> dict[str, Any]:
    if has_lone_surrogate(body):
        raise _bad_request("invalid office payload")
    if set(body) - {"name", "url", "participant", "token", "allow_http"}:
        # Fixed message: a misplaced secret or URL can land in an unknown key.
        raise _bad_request("unknown field in office payload")

    raw_name = body.get("name")
    try:
        if not isinstance(raw_name, str):
            raise KeyError(raw_name)
        name = validate_segment(raw_name)
    except KeyError:
        raise _bad_request("invalid office name") from None

    raw_participant = body.get("participant")
    try:
        if not isinstance(raw_participant, str):
            raise KeyError(raw_participant)
        participant = validate_segment(raw_participant)
    except KeyError:
        raise _bad_request("invalid participant name") from None
    if participant in _RESERVED_OFFICE_PARTICIPANTS:
        raise _bad_request("participant name is reserved")

    raw_allow_http = body.get("allow_http", False)
    if raw_allow_http is None:
        allow_http = False
    elif isinstance(raw_allow_http, bool):
        allow_http = raw_allow_http
    else:
        raise _bad_request("allow_http must be a boolean")

    url = _validate_office_url_redacted(body.get("url"), allow_http=allow_http)

    raw_token = body.get("token")
    if not isinstance(raw_token, str) or not raw_token or any(
        c.isspace() or ord(c) < 32 or ord(c) == 127 for c in raw_token
    ):
        raise _bad_request("token must be a non-empty single-line string without spaces")
    token = raw_token

    relay_enrolled = is_member(client, pod=pod, tenant=tenant, agent=RELAY_PARTICIPANT)
    if relay_enrolled and port_type(client, pod=pod, tenant=tenant, agent=RELAY_PARTICIPANT) != "api":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="relay is already enrolled as a non-api agent",
        )

    added_ts = _now_iso_utc()
    record = {
        "url": url,
        "participant": participant,
        "added_by": "api",
        "added_ts": added_ts,
    }
    # Write token first so the address book never names an office whose token is missing.
    client.hset(office_tokens_key(pod, tenant), name, token)
    client.hset(offices_key(pod, tenant), name, json.dumps(record, separators=(",", ":")))
    client.hset(interoffice_participants_key(pod, tenant), RELAY_PARTICIPANT, "relay")
    if not relay_enrolled:
        try:
            send(
                client,
                pod=pod,
                tenant=tenant,
                source="api",
                destination="host",
                payload={"agent": RELAY_PARTICIPANT, "port_type": "api"},
                kind="StartAgent",
                module="api",
            )
        except EnvelopeError:
            pass
    try:
        log_record("api", "office_added", source="api", destination=name)
    except Exception:
        pass
    return {
        "name": name,
        "url": url,
        "participant": participant,
        "added_by": "api",
        "added_ts": added_ts,
        "has_ca_cert": False,
    }


def remove_office(client: Any, *, pod: str, tenant: str, name: str) -> dict[str, Any]:
    if not isinstance(name, str) or has_lone_surrogate(name):
        raise _bad_request("invalid office name")
    try:
        validated = validate_segment(name)
    except KeyError:
        raise _bad_request("invalid office name") from None
    removed = client.hdel(offices_key(pod, tenant), validated)
    client.hdel(office_tokens_key(pod, tenant), validated)
    if not removed:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="unknown office")
    try:
        log_record("api", "office_removed", source="api", destination=validated)
    except Exception:
        pass
    return {"removed": validated}


# ---------------------------------------------------------------------------
# 3. Task board writes (/agents/{agent}/board, /agents/{agent}/board/{ticket_id})
# ---------------------------------------------------------------------------


def _require_colleague_board(client: Any, *, pod: str, tenant: str, agent: str) -> dict[str, str]:
    if not isinstance(agent, str) or has_lone_surrogate(agent):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="invalid agent")
    try:
        keys = {
            state: prefix(pod, tenant, agent=agent, resource=f"tasks.{state}")
            for state in ("todo", "doing", "hold", "done")
        }
    except KeyError:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="invalid agent") from None
    if not is_member(client, pod=pod, tenant=tenant, agent=agent):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="unknown agent")
    if port_type(client, pod=pod, tenant=tenant, agent=agent) not in COLLEAGUE_PORT_TYPES:
        raise _bad_request("agent is not a colleague agent")
    return keys


def _board_state_holding(client: Any, keys: dict[str, str], ticket_id: str) -> str | None:
    for state in ("todo", "doing", "hold", "done"):
        for raw in client.lrange(keys[state], 0, -1) or []:
            try:
                if normalize_ticket(raw, state=state)["id"] == ticket_id:
                    return state
            except BoardError:
                continue
    return None


def _find_ticket(client: Any, keys: dict[str, str], reference: str) -> tuple[str, Any, dict[str, Any]]:
    matches: list[tuple[str, Any, dict[str, Any]]] = []
    for state in ("todo", "doing", "hold", "done"):
        for raw in client.lrange(keys[state], 0, -1) or []:
            try:
                ticket = normalize_ticket(raw, state=state)
            except BoardError:
                continue
            if ticket["id"].startswith(reference):
                matches.append((state, raw, ticket))
    if not matches:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="ticket not found")
    if len(matches) > 1:
        exact = [m for m in matches if m[2]["id"] == reference]
        if len(exact) == 1:
            return exact[0]
        raise _bad_request("ambiguous ticket id")
    return matches[0]


def _atomic_rewrite_ticket(client: Any, *, key: str, raw: Any, replacement: str) -> None:
    if hasattr(client, "eval"):
        try:
            ok = client.eval(_ATOMIC_REWRITE, 1, key, raw, replacement)
        except redis.exceptions.RedisError:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="board update failed",
            ) from None
        if not ok:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="ticket changed while request was running; try again",
            )
        return
    entries = list(client.lrange(key, 0, -1) or [])
    for idx, value in enumerate(entries):
        if value == raw:
            client.lset(key, idx, replacement)
            return
    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="ticket changed while request was running; try again",
    )


def _atomic_transition_ticket(
    client: Any,
    *,
    source_key: str,
    destination_key: str,
    raw: Any,
    replacement: str,
    require_destination_empty: bool = False,
) -> None:
    if hasattr(client, "eval"):
        try:
            result = client.eval(
                _PREFLIGHTED_TRANSITION,
                2,
                source_key,
                destination_key,
                raw,
                replacement,
                "1" if require_destination_empty else "0",
            )
        except redis.exceptions.RedisError:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="board update failed",
            ) from None
        code = int(result[0])
        reason = result[1].decode() if isinstance(result[1], bytes) else str(result[1])
        if code:
            return
        if reason == "busy":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="agent already has an active doing ticket; pass todo=true to queue it",
            )
        if reason in ("source_type", "destination_type"):
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="board list has invalid Redis type",
            )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="ticket changed while request was running; try again",
        )
    if require_destination_empty and client.llen(destination_key):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="agent already has an active doing ticket; pass todo=true to queue it",
        )
    if not client.lrem(source_key, 1, raw):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="ticket changed while request was running; try again",
        )
    client.rpush(destination_key, replacement)


def _stored_ticket_dict(raw: Any, normalized: dict[str, Any]) -> dict[str, Any]:
    text = _safe_decode(raw)
    if text is not None:
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
    return dict(normalized)


def enqueue_board_ticket(
    client: Any, *, pod: str, tenant: str, agent: str, body: dict[str, Any]
) -> dict[str, Any]:
    keys = _require_colleague_board(client, pod=pod, tenant=tenant, agent=agent)
    if has_lone_surrogate(body):
        raise _bad_request("request contains invalid Unicode")
    if set(body) - {"title", "description", "priority", "related", "id", "authority"}:
        raise _bad_request("unknown field in board ticket payload")

    title = body.get("title")
    if not isinstance(title, str) or not title.strip():
        raise _bad_request("title must be a non-empty string")
    description = body.get("description")
    if not isinstance(description, str) or not description.strip():
        raise _bad_request("description must be a non-empty string")

    priority = body.get("priority")
    if priority is not None:
        if not isinstance(priority, str) or not priority.strip() or any(ord(c) < 32 or ord(c) == 127 for c in priority):
            raise _bad_request("priority must be a non-empty single-line string")
        priority = priority.strip()

    raw_related = body.get("related")
    related: list[str] | None = None
    if raw_related is not None:
        if not isinstance(raw_related, list) or not all(isinstance(v, str) and v.strip() for v in raw_related):
            raise _bad_request("related must be a list of non-empty strings")
        related = list(dict.fromkeys(v.strip() for v in raw_related))

    raw_authority = body.get("authority")
    authority: str | None = None
    if raw_authority is not None:
        if authority_block(raw_authority, by="api", ts="x") is None:
            raise _bad_request(f"authority must be non-empty text of at most {AUTHORITY_MAX_CHARS} characters")
        authority = raw_authority.strip()

    raw_id = body.get("id")
    if raw_id is not None:
        if not is_valid_reply_id(raw_id):
            raise _bad_request("id must be 32 lowercase hex characters")
        existing_state = _board_state_holding(client, keys, raw_id)
        if existing_state is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"ticket already exists on {agent}'s board ({existing_state})",
            )
        ticket_id = raw_id
    else:
        ticket_id = os.urandom(16).hex()

    payload: dict[str, Any] = {
        "v": 1,
        "id": ticket_id,
        "title": title,
        "description": description,
        "created_by": "api",
        "status": "todo",
        "created_ts": _now_iso_utc(),
        "started_ts": None,
        "done_ts": None,
        "held_ts": None,
        "priority": priority,
    }
    if related:
        payload["related"] = related
    if authority is not None:
        payload["authority"] = authority

    correlation_id = uuid.uuid4().hex
    try:
        stream_id = send(
            client,
            pod=pod,
            tenant=tenant,
            source="api",
            destination=agent,
            payload=payload,
            kind="AddTicket",
            correlation_id=correlation_id,
            module="api",
        )
    except EnvelopeError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)) from None

    return {
        "id": ticket_id,
        "agent": agent,
        "title": title,
        "stream_id": stream_id,
        "correlation_id": correlation_id,
        "status": "queued",
    }


def patch_board_ticket(
    client: Any, *, pod: str, tenant: str, agent: str, ticket_id: str, body: dict[str, Any]
) -> dict[str, Any]:
    keys = _require_colleague_board(client, pod=pod, tenant=tenant, agent=agent)
    if not isinstance(ticket_id, str) or has_lone_surrogate(ticket_id) or not _TICKET_REF_RE.fullmatch(ticket_id):
        raise _bad_request("invalid ticket id")
    if has_lone_surrogate(body):
        raise _bad_request("request contains invalid Unicode")

    action = body.get("action")
    if action not in ("retitle", "note", "hold", "cancel", "reopen"):
        raise _bad_request("action must be one of: retitle, note, hold, cancel, reopen")

    allowed_by_action = {
        "retitle": {"action", "title"},
        "note": {"action", "text"},
        "hold": {"action", "reason"},
        "cancel": {"action", "reason"},
        "reopen": {"action", "todo"},
    }
    if set(body) - allowed_by_action[action]:
        raise _bad_request(f"unknown field for action {action!r}")

    # Validate action-specific arguments before reading/mutating Redis.
    now = _now_iso_utc()
    if action == "retitle":
        new_title = body.get("title")
        if not isinstance(new_title, str) or not new_title.strip():
            raise _bad_request("title must be a non-empty string")
        new_title = new_title.strip()
    elif action == "note":
        note_text = body.get("text")
        if not isinstance(note_text, str) or not note_text.strip():
            raise _bad_request("text must be a non-empty string")
        note_text = note_text.strip()
        if len(note_text) > NOTE_MAX_CHARS:
            raise _bad_request(f"note exceeds maximum length of {NOTE_MAX_CHARS} characters")
    elif action in ("hold", "cancel"):
        raw_reason = body.get("reason")
        reason: str | None = None
        if raw_reason is not None:
            if not isinstance(raw_reason, str) or not raw_reason.strip():
                raise _bad_request("reason must be a non-empty string")
            if len(raw_reason.strip()) > NOTE_MAX_CHARS:
                raise _bad_request(f"reason exceeds maximum length of {NOTE_MAX_CHARS} characters")
            reason = raw_reason.strip()
    elif action == "reopen":
        raw_todo = body.get("todo", False)
        if raw_todo is None:
            reopen_todo = False
        elif isinstance(raw_todo, bool):
            reopen_todo = raw_todo
        else:
            raise _bad_request("todo must be a boolean")

    state, raw, normalized = _find_ticket(client, keys, ticket_id)

    if action == "retitle":
        if state not in ("todo", "doing", "hold"):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="cannot retitle a finished ticket",
            )
        old_title = normalized["title"]
        stored = _stored_ticket_dict(raw, normalized)
        stored["title"] = new_title
        replacement = serialize_ticket(stored)
        _atomic_rewrite_ticket(client, key=keys[state], raw=raw, replacement=replacement)
        try:
            record_task_event(
                "retitle", id=normalized["id"], title=new_title, old_title=old_title,
                agent=agent, actor="api",
            )
            log_record("api", "task_retitled", destination=agent, task_id=normalized["id"], title=new_title, old_title=old_title)
        except Exception:
            pass
        return {"agent": agent, "state": state, "ticket": normalize_ticket(stored, state=state)}

    if action == "note":
        if state not in ("todo", "doing", "hold"):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="cannot note a finished ticket; reopen it first",
            )
        stored = _stored_ticket_dict(raw, normalized)
        notes = stored.get("notes", [])
        if not isinstance(notes, list):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="stored ticket has malformed notes")
        if len(notes) >= NOTES_MAX:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"ticket already has {NOTES_MAX} notes",
            )
        notes = list(notes)
        notes.append({"ts": now, "by": "api", "text": note_text})
        stored["notes"] = notes
        replacement = serialize_ticket(stored)
        _atomic_rewrite_ticket(client, key=keys[state], raw=raw, replacement=replacement)
        try:
            record_task_event("note", id=normalized["id"], title=normalized["title"], agent=agent, actor="api")
            log_record("api", "task_noted", destination=agent, task_id=normalized["id"], title=normalized["title"])
        except Exception:
            pass
        return {"agent": agent, "state": state, "ticket": normalize_ticket(stored, state=state)}

    if action == "hold":
        if state not in ("doing", "todo"):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"cannot hold ticket in state {state!r}",
            )
        ticket = dict(normalized)
        ticket["status"] = "hold"
        ticket["held_ts"] = now
        if reason is not None:
            ticket["hold_reason"] = reason
        _atomic_transition_ticket(
            client,
            source_key=keys[state],
            destination_key=keys["hold"],
            raw=raw,
            replacement=serialize_ticket(ticket),
        )
        try:
            record_task_event("hold", id=ticket["id"], title=ticket["title"], agent=agent, actor="api")
            log_record("api", "task_held", destination=agent, task_id=ticket["id"])
        except Exception:
            pass
        return {"agent": agent, "state": "hold", "ticket": ticket}

    if action == "cancel":
        if state == "done":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="cannot cancel a finished ticket",
            )
        ticket = dict(normalized)
        ticket["status"] = "cancelled"
        ticket["done_ts"] = now
        if reason is not None:
            notes = valid_notes(ticket.get("notes"))
            if len(notes) < NOTES_MAX:
                notes.append({"ts": now, "by": "api", "text": f"cancelled: {reason}"})
                ticket["notes"] = notes
        _atomic_transition_ticket(
            client,
            source_key=keys[state],
            destination_key=keys["done"],
            raw=raw,
            replacement=serialize_ticket(ticket),
        )
        try:
            record_task_event("cancel", id=ticket["id"], title=ticket["title"], agent=agent, actor="api")
            log_record("api", "task_cancelled", destination=agent, task_id=ticket["id"])
        except Exception:
            pass
        return {"agent": agent, "state": "done", "ticket": ticket}

    # action == "reopen"
    if state != "done":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"cannot reopen ticket in state {state!r}; only done or cancelled tickets can be reopened",
        )
    ticket = dict(normalized)
    previous = (
        "cancelled"
        if ticket.get("status") == "cancelled"
        else (f"done ({ticket['outcome']})" if ticket.get("outcome") else "done")
    )
    ticket["notes"] = valid_notes(ticket.get("notes")) + [
        {"ts": now, "by": "api", "text": f"reopened; was {previous}"}
    ]
    ticket["done_ts"] = None
    ticket["held_ts"] = None
    ticket.pop("outcome", None)
    ticket.pop("hold_reason", None)
    if reopen_todo:
        ticket["status"] = "todo"
        ticket["started_ts"] = None
        dest_state = "todo"
    else:
        ticket["status"] = "doing"
        ticket["started_ts"] = now
        dest_state = "doing"
    _atomic_transition_ticket(
        client,
        source_key=keys["done"],
        destination_key=keys[dest_state],
        raw=raw,
        replacement=serialize_ticket(ticket),
        require_destination_empty=not reopen_todo,
    )
    try:
        record_task_event("reopen", id=ticket["id"], title=ticket["title"], agent=agent, actor="api")
        log_record("api", "task_reopened", destination=agent, task_id=ticket["id"])
    except Exception:
        pass
    return {"agent": agent, "state": dest_state, "ticket": ticket}


def delete_board_ticket(
    client: Any, *, pod: str, tenant: str, agent: str, ticket_id: str
) -> dict[str, Any]:
    keys = _require_colleague_board(client, pod=pod, tenant=tenant, agent=agent)
    if not isinstance(ticket_id, str) or has_lone_surrogate(ticket_id) or not _TICKET_REF_RE.fullmatch(ticket_id):
        raise _bad_request("invalid ticket id")
    state, raw, ticket = _find_ticket(client, keys, ticket_id)
    if not client.lrem(keys[state], 1, raw):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="ticket changed while request was running; try again",
        )
    try:
        record_task_event("delete", id=ticket["id"], title=ticket["title"], agent=agent, actor="api")
        log_record("api", "task_deleted", destination=agent, task_id=ticket["id"])
    except Exception:
        pass
    return {"agent": agent, "id": ticket["id"], "state": state, "deleted": True}
