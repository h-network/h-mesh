"""Wave 3 REST API helpers: documents, federation (/coops, /offices), and task board writes.

All validation here is fail-closed, lone-surrogate-safe, secret-safe (never
echoing URLs, tokens, or unknown keys in error messages), and performs zero
outbound network calls.
"""
from __future__ import annotations

import base64
import hashlib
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
    reject_duplicate_keys,
    replace_top_level_title,
    serialize_ticket,
    valid_notes,
)
from lib.reply_correlation import is_valid_reply_id
from modules.api.schemas import BoardTicketMutationResponse

_COOP_TOKEN_ID_RE = re.compile(r"^[0-9a-f]{16}$")
_COOP_TOKEN_RE = re.compile(r"^coop\.[0-9a-f]{16}\.[A-Za-z0-9_-]{43}$")
_DOC_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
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
    """Return True if ``value`` (or any nested key/item) contains a lone UTF-16 surrogate.

    Uses an explicit stack rather than Python recursion so deeply nested JSON
    payloads never hit ``RecursionError``.
    """
    stack: list[Any] = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, str):
            try:
                current.encode("utf-8")
            except UnicodeEncodeError:
                return True
        elif isinstance(current, (list, tuple)):
            stack.extend(current)
        elif isinstance(current, dict):
            for key, item in current.items():
                stack.append(key)
                stack.append(item)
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


def _safe_json_loads(raw: Any, *, object_pairs_hook=None) -> Any:
    text = _safe_decode(raw)
    if text is None:
        return None
    try:
        return json.loads(text, object_pairs_hook=object_pairs_hook)
    except (ValueError, TypeError, RecursionError):
        return None


def _clean_str(value: Any) -> str | None:
    if not isinstance(value, str) or has_lone_surrogate(value):
        return None
    return value


def _clean_finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        num = float(value)
    except (OverflowError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _clean_nonneg_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    if value < 0 or value > 10**18:
        return None
    return value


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


def _parse_stored_doc_meta(raw_meta: Any, *, strict: bool) -> dict[str, Any] | None:
    """Validate stored ``docs.meta`` JSON and its projected fields."""
    if raw_meta is None:
        return {}
    parsed = _safe_json_loads(raw_meta)
    if not isinstance(parsed, dict):
        if strict:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="stored document metadata is malformed",
            )
        return None
    clean: dict[str, Any] = {}
    for field in ("filename", "mime_type", "author", "created"):
        val = parsed.get(field)
        if val is None:
            clean[field] = None
        else:
            checked = _clean_str(val)
            if checked is None:
                if strict:
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail="stored document metadata is malformed",
                    )
                return None
            clean[field] = checked
    raw_size = parsed.get("size")
    if raw_size is None:
        clean["size"] = None
    else:
        checked_size = _clean_nonneg_int(raw_size)
        if checked_size is None:
            if strict:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="stored document metadata is malformed",
                )
            return None
        clean["size"] = checked_size
    return clean


def _normalize_doc_row(doc_hash: str, meta: dict[str, Any], names: list[str]) -> dict[str, Any]:
    filename = _clean_str(meta.get("filename"))
    mime_type = _clean_str(meta.get("mime_type"))
    size = _clean_nonneg_int(meta.get("size"))
    author = _clean_str(meta.get("author"))
    created = _clean_str(meta.get("created"))
    clean_names = sorted(n for n in names if _clean_str(n))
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
    except doc_store.DocError:
        raise _bad_request(
            "invalid document name: must be 1-128 chars of letters, digits, '.', '_' or '-', "
            "starting with a letter or digit, and not a hex hash prefix"
        ) from None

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

    # Preflight existing duplicate metadata BEFORE doc_store.put so a corrupt
    # stored record fails cleanly without creating a partial alias in docs.names.
    docs_key, metas_key, _ = doc_store._keys(pod, tenant)
    candidate_hash = hashlib.sha256(data).hexdigest()
    existing_meta: dict[str, Any] | None = None
    if client.hexists(docs_key, candidate_hash):
        raw_existing_meta = client.hget(metas_key, candidate_hash)
        existing_meta = _parse_stored_doc_meta(raw_existing_meta, strict=True)

    try:
        doc_hash, created = doc_store.put(
            client,
            pod=pod,
            tenant=tenant,
            author="api",
            data=data,
            filename=name,
            mime_type=mime_type,
            name=name,
        )
    except doc_store.DocError:
        raise _bad_request("invalid document payload") from None

    meta_for_resp = existing_meta if (not created and existing_meta) else _parse_stored_doc_meta(
        client.hget(metas_key, doc_hash), strict=True
    )
    by = (meta_for_resp or {}).get("author") or "api"
    ts = (meta_for_resp or {}).get("created") or _now_iso_utc()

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
        if not hash_str:
            continue
        meta = _parse_stored_doc_meta(raw_meta, strict=False)
        if meta is None:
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

    docs_key, metas_key, names_key = doc_store._keys(pod, tenant)
    doc_hash: str | None = None
    if not has_scheme:
        raw_named = client.hget(names_key, stripped)
        if raw_named is not None:
            doc_hash = _safe_decode(raw_named)
            if not doc_hash:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="stored document reference is malformed",
                )

    if doc_hash is None:
        lower = bare.lower()
        if len(lower) < doc_store.MIN_PREFIX or not doc_store._HEX.fullmatch(lower):
            if not has_scheme:
                try:
                    doc_store.validate_name(bare)
                except doc_store.DocError:
                    raise _bad_request("invalid document reference") from None
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="document not found")
            raise _bad_request("invalid document reference")
        # Isolate non-UTF8, surrogate, or non-canonical (non-SHA-256) sibling keys in docs.
        matches: list[str] = []
        for raw_key in client.hkeys(docs_key) or []:
            key_str = _safe_decode(raw_key)
            if key_str is not None and _DOC_HASH_RE.fullmatch(key_str) and key_str.startswith(lower):
                matches.append(key_str)
        matches.sort()
        if not matches:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="document not found")
        if len(matches) > 1:
            raise _bad_request("ambiguous document reference")
        doc_hash = matches[0]

    raw_data = client.hget(docs_key, doc_hash)
    if raw_data is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="document not found")
    data = bytes(raw_data) if isinstance(raw_data, (bytes, bytearray)) else str(raw_data).encode("utf-8")

    meta = _parse_stored_doc_meta(client.hget(metas_key, doc_hash), strict=True) or {}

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


def _format_coop_row(token_id: Any, record: dict[str, Any]) -> dict[str, Any] | None:
    if record.get("revoked"):
        return None
    clean_id = _clean_str(token_id)
    participant = _clean_str(record.get("participant"))
    if not clean_id or not participant:
        return None
    raw_kinds = record.get("kinds")
    if raw_kinds is None:
        kinds: list[str] = []
    elif isinstance(raw_kinds, list):
        kinds = []
        for item in raw_kinds:
            cleaned_kind = _clean_str(item)
            if cleaned_kind is None:
                return None
            kinds.append(cleaned_kind)
    else:
        kinds = []
    created_ts = _clean_finite_float(record.get("created_ts"))
    created_at: str | None = None
    if created_ts is not None:
        try:
            created_at = datetime.fromtimestamp(created_ts, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        except (OverflowError, OSError, ValueError):
            created_at = None
    return {
        "id": clean_id,
        "participant": participant,
        "kinds": kinds,
        "created_at": created_at,
        "created_ts": created_ts,
    }


def list_active_coops(client: Any, *, pod: str, tenant: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for raw_id, raw_val in (client.hgetall(coop_tokens.coop_tokens_key(pod, tenant)) or {}).items():
        token_id = _safe_decode(raw_id)
        if not token_id:
            continue
        record = _safe_json_loads(raw_val)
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
    try:
        revoked = coop_tokens.revoke(client, pod, tenant, token_id)
    except (ValueError, TypeError, RecursionError, UnicodeError):
        revoked = False
    if not revoked:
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
        rec = _safe_json_loads(raw_val)
        if not isinstance(rec, dict):
            continue
        url = _clean_str(rec.get("url"))
        participant = _clean_str(rec.get("participant"))
        if not url or not participant:
            continue
        raw_added_by = rec.get("added_by")
        if raw_added_by is None:
            added_by = None
        else:
            added_by = _clean_str(raw_added_by)
            if added_by is None:
                continue
        raw_added_ts = rec.get("added_ts")
        if raw_added_ts is None:
            added_ts = None
        else:
            added_ts = _clean_str(raw_added_ts)
            if added_ts is None:
                continue
        rows.append(
            {
                "name": name,
                "url": url,
                "participant": participant,
                "added_by": added_by,
                "added_ts": added_ts,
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
    if not isinstance(raw_token, str) or not _COOP_TOKEN_RE.fullmatch(raw_token):
        raise _bad_request("token must be a cooperation token of the form coop.<16 hex>.<43 chars>")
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


def _safe_normalize_ticket(raw: Any, *, state: str) -> dict[str, Any] | None:
    try:
        return normalize_ticket(raw, state=state)
    except (BoardError, ValueError, TypeError, RecursionError, OverflowError, UnicodeError):
        return None


def _assert_serializable_ticket(ticket: dict[str, Any], *, agent: str, state: str) -> None:
    """Validate projected ticket with the actual response model BEFORE mutating Redis."""
    if has_lone_surrogate(ticket):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="stored ticket is malformed and cannot be updated",
        )
    try:
        json.dumps(ticket, allow_nan=False).encode("utf-8")
        BoardTicketMutationResponse(
            agent=agent,
            state=state,
            ticket=ticket,
        ).model_dump_json()
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="stored ticket is malformed and cannot be updated",
        ) from None


def _board_state_holding(client: Any, keys: dict[str, str], ticket_id: str) -> str | None:
    for state in ("todo", "doing", "hold", "done"):
        for raw in client.lrange(keys[state], 0, -1) or []:
            ticket = _safe_normalize_ticket(raw, state=state)
            if ticket is not None and ticket["id"] == ticket_id:
                return state
    return None


def _find_ticket(client: Any, keys: dict[str, str], reference: str) -> tuple[str, Any, dict[str, Any]]:
    matches: list[tuple[str, Any, dict[str, Any]]] = []
    for state in ("todo", "doing", "hold", "done"):
        for raw in client.lrange(keys[state], 0, -1) or []:
            ticket = _safe_normalize_ticket(raw, state=state)
            if ticket is not None and ticket["id"].startswith(reference):
                matches.append((state, raw, ticket))
    if not matches:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="ticket not found")
    if len(matches) > 1:
        exact = [m for m in matches if m[2]["id"] == reference]
        if len(exact) == 1:
            return exact[0]
        raise _bad_request("ambiguous ticket id")
    return matches[0]


def _atomic_rewrite_ticket(client: Any, *, key: str, raw: Any, replacement: str | bytes) -> None:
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


def _parse_stored_ticket_strict(raw: Any) -> dict[str, Any]:
    """Parse stored ticket JSON refusing duplicate keys at any object level (matching office note)."""
    text = _safe_decode(raw)
    if text is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="stored ticket is malformed and cannot be updated",
        )
    try:
        parsed = json.loads(text, object_pairs_hook=reject_duplicate_keys)
    except (BoardError, ValueError, TypeError, RecursionError):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="stored ticket is malformed and cannot be updated",
        ) from None
    if not isinstance(parsed, dict):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="stored ticket is malformed and cannot be updated",
        )
    return parsed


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
        try:
            replacement = replace_top_level_title(raw, new_title)
        except BoardError:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="stored ticket is malformed and cannot be updated",
            ) from None
        projected = _safe_normalize_ticket(replacement, state=state)
        if projected is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="stored ticket is malformed and cannot be updated",
            )
        _assert_serializable_ticket(projected, agent=agent, state=state)
        _atomic_rewrite_ticket(client, key=keys[state], raw=raw, replacement=replacement)
        try:
            record_task_event(
                "retitle", id=normalized["id"], title=new_title, old_title=old_title,
                agent=agent, actor="api",
            )
            log_record("api", "task_retitled", destination=agent, task_id=normalized["id"], title=new_title, old_title=old_title)
        except Exception:
            pass
        return {"agent": agent, "state": state, "ticket": projected}

    if action == "note":
        if state not in ("todo", "doing", "hold"):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="cannot note a finished ticket; reopen it first",
            )
        stored = _parse_stored_ticket_strict(raw)
        if has_lone_surrogate(stored):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="stored ticket is malformed and cannot be updated",
            )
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
        projected = _safe_normalize_ticket(stored, state=state)
        if projected is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="stored ticket is malformed and cannot be updated",
            )
        _assert_serializable_ticket(projected, agent=agent, state=state)
        try:
            replacement = serialize_ticket(stored)
        except (TypeError, ValueError, OverflowError, RecursionError):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="stored ticket is malformed and cannot be updated",
            ) from None
        _atomic_rewrite_ticket(client, key=keys[state], raw=raw, replacement=replacement)
        try:
            record_task_event("note", id=normalized["id"], title=normalized["title"], agent=agent, actor="api")
            log_record("api", "task_noted", destination=agent, task_id=normalized["id"], title=normalized["title"])
        except Exception:
            pass
        return {"agent": agent, "state": state, "ticket": projected}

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
        _assert_serializable_ticket(ticket, agent=agent, state="hold")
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
        _assert_serializable_ticket(ticket, agent=agent, state="done")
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
    _assert_serializable_ticket(ticket, agent=agent, state=dest_state)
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
    if has_lone_surrogate(ticket.get("id")):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="stored ticket is malformed and cannot be updated",
        )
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
