import asyncio
import base64
import hashlib
import hmac
import ipaddress
import json
import logging
import math
import os
import re
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from datetime import datetime, timezone
from typing import Any

import redis
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_redoc_html, get_swagger_ui_html
from fastapi.openapi.utils import get_openapi
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool

from core.channels import DeadLetter, send
from core.envelope import EnvelopeError, parse, parse_for_switch, resolve_destination
from core.keys import (
    ingress_stalled_key,
    prefix,
    receive_undeliverable_key,
    receive_unresolved_key,
    validate_segment,
)
from core.registry import COLLEAGUE_PORT_TYPES, CONTEXT_MEMORY_PORT_TYPES, is_member, members, port_type
from lib.chat_memory import TTL_SECONDS_MAX as CHAT_MEMORY_TTL_SECONDS
from lib.chat_memory import ChatMemory
from lib import openshell_clusters, port_switch, provider_config
from lib.profile_env import list_cli_accounts
from lib.run_control import CANCEL_TTL_SECONDS, cancel_key
from lib.vector_memory import (
    MAX_REQUEST_BYTES as MEMORY_MAX_REQUEST_BYTES,
    MAX_TEXT_CHARS as MEMORY_MAX_TEXT_CHARS,
    MAX_TTL_SECONDS as MEMORY_MAX_TTL_SECONDS,
    SOCKET_NAME as MEMORY_SOCKET_NAME,
    MemoryClient,
    VectorMemoryStore,
    agent_scope,
    chunk_text,
    clean_text,
    format_untrusted_recall,
)
from core.receipts import trace as trace_delivery
from modules.office.usage_report import collect_usage, finite_number, load_record as _json_record, parse_timestamp
from modules.tmux.context_monitor import read_agent_context
from . import capabilities, idempotency, schemas, wave3
from .agui import (
    MAX_PROMPT_BYTES as AGUI_MAX_PROMPT_BYTES,
    AgUiEventTranslator,
    AgUiInputError,
    format_agui_sse,
    parse_run_agent_input,
)
from lib import audit as audit_store
from lib.coop_tokens import TOKEN_PREFIX as COOP_TOKEN_PREFIX
from lib.coop_tokens import diagnose as diagnose_coop_token
from lib.coop_tokens import verify as verify_coop_token
from lib.device_pairing import (
    PAIR_PATH,
    MAX_BODY_BYTES as PAIR_MAX_BODY_BYTES,
    DeviceStore,
    PairedDevice,
    PairingError,
    PairingManager,
    invalid_request as pair_invalid_request,
    leaf_cert_sha256,
    parse_pair_request,
    unavailable as pair_unavailable,
)

DEFAULT_ENVELOPE_MAX_BYTES = 1_048_576
# Comfortably under both clients/telegram/bot.py's 90s idle-read timeout and
# the shortest idle disconnect observed in the field (~5-7s on a real
# install; see modules/api/README.md for what was and wasn't confirmed as
# the cause). Module-level so a test can shrink it without waiting out a
# real multi-second interval.
SSE_KEEPALIVE_INTERVAL_S = 3.0
# The idle-poll interval in _stream_response's event_generator: one Redis
# XRANGE per open connection every SSE_POLL_INTERVAL_S, whether or not
# anything is queued -- looks like an obvious rate to tighten on sight.
# Measured before touching it (2026-09-02, on a real server against real
# Redis, not reasoned about -- docker-stats CPU, Redis COMMANDSTATS
# calls/usec, and a separate client's PING round-trip latency, each
# checked at 1/20/100 concurrent idle streams): scales exactly linearly
# at ~10 XRANGE/sec per idle stream (confirmed at 1, 20, and 100
# concurrent streams), Redis-side execution cost sub-2-microseconds per
# call at every scale tested, redis-py's connection pool multiplexes many
# streams onto few actual connections (100 concurrent streams used 13,
# not 100), and a separate client's PING round-trip latency was
# unaffected at mean/p50 even at 100 concurrent streams (p99 tail rose to
# ~430us from a ~170us baseline -- still sub-millisecond). Redis container
# CPU: 0.21% baseline to 2.88% at 100 concurrent streams.
# THE ASSUMPTION THIS RESTS ON IS A NUMBER, NOT AN ARCHITECTURE: the total
# count of concurrently open SSE responses against this server, summed
# across every tab, panel, and process, stays around 10 in practice (one
# telegram bot process plus roughly three open console tabs at three
# streams each -- activity, alerts, messages, one ResumableFeed each, see
# clients/web/app.js) -- not hundreds. That reference count already
# includes the three-per-tab reality, it does not exclude it. 100 was
# tested as roughly 10x that reference count, deliberately, to leave
# margin -- it is the top of what was actually measured, not a discovered
# capacity limit; nothing above 100 was tried.
# IF THE REAL TOTAL IS CLIMBING TOWARD THE EDGE OF THAT MEASURED RANGE --
# however it gets there: more console tabs open at once than assumed here,
# more feeds/panels added per tab, a stream opened per agent within a
# client instead of one shared feed, or tenant concurrency otherwise
# climbing toward the 100s -- stop and count the actual number of
# concurrently open streams, and if it's approaching 100, re-run this
# measurement first, same method (docker-stats CPU, Redis COMMANDSTATS
# calls/usec, a separate client's PING latency) at that concurrency. Don't
# assume linear-but-cheap stays cheap at 10x the scale it was last measured
# at; it stays linear,
# which is not the same thing.
SSE_POLL_INTERVAL_S = 0.1
AGUI_RUN_TIMEOUT_S = float(os.getenv("AGUI_RUN_TIMEOUT_S", "3600"))
AGUI_FAILURE_CHECK_INTERVAL_S = 0.5
AGUI_REPLY_WAIT_S = float(os.getenv("AGUI_REPLY_WAIT_S", "2.0"))
# A cooperation token (lib/coop_tokens.py) may send only to a concrete agent,
# never to these fixed doors or to a broadcast, and never to an api client's
# mailbox or the lifecycle "host" port (port_type "office").
COOP_FORBIDDEN_DESTINATIONS = frozenset({"all", "host", "api"})
COOP_FORBIDDEN_DESTINATION_TYPES = frozenset({"api", "office"})
# Cooperation tokens re-check revocation on open streams at this interval.
COOP_STREAM_RECHECK_INTERVAL_S = 1.0
# Names POST /agents (the Web UI's hire) refuses: the fixed participants and
# the daemons' own addresses. They are not agents a person can enrol, whatever
# the segment rule says.
RESERVED_AGENT_NAMES = frozenset({"host", "api", "relay", "all", "switch", "watchdog", "office"})
FIXED_PARTICIPANTS = frozenset({"host", "api", "relay"})
HIRE_CLIS = ("claude", "codex", "agy", "grok")
HIRE_PORT_TYPES = ("headless", "tmux", "openshell")
# Ports that publish live run events (`runs.stream`) and poll `lib.run_control` cancel markers.
LIVE_RUN_PORT_TYPES = ("headless", "openshell")
HIRE_EFFORTS = ("low", "medium", "high")
_HIRE_KEYS = frozenset({"name", "cli", "port_type", "provider", "profile", "model", "effort", "cwd", "cluster"})
_CLUSTER_KEYS = frozenset({"name", "endpoint", "tls_ca", "tls_cert", "tls_key", "bearer_token_env", "image", "policy_json", "description"})
_SWITCH_PORT_BODY_KEYS = frozenset({"port_type", "model", "effort"})
# Lifecycle kinds that must not interleave with a live port swap of their target agent.
_SWAP_EXCLUSIVE_KINDS = frozenset({"PauseAgent", "ResumeAgent", "StopAgent", "SwitchPort"})
_COOP_POST_RE = re.compile(r"^/agents/([^/]+)/envelopes$")
_COOP_READ_RE = re.compile(r"^/agents/([^/]+)/messages(?:/stream)?$")
WHOAMI_PATH = "/whoami"
# What a paired device (lib/device_pairing.py) may call: method and a full-match path pattern. Everything
# else is 403 before any handler runs. A device is a person's phone, not the operator: it never hires or
# retires, never reaches providers, cooperations, offices, the audit, the dead letters or the memory
# writes. Envelopes are further limited in `_enforce_device_post`.
_A = r"[^/]+"
_DEVICE_ROUTES = tuple(
    (method, re.compile(pattern))
    for method, patterns in {
        "GET": (
            r"/health", r"/whoami", r"/capabilities", r"/agents", rf"/agents/{_A}", r"/messages", r"/messages/stream",
            rf"/agents/{_A}/messages", rf"/agents/{_A}/messages/stream", r"/events/stream", rf"/deliveries/{_A}",
            r"/board", rf"/agents/{_A}/board", r"/alerts", r"/alerts/stream", r"/usage", rf"/agents/{_A}/usage",
            rf"/agents/{_A}/activity", rf"/agents/{_A}/activity/stream", rf"/agents/{_A}/runs/stream",
            rf"/agents/{_A}/contexts", rf"/agents/{_A}/contexts/{_A}", r"/documents", rf"/documents/{_A}",
            rf"/documents/{_A}/raw", rf"/agents/{_A}/memory/search", r"/memory/search",
        ),
        "POST": (
            rf"/agents/{_A}/board", rf"/agents/{_A}/runs/{_A}/cancel", rf"/agents/{_A}/ag-ui", rf"/agents/{_A}/envelopes",
        ),
        "PATCH": (rf"/agents/{_A}/board/{_A}",),
        "DELETE": (rf"/agents/{_A}/board/{_A}", rf"/agents/{_A}/contexts/{_A}"),
    }.items()
    for pattern in patterns
)
DEVICE_KINDS = capabilities.DEVICE_KINDS
# A device may pause or resume an agent (the lifecycle door `host`), never start or stop one.
DEVICE_LIFECYCLE_KINDS = frozenset({"PauseAgent", "ResumeAgent"})
CAPABILITIES_PATH = "/capabilities"
WHOAMI_API_VERSION = 1
# GET .../memory/search and the memory writes wait for the indexer's one encoder; the capabilities
# probe must stay cheap, so it waits far less.
MEMORY_READ_TIMEOUT_S = 30.0
MEMORY_PROBE_TIMEOUT_S = 1.0
MEMORY_QUERY_MAX_CHARS = 2000
MEMORY_SEARCH_LIMIT_MAX = 50
_MEMORY_WRITE_KEYS = frozenset({"text", "source_id", "ttl_seconds"})


class ReasonedHTTPException(HTTPException):
    """An HTTPException whose JSON body also carries a top-level ``reason``."""

    def __init__(self, status_code: int, detail: str, reason: str) -> None:
        super().__init__(status_code=status_code, detail=detail)
        self.reason = reason


async def _reasoned_http_exception_handler(_request: Request, exc: ReasonedHTTPException) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail, "reason": exc.reason},
        headers=getattr(exc, "headers", None),
    )
ATTACHMENT_MAX_BYTES = 10_485_760
ATTACHMENT_BASE64_MAX_BYTES = 4 * math.ceil(ATTACHMENT_MAX_BYTES / 3)
ATTACHMENT_FILENAME_MAX_BYTES = 255
ATTACHMENT_MIME_TYPE_MAX_BYTES = 255
ATTACHMENT_CAPTION_MAX_BYTES = 65_536
ATTACHMENT_MIME_TYPE_RE = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*$"
)


@dataclass(frozen=True)
class ApiSettings:
    pod: str
    tenant: str
    redis_url: str = "redis://127.0.0.1:6379/0"
    api_token: str | None = None
    api_bind: str = "127.0.0.1"
    api_port: int = 8080
    api_tls_cert: str | None = None
    api_tls_key: str | None = None
    api_published: bool = False
    api_cors_origins: tuple[str, ...] = ()

    @classmethod
    def from_env(cls) -> "ApiSettings":
        origins = os.getenv("API_CORS_ORIGINS", "")
        return cls(
            pod=os.environ["POD"],
            tenant=os.environ["TENANT"],
            redis_url=os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
            api_token=os.getenv("API_TOKEN") or None,
            api_bind=os.getenv("API_BIND", "127.0.0.1"),
            api_port=int(os.getenv("API_PORT", "8080")),
            api_tls_cert=os.getenv("API_TLS_CERT") or None,
            api_tls_key=os.getenv("API_TLS_KEY") or None,
            api_published=os.getenv("API_PUBLISHED") == "1",
            api_cors_origins=tuple(o.strip() for o in origins.split(",") if o.strip()),
        )

    def validate(self) -> None:
        if not self.api_token:
            if not _is_loopback(self.api_bind):
                raise RuntimeError("API_TOKEN is required when API_BIND is not loopback")
            raise RuntimeError("API_TOKEN is required")
        if not _is_loopback(self.api_bind) and not _plaintext_allowed():
            if not (self.api_tls_cert and self.api_tls_key):
                raise RuntimeError("API_TLS_CERT and API_TLS_KEY are required when API_BIND is not loopback")
        if bool(self.api_tls_cert) != bool(self.api_tls_key):
            raise RuntimeError("Both API_TLS_CERT and API_TLS_KEY must be provided for TLS")


def _plaintext_allowed() -> bool:
    """Whether something outside this process has already judged the exposure.

    ⚠ A bind is not an exposure. Inside a container the doors bind `0.0.0.0` by
    design (`Dockerfile`) — publishing is the deliberate act, and the port
    mapping that decides it is invisible from in here. So the entrypoint judges
    publication and sets this when plaintext cannot leave the host, or when the
    operator has acknowledged that it can. Outside a container nobody has
    judged anything and the bind is the exposure, which is why the default is
    to refuse. See `LLD-container` §3.
    """
    return os.getenv("H_MESH_ALLOW_PLAINTEXT") == "1"


def _is_loopback(bind: str) -> bool:
    host = bind.strip("[]")
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _decode(value: Any) -> Any:
    return value.decode() if isinstance(value, bytes) else value


def _discover_accounts(clis: Any) -> dict[str, list[str]]:
    """Account names h-agent can use on this host, per CLI. Names only: no path, token or login state.

    A read-only listing of two directory trees (`lib.profile_env.list_cli_accounts`). Anything
    unexpected, a home that cannot be resolved included, answers just `["default"]` for that CLI
    rather than failing the route.
    """
    found: dict[str, list[str]] = {}
    for cli in clis:
        try:
            found[cli] = list_cli_accounts(cli)
        except Exception:
            found[cli] = ["default"]
    return found


def _clean_text(value: Any) -> str | None:
    """Stored text as a JSON-safe string, or None if it is not one.

    Redis holds whatever an agent or an old build wrote: bytes that are not UTF-8,
    or text with a lone surrogate (which JSON encoding refuses), must cost the one
    field they sit in, never a whole listing.
    """
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(value, str):
        return None
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return value


def _decode_entry(value: Any) -> Any:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return value
    return value


def _canonical_envelope(envelope: dict[str, Any]) -> bytes:
    """The exact bytes a client must HMAC to sign a request.

    Excludes `sig` itself (it cannot sign itself); everything else, including
    `kid`, is covered so a valid signature cannot be replayed under a
    different declared key.
    """
    signable = {key: value for key, value in envelope.items() if key != "sig"}
    return json.dumps(signable, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _verify_client_signature(
    client: Any,
    *,
    pod: str,
    tenant: str,
    as_client: str,
    kid: Any,
    sig: Any,
    envelope: dict[str, Any],
) -> bool:
    if not isinstance(kid, str) or not kid or not isinstance(sig, str) or not sig:
        return False
    try:
        hmac_keys_key = prefix(pod, tenant, as_client, "hmac-keys")
    except KeyError:
        return False
    raw_record = client.hget(hmac_keys_key, kid)
    if not raw_record:
        return False
    try:
        record = json.loads(_decode(raw_record))
        secret = record["secret"]
    except (json.JSONDecodeError, TypeError, KeyError):
        return False
    if not isinstance(secret, str):
        return False
    expected = hmac.new(secret.encode("utf-8"), _canonical_envelope(envelope), hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig)


def _validate_attachment_payload(payload: Any) -> None:
    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment payload: must be an object",
        )
    required_keys = {"filename", "mime_type", "content_base64"}
    allowed_keys = {"filename", "mime_type", "content_base64", "caption"}
    payload_keys = set(payload.keys())
    if not required_keys.issubset(payload_keys) or not payload_keys.issubset(allowed_keys):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment payload schema: filename, mime_type, and content_base64 are required; caption is optional; no other fields are allowed",
        )

    filename = payload["filename"]
    mime_type = payload["mime_type"]
    content_base64 = payload["content_base64"]
    caption = payload.get("caption")

    if not isinstance(filename, str) or not isinstance(mime_type, str) or not isinstance(content_base64, str):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment payload: filename, mime_type, and content_base64 must be strings",
        )
    if caption is not None and not isinstance(caption, str):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment payload: caption must be a string",
        )

    try:
        filename_bytes = filename.encode("utf-8")
    except UnicodeEncodeError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment filename: must be valid UTF-8",
        )
    if len(filename_bytes) < 1 or len(filename_bytes) > ATTACHMENT_FILENAME_MAX_BYTES:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment filename: must be non-empty and at most 255 UTF-8 bytes",
        )
    if filename in {".", ".."}:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment filename: '.' and '..' are not permitted",
        )
    if "/" in filename or "\\" in filename:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment filename: path separators are not permitted",
        )
    if any(ord(c) < 32 or ord(c) == 127 for c in filename):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment filename: control characters and NUL are not permitted",
        )

    try:
        mime_bytes = mime_type.encode("ascii")
    except UnicodeEncodeError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment mime_type: must be ASCII",
        )
    if len(mime_bytes) > ATTACHMENT_MIME_TYPE_MAX_BYTES or not ATTACHMENT_MIME_TYPE_RE.fullmatch(mime_type):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment mime_type: must be at most 255 ASCII bytes matching type/subtype grammar",
        )

    if caption is not None:
        try:
            caption_bytes = caption.encode("utf-8")
        except UnicodeEncodeError:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="invalid attachment caption: must be valid UTF-8",
            )
        if len(caption_bytes) > ATTACHMENT_CAPTION_MAX_BYTES:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="invalid attachment caption: exceeds maximum size of 65,536 UTF-8 bytes",
            )

    try:
        b64_ascii = content_base64.encode("ascii")
    except UnicodeEncodeError:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="invalid attachment content_base64: must be valid ASCII standard base64",
        )
    if len(b64_ascii) > ATTACHMENT_BASE64_MAX_BYTES:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="attachment content_base64 exceeds maximum allowed encoded size",
        )
    try:
        decoded_bytes = base64.b64decode(b64_ascii, validate=True)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"invalid attachment content_base64: {exc}",
        ) from exc
    if len(decoded_bytes) > ATTACHMENT_MAX_BYTES:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="decoded attachment exceeds maximum size limit of 10MB (10,485,760 bytes)",
        )


def _render_restdoc_html(app: FastAPI) -> str:
    path_meta = {
        "/health": {
            "desc": "Liveness check. Returns status ok.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/health',
        },
        "/whoami": {
            "desc": "Who this token is: office, bound participant (null for the office-wide token), allowed kinds. 401 carries a top-level reason: revoked, unknown_token or participant_not_enrolled. Also reachable with a cooperation token.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/whoami',
        },
        "/agents/{agent}/audit": {
            "desc": "Action audit (#27). POST stores one JSON record of what the agent did (secrets masked server-side, 8 KiB cap, 202 {id}); GET reads them (`?after=<cursor>`, `limit`). Not tamper-evident: see the README.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -d \'{"tool":"Bash","args":"ls","exit":0}\' http://localhost:8080/agents/sme-2/audit',
        },
        "/capabilities": {
            "desc": "What this office and this token can do, with no side effects: `{backend: \"mesh\", api_version, office, instance_id, session_scope: \"target\", caller: {role, participant, kinds}, grants: {office_grants, target_grants_by_port_type}, limits}`, plus `accounts` for the operator only: each CLI (claude, codex, grok, agy) to the h-agent account names on this host, `default` first, names only (absent for a cooperation token). `limits` carries the real byte caps (prompt, envelope, attachment, document) and the memory-history bounds for the office-wide token; a cooperation token gets only `envelope_bytes` and nulls, and only `submit` grants (and only if its kinds include `Message`). A cooperation token whose participant is no longer enrolled gets 401 with a top-level `reason` of `participant_not_enrolled`. Also reachable with a cooperation token (which never gets `accounts` or `memory`). For the operator, `grants.office_grants` includes `memory` and `memory: {available}` says whether the memory indexer answered a ping just now (a cheap probe that never errors).",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/capabilities',
        },
        "/agents": {
            "desc": "GET: all enrolled agents from the tenant registry (`agents` names, plus `agent_details`: port_type, cli and provider name per agent, plus presence, paused, delivery_unverified, model, effort, capabilities (the delivery paths and what a target supports, `tuning.accounts` being the host's account names for the agent's CLI; null for non-colleague participants) and `context` (latest interactive tmux `h-agent session info` telemetry `{session_id, context_tokens, estimated, observed_at, step_index?}`, else null) -- never a provider URL or token), plus `lead`, the office lead's name (null when none is registered or the stored value is not an enrolled colleague; each `agent_details[]` entry carries `lead: true` for exactly that agent), plus `switching` per agent (`{from, to, since, stream_id}` while a live port swap runs, else null), plus `cluster` per agent (an `openshell` agent's bound cluster name, `default` for the env-backed gateway; null for every other port type), plus `events_cursor`, the newest `/events/stream` id read before the snapshot (null if that stream is empty or its newest id cannot be read: then omit `after`, never send a blank one; otherwise open `/events/stream?after=` it). POST: hire an agent (`{name, cli, port_type, provider, profile, model, effort, cwd, cluster}`; `cluster` names a registered OpenShell cluster (`GET /clusters`), only with `port_type: openshell`, `400` otherwise or when unknown, omitted = the env-backed default) by queueing a StartAgent for the host; 202 `{agent, port_type, cli, stream_id}`, 409 if already enrolled, 400 on an invalid field.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/agents',
        },
        "/clusters": {
            "desc": "Named remote OpenShell clusters (operator token only; a paired device or cooperation token is `403`; grant `clusters`). GET: `{clusters: [{name, source, endpoint, tls_mode, has_bearer_token, image, has_policy, description, agent_count}]}` -- the env-backed `default` gateway first (`source: \"env\"`, only when `OPENSHELL_GATEWAY_ENDPOINT` is set), then each registered cluster (`source: \"registry\"`); a stored row that fails validation is `{name, source, valid: false, error}` and can be cleared with DELETE. `tls_mode` is `mtls`, `tls` or `plaintext-loopback`; an unusable `default` (env gateway breaking the same fail-closed TLS rules) is `{name, source, endpoint, agent_count, valid: false, error}`. Never a file path, token or token variable name. POST `{name, endpoint, tls_ca?, tls_cert?, tls_key?, bearer_token_env?, image?, policy_json?, description?}` -> `201` with the redacted summary: `endpoint` is bare `host:port` (no `http://`/`https://`); a non-loopback endpoint needs `tls_ca`, and `tls_cert` + `tls_key` come together (mTLS); TLS paths are absolute, symlink-free regular files on the host and `tls_key` must be mode 0600; `bearer_token_env` is the NAME of a host variable matching `OPENSHELL_CLUSTER_TOKEN_[A-Z0-9_]+` (the token itself is never accepted or stored); `400` invalid, `409` name taken or 32 clusters registered. Agents are bound to a cluster with `cluster` on `POST /agents`.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"name":"dc-a","endpoint":"172.16.1.29:17670","tls_ca":"/etc/h/dc-a/ca.pem","tls_cert":"/etc/h/dc-a/client.pem","tls_key":"/etc/h/dc-a/client.key"}\' http://localhost:8080/clusters',
        },
        "/clusters/{name}": {
            "desc": "DELETE: unregister a cluster (operator token only) -> `{deleted: name}`; `404` unknown, `409` while an enrolled agent is still bound to it, `400` for `default` (it comes from `OPENSHELL_GATEWAY_*`). The check and the delete are one atomic step.",
            "curl": 'curl -X DELETE -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/clusters/dc-a',
        },
        "/providers": {
            "desc": "GET: the configured local model providers (name, url, model, small_model, has_token). Never a token value; an inherited URL that is not a valid endpoint reads `(invalid)`. POST: add or update a runtime provider `{name, url, model, small_model?, token?}` (the token is write-only; errors never echo the URL or token) -> `201` created / `200` updated, body is the redacted provider plus `existed`. No endpoint probe is made. Operator token only.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"name":"local","url":"http://10.0.0.5:8000","model":"qwen"}\' http://localhost:8080/providers',
        },
        "/agents/{agent}/port": {
            "desc": "POST (operator token only; a paired device or cooperation token is `403`): move a colleague between the `tmux` and `headless` ports without retiring it, by queueing a SwitchPort for the host. Body `{port_type: \"headless\"|\"tmux\", model?, effort?}` (no other field; `model`/`effort` only with `headless`, and omitting them CLEARS the model/effort rather than keeping the old ones; with `tmux` they are `400`). `202 {agent, from_port_type, port_type, stream_id}`; `404` unknown agent; `409` already on that port type, not a tmux/headless colleague, a custom `cwd` (to tmux) or `swap_in_progress` (a swap is already running; also the answer of `DELETE /agents/{agent}` and PauseAgent/ResumeAgent/StopAgent while it runs). Optional `Idempotency-Key` (24 h, as for envelopes). The agent keeps its incarnation, board, workspace, private memory and lead; the swap waits for its active turn (never killing it) up to `SWITCH_PORT_DRAIN_TIMEOUT_S`, default 60 s. Progress: `GET /agents` / `GET /agents/{agent}` carry `switching: {from, to, since, stream_id}` (null otherwise) and `/events/stream` an `event: presence` frame with `switching` at start and `switching: null` at the end. Outcome: `GET /deliveries/{stream_id}` is `delivered`, or `failed` with `reason` `drain_timeout` (the agent is untouched), `invalid_state` or `host_error`. WARNING: tmux -> headless discards unsent keystrokes and any pending permission prompt in the live pane.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"port_type":"headless","model":"sonnet","effort":"high"}\' http://localhost:8080/agents/sme-2/port',
        },
        "/providers/{name}": {
            "desc": "DELETE: remove a runtime provider (an inherited one is hidden) -> `{removed}`; `404` if none is configured. Agents bound to it dead-letter their next message rather than fall back to the vendor. Operator token only.",
            "curl": 'curl -X DELETE -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/providers/local',
        },
        "/deliveries/{stream_id}": {
            "desc": "Where a sent message is, read-only (`h-mesh delivery`): `{stream_id, state, locations[], confirmation?, reason}` (`reason` is null except for a failed SwitchPort, see `/agents/{agent}/port`) with `state` one of queued, delivering, delivered, failed, unresolved, partial (a broadcast whose copies are at different stages), unknown. `stream_id` is the 32-character lowercase hex id a POST returned; anything else is `400`. Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/deliveries/0123456789abcdef0123456789abcdef',
        },
        "/agents/{agent}/dead": {
            "desc": "The agent's most recent dead-lettered envelopes, newest first, each summarised (`valid`, `stream_id`, `kind`, `source`, `destination`, `text` cut at 500 characters); an entry that does not parse is reported with `valid: false`, its error and a short preview instead of failing the call. `limit` 1-200 (default 50); `depth` is the full queue length. Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/sme-2/dead?limit=20"',
        },
        "/usage": {
            "desc": "Token usage across the office, the data of `h-mesh usage --json`: `rows` (tmux agents, priced when a rate is known), `headless` (native counters per agent/cli/model, never priced), `total_usd` and a per-agent `by_agent` summary. `since=<ISO-8601>` drops older records (`400` if unparseable). Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/usage?since=2026-06-01T00:00:00Z"',
        },
        "/agents/{agent}/usage": {
            "desc": "An agent's recent raw `headless.usage` runs, newest first, with summed native counters over the returned runs (`limit` 1-500, default 50). An agent with no recorded runs (including tmux agents) returns an empty list. Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/sme-2/usage?limit=10"',
        },
        "/messages": {
            "desc": "The office-wide message feed: every Message the switch forwarded, one entry per concrete destination, newest last (`{ts, stream_id, correlation_id, in_reply_to, source, destination, context, text}`), capped at about 1000 entries. Cursor catch-up with `?after=<cursor>` and `limit`. Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/messages?after=1723150000000-0&limit=50"',
        },
        "/agents/{agent}/runs/stream": {
            "desc": "SSE of a headless or openshell agent's live run events (`event: run`; `run.started`, `assistant.delta`, `assistant.message`, `tool.started`, `tool.completed` and one terminal `run.completed` / `run.failed` / `run.cancelled`), each `{ts, agent, stream_id, correlation_id, context, run_id, sequence, type, text?, tool?, call_id?, status?, duration_ms?, usage?, error?}`; never tool arguments, raw output or the final response. `after=<cursor>` or `Last-Event-ID` resumes, `stream_id=<32 hex>` narrows it to one message. Operator token only; `400` for an agent that is not headless or openshell.",
            "curl": 'curl -N -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/sme-2/runs/stream?stream_id=0123456789abcdef0123456789abcdef"',
        },
        "/agents/{agent}/runs/{run_id}/cancel": {
            "desc": "POST: ask the headless or openshell port to stop a live run, by h-agent `run_id` or the message's `stream_id`. `202 {agent, run_id, status: \"cancel_requested\"}`; the request is a 300-second marker the port polls, then it terminates the run (headless: its process group; openshell: the exec RPC is cancelled), publishes `run.cancelled`, commits no memory and dead-letters the message as cancelled (the sender gets the usual failure notice, never a fabricated reply). Headless and openshell agents only (`400` otherwise). Operator token only.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/agents/sme-2/runs/0123456789abcdef0123456789abcdef/cancel',
        },
        "/agents/{agent}/ag-ui": {
            "desc": "POST: zero-dependency AG-UI 1.0 (`RunAgentInput`) HTTP/SSE adapter for headless and openshell agents (OpenBot, CopilotKit, AG-UI 1.0 clients). Maps `threadId` deterministically to server-managed ChatMemory (`agui-<24 hex>`); requires the final entry in `messages` to have `role == 'user'` (rejects trailing `tool`/`assistant`/non-user continuations with `400` instead of replaying stale user turns). Snapshots `runs.stream` and `api:inbox` before sending, streams AG-UI 1.0 `data: <json>\\n\\n` events (`RUN_STARTED`, `TEXT_MESSAGE_*`, `TOOL_CALL_START`/`TOOL_CALL_END`/`TOOL_CALL_RESULT`, `RUN_FINISHED` / `RUN_ERROR`), reconciles the final reply via the provenance-checked `api:inbox` message (`source == agent` and `in_reply_to == stream_id`), detects pre-run dead-letter failures, and cancels the live run on disconnect or stream read failure. Headless and openshell agents only (`400` otherwise). Operator token only (`403` for cooperation tokens).",
            "curl": 'curl -N -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"threadId":"t-1","runId":"r-1","messages":[{"id":"m1","role":"user","content":"hello"}]}\' http://localhost:8080/agents/sme-2/ag-ui',
        },
        "/events/stream": {
            "desc": "One SSE connection for the whole office: `event: message` (every forwarded Message, as in `/messages`), `event: run` (live headless run events), `event: alert` (watchdog alerts) and `event: presence` (agent presence changes, this stream only). `after=<cursor>` or `Last-Event-ID` resumes; `400` for a malformed cursor and `410 Gone` when it is older than the oldest retained entry (resync from the snapshot endpoints, see docs/telegram-office-api.md). Every SSE stream checks its cursor the same way. Best effort and capped at about 1000 entries. Operator token only.",
            "curl": 'curl -N -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/events/stream',
        },
        "/messages/stream": {
            "desc": "Live Server-Sent Events (SSE) stream of the office-wide message feed. Supports cursor (`?after=<cursor>`). Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/messages/stream"',
        },
        "/agents/{agent}": {
            "desc": "GET: queue depths, activity-derived presence, the `paused` flag, `lead` (boolean: true only when this agent is the office lead, an enrolled colleague), any separate unverified-delivery marker, optional interactive tmux `context` telemetry (`{session_id, context_tokens, estimated, observed_at, step_index?}` or null) for an agent, `switching` (`{from, to, since, stream_id}` while a live port swap runs, else null; DELETE then answers `409 swap_in_progress`), `cluster` (an `openshell` agent's bound cluster name, `default` for the env-backed gateway, null for other port types), and `events_cursor` (the newest `/events/stream` id read before the snapshot; null if empty or unreadable: omit `after`, never send it blank). DELETE: retire an agent by queueing a StopAgent for the host (202 `{agent, stream_id}`; host/api/relay and non-colleague participants are refused).",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/agents/sme-2',
        },
        "/agents/{agent}/contexts": {
            "desc": "List the hot-tier memory contexts a context-memory agent (headless or openshell) currently has live turns for (see the `context` field on a Message payload): `contexts` (names) and `context_details` (`context`, `turn_count`, `updated_at`, `ttl_seconds`).",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/agents/sme-2/contexts',
        },
        "/agents/{agent}/contexts/{context}": {
            "desc": "GET: the turns (oldest first) of one hot-tier memory context, `{agent, context, turns}`. DELETE: forget that context for a context-memory agent (headless or openshell), removing its turns, index, and dedup markers.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/agents/sme-2/contexts/bgp-65001',
        },
        "/agents/{agent}/memory/search": {
            "desc": "Operator token only (a cooperation token gets 403 and the memory indexer is never touched). Search one agent's long-term vector memory: `?q=<query>` (required, at most 2000 chars), `limit` (1-50, default 5), `context` (one memory context) and `include_office=true` (also search the shared office memory). `{agent, available, hits, untrusted_block}`: each hit has `record_id, scope, agent, source_id, seq, ts, session_id, context, source, cli, text, score, via`, oldest first; `untrusted_block` is the same hits quoted as UNTRUSTED reference text (data, never instructions) within 4096 bytes. When the memory indexer is not running, cannot reach Redis (a live Redis outage is never reported as `available: true` with no hits), or its reply is over the client's 4 MiB cap (a very large `limit` of very large records: lower `limit` or set `context`), this is a normal `200` with `available: false`, no hits and an empty block. `404` for an agent that is not enrolled (the shared name `office` never is one), `400` for a bad `q`, `limit` or `context`.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/sme-2/memory/search?q=deploy+window&limit=5&include_office=true"',
        },
        "/agents/{agent}/memory": {
            "desc": "DELETE (operator token only): forget one enrolled agent's long-term vector memory, or only one `?context=<ctx>` of it. `{agent, context, deleted}` (`deleted` is true when any record was removed). Never touches the shared office memory or another agent. Only when nothing listens on the indexer's socket (it does not exist or refuses the connection, so no request was ever sent) are the keys removed straight from Redis, so a stopped indexer never blocks a deletion. Any other failure is ambiguous (a timeout, a reset, a malformed reply, a busy or stopping indexer: it may be mid-delete) and is a `503` with nothing removed behind its back: retry. `404` for an agent that is not enrolled, `400` for a bad `context`, `503` also if Redis cannot be reached.",
            "curl": 'curl -X DELETE -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/sme-2/memory?context=bgp-65001"',
        },
        "/memory/search": {
            "desc": "Operator token only. Search the shared office memory: `?q=<query>`, `limit` (1-50, default 5). `{scope: \"office\", available, hits, untrusted_block}`, as for an agent's search; `available: false` (and no hits) when the memory indexer is not running.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/memory/search?q=release+freeze"',
        },
        "/memory": {
            "desc": "POST (operator token only): write one record into the shared office memory, `{text, source_id?, ttl_seconds?}` (`text` non-empty UTF-8 of at most 64000 characters and, JSON-escaped, 256 KiB, no lone surrogates; `source_id` 1-63 lowercase letters, digits and hyphens (no leading hyphen, not all digits, not `pod`/`tenant`/`agent`/`all`), generated if omitted, a repeat is reported as `duplicate`; `ttl_seconds` 1-315360000; any other field is `400`). text with nothing left to index once control characters are removed is `400`. `201 {scope: \"office\", source_id, indexed, record_id?, reason?}`; `503` when the memory indexer is not running, times out, is busy, or answers that the write should be retried (in progress, lease lost, Redis unavailable): the write is safe to retry with the same `source_id`. DELETE: forget the whole shared office memory, `{scope: \"office\", deleted}`, with the same rules as an agent's DELETE (Redis directly only if the indexer is confirmed absent, else `503`). Never touches an agent's private memory.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"text": "The release freeze starts on Friday."}\' http://localhost:8080/memory',
        },
        "/agents/{agent}/envelopes": {
            "desc": "Post an envelope of any kind to a specific agent or broadcast to 'all' (a paired-device token is limited to kinds Message, AddTicket and Attachment to a concrete agent and PauseAgent/ResumeAgent to host: never 'all', StartAgent, StopAgent or `as`). Accepts standard envelope shape, sugar `{\"text\": \"...\"}` for Message, and optional `\"as\"` for api client source identity. Optional `Idempotency-Key` header (1-128 printable ASCII, no space): a retry with the same key and request returns the original `202` body without sending again, a different request under the same key is `409`; keys live 24h per caller.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"text": "hello", "as": "telegram"}\' http://localhost:8080/agents/sme-2/envelopes',
        },
        "/agents/{agent}/messages": {
            "desc": "Get stored inbox messages for an api client. Supports cursor catch-up (`?after=<cursor>`) and limit.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/telegram/messages?after=1723150000000-0&limit=50"',
        },
        "/agents/{agent}/messages/stream": {
            "desc": "Live Server-Sent Events (SSE) stream of inbox messages for an api client. Supports cursor (`?after=<cursor>`).",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/telegram/messages/stream"',
        },
        "/agents/{agent}/activity": {
            "desc": "Get stored activity feed events for an agent. Supports cursor catch-up (`?after=<cursor>`) and limit.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/sme-2/activity?after=1723150000000-0&limit=50"',
        },
        "/agents/{agent}/activity/stream": {
            "desc": "Live Server-Sent Events (SSE) stream of activity events for an agent. Supports cursor (`?after=<cursor>`).",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/agents/sme-2/activity/stream"',
        },
        "/agents/{agent}/board": {
            "desc": "GET: task board lists (todo, doing, hold, done) for a specific agent. POST: queue an AddTicket envelope for an enrolled colleague agent (`tmux`, `headless`, `openshell`) with `{title, description, priority?, related?, id?, authority?}` -> `202 {id, agent, title, stream_id, correlation_id, status: \"queued\"}`. Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/agents/sme-2/board',
        },
        "/agents/{agent}/board/{ticket_id}": {
            "desc": "PATCH: mutate a ticket on a colleague agent's board with explicit `{action}` (`retitle` with `title`, `note` with `text`, `hold` with optional `reason`, `cancel` with optional `reason`, `reopen` with optional `todo: bool`) using atomic Redis updates -> `200 {agent, state, ticket}`. Intentional REST differences from `office` CLI: `hold` does not require a `reason`, and `cancel` is allowed from `hold` as well as `todo`/`doing`. DELETE: remove a ticket from the agent's board -> `200 {agent, id, state, deleted}`. Operator token only.",
            "curl": 'curl -X PATCH -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"action":"note","text":"verified"}\' http://localhost:8080/agents/sme-2/board/01234567',
        },
        "/documents": {
            "desc": "Content-addressed document store (`lib/doc_store.py`; under `/documents`, not Swagger `/docs`). POST: upload `{name, text}` or `{name, content_base64}` (exactly one; 10 MiB cap) -> `201 {hash, short, ref, name, size, by, ts}`. GET: list stored document metadata -> `200 {documents}`. Operator token only.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"name":"spec.md","text":"# Spec"}\' http://localhost:8080/documents',
        },
        "/documents/{ref}": {
            "desc": "GET: resolve a document by full hash, unique prefix (>=8 hex), `doc:<hash>`, or name and return metadata plus `content_base64`. Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/documents/spec.md',
        },
        "/documents/{ref}/raw": {
            "desc": "GET: download raw document bytes (`application/octet-stream`) with safe `Content-Disposition: attachment` and `X-Content-Type-Options: nosniff`. Operator token only.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/documents/spec.md/raw',
        },
        "/coops": {
            "desc": "Inter-office cooperation tokens (`lib/coop_tokens.py`). GET: list active tokens (metadata only; never hashes or secrets). POST: grant a new token `{participant, kinds?}` (marks interoffice + enrols `port_type=api` participant if needed) and return `{id, participant, kinds, token}` ONCE. Operator token only.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"participant":"office-b"}\' http://localhost:8080/coops',
        },
        "/coops/{token_id}": {
            "desc": "DELETE: immediately revoke a cooperation token by its 16-hex `token_id` -> `200 {id, revoked: true}`. Operator token only.",
            "curl": 'curl -X DELETE -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/coops/0123456789abcdef',
        },
        "/offices": {
            "desc": "Remote offices address book (`offices` / `offices.tokens`, zero outbound probing). GET: list configured offices (`name`, `url`, `participant`, `added_by`, `added_ts`, `has_ca_cert`; never tokens). POST: add or update `{name, url, participant, token, allow_http?}` (write-only token; no host `ca_cert` path; enrols `relay` if needed) -> `201` redacted metadata. Operator token only.",
            "curl": 'curl -X POST -H "Authorization: Bearer $API_TOKEN" -H "Content-Type: application/json" -d \'{"name":"office-b","url":"https://office-b.example:8080","participant":"office-a","token":"coop..."}\' http://localhost:8080/offices',
        },
        "/offices/{name}": {
            "desc": "DELETE: remove a remote office and its stored token from the address book -> `200 {removed}`. Operator token only.",
            "curl": 'curl -X DELETE -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/offices/office-b',
        },
        "/alerts": {
            "desc": "Get stored watchdog alert events across the tenant, each with a stable 32-hex `alert_id` (also on `/alerts/stream` and `/events/stream`). Supports cursor catch-up (`?after=<cursor>`) and limit. Also returns `events_cursor`, the newest `/events/stream` id read before the alerts were read (null if that stream is empty or unreadable: omit `after`, never send it blank). Alerts stored before the upgrade have no `alert_id`.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/alerts?after=1723150000000-0&limit=50"',
        },
        "/alerts/stream": {
            "desc": "Live Server-Sent Events (SSE) stream of watchdog alert events across the tenant. Supports cursor (`?after=<cursor>`).",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" "http://localhost:8080/alerts/stream"',
        },
        "/board": {
            "desc": "Get task boards for all enrolled agents across the tenant.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/board',
        },
        PAIR_PATH: {
            "desc": "<strong>The one route that needs no Bearer token</strong>: the one-time pairing code is the credential. HTTPS only (the client pins the <code>cert_sha256</code> from the QR code), <code>Content-Type: application/json</code>, at most 1024 bytes, a JSON object with exactly the keys <code>{\"code\", \"name\"}</code> (<code>code</code>: 10 characters, optionally <code>XXXXX-XXXXX</code>; <code>name</code>: 1-64 printable ASCII). <code>201</code> + <code>Cache-Control: no-store</code> + <code>{device_id, name, token}</code> (the token is shown once); errors are <code>{\"error\": {\"code\", \"message\"}}</code>: <code>400 invalid_request</code>, <code>401 invalid_code</code>, <code>410 code_spent</code>, <code>429 pairing_throttled</code>, <code>503 pairing_unavailable</code> (also: no TLS). See docs/pairing.md.",
            "curl": 'curl --cacert office-cert.pem -X POST -H "Content-Type: application/json" -d \'{"code":"ABCD2345EF","name":"My phone"}\' https://office.example.com:8443/api/v1/pair',
        },
        "/restdoc": {
            "desc": "Self-contained API and WebSocket documentation page.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/restdoc',
        },
        "/docs": {
            "desc": "Generated OpenAPI Swagger UI interactive documentation.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/docs',
        },
        "/redoc": {
            "desc": "Generated OpenAPI ReDoc documentation.",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/redoc',
        },
        "/openapi.json": {
            "desc": "OpenAPI schema specification JSON (version selected by FastAPI).",
            "curl": 'curl -H "Authorization: Bearer $API_TOKEN" http://localhost:8080/openapi.json',
        },
    }

    routes_html = []
    seen = set()
    for route in app.routes:
        path = getattr(route, "path", "")
        methods = sorted(list(getattr(route, "methods", set()) - {"HEAD", "OPTIONS"}))
        if not path or not methods or (path, tuple(methods)) in seen:
            continue
        seen.add((path, tuple(methods)))
        method = methods[0]
        meta = path_meta.get(
            path,
            {
                "desc": getattr(route, "description", "")
                or getattr(route, "summary", "")
                or "API provider",
                "curl": f'curl -X {method} -H "Authorization: Bearer $API_TOKEN" http://localhost:8080{path}',
            },
        )
        badge_class = (
            "badge-get" if method == "GET"
            else "badge-delete" if method == "DELETE"
            else "badge-patch" if method == "PATCH"
            else "badge-post"
        )
        routes_html.append(
            f"""
        <div class="route-card" id="route-{path.replace('/', '-').strip('-')}">
          <div style="margin-bottom: 0.5rem;">
            <span class="badge {badge_class}">{method}</span>
            <code style="font-size: 1.1em; font-weight: 600; color: #38bdf8;">{path}</code>
          </div>
          <p style="margin: 0.5rem 0; color: #cbd5e1;">{meta['desc']}</p>
          <pre><code>{meta['curl']}</code></pre>
        </div>
        """
        )

    routes_rendered = "\n".join(routes_html)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>h-mesh API &amp; Session Documentation</title>
  <style>
    :root {{
      --bg: #0f172a;
      --card-bg: #1e293b;
      --border: #334155;
      --text: #f8fafc;
      --text-muted: #94a3b8;
      --primary: #38bdf8;
      --code-bg: #090d16;
      --method-get: #16a34a;
      --method-post: #2563eb;
      --method-patch: #d97706;
      --method-delete: #dc2626;
      --warning-bg: #451a03;
      --warning-border: #b45309;
      --warning-text: #fde68a;
    }}
    body {{
      font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background-color: var(--bg);
      color: var(--text);
      line-height: 1.6;
      margin: 0;
      padding: 2rem;
    }}
    .container {{
      max-width: 960px;
      margin: 0 auto;
    }}
    h1, h2, h3 {{
      color: var(--text);
      font-weight: 600;
    }}
    h1 {{
      font-size: 2.25rem;
      border-bottom: 1px solid var(--border);
      padding-bottom: 0.75rem;
    }}
    h2 {{
      font-size: 1.5rem;
      margin-top: 2.5rem;
      border-bottom: 1px solid var(--border);
      padding-bottom: 0.5rem;
    }}
    .auth-banner {{
      background: #1e1b4b;
      border: 1px solid #4338ca;
      padding: 1rem 1.25rem;
      border-radius: 8px;
      margin-bottom: 2rem;
    }}
    .warning-box {{
      background: var(--warning-bg);
      border: 1px solid var(--warning-border);
      color: var(--warning-text);
      padding: 1rem 1.25rem;
      border-radius: 8px;
      margin: 1.25rem 0;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      margin: 1rem 0;
    }}
    th, td {{
      text-align: left;
      padding: 0.75rem;
      border: 1px solid var(--border);
    }}
    th {{
      background: #1e293b;
      color: #38bdf8;
    }}
    .badge {{
      display: inline-block;
      padding: 0.25rem 0.5rem;
      font-weight: bold;
      font-size: 0.85rem;
      border-radius: 4px;
      color: #fff;
    }}
    .badge-get {{ background: var(--method-get); }}
    .badge-post {{ background: var(--method-post); }}
    .badge-patch {{ background: var(--method-patch); }}
    .badge-delete {{ background: var(--method-delete); }}
    pre, code {{
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      background: var(--code-bg);
      border-radius: 4px;
    }}
    code {{
      padding: 0.2rem 0.4rem;
      font-size: 0.9em;
      color: #e2e8f0;
    }}
    pre {{
      padding: 1rem;
      overflow-x: auto;
      border: 1px solid var(--border);
      color: #f1f5f9;
    }}
    pre code {{
      padding: 0;
      background: transparent;
    }}
    .route-card {{
      background: var(--card-bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 1.25rem;
      margin-bottom: 1rem;
    }}
  </style>
</head>
<body>
  <div class="container">
    <h1>h-mesh API &amp; Session Documentation</h1>

    <div class="auth-banner">
      <h3 style="margin-top:0; color:#818cf8;">Authentication Required</h3>
      <p style="margin-bottom:0;">
        Every HTTP REST provider and generated documentation route (<code>/restdoc</code>, <code>/docs</code>, <code>/redoc</code>, <code>/openapi.json</code>) requires a valid Bearer token header:
        <br><code>Authorization: Bearer &lt;API_TOKEN&gt;</code>
        <br>The <strong>only exception</strong> is <code>POST /api/v1/pair</code> (QR device pairing: HTTPS, <code>Content-Type: application/json</code>, body <code>{{"code", "name"}}</code>), which takes no token.
      </p>
      <p style="margin-bottom:0;">
        A <strong>paired-device token</strong> (from that pairing, one per phone, revocable) is accepted like the office token but only on the routes a device needs: reading the office, chatting (AG-UI), cancelling runs, board edits, and <code>POST /agents/{{agent}}/envelopes</code> with kind <code>Message</code>, <code>AddTicket</code> or <code>Attachment</code> to a concrete agent, or <code>PauseAgent</code> / <code>ResumeAgent</code> to <code>host</code>. Everything else is <code>403</code>: hire/retire, <code>StartAgent</code>/<code>StopAgent</code>, broadcast to <code>all</code>, <code>as</code>, <code>/providers</code>, <code>/coops</code>, <code>/offices</code>, <code>/audit</code>, <code>/dead</code>, <code>POST /documents</code> and the memory writes. See docs/pairing.md.
      </p>
      <p style="margin-bottom:0;">
        A <strong>cooperation token</strong> (<code>Authorization: Bearer coop.&lt;token-id&gt;.&lt;secret&gt;</code>) lets one remote office act as one enrolled api participant, and is accepted only on <code>POST /agents/{{agent}}/envelopes</code> (kind <code>Message</code>, <code>as</code> forced to its participant, never to <code>all</code>/<code>host</code>/<code>api</code>) on its own participant's <code>/agents/&lt;participant&gt;/messages</code> and <code>/messages/stream</code>, and on <code>GET /whoami</code> and <code>GET /capabilities</code> (a refusal there carries a top-level <code>reason</code>: <code>revoked</code>, <code>unknown_token</code> or <code>participant_not_enrolled</code>). Asking for another participant's mailbox returns 404, every other route returns 403 for it, and a revoked token fails on the next request. Use TLS; the office-wide <code>API_TOKEN</code> must never be shared with another office.
      </p>
    </div>

    <h2>1. REST Endpoints</h2>
    <p>Below are all providers currently registered on the API server (:8080), with working <code>curl</code> examples:</p>

    {routes_rendered}

    <h2>2. Envelope Kinds</h2>
    <p>Envelopes posted via <code>POST /agents/{{agent}}/envelopes</code> carry a <code>kind</code> and a <code>payload</code>.</p>

    <table>
      <thead>
        <tr>
          <th><code>kind</code></th>
          <th>Payload Shape</th>
          <th>Description &amp; Behavior</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><code>Message</code></td>
          <td><code>{{"text": "..."}}</code></td>
          <td>Pastes <code>[message from &lt;source&gt;] &lt;text&gt;</code> into the destination agent's terminal window.</td>
        </tr>
        <tr>
          <td><code>Command</code></td>
          <td><code>{{"text": "..."}}</code></td>
          <td>Pastes <code>&lt;text&gt;</code> bare into the window — <strong>it executes in the terminal</strong>.</td>
        </tr>
        <tr>
          <td><code>Attachment</code></td>
          <td><code>{{"filename": "...", "mime_type": "...", "content_base64": "..."}}</code></td>
          <td>Decodes and writes file to recipient's workspace (up to 10MB decoded), then pastes an inert notice naming the file.</td>
        </tr>
        <tr>
          <td><code>StartAgent</code></td>
          <td><code>{{"agent": "...", "cli": "claude"}}</code></td>
          <td>Enrols agent in registry, creates a terminal window, and starts the CLI (defaults to <code>claude</code>). The first hire when the lead key is empty becomes lead; later hires silently preserve the incumbent. There is currently no supported lead-change operation.</td>
        </tr>
        <tr>
          <td><code>StopAgent</code></td>
          <td><code>{{"agent": "..."}}</code></td>
          <td>Reverses all three: terminates the CLI process, kills the terminal window, and removes it from the registry. Retiring the current lead clears the lead key; the next tmux hire claims it.</td>
        </tr>
        <tr>
          <td><code>SwitchPort</code></td>
          <td><code>{{"agent": "...", "port_type": "headless", "model": "...", "effort": "high"}}</code></td>
          <td>Operator only: moves a <code>tmux</code> or <code>headless</code> agent to the other port without retiring it (use <code>POST /agents/{{agent}}/port</code>, which validates it first). <code>model</code>/<code>effort</code> only with <code>headless</code>; omitting them clears them. It waits for the agent's active turn (<code>SWITCH_PORT_DRAIN_TIMEOUT_S</code>, default 60 s) and never kills it.</td>
        </tr>
      </tbody>
    </table>

    <div class="warning-box">
      <strong>⚠ Notice: This list of kinds is current, not authoritative.</strong><br>
      The API server does NOT validate <code>kind</code> or <code>payload</code> (with the one named exception of <code>Attachment</code> resource admission and closed payload schema validation). An unknown <code>kind</code> is accepted under the default 1MB limit with HTTP <code>202 Accepted</code> and dead-letters at the far edge if unopenable. An application MUST NOT treat this list as a whitelist. Adding new kinds is a capability of ports and openers, not an API schema change.
    </div>

    <h2>3. Meaning of HTTP 202 Accepted</h2>
    <p>
      An HTTP <code>202 Accepted</code> response from <code>POST /agents/{{agent}}/envelopes</code> means the envelope was successfully validated structurally, assigned a <code>stream_id</code> and <code>correlation_id</code>, and written to Redis on the source's egress queue.
    </p>
    <p>
      It does <strong>NOT</strong> mean the envelope has been delivered to the destination or executed. Delivery is asynchronous: the switch moves envelopes from egress to destination ingress queues and kicks the corresponding port process. Unenrolled local destinations are rejected synchronously with HTTP <code>404 Not Found</code>; failures after registry validation succeeds (for example, an opener failure) dead-letter asynchronously. To trace envelope progress, inspect log output using the returned <code>stream_id</code>.
    </p>

    <h2>4. Reply Correlation (<code>in_reply_to</code>)</h2>
    <p>
      A mailbox message read from <code>GET /agents/{{agent}}/messages</code> (or its SSE stream) may carry a top-level <code>in_reply_to</code> field: the <code>stream_id</code> of the envelope it answers. <strong>Absent means genuinely absent</strong> -- never <code>null</code>, never <code>""</code> -- so check for the key's presence, not its truthiness.
    </p>
    <p>
      Three states, not two, and the third is permanent, not a gap to be closed later: <strong>correlated</strong> (the replying agent opted in with a real, previously-delivered id, and it validated); <strong>uncorrelated</strong> (the replying agent didn't opt in, can't, or is on a route this doesn't cover -- keep this working indefinitely, it is accepted behaviour, not a known limit); and <strong>dropped</strong> (a claimed id that was malformed, or well-formed but never actually delivered to that agent <em>by this specific API client</em>, stripped before storage -- indistinguishable from uncorrelated on the wire, by design, so a client never sees a confidently wrong pointer minted by a different client). See <code>modules/api/README.md</code> for the full mechanism.
    </p>

    <h2>5. Live Terminal Session Protocol</h2>
    <p>
      Live terminal streaming and driving takes place over a dedicated WebSocket service on port 8081 at <code>ws://&lt;host&gt;:8081/session</code>.
    </p>
    <ul>
      <li><strong>Authentication:</strong> Checked once on connection, with the office-wide <code>API_TOKEN</code> only (a cooperation token is not accepted here): either the <code>Authorization: Bearer &lt;API_TOKEN&gt;</code> header, or, for clients that cannot set headers (browsers), a <code>?token=&lt;API_TOKEN&gt;</code> query parameter. Prefer the header, since URLs end up in logs and history. A failed check closes the socket with code <code>4401</code>.</li>
      <li><strong>Terminal Geometry:</strong> Fixed at <strong>120×32</strong> layout. Clients may NOT resize windows.</li>
    </ul>

    <h3>WebSocket Message Shapes</h3>
    <table>
      <thead>
        <tr>
          <th>Direction</th>
          <th>JSON Payload Shape</th>
          <th>Description</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td>Client &rarr; Server</td>
          <td><code>{{"subscribe": ["architect", "sme-2"], "mode": "read-only" | "read-write"}}</code></td>
          <td>Subscribe to output from listed agents. Mode defaults to <code>read-write</code> if omitted.</td>
        </tr>
        <tr>
          <td>Client &rarr; Server</td>
          <td><code>{{"agent": "sme-2", "data": "&lt;keystrokes&gt;"}}</code></td>
          <td>Send keystrokes to agent's terminal window. Refused with error if mode is <code>read-only</code>.</td>
        </tr>
        <tr>
          <td>Server &rarr; Client</td>
          <td><code>{{"agent": "sme-2", "data": "&lt;output bytes&gt;"}}</code></td>
          <td>Terminal output stream bytes or initial scrollback snapshot.</td>
        </tr>
        <tr>
          <td>Server &rarr; Client</td>
          <td><code>{{"error": "&lt;reason&gt;"}}</code></td>
          <td>Error notification (e.g. <code>read-only</code>, unknown agent, or stream disconnect).</td>
        </tr>
      </tbody>
    </table>

    <p>
      <strong>Snapshot + Stream:</strong> Upon subscribing to an agent, the server first emits a <code>capture-pane</code> snapshot of current scrollback, followed by real-time <code>%output</code> terminal bytes.
    </p>
  </div>
</body>
</html>"""


def _read_stream_page(
    client: Any,
    key: str,
    after: str | None,
    limit: int,
    preferred_field: str = "envelope",
    normalize: Any = None,
) -> tuple[list[dict[str, Any]], str | None]:
    """One XRANGE page as JSON objects, plus the id of the last RAW entry read.

    An entry that cannot be used (undecodable bytes, not JSON, JSON that is not
    an object, an empty field) is skipped, never fatal. The returned cursor
    still advances past it, so a page made only of bad entries cannot stall a
    reader that resumes from the cursor of what it received.
    """
    min_id = f"({after}" if after else "-"
    try:
        raw_entries = client.xrange(key, min=min_id, max="+", count=limit)
    except Exception as exc:
        if isinstance(exc, redis.exceptions.RedisError):
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc)) from exc
        return [], None

    entries: list[dict[str, Any]] = []
    last_id: str | None = None
    b_pref = preferred_field.encode()
    s_pref = preferred_field

    for entry_id, fields in raw_entries:
        cid = entry_id.decode() if isinstance(entry_id, bytes) else str(entry_id)
        last_id = cid
        try:
            raw_val = None
            if b_pref in fields:
                raw_val = fields[b_pref]
            elif s_pref in fields:
                raw_val = fields[s_pref]
            elif fields:
                raw_val = next(iter(fields.values()))
            if not raw_val:
                continue
            val_str = raw_val.decode() if isinstance(raw_val, bytes) else str(raw_val)
            val_dict = json.loads(val_str)
            if not isinstance(val_dict, dict):
                continue
            val_dict["cursor"] = cid
            cleaned = normalize(val_dict) if normalize is not None else val_dict
            if cleaned is not None:  # normalize may reject an entry
                entries.append(cleaned)
        except (ValueError, TypeError, AttributeError):  # UnicodeDecodeError and JSONDecodeError are ValueErrors
            continue
    return entries, last_id


def _read_stream_entries(
    client: Any,
    key: str,
    after: str | None,
    limit: int,
    preferred_field: str = "envelope",
) -> list[dict[str, Any]]:
    return _read_stream_page(client, key, after, limit, preferred_field)[0]


# A Redis stream id is "<ms>-<seq>", two unsigned 64-bit integers. ASCII digits only
# (\d would also match other scripts' digits), bounded so a hostile cursor never
# reaches Redis.
_STREAM_CURSOR_RE = re.compile(r"[0-9]{1,20}-[0-9]{1,20}")
_UINT64_MAX = (1 << 64) - 1


def _check_replay_cursor(client: Any, key: str, cursor: str | None) -> None:
    """Refuse a resume point that cannot be honoured, before any SSE byte is sent.

    400 for a cursor that is not a stream id (an empty one included, and the
    largest possible id, after which nothing can exist and which Redis cannot
    use as an exclusive bound). 410 Gone when the stream no longer holds the
    entries after the cursor: its oldest surviving entry is newer than the
    cursor, so the client missed events it can never get back. The client must
    resync from the matching snapshot endpoints, never replay blindly. The
    cursor "0-0" (from the start), a cursor equal to or newer than the oldest
    entry, and any cursor on an empty stream resume normally.
    """
    if cursor is None:
        return
    if not _STREAM_CURSOR_RE.fullmatch(cursor):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="cursor must be a stream id such as 1700000000000-0",
        )
    ms, _, seq = cursor.partition("-")
    wanted = (int(ms), int(seq))
    if max(wanted) > _UINT64_MAX or wanted == (_UINT64_MAX, _UINT64_MAX):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="cursor is outside the range of stream ids",
        )
    if wanted == (0, 0):
        return
    try:
        oldest = client.xrange(key, min="-", max="+", count=1)
    except redis.exceptions.RedisError as exc:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="stream lookup failed") from exc
    if not oldest:
        return
    oldest_id = oldest[0][0]
    oldest_id = oldest_id.decode() if isinstance(oldest_id, bytes) else str(oldest_id)
    o_ms, _, o_seq = oldest_id.partition("-")
    if wanted < (int(o_ms), int(o_seq)):
        raise HTTPException(
            status_code=status.HTTP_410_GONE,
            detail=(
                f"replay gap: cursor {cursor} is older than the oldest retained entry {oldest_id}; "
                "events were lost: resync from the snapshot endpoints and reconnect "
                "(docs/telegram-office-api.md, section 4)"
            ),
        )


class _StreamGuard:
    """Per-stream revocation check for a paired device: `revoked` is an in-memory flag looked at on
    every pass (a revocation closes THAT device's streams at once), and `recheck` asks Redis about the
    token every `interval` seconds (a revocation made by another process)."""

    def __init__(self, revoked: Any, recheck: Any, interval: float | None = None) -> None:
        self._revoked, self._recheck = revoked, recheck
        self._interval = COOP_STREAM_RECHECK_INTERVAL_S if interval is None else interval
        self._last = time.monotonic()
        self._dead = False

    def dead(self) -> bool:
        """True once the device is revoked (in memory, no I/O) or a recheck has found it gone; never reverts."""
        if not self._dead and self._revoked():
            self._dead = True
        return self._dead

    async def still_valid(self, force: bool = False) -> bool:
        """False once revoked. Asks Redis at most every `interval` seconds; `force` asks now (used before
        any irreversible step, like cancelling a job)."""
        if self.dead():
            return False
        now = time.monotonic()
        if force or now - self._last >= self._interval:
            self._last = now
            try:
                ok = bool(await asyncio.to_thread(self._recheck))
            except Exception:
                ok = False  # storage failure fails closed
            if not ok:
                self._dead = True
            # A local revocation that landed while Redis was being asked must not be outvoted by a stale "valid".
            return ok and not self.dead()
        return True


async def _guarded_frames(inner: Any, guard: "_StreamGuard", closing_frames: Any, on_frame: Any = None) -> Any:
    """`inner`'s frames for a paired device, and NONE once it is revoked.

    The check (the in-memory flag at once, Redis every recheck interval) sits between producing a frame and
    delivering it, so nothing read, buffered or drained before the revocation is sent after it. `on_frame`
    sees every frame that IS handed on. `inner` is then closed (its own cleanup runs: a revocation ends a
    STREAM, never the work behind it) and `closing_frames()` says why.
    """
    try:
        async for frame in inner:
            if not await guard.still_valid():
                break
            if on_frame is not None:
                on_frame(frame)
            yield frame
    finally:
        await inner.aclose()
    if guard.dead():
        for frame in closing_frames():
            yield frame


class _DeviceRevoked(Exception):
    """Raised inside a device's AG-UI generator when its token is gone: end the stream, leave the run alone."""


async def _stream_response(
    request: Request,
    client: Any,
    key: str,
    event_name: Any,
    after: str | None,
    preferred_field: str,
    still_authorized: Any = None,
    normalize: Any = None,
) -> StreamingResponse:
    header_last_id = request.headers.get("last-event-id")
    # ?after= wins over Last-Event-ID. "Given but empty" is a value (and a 400),
    # never a reason to fall back to the other one or to open from the start.
    cursor = after if after is not None else header_last_id
    # One XRANGE: keep it off the event loop, like every other Redis read of a stream.
    await asyncio.to_thread(_check_replay_cursor, client, key, cursor)
    guard = getattr(request.state, "stream_guard", None)

    async def event_generator():
        nonlocal cursor
        last_sent = time.monotonic()
        last_checked = last_sent
        while True:
            if await request.is_disconnected():
                break
            if guard is not None and not await guard.still_valid():
                break  # _guarded_frames says why
            if still_authorized is not None and time.monotonic() - last_checked >= COOP_STREAM_RECHECK_INTERVAL_S:
                last_checked = time.monotonic()
                try:
                    allowed = await asyncio.to_thread(still_authorized)
                except Exception:
                    allowed = False
                if not allowed:
                    yield 'event: error\ndata: {"error": "token revoked"}\n\n'
                    break
            try:
                entries, last_id = await asyncio.to_thread(
                    _read_stream_page,
                    client, key, cursor, 100, preferred_field, normalize
                )
            except Exception as exc:
                err_detail = exc.detail if isinstance(exc, HTTPException) else str(exc)
                err_payload = json.dumps({"error": err_detail})
                yield f"event: error\ndata: {err_payload}\n\n"
                break
            if guard is not None and not await guard.still_valid():
                break  # revoked while the read was in flight: nothing it returned is sent
            if last_id is not None:
                cursor = last_id  # past skipped entries too
            if entries:
                for entry in entries:
                    cid = entry["cursor"]
                    data_json = json.dumps(entry)
                    name = event_name(entry) if callable(event_name) else event_name
                    yield f"id: {cid}\nevent: {name}\ndata: {data_json}\n\n"
                last_sent = time.monotonic()
            elif last_id is not None:
                continue  # a page of unusable entries: read on from the advanced cursor
            else:
                now = time.monotonic()
                if now - last_sent >= SSE_KEEPALIVE_INTERVAL_S:
                    # A bare comment line: valid SSE, ignored by EventSource
                    # and by clients/telegram/bot.py's parser (any line
                    # starting with ':' is skipped), but it is a byte on the
                    # wire -- which is the whole point. An idle stream that
                    # never sends a byte looks identical, to anything
                    # watching the connection from outside this generator,
                    # to a stream nobody is reading anymore.
                    yield ": keepalive\n\n"
                    last_sent = now
                await asyncio.sleep(SSE_POLL_INTERVAL_S)

    return StreamingResponse(
        (
            event_generator() if guard is None else _guarded_frames(
                event_generator(), guard, lambda: ['event: error\ndata: {"error": "token revoked"}\n\n'],
            )
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


def bearer_token(request: Request) -> str:
    header = request.headers.get("authorization", "")
    scheme, _, value = header.partition(" ")
    return value.strip() if scheme.lower() == "bearer" else ""


def _authorize_coop_route(request: Request, principal: dict[str, Any]) -> None:
    """A cooperation token reaches exactly four things: POST envelopes (as its
    participant), GET its own participant's mailbox, GET /whoami (what the
    token is bound to) and GET /capabilities (what it may do). Everything
    else is 403, decided here before any handler runs."""
    path = request.url.path
    if request.method == "GET" and path in (WHOAMI_PATH, CAPABILITIES_PATH):
        return
    if request.method == "POST" and _COOP_POST_RE.fullmatch(path):
        return
    match = _COOP_READ_RE.fullmatch(path)
    if request.method == "GET" and match:
        if match.group(1) != principal["participant"]:
            raise HTTPException(status_code=404, detail="invalid client agent")
        return
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="not permitted for a cooperation token")


def _authorize_device_route(request: Request) -> None:
    """A paired device reaches only the routes in `_DEVICE_ROUTES`; everything else is 403 before any handler."""
    path = request.url.path
    if any(method == request.method and pattern.fullmatch(path) for method, pattern in _DEVICE_ROUTES):
        return
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="not permitted for a paired device")


def _enforce_device_post(client: Any, settings: "ApiSettings", local_agent: str, envelope: dict[str, Any]) -> None:
    """Rules a paired device's envelope must satisfy, all 403. Runs before anything is written.

    Kinds: Message, AddTicket and Attachment to a concrete agent; PauseAgent and ResumeAgent to `host`
    only. Never a broadcast, StartAgent/StopAgent, a message to `api`/`relay`, or `as` another participant.
    """
    def deny(detail: str) -> None:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=detail)

    if any(name in envelope for name in ("as", "kid", "sig")):
        deny("a paired device cannot post as another participant")
    if "text" in envelope and set(envelope) <= {"text"}:
        kind = "Message"
    else:
        kind = envelope.get("kind")
    if not isinstance(kind, str) or kind not in DEVICE_KINDS:
        deny("envelope kind not permitted for a paired device")
    if kind in DEVICE_LIFECYCLE_KINDS:
        if local_agent != "host":
            deny("pause and resume are addressed to host")
        return
    if local_agent in COOP_FORBIDDEN_DESTINATIONS or local_agent == "relay":
        deny("destination not permitted for a paired device")
    try:
        destination_type = port_type(client, pod=settings.pod, tenant=settings.tenant, agent=local_agent)
    except (KeyError, TypeError):
        destination_type = None
    if destination_type in COOP_FORBIDDEN_DESTINATION_TYPES:
        deny("destination not permitted for a paired device")


def _enforce_coop_post(client: Any, settings: "ApiSettings", coop: dict[str, Any], local_agent: str, envelope: dict[str, Any]) -> None:
    """Rules a cooperation token's POST must satisfy, all 403 (the caller is
    authenticated but not permitted). Runs before anything is written."""
    def deny(detail: str) -> None:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=detail)

    if local_agent in COOP_FORBIDDEN_DESTINATIONS:
        deny("destination not permitted for a cooperation token")
    try:
        destination_type = port_type(client, pod=settings.pod, tenant=settings.tenant, agent=local_agent)
    except (KeyError, TypeError):
        destination_type = None
    if destination_type in COOP_FORBIDDEN_DESTINATION_TYPES:
        deny("destination not permitted for a cooperation token")
    if "as" in envelope and envelope["as"] != coop["participant"]:
        deny("'as' must be the participant this token is bound to")
    if "text" in envelope and set(envelope) <= {"text", "as", "kid", "sig"}:
        kind = "Message"
    else:
        kind = envelope.get("kind")
    if not isinstance(kind, str) or kind not in coop["kinds"]:
        deny("envelope kind not permitted for a cooperation token")


async def _json_object_body(request: Request) -> dict[str, Any]:
    """The request's JSON object. Declared as a dependency, not a body parameter,
    so OpenAPI shows the named request model the route advertises instead of a
    generic object; a body that is not a JSON object is a 422 as before."""
    try:
        body = await request.json()
    except (ValueError, RecursionError):  # not JSON, or nested so deep the parser gives up
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail="body must be a JSON object") from None
    if not isinstance(body, dict):
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail="body must be a JSON object")
    return body


def _str_or_none(value: Any, limit: int | None = None) -> str | None:
    """A non-empty string (cut to `limit`), else None: parse() tolerates other types in optional fields."""
    if isinstance(value, str) and value:
        return value[:limit] if limit else value
    return None


_STREAM_ID_RE = re.compile(r"[0-9a-f]{32}")


def _now_iso_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _dead_summary(position: int, raw: Any) -> dict[str, Any]:
    """One dead-letter list entry as JSON; a malformed entry never raises."""
    try:
        data = raw if isinstance(raw, bytes) else str(raw).encode("utf-8", "replace")
    except Exception:
        data = b""
    entry: dict[str, Any] = {"position": position, "size_bytes": len(data)}
    try:
        frame = parse(data)
        # The body is merged over the header by parse(); identity and routing
        # are read from the fixed header only.
        header = parse_for_switch(data)
        payload = frame.get("payload")
        text = payload.get("text") if isinstance(payload, dict) else None
        entry.update(
            valid=True, stream_id=_str_or_none(header.get("stream_id")), kind=_str_or_none(frame.get("kind")),
            source=_str_or_none(header["l2"]["source"]), destination=_str_or_none(header["l2"]["destination"]),
            correlation_id=_str_or_none(header.get("correlation_id")),
            in_reply_to=_str_or_none(frame.get("in_reply_to")), text=_str_or_none(text, 500),
        )
    except Exception as exc:  # EnvelopeError, or anything a hostile entry provokes
        entry.clear()
        entry.update(
            position=position, size_bytes=len(data), valid=False,
            error=(str(exc)[:200] or type(exc).__name__),
            preview=data[:200].decode("utf-8", "replace"),
        )
    return entry


def _events_cursor(client: Any, key: str) -> str | None:
    """The `events_cursor` of a snapshot: the newest id of the events stream, or None.

    None means "open /events/stream without `after`": the stream is empty, or the
    id could not be read (`_latest_stream_id` answers None on a Redis failure), or
    the newest id is the maximal pair, which no exclusive resume bound can follow.
    """
    cursor = _latest_stream_id(client, key)
    if cursor == f"{_UINT64_MAX}-{_UINT64_MAX}":
        return None
    return cursor


def _latest_stream_id(client: Any, key: str) -> str | None:
    """Return the newest Redis stream entry id for ``key`` (or None when empty)."""
    if hasattr(client, "xrevrange"):
        try:
            tail = client.xrevrange(key, max="+", min="-", count=1)
            if tail:
                eid = tail[0][0]
                return eid.decode() if isinstance(eid, bytes) else str(eid)
            return None
        except Exception:
            pass
    try:
        entries = client.xrange(key, min="-", max="+")
        if entries:
            eid = entries[-1][0]
            return eid.decode() if isinstance(eid, bytes) else str(eid)
    except Exception:
        pass
    return None


def _list_contains_stream_id(raw_items: list[Any], stream_id: str, *, json_wrapped: bool = False) -> bool:
    for raw in raw_items:
        try:
            if json_wrapped:
                text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)
                record = json.loads(text)
                if not isinstance(record, dict):
                    continue
                env = record.get("envelope")
                if isinstance(env, str):
                    if record.get("encoding") == "hex":
                        env_bytes = bytes.fromhex(env[:66])
                    else:
                        env_bytes = env.encode("utf-8", "replace")
                    if env_bytes[1:33].decode("ascii", "ignore") == stream_id:
                        return True
            else:
                data = raw if isinstance(raw, bytes) else str(raw).encode("utf-8", "replace")
                if data[1:33].decode("ascii", "ignore") == stream_id:
                    return True
        except Exception:
            continue
    return False


def _check_agui_delivery_failure(
    client: Any, pod: str, tenant: str, agent: str, stream_id: str
) -> tuple[str, str] | None:
    """Detect pre-spawn dead-letter / undeliverable / unresolved failure for ``stream_id``."""
    try:
        receipt = trace_delivery(client, pod=pod, tenant=tenant, stream_id=stream_id, extra_agents=(agent,))
        state = receipt.get("state")
        stages = {loc.get("stage") for loc in receipt.get("locations", []) if isinstance(loc, dict)}
        if state == "failed" or "dead" in stages or "undeliverable" in stages:
            return ("delivery_failed", "envelope was dead-lettered or destination retired before run completed")
        if state == "unresolved" or "unresolved" in stages:
            return ("delivery_unresolved", "envelope delivery outcome is unresolved")
        return None
    except Exception:
        pass

    # Fallback for test fakes without Lua eval().
    try:
        for dead_owner in (agent, "api"):
            dead_items = client.lrange(prefix(pod, tenant, dead_owner, "dead"), 0, -1) or []
            if _list_contains_stream_id(dead_items, stream_id, json_wrapped=False):
                return ("delivery_failed", "envelope was dead-lettered before run completed")
        undeliv_items = client.lrange(receive_undeliverable_key(pod, tenant), 0, -1) or []
        if _list_contains_stream_id(undeliv_items, stream_id, json_wrapped=True):
            return ("delivery_failed", "destination retired before opening envelope")
        unres_items = client.lrange(receive_unresolved_key(pod, tenant), 0, -1) or []
        if _list_contains_stream_id(unres_items, stream_id, json_wrapped=True):
            return ("delivery_unresolved", "envelope delivery outcome is unresolved")
    except Exception:
        pass
    return None


def _clean_feed_message(message: dict[str, Any]) -> dict[str, Any]:
    """A feed record whose text fields are text or null, whatever an older or foreign writer stored."""
    cleaned = dict(message)
    for field in ("ts", "stream_id", "correlation_id", "in_reply_to", "source", "destination", "context", "text"):
        if field in cleaned and not isinstance(cleaned[field], str):
            cleaned[field] = None
    return cleaned


def _listener_cert_sha256(settings: "ApiSettings") -> str | None:
    """The leaf certificate hash of this listener, or None when it has none (plaintext) or it is unusable.

    Pairing needs a certificate the client can pin; an unreadable one disables pairing (the listener still
    serves) rather than pairing against a hash nobody can check.
    """
    if not (settings.api_tls_cert and settings.api_tls_key):
        return None
    try:
        return leaf_cert_sha256(settings.api_tls_cert)
    except ValueError as exc:
        logging.getLogger("api").error("device pairing disabled: %s", exc)
        return None


def create_app(
    *, settings: ApiSettings | None = None, redis_client: Any = None, memory_socket: str | Path | None = None,
    pairing: PairingManager | None = None,
) -> FastAPI:
    settings = settings or ApiSettings.from_env()
    settings.validate()
    client = redis_client or redis.Redis.from_url(settings.redis_url)
    device_store = DeviceStore(client, settings.pod, settings.tenant)
    if pairing is None:
        pairing = PairingManager(device_store, cert_sha256=_listener_cert_sha256(settings))
    device_store = pairing.store
    bearer = HTTPBearer(auto_error=False)

    def authorize(
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
    ) -> None:
        request.state.coop = None
        request.state.device = None
        request.state.stream_guard = None
        if request.method == "POST" and request.url.path == PAIR_PATH:
            return  # the one unauthenticated route: the code in the body is the credential
        whoami = request.method == "GET" and request.url.path == WHOAMI_PATH
        # /capabilities answers a bad cooperation token with the same reasoned 401 as /whoami.
        whoami = whoami or (request.method == "GET" and request.url.path == CAPABILITIES_PATH)

        def unauthorized(reason: str) -> HTTPException:
            # Only /whoami says why; every other route keeps an
            # indistinguishable bare 401 (a probe learns nothing there).
            if whoami:
                return ReasonedHTTPException(status.HTTP_401_UNAUTHORIZED, "unauthorized", reason)
            return HTTPException(status_code=status.HTTP_401_UNAUTHORIZED)

        if settings.api_token is None:
            return
        if credentials is None or credentials.scheme.lower() != "bearer":
            raise unauthorized("unknown_token")
        if hmac.compare_digest(credentials.credentials, settings.api_token):
            return  # the office-wide token keeps full power
        if not credentials.credentials.startswith(f"{COOP_TOKEN_PREFIX}."):
            token = credentials.credentials
            try:
                device = device_store.authenticate(token)
            except Exception:
                device = None  # storage failure fails closed
            if device is None:
                raise unauthorized("unknown_token")
            request.state.device = device
            request.state.stream_guard = _StreamGuard(
                lambda: pairing.is_revoked(device.device_id), lambda: device_store.authenticate(token) is not None,
            )
            _authorize_device_route(request)
            return
        try:
            principal = verify_coop_token(
                client, settings.pod, settings.tenant, credentials.credentials
            )
        except Exception:
            principal = None  # storage failure fails closed
        if principal is None:
            reason = "unknown_token"
            if whoami:
                try:
                    reason = diagnose_coop_token(
                        client, settings.pod, settings.tenant, credentials.credentials
                    )
                except Exception:
                    pass
            raise unauthorized(reason)
        request.state.coop = principal
        _authorize_coop_route(request, principal)

    app = FastAPI(
        title="h-mesh api",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        dependencies=[Depends(authorize)],
    )
    app.state.redis = client
    app.state.settings = settings
    app.state.pairing = pairing
    app.add_exception_handler(ReasonedHTTPException, _reasoned_http_exception_handler)
    # The memory indexer's socket (`$H_MESH_RUN_DIR/memory.sock`). Only the operator token ever reaches
    # code that uses it: a cooperation token is refused before any handler runs.
    if memory_socket is None:
        from services.memory_indexer import default_run_dir

        memory_socket = default_run_dir(settings.tenant) / MEMORY_SOCKET_NAME
    memory = MemoryClient(memory_socket, read_timeout=MEMORY_READ_TIMEOUT_S)
    memory_probe = MemoryClient(memory_socket, read_timeout=MEMORY_PROBE_TIMEOUT_S)
    memory_store = VectorMemoryStore(client, settings.pod, settings.tenant)  # no encoder: only ever used to forget

    if settings.api_published and settings.api_cors_origins:
        # Loopback-only never adds this middleware at all — the container is
        # the trust boundary there and CORS has nothing to say about it
        # (docs/TODO.md "security: what is left after build 36"). Published
        # with no origins configured means no browser origin is allowed,
        # deliberately: the operator opts in per origin rather than getting a
        # wildcard by default once the door leaves the container.
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(settings.api_cors_origins),
            allow_methods=["GET", "POST", "PATCH", "DELETE"],
            allow_headers=["Authorization", "Content-Type", "Idempotency-Key", "Last-Event-ID"],
            expose_headers=["X-H-Mesh-Stream-Id"],
        )

    @app.get("/openapi.json", include_in_schema=False)
    def openapi() -> Any:
        return schemas.add_request_components(get_openapi(title=app.title, version="0.1.0", routes=app.routes))

    @app.get("/docs", include_in_schema=False)
    def docs() -> Any:
        return get_swagger_ui_html(openapi_url="/openapi.json", title=app.title + " - Swagger UI")

    @app.get("/redoc", include_in_schema=False)
    def redoc() -> Any:
        return get_redoc_html(openapi_url="/openapi.json", title=app.title + " - ReDoc")

    @app.get("/restdoc", response_class=HTMLResponse, include_in_schema=False)
    def restdoc() -> HTMLResponse:
        return HTMLResponse(content=_render_restdoc_html(app))

    @app.get("/health", response_model=schemas.HealthResponse)
    def health() -> dict[str, str]:
        return {"status": "ok"}

    def _caller(request: Request) -> tuple[dict[str, Any] | None, str | None, list[str]]:
        """``(coop principal, participant, kinds)`` for the request's token.

        A cooperation token whose participant is no longer an enrolled ``api``
        participant is a ``401 participant_not_enrolled``.
        """
        coop = getattr(request.state, "coop", None)
        if coop is None:
            # The office-wide token (or an open API) is not bound to anyone.
            return None, None, ["*"]
        participant, kinds = coop["participant"], list(coop["kinds"])
        try:
            enrolled = port_type(client, pod=settings.pod, tenant=settings.tenant, agent=participant) == "api"
        except (KeyError, TypeError):
            enrolled = False
        if not enrolled:
            raise ReasonedHTTPException(
                status.HTTP_401_UNAUTHORIZED, "unauthorized", "participant_not_enrolled"
            )
        return coop, participant, kinds

    @app.get(CAPABILITIES_PATH, response_model=schemas.CapabilitiesResponse, response_model_exclude_unset=True)
    def get_capabilities(request: Request) -> dict[str, Any]:
        """The office limits, the caller's grants and its role; the operator also gets the host's account names.

        No Redis read but the enrolment check. For the operator token alone it also lists the host's
        account names (a read-only directory listing, names only) and probes the memory indexer for
        `memory.available`: one short ping of its socket, which in turn pings Redis (never an error;
        a stopped indexer or a Redis outage reads `false`). A cooperation token never sees either and
        causes neither the listing nor the probe.
        """
        coop, participant, kinds = _caller(request)
        device = getattr(request.state, "device", None)
        # A paired device sees neither the host's account inventory nor the memory probe (operator only).
        operator = coop is None and device is None
        return capabilities.capabilities_response(
            pod=settings.pod, tenant=settings.tenant, coop=coop, participant=participant,
            kinds=list(DEVICE_KINDS) if device is not None else kinds, device=device is not None,
            prompt_bytes=AGUI_MAX_PROMPT_BYTES, envelope_bytes=DEFAULT_ENVELOPE_MAX_BYTES,
            attachment_bytes=ATTACHMENT_MAX_BYTES, document_bytes=ATTACHMENT_MAX_BYTES,
            accounts=_discover_accounts(capabilities.ACCOUNT_CLIS) if operator else None,
            memory_available=memory_probe.ping() if operator else None,
        )

    @app.get(WHOAMI_PATH, response_model=schemas.WhoamiResponse, response_model_exclude_unset=True)
    def whoami(request: Request) -> dict[str, Any]:
        _, participant, kinds = _caller(request)
        office = f"{settings.pod}/{settings.tenant}"
        device: PairedDevice | None = getattr(request.state, "device", None)
        if device is not None:
            # Additive: an operator or cooperation token's answer keeps its exact shape.
            return {
                "office": office, "participant": None, "kinds": list(DEVICE_KINDS), "api": WHOAMI_API_VERSION,
                "kind": "device", "device_id": device.device_id, "device_name": device.name,
            }
        return {"office": office, "participant": participant, "kinds": kinds, "api": WHOAMI_API_VERSION}

    @app.post(PAIR_PATH, include_in_schema=False, status_code=status.HTTP_201_CREATED)
    async def pair_device(request: Request) -> JSONResponse:
        """Redeem a pairing code for a per-device token (unauthenticated; docs/pairing.md)."""
        headers = {"Cache-Control": "no-store"}
        try:
            if not pairing.enabled:
                raise pair_unavailable()
            declared = request.headers.get("content-length")
            if declared is not None and (not declared.isdigit() or int(declared) > PAIR_MAX_BODY_BYTES):
                raise pair_invalid_request("request body is larger than 1024 bytes")
            body = b""
            async for chunk in request.stream():
                body += chunk
                if len(body) > PAIR_MAX_BODY_BYTES:
                    raise pair_invalid_request("request body is larger than 1024 bytes")
            code, name = parse_pair_request(request.headers.get("content-type"), body)
            result = await asyncio.to_thread(pairing.claim, code, name)
        except PairingError as exc:
            return JSONResponse(exc.body(), status_code=exc.status, headers=headers)
        return JSONResponse(result, status_code=status.HTTP_201_CREATED, headers=headers)

    def _agent_setting(agent: str, resource: str) -> str | None:
        try:
            raw = client.get(prefix(settings.pod, settings.tenant, agent=agent, resource=resource))
        except Exception:
            return None
        value = (_clean_text(raw) or "").strip() if raw else ""
        return value or None

    def _presence(agent: str) -> dict[str, str]:
        """`{state, since, last_activity}`; a missing or unexpected state reads `unknown`, never `offline`."""
        try:
            raw = client.hgetall(prefix(settings.pod, settings.tenant, agent, "presence")) or {}
        except Exception:
            raw = {}

        def field(name: str) -> str:
            return _clean_text(raw.get(name.encode()) or raw.get(name)) or ""

        state = field("state")
        return {
            "state": state if state in ("working", "idle", "unknown") else "unknown",
            "since": field("since"),
            "last_activity": field("last_activity"),
        }

    def _delivery_unverified(agent: str) -> bool:
        """True while the agent has a `blocked` record (an unverified earlier delivery); False if unreadable."""
        try:
            return bool(client.hgetall(prefix(settings.pod, settings.tenant, agent, "blocked")))
        except Exception:
            return False

    def _paused(agent: str) -> bool:
        """Whether the agent's pause marker is set (the `paused` key `PauseAgent` writes).

        Read per agent, and never UTF-8 decoded: any stored value is truthy, and a
        missing key, a read error or a WRONGTYPE key reads `False`, so one bad key
        cannot fail a listing.
        """
        try:
            return bool(client.get(prefix(settings.pod, settings.tenant, agent=agent, resource="paused")))
        except Exception:
            return False

    def _switching(agent: str) -> dict[str, str] | None:
        """The agent's in-flight port swap `{from, to, since, stream_id}`, or None: a missing, corrupt or
        unreadable marker reads None, so one bad key never fails a listing."""
        return port_switch.read_marker(client, settings.pod, settings.tenant, agent)

    def _cluster_of(agent: str, kind: str | None) -> str | None:
        """An openshell agent's cluster name (`default` = the env-backed gateway); None for every other port type,
        and for a binding that cannot be read (never a guess)."""
        if kind != "openshell":
            return None
        try:
            bound = openshell_clusters.bound_cluster(client, settings.pod, settings.tenant, agent)
        except Exception:
            return None
        return bound or openshell_clusters.DEFAULT_CLUSTER

    def _refuse_if_switching(agent: str) -> None:
        """409 `swap_in_progress` while a live tmux <-> headless swap owns `agent` (an unreadable marker counts)."""
        if port_switch.marker_present(client, settings.pod, settings.tenant, agent):
            raise ReasonedHTTPException(status.HTTP_409_CONFLICT, "swap_in_progress", "swap_in_progress")

    def _stored_lead() -> str | None:
        """The name in the office's `lead` key, or None for a missing, non-UTF-8, malformed or reserved value
        (`api`, `host`, `relay`), a WRONGTYPE key or a Redis error: one bad key never fails `/agents`.

        Whether that name IS the lead is decided by the caller from the `port_type` it already read for its own
        response (`_is_lead`), so a response never contradicts itself when the registry changes mid-read."""
        try:
            name = _clean_text(client.get(prefix(settings.pod, settings.tenant, resource="lead")))
            if not name:
                return None
            name = validate_segment(name)
        except Exception:
            return None
        return None if name in FIXED_PARTICIPANTS else name

    def _is_lead(name: str, kind: str | None, stored: str | None) -> bool:
        """Only an enrolled colleague (`tmux`, `headless`, `openshell`) can be the lead, whatever the registry says about a fixed participant."""
        return stored is not None and name == stored and kind in COLLEAGUE_PORT_TYPES and name not in FIXED_PARTICIPANTS

    def _provider_models() -> dict[str, str]:
        """Provider NAME -> its non-secret model name. Addresses and tokens are never read out of here."""
        try:
            listed = provider_config.list_providers(settings.tenant)
        except Exception:
            return {}  # an unreadable store means "model unknown", not a failed roster
        models: dict[str, str] = {}
        for item in listed:
            name, model = _clean_text(item.get("name")), _clean_text(item.get("model"))
            if name and model and model.strip():
                models[name] = model
        return models

    @app.get("/agents", response_model=schemas.AgentsResponse)
    def agents(request: Request) -> dict[str, Any]:
        # Sampled before any snapshot read: an event landing during the read is then
        # after this cursor and is replayed, never missed.
        events_cursor = _events_cursor(client, prefix(settings.pod, settings.tenant, resource="events"))
        # A paired device never learns the host's account names (as on /capabilities): the listing is not
        # even read for it, and every target's `tuning.accounts` is empty.
        hide_accounts = getattr(request.state, "device", None) is not None

        def accounts_of(cli: str | None) -> list[str] | None:
            if cli not in capabilities.ACCOUNT_CLIS:
                return None
            if hide_accounts:
                return []
            if cli not in accounts:
                accounts.update(_discover_accounts((cli,)))
            return accounts[cli]

        registry_key = prefix(settings.pod, settings.tenant, resource="registry")
        # One unreadable registry entry is left out; it never fails the roster.
        names = sorted({name for name in map(_clean_text, client.hkeys(registry_key)) if name})
        provider_models = _provider_models()
        stored_lead = _stored_lead()
        accounts: dict[str, list[str]] = {}  # per CLI, read once for the whole roster
        details = []
        for name in names:
            kind = _clean_text(client.hget(registry_key, name))
            colleague = kind in COLLEAGUE_PORT_TYPES
            cli = _agent_setting(name, "launch") if colleague else None
            provider = _agent_setting(name, "provider") if colleague else None
            model = None
            if colleague:
                model = _agent_setting(name, "model") or provider_models.get(provider_config.normalize_name(provider or ""))
            details.append({
                "agent": name,
                "port_type": kind,
                "lead": _is_lead(name, kind, stored_lead),
                # The provider's NAME only: its address and token never leave the host.
                "cli": cli,
                "provider": provider,
                "presence": _presence(name),
                "paused": _paused(name),
                "delivery_unverified": _delivery_unverified(name),
                "model": model,
                "effort": _agent_setting(name, "effort") if colleague else None,
                "capabilities": (
                    capabilities.target_capabilities(
                        kind, cli, model,
                        accounts=accounts_of(cli),
                    )
                    if colleague else None
                ),
                "context": (
                    read_agent_context(client, settings.pod, settings.tenant, name)
                    if kind == "tmux" else None
                ),
                "switching": _switching(name) if colleague else None,
                "cluster": _cluster_of(name, kind),
            })
        # From the very rows above: the top-level name exists in `agents` and is the one row marked `lead`.
        lead = next((item["agent"] for item in details if item["lead"]), None)
        return {"agents": names, "lead": lead, "agent_details": details, "events_cursor": events_cursor}

    def _hire_error(detail: str) -> HTTPException:
        return HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=detail)

    def _optional_segment(body: dict[str, Any], field: str) -> str | None:
        value = body.get(field)
        if value is None:
            return None
        try:
            if not isinstance(value, str) or not value:
                raise KeyError(value)
            prefix("check", "check", agent=value, resource="provider")
        except KeyError:
            raise _hire_error(f"{field} must be a lowercase name (letters, digits, hyphens)") from None
        return value

    def _optional_text(body: dict[str, Any], field: str) -> str | None:
        value = body.get(field)
        if value is None:
            return None
        if not isinstance(value, str) or not value.strip() or any(ord(c) < 32 or ord(c) == 127 for c in value):
            raise _hire_error(f"{field} must be a non-empty single-line string")
        return value

    @app.post(
        "/agents", status_code=status.HTTP_202_ACCEPTED, response_model=schemas.HireResponse,
        openapi_extra=schemas.request_body(schemas.HireRequest),
    )
    def hire_agent(body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Queue a StartAgent for the host: the same request `h-mesh hire` makes."""
        unknown = sorted(set(body) - _HIRE_KEYS)
        if unknown:
            raise _hire_error(f"unknown field {unknown[0]!r}")
        name = body.get("name")
        try:
            if not isinstance(name, str):
                raise KeyError(name)
            validate_segment(name)
            prefix(settings.pod, settings.tenant, agent=name)
        except KeyError:
            raise _hire_error("name must be a lowercase name (letters, digits, hyphens; not all digits)") from None
        if name in RESERVED_AGENT_NAMES:
            raise _hire_error(f"{name!r} is a reserved name")
        cli = body.get("cli", "claude")
        if cli not in HIRE_CLIS:
            raise _hire_error(f"cli must be one of: {', '.join(HIRE_CLIS)}")
        kind = body.get("port_type", "headless")
        if kind not in HIRE_PORT_TYPES:
            raise _hire_error(f"port_type must be one of: {', '.join(HIRE_PORT_TYPES)}")
        provider = _optional_segment(body, "provider")
        profile = _optional_segment(body, "profile")
        model = _optional_text(body, "model")
        effort = body.get("effort")
        if effort is not None and effort not in HIRE_EFFORTS:
            raise _hire_error(f"effort must be one of: {', '.join(HIRE_EFFORTS)}")
        cwd = _optional_text(body, "cwd")
        if kind not in ("headless", "openshell") and (model is not None or effort is not None):
            raise _hire_error("model and effort only apply to headless or openshell agents")
        if cwd is not None and kind != "headless":
            raise _hire_error("cwd only applies to headless agents")
        cluster = _optional_segment(body, "cluster")
        if cluster is not None:
            if kind != "openshell":
                raise _hire_error("cluster only applies to openshell agents")
            try:
                openshell_clusters.get_cluster(client, settings.pod, settings.tenant, cluster)
            except openshell_clusters.ClusterError as exc:
                raise _hire_error(f"cluster {cluster!r}: {exc}") from None
        if is_member(client, pod=settings.pod, tenant=settings.tenant, agent=name):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"agent {name!r} is already enrolled")
        payload: dict[str, Any] = {"agent": name, "port_type": kind, "cli": cli}
        for field, value in (("provider", provider), ("profile", profile), ("model", model),
                             ("effort", effort), ("cwd", cwd), ("cluster", cluster)):
            if value is not None:
                payload[field] = value
        if kind == "tmux":
            # As `h-mesh hire` does: without it a rehired name resumes old session history.
            payload["resume"] = False
        try:
            stream_id = send(
                client, pod=settings.pod, tenant=settings.tenant, source="api", destination="host",
                payload=payload, kind="StartAgent", module="api",
            )
        except EnvelopeError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {"agent": name, "port_type": kind, "cli": cli, "stream_id": stream_id}

    @app.delete("/agents/{agent}", status_code=status.HTTP_202_ACCEPTED, response_model=schemas.RetireResponse)
    def retire_agent(agent: str) -> dict[str, Any]:
        """Queue a StopAgent for the host: the same request `h-mesh let-go` makes."""
        try:
            prefix(settings.pod, settings.tenant, agent=agent)
        except KeyError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="invalid agent") from exc
        if agent in FIXED_PARTICIPANTS:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=f"{agent!r} is a system participant")
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        if port_type(client, pod=settings.pod, tenant=settings.tenant, agent=agent) not in COLLEAGUE_PORT_TYPES:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="not a colleague agent")
        _refuse_if_switching(agent)
        try:
            stream_id = send(
                client, pod=settings.pod, tenant=settings.tenant, source="api", destination="host",
                payload={"agent": agent}, kind="StopAgent", module="api",
            )
        except EnvelopeError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {"agent": agent, "stream_id": stream_id}

    @app.post(
        "/agents/{agent}/port", status_code=status.HTTP_202_ACCEPTED, response_model=schemas.SwitchPortResponse,
        openapi_extra=schemas.request_body(schemas.SwitchPortRequest),
    )
    def switch_agent_port(
        agent: str, request: Request, body: dict[str, Any] = Depends(_json_object_body),
    ) -> dict[str, Any]:
        """Queue a SwitchPort for the host: move a colleague between the tmux and headless ports, live.

        Operator only (`agents_switch_port`). Everything the host would refuse is answered here first, so a 202
        means the swap was queued; its outcome is `GET /deliveries/{stream_id}`.
        """
        try:
            idempotency_key = idempotency.validate_header_values(request.headers.getlist("idempotency-key"))
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        try:
            prefix(settings.pod, settings.tenant, agent=agent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        unknown = sorted(set(body) - _SWITCH_PORT_BODY_KEYS)
        if unknown:
            raise _hire_error(f"unknown field {unknown[0]!r}")
        target = body.get("port_type")
        if target not in port_switch.PORT_TYPES:
            raise _hire_error(f"port_type must be one of: {', '.join(port_switch.PORT_TYPES)}")
        model = _optional_text(body, "model")
        effort = body.get("effort")
        if effort is not None and effort not in port_switch.EFFORTS:
            raise _hire_error(f"effort must be one of: {', '.join(port_switch.EFFORTS)}")
        if target == "tmux" and (model is not None or effort is not None):
            raise _hire_error("model and effort only apply to port_type 'headless'")
        if agent in FIXED_PARTICIPANTS or not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        current = port_type(client, pod=settings.pod, tenant=settings.tenant, agent=agent)
        if current not in port_switch.PORT_TYPES:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="only a tmux or headless agent can switch port")
        _refuse_if_switching(agent)
        if current == target:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"agent is already on port_type {target!r}")
        if target == "tmux" and _agent_setting(agent, "cwd") is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="the agent has a custom workspace (cwd); a tmux window always uses the default one",
            )
        if target == "headless" and _agent_setting(agent, "launch") not in HIRE_CLIS:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="the agent's cli cannot run headless")
        payload: dict[str, Any] = {"agent": agent, "port_type": target}
        for name, value in (("model", model), ("effort", effort)):
            if value is not None:
                payload[name] = value
        reservation = None
        if idempotency_key is not None:
            reservation = (
                idempotency.redis_key(settings.pod, settings.tenant, "operator:api", idempotency_key),
                idempotency.fingerprint(destination="host", source="api", kind="SwitchPort", payload=payload),
            )
            try:
                replay = idempotency.begin(client, *reservation)
            except idempotency.IdempotencyConflict as exc:
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
            if replay is not None:
                return replay
        try:
            stream_id = send(
                client, pod=settings.pod, tenant=settings.tenant, source="api", destination="host",
                payload=payload, kind="SwitchPort", module="api",
            )
        except EnvelopeError as exc:
            if reservation is not None:
                idempotency.release(client, reservation[0])
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        response = {"agent": agent, "from_port_type": current, "port_type": target, "stream_id": stream_id}
        if reservation is not None:
            idempotency.complete(client, *reservation, response)
        return response

    def _cluster_rows() -> list[dict[str, Any]]:
        """The env-backed default (when configured) and every registered cluster, redacted; a bad row is its own entry."""
        entries = openshell_clusters.read_all(client, settings.pod, settings.tenant)
        counts: dict[str | None, int] = {}
        for bound in openshell_clusters.bindings(client, settings.pod, settings.tenant).values():
            key = None if isinstance(bound, openshell_clusters.ClusterError) else bound
            counts[key] = counts.get(key, 0) + 1
        rows = []
        default = openshell_clusters.default_summary(os.environ, counts.get(None, 0))
        if default is not None:
            rows.append(default)
        for entry in entries:
            if entry.config is None:
                rows.append({"name": entry.name, "source": "registry", "valid": False, "error": entry.error})
            else:
                rows.append(openshell_clusters.cluster_summary(entry.config, counts.get(entry.name, 0)))
        return rows

    @app.get("/clusters", response_model=schemas.ClustersResponse, response_model_exclude_unset=True)
    def list_clusters() -> dict[str, Any]:
        """The OpenShell clusters, redacted (operator only): never a key path, token or token value."""
        try:
            return {"clusters": _cluster_rows()}
        except redis.exceptions.RedisError as exc:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="cluster listing failed") from exc

    @app.post(
        "/clusters", status_code=status.HTTP_201_CREATED, response_model=schemas.ClusterSummary, response_model_exclude_unset=True,
        openapi_extra=schemas.request_body(schemas.ClusterCreateRequest),
    )
    def create_cluster(body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Register a named OpenShell cluster (operator only). Nothing secret is stored: TLS file paths and the NAME
        of the bearer-token variable only."""
        unknown = sorted(set(body) - _CLUSTER_KEYS)
        if unknown:
            raise _hire_error(f"unknown field {unknown[0]!r}")
        name = body.get("name")
        if not isinstance(name, str):
            raise _hire_error("name must be a lowercase name (letters, digits, hyphens; not all digits)")
        fields = {key: value for key, value in body.items() if key != "name"}
        try:
            config = openshell_clusters.add_cluster(client, settings.pod, settings.tenant, name, fields)
        except openshell_clusters.ClusterError as exc:
            code = status.HTTP_409_CONFLICT if exc.code in ("exists", "limit") else status.HTTP_400_BAD_REQUEST
            raise HTTPException(status_code=code, detail=str(exc)) from None
        except redis.exceptions.RedisError as exc:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="cluster store unavailable") from exc
        return openshell_clusters.cluster_summary(config, 0)

    @app.delete("/clusters/{name}", response_model=schemas.ClusterDeleteResponse)
    def delete_cluster(name: str) -> dict[str, Any]:
        """Unregister a cluster (operator only); 409 while an enrolled agent is still bound to it."""
        if name == openshell_clusters.DEFAULT_CLUSTER:
            raise _hire_error("the default cluster comes from OPENSHELL_GATEWAY_* and cannot be deleted here")
        try:
            validate_segment(name)
        except KeyError:
            raise HTTPException(status_code=404, detail="unknown cluster") from None
        try:
            openshell_clusters.remove_cluster(client, settings.pod, settings.tenant, name)
        except openshell_clusters.ClusterError as exc:
            code = status.HTTP_404_NOT_FOUND if exc.code == "unknown" else status.HTTP_409_CONFLICT
            raise HTTPException(status_code=code, detail=str(exc)) from None
        except redis.exceptions.RedisError as exc:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="cluster store unavailable") from exc
        return {"deleted": name}

    @app.get("/providers", response_model=schemas.ProvidersResponse)
    def providers() -> dict[str, Any]:
        try:
            listed = provider_config.list_providers(settings.tenant)
        except provider_config.ProviderConfigError:
            # The store itself is unreadable; nothing in the body can be trusted or safely echoed.
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="provider store unreadable") from None
        return {"providers": listed}

    def _provider_text(body: dict[str, Any], field: str, *, required: bool) -> str | None:
        value = body.get(field)
        if value is None:
            if required:
                raise _hire_error(f"{field} is required")
            return None
        # The message names the field, never the value: it may be a credential.
        if not isinstance(value, str) or not value.strip() or any(
            c.isspace() or ord(c) < 32 or ord(c) == 127 for c in value.strip()
        ):
            raise _hire_error(f"{field} must be a non-empty single-line string without spaces")
        return value.strip()

    def _provider_info(name: str, url: str, model: str | None, small_model: str | None, token: str | None) -> dict[str, Any]:
        return {"name": name, "url": url, "model": model, "small_model": small_model, "has_token": bool(token)}

    @app.post(
        "/providers", response_model=schemas.ProviderWriteResponse,
        responses={201: {"model": schemas.ProviderWriteResponse, "description": "provider created"}},
        openapi_extra=schemas.request_body(schemas.ProviderWriteRequest),
    )
    def add_provider(response: Response, body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Add or update a runtime provider (the same store as `h-mesh provider-add`)."""
        if set(body) - {"name", "url", "model", "small_model", "token"}:
            # A fixed message: a misplaced URL or token can land in a key.
            raise _hire_error("unknown field in provider payload")
        try:
            name = provider_config.validate_name(body.get("name") if isinstance(body.get("name"), str) else "")
            url = provider_config.normalize_url(body.get("url"))
        except provider_config.ProviderConfigError as exc:
            raise _hire_error(str(exc)) from None
        model = _provider_text(body, "model", required=True)
        small_model = _provider_text(body, "small_model", required=False)
        token = _provider_text(body, "token", required=False)
        try:
            existed = provider_config.add_provider(settings.tenant, name, url, model, small_model, token)
        except provider_config.ProviderConfigError:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="provider store unusable") from None
        except OSError:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="provider store not writable") from None
        response.status_code = status.HTTP_200_OK if existed else status.HTTP_201_CREATED
        return {**_provider_info(name, url, model, small_model, token), "existed": existed}

    @app.delete("/providers/{name}", response_model=schemas.ProviderRemoveResponse)
    def remove_provider(name: str) -> dict[str, str]:
        """Remove a provider; an inherited one is hidden. Agents bound to it fail closed afterwards."""
        try:
            slug = provider_config.validate_name(name)
        except provider_config.ProviderConfigError as exc:
            raise _hire_error(str(exc)) from None
        try:
            provider_config.remove_provider(settings.tenant, slug)
        except KeyError:
            raise HTTPException(status_code=404, detail="unknown provider") from None
        except provider_config.ProviderConfigError:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="provider store unusable") from None
        except OSError:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="provider store not writable") from None
        return {"removed": slug}

    @app.get("/deliveries/{stream_id}", response_model=schemas.DeliveryResponse)
    def delivery_status(stream_id: str) -> dict[str, Any]:
        """Where a sent message is, read-only: the same answer as `h-mesh delivery`."""
        if not _STREAM_ID_RE.fullmatch(stream_id):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="stream_id must be 32 lowercase hex characters")
        try:
            result = trace_delivery(client, pod=settings.pod, tenant=settings.tenant, stream_id=stream_id)
        except redis.exceptions.RedisError as exc:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="delivery lookup failed") from exc
        # A SwitchPort that failed says why (`drain_timeout`, `invalid_state`, `host_error`).
        outcome = port_switch.read_outcome(client, settings.pod, settings.tenant, stream_id)
        if outcome is not None and outcome["state"] == "failed":
            result["reason"] = outcome["reason"]
        return result

    def _colleague_or_member(agent: str) -> None:
        try:
            prefix(settings.pod, settings.tenant, agent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")

    @app.get("/agents/{agent}/dead", response_model=schemas.DeadLettersResponse)
    def agent_dead_letters(agent: str, limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        """Recent dead-lettered envelopes for an agent, newest first, summarised."""
        _colleague_or_member(agent)
        key = prefix(settings.pod, settings.tenant, agent, "dead")
        depth = client.llen(key)
        # Entries are appended at the tail, so the newest are the last `limit`.
        raw_entries = list(reversed(client.lrange(key, -limit, -1)))
        return {
            "agent": agent,
            "depth": depth,
            "dead": [_dead_summary(position, raw) for position, raw in enumerate(raw_entries)],
        }

    def _since(value: str | None):
        if value is None:
            return None
        parsed = parse_timestamp(value)
        if parsed is None:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="since must be an ISO-8601 timestamp")
        return parsed

    @app.get("/usage", response_model=schemas.UsageResponse)
    def office_usage(since: str | None = None) -> dict[str, Any]:
        """Token usage across the office: the data of `h-mesh usage --json`."""
        report = collect_usage(client, settings.pod, settings.tenant, since_dt=_since(since))
        by_agent: dict[str, dict[str, Any]] = {}
        for row in report["rows"]:
            entry = by_agent.setdefault(row["agent"], {"agent": row["agent"], "usd": 0.0, "headless_runs": 0})
            entry["usd"] += row["usd"] or 0.0
        for row in report["headless"]:
            entry = by_agent.setdefault(row["agent"], {"agent": row["agent"], "usd": 0.0, "headless_runs": 0})
            entry["headless_runs"] += row["runs"]
        return {
            "rows": report["rows"],
            "total_usd": round(report["total_usd"], 2),
            "headless": report["headless"],
            "by_agent": [{**v, "usd": round(v["usd"], 4)} for _, v in sorted(by_agent.items())],
        }

    @app.get("/agents/{agent}/usage", response_model=schemas.AgentUsageResponse)
    def agent_usage(agent: str, limit: int = Query(default=50, ge=1, le=500)) -> dict[str, Any]:
        """Recent raw `headless.usage` runs for an agent (newest first) and their totals."""
        _colleague_or_member(agent)
        key = prefix(settings.pod, settings.tenant, agent=agent, resource="headless.usage")
        runs = [r for r in (_json_record(raw) for raw in client.lrange(key, 0, limit - 1)) if r is not None]
        totals: dict[str, float] = {}
        incomplete = False
        for record in runs:
            if record.get("usage_is_incomplete") is True:
                incomplete = True
            usage = record.get("usage")
            if isinstance(usage, dict):
                for name, value in usage.items():
                    if finite_number(value):
                        totals[str(name)] = totals.get(str(name), 0) + value
        return {
            "agent": agent,
            "runs": runs,
            "summary": {"runs": len(runs), "usage": totals, "usage_is_incomplete": incomplete},
        }

    @app.get("/messages", response_model=schemas.MessagesResponse)
    def office_messages(
        after: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> dict[str, Any]:
        feed_key = prefix(settings.pod, settings.tenant, resource="feed")
        messages, last_id = _read_stream_page(
            client, feed_key, after, limit, "message", normalize=_clean_feed_message
        )
        return {"messages": messages, "next_cursor": last_id or after}

    @app.get("/messages/stream", include_in_schema=False)
    async def office_messages_stream(request: Request, after: str | None = None) -> StreamingResponse:
        feed_key = prefix(settings.pod, settings.tenant, resource="feed")
        return await _stream_response(request, client, feed_key, "message", after, "message", normalize=_clean_feed_message)

    def _live_run_agent(agent: str) -> None:
        # Only the headless and openshell ports publish run events and poll for cancellation.
        _colleague_or_member(agent)
        if port_type(client, pod=settings.pod, tenant=settings.tenant, agent=agent) not in LIVE_RUN_PORT_TYPES:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST, detail="agent is not a headless or openshell agent"
            )

    @app.get("/agents/{agent}/runs/stream", include_in_schema=False)
    async def agent_runs_stream(
        agent: str, request: Request, after: str | None = None, stream_id: str | None = None,
    ) -> StreamingResponse:
        """Live events of a headless or openshell agent's runs (SSE `event: run`); `stream_id` narrows it to one message."""
        _live_run_agent(agent)
        if stream_id is not None and not _STREAM_ID_RE.fullmatch(stream_id):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="stream_id must be 32 lowercase hex characters")

        def only(entry: dict[str, Any]) -> dict[str, Any] | None:
            return entry if stream_id is None or entry.get("stream_id") == stream_id else None

        key = prefix(settings.pod, settings.tenant, agent=agent, resource="runs.stream")
        return await _stream_response(request, client, key, "run", after, "event", normalize=only)

    @app.post(
        "/agents/{agent}/runs/{run_id}/cancel", status_code=status.HTTP_202_ACCEPTED,
        response_model=schemas.RunCancelResponse,
    )
    def cancel_run(agent: str, run_id: str) -> dict[str, str]:
        """Ask the headless or openshell port to stop a live run (by its h-agent run_id or the message's stream_id)."""
        _live_run_agent(agent)
        try:
            key = cancel_key(settings.pod, settings.tenant, agent, run_id)
        except ValueError:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="invalid run_id") from None
        client.set(key, _now_iso_utc(), ex=CANCEL_TTL_SECONDS)
        return {"agent": agent, "run_id": run_id, "status": "cancel_requested"}

    @app.post(
        "/agents/{agent}/ag-ui",
        openapi_extra={
            **schemas.request_body(schemas.RunAgentInput),
            "responses": {
                "200": {
                    "description": "AG-UI 1.0 Server-Sent Events stream (`data: <compact-json>\\n\\n`)",
                    "content": {"text/event-stream": {"schema": {"type": "string"}}},
                }
            },
        },
    )
    async def agent_agui(agent: str, request: Request) -> StreamingResponse:
        """Zero-dependency AG-UI 1.0 HTTP/SSE endpoint backed by a headless or openshell agent."""
        _live_run_agent(agent)
        try:
            raw_body = await request.json()
        except (ValueError, UnicodeDecodeError):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="request body must be valid JSON",
            ) from None
        try:
            parsed = parse_run_agent_input(raw_body)
        except AgUiInputError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None

        runs_key = prefix(settings.pod, settings.tenant, agent=agent, resource="runs.stream")
        inbox_key = prefix(settings.pod, settings.tenant, agent="api", resource="inbox")
        # Race-free cursor snapshots BEFORE sending so even an instant run or reply is never missed.
        initial_cursor = await asyncio.to_thread(_latest_stream_id, client, runs_key)
        initial_inbox_cursor = await asyncio.to_thread(_latest_stream_id, client, inbox_key)

        correlation_id = uuid.uuid4().hex
        try:
            stream_id = await asyncio.to_thread(
                send,
                client,
                pod=settings.pod,
                tenant=settings.tenant,
                source="api",
                destination=agent,
                kind="Message",
                payload={"text": parsed.prompt, "context": parsed.context},
                correlation_id=correlation_id,
                module="api",
            )
        except EnvelopeError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from None

        translator = AgUiEventTranslator(parsed.thread_id, parsed.run_id, agent)
        guard = getattr(request.state, "stream_guard", None)

        def _request_cancel() -> None:
            try:
                key = cancel_key(settings.pod, settings.tenant, agent, stream_id)
                client.set(key, _now_iso_utc(), ex=CANCEL_TTL_SECONDS)
            except Exception:
                pass

        async def event_generator():
            cursor = initial_cursor
            inbox_cursor = initial_inbox_cursor
            run_completed_seen = False
            now = time.monotonic()
            last_sent = now
            last_failure_check = now
            deadline = now + AGUI_RUN_TIMEOUT_S

            def only_this_run(entry: dict[str, Any]) -> dict[str, Any] | None:
                return entry if entry.get("stream_id") == stream_id else None

            def only_correlated_reply(entry: dict[str, Any]) -> dict[str, Any] | None:
                if (
                    entry.get("kind") == "Message"
                    and entry.get("in_reply_to") == stream_id
                    and isinstance(entry.get("l2"), dict)
                    and entry["l2"].get("source") == agent
                    and isinstance(entry.get("payload"), dict)
                    and isinstance(entry["payload"].get("text"), str)
                ):
                    return entry
                return None

            async def check(force: bool = False) -> None:
                """End this stream (never the run) if the device was revoked: before frames, after awaits and,
                `force`d, before anything irreversible."""
                if guard is not None and not await guard.still_valid(force):
                    raise _DeviceRevoked

            async def _wait_for_correlated_reply(wait_until: float) -> tuple[str | None, str | None]:
                nonlocal inbox_cursor
                while True:
                    if await request.is_disconnected():
                        return None, None
                    await check()
                    try:
                        reply_entries, last_inbox_id = await asyncio.to_thread(
                            _read_stream_page,
                            client,
                            inbox_key,
                            inbox_cursor,
                            100,
                            "envelope",
                            only_correlated_reply,
                        )
                    except Exception:
                        return None, "stream_read_error"
                    await check()
                    if last_inbox_id is not None:
                        inbox_cursor = last_inbox_id
                    if reply_entries:
                        return reply_entries[-1]["payload"]["text"], None
                    now_inbox = time.monotonic()
                    if now_inbox >= wait_until:
                        return None, "reply_unavailable"
                    if last_inbox_id is not None:
                        await asyncio.sleep(0)
                        continue
                    await asyncio.sleep(min(SSE_POLL_INTERVAL_S, max(0.0, wait_until - now_inbox)))

            async def _finish_completed():
                nonlocal run_completed_seen
                run_completed_seen = True
                wait_until = min(deadline, time.monotonic() + AGUI_REPLY_WAIT_S)
                reply_text, error_code = await _wait_for_correlated_reply(wait_until)
                if await request.is_disconnected():
                    return []
                if error_code == "stream_read_error":
                    return translator.error_events("stream read failed", "stream_read_error")
                if error_code is not None or not isinstance(reply_text, str) or not reply_text.strip():
                    return translator.error_events("authoritative final reply unavailable", "reply_unavailable")
                return translator.complete_run(final_reply=reply_text)

            try:
                for ev in translator.start_events():
                    yield format_agui_sse(ev)
                last_sent = time.monotonic()

                while not translator.finished:
                    if await request.is_disconnected():
                        break
                    await check()  # a revoked device loses its STREAM: the run keeps going (see `finally`)
                    try:
                        entries, last_id = await asyncio.to_thread(
                            _read_stream_page,
                            client,
                            runs_key,
                            cursor,
                            100,
                            "event",
                            only_this_run,
                        )
                    except Exception:
                        await check(force=True)  # revoked during the read: no cancel, the job is not ours to stop
                        await asyncio.to_thread(_request_cancel)
                        for ev in translator.error_events("stream read failed", "stream_read_error"):
                            yield format_agui_sse(ev)
                        break
                    await check()

                    if last_id is not None:
                        cursor = last_id

                    if entries:
                        for entry in entries:
                            await check()
                            if entry.get("type") == "run.completed":
                                for ev in await _finish_completed():
                                    yield format_agui_sse(ev)
                                break
                            for ev in translator.translate(entry):
                                yield format_agui_sse(ev)
                            if translator.finished:
                                break
                        last_sent = time.monotonic()
                        if translator.finished or run_completed_seen:
                            break
                        if last_sent >= deadline:
                            await check(force=True)
                            await asyncio.to_thread(_request_cancel)
                            for ev in translator.error_events("agent run timed out", "run_timeout"):
                                yield format_agui_sse(ev)
                            break
                        continue

                    now = time.monotonic()
                    if now >= deadline:
                        await check(force=True)
                        await asyncio.to_thread(_request_cancel)
                        for ev in translator.error_events("agent run timed out", "run_timeout"):
                            yield format_agui_sse(ev)
                        break

                    if now - last_failure_check >= AGUI_FAILURE_CHECK_INTERVAL_S:
                        last_failure_check = now
                        failure = await asyncio.to_thread(
                            _check_agui_delivery_failure,
                            client,
                            settings.pod,
                            settings.tenant,
                            agent,
                            stream_id,
                        )
                        await check()
                        if failure is not None:
                            # Final drain of runs.stream first so a real run.failed / run.cancelled
                            # terminal event wins over a generic dead-letter notice.
                            for _ in range(20):
                                if translator.finished or run_completed_seen:
                                    break
                                try:
                                    tail_entries, tail_id = await asyncio.to_thread(
                                        _read_stream_page,
                                        client,
                                        runs_key,
                                        cursor,
                                        100,
                                        "event",
                                        only_this_run,
                                    )
                                except Exception:
                                    break
                                await check()
                                if tail_id is None:
                                    break
                                cursor = tail_id
                                for entry in tail_entries:
                                    await check()
                                    if entry.get("type") == "run.completed":
                                        for ev in await _finish_completed():
                                            yield format_agui_sse(ev)
                                        break
                                    for ev in translator.translate(entry):
                                        yield format_agui_sse(ev)
                                    if translator.finished:
                                        break
                            if not translator.finished and not run_completed_seen:
                                fail_code, fail_msg = failure
                                for ev in translator.error_events(fail_msg, fail_code):
                                    yield format_agui_sse(ev)
                            break

                    if now - last_sent >= SSE_KEEPALIVE_INTERVAL_S:
                        yield ": keepalive\n\n"
                        last_sent = now

                    if last_id is not None:
                        # Advance immediately past skipped/other-run pages without sleeping.
                        await asyncio.sleep(0)
                        continue

                    await asyncio.sleep(SSE_POLL_INTERVAL_S)
            except _DeviceRevoked:
                return  # the closing frame (if the client has not had a terminal one) comes from _guarded_frames
            finally:
                # A client that goes away cancels its run; a device that is REVOKED does not: only its
                # stream ends, the headless or openshell job behind it is untouched.
                if not translator.finished and not run_completed_seen and not (guard is not None and guard.dead()):
                    _request_cancel()

        # Whether a terminal frame (RUN_FINISHED / RUN_ERROR) was actually handed to the client: the translator
        # being `finished` only says one was PRODUCED, and a revoked device may have had it withheld.
        delivered_terminal = False

        def note_frame(frame: str) -> None:
            nonlocal delivered_terminal
            if '"type":"RUN_FINISHED"' in frame or '"type":"RUN_ERROR"' in frame:
                delivered_terminal = True

        def revoked_frames() -> list[str]:
            if delivered_terminal:
                return []
            events = translator.error_events("token revoked", "token_revoked") or [
                {"type": "RUN_ERROR", "message": "token revoked", "code": "token_revoked"}  # finished but never delivered
            ]
            return [format_agui_sse(ev) for ev in events]

        return StreamingResponse(
            event_generator() if guard is None else _guarded_frames(event_generator(), guard, revoked_frames, note_frame),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
                "X-H-Mesh-Stream-Id": stream_id,
            },
        )

    def _event_name(entry: dict[str, Any]) -> str:
        return entry["event"]

    def _office_event(entry: dict[str, Any]) -> dict[str, Any] | None:
        return entry if entry.get("event") in ("message", "run", "alert", "presence") else None

    @app.get("/events/stream", include_in_schema=False)
    async def office_events_stream(request: Request, after: str | None = None) -> StreamingResponse:
        """One SSE connection for the office: `event: message`, `event: run`, `event: alert` and `event: presence` frames."""
        key = prefix(settings.pod, settings.tenant, resource="events")
        return await _stream_response(request, client, key, _event_name, after, "data", normalize=_office_event)

    @app.get("/agents/{agent}", response_model=schemas.AgentStatusResponse)
    def agent_queues(agent: str) -> dict[str, Any]:
        try:
            ingress = prefix(settings.pod, settings.tenant, agent, "ingress")
            egress = prefix(settings.pod, settings.tenant, agent, "egress")
            dead = prefix(settings.pod, settings.tenant, agent, "dead")
            presence_key = prefix(settings.pod, settings.tenant, agent, "presence")
            blocked_key = prefix(settings.pod, settings.tenant, agent, "blocked")
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        # Before the first Redis read of the snapshot, the membership check included.
        events_cursor = _events_cursor(client, prefix(settings.pod, settings.tenant, resource="events"))
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        raw_presence = client.hgetall(presence_key) or {}
        try:
            raw_blocked = client.hgetall(blocked_key) or None
        except Exception:
            raw_blocked = None
        # PresenceSampler never emits "blocked": this hash records only a
        # historical delivery that could not be verified.  Treating it as an
        # admission gate prevents the new attempt that could supply fresh
        # evidence and makes the uncertainty self-perpetuating.  A real
        # inability belongs to the new send's own admission result.
        presence_state = _decode(raw_presence.get(b"state") or raw_presence.get("state")) or "unknown"
        since = _decode(raw_presence.get(b"since") or raw_presence.get("since")) or ""
        last_activity = _decode(raw_presence.get(b"last_activity") or raw_presence.get("last_activity")) or ""
        delivery_unverified = None
        if raw_blocked:
            delivery_unverified = {
                "since": _decode(raw_blocked.get(b"since") or raw_blocked.get("since")) or "",
                "stream_id": _decode(raw_blocked.get(b"stream_id") or raw_blocked.get("stream_id")) or "",
            }
        # Cleaned like the roster's `port_type`: non-UTF-8 registry bytes read as None, never an error.
        agent_port_type = _clean_text(client.hget(prefix(settings.pod, settings.tenant, resource="registry"), agent))
        # Written by the switch's stall monitor (core/ingress_health.py); absent
        # means draining or empty. A read failure must not fail the whole status.
        ingress_stalled = None
        try:
            raw_stall = client.hget(ingress_stalled_key(settings.pod, settings.tenant), agent)
            if raw_stall:
                parsed = json.loads(_decode(raw_stall))
                if isinstance(parsed, dict):
                    ingress_stalled = parsed
        except Exception:
            ingress_stalled = None
        return {
            "agent": agent,
            "port_type": agent_port_type,
            "depths": {
                "ingress": client.llen(ingress),
                "egress": client.llen(egress),
                "dead": client.llen(dead),
            },
            "presence": {
                "state": presence_state,
                "since": since,
                "last_activity": last_activity,
            },
            "paused": _paused(agent),
            "delivery_unverified": delivery_unverified,
            "ingress_stalled": ingress_stalled,
            "lead": _is_lead(agent, agent_port_type, _stored_lead()),
            "context": (
                read_agent_context(client, settings.pod, settings.tenant, agent)
                if agent_port_type == "tmux" else None
            ),
            "switching": _switching(agent) if agent_port_type in COLLEAGUE_PORT_TYPES else None,
            "cluster": _cluster_of(agent, agent_port_type),
            "events_cursor": events_cursor,
        }

    @app.post("/agents/{agent}/envelopes", status_code=status.HTTP_202_ACCEPTED)
    def post_envelope(agent: str, envelope: dict[str, Any], request: Request) -> dict[str, str]:
        coop = getattr(request.state, "coop", None)
        try:
            idempotency_key = idempotency.validate_header_values(request.headers.getlist("idempotency-key"))
        except ValueError as exc:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
        try:
            _, local_agent = resolve_destination(
                pod=settings.pod,
                tenant=settings.tenant,
                destination=agent,
            )
        except EnvelopeError as exc:
            detail = str(exc)
            if detail.startswith("no route to non-local destination"):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=detail,
                ) from exc
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        device: PairedDevice | None = getattr(request.state, "device", None)
        if coop is not None:
            _enforce_coop_post(client, settings, coop, local_agent, envelope)
        if device is not None:
            _enforce_device_post(client, settings, local_agent, envelope)
        if local_agent != "all":
            if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=local_agent):
                raise HTTPException(status_code=404, detail="unknown agent")
        source = "api"
        if coop is not None and "as" not in envelope:
            envelope = {**envelope, "as": coop["participant"]}
        if "as" in envelope:
            as_client = envelope["as"]
            if not isinstance(as_client, str):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="invalid 'as' client: must be an enrolled client with port_type 'api'",
                )
            try:
                if port_type(client, pod=settings.pod, tenant=settings.tenant, agent=as_client) != "api":
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        detail="invalid 'as' client: must be an enrolled client with port_type 'api'",
                    )
            except (KeyError, TypeError) as exc:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="invalid 'as' client: must be an enrolled client with port_type 'api'",
                ) from exc
            source = as_client
            if settings.api_published and coop is None and not _verify_client_signature(
                client,
                pod=settings.pod,
                tenant=settings.tenant,
                as_client=as_client,
                kid=envelope.get("kid"),
                sig=envelope.get("sig"),
                envelope=envelope,
            ):
                # Loopback-only never reaches here (api_published is only set
                # by entrypoint.sh once the door is published). Unscoped `as`
                # (the "api" default identity, no 'as' at all) is unaffected —
                # this only closes the gap named in docs/TODO.md: a caller
                # declaring it IS a specific enrolled client.
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="invalid or missing signature for 'as' client",
                )
        if "text" in envelope and set(envelope) <= {"text", "as", "kid", "sig"}:
            kind = "Message"
            payload = {"text": envelope["text"]}
        else:
            kind = envelope.get("kind")
            payload = envelope.get("payload")

        if local_agent == "host" and kind in _SWAP_EXCLUSIVE_KINDS and isinstance(payload, dict):
            target = payload.get("agent")
            if isinstance(target, str):
                _refuse_if_switching(target)

        if kind == "Attachment":
            _validate_attachment_payload(payload)
        else:
            try:
                payload_str = json.dumps(envelope)
            except (TypeError, ValueError):
                payload_str = ""
            if len(payload_str.encode("utf-8")) > DEFAULT_ENVELOPE_MAX_BYTES:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="envelope payload exceeds maximum size limit of 1MB",
                )
        reservation = None
        if idempotency_key is not None:
            if coop is not None:
                principal = f"coop:{coop['participant']}"
            elif device is not None:
                principal = f"device:{device.device_id}"
            else:
                principal = f"operator:{source}"
            reservation = (
                idempotency.redis_key(settings.pod, settings.tenant, principal, idempotency_key),
                idempotency.fingerprint(destination=local_agent, source=source, kind=kind, payload=payload),
            )
            try:
                replay = idempotency.begin(client, *reservation)
            except idempotency.IdempotencyConflict as exc:
                raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
            if replay is not None:
                return replay
        correlation_id = uuid.uuid4().hex
        try:
            stream_id = send(
                client,
                pod=settings.pod,
                tenant=settings.tenant,
                source=source,
                destination=agent,
                kind=kind,
                payload=payload,
                correlation_id=correlation_id,
                module="api",
            )
        except EnvelopeError as exc:
            if reservation is not None:
                idempotency.release(client, reservation[0])  # nothing was enqueued: a corrected retry may reuse the key
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        response = {"stream_id": stream_id, "correlation_id": correlation_id}
        if reservation is not None:
            idempotency.complete(client, *reservation, response)
        return response

    @app.get("/agents/{agent}/messages")
    def get_messages(
        agent: str,
        after: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> dict[str, Any]:
        try:
            inbox_key = prefix(settings.pod, settings.tenant, agent, "inbox")
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid client agent") from exc
        if port_type(client, pod=settings.pod, tenant=settings.tenant, agent=agent) != "api":
            raise HTTPException(status_code=404, detail="invalid client agent")
        messages = _read_stream_entries(client, inbox_key, after=after, limit=limit, preferred_field="envelope")
        next_cursor = messages[-1]["cursor"] if messages else after
        return {
            "agent": agent,
            "messages": messages,
            "next_cursor": next_cursor,
        }

    @app.get("/agents/{agent}/messages/stream", include_in_schema=False)
    async def stream_messages(
        agent: str,
        request: Request,
        after: str | None = None,
    ) -> StreamingResponse:
        try:
            inbox_key = prefix(settings.pod, settings.tenant, agent, "inbox")
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid client agent") from exc
        if port_type(client, pod=settings.pod, tenant=settings.tenant, agent=agent) != "api":
            raise HTTPException(status_code=404, detail="invalid client agent")
        recheck = None
        if getattr(request.state, "coop", None) is not None:
            token = bearer_token(request)
            recheck = lambda: verify_coop_token(client, settings.pod, settings.tenant, token) is not None  # noqa: E731
        return await _stream_response(request, client, inbox_key, "message", after, "envelope", recheck)

    @app.get("/agents/{agent}/activity")
    def get_activity(
        agent: str,
        after: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> dict[str, Any]:
        try:
            prefix(settings.pod, settings.tenant, agent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        activity_key = prefix(settings.pod, settings.tenant, agent, "activity")
        activity = _read_stream_entries(client, activity_key, after=after, limit=limit, preferred_field="event")
        next_cursor = activity[-1]["cursor"] if activity else after
        return {
            "agent": agent,
            "activity": activity,
            "next_cursor": next_cursor,
        }

    def _audit_agent(agent: str) -> None:
        try:
            prefix(settings.pod, settings.tenant, agent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")

    @app.post("/agents/{agent}/audit", status_code=status.HTTP_202_ACCEPTED)
    async def post_audit(agent: str, request: Request) -> dict[str, str]:
        """Action audit (#27): store one masked record of what `agent` did."""
        _audit_agent(agent)
        declared = request.headers.get("content-length", "")
        if declared.isdigit() and int(declared) > audit_store.MAX_BODY_BYTES:
            raise HTTPException(status_code=413, detail="audit record too large")
        chunks, size = [], 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > audit_store.MAX_BODY_BYTES:
                raise HTTPException(status_code=413, detail="audit record too large")
            chunks.append(chunk)
        try:
            body = json.loads(b"".join(chunks))
        except (ValueError, UnicodeDecodeError) as exc:
            raise HTTPException(status_code=422, detail="body must be a JSON object") from exc
        try:
            cursor = await run_in_threadpool(
                audit_store.append, client, settings.pod, settings.tenant, agent, body
            )
        except audit_store.AuditError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except redis.exceptions.RedisError as exc:
            raise HTTPException(status_code=503, detail="audit store unavailable") from exc
        return {"id": cursor}

    @app.get("/agents/{agent}/audit")
    def get_audit(
        agent: str,
        after: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> dict[str, Any]:
        _audit_agent(agent)
        try:
            records = audit_store.read(client, settings.pod, settings.tenant, agent, after=after, limit=limit)
        except redis.exceptions.RedisError as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        return {"agent": agent, "audit": records, "next_cursor": records[-1]["cursor"] if records else after}

    @app.get("/agents/{agent}/activity/stream", include_in_schema=False)
    async def stream_activity(
        agent: str,
        request: Request,
        after: str | None = None,
    ) -> StreamingResponse:
        try:
            prefix(settings.pod, settings.tenant, agent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        activity_key = prefix(settings.pod, settings.tenant, agent, "activity")
        return await _stream_response(request, client, activity_key, "activity", after, "event")

    def board_keys(agent: str) -> tuple[str, str, str, str]:
        try:
            return tuple(
                prefix(settings.pod, settings.tenant, agent, f"tasks.{state}")
                for state in ("todo", "doing", "hold", "done")
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc

    def board_response(agent: str, values: list[list[Any]]) -> dict[str, Any]:
        return {
            "agent": agent,
            "todo": [item for val in values[0] if (item := _decode_entry(val)) is not None],
            "doing": [item for val in values[1] if (item := _decode_entry(val)) is not None],
            "hold": [item for val in values[2] if (item := _decode_entry(val)) is not None],
            "done": [item for val in values[3] if (item := _decode_entry(val)) is not None],
        }

    @app.get("/agents/{agent}/board")
    def agent_board(agent: str) -> dict[str, Any]:
        keys = board_keys(agent)
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        return board_response(agent, [client.lrange(key, 0, -1) for key in keys])

    @app.post(
        "/agents/{agent}/board",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=schemas.BoardTicketQueuedResponse,
        openapi_extra=schemas.request_body(schemas.BoardTicketCreateRequest),
    )
    def create_board_ticket(agent: str, body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Queue an AddTicket envelope for an enrolled colleague agent."""
        return wave3.enqueue_board_ticket(
            client, pod=settings.pod, tenant=settings.tenant, agent=agent, body=body
        )

    @app.patch(
        "/agents/{agent}/board/{ticket_id}",
        response_model=schemas.BoardTicketMutationResponse,
        openapi_extra=schemas.request_body(schemas.BoardTicketPatchRequest),
    )
    def update_board_ticket(
        agent: str, ticket_id: str, body: dict[str, Any] = Depends(_json_object_body)
    ) -> dict[str, Any]:
        """Mutate one ticket on a colleague agent's board (retitle, note, hold, cancel, reopen)."""
        return wave3.patch_board_ticket(
            client, pod=settings.pod, tenant=settings.tenant, agent=agent, ticket_id=ticket_id, body=body
        )

    @app.delete("/agents/{agent}/board/{ticket_id}", response_model=schemas.BoardTicketDeleteResponse)
    def remove_board_ticket(agent: str, ticket_id: str) -> dict[str, Any]:
        """Delete one ticket from a colleague agent's board."""
        return wave3.delete_board_ticket(
            client, pod=settings.pod, tenant=settings.tenant, agent=agent, ticket_id=ticket_id
        )

    # --- Wave 3: documents & inter-office federation -------------------------

    @app.post(
        "/documents",
        status_code=status.HTTP_201_CREATED,
        response_model=schemas.DocumentCreateResponse,
        openapi_extra=schemas.request_body(schemas.DocumentCreateRequest),
    )
    def post_document(body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Store a content-addressed document (under `/documents`, not Swagger `/docs`)."""
        return wave3.create_document(client, pod=settings.pod, tenant=settings.tenant, body=body)

    @app.get("/documents", response_model=schemas.DocumentsListResponse)
    def get_documents() -> dict[str, Any]:
        """List stored document metadata (no bodies)."""
        return {"documents": wave3.list_documents(client, pod=settings.pod, tenant=settings.tenant)}

    @app.get("/documents/{ref}", response_model=schemas.DocumentDetailResponse)
    def get_document(ref: str) -> dict[str, Any]:
        """Fetch one stored document's metadata and base64 body."""
        return wave3.get_document_detail(client, pod=settings.pod, tenant=settings.tenant, ref=ref)

    @app.get(
        "/documents/{ref}/raw",
        response_class=Response,
        responses={200: {"content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}}}},
    )
    def get_document_raw(ref: str) -> Response:
        """Download raw bytes of one stored document."""
        data, safe_name = wave3.get_document_raw(client, pod=settings.pod, tenant=settings.tenant, ref=ref)
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": f'attachment; filename="{safe_name}"',
                "X-Content-Type-Options": "nosniff",
            },
        )

    @app.get("/coops", response_model=schemas.CoopsListResponse)
    def get_coops() -> dict[str, Any]:
        """List active cooperation tokens (metadata only; never hashes or secrets)."""
        return {"coops": wave3.list_active_coops(client, pod=settings.pod, tenant=settings.tenant)}

    @app.post(
        "/coops",
        status_code=status.HTTP_201_CREATED,
        response_model=schemas.CoopGrantResponse,
        openapi_extra=schemas.request_body(schemas.CoopGrantRequest),
    )
    def post_coop(body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Grant a cooperation token (returned once) and enrol its api participant if needed."""
        return wave3.grant_coop(client, pod=settings.pod, tenant=settings.tenant, body=body)

    @app.delete("/coops/{token_id}", response_model=schemas.CoopRevokeResponse)
    def delete_coop(token_id: str) -> dict[str, Any]:
        """Revoke a cooperation token by its 16-hex token id."""
        return wave3.revoke_coop(client, pod=settings.pod, tenant=settings.tenant, token_id=token_id)

    @app.get("/offices", response_model=schemas.OfficesListResponse)
    def get_offices() -> dict[str, Any]:
        """List remote offices in the address book (metadata only; never tokens)."""
        return {"offices": wave3.list_offices(client, pod=settings.pod, tenant=settings.tenant)}

    @app.post(
        "/offices",
        status_code=status.HTTP_201_CREATED,
        response_model=schemas.OfficeInfo,
        openapi_extra=schemas.request_body(schemas.OfficeWriteRequest),
    )
    def post_office(body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Add or update a remote office in the address book (write-only token; zero outbound probing)."""
        return wave3.add_office(client, pod=settings.pod, tenant=settings.tenant, body=body)

    @app.delete("/offices/{name}", response_model=schemas.OfficeRemoveResponse)
    def delete_office(name: str) -> dict[str, Any]:
        """Remove a remote office and its stored token from the address book."""
        return wave3.remove_office(client, pod=settings.pod, tenant=settings.tenant, name=name)

    def _context_memory_agent(agent: str) -> ChatMemory:
        try:
            prefix(settings.pod, settings.tenant, agent)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        if port_type(client, pod=settings.pod, tenant=settings.tenant, agent=agent) not in CONTEXT_MEMORY_PORT_TYPES:
            raise HTTPException(status_code=404, detail="agent has no memory contexts")
        return ChatMemory(client, settings.pod, settings.tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS)

    @app.get("/agents/{agent}/contexts", response_model=schemas.ContextsResponse)
    def agent_contexts(agent: str) -> dict[str, Any]:
        # Same shape as get_messages's own two-step check (existence via
        # a KeyError-raising helper, then port_type) -- direct Redis read,
        # same as agent_board/agent_queues, not a round trip through a
        # ListContexts envelope: this door reads the same underlying
        # lib/chat_memory.py store directly.
        memory = _context_memory_agent(agent)
        summaries = memory.list_chat_summaries()
        return {
            "agent": agent,
            "contexts": [item["context"] for item in summaries],
            "context_details": summaries,
        }

    def _checked_context(context: str) -> str:
        try:
            # ChatMemory prefixes the chat id with 'c' in `chat-index.c<id>`,
            # allowing all-digit ids like '42' and reserved words like 'all',
            # while disallowing dots, invalid segment chars, and >62 chars.
            if not context or "." in context:
                raise KeyError(context)
            validate_segment(f"c{context}")
        except KeyError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="invalid context name (must be 1-62 lowercase alphanumeric/hyphen chars with no dots)",
            ) from exc
        return context

    @app.get("/agents/{agent}/contexts/{context}", response_model=schemas.ContextTurnsResponse)
    def get_agent_context(agent: str, context: str) -> dict[str, Any]:
        memory = _context_memory_agent(agent)
        _checked_context(context)
        return {"agent": agent, "context": context, "turns": memory.read_turns(context)}

    @app.delete("/agents/{agent}/contexts/{context}", response_model=schemas.ContextRemovedResponse)
    def delete_agent_context(agent: str, context: str) -> dict[str, Any]:
        memory = _context_memory_agent(agent)
        try:
            # ChatMemory prefixes the chat id with 'c' in `chat-index.c<id>`,
            # allowing all-digit ids like '42' and reserved words like 'all',
            # while disallowing dots, invalid segment chars, and >62 chars.
            if not context or "." in context:
                raise KeyError(context)
            validate_segment(f"c{context}")
        except KeyError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="invalid context name (must be 1-62 lowercase alphanumeric/hyphen chars with no dots)",
            ) from exc
        removed = memory.forget(context)
        return {"agent": agent, "context": context, "removed": removed}

    # -- vector memory (operator only: a cooperation token is refused 403 before these run) -----------------

    def _memory_agent(agent: str) -> str:
        """The enrolled agent whose private memory is meant; 404 for anything that is not one.

        A Redis failure propagates (`redis.RedisError`) for the caller to turn into its own answer.
        The shared scope's name (`office`) is never an agent, even if someone enrolled it.
        """
        try:
            prefix(settings.pod, settings.tenant, agent)
            agent_scope(agent)  # refuses `office`, which would alias the shared memory
        except (KeyError, ValueError) as exc:
            raise HTTPException(status_code=404, detail="invalid agent") from exc
        if not is_member(client, pod=settings.pod, tenant=settings.tenant, agent=agent):
            raise HTTPException(status_code=404, detail="unknown agent")
        return agent

    def _memory_bad(detail: str) -> HTTPException:
        return HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=detail)

    def _memory_text(value: Any, what: str) -> str:
        if not isinstance(value, str):
            raise _memory_bad(f"{what} must be a string")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise _memory_bad(f"{what} is not valid Unicode text (lone surrogate)") from None
        return value

    def _memory_search_params(q: str, limit: str, context: str | None) -> tuple[str, int, str | None]:
        query = _memory_text(q, "q").strip()
        if not query:
            raise _memory_bad("q must not be empty")
        if len(query) > MEMORY_QUERY_MAX_CHARS:
            raise _memory_bad(f"q must be at most {MEMORY_QUERY_MAX_CHARS} characters")
        try:
            count = int(limit)
        except (TypeError, ValueError):
            count = 0
        if not 1 <= count <= MEMORY_SEARCH_LIMIT_MAX:
            raise _memory_bad(f"limit must be an integer from 1 to {MEMORY_SEARCH_LIMIT_MAX}")
        return query, count, (_checked_context(_memory_text(context, "context")) if context is not None else None)

    def _memory_search(scopes: list[dict[str, str]], q: str, limit: str, context: str | None) -> dict[str, Any]:
        query, count, ctx = _memory_search_params(q, limit, context)
        params: dict[str, Any] = {"query": query, "scopes": scopes, "limit": count}
        if ctx is not None:
            params["context"] = ctx
        reply = memory.call("recall", **params)
        result = reply.get("result")
        if reply.get("ok") is True and isinstance(result, list):
            try:
                hits = [schemas.MemoryHit.model_validate(hit).model_dump() for hit in result]
            except ValidationError:
                hits = None  # a malformed hit means an answer we cannot vouch for
            if hits is not None:
                return {"available": True, "hits": hits, "untrusted_block": format_untrusted_recall(hits)}
            return {"available": False, "hits": [], "untrusted_block": ""}
        if reply.get("error") == "invalid":
            raise _memory_bad("the memory indexer refused the query")
        # No daemon, or it cannot reach Redis right now: a clean "not available", never a 500.
        return {"available": False, "hits": [], "untrusted_block": ""}

    def _memory_forget(*, agent: str | None = None, context: str | None = None, office: bool = False) -> bool:
        """Forget through the indexer; with the indexer confirmed absent, straight from Redis so a deletion lands."""
        params: dict[str, Any] = {"office": True} if office else {"agent": agent}
        if context is not None:
            params["context"] = context
        reply = memory.call("forget", **params)
        result = reply.get("result")
        if reply.get("ok") is True:
            # A well-formed answer, or nothing: `{"ok": true, "result": {}}` or `{"removed": null}` is not
            # a confirmed deletion, and is never a licence to delete behind the daemon's back either.
            if isinstance(result, dict) and type(result.get("removed")) is int and result["removed"] >= 0:
                return result["removed"] > 0
            raise HTTPException(status_code=503, detail="memory indexer gave an unusable answer")
        if reply.get("absent") is True:
            # Confirmed: nothing listens, so the request was never sent and no daemon delete can be in
            # flight. Only then is it safe to remove the keys directly. A timeout, a reset, a bad reply, a
            # busy or stopping daemon are all ambiguous (it may be mid-delete): 503, never a fallback.
            try:
                if office:
                    removed = memory_store.forget_office()
                elif context is not None:
                    removed = memory_store.forget_context(agent, context)
                else:
                    removed = memory_store.forget_agent(agent)
            except redis.RedisError as exc:
                raise HTTPException(status_code=503, detail="memory storage unavailable") from exc
            return removed > 0
        if reply.get("error") == "invalid":
            raise _memory_bad("the memory indexer refused the request")
        raise HTTPException(status_code=503, detail="memory indexer unavailable")  # ambiguous, busy or Redis down: retry later

    @app.get("/agents/{agent}/memory/search", response_model=schemas.AgentMemorySearchResponse)
    def search_agent_memory(
        agent: str, q: str = "", limit: str = "5", context: str | None = None, include_office: bool = False,
    ) -> dict[str, Any]:
        """Search one agent's long-term vector memory (and, with `include_office`, the shared office memory)."""
        try:
            _memory_agent(agent)
        except redis.RedisError:
            return {"agent": agent, "available": False, "hits": [], "untrusted_block": ""}  # cannot check: not available
        scopes = [{"scope": "agent", "agent": agent}] + ([{"scope": "office"}] if include_office else [])
        return {"agent": agent, **_memory_search(scopes, q, limit, context)}

    @app.delete("/agents/{agent}/memory", response_model=schemas.AgentMemoryRemovedResponse)
    def delete_agent_memory(agent: str, context: str | None = None) -> dict[str, Any]:
        """Forget all of one agent's long-term memory, or just one `context` of it."""
        try:
            _memory_agent(agent)
        except redis.RedisError as exc:
            raise HTTPException(status_code=503, detail="memory storage unavailable") from exc
        ctx = _checked_context(_memory_text(context, "context")) if context is not None else None
        return {"agent": agent, "context": ctx, "deleted": _memory_forget(agent=agent, context=ctx)}

    @app.get("/memory/search", response_model=schemas.OfficeMemorySearchResponse)
    def search_office_memory(q: str = "", limit: str = "5") -> dict[str, Any]:
        """Search the shared office memory."""
        return {"scope": "office", **_memory_search([{"scope": "office"}], q, limit, None)}

    @app.post(
        "/memory",
        status_code=status.HTTP_201_CREATED,
        response_model=schemas.MemoryWriteResponse,
        response_model_exclude_none=True,
        openapi_extra=schemas.request_body(schemas.MemoryWriteRequest),
    )
    def write_office_memory(body: dict[str, Any] = Depends(_json_object_body)) -> dict[str, Any]:
        """Write one record into the shared office memory."""
        unknown = sorted(set(body) - _MEMORY_WRITE_KEYS)
        if unknown:
            raise _memory_bad(f"unknown field {str(unknown[0])[:40]!r}")
        text = _memory_text(body.get("text"), "text")
        if not text.strip():
            raise _memory_bad("text must not be empty")
        if len(text) > MEMORY_MAX_TEXT_CHARS:
            raise _memory_bad(f"text must be at most {MEMORY_MAX_TEXT_CHARS} characters")
        if not chunk_text(clean_text(text)):
            raise _memory_bad("text has nothing to index once control characters are removed")
        source_id = body.get("source_id")
        if source_id is None:
            source_id = f"api-{uuid.uuid4().hex}"
        else:
            try:
                if not isinstance(source_id, str):
                    raise KeyError(source_id)
                validate_segment(source_id)
            except KeyError:
                raise _memory_bad("source_id must be 1-63 lowercase letters, digits and hyphens, not starting with a hyphen, not all digits, not pod, tenant, agent or all") from None
        job: dict[str, Any] = {"scope": "office", "source_id": source_id, "text": text, "source": "api"}
        ttl = body.get("ttl_seconds")
        if ttl is not None:
            if not isinstance(ttl, int) or isinstance(ttl, bool) or not 1 <= ttl <= MEMORY_MAX_TTL_SECONDS:
                raise _memory_bad(f"ttl_seconds must be an integer from 1 to {MEMORY_MAX_TTL_SECONDS}")
            job["ttl_seconds"] = ttl
        # The indexer's socket takes at most MAX_REQUEST_BYTES per request, JSON-escaped (a non-ASCII
        # character costs up to 12 bytes there): refuse here what could never be sent, as a 400.
        if len(json.dumps({"method": "index", "params": job}, separators=(",", ":"))) + 1 > MEMORY_MAX_REQUEST_BYTES:
            raise _memory_bad("text is too large for the memory indexer (256 KiB once JSON-escaped)")
        try:
            memory_store.check_index_job(job)  # the indexer's own validation, before anything is sent
        except ValueError:
            raise _memory_bad("the record is not acceptable to the memory indexer") from None
        reply = memory.call("index", **job)
        result = reply.get("result")
        if reply.get("ok") is True and isinstance(result, dict) and type(result.get("indexed")) is bool:
            if result.get("retryable"):
                raise HTTPException(status_code=503, detail="memory indexer unavailable")  # safe to retry
            answer: dict[str, Any] = {"scope": "office", "source_id": source_id, "indexed": result["indexed"]}
            if result["indexed"]:
                answer["record_id"] = result.get("record_id")
            else:
                answer["reason"] = result.get("reason")
            return answer
        if reply.get("error") == "invalid":
            raise _memory_bad("the memory indexer refused the record")
        raise HTTPException(status_code=503, detail="memory indexer unavailable")

    @app.delete("/memory", response_model=schemas.OfficeMemoryRemovedResponse)
    def delete_office_memory() -> dict[str, Any]:
        """Forget the whole shared office memory."""
        return {"scope": "office", "deleted": _memory_forget(office=True)}

    @app.get("/board")
    def all_boards() -> dict[str, list[dict[str, Any]]]:
        agents = sorted(_decode(agent) for agent in members(client, pod=settings.pod, tenant=settings.tenant))
        valid_agents = []
        pipeline = client.pipeline(transaction=False)
        for agent in agents:
            try:
                keys = board_keys(agent)
            except HTTPException:
                continue
            valid_agents.append(agent)
            for key in keys:
                pipeline.lrange(key, 0, -1)
        boards = pipeline.execute() if valid_agents else []
        return {
            "agents": [
                board_response(agent, boards[index : index + 4])
                for index, agent in zip(range(0, len(boards), 4), valid_agents)
            ]
        }

    @app.get("/alerts", response_model=schemas.AlertsResponse)
    def get_alerts(
        after: str | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
    ) -> dict[str, Any]:
        events_cursor = _events_cursor(client, prefix(settings.pod, settings.tenant, resource="events"))
        alerts_key = prefix(settings.pod, settings.tenant, resource="alerts")
        alerts = _read_stream_entries(client, alerts_key, after=after, limit=limit, preferred_field="alert")
        next_cursor = alerts[-1]["cursor"] if alerts else after
        return {
            "alerts": alerts,
            "next_cursor": next_cursor,
            "events_cursor": events_cursor,
        }

    @app.get("/alerts/stream", include_in_schema=False)
    async def stream_alerts(
        request: Request,
        after: str | None = None,
    ) -> StreamingResponse:
        alerts_key = prefix(settings.pod, settings.tenant, resource="alerts")
        return await _stream_response(request, client, alerts_key, "alert", after, "alert")

    return app
