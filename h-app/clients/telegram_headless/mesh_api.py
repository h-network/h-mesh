"""Zero-dependency h-mesh REST API v2 + AG-UI 1.0 SSE client.

Strictly talks to h-mesh over HTTP/HTTPS (ZERO Redis, ZERO tmux). Uses Python's
standard library plus ``lib.tls_context`` and ``lib.attachment_schema``.
"""
from __future__ import annotations

import base64
import hashlib
import http.client
import ipaddress
import json
import re
import socket
import ssl
import threading
import time
from typing import Any, Callable, Iterator
from urllib.parse import quote, urlencode, urlsplit

from lib.attachment_schema import ATTACHMENT_MAX_BYTES, MIME_TYPE_REGEX
from lib.tls_context import build_context

HEADLESS_PORT_TYPES = frozenset({"headless", "openshell"})
_BEARER_RE = re.compile(r"Bearer\s+\S+", re.IGNORECASE)
_COOP_RE = re.compile(r"coop\.[0-9a-f]{16}\.[A-Za-z0-9_-]{43}")
_SEGMENT_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
_MAX_SSE_LINE_BYTES = 2 * 1024 * 1024  # 2 MiB safety cap per SSE line


class MeshApiError(RuntimeError):
    """Redacted h-mesh REST API error (never contains API_TOKEN)."""

    def __init__(self, message: str, *, status_code: int | None = None, detail: str | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.detail = detail


def is_loopback_host(host: str) -> bool:
    cleaned = host.strip("[]")
    if cleaned.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(cleaned).is_loopback
    except ValueError:
        return False


def validate_endpoint_url(
    raw: str,
    *,
    label: str,
    allow_plaintext: bool = False,
) -> str:
    """Validate an HTTP(S) base URL and enforce HTTPS for non-loopback hosts."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{label} must be set")
    if any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in raw):
        raise ValueError(f"{label} contains invalid characters")
    if has_lone_surrogate(raw):
        raise ValueError(f"{label} contains invalid Unicode")
    try:
        parts = urlsplit(raw)
        host = parts.hostname
        parts.port  # noqa: B018 -- raises ValueError on invalid port
    except ValueError:
        raise ValueError(f"{label} is not a valid URL") from None
    if parts.scheme not in ("http", "https") or not host:
        raise ValueError(f"{label} must be http(s)://host[:port][/prefix]")
    if parts.username is not None or parts.password is not None or parts.query or parts.fragment:
        raise ValueError(f"{label} must not carry credentials, query, or fragment")
    if parts.scheme == "http" and not is_loopback_host(host) and not allow_plaintext:
        raise ValueError(
            f"{label} uses plaintext http:// to a non-loopback host; "
            "use https:// or set H_MESH_ALLOW_PLAINTEXT=1"
        )
    return raw.rstrip("/")


def scrub_api_token(text: str, token: str | None = None) -> str:
    """Remove API_TOKEN, Bearer headers, and cooperation tokens from diagnostic text."""
    cleaned = _BEARER_RE.sub("Bearer <redacted>", str(text))
    cleaned = _COOP_RE.sub("<redacted>", cleaned)
    if token:
        cleaned = cleaned.replace(token, "<redacted>")
    return cleaned


def has_lone_surrogate(value: Any) -> bool:
    """Iteratively detect lone UTF-16 surrogates anywhere in a decoded JSON structure."""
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
            for k, v in current.items():
                stack.append(k)
                stack.append(v)
    return False


def agui_thread_context(thread_id: str) -> str:
    """Match ``modules.api.agui.agui_thread_context``: ``agui-<sha256(threadId)[:24]>``."""
    if not isinstance(thread_id, str) or not thread_id.strip() or has_lone_surrogate(thread_id):
        raise ValueError("thread_id must be a valid non-empty UTF-8 string")
    digest = hashlib.sha256(thread_id.encode("utf-8")).hexdigest()[:24]
    return f"agui-{digest}"


class ActiveAgUiStream:
    """Cancellable AG-UI 1.0 SSE stream over an open ``http.client`` connection.

    Registered with the caller BEFORE ``connect()`` / ``getresponse()`` and
    captures the underlying raw socket before ``getresponse()`` can clear
    ``conn.sock`` (e.g. on ``Connection: close``). Calling ``close()`` from
    another thread performs non-blocking ``SHUT_RDWR`` + ``close()`` on the
    captured socket without calling ``resp.close()``, so the poll loop never
    blocks and the awakened worker thread closes ``resp``/``conn`` cleanly in
    its ``finally``.
    """

    def __init__(
        self,
        conn: http.client.HTTPConnection,
        resp: http.client.HTTPResponse | None = None,
        *,
        api_token: str,
        stream_id: str | None = None,
    ) -> None:
        self._conn = conn
        self._resp = resp
        self._raw_sock: Any = None
        self._api_token = api_token
        self.stream_id = stream_id
        self._lock = threading.Lock()
        self._closed = False

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    @staticmethod
    def _shutdown_sock(sock: Any) -> None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass

    def _underlying_sock(self):
        if self._raw_sock is not None:
            return self._raw_sock
        sock = self._conn.sock
        if sock is not None:
            return sock
        if self._resp is not None:
            fp = getattr(self._resp, "fp", None)
            raw = getattr(fp, "raw", None)
            return getattr(raw, "_sock", None)
        return None

    def attach_socket(self, sock: Any) -> None:
        """Capture the live socket immediately after ``connect()``."""
        with self._lock:
            self._raw_sock = sock
            already_closed = self._closed
        if already_closed and sock is not None:
            self._shutdown_sock(sock)

    def attach_response(self, resp: http.client.HTTPResponse, *, stream_id: str | None) -> None:
        """Attach the opened ``HTTPResponse`` and server-allocated ``stream_id``."""
        with self._lock:
            self._resp = resp
            self.stream_id = stream_id
            if self._raw_sock is None:
                fp = getattr(resp, "fp", None)
                raw = getattr(fp, "raw", None)
                self._raw_sock = getattr(raw, "_sock", None)
            already_closed = self._closed
            sock = self._raw_sock
        if already_closed and sock is not None:
            self._shutdown_sock(sock)

    def close(self) -> None:
        """Non-blocking stream cancellation: shut down the captured socket only."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            sock = self._underlying_sock()
        if sock is not None:
            self._shutdown_sock(sock)

    def _finalize(self) -> None:
        self.close()
        resp = self._resp
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass
        try:
            self._conn.close()
        except Exception:
            pass

    def iter_events(self) -> Iterator[dict[str, Any]]:
        """Yield parsed AG-UI 1.0 JSON event dicts from the SSE byte stream."""
        data_lines: list[str] = []
        try:
            resp = self._resp
            if resp is None:
                return
            while not self.closed:
                try:
                    raw_line = resp.readline(_MAX_SSE_LINE_BYTES)
                except Exception as exc:
                    if self.closed:
                        return
                    raise MeshApiError(
                        scrub_api_token(f"AG-UI stream read error: {exc}", self._api_token)
                    ) from None
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    if data_lines:
                        payload_text = "\n".join(data_lines)
                        data_lines.clear()
                        try:
                            event = json.loads(payload_text)
                        except (ValueError, RecursionError):
                            continue
                        if isinstance(event, dict):
                            yield event
                    continue
                if line.startswith(":"):
                    # SSE idle keepalive comment
                    continue
                if line.startswith("data:"):
                    value = line[5:]
                    if value.startswith(" "):
                        value = value[1:]
                    data_lines.append(value)
            if data_lines and not self.closed:
                try:
                    event = json.loads("\n".join(data_lines))
                except (ValueError, RecursionError):
                    event = None
                if isinstance(event, dict):
                    yield event
        finally:
            self._finalize()


class MeshApiClient:
    """Stdlib HTTP/HTTPS client for h-mesh REST API v2 and AG-UI 1.0."""

    def __init__(
        self,
        api_url: str,
        api_token: str,
        *,
        ca_cert: str | None = None,
        allow_plaintext: bool = False,
        request_timeout_s: float = 30.0,
        stream_timeout_s: float = 3600.0,
    ) -> None:
        normalized_url = validate_endpoint_url(
            api_url,
            label="API_URL",
            allow_plaintext=allow_plaintext,
        )
        if (
            not isinstance(api_token, str)
            or not api_token.strip()
            or has_lone_surrogate(api_token)
            or any(ord(c) < 32 or ord(c) == 127 for c in api_token)
        ):
            raise ValueError("API_TOKEN must be a valid non-empty single-line string")
        parts = urlsplit(normalized_url)
        self._scheme = parts.scheme
        self._host = parts.hostname or ""
        self._port = parts.port or (443 if parts.scheme == "https" else 80)
        self._base_path = parts.path.rstrip("/")
        self._token = api_token
        self._ssl_context: ssl.SSLContext | None = (
            build_context(ca_cert) if (self._scheme == "https" or ca_cert) else None
        )
        self._request_timeout_s = float(request_timeout_s)
        self._stream_timeout_s = float(stream_timeout_s)

    def _open_conn(self, timeout: float) -> http.client.HTTPConnection:
        if self._scheme == "https":
            return http.client.HTTPSConnection(
                self._host,
                self._port,
                timeout=timeout,
                context=self._ssl_context or ssl.create_default_context(),
            )
        return http.client.HTTPConnection(self._host, self._port, timeout=timeout)

    def _full_path(self, route: str, query: dict[str, Any] | None = None) -> str:
        path = f"{self._base_path}{route}"
        if query:
            filtered = {k: v for k, v in query.items() if v is not None}
            if filtered:
                path = f"{path}?{urlencode(filtered)}"
        return path

    def _auth_headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/json",
        }
        if extra:
            headers.update(extra)
        return headers

    def _request_json(
        self,
        method: str,
        route: str,
        *,
        body: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Any:
        if body is not None and has_lone_surrogate(body):
            raise MeshApiError("request payload contains invalid Unicode", status_code=400)
        body_bytes: bytes | None = None
        extra_headers: dict[str, str] = {}
        if body is not None:
            body_bytes = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            extra_headers["Content-Type"] = "application/json"

        conn = self._open_conn(self._request_timeout_s if timeout is None else float(timeout))
        try:
            conn.request(
                method,
                self._full_path(route, query=query),
                body=body_bytes,
                headers=self._auth_headers(extra_headers),
            )
            resp = conn.getresponse()
            status_code = resp.status
            raw = resp.read()
        except Exception as exc:
            raise MeshApiError(
                scrub_api_token(f"h-mesh API {method} {route} transport error: {exc}", self._token)
            ) from None
        finally:
            conn.close()

        parsed: Any = None
        if raw:
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, RecursionError):
                parsed = None

        if status_code >= 400:
            detail_raw = (
                parsed.get("detail")
                if isinstance(parsed, dict) and parsed.get("detail") is not None
                else f"HTTP {status_code}"
            )
            detail = scrub_api_token(str(detail_raw), self._token)
            raise MeshApiError(
                f"h-mesh API {method} {route} failed ({status_code}): {detail}",
                status_code=status_code,
                detail=detail,
            )
        return parsed

    @staticmethod
    def _validate_segment(value: str, label: str) -> str:
        if not isinstance(value, str) or has_lone_surrogate(value) or not _SEGMENT_RE.fullmatch(value):
            raise MeshApiError(f"invalid {label}", status_code=400)
        return value

    def list_agents(self) -> dict[str, Any]:
        data = self._request_json("GET", "/agents")
        return data if isinstance(data, dict) else {"agents": [], "agent_details": []}

    def get_agent_status(self, agent: str) -> dict[str, Any]:
        safe_agent = self._validate_segment(agent, "agent name")
        data = self._request_json("GET", f"/agents/{quote(safe_agent, safe='')}")
        return data if isinstance(data, dict) else {}

    def list_headless_agents(self) -> list[dict[str, Any]]:
        """Return enrolled ``headless`` and ``openshell`` agents enriched with live presence."""
        raw = self.list_agents()
        details = raw.get("agent_details")
        if not isinstance(details, list):
            return []
        filtered: list[dict[str, Any]] = []
        for entry in details:
            if not isinstance(entry, dict):
                continue
            name = entry.get("agent")
            ptype = entry.get("port_type")
            if (
                not isinstance(name, str)
                or not _SEGMENT_RE.fullmatch(name)
                or not isinstance(ptype, str)
                or ptype not in HEADLESS_PORT_TYPES
            ):
                continue
            presence_state = "unknown"
            inline_presence = entry.get("presence")
            if isinstance(inline_presence, dict) and isinstance(inline_presence.get("state"), str):
                presence_state = inline_presence["state"]
            elif isinstance(inline_presence, str) and inline_presence:
                presence_state = inline_presence
            else:
                try:
                    status_info = self.get_agent_status(name)
                    pres = status_info.get("presence")
                    if isinstance(pres, dict) and isinstance(pres.get("state"), str):
                        presence_state = pres["state"]
                except MeshApiError:
                    presence_state = "unknown"
            filtered.append(
                {
                    "agent": name,
                    "port_type": ptype,
                    "cli": entry.get("cli"),
                    "provider": entry.get("provider"),
                    "presence": presence_state,
                }
            )
        return sorted(filtered, key=lambda item: item["agent"])

    def open_agui_stream(
        self,
        agent: str,
        *,
        thread_id: str,
        run_id: str,
        text: str,
        on_stream_created: Callable[[ActiveAgUiStream], None] | None = None,
    ) -> ActiveAgUiStream:
        """Open a live AG-UI 1.0 SSE stream via ``POST /agents/{agent}/ag-ui``."""
        safe_agent = self._validate_segment(agent, "agent name")
        payload = {
            "threadId": thread_id,
            "runId": run_id,
            "protocolVersion": "1.0",
            "messages": [
                {
                    "id": f"msg-{run_id}",
                    "role": "user",
                    "content": text,
                }
            ],
        }
        if has_lone_surrogate(payload):
            raise MeshApiError("message contains invalid Unicode", status_code=400)
        body_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        route = f"/agents/{quote(safe_agent, safe='')}/ag-ui"
        conn = self._open_conn(self._request_timeout_s)
        stream = ActiveAgUiStream(conn, api_token=self._token)
        if on_stream_created is not None:
            on_stream_created(stream)
        if stream.closed:
            stream._finalize()
            return stream
        try:
            conn.connect()
            sock = conn.sock
            if sock is not None:
                sock.settimeout(self._stream_timeout_s)
                stream.attach_socket(sock)
            if stream.closed:
                stream._finalize()
                return stream
            conn.request(
                "POST",
                self._full_path(route),
                body=body_bytes,
                headers=self._auth_headers(
                    {
                        "Content-Type": "application/json",
                        "Accept": "text/event-stream",
                    }
                ),
            )
            resp = conn.getresponse()
        except Exception as exc:
            was_cancelled = stream.closed
            stream._finalize()
            if was_cancelled:
                return stream
            raise MeshApiError(
                scrub_api_token(f"h-mesh AG-UI connect error: {exc}", self._token)
            ) from None

        if resp.status >= 400:
            try:
                raw = resp.read()
            finally:
                resp.close()
                conn.close()
            detail = f"HTTP {resp.status}"
            try:
                parsed = json.loads(raw.decode("utf-8")) if raw else None
                if isinstance(parsed, dict) and parsed.get("detail") is not None:
                    detail = str(parsed["detail"])
            except (UnicodeDecodeError, ValueError, RecursionError):
                pass
            detail = scrub_api_token(detail, self._token)
            raise MeshApiError(
                f"h-mesh AG-UI request failed ({resp.status}): {detail}",
                status_code=resp.status,
                detail=detail,
            )

        raw_sid = resp.getheader("X-H-Mesh-Stream-Id")
        server_stream_id: str | None = None
        if isinstance(raw_sid, str):
            cleaned_sid = raw_sid.strip()
            if cleaned_sid and not has_lone_surrogate(cleaned_sid) and not any(
                ord(c) < 32 or ord(c) == 127 for c in cleaned_sid
            ):
                server_stream_id = cleaned_sid
        stream.attach_response(resp, stream_id=server_stream_id)
        return stream

    def cancel_run(self, agent: str, run_id: str) -> dict[str, Any]:
        safe_agent = self._validate_segment(agent, "agent name")
        if not isinstance(run_id, str) or not run_id.strip() or has_lone_surrogate(run_id):
            raise MeshApiError("invalid run_id", status_code=400)
        route = f"/agents/{quote(safe_agent, safe='')}/runs/{quote(run_id, safe='')}/cancel"
        data = self._request_json("POST", route)
        return data if isinstance(data, dict) else {}

    def delete_context(self, agent: str, context: str) -> dict[str, Any]:
        safe_agent = self._validate_segment(agent, "agent name")
        if not isinstance(context, str) or not context.strip() or has_lone_surrogate(context):
            raise MeshApiError("invalid context", status_code=400)
        route = f"/agents/{quote(safe_agent, safe='')}/contexts/{quote(context, safe='')}"
        data = self._request_json("DELETE", route)
        return data if isinstance(data, dict) else {}

    def send_attachment(
        self,
        agent: str,
        *,
        filename: str,
        mime_type: str,
        data: bytes,
        caption: str | None = None,
    ) -> dict[str, Any]:
        safe_agent = self._validate_segment(agent, "agent name")
        if len(data) > ATTACHMENT_MAX_BYTES:
            raise MeshApiError(f"attachment exceeds maximum size of {ATTACHMENT_MAX_BYTES} bytes", status_code=400)
        if not isinstance(mime_type, str) or not MIME_TYPE_REGEX.fullmatch(mime_type):
            mime_type = "application/octet-stream"
        payload: dict[str, Any] = {
            "filename": filename,
            "mime_type": mime_type,
            "content_base64": base64.b64encode(data).decode("ascii"),
        }
        if caption is not None and caption.strip():
            payload["caption"] = caption
        if has_lone_surrogate(payload):
            raise MeshApiError("attachment metadata contains invalid Unicode", status_code=400)
        route = f"/agents/{quote(safe_agent, safe='')}/envelopes"
        resp = self._request_json(
            "POST",
            route,
            body={"kind": "Attachment", "payload": payload},
            timeout=max(self._request_timeout_s, 60.0),
        )
        return resp if isinstance(resp, dict) else {}

    def get_api_messages(self, *, after: str | None = None, limit: int = 100) -> dict[str, Any]:
        data = self._request_json(
            "GET",
            "/agents/api/messages",
            query={"after": after, "limit": limit},
        )
        return data if isinstance(data, dict) else {"messages": [], "next_cursor": after}

    def snapshot_api_cursor(self, *, cancel_event: threading.Event | None = None) -> str | None:
        """Advance to the current tail cursor of ``/agents/api/messages`` before sending."""
        cursor: str | None = None
        for _ in range(20):
            if cancel_event is not None and cancel_event.is_set():
                return cursor
            page = self.get_api_messages(after=cursor, limit=500)
            next_cursor = page.get("next_cursor")
            messages = page.get("messages") or []
            if isinstance(next_cursor, str) and next_cursor:
                cursor = next_cursor
            if len(messages) < 500:
                break
        return cursor

    def wait_for_correlated_reply(
        self,
        agent: str,
        stream_id: str,
        *,
        after: str | None,
        timeout_s: float = 120.0,
        poll_interval_s: float = 0.25,
        cancel_event: threading.Event | None = None,
    ) -> str | None:
        """Poll ``GET /agents/api/messages`` for a reply with ``l2.source == agent`` and ``in_reply_to == stream_id``."""
        cursor = after
        deadline = time.monotonic() + max(0.0, float(timeout_s))
        while True:
            if cancel_event is not None and cancel_event.is_set():
                return None
            page = self.get_api_messages(after=cursor, limit=100)
            next_cursor = page.get("next_cursor")
            if isinstance(next_cursor, str) and next_cursor:
                cursor = next_cursor
            messages = page.get("messages")
            if isinstance(messages, list):
                for entry in messages:
                    if not isinstance(entry, dict):
                        continue
                    l2 = entry.get("l2")
                    source = l2.get("source") if isinstance(l2, dict) else entry.get("source")
                    if source != agent:
                        continue
                    if entry.get("in_reply_to") != stream_id:
                        continue
                    payload = entry.get("payload")
                    if isinstance(payload, dict) and isinstance(payload.get("text"), str):
                        return payload["text"]
                    if isinstance(payload, str):
                        return payload
                    return ""
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            wait_step = min(poll_interval_s, remaining)
            if cancel_event is not None:
                if cancel_event.wait(wait_step):
                    return None
            else:
                time.sleep(wait_step)

    def get_agent_board(self, agent: str) -> dict[str, Any]:
        safe_agent = self._validate_segment(agent, "agent name")
        data = self._request_json("GET", f"/agents/{quote(safe_agent, safe='')}/board")
        return data if isinstance(data, dict) else {}

    def get_office_board(self) -> dict[str, Any]:
        data = self._request_json("GET", "/board")
        return data if isinstance(data, dict) else {"agents": []}

    def get_usage(self) -> dict[str, Any]:
        data = self._request_json("GET", "/usage")
        return data if isinstance(data, dict) else {}
