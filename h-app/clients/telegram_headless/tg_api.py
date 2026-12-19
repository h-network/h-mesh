"""Zero-dependency Telegram Bot API client for the headless-first Telegram client.

Strictly uses Python's standard library (``http.client``, ``ssl``, ``json``).
Every error path scrubs ``/bot<token>/`` and the raw bot token so credentials
never leak into logs, tracebacks, or user-visible diagnostics.
"""
from __future__ import annotations

import http.client
import json
import math
import re
import socket
import ssl
import threading
import time
from typing import Any
from urllib.parse import quote, urlsplit

from lib.attachment_schema import ATTACHMENT_MAX_BYTES

TELEGRAM_MAX_MESSAGE_LEN = 4096
_DOWNLOAD_CHUNK_BYTES = 65_536
_BOT_PATH_TOKEN_RE = re.compile(r"/bot[^/\s?#]+(?=/|$)")
_MAX_429_SLEEP_S = 10.0


class TelegramApiError(RuntimeError):
    """Redacted Telegram Bot API error (never contains the bot token)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        description: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.description = description
        self.retry_after = retry_after


class TelegramFileTooLargeError(TelegramApiError):
    """Raised when a Telegram attachment exceeds the 10 MiB safety cap."""


def scrub_bot_token(text: str, token: str | None = None) -> str:
    """Remove any ``/bot<token>/`` segment and raw token occurrences from ``text``."""
    cleaned = _BOT_PATH_TOKEN_RE.sub("/bot<redacted>", str(text))
    if token:
        cleaned = cleaned.replace(token, "<redacted>")
    return cleaned


def _sanitize_str(text: str) -> str:
    try:
        text.encode("utf-8")
        return text
    except UnicodeEncodeError:
        return "".join("\ufffd" if 0xD800 <= ord(ch) <= 0xDFFF else ch for ch in text)


def _sanitize_utf8(value: Any) -> Any:
    """Iteratively replace any lone UTF-16 surrogates with U+FFFD for safe JSON encoding."""
    if isinstance(value, str):
        return _sanitize_str(value)
    if not isinstance(value, (list, dict)):
        return value
    root: Any = [] if isinstance(value, list) else {}
    stack: list[tuple[Any, Any]] = [(value, root)]
    while stack:
        src, dst = stack.pop()
        if isinstance(src, list):
            for item in src:
                if isinstance(item, str):
                    dst.append(_sanitize_str(item))
                elif isinstance(item, list):
                    child: list[Any] = []
                    dst.append(child)
                    stack.append((item, child))
                elif isinstance(item, dict):
                    child_d: dict[Any, Any] = {}
                    dst.append(child_d)
                    stack.append((item, child_d))
                else:
                    dst.append(item)
        else:
            for k, v in src.items():
                sk = _sanitize_str(k) if isinstance(k, str) else k
                if isinstance(v, str):
                    dst[sk] = _sanitize_str(v)
                elif isinstance(v, list):
                    child_l: list[Any] = []
                    dst[sk] = child_l
                    stack.append((v, child_l))
                elif isinstance(v, dict):
                    child_d2: dict[Any, Any] = {}
                    dst[sk] = child_d2
                    stack.append((v, child_d2))
                else:
                    dst[sk] = v
    return root


def _parse_retry_after(body: dict[str, Any] | None, header_val: str | None) -> float | None:
    if isinstance(body, dict):
        params = body.get("parameters")
        if isinstance(params, dict):
            raw = params.get("retry_after")
            if isinstance(raw, (int, float)) and not isinstance(raw, bool):
                try:
                    val = float(raw)
                except (OverflowError, ValueError):
                    val = float("nan")
                if math.isfinite(val) and val >= 0:
                    return val
    if header_val:
        try:
            val = float(header_val.strip())
            if math.isfinite(val) and val >= 0:
                return val
        except (OverflowError, ValueError):
            pass
    return None


class TelegramApiClient:
    """Stdlib HTTP/HTTPS client for the Telegram Bot API."""

    def __init__(
        self,
        bot_token: str,
        *,
        api_base: str = "https://api.telegram.org",
        ssl_context: ssl.SSLContext | None = None,
        request_timeout_s: float = 30.0,
        max_429_retries: int = 3,
        max_429_sleep_s: float = _MAX_429_SLEEP_S,
        sleep_fn=time.sleep,
    ) -> None:
        if not isinstance(bot_token, str) or not bot_token.strip():
            raise ValueError("bot_token must be a non-empty string")
        parts = urlsplit(api_base.rstrip("/"))
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError("invalid Telegram API base URL")
        self._token = bot_token
        self._scheme = parts.scheme
        self._host = parts.hostname
        self._port = parts.port or (443 if parts.scheme == "https" else 80)
        self._base_path = parts.path.rstrip("/")
        self._ssl_context = ssl_context if ssl_context is not None else ssl.create_default_context()
        self._request_timeout_s = float(request_timeout_s)
        self._max_429_retries = max(0, int(max_429_retries))
        self._max_429_sleep_s = max(0.0, float(max_429_sleep_s))
        self._sleep = sleep_fn
        self._poll_lock = threading.RLock()
        self._poll_aborted = threading.Event()
        self._active_poll_conn: http.client.HTTPConnection | None = None
        self._active_poll_sock: socket.socket | None = None

    def abort_poll(self) -> None:
        """Interrupt any in-flight ``getUpdates`` long-poll non-blockingly."""
        self._poll_aborted.set()
        with self._poll_lock:
            conn = self._active_poll_conn
            sock = self._active_poll_sock
        sockets: list[Any] = []
        if sock is not None:
            sockets.append(sock)
        conn_sock = getattr(conn, "sock", None) if conn is not None else None
        if conn_sock is not None and conn_sock is not sock:
            sockets.append(conn_sock)
        for s in sockets:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass

    def _open_conn(self, timeout: float) -> http.client.HTTPConnection:
        if self._scheme == "https":
            return http.client.HTTPSConnection(
                self._host,
                self._port,
                timeout=timeout,
                context=self._ssl_context,
            )
        return http.client.HTTPConnection(self._host, self._port, timeout=timeout)

    def _method_path(self, method: str) -> str:
        return f"{self._base_path}/bot{self._token}/{method}"

    def _file_url_path(self, file_path: str) -> str:
        encoded = quote(file_path.lstrip("/"), safe="/")
        return f"{self._base_path}/file/bot{self._token}/{encoded}"

    def _call(
        self,
        method: str,
        payload: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
        interruptible: bool = False,
    ) -> Any:
        req_timeout = self._request_timeout_s if timeout is None else float(timeout)
        body_bytes = json.dumps(
            _sanitize_utf8(payload or {}),
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        path = self._method_path(method)

        attempts = self._max_429_retries + 1
        for attempt in range(attempts):
            if interruptible and self._poll_aborted.is_set():
                return None
            conn = self._open_conn(req_timeout)
            if interruptible:
                with self._poll_lock:
                    if self._poll_aborted.is_set():
                        conn.close()
                        return None
                    self._active_poll_conn = conn
            try:
                conn.connect()
                if interruptible:
                    with self._poll_lock:
                        self._active_poll_sock = conn.sock
                        if self._poll_aborted.is_set():
                            return None
                conn.request("POST", path, body=body_bytes, headers=headers)
                resp = conn.getresponse()
                if interruptible:
                    resp_sock = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
                    if resp_sock is not None:
                        with self._poll_lock:
                            self._active_poll_sock = resp_sock
                            if self._poll_aborted.is_set():
                                return None
                status_code = resp.status
                retry_header = resp.getheader("Retry-After")
                raw = resp.read()
            except Exception as exc:
                if interruptible and self._poll_aborted.is_set():
                    return None
                safe_msg = scrub_bot_token(f"Telegram API {method} transport error: {exc}", self._token)
                raise TelegramApiError(safe_msg) from None
            finally:
                if interruptible:
                    with self._poll_lock:
                        if self._active_poll_conn is conn:
                            self._active_poll_conn = None
                            self._active_poll_sock = None
                try:
                    conn.close()
                except Exception:
                    pass

            if interruptible and self._poll_aborted.is_set():
                return None

            parsed: dict[str, Any] | None = None
            try:
                decoded = json.loads(raw.decode("utf-8")) if raw else None
                if isinstance(decoded, dict):
                    parsed = decoded
            except (UnicodeDecodeError, ValueError, RecursionError):
                parsed = None

            if status_code == 429 or (parsed is not None and parsed.get("error_code") == 429):
                retry_after = _parse_retry_after(parsed, retry_header)
                if attempt + 1 < attempts:
                    delay = 1.0 if retry_after is None else retry_after
                    delay = min(max(delay, 0.0), self._max_429_sleep_s)
                    if delay > 0:
                        if interruptible and self._sleep is time.sleep:
                            if self._poll_aborted.wait(delay):
                                return None
                        else:
                            self._sleep(delay)
                    continue
                desc = scrub_bot_token(str((parsed or {}).get("description") or "rate limited"), self._token)
                raise TelegramApiError(
                    f"Telegram API {method} rate limited (429): {desc}",
                    status_code=429,
                    description=desc,
                    retry_after=retry_after,
                )

            if status_code >= 400 or not parsed or not parsed.get("ok"):
                desc = scrub_bot_token(
                    str((parsed or {}).get("description") or f"HTTP {status_code}"),
                    self._token,
                )
                raise TelegramApiError(
                    f"Telegram API {method} failed ({status_code}): {desc}",
                    status_code=status_code,
                    description=desc,
                )

            return parsed.get("result")

        raise TelegramApiError(f"Telegram API {method} failed after retries")

    def get_updates(
        self,
        *,
        offset: int | None = None,
        timeout: int = 25,
        allowed_updates: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        payload: dict[str, Any] = {
            "timeout": max(0, int(timeout)),
            "allowed_updates": allowed_updates or ["message", "callback_query"],
        }
        if offset is not None:
            payload["offset"] = int(offset)
        result = self._call(
            "getUpdates",
            payload,
            timeout=max(self._request_timeout_s, timeout + 10.0),
            interruptible=True,
        )
        if not isinstance(result, list):
            return []
        return [item for item in result if isinstance(item, dict)]

    def send_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_markup: dict[str, Any] | None = None,
        reply_to_message_id: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "chat_id": int(chat_id),
            "text": text[:TELEGRAM_MAX_MESSAGE_LEN] if len(text) > TELEGRAM_MAX_MESSAGE_LEN else text,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        if reply_to_message_id is not None:
            payload["reply_to_message_id"] = int(reply_to_message_id)
        result = self._call("sendMessage", payload)
        return result if isinstance(result, dict) else {}

    def edit_message_text(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        *,
        reply_markup: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        payload: dict[str, Any] = {
            "chat_id": int(chat_id),
            "message_id": int(message_id),
            "text": text[:TELEGRAM_MAX_MESSAGE_LEN] if len(text) > TELEGRAM_MAX_MESSAGE_LEN else text,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            result = self._call("editMessageText", payload)
        except TelegramApiError as exc:
            if exc.status_code == 400 and exc.description and "message is not modified" in exc.description.lower():
                return None
            raise
        return result if isinstance(result, dict) else {}

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        self._call("sendChatAction", {"chat_id": int(chat_id), "action": action})

    def answer_callback_query(
        self,
        callback_query_id: str,
        *,
        text: str | None = None,
        show_alert: bool = False,
    ) -> None:
        payload: dict[str, Any] = {"callback_query_id": str(callback_query_id)}
        if text is not None:
            payload["text"] = text[:200]
        if show_alert:
            payload["show_alert"] = True
        self._call("answerCallbackQuery", payload)

    def get_file(self, file_id: str, *, max_bytes: int = ATTACHMENT_MAX_BYTES) -> dict[str, Any]:
        if not isinstance(file_id, str) or not file_id.strip():
            raise TelegramApiError("invalid Telegram file_id")
        result = self._call("getFile", {"file_id": file_id})
        if not isinstance(result, dict):
            raise TelegramApiError("Telegram getFile returned an invalid response")
        file_size = result.get("file_size")
        if isinstance(file_size, int) and not isinstance(file_size, bool) and file_size > max_bytes:
            raise TelegramFileTooLargeError(
                f"file exceeds maximum allowed size of {max_bytes} bytes",
                status_code=413,
            )
        file_path = result.get("file_path")
        if not isinstance(file_path, str) or not file_path.strip():
            raise TelegramApiError("Telegram getFile response did not include file_path")
        if (
            ".." in file_path.split("/")
            or "\\" in file_path
            or any(ord(c) < 32 or ord(c) == 127 for c in file_path)
        ):
            raise TelegramApiError("Telegram getFile returned an invalid file_path")
        return result

    def download_file(
        self,
        file_path: str,
        *,
        max_bytes: int = ATTACHMENT_MAX_BYTES,
        timeout: float | None = None,
    ) -> bytes:
        """Stream-download a Telegram file with a hard cumulative byte cap (default 10 MiB)."""
        if (
            not isinstance(file_path, str)
            or not file_path.strip()
            or ".." in file_path.split("/")
            or "\\" in file_path
            or any(ord(c) < 32 or ord(c) == 127 for c in file_path)
        ):
            raise TelegramApiError("invalid Telegram file_path")

        cap = max(0, int(max_bytes))
        req_timeout = self._request_timeout_s if timeout is None else float(timeout)
        conn = self._open_conn(req_timeout)
        try:
            conn.request("GET", self._file_url_path(file_path))
            resp = conn.getresponse()
            if resp.status != 200:
                raise TelegramApiError(
                    f"Telegram file download failed ({resp.status})",
                    status_code=resp.status,
                )
            declared_length: int | None = None
            cl_headers = resp.headers.get_all("Content-Length") or []
            if cl_headers:
                if len(cl_headers) > 1:
                    raise TelegramApiError(
                        "Telegram file download returned multiple Content-Length headers",
                        status_code=resp.status,
                    )
                raw_cl = cl_headers[0].strip()
                if not raw_cl.isascii() or not raw_cl.isdigit():
                    raise TelegramApiError(
                        "Telegram file download returned invalid Content-Length",
                        status_code=resp.status,
                    )
                try:
                    declared_length = int(raw_cl, 10)
                except ValueError:
                    raise TelegramApiError(
                        "Telegram file download returned invalid Content-Length",
                        status_code=resp.status,
                    ) from None
                if declared_length > cap:
                    raise TelegramFileTooLargeError(
                        f"file exceeds maximum allowed size of {cap} bytes",
                        status_code=413,
                    )

            chunks: list[bytes] = []
            total = 0
            while True:
                to_read = min(_DOWNLOAD_CHUNK_BYTES, cap - total + 1)
                chunk = resp.read(to_read)
                if not chunk:
                    break
                total += len(chunk)
                if total > cap:
                    raise TelegramFileTooLargeError(
                        f"file exceeds maximum allowed size of {cap} bytes",
                        status_code=413,
                    )
                chunks.append(chunk)
            if declared_length is not None and total != declared_length:
                raise TelegramApiError(
                    f"Telegram file download truncated (expected {declared_length} bytes, got {total})",
                    status_code=resp.status,
                )
            return b"".join(chunks)
        except TelegramApiError:
            raise
        except Exception as exc:
            safe_msg = scrub_bot_token(f"Telegram file download transport error: {exc}", self._token)
            raise TelegramApiError(safe_msg) from None
        finally:
            conn.close()
