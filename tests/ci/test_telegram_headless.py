"""Tests for Issue #95: headless-first Telegram client (h-app/clients/telegram_headless/).

Uses real loopback HTTP mock servers for both the Telegram Bot API and the
h-mesh REST API v2 / AG-UI 1.0 endpoints (zero Redis, zero external network).
"""
from __future__ import annotations

import base64
import hashlib
import http.server
import io
import json
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from clients.telegram_headless import (
    AgUiStreamRenderer,
    Config,
    ConfigError,
    HeadlessTelegramBot,
    MeshApiClient,
    MeshApiError,
    TELEGRAM_MAX_MESSAGE_LEN,
    TelegramApiClient,
    TelegramApiError,
    TelegramFileTooLargeError,
    agui_thread_context,
    load_config,
    main,
    scrub_api_token,
    scrub_bot_token,
    split_telegram_message,
)
from lib.attachment_schema import ATTACHMENT_MAX_BYTES

BOT_TOKEN = "999888777:AAFakeSuperSecretTelegramToken_XYZ123"
API_TOKEN = "hmesh-super-secret-operator-token-987654"


class _MockTelegramServer:
    """Real loopback HTTP mock Telegram Bot API server."""

    def __init__(self, bot_token: str = BOT_TOKEN) -> None:
        self.bot_token = bot_token
        self.lock = threading.Lock()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.updates: list[dict[str, Any]] = []
        self.files: dict[str, dict[str, Any]] = {}
        self.file_bytes: dict[str, bytes] = {}
        self.stream_oversized_paths: set[str] = set()
        self.truncated_paths: dict[str, tuple[int, bytes]] = {}
        self.partial_status_paths: set[str] = set()
        self.invalid_cl_paths: set[str] = set()
        self.next_message_id = 100
        self.fail_429_once_methods: dict[str, float] = {}
        self.fail_500_methods: set[str] = set()
        self.not_modified_next_edit = False

        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                pass

            def _send_json(self, status: int, body: dict[str, Any], extra_headers: dict[str, str] | None = None) -> None:
                raw = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                if extra_headers:
                    for k, v in extra_headers.items():
                        self.send_header(k, v)
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                prefix = f"/file/bot{outer.bot_token}/"
                if not self.path.startswith(prefix):
                    self._send_json(404, {"ok": False, "description": "not found"})
                    return
                rel = self.path[len(prefix) :]
                with outer.lock:
                    is_oversized = rel in outer.stream_oversized_paths
                    trunc = outer.truncated_paths.get(rel)
                    is_partial = rel in outer.partial_status_paths
                    is_bad_cl = rel in outer.invalid_cl_paths
                    blob = outer.file_bytes.get(rel)
                if trunc is not None:
                    declared_len, partial_bytes = trunc
                    self.close_connection = True
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(declared_len))
                    self.end_headers()
                    self.wfile.write(partial_bytes)
                    self.wfile.flush()
                    return
                if is_partial:
                    self.send_response(206)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", "3")
                    self.end_headers()
                    self.wfile.write(b"abc")
                    return
                if is_bad_cl:
                    self.close_connection = True
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", "not-a-number")
                    self.end_headers()
                    self.wfile.write(b"abc")
                    return
                if is_oversized:
                    # Stream >10 MiB without Content-Length using chunked transfer to test incremental cap
                    self.close_connection = True
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Transfer-Encoding", "chunked")
                    self.end_headers()
                    chunk = b"X" * 65_536
                    header = f"{len(chunk):x}\r\n".encode("ascii")
                    try:
                        for _ in range(200):  # ~13 MiB if not aborted early
                            self.wfile.write(header + chunk + b"\r\n")
                            self.wfile.flush()
                        self.wfile.write(b"0\r\n\r\n")
                    except OSError:
                        pass
                    return
                if blob is None:
                    self._send_json(404, {"ok": False, "description": "file missing"})
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(len(blob)))
                self.end_headers()
                self.wfile.write(blob)

            def do_POST(self) -> None:
                prefix = f"/bot{outer.bot_token}/"
                if not self.path.startswith(prefix):
                    self._send_json(401, {"ok": False, "description": "Unauthorized"})
                    return
                method = self.path[len(prefix) :]
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length) if length else b"{}"
                payload = json.loads(raw.decode("utf-8")) if raw else {}

                with outer.lock:
                    outer.calls.append((method, payload))
                    if method in outer.fail_500_methods:
                        self._send_json(
                            500,
                            {
                                "ok": False,
                                "description": f"internal error at /bot{outer.bot_token}/{method}",
                            },
                        )
                        return
                    if method in outer.fail_429_once_methods:
                        retry_after = outer.fail_429_once_methods.pop(method)
                        self._send_json(
                            429,
                            {
                                "ok": False,
                                "error_code": 429,
                                "description": "Too Many Requests",
                                "parameters": {"retry_after": retry_after},
                            },
                        )
                        return

                    if method == "getUpdates":
                        batch = list(outer.updates)
                        outer.updates.clear()
                        self._send_json(200, {"ok": True, "result": batch})
                        return
                    if method == "sendMessage":
                        outer.next_message_id += 1
                        mid = outer.next_message_id
                        self._send_json(
                            200,
                            {
                                "ok": True,
                                "result": {
                                    "message_id": mid,
                                    "chat": {"id": payload.get("chat_id")},
                                    "text": payload.get("text"),
                                },
                            },
                        )
                        return
                    if method == "editMessageText":
                        if outer.not_modified_next_edit:
                            outer.not_modified_next_edit = False
                            self._send_json(
                                400,
                                {
                                    "ok": False,
                                    "error_code": 400,
                                    "description": "Bad Request: message is not modified",
                                },
                            )
                            return
                        self._send_json(
                            200,
                            {
                                "ok": True,
                                "result": {
                                    "message_id": payload.get("message_id"),
                                    "chat": {"id": payload.get("chat_id")},
                                    "text": payload.get("text"),
                                },
                            },
                        )
                        return
                    if method in ("sendChatAction", "answerCallbackQuery"):
                        self._send_json(200, {"ok": True, "result": True})
                        return
                    if method == "getFile":
                        fid = payload.get("file_id")
                        meta = outer.files.get(fid)
                        if meta is None:
                            self._send_json(400, {"ok": False, "description": "invalid file_id"})
                            return
                        self._send_json(200, {"ok": True, "result": meta})
                        return
                    self._send_json(404, {"ok": False, "description": f"unknown method {method}"})

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def calls_for(self, method: str) -> list[dict[str, Any]]:
        with self.lock:
            return [payload for m, payload in self.calls if m == method]


class _MockMeshServer:
    """Real loopback HTTP mock h-mesh REST API v2 + AG-UI 1.0 SSE server."""

    def __init__(self, api_token: str = API_TOKEN) -> None:
        self.api_token = api_token
        self.lock = threading.Lock()
        self.requests_log: list[tuple[str, str, Any]] = []
        self.agent_details: list[dict[str, Any]] = [
            {"agent": "alice", "port_type": "tmux", "cli": "claude", "provider": None},
            {"agent": "api", "port_type": "api", "cli": None, "provider": None},
            {"agent": "host", "port_type": "office", "cli": None, "provider": None},
            {"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": "anthropic"},
            {"agent": "sandbox", "port_type": "openshell", "cli": "codex", "provider": "openai"},
        ]
        self.presence: dict[str, str] = {"analyst": "idle", "sandbox": "working"}
        self.boards: dict[str, dict[str, Any]] = {
            "analyst": {
                "agent": "analyst",
                "doing": [{"id": "aaaa1111bbbb2222", "title": "Inspect telemetry"}],
                "todo": [{"id": "cccc3333dddd4444", "title": "Write report"}],
                "hold": [],
                "done": [{"id": "eeee5555ffff6666", "title": "Old task"}],
            },
            "sandbox": {
                "agent": "sandbox",
                "doing": [],
                "todo": [{"id": "1111222233334444", "title": "Run benchmark"}],
                "hold": [],
                "done": [],
            },
        }
        self.usage_response: dict[str, Any] = {
            "rows": [],
            "total_usd": 1.42,
            "headless": [],
            "by_agent": [
                {"agent": "analyst", "usd": 1.1234, "headless_runs": 5},
                {"agent": "sandbox", "usd": 0.2966, "headless_runs": 2},
            ],
        }
        self.api_messages: list[dict[str, Any]] = []
        self.deleted_contexts: list[tuple[str, str]] = []
        self.cancel_calls: list[tuple[str, str]] = []
        self.envelopes_sent: list[tuple[str, dict[str, Any]]] = []
        self.agui_requests: list[tuple[str, dict[str, Any]]] = []
        self.agui_stream_ids: list[str] = []
        self.agui_disconnects = 0
        self.agui_connection_close = False
        self.agui_before_headers_hook = None
        self.fail_next_get_agents = False

        # Custom hook: (agent, body, write_event_fn) -> None
        self.agui_handler = self._default_agui_handler
        # Custom hook on POST /agents/{agent}/envelopes: (agent, envelope, stream_id) -> None
        self.envelope_hook = None
        # Optional hook on GET /agents/api/messages: () -> None
        self.messages_hook = None
        # Optional hook on GET /agents: () -> None
        self.agents_hook = None
        # Optional hook on GET /agents/{agent}: (agent) -> None
        self.agent_status_hook = None

        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args) -> None:
                pass

            def _send_json(self, status: int, body: dict[str, Any]) -> None:
                raw = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _check_auth(self) -> bool:
                if self.headers.get("Authorization") != f"Bearer {outer.api_token}":
                    self._send_json(401, {"detail": f"invalid bearer {outer.api_token}"})
                    return False
                return True

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length) if length else b"{}"
                return json.loads(raw.decode("utf-8")) if raw else {}

            def do_GET(self) -> None:
                if not self._check_auth():
                    return
                parts = urlsplit(self.path)
                path = parts.path
                query = parse_qs(parts.query)
                with outer.lock:
                    outer.requests_log.append(("GET", path, query))

                if path == "/agents":
                    with outer.lock:
                        hook = outer.agents_hook
                    if hook is not None:
                        hook()
                    with outer.lock:
                        if outer.fail_next_get_agents:
                            outer.fail_next_get_agents = False
                            self._send_json(500, {"detail": f"boom with token {outer.api_token}"})
                            return
                        details = list(outer.agent_details)
                    self._send_json(
                        200,
                        {"agents": [d["agent"] for d in details], "agent_details": details},
                    )
                    return

                if path == "/board":
                    with outer.lock:
                        boards = list(outer.boards.values())
                    self._send_json(200, {"agents": boards})
                    return

                if path == "/usage":
                    with outer.lock:
                        usage = dict(outer.usage_response)
                    self._send_json(200, usage)
                    return

                if path == "/agents/api/messages":
                    hook = outer.messages_hook
                    if hook is not None:
                        hook()
                    after = (query.get("after") or [None])[0]
                    with outer.lock:
                        msgs = list(outer.api_messages)
                    if after is not None:
                        idx = -1
                        for i, m in enumerate(msgs):
                            if m.get("cursor") == after:
                                idx = i
                        msgs = msgs[idx + 1 :] if idx >= 0 else msgs
                    next_cursor = msgs[-1]["cursor"] if msgs else after
                    self._send_json(200, {"agent": "api", "messages": msgs, "next_cursor": next_cursor})
                    return

                segs = [s for s in path.split("/") if s]
                if len(segs) == 2 and segs[0] == "agents":
                    agent = segs[1]
                    with outer.lock:
                        status_hook = outer.agent_status_hook
                    if status_hook is not None:
                        status_hook(agent)
                    with outer.lock:
                        state = outer.presence.get(agent, "unknown")
                    self._send_json(
                        200,
                        {"agent": agent, "presence": {"state": state, "since": "", "last_activity": ""}},
                    )
                    return

                if len(segs) == 3 and segs[0] == "agents" and segs[2] == "board":
                    agent = segs[1]
                    with outer.lock:
                        board = outer.boards.get(agent)
                    if board is None:
                        self._send_json(404, {"detail": "unknown agent"})
                        return
                    self._send_json(200, board)
                    return

                self._send_json(404, {"detail": "not found"})

            def do_DELETE(self) -> None:
                if not self._check_auth():
                    return
                path = urlsplit(self.path).path
                with outer.lock:
                    outer.requests_log.append(("DELETE", path, None))
                segs = [s for s in path.split("/") if s]
                if len(segs) == 4 and segs[0] == "agents" and segs[2] == "contexts":
                    with outer.lock:
                        outer.deleted_contexts.append((segs[1], segs[3]))
                    self._send_json(200, {"agent": segs[1], "context": segs[3], "removed": 2})
                    return
                self._send_json(404, {"detail": "not found"})

            def do_POST(self) -> None:
                if not self._check_auth():
                    return
                path = urlsplit(self.path).path
                body = self._read_json()
                with outer.lock:
                    outer.requests_log.append(("POST", path, body))
                segs = [s for s in path.split("/") if s]

                if len(segs) == 5 and segs[0] == "agents" and segs[2] == "runs" and segs[4] == "cancel":
                    with outer.lock:
                        outer.cancel_calls.append((segs[1], segs[3]))
                    self._send_json(202, {"agent": segs[1], "run_id": segs[3], "status": "cancel_requested"})
                    return

                if len(segs) == 3 and segs[0] == "agents" and segs[2] == "envelopes":
                    agent = segs[1]
                    stream_id = hashlib.sha256(f"{agent}-{time.monotonic_ns()}".encode()).hexdigest()[:32]
                    with outer.lock:
                        outer.envelopes_sent.append((agent, body))
                    hook = outer.envelope_hook
                    if hook is not None:
                        hook(agent, body, stream_id)
                    self._send_json(202, {"stream_id": stream_id, "correlation_id": "corr-" + stream_id[:8]})
                    return

                if len(segs) == 3 and segs[0] == "agents" and segs[2] == "ag-ui":
                    agent = segs[1]
                    server_sid = hashlib.sha256(f"agui-{agent}-{time.monotonic_ns()}".encode()).hexdigest()[:32]
                    with outer.lock:
                        outer.agui_requests.append((agent, body))
                        outer.agui_stream_ids.append(server_sid)
                        before_headers = outer.agui_before_headers_hook
                        use_close = outer.agui_connection_close
                    if before_headers is not None:
                        before_headers(agent, body)
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Transfer-Encoding", "chunked")
                    self.send_header("X-H-Mesh-Stream-Id", server_sid)
                    if use_close:
                        self.send_header("Connection", "close")
                        self.close_connection = True
                    self.end_headers()

                    def _write_chunk(raw_bytes: bytes) -> bool:
                        try:
                            self.wfile.write(f"{len(raw_bytes):x}\r\n".encode("ascii") + raw_bytes + b"\r\n")
                            self.wfile.flush()
                            return True
                        except OSError:
                            with outer.lock:
                                outer.agui_disconnects += 1
                            return False

                    def _emit(event: dict[str, Any]) -> bool:
                        frame = f"data: {json.dumps(event, separators=(',', ':'))}\n\n".encode("utf-8")
                        return _write_chunk(frame)

                    try:
                        outer.agui_handler(agent, body, _emit, _write_chunk)
                        self.wfile.write(b"0\r\n\r\n")
                        self.wfile.flush()
                    except OSError:
                        with outer.lock:
                            outer.agui_disconnects += 1
                    return

                self._send_json(404, {"detail": "not found"})

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @staticmethod
    def _default_agui_handler(agent: str, body: dict[str, Any], emit, _write_chunk) -> None:
        thread_id = body["threadId"]
        run_id = body["runId"]
        prompt = body["messages"][-1]["content"]
        emit({"type": "RUN_STARTED", "threadId": thread_id, "runId": run_id, "protocolVersion": "1.0"})
        emit({"type": "TEXT_MESSAGE_START", "messageId": f"m-{run_id}", "role": "assistant", "name": agent})
        emit({"type": "TEXT_MESSAGE_CONTENT", "messageId": f"m-{run_id}", "delta": f"Reply from {agent}: {prompt}"})
        emit({"type": "TEXT_MESSAGE_END", "messageId": f"m-{run_id}"})
        emit({"type": "RUN_FINISHED", "threadId": thread_id, "runId": run_id, "outcome": {"type": "success"}})

    def push_api_message(self, *, source: str, in_reply_to: str, text: str) -> None:
        with self.lock:
            cursor = f"{1700000000000 + len(self.api_messages)}-0"
            self.api_messages.append(
                {
                    "cursor": cursor,
                    "kind": "Message",
                    "l2": {"source": source, "destination": "api"},
                    "in_reply_to": in_reply_to,
                    "payload": {"text": text},
                }
            )

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


class TelegramHeadlessConfigTests(unittest.TestCase):
    def _base_env(self) -> dict[str, str]:
        return {
            "API_URL": "http://127.0.0.1:8080",
            "API_TOKEN": API_TOKEN,
            "TELEGRAM_BOT_TOKEN": BOT_TOKEN,
            "TELEGRAM_ALLOWED_CHAT_IDS": "1001,-100200300",
        }

    def test_allowlist_fails_closed_when_missing_empty_or_invalid(self):
        for bad in ("", "   ", "abc", "1001,", ",1001", "1001,12.5", "1001,true"):
            env = self._base_env()
            env["TELEGRAM_ALLOWED_CHAT_IDS"] = bad
            with self.assertRaises(ConfigError, msg=f"expected fail-closed for {bad!r}"):
                load_config(argv=[], environ=env)

        env = self._base_env()
        del env["TELEGRAM_ALLOWED_CHAT_IDS"]
        with self.assertRaises(ConfigError):
            load_config(argv=[], environ=env)

        # main() exits 2 cleanly with redacted stderr when allowlist is missing
        stderr_buf = io.StringIO()
        orig_stderr = sys.stderr
        try:
            sys.stderr = stderr_buf
            code = main(["--api-url", "http://127.0.0.1:8080", "--api-token", API_TOKEN, "--telegram-bot-token", BOT_TOKEN])
        finally:
            sys.stderr = orig_stderr
        self.assertEqual(code, 2)
        self.assertNotIn(API_TOKEN, stderr_buf.getvalue())
        self.assertNotIn(BOT_TOKEN, stderr_buf.getvalue())

    def test_tls_enforcement_and_valid_negative_chat_ids(self):
        cfg = load_config(argv=[], environ=self._base_env())
        self.assertEqual(cfg.allowed_chat_ids, frozenset({1001, -100200300}))

        # Non-loopback plaintext HTTP rejected by default
        env = self._base_env()
        env["API_URL"] = "http://10.0.0.5:8080"
        with self.assertRaises(ConfigError):
            load_config(argv=[], environ=env)

        # Allowed with explicit H_MESH_ALLOW_PLAINTEXT=1 or https://
        env["H_MESH_ALLOW_PLAINTEXT"] = "1"
        cfg_plain = load_config(argv=[], environ=env)
        self.assertEqual(cfg_plain.api_url, "http://10.0.0.5:8080")

        env2 = self._base_env()
        env2["API_URL"] = "https://mesh.example:8443/"
        cfg_https = load_config(argv=[], environ=env2)
        self.assertEqual(cfg_https.api_url, "https://mesh.example:8443")

        # Non-finite / bad numeric env fails closed with ConfigError
        env3 = self._base_env()
        env3["TELEGRAM_EDIT_INTERVAL_S"] = "nan"
        with self.assertRaises(ConfigError):
            load_config(argv=[], environ=env3)


class TelegramApiAndMeshClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tg_srv = _MockTelegramServer(BOT_TOKEN)
        self.mesh_srv = _MockMeshServer(API_TOKEN)
        self.addCleanup(self.tg_srv.close)
        self.addCleanup(self.mesh_srv.close)

    def test_token_redaction_429_retry_not_modified_and_10mib_streaming_cap(self):
        sleeps: list[float] = []
        tg = TelegramApiClient(
            BOT_TOKEN,
            api_base=self.tg_srv.base_url,
            max_429_retries=2,
            max_429_sleep_s=5.0,
            sleep_fn=sleeps.append,
        )

        # 1. 429 retry succeeds and sleeps bounded retry_after
        self.tg_srv.fail_429_once_methods["sendMessage"] = 0.25
        res = tg.send_message(1001, "hello after 429")
        self.assertIn("message_id", res)
        self.assertEqual(sleeps, [0.25])

        # 2. 400 "message is not modified" is swallowed cleanly
        self.tg_srv.not_modified_next_edit = True
        self.assertIsNone(tg.edit_message_text(1001, 101, "same text"))

        # 3. 500 error containing /bot<token>/ is strictly scrubbed
        self.tg_srv.fail_500_methods.add("sendMessage")
        with self.assertRaises(TelegramApiError) as ctx:
            tg.send_message(1001, "boom")
        self.assertNotIn(BOT_TOKEN, str(ctx.exception))
        self.assertIn("/bot<redacted>/", str(ctx.exception))
        self.tg_srv.fail_500_methods.discard("sendMessage")

        # 4. Streaming download_file aborts chunked >10 MiB payload without OOM
        self.tg_srv.stream_oversized_paths.add("huge/blob.bin")
        with self.assertRaises(TelegramFileTooLargeError):
            tg.download_file("huge/blob.bin", max_bytes=ATTACHMENT_MAX_BYTES)

        # 5. MeshApiClient redacts API_TOKEN on errors and rejects lone surrogates
        mesh = MeshApiClient(self.mesh_srv.base_url, API_TOKEN)
        self.mesh_srv.fail_next_get_agents = True
        with self.assertRaises(MeshApiError) as mctx:
            mesh.list_agents()
        self.assertNotIn(API_TOKEN, str(mctx.exception))

        with self.assertRaises(MeshApiError):
            mesh.open_agui_stream("analyst", thread_id="t1", run_id="r1", text="bad \ud800 text")

        # 6. Direct scrubber helpers
        self.assertNotIn(BOT_TOKEN, scrub_bot_token(f"https://api.telegram.org/bot{BOT_TOKEN}/getMe", BOT_TOKEN))
        self.assertNotIn(API_TOKEN, scrub_api_token(f"Authorization: Bearer {API_TOKEN}", API_TOKEN))

    def test_download_file_rejects_truncated_partial_and_invalid_content_length(self):
        tg = TelegramApiClient(BOT_TOKEN, api_base=self.tg_srv.base_url)

        # Truncated transfer: declares Content-Length: 8 but closes after 3 bytes
        self.tg_srv.truncated_paths["docs/trunc.bin"] = (8, b"abc")
        with self.assertRaises(TelegramApiError) as ctx1:
            tg.download_file("docs/trunc.bin")
        self.assertIn("truncated", str(ctx1.exception).lower())
        self.assertNotIn(BOT_TOKEN, str(ctx1.exception))

        # Non-200 status (e.g. 206 Partial Content) rejected cleanly
        self.tg_srv.partial_status_paths.add("docs/partial.bin")
        with self.assertRaises(TelegramApiError) as ctx2:
            tg.download_file("docs/partial.bin")
        self.assertEqual(ctx2.exception.status_code, 206)
        self.assertNotIn(BOT_TOKEN, str(ctx2.exception))

        # Invalid Content-Length header rejected cleanly
        self.tg_srv.invalid_cl_paths.add("docs/badcl.bin")
        with self.assertRaises(TelegramApiError) as ctx3:
            tg.download_file("docs/badcl.bin")
        self.assertIn("content-length", str(ctx3.exception).lower())
        self.assertNotIn(BOT_TOKEN, str(ctx3.exception))

    def test_list_headless_agents_skips_unhashable_malformed_rows_and_keeps_healthy_siblings(self):
        self.mesh_srv.agent_details = [
            {"agent": "bad-list-type", "port_type": ["headless"]},
            {"agent": "bad-dict-type", "port_type": {"kind": "headless"}},
            {"agent": 123, "port_type": "headless"},
            {"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": "anthropic"},
            {"agent": "sandbox", "port_type": "openshell", "cli": "codex", "provider": "openai"},
        ]
        mesh = MeshApiClient(self.mesh_srv.base_url, API_TOKEN)
        agents = mesh.list_headless_agents()
        self.assertEqual([a["agent"] for a in agents], ["analyst", "sandbox"])

    def test_open_agui_stream_connection_refused_raises_redacted_mesh_api_error(self):
        import socket
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        closed_port = sock.getsockname()[1]
        sock.close()

        mesh = MeshApiClient(f"http://127.0.0.1:{closed_port}", API_TOKEN, request_timeout_s=2.0)
        with self.assertRaises(MeshApiError) as ctx:
            mesh.open_agui_stream("analyst", thread_id="t1", run_id="r1", text="hello")
        self.assertIn("connect error", str(ctx.exception).lower())
        self.assertNotIn(API_TOKEN, str(ctx.exception))


class TelegramHeadlessEndToEndTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tg_srv = _MockTelegramServer(BOT_TOKEN)
        self.mesh_srv = _MockMeshServer(API_TOKEN)
        self.addCleanup(self.tg_srv.close)
        self.addCleanup(self.mesh_srv.close)

    def _make_bot(
        self,
        *,
        allowed: tuple[int, ...] = (1001, 2002),
        edit_interval_s: float = 0.02,
        attachment_timeout_s: float = 5.0,
    ) -> HeadlessTelegramBot:
        cfg = Config(
            api_url=self.mesh_srv.base_url,
            api_token=API_TOKEN,
            telegram_bot_token=BOT_TOKEN,
            allowed_chat_ids=frozenset(allowed),
            allow_plaintext=False,
            telegram_api_base=self.tg_srv.base_url,
            edit_interval_s=edit_interval_s,
            poll_timeout_s=1,
            attachment_timeout_s=attachment_timeout_s,
            attachment_poll_interval_s=0.02,
        )
        tg = TelegramApiClient(BOT_TOKEN, api_base=self.tg_srv.base_url)
        mesh = MeshApiClient(self.mesh_srv.base_url, API_TOKEN)
        bot = HeadlessTelegramBot(cfg, tg, mesh)
        self.addCleanup(bot.stop)
        return bot

    def test_allowlist_agents_filtering_inline_switch_and_info_commands(self):
        bot = self._make_bot()

        # Unauthorized message and callback_query are completely ignored (0 Telegram, 0 h-mesh calls)
        bot.process_update({"update_id": 1, "message": {"message_id": 1, "chat": {"id": 9999}, "text": "/agents"}})
        bot.process_update({
            "update_id": 2,
            "callback_query": {
                "id": "cb-unauth",
                "message": {"message_id": 1, "chat": {"id": 9999}},
                "data": "agent:analyst",
            },
        })
        self.assertEqual(len(self.tg_srv.calls), 0)
        self.assertEqual(len(self.mesh_srv.requests_log), 0)

        # /agents filters strictly to headless/openshell (excludes tmux/api/host) and shows presence
        bot.process_update({"update_id": 3, "message": {"message_id": 2, "chat": {"id": 1001}, "text": "/agents"}})
        sent = self.tg_srv.calls_for("sendMessage")[-1]
        self.assertIn("analyst [headless] — idle", sent["text"])
        self.assertIn("sandbox [openshell] — working", sent["text"])
        self.assertNotIn("alice", sent["text"])
        self.assertNotIn("host", sent["text"])
        buttons = [btn["callback_data"] for row in sent["reply_markup"]["inline_keyboard"] for btn in row]
        self.assertEqual(len(buttons), 2)
        self.assertTrue(all(len(cb.encode("utf-8")) <= 64 for cb in buttons))
        sandbox_cb = buttons[1]

        # Forged callback_query targeting non-headless agent is refused
        bot.process_update({
            "update_id": 4,
            "callback_query": {
                "id": "cb-forged",
                "message": {"message_id": 101, "chat": {"id": 1001}},
                "data": "agent:alice",
            },
        })
        cb_ans = self.tg_srv.calls_for("answerCallbackQuery")[-1]
        self.assertTrue(cb_ans.get("show_alert"))

        # Valid inline agent switch selects sandbox for chat 1001
        bot.process_update({
            "update_id": 5,
            "callback_query": {
                "id": "cb-ok",
                "message": {"message_id": 101, "chat": {"id": 1001}},
                "data": sandbox_cb,
            },
        })
        self.assertEqual(self.tg_srv.calls_for("answerCallbackQuery")[-1]["text"], "Active agent: sandbox")

        # /status, /board, /board all, /usage, /start
        for uid, cmd in ((6, "/status"), (7, "/board"), (8, "/board all"), (9, "/usage"), (10, "/start")):
            bot.process_update({"update_id": uid, "message": {"message_id": uid, "chat": {"id": 1001}, "text": cmd}})
        texts = [m["text"] for m in self.tg_srv.calls_for("sendMessage")]
        self.assertTrue(any("sandbox [openshell]: working (active)" in t for t in texts))
        self.assertTrue(any("Board: sandbox" in t and "Run benchmark" in t for t in texts))
        self.assertTrue(any("Board: analyst" in t and "Inspect telemetry" in t for t in texts))
        self.assertTrue(any("$1.42" in t and "analyst: $1.1234, 5 headless runs" in t for t in texts))
        self.assertTrue(any("Active agent: sandbox" in t for t in texts))

        # Auto-select when only 1 headless/openshell agent exists
        self.mesh_srv.agent_details = [
            {"agent": "alice", "port_type": "tmux", "cli": "claude", "provider": None},
            {"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": "anthropic"},
        ]
        bot.process_update({"update_id": 11, "message": {"message_id": 11, "chat": {"id": 2002}, "text": "/agents"}})
        self.assertIn("Auto-selected: analyst", self.tg_srv.calls_for("sendMessage")[-1]["text"])

    def test_live_agui_streaming_tools_throttling_split_and_run_error(self):
        # 1. Live tool progress + streamed deltas + >4096-char final split
        long_tail = ("Paragraph line with details. " * 200).strip()
        self.assertGreater(len(long_tail), TELEGRAM_MAX_MESSAGE_LEN)

        def stream_with_tools(agent: str, body: dict[str, Any], emit, write_chunk) -> None:
            tid, rid = body["threadId"], body["runId"]
            emit({"type": "RUN_STARTED", "threadId": tid, "runId": rid, "protocolVersion": "1.0"})
            write_chunk(b": keepalive\n\n")
            emit({"type": "TOOL_CALL_START", "toolCallId": "call-1", "toolCallName": "Bash"})
            time.sleep(0.05)
            emit({"type": "TOOL_CALL_END", "toolCallId": "call-1"})
            emit({"type": "TOOL_CALL_RESULT", "messageId": "m-tool", "toolCallId": "call-1", "role": "tool", "content": "completed"})
            emit({"type": "TEXT_MESSAGE_START", "messageId": "m-final", "role": "assistant", "name": agent})
            emit({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-final", "delta": "Part A\n\n"})
            time.sleep(0.05)
            emit({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-final", "delta": long_tail})
            emit({"type": "TEXT_MESSAGE_END", "messageId": "m-final"})
            emit({"type": "RUN_FINISHED", "threadId": tid, "runId": rid, "outcome": {"type": "success"}})

        self.mesh_srv.agui_handler = stream_with_tools
        self.mesh_srv.agent_details = [{"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": None}]
        bot = self._make_bot(edit_interval_s=0.02)

        bot.process_update({"update_id": 1, "message": {"message_id": 10, "chat": {"id": 1001}, "text": "Run report"}})
        self.assertTrue(bot.wait_idle(timeout=5.0))

        sends = self.tg_srv.calls_for("sendMessage")
        edits = self.tg_srv.calls_for("editMessageText")
        # First send has Stop inline button; continuation send(s) carry remainder > 4096 chars
        self.assertTrue(sends[0]["reply_markup"]["inline_keyboard"][0][0]["callback_data"].startswith("cancel:"))
        self.assertGreaterEqual(len(sends), 2)
        self.assertTrue(all(len(s["text"]) <= TELEGRAM_MAX_MESSAGE_LEN for s in sends))
        self.assertTrue(all(len(e["text"]) <= TELEGRAM_MAX_MESSAGE_LEN for e in edits))
        # Tool progress appeared during streaming edits
        self.assertTrue(any("Bash" in e["text"] for e in edits))
        # Final edit removed inline Stop button
        self.assertEqual(edits[-1]["reply_markup"], {"inline_keyboard": []})
        combined = edits[-1]["text"] + "\n\n" + "\n\n".join(s["text"] for s in sends[1:])
        self.assertIn("Part A", combined)
        self.assertIn("Paragraph line with details.", combined)

        # 2. Throttling: 25 rapid deltas within <50ms with edit_interval_s=0.5 emit ZERO live edits before RUN_FINISHED
        tg_client = TelegramApiClient(BOT_TOKEN, api_base=self.tg_srv.base_url)
        now_box = [100.0]
        renderer = AgUiStreamRenderer(
            tg_client,
            chat_id=1001,
            agent="analyst",
            cancel_token="tok123",
            edit_interval_s=0.5,
            monotonic=lambda: now_box[0],
        )
        before_edits = len(self.tg_srv.calls_for("editMessageText"))
        renderer.start()
        renderer.handle_event({"type": "TEXT_MESSAGE_START", "messageId": "m1"})
        for i in range(25):
            now_box[0] += 0.01  # total elapsed 0.25s < 0.5s
            renderer.handle_event({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m1", "delta": f"w{i} "})
        # No intermediate live edits fired yet due to throttling
        self.assertEqual(len(self.tg_srv.calls_for("editMessageText")), before_edits)
        renderer.handle_event({"type": "TEXT_MESSAGE_END", "messageId": "m1"})
        renderer.handle_event({"type": "RUN_FINISHED", "outcome": {"type": "success"}})
        # Exactly one final edit removing Stop button
        after_edits = self.tg_srv.calls_for("editMessageText")[before_edits:]
        self.assertEqual(len(after_edits), 1)
        self.assertEqual(after_edits[0]["reply_markup"], {"inline_keyboard": []})
        self.assertIn("w24", after_edits[0]["text"])

        # 3. RUN_ERROR renders clean diagnostic and removes Stop button
        def stream_error(agent: str, body: dict[str, Any], emit, _write_chunk) -> None:
            emit({"type": "RUN_STARTED", "threadId": body["threadId"], "runId": body["runId"], "protocolVersion": "1.0"})
            emit({"type": "RUN_ERROR", "message": "provider quota exceeded", "code": "run_failed"})

        self.mesh_srv.agui_handler = stream_error
        before_edits = len(self.tg_srv.calls_for("editMessageText"))
        bot.process_update({"update_id": 2, "message": {"message_id": 11, "chat": {"id": 1001}, "text": "Trigger error"}})
        self.assertTrue(bot.wait_idle(timeout=5.0))
        err_edits = self.tg_srv.calls_for("editMessageText")[before_edits:]
        self.assertTrue(err_edits)
        self.assertIn("provider quota exceeded", err_edits[-1]["text"])
        self.assertEqual(err_edits[-1]["reply_markup"], {"inline_keyboard": []})

    def test_concurrent_stop_cancel_overlap_rejection_separate_chats_and_new_thread_rotation(self):
        self.mesh_srv.agent_details = [{"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": None}]
        chat1_started = threading.Event()
        chat1_release = threading.Event()

        def slow_and_fast_handler(agent: str, body: dict[str, Any], emit, write_chunk) -> None:
            tid, rid = body["threadId"], body["runId"]
            prompt = body["messages"][-1]["content"]
            emit({"type": "RUN_STARTED", "threadId": tid, "runId": rid, "protocolVersion": "1.0"})
            if prompt.startswith("SLOW"):
                emit({"type": "TEXT_MESSAGE_START", "messageId": f"m-{rid}", "role": "assistant"})
                emit({"type": "TEXT_MESSAGE_CONTENT", "messageId": f"m-{rid}", "delta": "working..."})
                chat1_started.set()
                # Keep streaming keepalives until client disconnects or release fires
                deadline = time.monotonic() + 5.0
                while not chat1_release.is_set() and time.monotonic() < deadline:
                    if not write_chunk(b": keepalive\n\n"):
                        return
                    time.sleep(0.03)
                return
            emit({"type": "TEXT_MESSAGE_START", "messageId": f"m-{rid}", "role": "assistant"})
            emit({"type": "TEXT_MESSAGE_CONTENT", "messageId": f"m-{rid}", "delta": f"FAST:{prompt}"})
            emit({"type": "TEXT_MESSAGE_END", "messageId": f"m-{rid}"})
            emit({"type": "RUN_FINISHED", "threadId": tid, "runId": rid, "outcome": {"type": "success"}})

        self.mesh_srv.agui_handler = slow_and_fast_handler
        bot = self._make_bot(edit_interval_s=0.01)

        # Start slow streaming turn on chat 1001
        bot.process_update({"update_id": 1, "message": {"message_id": 1, "chat": {"id": 1001}, "text": "SLOW turn 1"}})
        self.assertTrue(chat1_started.wait(timeout=3.0))

        # Overlapping message on chat 1001 is rejected cleanly
        bot.process_update({"update_id": 2, "message": {"message_id": 2, "chat": {"id": 1001}, "text": "Overlap"}})
        sends_1001 = [m for m in self.tg_srv.calls_for("sendMessage") if m["chat_id"] == 1001]
        self.assertTrue(any("already in progress" in m["text"] for m in sends_1001))

        # Separate chat 2002 runs concurrently and finishes while chat 1001 is still streaming!
        bot.process_update({"update_id": 3, "message": {"message_id": 3, "chat": {"id": 2002}, "text": "hello-2002"}})
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            edits_2002 = [e for e in self.tg_srv.calls_for("editMessageText") if e["chat_id"] == 2002]
            if any("FAST:hello-2002" in e["text"] for e in edits_2002):
                break
            time.sleep(0.02)
        edits_2002 = [e for e in self.tg_srv.calls_for("editMessageText") if e["chat_id"] == 2002]
        self.assertTrue(any("FAST:hello-2002" in e["text"] for e in edits_2002))

        # Inline Stop button on chat 1001 immediately aborts the streaming run
        stop_cb = sends_1001[0]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
        bot.process_update({
            "update_id": 4,
            "callback_query": {
                "id": "cb-stop-1",
                "message": {"message_id": 101, "chat": {"id": 1001}},
                "data": stop_cb,
            },
        })
        self.assertTrue(bot.wait_idle(timeout=3.0))
        edits_1001 = [e for e in self.tg_srv.calls_for("editMessageText") if e["chat_id"] == 1001]
        self.assertTrue(any("cancelled" in e["text"].lower() for e in edits_1001))
        self.assertEqual(edits_1001[-1]["reply_markup"], {"inline_keyboard": []})
        # Both disconnect and explicit POST /cancel with the REAL server X-H-Mesh-Stream-Id (NOT client runId)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and not self.mesh_srv.cancel_calls:
            time.sleep(0.02)
        self.assertGreaterEqual(len(self.mesh_srv.cancel_calls), 1)
        first_server_sid = self.mesh_srv.agui_stream_ids[0]
        first_client_run_id = self.mesh_srv.agui_requests[0][1]["runId"]
        self.assertNotEqual(first_server_sid, first_client_run_id)
        self.assertIn(("analyst", first_server_sid), self.mesh_srv.cancel_calls)
        self.assertNotIn(("analyst", first_client_run_id), self.mesh_srv.cancel_calls)

        # Now test /cancel command on a second slow run
        chat1_started.clear()
        bot.process_update({"update_id": 5, "message": {"message_id": 5, "chat": {"id": 1001}, "text": "SLOW turn 2"}})
        self.assertTrue(chat1_started.wait(timeout=3.0))
        bot.process_update({"update_id": 6, "message": {"message_id": 6, "chat": {"id": 1001}, "text": "/cancel"}})
        self.assertTrue(bot.wait_idle(timeout=3.0))

        # /new rotates threadId generation and best-effort deletes prior ChatMemory context
        first_thread_id = [b["threadId"] for _, b in self.mesh_srv.agui_requests if b["threadId"].startswith("tg-1001-")][0]
        expected_prior_ctx = agui_thread_context(first_thread_id)
        bot.process_update({"update_id": 7, "message": {"message_id": 7, "chat": {"id": 1001}, "text": "/new"}})
        self.assertIn(("analyst", expected_prior_ctx), self.mesh_srv.deleted_contexts)

        bot.process_update({"update_id": 8, "message": {"message_id": 8, "chat": {"id": 1001}, "text": "After new"}})
        self.assertTrue(bot.wait_idle(timeout=3.0))
        latest_thread_id = [b["threadId"] for _, b in self.mesh_srv.agui_requests if b["threadId"].startswith("tg-1001-")][-1]
        self.assertNotEqual(latest_thread_id, first_thread_id)
        self.assertTrue(latest_thread_id.endswith("-g2"))

    def test_document_and_photo_attachment_forwarding_10mib_cap_and_correlated_reply(self):
        self.mesh_srv.agent_details = [{"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": None}]
        doc_bytes = b"hello attachment bytes\n"
        photo_bytes = b"\xff\xd8\xff\xe0fake-jpeg-bytes"

        self.tg_srv.files["fid-doc"] = {"file_id": "fid-doc", "file_path": "docs/file_1.txt", "file_size": len(doc_bytes)}
        self.tg_srv.file_bytes["docs/file_1.txt"] = doc_bytes
        self.tg_srv.files["fid-photo"] = {"file_id": "fid-photo", "file_path": "photos/pic.jpg", "file_size": len(photo_bytes)}
        self.tg_srv.file_bytes["photos/pic.jpg"] = photo_bytes
        self.tg_srv.files["fid-huge"] = {"file_id": "fid-huge", "file_path": "huge/stream.bin"}
        self.tg_srv.stream_oversized_paths.add("huge/stream.bin")

        # Pre-seed an unrelated message + wrong-source/wrong-correlation messages that must be ignored
        self.mesh_srv.push_api_message(source="analyst", in_reply_to="0" * 32, text="stale old message")

        long_reply = "Attachment analyzed: " + ("line of analysis.\n" * 280)
        self.assertGreater(len(long_reply), TELEGRAM_MAX_MESSAGE_LEN)

        def reply_on_envelope(agent: str, envelope: dict[str, Any], stream_id: str) -> None:
            def _deliver() -> None:
                time.sleep(0.03)
                # Wrong source with matching stream_id must be ignored!
                self.mesh_srv.push_api_message(source="sandbox", in_reply_to=stream_id, text="spoofed wrong agent")
                # Correct agent with wrong stream_id must be ignored!
                self.mesh_srv.push_api_message(source=agent, in_reply_to="f" * 32, text="wrong correlation")
                # Authoritative correlated reply
                fname = envelope["payload"]["filename"]
                if fname.endswith(".jpg"):
                    self.mesh_srv.push_api_message(source=agent, in_reply_to=stream_id, text="Photo received OK")
                else:
                    self.mesh_srv.push_api_message(source=agent, in_reply_to=stream_id, text=long_reply)
            threading.Thread(target=_deliver, daemon=True).start()

        self.mesh_srv.envelope_hook = reply_on_envelope
        bot = self._make_bot(attachment_timeout_s=5.0)

        # 1. Document with unsafe filename + caption -> sanitized, forwarded, >4096 reply split
        bot.process_update({
            "update_id": 1,
            "message": {
                "message_id": 20,
                "chat": {"id": 1001},
                "caption": "Please inspect this file",
                "document": {
                    "file_id": "fid-doc",
                    "file_name": "../../evil/report\x00.txt",
                    "mime_type": "text/plain",
                    "file_size": len(doc_bytes),
                },
            },
        })
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertEqual(len(self.mesh_srv.envelopes_sent), 1)
        agent_sent, env = self.mesh_srv.envelopes_sent[0]
        self.assertEqual(agent_sent, "analyst")
        self.assertEqual(env["kind"], "Attachment")
        self.assertEqual(env["payload"]["filename"], "report_.txt")
        self.assertEqual(env["payload"]["mime_type"], "text/plain")
        self.assertEqual(env["payload"]["caption"], "Please inspect this file")
        self.assertEqual(base64.b64decode(env["payload"]["content_base64"]), doc_bytes)
        edits = self.tg_srv.calls_for("editMessageText")
        sends = self.tg_srv.calls_for("sendMessage")
        self.assertTrue(any("Attachment analyzed:" in e["text"] for e in edits))
        self.assertFalse(any("spoofed wrong agent" in e["text"] for e in edits))
        self.assertGreaterEqual(len(sends), 2)
        self.assertEqual(edits[-1]["reply_markup"], {"inline_keyboard": []})

        # 2. Photo picks largest resolution and forwards as image/jpeg
        bot.process_update({
            "update_id": 2,
            "message": {
                "message_id": 21,
                "chat": {"id": 1001},
                "caption": "Screenshot",
                "photo": [
                    {"file_id": "fid-small", "file_unique_id": "sm", "file_size": 10},
                    {"file_id": "fid-photo", "file_unique_id": "lg123", "file_size": len(photo_bytes)},
                ],
            },
        })
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertEqual(len(self.mesh_srv.envelopes_sent), 2)
        _, photo_env = self.mesh_srv.envelopes_sent[1]
        self.assertEqual(photo_env["payload"]["mime_type"], "image/jpeg")
        self.assertEqual(photo_env["payload"]["filename"], "photo_lg123.jpg")
        self.assertEqual(base64.b64decode(photo_env["payload"]["content_base64"]), photo_bytes)
        self.assertEqual(self.tg_srv.calls_for("editMessageText")[-1]["text"], "Photo received OK")

        # 3. Oversized (>10 MiB) declared file_size is rejected before download/send
        bot.process_update({
            "update_id": 3,
            "message": {
                "message_id": 22,
                "chat": {"id": 1001},
                "document": {
                    "file_id": "fid-huge",
                    "file_name": "too_big.bin",
                    "file_size": ATTACHMENT_MAX_BYTES + 1,
                },
            },
        })
        self.assertTrue(bot.wait_idle(timeout=3.0))
        self.assertEqual(len(self.mesh_srv.envelopes_sent), 2)
        self.assertIn("10 MiB", self.tg_srv.calls_for("sendMessage")[-1]["text"])

        # 4. Oversized (>10 MiB) undeclared streaming payload aborts cleanly without sending envelope
        bot.process_update({
            "update_id": 4,
            "message": {
                "message_id": 23,
                "chat": {"id": 1001},
                "document": {
                    "file_id": "fid-huge",
                    "file_name": "stream_big.bin",
                },
            },
        })
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertEqual(len(self.mesh_srv.envelopes_sent), 2)
        self.assertIn("10 MiB", self.tg_srv.calls_for("editMessageText")[-1]["text"])

    def test_split_telegram_message_respects_limit(self):
        text = "A" * 5000 + "\n\n" + "B" * 4200
        chunks = split_telegram_message(text, 4096)
        self.assertGreaterEqual(len(chunks), 3)
        self.assertTrue(all(1 <= len(c) <= 4096 for c in chunks))
        self.assertEqual(split_telegram_message("", 4096), ["(no response)"])

    def test_reconciled_short_correction_after_8192_char_draft_does_not_concatenate(self):
        tg_client = TelegramApiClient(BOT_TOKEN, api_base=self.tg_srv.base_url)
        renderer = AgUiStreamRenderer(
            tg_client,
            chat_id=1001,
            agent="analyst",
            cancel_token="tok-corr",
            edit_interval_s=0.5,
        )
        renderer.start()
        before_edits = len(self.tg_srv.calls_for("editMessageText"))
        before_sends = len(self.tg_srv.calls_for("sendMessage"))

        draft_8192 = "D" * 8192
        correction = "Corrected answer."
        self.assertEqual(len(correction), 17)
        renderer.handle_event({"type": "TEXT_MESSAGE_START", "messageId": "m-draft"})
        renderer.handle_event({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-draft", "delta": draft_8192})
        renderer.handle_event({"type": "TEXT_MESSAGE_END", "messageId": "m-draft"})
        renderer.handle_event({"type": "TEXT_MESSAGE_START", "messageId": "m-authoritative"})
        renderer.handle_event({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m-authoritative", "delta": correction})
        renderer.handle_event({"type": "TEXT_MESSAGE_END", "messageId": "m-authoritative"})
        renderer.handle_event({"type": "RUN_FINISHED", "outcome": {"type": "success"}})

        final_edits = self.tg_srv.calls_for("editMessageText")[before_edits:]
        extra_sends = self.tg_srv.calls_for("sendMessage")[before_sends:]
        self.assertEqual(len(final_edits), 1)
        self.assertEqual(final_edits[0]["text"], correction)
        self.assertEqual(final_edits[0]["reply_markup"], {"inline_keyboard": []})
        self.assertEqual(extra_sends, [])

    def test_attachment_cancel_during_cursor_snapshot_aborts_before_post(self):
        self.mesh_srv.agent_details = [{"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": None}]
        doc_bytes = b"cancel-me-during-snapshot"
        self.tg_srv.files["fid-race"] = {"file_id": "fid-race", "file_path": "docs/race.txt", "file_size": len(doc_bytes)}
        self.tg_srv.file_bytes["docs/race.txt"] = doc_bytes

        bot = self._make_bot(attachment_timeout_s=5.0)
        fired = threading.Event()

        def cancel_on_snapshot() -> None:
            if not fired.is_set():
                fired.set()
                sends = self.tg_srv.calls_for("sendMessage")
                stop_cb = sends[-1]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
                bot.process_update({
                    "update_id": 99,
                    "callback_query": {
                        "id": "cb-stop-attach",
                        "message": {"message_id": 101, "chat": {"id": 1001}},
                        "data": stop_cb,
                    },
                })

        self.mesh_srv.messages_hook = cancel_on_snapshot
        bot.process_update({
            "update_id": 1,
            "message": {
                "message_id": 30,
                "chat": {"id": 1001},
                "document": {
                    "file_id": "fid-race",
                    "file_name": "race.txt",
                    "mime_type": "text/plain",
                    "file_size": len(doc_bytes),
                },
            },
        })
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertTrue(fired.is_set())
        # Attachment envelope must NEVER be posted and no bogus POST /cancel may be sent
        self.assertEqual(len(self.mesh_srv.envelopes_sent), 0)
        self.assertEqual(self.mesh_srv.cancel_calls, [])
        edits = self.tg_srv.calls_for("editMessageText")
        self.assertTrue(edits)
        self.assertIn("cancelled", edits[-1]["text"].lower())
        self.assertEqual(edits[-1]["reply_markup"], {"inline_keyboard": []})

    def test_63_char_agent_name_callback_data_within_telegram_64_byte_limit(self):
        long_a = "a" * 63
        long_b = "b" * 63
        self.mesh_srv.agent_details = [
            {"agent": long_a, "port_type": "headless", "cli": "claude", "provider": None},
            {"agent": long_b, "port_type": "openshell", "cli": "codex", "provider": None},
        ]
        self.mesh_srv.presence = {long_a: "idle", long_b: "working"}
        bot = self._make_bot()

        bot.process_update({"update_id": 1, "message": {"message_id": 1, "chat": {"id": 1001}, "text": "/agents"}})
        sent = self.tg_srv.calls_for("sendMessage")[-1]
        buttons = [btn["callback_data"] for row in sent["reply_markup"]["inline_keyboard"] for btn in row]
        self.assertEqual(len(buttons), 2)
        for cb in buttons:
            self.assertLessEqual(len(cb.encode("utf-8")), 64, cb)

        bot.process_update({
            "update_id": 2,
            "callback_query": {
                "id": "cb-long",
                "message": {"message_id": 101, "chat": {"id": 1001}},
                "data": buttons[0],
            },
        })
        self.assertEqual(self.tg_srv.calls_for("answerCallbackQuery")[-1]["text"], f"Active agent: {long_a}")

        bot.process_update({"update_id": 3, "message": {"message_id": 2, "chat": {"id": 1001}, "text": "ping long"}})
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertEqual(self.mesh_srv.agui_requests[-1][0], long_a)

    def test_stale_cached_agent_reconciled_after_agent_replacement(self):
        bot = self._make_bot()

        # 1. Select analyst while both analyst & sandbox exist
        bot.process_update({"update_id": 1, "message": {"message_id": 1, "chat": {"id": 1001}, "text": "/agents"}})
        buttons = [
            btn["callback_data"]
            for row in self.tg_srv.calls_for("sendMessage")[-1]["reply_markup"]["inline_keyboard"]
            for btn in row
        ]
        bot.process_update({
            "update_id": 2,
            "callback_query": {
                "id": "cb-analyst",
                "message": {"message_id": 101, "chat": {"id": 1001}},
                "data": buttons[0],
            },
        })
        self.assertEqual(self.tg_srv.calls_for("answerCallbackQuery")[-1]["text"], "Active agent: analyst")

        # 2. Retire analyst so sandbox is now the sole remaining headless/openshell agent
        self.mesh_srv.agent_details = [
            {"agent": "sandbox", "port_type": "openshell", "cli": "codex", "provider": None},
        ]
        bot.process_update({"update_id": 3, "message": {"message_id": 2, "chat": {"id": 1001}, "text": "/agents"}})
        self.assertIn("Auto-selected: sandbox", self.tg_srv.calls_for("sendMessage")[-1]["text"])

        # Subsequent message MUST route to sandbox, NOT stale analyst
        bot.process_update({"update_id": 4, "message": {"message_id": 3, "chat": {"id": 1001}, "text": "hello new sole"}})
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertEqual(self.mesh_srv.agui_requests[-1][0], "sandbox")

        # 3. Replace sandbox with two new agents (no /agents call first): message must NOT route to removed sandbox
        self.mesh_srv.agent_details = [
            {"agent": "new-a", "port_type": "headless", "cli": "claude", "provider": None},
            {"agent": "new-b", "port_type": "openshell", "cli": "codex", "provider": None},
        ]
        before_agui = len(self.mesh_srv.agui_requests)
        bot.process_update({"update_id": 5, "message": {"message_id": 4, "chat": {"id": 1001}, "text": "stale check"}})
        self.assertTrue(bot.wait_idle(timeout=3.0))
        self.assertEqual(len(self.mesh_srv.agui_requests), before_agui)
        prompt_msg = self.tg_srv.calls_for("sendMessage")[-1]
        self.assertIn("select an active agent", prompt_msg["text"].lower())

    def test_cancel_non_blocking_on_connection_close_sse_and_header_wait(self):
        self.mesh_srv.agent_details = [{"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": None}]

        # (a) Connection: close chunked SSE stream going silent after RUN_STARTED
        idle_started = threading.Event()
        release_server = threading.Event()

        def idle_after_start(_agent: str, body: dict[str, Any], emit, _write_chunk) -> None:
            emit({"type": "RUN_STARTED", "threadId": body["threadId"], "runId": body["runId"], "protocolVersion": "1.0"})
            idle_started.set()
            # Sit completely silent (no keepalives) for up to 10s
            release_server.wait(timeout=10.0)

        self.mesh_srv.agui_connection_close = True
        self.mesh_srv.agui_handler = idle_after_start
        bot = self._make_bot(edit_interval_s=0.01)

        try:
            bot.process_update({"update_id": 1, "message": {"message_id": 1, "chat": {"id": 1001}, "text": "silent sse"}})
            self.assertTrue(idle_started.wait(timeout=3.0))
            # Give reader thread a beat to block in resp.readline() after RUN_STARTED
            time.sleep(0.05)

            stop_cb = self.tg_srv.calls_for("sendMessage")[0]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            t0 = time.monotonic()
            bot.process_update({
                "update_id": 2,
                "callback_query": {
                    "id": "cb-stop-close",
                    "message": {"message_id": 101, "chat": {"id": 1001}},
                    "data": stop_cb,
                },
            })
            stop_elapsed = time.monotonic() - t0
            self.assertLess(stop_elapsed, 0.5, f"Stop blocked poll thread for {stop_elapsed:.2f}s")
            self.assertTrue(bot.wait_idle(timeout=2.0), "worker thread did not wake on Connection: close cancel")

            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and not self.mesh_srv.cancel_calls:
                time.sleep(0.02)
            sid_a = self.mesh_srv.agui_stream_ids[0]
            self.assertIn(("analyst", sid_a), self.mesh_srv.cancel_calls)
            edits_a = self.tg_srv.calls_for("editMessageText")
            self.assertTrue(edits_a and "cancelled" in edits_a[-1]["text"].lower())
            self.assertEqual(edits_a[-1]["reply_markup"], {"inline_keyboard": []})

            # (b) Stop while open_agui_stream is still awaiting response headers
            headers_blocked = threading.Event()
            release_headers = threading.Event()

            def block_before_headers(_agent: str, _body: dict[str, Any]) -> None:
                headers_blocked.set()
                release_headers.wait(timeout=10.0)

            self.mesh_srv.agui_before_headers_hook = block_before_headers
            cancel_count_before = len(self.mesh_srv.cancel_calls)

            bot.process_update({"update_id": 3, "message": {"message_id": 2, "chat": {"id": 1001}, "text": "slow headers"}})
            self.assertTrue(headers_blocked.wait(timeout=3.0))
            time.sleep(0.05)

            stop_cb_b = self.tg_srv.calls_for("sendMessage")[-1]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            t1 = time.monotonic()
            bot.process_update({
                "update_id": 4,
                "callback_query": {
                    "id": "cb-stop-hdr",
                    "message": {"message_id": 102, "chat": {"id": 1001}},
                    "data": stop_cb_b,
                },
            })
            hdr_stop_elapsed = time.monotonic() - t1
            self.assertLess(hdr_stop_elapsed, 0.5, f"Stop blocked poll thread during header wait ({hdr_stop_elapsed:.2f}s)")
            self.assertTrue(bot.wait_idle(timeout=2.0), "worker thread did not wake during header wait")
            # No bogus POST /cancel with client runId before headers arrived
            time.sleep(0.05)
            self.assertEqual(len(self.mesh_srv.cancel_calls), cancel_count_before)
            edits_b = self.tg_srv.calls_for("editMessageText")
            self.assertIn("cancelled", edits_b[-1]["text"].lower())
            self.assertEqual(edits_b[-1]["reply_markup"], {"inline_keyboard": []})
        finally:
            release_server.set()
            if "release_headers" in locals():
                release_headers.set()

    def test_slow_roster_lookup_on_chat_b_does_not_block_cancel_on_chat_a(self):
        self.mesh_srv.agent_details = [{"agent": "analyst", "port_type": "headless", "cli": "claude", "provider": None}]
        chat_a_started = threading.Event()
        release_chat_a = threading.Event()
        roster_blocked = threading.Event()
        release_roster = threading.Event()

        def slow_stream(_agent: str, body: dict[str, Any], emit, _write_chunk) -> None:
            emit({"type": "RUN_STARTED", "threadId": body["threadId"], "runId": body["runId"], "protocolVersion": "1.0"})
            chat_a_started.set()
            release_chat_a.wait(timeout=10.0)

        self.mesh_srv.agui_handler = slow_stream
        bot = self._make_bot(edit_interval_s=0.01)

        try:
            # Start chat A (1001) streaming run
            bot.process_update({"update_id": 1, "message": {"message_id": 1, "chat": {"id": 1001}, "text": "hold open"}})
            self.assertTrue(chat_a_started.wait(timeout=3.0))

            # Now stall GET /agents for chat B's roster lookup
            def slow_roster() -> None:
                roster_blocked.set()
                release_roster.wait(timeout=10.0)

            self.mesh_srv.agents_hook = slow_roster

            # Deliver chat B message followed by chat A /cancel in the SAME poll batch
            with self.tg_srv.lock:
                self.tg_srv.updates = [
                    {"update_id": 2, "message": {"message_id": 2, "chat": {"id": 2002}, "text": "slow roster msg"}},
                    {"update_id": 3, "message": {"message_id": 3, "chat": {"id": 1001}, "text": "/cancel"}},
                ]

            t0 = time.monotonic()
            processed = bot.poll_once(timeout=0)
            elapsed = time.monotonic() - t0
            self.assertEqual(processed, 2)
            self.assertLess(elapsed, 0.5, f"poll_once was blocked by chat B roster lookup ({elapsed:.2f}s)")
            self.assertTrue(roster_blocked.wait(timeout=2.0))

            # Chat A cancelled immediately while chat B's GET /agents is STILL stalled!
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and not self.mesh_srv.cancel_calls:
                time.sleep(0.02)
            self.assertIn(("analyst", self.mesh_srv.agui_stream_ids[0]), self.mesh_srv.cancel_calls)
            self.assertFalse(release_roster.is_set())

            # Cancel chat B while its roster lookup is in flight; once unblocked it must NOT open AG-UI
            before_agui = len(self.mesh_srv.agui_requests)
            bot.process_update({"update_id": 4, "message": {"message_id": 4, "chat": {"id": 2002}, "text": "/cancel"}})
            release_roster.set()
            release_chat_a.set()
            self.assertTrue(bot.wait_idle(timeout=3.0))
            self.assertEqual(len(self.mesh_srv.agui_requests), before_agui)
        finally:
            release_roster.set()
            release_chat_a.set()

    def test_concurrent_agent_switch_during_lookup_preserves_intended_agent_for_text_and_document(self):
        self.mesh_srv.agent_details = [
            {"agent": "alice", "port_type": "headless", "cli": "claude", "provider": None},
            {"agent": "bob", "port_type": "openshell", "cli": "codex", "provider": None},
        ]
        self.mesh_srv.presence = {"alice": "idle", "bob": "idle"}
        doc_bytes = b"intended-for-alice"
        self.tg_srv.files["fid-switch"] = {
            "file_id": "fid-switch",
            "file_path": "docs/switch.txt",
            "file_size": len(doc_bytes),
        }
        self.tg_srv.file_bytes["docs/switch.txt"] = doc_bytes

        def instant_attach_reply(agent: str, _env: dict[str, Any], stream_id: str) -> None:
            self.mesh_srv.push_api_message(source=agent, in_reply_to=stream_id, text=f"Doc handled by {agent}")

        self.mesh_srv.envelope_hook = instant_attach_reply
        bot = self._make_bot(attachment_timeout_s=5.0)

        # Fetch /agents buttons for alice (0) and bob (1)
        bot.process_update({"update_id": 1, "message": {"message_id": 1, "chat": {"id": 1001}, "text": "/agents"}})
        buttons = [
            btn["callback_data"]
            for row in self.tg_srv.calls_for("sendMessage")[-1]["reply_markup"]["inline_keyboard"]
            for btn in row
        ]
        alice_cb, bob_cb = buttons[0], buttons[1]

        def select(cb_data: str, uid: int) -> None:
            bot.process_update({
                "update_id": uid,
                "callback_query": {
                    "id": f"cb-{uid}",
                    "message": {"message_id": 101, "chat": {"id": 1001}},
                    "data": cb_data,
                },
            })

        # --- (a) Text turn: submitted with alice active; user switches to bob mid-lookup ---
        select(alice_cb, 2)
        paused_text = threading.Event()
        release_text = threading.Event()
        pause_once = [True]

        def pause_first_lookup() -> None:
            if pause_once[0]:
                pause_once[0] = False
                paused_text.set()
                release_text.wait(timeout=5.0)

        self.mesh_srv.agents_hook = pause_first_lookup
        try:
            bot.process_update({"update_id": 3, "message": {"message_id": 3, "chat": {"id": 1001}, "text": "for alice"}})
            self.assertTrue(paused_text.wait(timeout=3.0))
            # Switch active selection from alice -> bob while text turn's lookup is paused
            select(bob_cb, 4)
            self.assertEqual(self.tg_srv.calls_for("answerCallbackQuery")[-1]["text"], "Active agent: bob")
            release_text.set()
            self.assertTrue(bot.wait_idle(timeout=5.0))
        finally:
            release_text.set()
            self.mesh_srv.agents_hook = None

        # Earlier text turn routed to alice; next text turn routes to bob (selection preserved)
        self.assertEqual(self.mesh_srv.agui_requests[-1][0], "alice")
        bot.process_update({"update_id": 5, "message": {"message_id": 5, "chat": {"id": 1001}, "text": "now for bob"}})
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertEqual(self.mesh_srv.agui_requests[-1][0], "bob")

        # --- (b) Document turn: submitted with alice active; user switches to bob mid-lookup ---
        select(alice_cb, 6)
        paused_doc = threading.Event()
        release_doc = threading.Event()
        pause_doc_once = [True]

        def pause_doc_lookup() -> None:
            if pause_doc_once[0]:
                pause_doc_once[0] = False
                paused_doc.set()
                release_doc.wait(timeout=5.0)

        self.mesh_srv.agents_hook = pause_doc_lookup
        try:
            bot.process_update({
                "update_id": 7,
                "message": {
                    "message_id": 7,
                    "chat": {"id": 1001},
                    "document": {
                        "file_id": "fid-switch",
                        "file_name": "switch.txt",
                        "mime_type": "text/plain",
                        "file_size": len(doc_bytes),
                    },
                },
            })
            self.assertTrue(paused_doc.wait(timeout=3.0))
            select(bob_cb, 8)
            self.assertEqual(self.tg_srv.calls_for("answerCallbackQuery")[-1]["text"], "Active agent: bob")
            release_doc.set()
            self.assertTrue(bot.wait_idle(timeout=5.0))
        finally:
            release_doc.set()
            self.mesh_srv.agents_hook = None

        # Earlier document turn routed to alice; active selection stays bob
        self.assertEqual(self.mesh_srv.envelopes_sent[-1][0], "alice")
        bot.process_update({"update_id": 9, "message": {"message_id": 9, "chat": {"id": 1001}, "text": "after doc for bob"}})
        self.assertTrue(bot.wait_idle(timeout=5.0))
        self.assertEqual(self.mesh_srv.agui_requests[-1][0], "bob")

    def test_changing_roster_cas_preserves_newer_selection_for_none_and_retired_text_and_document(self):
        doc_bytes = b"changing-roster-doc"
        self.tg_srv.files["fid-cas"] = {
            "file_id": "fid-cas",
            "file_path": "docs/cas.txt",
            "file_size": len(doc_bytes),
        }
        self.tg_srv.file_bytes["docs/cas.txt"] = doc_bytes

        def instant_attach_reply(agent: str, _env: dict[str, Any], stream_id: str) -> None:
            self.mesh_srv.push_api_message(source=agent, in_reply_to=stream_id, text=f"Doc by {agent}")

        self.mesh_srv.envelope_hook = instant_attach_reply
        uid_box = [100]

        def next_uid() -> int:
            uid_box[0] += 1
            return uid_box[0]

        def run_case(*, initial_retired: bool, is_document: bool) -> None:
            bot = self._make_bot(attachment_timeout_s=5.0)
            self.mesh_srv.agent_details = [
                {"agent": "alice", "port_type": "headless", "cli": "claude", "provider": None},
                {"agent": "bob", "port_type": "openshell", "cli": "codex", "provider": None},
            ]
            self.mesh_srv.presence = {"alice": "idle", "bob": "idle", "shell": "idle"}

            if initial_retired:
                # Select alice first, then retire alice leaving bob as the sole agent
                bot.process_update({"update_id": next_uid(), "message": {"message_id": next_uid(), "chat": {"id": 1001}, "text": "/agents"}})
                alice_cb = self.tg_srv.calls_for("sendMessage")[-1]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
                bot.process_update({
                    "update_id": next_uid(),
                    "callback_query": {
                        "id": f"cb-alice-{next_uid()}",
                        "message": {"message_id": 101, "chat": {"id": 1001}},
                        "data": alice_cb,
                    },
                })
                self.assertEqual(self.tg_srv.calls_for("answerCallbackQuery")[-1]["text"], "Active agent: alice")

            # Sole agent bob when the turn begins its roster lookup
            self.mesh_srv.agent_details = [
                {"agent": "bob", "port_type": "openshell", "cli": "codex", "provider": None},
            ]

            paused = threading.Event()
            release = threading.Event()
            pause_once = [True]

            def pause_on_bob_status(agent: str) -> None:
                if agent == "bob" and pause_once[0]:
                    pause_once[0] = False
                    paused.set()
                    release.wait(timeout=5.0)

            self.mesh_srv.agent_status_hook = pause_on_bob_status
            try:
                if is_document:
                    bot.process_update({
                        "update_id": next_uid(),
                        "message": {
                            "message_id": next_uid(),
                            "chat": {"id": 1001},
                            "document": {
                                "file_id": "fid-cas",
                                "file_name": "cas.txt",
                                "mime_type": "text/plain",
                                "file_size": len(doc_bytes),
                            },
                        },
                    })
                else:
                    bot.process_update({
                        "update_id": next_uid(),
                        "message": {"message_id": next_uid(), "chat": {"id": 1001}, "text": "older turn"},
                    })
                self.assertTrue(paused.wait(timeout=3.0))

                # Meanwhile, `shell` is enrolled and selected via /agents + inline callback!
                self.mesh_srv.agent_details = [
                    {"agent": "bob", "port_type": "openshell", "cli": "codex", "provider": None},
                    {"agent": "shell", "port_type": "openshell", "cli": "claude", "provider": None},
                ]
                bot.process_update({"update_id": next_uid(), "message": {"message_id": next_uid(), "chat": {"id": 1001}, "text": "/agents"}})
                buttons = [
                    btn["callback_data"]
                    for row in self.tg_srv.calls_for("sendMessage")[-1]["reply_markup"]["inline_keyboard"]
                    for btn in row
                ]
                shell_cb = buttons[1]
                bot.process_update({
                    "update_id": next_uid(),
                    "callback_query": {
                        "id": f"cb-shell-{next_uid()}",
                        "message": {"message_id": 102, "chat": {"id": 1001}},
                        "data": shell_cb,
                    },
                })
                self.assertEqual(self.tg_srv.calls_for("answerCallbackQuery")[-1]["text"], "Active agent: shell")

                release.set()
                self.assertTrue(bot.wait_idle(timeout=5.0))
            finally:
                release.set()
                self.mesh_srv.agent_status_hook = None

            # Older worker resolved against its sole-bob snapshot, but MUST NOT overwrite newer `shell` selection
            if is_document:
                self.assertEqual(self.mesh_srv.envelopes_sent[-1][0], "bob")
            else:
                self.assertEqual(self.mesh_srv.agui_requests[-1][0], "bob")

            # Next message MUST route to `shell`!
            bot.process_update({
                "update_id": next_uid(),
                "message": {"message_id": next_uid(), "chat": {"id": 1001}, "text": "must reach shell"},
            })
            self.assertTrue(bot.wait_idle(timeout=5.0))
            self.assertEqual(
                self.mesh_srv.agui_requests[-1][0],
                "shell",
                f"failed for initial_retired={initial_retired}, is_document={is_document}",
            )

        for initial_retired in (False, True):
            for is_document in (False, True):
                run_case(initial_retired=initial_retired, is_document=is_document)


if __name__ == "__main__":
    unittest.main()
