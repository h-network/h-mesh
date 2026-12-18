import asyncio
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import parse
from core.keys import prefix, validate_segment
from lib.coop_tokens import grant
from lib.run_control import CANCEL_TTL_SECONDS, cancel_key
from modules.api import agui
from modules.api import server as server_module
from modules.api.server import ApiSettings, create_app
from tests.test_api import FakeRedis, request

POD, TENANT, TOKEN = "test", "office", "secret"


class AgUiFakeRedis(FakeRedis):
    """FakeRedis extended with TTL tracking and XREVRANGE for AG-UI SSE tests."""

    def __init__(self):
        super().__init__()
        self.ttls: dict[str, int] = {}

    def set(self, key, value, ex=None):
        super().set(key, value, ex=ex)
        if ex is not None:
            self.ttls[key] = int(ex)
        return True

    def exists(self, key):
        return 1 if key in self.kv else 0

    def ttl(self, key):
        if key not in self.kv:
            return -2
        return self.ttls.get(key, -1)

    def xrevrange(self, key, max="+", min="-", count=None):
        entries = list(reversed(self.streams.get(key, [])))
        return entries[:count] if count is not None else entries


def parse_agui_sse(raw_text: str) -> list[dict]:
    """Decode AG-UI 1.0 ``data: <json>\\n\\n`` frames from an SSE transcript."""
    events: list[dict] = []
    for block in raw_text.split("\n\n"):
        if not block.strip():
            continue
        lines = [line for line in block.splitlines() if line and not line.startswith(":")]
        if not lines:
            continue
        data_lines = []
        for line in lines:
            if line.startswith("data: "):
                data_lines.append(line[6:])
            else:
                raise AssertionError(f"unexpected non-data SSE line in AG-UI stream: {line!r}")
        events.append(json.loads("\n".join(data_lines)))
    return events


def run_agui_post(
    app,
    path: str,
    body: dict,
    *,
    token: str = TOKEN,
    background=None,
    disconnect_after_chunks: int | None = None,
    timeout: float = 3.0,
) -> tuple[int, dict[str, str], str]:
    """Execute POST /agents/{agent}/ag-ui over ASGI with optional concurrent producer."""
    encoded = json.dumps(body).encode("utf-8")
    sent_request = False
    disconnect_event = asyncio.Event()
    status_code = 0
    resp_headers: dict[str, str] = {}
    chunks: list[bytes] = []
    chunk_count = 0

    async def receive():
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": encoded, "more_body": False}
        await disconnect_event.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        nonlocal status_code, chunk_count
        if message["type"] == "http.response.start":
            status_code = message["status"]
            for k, v in message.get("headers", []):
                resp_headers[k.decode("latin-1").lower()] = v.decode("latin-1")
        elif message["type"] == "http.response.body":
            data = message.get("body", b"")
            if data:
                chunks.append(data)
                chunk_count += 1
                if disconnect_after_chunks is not None and chunk_count >= disconnect_after_chunks:
                    disconnect_event.set()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("ascii"),
        "query_string": b"",
        "headers": [
            (b"content-type", b"application/json"),
            (b"accept", b"text/event-stream"),
            (b"authorization", f"Bearer {token}".encode("ascii")),
        ],
        "client": ("127.0.0.1", 1234),
        "server": ("127.0.0.1", 8080),
        "root_path": "",
    }

    async def driver():
        app_task = asyncio.create_task(app(scope, receive, send))
        bg_task = asyncio.create_task(background()) if background is not None else None
        try:
            await asyncio.wait_for(app_task, timeout=timeout)
        finally:
            if bg_task is not None and not bg_task.done():
                bg_task.cancel()
                try:
                    await bg_task
                except asyncio.CancelledError:
                    pass

    with patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.005):
        asyncio.run(driver())
    return status_code, resp_headers, b"".join(chunks).decode("utf-8")


class AgUiContextAndInputTests(unittest.TestCase):
    def test_agui_thread_context_is_deterministic_valid_segment_and_c_prefixed(self):
        samples = [
            "550e8400-e29b-41d4-a716-446655440000",
            "Thread With Spaces & Dots.v1",
            "日本語スレッド-🚀",
            "all",
            "42",
        ]
        seen = set()
        for tid in samples:
            ctx = agui.agui_thread_context(tid)
            self.assertEqual(ctx, agui.agui_thread_context(tid))
            self.assertTrue(ctx.startswith("agui-"))
            self.assertEqual(len(ctx), 29)
            validate_segment(ctx)
            validate_segment(f"c{ctx}")
            seen.add(ctx)
        self.assertEqual(len(seen), len(samples))

        for bad in ("", "   ", None, 123, "bad\ud800surrogate"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    agui.agui_thread_context(bad)  # type: ignore[arg-type]

    def test_parse_run_agent_input_accepts_string_content_and_multimodal_text_parts(self):
        parsed = agui.parse_run_agent_input(
            {
                "threadId": "thread-1",
                "runId": "run-1",
                "protocolVersion": "1.0",
                "parentRunId": "run-0",
                "state": {"step": 1},
                "tools": [{"name": "search"}],
                "context": [{"description": "cwd", "value": "/work"}],
                "forwardedProps": {"ui": "openbot"},
                "resume": None,
                "messages": [
                    {"id": "m1", "role": "user", "content": "older question"},
                    {"id": "m2", "role": "assistant", "content": "older answer"},
                    {"id": "m3", "role": "user", "content": "latest question"},
                    {"id": "m4", "role": "system", "content": "ignored system"},
                ],
            }
        )
        self.assertEqual(parsed.thread_id, "thread-1")
        self.assertEqual(parsed.run_id, "run-1")
        self.assertEqual(parsed.prompt, "latest question")
        self.assertEqual(parsed.context, agui.agui_thread_context("thread-1"))
        self.assertEqual(parsed.protocol_version, "1.0")

        mm = agui.parse_run_agent_input(
            {
                "threadId": "thread-2",
                "runId": "run-2",
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {"type": "image", "url": "https://example.invalid/a.png"},
                            {"type": "text", "text": "line one"},
                            {"type": "text", "text": "line two"},
                        ],
                    }
                ],
            }
        )
        self.assertEqual(mm.prompt, "line one\nline two")

    def test_parse_run_agent_input_rejects_invalid_payloads_without_echoing_secrets(self):
        secret = "sk-super-secret-value-999"
        bad_payloads = [
            "not-an-object",
            [],
            {},
            {"runId": "r1", "messages": [{"role": "user", "content": "hi"}]},
            {"threadId": "   ", "runId": "r1", "messages": [{"role": "user", "content": "hi"}]},
            {"threadId": "t1", "runId": "", "messages": [{"role": "user", "content": "hi"}]},
            {"threadId": "t1", "runId": "r1", "messages": []},
            {"threadId": "t1", "runId": "r1", "messages": ["not-a-dict"]},
            {"threadId": "t1", "runId": "r1", "messages": [{"role": "assistant", "content": "only bot"}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"role": "user", "content": "   "}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"role": "user", "content": [{"type": "image"}]}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"role": "user", "content": f"{secret}\ud800"}]},
            {"threadId": f"{secret}\ud800", "runId": "r1", "messages": [{"role": "user", "content": "hi"}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"role": "user", "content": "x" * (agui.MAX_PROMPT_BYTES + 1)}]},
        ]
        for payload in bad_payloads:
            with self.subTest(payload_type=type(payload).__name__):
                with self.assertRaises(agui.AgUiInputError) as ctx:
                    agui.parse_run_agent_input(payload)
                self.assertNotIn(secret, str(ctx.exception))


class AgUiTranslatorTests(unittest.TestCase):
    def test_streaming_deltas_translate_to_valid_agui_sequence(self):
        tr = agui.AgUiEventTranslator("thr-1", "run-1", "bob")
        emitted = []
        emitted.extend(tr.start_events())
        for ev in (
            {"type": "run.started", "run_id": "backend-1"},
            {"type": "assistant.delta", "text": "Hel"},
            {"type": "assistant.delta", "text": ""},
            {"type": "assistant.delta", "text": "lo"},
            {"type": "run.completed", "status": "completed"},
        ):
            emitted.extend(tr.translate(ev))

        self.assertTrue(tr.finished)
        self.assertEqual(
            [e["type"] for e in emitted],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(
            emitted[0],
            {"type": "RUN_STARTED", "threadId": "thr-1", "runId": "run-1", "protocolVersion": "1.0"},
        )
        msg_id = emitted[1]["messageId"]
        self.assertEqual(emitted[1], {"type": "TEXT_MESSAGE_START", "messageId": msg_id, "role": "assistant", "name": "bob"})
        self.assertEqual(emitted[2], {"type": "TEXT_MESSAGE_CONTENT", "messageId": msg_id, "delta": "Hel"})
        self.assertEqual(emitted[3], {"type": "TEXT_MESSAGE_CONTENT", "messageId": msg_id, "delta": "lo"})
        self.assertEqual(emitted[4], {"type": "TEXT_MESSAGE_END", "messageId": msg_id})
        self.assertEqual(
            emitted[5],
            {"type": "RUN_FINISHED", "threadId": "thr-1", "runId": "run-1", "outcome": {"type": "success"}},
        )

    def test_whole_message_only_and_response_fallback_emit_text_frames(self):
        tr1 = agui.AgUiEventTranslator("t1", "r1", "bob")
        ev1 = tr1.translate({"type": "assistant.message", "text": "All at once"})
        ev1.extend(tr1.translate({"type": "run.completed"}))
        self.assertEqual(
            [e["type"] for e in ev1],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(ev1[2]["delta"], "All at once")

        tr2 = agui.AgUiEventTranslator("t2", "r2", "bob")
        ev2 = tr2.translate({"type": "run.completed", "response": "Fallback response"})
        self.assertEqual(
            [e["type"] for e in ev2],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(ev2[2]["delta"], "Fallback response")

    def test_delta_plus_repeating_assistant_message_deduplicates_and_preserves_post_tool_text(self):
        # Exact repeat after deltas closes message without duplicating content.
        tr = agui.AgUiEventTranslator("t1", "r1", "bob")
        out = []
        for ev in (
            {"type": "assistant.delta", "text": "Hi "},
            {"type": "assistant.delta", "text": "there"},
            {"type": "assistant.message", "text": "Hi there"},
            {"type": "run.completed"},
        ):
            out.extend(tr.translate(ev))
        deltas = [e["delta"] for e in out if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual("".join(deltas), "Hi there")

        # Extended assistant.message appends only the unseen suffix.
        tr2 = agui.AgUiEventTranslator("t2", "r2", "bob")
        out2 = []
        for ev in (
            {"type": "assistant.delta", "text": "Hi "},
            {"type": "assistant.message", "text": "Hi there!"},
            {"type": "run.completed"},
        ):
            out2.extend(tr2.translate(ev))
        deltas2 = [e["delta"] for e in out2 if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual(deltas2, ["Hi ", "there!"])

        # Identical short message after a tool call is NOT falsely dropped.
        tr3 = agui.AgUiEventTranslator("t3", "r3", "bob")
        out3 = []
        for ev in (
            {"type": "assistant.delta", "text": "OK"},
            {"type": "tool.started", "call_id": "c1", "tool": "bash"},
            {"type": "tool.completed", "call_id": "c1"},
            {"type": "assistant.message", "text": "OK"},
            {"type": "run.completed"},
        ):
            out3.extend(tr3.translate(ev))
        content_events = [e for e in out3 if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual([e["delta"] for e in content_events], ["OK", "OK"])
        self.assertNotEqual(content_events[0]["messageId"], content_events[1]["messageId"])

    def test_tool_call_lifecycle_and_auto_close_before_terminal(self):
        tr = agui.AgUiEventTranslator("t1", "r1", "bob")
        out = []
        for ev in (
            {"type": "assistant.delta", "text": "Checking..."},
            {"type": "tool.started", "call_id": "c1", "tool": "read_file"},
            {"type": "tool.completed", "call_id": "orphan"},
            {"type": "tool.completed", "call_id": "c1"},
            {"type": "tool.started", "call_id": "c2", "tool": "grep"},
            {"type": "run.completed"},
        ):
            out.extend(tr.translate(ev))

        self.assertEqual(
            [e["type"] for e in out],
            [
                "RUN_STARTED",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "TOOL_CALL_START",
                "TOOL_CALL_END",
                "TOOL_CALL_START",
                "TOOL_CALL_END",
                "RUN_FINISHED",
            ],
        )
        first_msg_id = out[1]["messageId"]
        self.assertEqual(out[4]["toolCallId"], "c1")
        self.assertEqual(out[4]["toolCallName"], "read_file")
        self.assertEqual(out[4]["parentMessageId"], first_msg_id)
        self.assertEqual(out[5], {"type": "TOOL_CALL_END", "toolCallId": "c1"})
        self.assertEqual(out[6]["toolCallId"], "c2")
        self.assertEqual(out[7], {"type": "TOOL_CALL_END", "toolCallId": "c2"})

    def test_cancelled_failed_and_hostile_events(self):
        tr_cancel = agui.AgUiEventTranslator("t1", "r1", "bob")
        out_c = []
        out_c.extend(tr_cancel.translate({"type": "assistant.delta", "text": "partial"}))
        out_c.extend(tr_cancel.translate({"type": "tool.started", "call_id": "c1", "tool": "bash"}))
        out_c.extend(tr_cancel.translate({"type": "run.cancelled"}))
        out_c.extend(tr_cancel.translate({"type": "assistant.delta", "text": "ignored after terminal"}))
        self.assertEqual(
            [e["type"] for e in out_c],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "TOOL_CALL_START", "TOOL_CALL_END", "RUN_FINISHED"],
        )
        self.assertEqual(out_c[-1]["outcome"], {"type": "cancelled"})

        tr_fail = agui.AgUiEventTranslator("t2", "r2", "bob")
        out_f = []
        out_f.extend(tr_fail.translate("not-a-dict"))
        out_f.extend(tr_fail.translate({"type": 123}))
        out_f.extend(tr_fail.translate({"type": "unknown.kind", "foo": "bar"}))
        out_f.extend(tr_fail.translate({"type": "assistant.delta", "text": "oops"}))
        out_f.extend(tr_fail.translate({"type": "run.failed", "error": {"code": "rate\nlimit", "message": "bad\x00gateway"}}))
        self.assertEqual(
            [e["type"] for e in out_f],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_ERROR"],
        )
        self.assertEqual(out_f[-1]["type"], "RUN_ERROR")
        self.assertNotIn("\n", out_f[-1]["code"])
        self.assertNotIn("\x00", out_f[-1]["message"])


class AgUiEndpointTests(unittest.TestCase):
    def setUp(self):
        self.redis = AgUiFakeRedis()
        self.redis.registry.update({"bob": "headless", "alice": "tmux", "shell": "openshell", "coop-a": "api"})
        self.app = create_app(
            settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN),
            redis_client=self.redis,
        )
        self.egress_key = prefix(POD, TENANT, "api", "egress")
        self.runs_key = prefix(POD, TENANT, agent="bob", resource="runs.stream")

    def _valid_body(self, **overrides):
        body = {
            "threadId": "thread-abc",
            "runId": "run-xyz",
            "messages": [{"id": "m1", "role": "user", "content": "hello bob"}],
        }
        body.update(overrides)
        return body

    def test_auth_coop_and_agent_eligibility_gates_queue_nothing(self):
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", body=self._valid_body())[0], 401)
        _, coop = grant(self.redis, POD, TENANT, "coop-a")
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", token=coop, body=self._valid_body())[0], 403)
        self.assertEqual(request(self.app, "POST", "/agents/nobody/ag-ui", token=TOKEN, body=self._valid_body())[0], 404)
        self.assertEqual(request(self.app, "POST", "/agents/BAD_NAME/ag-ui", token=TOKEN, body=self._valid_body())[0], 404)
        for non_headless in ("alice", "shell", "api"):
            with self.subTest(agent=non_headless):
                self.assertEqual(
                    request(self.app, "POST", f"/agents/{non_headless}/ag-ui", token=TOKEN, body=self._valid_body())[0],
                    400,
                )
        # Invalid JSON and invalid RunAgentInput payloads all return 400 and queue nothing.
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", token=TOKEN, raw=b"{bad json")[0], 400)
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", token=TOKEN, body={"threadId": "t1", "runId": "r1", "messages": []})[0], 400)
        self.assertEqual(
            request(self.app, "POST", "/agents/bob/ag-ui", token=TOKEN, raw=b'{"threadId":"t1","runId":"r1","messages":[{"role":"user","content":"\\ud800"}]}')[0],
            400,
        )
        self.assertEqual(self.redis.lists.get(self.egress_key, []), [])

    def test_openapi_and_restdoc_document_agui_route(self):
        code, spec = request(self.app, "GET", "/openapi.json", token=TOKEN)
        self.assertEqual(code, 200)
        op = spec["paths"]["/agents/{agent}/ag-ui"]["post"]
        self.assertEqual(
            op["requestBody"]["content"]["application/json"]["schema"],
            {"$ref": "#/components/schemas/RunAgentInput"},
        )
        self.assertIn("text/event-stream", op["responses"]["200"]["content"])
        self.assertIn("RunAgentInput", spec["components"]["schemas"])

        html = server_module._render_restdoc_html(self.app)
        self.assertIn("/agents/{agent}/ag-ui", html)

    def test_end_to_end_streaming_race_free_context_isolation_and_sse_framing(self):
        # Pre-seed a historical event before the POST: must NOT be replayed.
        self.redis.xadd(
            self.runs_key,
            {"event": json.dumps({"stream_id": "0" * 32, "type": "assistant.delta", "text": "STALE"})},
        )
        captured: dict[str, str] = {}

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            env = parse(self.redis.lists[self.egress_key][0])
            sid = env["stream_id"]
            captured["stream_id"] = sid
            captured["context"] = env["payload"]["context"]
            captured["text"] = env["payload"]["text"]

            # Interleave corrupt entries and another run's events alongside this run.
            self.redis.xadd(self.runs_key, {"event": b"\xff\xfe"})
            self.redis.xadd(self.runs_key, {"event": "[1]"})
            self.redis.xadd(self.runs_key, {"event": json.dumps({"stream_id": "f" * 32, "type": "assistant.delta", "text": "OTHER"})})
            for ev in (
                {"stream_id": sid, "type": "run.started", "run_id": "be-1", "sequence": 1},
                {"stream_id": sid, "type": "assistant.delta", "text": "Hello ", "sequence": 2},
                {"stream_id": sid, "type": "assistant.delta", "text": "world", "sequence": 3},
                {"stream_id": sid, "type": "assistant.message", "text": "Hello world", "sequence": 4},
                {"stream_id": sid, "type": "tool.started", "call_id": "c1", "tool": "ls", "sequence": 5},
                {"stream_id": sid, "type": "tool.completed", "call_id": "c1", "sequence": 6},
                {"stream_id": sid, "type": "assistant.delta", "text": "!", "sequence": 7},
                {"stream_id": sid, "type": "run.completed", "status": "completed", "sequence": 8},
            ):
                self.redis.xadd(self.runs_key, {"event": json.dumps(ev)})

        body = self._valid_body(
            threadId="openbot-thread-42",
            runId="run-99",
            messages=[
                {"role": "user", "content": [{"type": "text", "text": "hello"}, {"type": "text", "text": "bob"}]}
            ],
            forwardedProps={"source": "copilotkit"},
        )
        code, headers, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", body, background=producer)

        self.assertEqual(code, 200)
        self.assertTrue(headers.get("content-type", "").startswith("text/event-stream"))
        self.assertEqual(headers.get("cache-control"), "no-cache")
        self.assertEqual(headers.get("x-accel-buffering"), "no")
        self.assertEqual(captured["context"], agui.agui_thread_context("openbot-thread-42"))
        self.assertEqual(captured["text"], "hello\nbob")

        events = parse_agui_sse(raw_sse)
        self.assertEqual(
            [e["type"] for e in events],
            [
                "RUN_STARTED",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "TOOL_CALL_START",
                "TOOL_CALL_END",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "RUN_FINISHED",
            ],
        )
        self.assertEqual(events[0]["protocolVersion"], "1.0")
        self.assertEqual(events[0]["threadId"], "openbot-thread-42")
        self.assertEqual(events[0]["runId"], "run-99")
        self.assertEqual("".join(e["delta"] for e in events if e["type"] == "TEXT_MESSAGE_CONTENT"), "Hello world!")
        self.assertEqual(events[-1]["outcome"], {"type": "success"})
        # Clean completion must NOT write a cancel key.
        self.assertEqual(self.redis.exists(cancel_key(POD, TENANT, "bob", captured["stream_id"])), 0)

    def test_dead_letter_before_run_emits_run_error_and_closes(self):
        dead_key = prefix(POD, TENANT, "bob", "dead")

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            raw_env = self.redis.lists[self.egress_key].pop(0)
            self.redis.rpush(dead_key, raw_env)

        with patch.object(server_module, "AGUI_FAILURE_CHECK_INTERVAL_S", 0.01):
            code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer)

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual([e["type"] for e in events], ["RUN_STARTED", "RUN_ERROR"])
        self.assertEqual(events[-1]["code"], "delivery_failed")

    def test_dead_letter_after_run_failed_preserves_real_terminal_event(self):
        dead_key = prefix(POD, TENANT, "bob", "dead")

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            raw_env = self.redis.lists[self.egress_key].pop(0)
            sid = parse(raw_env)["stream_id"]
            # Mirrors headless/port.py: terminal event lands on runs.stream right before DeadLetter.
            self.redis.xadd(
                self.runs_key,
                {
                    "event": json.dumps(
                        {
                            "stream_id": sid,
                            "type": "run.failed",
                            "error": {"code": "provider_error", "message": "upstream 502"},
                        }
                    )
                },
            )
            self.redis.rpush(dead_key, raw_env)

        with patch.object(server_module, "AGUI_FAILURE_CHECK_INTERVAL_S", 0.01):
            code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer)

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual([e["type"] for e in events], ["RUN_STARTED", "RUN_ERROR"])
        self.assertEqual(events[-1]["code"], "provider_error")
        self.assertEqual(events[-1]["message"], "upstream 502")

    def test_external_run_cancelled_emits_run_finished_cancelled(self):
        captured: dict[str, str] = {}

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            captured["stream_id"] = sid
            self.redis.xadd(self.runs_key, {"event": json.dumps({"stream_id": sid, "type": "assistant.delta", "text": "half"})})
            self.redis.xadd(self.runs_key, {"event": json.dumps({"stream_id": sid, "type": "run.cancelled"})})

        code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer)
        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual(
            [e["type"] for e in events],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(events[-1]["outcome"], {"type": "cancelled"})
        self.assertEqual(self.redis.exists(cancel_key(POD, TENANT, "bob", captured["stream_id"])), 0)

    def test_timeout_writes_cancel_key_and_emits_run_timeout_error(self):
        with patch.object(server_module, "AGUI_RUN_TIMEOUT_S", 0.04):
            code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body())

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual([e["type"] for e in events], ["RUN_STARTED", "RUN_ERROR"])
        self.assertEqual(events[-1]["code"], "run_timeout")
        sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
        ckey = cancel_key(POD, TENANT, "bob", sid)
        self.assertEqual(self.redis.exists(ckey), 1)
        self.assertTrue(0 < self.redis.ttl(ckey) <= CANCEL_TTL_SECONDS)

    def test_client_disconnect_before_terminal_writes_ttl_bounded_cancel_key(self):
        captured: dict[str, str] = {}

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            captured["stream_id"] = sid
            self.redis.xadd(
                self.runs_key,
                {"event": json.dumps({"stream_id": sid, "type": "assistant.delta", "text": "in progress"})},
            )

        code, _, raw_sse = run_agui_post(
            self.app,
            "/agents/bob/ag-ui",
            self._valid_body(),
            background=producer,
            disconnect_after_chunks=2,
        )
        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual(events[0]["type"], "RUN_STARTED")
        ckey = cancel_key(POD, TENANT, "bob", captured["stream_id"])
        self.assertEqual(self.redis.exists(ckey), 1)
        self.assertTrue(0 < self.redis.ttl(ckey) <= CANCEL_TTL_SECONDS)

    def test_instant_run_completing_before_stream_starts_loses_no_events(self):
        # Pre-seed an earlier stream entry so initial_cursor is non-None.
        self.redis.xadd(
            self.runs_key,
            {"event": json.dumps({"stream_id": "1" * 32, "type": "assistant.delta", "text": "OLD"})},
        )
        orig_rpush = self.redis.rpush

        def instant_rpush(key, *values):
            result = orig_rpush(key, *values)
            if key == self.egress_key and values:
                sid = parse(values[0])["stream_id"]
                self.redis.xadd(self.runs_key, {"event": json.dumps({"stream_id": sid, "type": "run.started"})})
                self.redis.xadd(self.runs_key, {"event": json.dumps({"stream_id": sid, "type": "assistant.delta", "text": "instant"})})
                self.redis.xadd(self.runs_key, {"event": json.dumps({"stream_id": sid, "type": "run.completed"})})
            return result

        with patch.object(self.redis, "rpush", side_effect=instant_rpush):
            code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body())

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual(
            [e["type"] for e in events],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(events[2]["delta"], "instant")

    def test_other_run_chatter_does_not_starve_failure_detection(self):
        dead_key = prefix(POD, TENANT, "bob", "dead")

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            raw_env = self.redis.lists[self.egress_key].pop(0)
            self.redis.rpush(dead_key, raw_env)
            # Keep appending unrelated run entries so last_id keeps advancing.
            for idx in range(25):
                self.redis.xadd(
                    self.runs_key,
                    {"event": json.dumps({"stream_id": "e" * 32, "type": "assistant.delta", "text": f"chatter-{idx}"})},
                )
                await asyncio.sleep(0.002)

        with patch.object(server_module, "AGUI_FAILURE_CHECK_INTERVAL_S", 0.01):
            code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer)

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual([e["type"] for e in events], ["RUN_STARTED", "RUN_ERROR"])
        self.assertEqual(events[-1]["code"], "delivery_failed")


if __name__ == "__main__":
    unittest.main()
