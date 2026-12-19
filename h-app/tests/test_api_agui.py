import asyncio
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import parse
from core.keys import prefix, validate_segment
from lib.coop_tokens import grant
from lib.h_agent_contract import live_event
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
    reply_wait_s: float = 0.15,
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

    with (
        patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.005),
        patch.object(server_module, "AGUI_REPLY_WAIT_S", reply_wait_s),
    ):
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
                    {"id": "m0", "role": "system", "content": "system instructions"},
                    {"id": "m1", "role": "user", "content": "older question"},
                    {"id": "m2", "role": "assistant", "content": "older answer"},
                    {"id": "m3", "role": "developer", "content": "dev context"},
                    {"id": "m4", "role": "user", "content": "latest question"},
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
                        "id": "m1",
                        "role": "user",
                        "content": [
                            {"type": "binary", "mimeType": "image/png", "url": "https://example.invalid/a.png"},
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
            {"runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hi"}]},
            {"threadId": "   ", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hi"}]},
            {"threadId": "t1", "runId": "", "messages": [{"id": "m1", "role": "user", "content": "hi"}]},
            {"threadId": "t1", "runId": "r1", "messages": []},
            {"threadId": "t1", "runId": "r1", "messages": ["not-a-dict"]},
            # Missing required message id per AG-UI 1.0 schema.
            {"threadId": "t1", "runId": "r1", "messages": [{"role": "user", "content": "hi"}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "   ", "role": "user", "content": "hi"}]},
            # Invalid role per AG-UI 1.0 schema.
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "moderator", "content": "hi"}]},
            # Trailing non-user continuations must be rejected instead of replaying a stale earlier user turn.
            {
                "threadId": "t1",
                "runId": "r1",
                "messages": [
                    {"id": "m1", "role": "user", "content": "earlier prompt"},
                    {"id": "m2", "role": "assistant", "content": "calling tool"},
                    {"id": "m3", "role": "tool", "content": "tool output", "toolCallId": "tc-1"},
                ],
            },
            {
                "threadId": "t1",
                "runId": "r1",
                "messages": [
                    {"id": "m1", "role": "user", "content": "earlier prompt"},
                    {"id": "m2", "role": "assistant", "content": "already answered"},
                ],
            },
            {
                "threadId": "t1",
                "runId": "r1",
                "messages": [
                    {"id": "m1", "role": "user", "content": "earlier prompt"},
                    {"id": "m2", "role": "system", "content": "trailing system"},
                ],
            },
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "assistant", "content": "only bot"}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "   "}]},
            # Malformed content parts.
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": []}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": ["raw-str"]}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": [{"text": "no-type"}]}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": [{"type": "text", "text": 42}]}]},
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": [{"type": "binary"}]}]},
            # Lone UTF-8 surrogates across ANY request field (not only latest user text).
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": f"{secret}\ud800"}]},
            {"threadId": f"{secret}\ud800", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "hi"}]},
            {
                "threadId": "t1",
                "runId": "r1",
                "state": {"nested": [f"{secret}\ud800"]},
                "messages": [{"id": "m1", "role": "user", "content": "hi"}],
            },
            {
                "threadId": "t1",
                "runId": "r1",
                "forwardedProps": {f"{secret}\ud800": 1},
                "messages": [{"id": "m1", "role": "user", "content": "hi"}],
            },
            {
                "threadId": "t1",
                "runId": "r1",
                "messages": [
                    {"id": "m1", "role": "assistant", "content": f"{secret}\ud800"},
                    {"id": "m2", "role": "user", "content": "clean latest"},
                ],
            },
            {"threadId": "t1", "runId": "r1", "messages": [{"id": "m1", "role": "user", "content": "x" * (agui.MAX_PROMPT_BYTES + 1)}]},
        ]
        for idx, payload in enumerate(bad_payloads):
            with self.subTest(case=idx):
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
        # Whole-message-only truncated by live_event at 8192 -> complete_run appends missing tail seamlessly.
        full_long = ("A" * 8192) + ("B" * 1808)
        tr_long = agui.AgUiEventTranslator("t1", "r1", "bob")
        ev_long = []
        ev_long.extend(tr_long.translate({"type": "assistant.message", "text": full_long[:8192]}))
        ev_long.extend(tr_long.complete_run(final_reply=full_long))
        self.assertEqual(
            [e["type"] for e in ev_long],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(ev_long[2]["messageId"], ev_long[3]["messageId"])
        self.assertEqual(ev_long[2]["delta"] + ev_long[3]["delta"], full_long)

        # Terminal-only run (zero prior deltas/messages) reconciled from correlated final_reply.
        tr_term = agui.AgUiEventTranslator("t2", "r2", "bob")
        ev_term = tr_term.complete_run(final_reply="Authoritative reply")
        self.assertEqual(
            [e["type"] for e in ev_term],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(ev_term[2]["delta"], "Authoritative reply")

    def test_delta_plus_repeating_assistant_message_deduplicates_and_preserves_post_tool_text(self):
        # Exact repeat after deltas closes message without duplicating content.
        tr = agui.AgUiEventTranslator("t1", "r1", "bob")
        out = []
        for ev in (
            {"type": "assistant.delta", "text": "Hi "},
            {"type": "assistant.delta", "text": "there"},
            {"type": "assistant.message", "text": "Hi there"},
        ):
            out.extend(tr.translate(ev))
        out.extend(tr.complete_run(final_reply="Hi there"))
        deltas = [e["delta"] for e in out if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual("".join(deltas), "Hi there")

        # Streaming >8192 chars via deltas followed by live_event-truncated 8192-char assistant.message repeat.
        big = ("X" * 5000) + ("Y" * 5000)
        tr_big = agui.AgUiEventTranslator("tb", "rb", "bob")
        out_big = []
        out_big.extend(tr_big.translate({"type": "assistant.delta", "text": big[:5000]}))
        out_big.extend(tr_big.translate({"type": "assistant.delta", "text": big[5000:]}))
        out_big.extend(tr_big.translate({"type": "assistant.message", "text": big[:8192]}))
        out_big.extend(tr_big.complete_run(final_reply=big))
        self.assertEqual("".join(e["delta"] for e in out_big if e["type"] == "TEXT_MESSAGE_CONTENT"), big)
        self.assertEqual(len([e for e in out_big if e["type"] == "TEXT_MESSAGE_START"]), 1)

        # Extended assistant.message appends only the unseen suffix.
        tr2 = agui.AgUiEventTranslator("t2", "r2", "bob")
        out2 = []
        out2.extend(tr2.translate({"type": "assistant.delta", "text": "Hi "}))
        out2.extend(tr2.translate({"type": "assistant.message", "text": "Hi there!"}))
        out2.extend(tr2.complete_run(final_reply="Hi there!"))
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
        ):
            out3.extend(tr3.translate(ev))
        out3.extend(tr3.complete_run(final_reply="OK"))
        content_events = [e for e in out3 if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual([e["delta"] for e in content_events], ["OK", "OK"])
        self.assertNotEqual(content_events[0]["messageId"], content_events[1]["messageId"])

    def test_tool_call_lifecycle_and_auto_close_before_terminal(self):
        # Tool-first run: TOOL_CALL_START must omit optional parentMessageId (never invent msg-..-0),
        # and tool.completed must emit a schema-valid redacted TOOL_CALL_RESULT with role="tool".
        tr_first = agui.AgUiEventTranslator("t0", "r0", "bob")
        out0 = []
        out0.extend(tr_first.translate({"type": "tool.started", "call_id": "c0", "tool": "search"}))
        out0.extend(tr_first.translate({"type": "tool.completed", "call_id": "c0"}))
        out0.extend(tr_first.complete_run(final_reply="Found it"))
        tc_first = next(e for e in out0 if e["type"] == "TOOL_CALL_START")
        self.assertNotIn("parentMessageId", tc_first)
        self.assertEqual(tc_first, {"type": "TOOL_CALL_START", "toolCallId": "c0", "toolCallName": "search"})
        tc_res = next(e for e in out0 if e["type"] == "TOOL_CALL_RESULT")
        self.assertEqual(tc_res["toolCallId"], "c0")
        self.assertEqual(tc_res["role"], "tool")
        self.assertEqual(tc_res["content"], "completed")
        self.assertTrue(isinstance(tc_res["messageId"], str) and tc_res["messageId"])

        # Text followed by tools: TOOL_CALL_START carries real parentMessageId;
        # completed tool emits TOOL_CALL_RESULT("completed"), dangling tool auto-closes with TOOL_CALL_RESULT("interrupted").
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
                "TOOL_CALL_RESULT",
                "TOOL_CALL_START",
                "TOOL_CALL_END",
                "TOOL_CALL_RESULT",
                "RUN_FINISHED",
            ],
        )
        first_msg_id = out[1]["messageId"]
        self.assertEqual(out[4]["toolCallId"], "c1")
        self.assertEqual(out[4]["toolCallName"], "read_file")
        self.assertEqual(out[4]["parentMessageId"], first_msg_id)
        self.assertEqual(out[5], {"type": "TOOL_CALL_END", "toolCallId": "c1"})
        self.assertEqual(out[6]["toolCallId"], "c1")
        self.assertEqual(out[6]["role"], "tool")
        self.assertEqual(out[6]["content"], "completed")
        self.assertEqual(out[7]["toolCallId"], "c2")
        self.assertEqual(out[7]["parentMessageId"], first_msg_id)
        self.assertEqual(out[8], {"type": "TOOL_CALL_END", "toolCallId": "c2"})
        self.assertEqual(out[9]["toolCallId"], "c2")
        self.assertEqual(out[9]["role"], "tool")
        self.assertEqual(out[9]["content"], "interrupted")
        msg_ids = [e["messageId"] for e in out if e["type"] in ("TEXT_MESSAGE_START", "TOOL_CALL_RESULT")]
        self.assertEqual(len(msg_ids), len(set(msg_ids)))

    def test_cancelled_failed_and_hostile_events(self):
        tr_cancel = agui.AgUiEventTranslator("t1", "r1", "bob")
        out_c = []
        out_c.extend(tr_cancel.translate({"type": "assistant.delta", "text": "partial"}))
        out_c.extend(tr_cancel.translate({"type": "tool.started", "call_id": "c1", "tool": "bash"}))
        out_c.extend(tr_cancel.translate({"type": "run.cancelled"}))
        out_c.extend(tr_cancel.translate({"type": "assistant.delta", "text": "ignored after terminal"}))
        self.assertEqual(
            [e["type"] for e in out_c],
            [
                "RUN_STARTED",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "TOOL_CALL_START",
                "TOOL_CALL_END",
                "TOOL_CALL_RESULT",
                "RUN_FINISHED",
            ],
        )
        self.assertEqual(out_c[-2]["content"], "interrupted")
        self.assertEqual(out_c[-2]["role"], "tool")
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

        # Escaped lone surrogate in stored text must produce valid UTF-8 SSE frame, never UnicodeEncodeError.
        frame = agui.format_agui_sse({"type": "TEXT_MESSAGE_CONTENT", "messageId": "m1", "delta": "hi \ud800 there"})
        encoded = frame.encode("utf-8")
        decoded = json.loads(encoded.decode("utf-8").removeprefix("data: ").strip())
        self.assertEqual(decoded["delta"], "hi \ufffd there")

    def test_attested_final_reply_materializes_on_prefix_mismatch_and_across_tool_boundaries(self):
        # Case A: Attested final reply is a strict prefix of a longer draft ("OK draft only" vs "OK").
        # Must NOT suppress "OK"; must close the draft and materialize "OK" as the last assistant message.
        tr_prefix = agui.AgUiEventTranslator("t1", "r1", "bob")
        out_p = []
        out_p.extend(tr_prefix.translate({"type": "assistant.delta", "text": "OK draft only"}))
        out_p.extend(tr_prefix.complete_run(final_reply="OK"))
        self.assertEqual(
            [e["type"] for e in out_p],
            [
                "RUN_STARTED",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "RUN_FINISHED",
            ],
        )
        contents_p = [e for e in out_p if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual([e["delta"] for e in contents_p], ["OK draft only", "OK"])
        self.assertNotEqual(contents_p[0]["messageId"], contents_p[1]["messageId"])

        # Case B: Pre-tool draft "OK" -> tool -> NO post-tool draft -> attested final "OK".
        # Must materialize "OK" AFTER TOOL_CALL_RESULT as the last assistant answer.
        tr_tool = agui.AgUiEventTranslator("t2", "r2", "bob")
        out_t = []
        out_t.extend(tr_tool.translate({"type": "assistant.delta", "text": "OK"}))
        out_t.extend(tr_tool.translate({"type": "tool.started", "call_id": "c1", "tool": "check"}))
        out_t.extend(tr_tool.translate({"type": "tool.completed", "call_id": "c1"}))
        out_t.extend(tr_tool.complete_run(final_reply="OK"))
        self.assertEqual(
            [e["type"] for e in out_t],
            [
                "RUN_STARTED",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "TOOL_CALL_START",
                "TOOL_CALL_END",
                "TOOL_CALL_RESULT",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "RUN_FINISHED",
            ],
        )
        contents_t = [e for e in out_t if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual([e["delta"] for e in contents_t], ["OK", "OK"])
        self.assertNotEqual(contents_t[0]["messageId"], contents_t[1]["messageId"])

        # Case C: Pre-tool draft "OK" -> tool -> post-tool draft "OK" -> attested final "OK".
        # Post-tool true repeat must NOT be duplicated.
        tr_repeat = agui.AgUiEventTranslator("t3", "r3", "bob")
        out_r = []
        out_r.extend(tr_repeat.translate({"type": "assistant.delta", "text": "OK"}))
        out_r.extend(tr_repeat.translate({"type": "tool.started", "call_id": "c1", "tool": "check"}))
        out_r.extend(tr_repeat.translate({"type": "tool.completed", "call_id": "c1"}))
        out_r.extend(tr_repeat.translate({"type": "assistant.delta", "text": "OK"}))
        out_r.extend(tr_repeat.complete_run(final_reply="OK"))
        contents_r = [e for e in out_r if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual([e["delta"] for e in contents_r], ["OK", "OK"])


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
        self.inbox_key = prefix(POD, TENANT, agent="api", resource="inbox")

    def _valid_body(self, **overrides):
        body = {
            "threadId": "thread-abc",
            "runId": "run-xyz",
            "messages": [{"id": "m1", "role": "user", "content": "hello bob"}],
        }
        body.update(overrides)
        return body

    def _push_inbox_reply(self, *, stream_id: str, text: str, source: str = "bob", kind: str = "Message"):
        envelope = {
            "kind": kind,
            "in_reply_to": stream_id,
            "l2": {"source": source, "destination": "api"},
            "payload": {"text": text},
        }
        self.redis.xadd(self.inbox_key, {"envelope": json.dumps(envelope)})

    def _push_live_run_event(self, stream_id: str, event: dict):
        reduced = live_event({"run_id": "be-1", "provider": "claude", **event})
        record = {"ts": "2026-12-18T10:00:00.000Z", "agent": "bob", "stream_id": stream_id, **reduced}
        self.redis.xadd(self.runs_key, {"event": json.dumps(record, separators=(",", ":"))})

    def test_auth_coop_and_agent_eligibility_gates_queue_nothing(self):
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", body=self._valid_body())[0], 401)
        _, coop = grant(self.redis, POD, TENANT, "coop-a")
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", token=coop, body=self._valid_body())[0], 403)
        self.assertEqual(request(self.app, "POST", "/agents/nobody/ag-ui", token=TOKEN, body=self._valid_body())[0], 404)
        self.assertEqual(request(self.app, "POST", "/agents/BAD_NAME/ag-ui", token=TOKEN, body=self._valid_body())[0], 404)
        for non_headless in ("alice", "api"):
            with self.subTest(agent=non_headless):
                self.assertEqual(
                    request(self.app, "POST", f"/agents/{non_headless}/ag-ui", token=TOKEN, body=self._valid_body())[0],
                    400,
                )
        # Invalid JSON, missing message id, and lone surrogates anywhere in the body all return 400 and queue nothing.
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", token=TOKEN, raw=b"{bad json")[0], 400)
        self.assertEqual(request(self.app, "POST", "/agents/bob/ag-ui", token=TOKEN, body={"threadId": "t1", "runId": "r1", "messages": []})[0], 400)
        self.assertEqual(
            request(self.app, "POST", "/agents/bob/ag-ui", token=TOKEN, body={"threadId": "t1", "runId": "r1", "messages": [{"role": "user", "content": "hi"}]})[0],
            400,
        )
        self.assertEqual(
            request(self.app, "POST", "/agents/bob/ag-ui", token=TOKEN, raw=b'{"threadId":"t1","runId":"r1","state":{"k":"\\ud800"},"messages":[{"id":"m1","role":"user","content":"hi"}]}')[0],
            400,
        )
        # Trailing tool continuation returns 400 and queues nothing (never replays stale earlier user turn).
        self.assertEqual(
            request(
                self.app,
                "POST",
                "/agents/bob/ag-ui",
                token=TOKEN,
                body={
                    "threadId": "t1",
                    "runId": "r1",
                    "messages": [
                        {"id": "m1", "role": "user", "content": "old question"},
                        {"id": "m2", "role": "tool", "content": "tool result", "toolCallId": "c1"},
                    ],
                },
            )[0],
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
        self.assertIn("AgUiMessage", spec["components"]["schemas"])
        self.assertIn("id", spec["components"]["schemas"]["AgUiMessage"]["required"])
        self.assertIn("role", spec["components"]["schemas"]["AgUiMessage"]["required"])

        html = server_module._render_restdoc_html(self.app)
        self.assertIn("/agents/{agent}/ag-ui", html)
        self.assertIn('"id":"m1"', html)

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

            # Interleave corrupt entries and another run's events alongside realistic live_event records.
            self.redis.xadd(self.runs_key, {"event": b"\xff\xfe"})
            self.redis.xadd(self.runs_key, {"event": "[1]"})
            self.redis.xadd(self.runs_key, {"event": json.dumps({"stream_id": "f" * 32, "type": "assistant.delta", "text": "OTHER"})})
            for ev in (
                {"type": "run.started", "sequence": 1},
                {"type": "assistant.delta", "text": "Hello ", "sequence": 2},
                {"type": "assistant.delta", "text": "world", "sequence": 3},
                {"type": "assistant.message", "text": "Hello world", "sequence": 4},
                {"type": "tool.started", "call_id": "c1", "tool": "ls", "sequence": 5},
                {"type": "tool.completed", "call_id": "c1", "sequence": 6},
                {"type": "assistant.delta", "text": "!", "sequence": 7},
                {"type": "run.completed", "status": "completed", "sequence": 8},
            ):
                self._push_live_run_event(sid, ev)
            self._push_inbox_reply(stream_id=sid, text="!")

        body = self._valid_body(
            threadId="openbot-thread-42",
            runId="run-99",
            messages=[
                {"id": "m1", "role": "user", "content": [{"type": "text", "text": "hello"}, {"type": "text", "text": "bob"}]}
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
                "TOOL_CALL_RESULT",
                "TEXT_MESSAGE_START",
                "TEXT_MESSAGE_CONTENT",
                "TEXT_MESSAGE_END",
                "RUN_FINISHED",
            ],
        )
        tc_result = next(e for e in events if e["type"] == "TOOL_CALL_RESULT")
        self.assertEqual(tc_result["toolCallId"], "c1")
        self.assertEqual(tc_result["role"], "tool")
        self.assertEqual(tc_result["content"], "completed")
        self.assertEqual(events[0]["protocolVersion"], "1.0")
        self.assertEqual(events[0]["threadId"], "openbot-thread-42")
        self.assertEqual(events[0]["runId"], "run-99")
        self.assertEqual("".join(e["delta"] for e in events if e["type"] == "TEXT_MESSAGE_CONTENT"), "Hello world!")
        self.assertEqual(events[-1]["outcome"], {"type": "success"})
        self.assertEqual(self.redis.exists(cancel_key(POD, TENANT, "bob", captured["stream_id"])), 0)

    def test_terminal_only_and_long_truncated_producer_reconcile_from_correlated_api_inbox(self):
        # Case 1: Real headless producer shape — run.completed has NO response on runs.stream;
        # correlated api:inbox message arrives slightly after run.completed (ignoring spoofed entries).
        async def producer_terminal_only():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            self._push_live_run_event(sid, {"type": "run.started", "sequence": 1})
            self._push_live_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 2})
            await asyncio.sleep(0.02)
            # Wrong source, wrong in_reply_to, and correlation_id-only (missing trusted in_reply_to) must all be ignored.
            self._push_inbox_reply(stream_id=sid, text="SPOOFED", source="mallory")
            self._push_inbox_reply(stream_id="9" * 32, text="OTHER_RUN", source="bob")
            self.redis.xadd(
                self.inbox_key,
                {
                    "envelope": json.dumps(
                        {
                            "kind": "Message",
                            "correlation_id": sid,
                            "l2": {"source": "bob", "destination": "api"},
                            "payload": {"text": "UNTRUSTED_CORRELATION_ONLY"},
                        }
                    )
                },
            )
            self._push_inbox_reply(stream_id=sid, text="Full terminal-only answer", source="bob")

        code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer_terminal_only)
        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual(
            [e["type"] for e in events],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(events[2]["delta"], "Full terminal-only answer")

        # Case 2: Long whole-message-only answer (>8192 chars) truncated by live_event on runs.stream;
        # correlated api:inbox delivers the full 10,000-char reply without duplication or truncation.
        self.redis.lists.clear()
        long_answer = ("P" * 8192) + ("Q" * 1808)

        async def producer_long_truncated():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            self._push_live_run_event(sid, {"type": "run.started", "sequence": 1})
            # live_event cuts draft text at 8192 chars, matching the real producer.
            self._push_live_run_event(sid, {"type": "assistant.message", "text": long_answer, "sequence": 2})
            self._push_live_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 3})
            await asyncio.sleep(0.01)
            self._push_inbox_reply(stream_id=sid, text=long_answer, source="bob")

        code2, _, raw_sse2 = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer_long_truncated)
        self.assertEqual(code2, 200)
        events2 = parse_agui_sse(raw_sse2)
        content_evs = [e for e in events2 if e["type"] == "TEXT_MESSAGE_CONTENT"]
        self.assertEqual(len(content_evs), 2)
        self.assertEqual(content_evs[0]["messageId"], content_evs[1]["messageId"])
        self.assertEqual(len(content_evs[0]["delta"]), 8192)
        self.assertEqual(content_evs[0]["delta"] + content_evs[1]["delta"], long_answer)
        self.assertEqual(events2[-1]["outcome"], {"type": "success"})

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
            self._push_live_run_event(
                sid,
                {
                    "type": "run.failed",
                    "status": "failed",
                    "sequence": 1,
                    "error": {"code": "provider_error", "message": "upstream 502"},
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

    def test_stream_read_error_hides_redis_details_and_writes_cancel_key(self):
        def boom(*args, **kwargs):
            raise redis.exceptions.ConnectionError("redis://user:secret-redis-pass@internal-redis:6379/0 refused")

        with patch.object(self.redis, "xrange", side_effect=boom):
            code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body())

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual([e["type"] for e in events], ["RUN_STARTED", "RUN_ERROR"])
        self.assertEqual(events[-1]["code"], "stream_read_error")
        self.assertEqual(events[-1]["message"], "stream read failed")
        self.assertNotIn("secret-redis-pass", raw_sse)
        self.assertNotIn("internal-redis", raw_sse)
        sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
        ckey = cancel_key(POD, TENANT, "bob", sid)
        self.assertEqual(self.redis.exists(ckey), 1)
        self.assertTrue(0 < self.redis.ttl(ckey) <= CANCEL_TTL_SECONDS)

    def test_stored_lone_surrogate_in_stream_never_crashes_sse_encoding(self):
        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            # Raw JSON with escaped lone surrogate in both runs.stream and api:inbox.
            raw_delta = f'{{"stream_id":"{sid}","type":"assistant.delta","text":"ok \\ud800 end"}}'
            self.redis.xadd(self.runs_key, {"event": raw_delta})
            self._push_live_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 2})
            raw_inbox = (
                f'{{"kind":"Message","in_reply_to":"{sid}",'
                f'"l2":{{"source":"bob","destination":"api"}},'
                f'"payload":{{"text":"ok \\ud800 end"}}}}'
            )
            self.redis.xadd(self.inbox_key, {"envelope": raw_inbox})

        code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer)
        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        content = next(e for e in events if e["type"] == "TEXT_MESSAGE_CONTENT")
        self.assertEqual(content["delta"], "ok \ufffd end")
        self.assertEqual(events[-1]["type"], "RUN_FINISHED")

    def test_continuous_unrelated_inbox_traffic_still_enforces_reply_deadline_and_errors(self):
        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            # Even if runs.stream carries an untrusted response field, server must NOT rely on it.
            self.redis.xadd(
                self.runs_key,
                {
                    "event": json.dumps(
                        {
                            "stream_id": sid,
                            "type": "run.completed",
                            "status": "completed",
                            "response": "UNTRUSTED_RUNS_STREAM_RESPONSE",
                        }
                    )
                },
            )
            # Continuously append unrelated inbox entries so last_inbox_id keeps advancing every page.
            for idx in range(200):
                self._push_inbox_reply(stream_id="8" * 32, text=f"unrelated-{idx}", source="bob")
                await asyncio.sleep(0.002)

        code, _, raw_sse = run_agui_post(
            self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer, reply_wait_s=0.05
        )

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual([e["type"] for e in events], ["RUN_STARTED", "RUN_ERROR"])
        self.assertEqual(events[-1]["code"], "reply_unavailable")
        self.assertEqual(events[-1]["message"], "authoritative final reply unavailable")
        self.assertNotIn("UNTRUSTED_RUNS_STREAM_RESPONSE", raw_sse)

    def test_absent_reply_and_inbox_read_failure_after_draft_emit_fixed_run_error(self):
        # Case 1: Draft emitted + run.completed, but authoritative api:inbox reply never arrives.
        async def producer_absent():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            self._push_live_run_event(sid, {"type": "assistant.delta", "text": "draft only", "sequence": 1})
            self._push_live_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 2})

        code, _, raw_sse = run_agui_post(
            self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer_absent, reply_wait_s=0.04
        )

        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual(
            [e["type"] for e in events],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_ERROR"],
        )
        self.assertEqual(events[-1]["code"], "reply_unavailable")
        self.assertEqual(events[-1]["message"], "authoritative final reply unavailable")

        # Case 2: Draft emitted + run.completed, then Redis read fails ONLY on api:inbox.
        self.redis.lists.clear()
        orig_xrange = self.redis.xrange

        def fail_inbox_only(key, *args, **kwargs):
            if key == self.inbox_key:
                raise redis.exceptions.ConnectionError("redis://user:secret-inbox-pass@internal-box:6379/0 down")
            return orig_xrange(key, *args, **kwargs)

        async def producer_inbox_err():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            self._push_live_run_event(sid, {"type": "assistant.delta", "text": "draft before error", "sequence": 1})
            self._push_live_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 2})

        with patch.object(self.redis, "xrange", side_effect=fail_inbox_only):
            code2, _, raw_sse2 = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer_inbox_err)

        self.assertEqual(code2, 200)
        events2 = parse_agui_sse(raw_sse2)
        self.assertEqual(
            [e["type"] for e in events2],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_ERROR"],
        )
        self.assertEqual(events2[-1]["code"], "stream_read_error")
        self.assertEqual(events2[-1]["message"], "stream read failed")
        self.assertNotIn("secret-inbox-pass", raw_sse2)
        self.assertNotIn("internal-box", raw_sse2)

    def test_external_run_cancelled_emits_run_finished_cancelled(self):
        captured: dict[str, str] = {}

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            sid = parse(self.redis.lists[self.egress_key][0])["stream_id"]
            captured["stream_id"] = sid
            self._push_live_run_event(sid, {"type": "assistant.delta", "text": "half", "sequence": 1})
            self._push_live_run_event(sid, {"type": "run.cancelled", "status": "cancelled", "sequence": 2})

        code, _, raw_sse = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer)
        self.assertEqual(code, 200)
        events = parse_agui_sse(raw_sse)
        self.assertEqual(
            [e["type"] for e in events],
            ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END", "RUN_FINISHED"],
        )
        self.assertEqual(events[-1]["outcome"], {"type": "cancelled"})
        self.assertEqual(self.redis.exists(cancel_key(POD, TENANT, "bob", captured["stream_id"])), 0)

    def test_openshell_agent_is_accepted_and_streams_its_own_runs(self):
        shell_runs = prefix(POD, TENANT, agent="shell", resource="runs.stream")
        shell_egress = self.egress_key
        sent: dict[str, str] = {}

        async def producer():
            while not self.redis.lists.get(shell_egress):
                await asyncio.sleep(0.002)
            env = parse(self.redis.lists[shell_egress][0])
            sent["stream_id"], sent["destination"] = env["stream_id"], env["l2"]["destination"]
            for seq, ev in ((1, {"type": "assistant.delta", "text": "half"}), (2, {"type": "run.cancelled", "status": "cancelled"})):
                reduced = live_event({"run_id": "sh-1", "provider": "claude", "sequence": seq, **ev})
                record = {"ts": "2026-12-18T10:00:00.000Z", "agent": "shell", "stream_id": sent["stream_id"], **reduced}
                self.redis.xadd(shell_runs, {"event": json.dumps(record, separators=(",", ":"))})

        code, _, raw_sse = run_agui_post(self.app, "/agents/shell/ag-ui", self._valid_body(), background=producer)
        self.assertEqual(code, 200)
        self.assertEqual(sent["destination"], "shell")
        events = parse_agui_sse(raw_sse)
        self.assertEqual(events[0]["type"], "RUN_STARTED")
        self.assertEqual(events[-1]["type"], "RUN_FINISHED")
        self.assertEqual(events[-1]["outcome"], {"type": "cancelled"})
        # The context is server-managed ChatMemory (openshell is a context-memory port).
        payload = parse(self.redis.lists[shell_egress][0])["payload"]
        self.assertEqual(payload["text"], "hello bob")
        self.assertTrue(payload["context"].startswith("agui-"))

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
            self._push_live_run_event(sid, {"type": "assistant.delta", "text": "in progress", "sequence": 1})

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
        self.redis.xadd(
            self.runs_key,
            {"event": json.dumps({"stream_id": "1" * 32, "type": "assistant.delta", "text": "OLD"})},
        )
        orig_rpush = self.redis.rpush

        def instant_rpush(key, *values):
            result = orig_rpush(key, *values)
            if key == self.egress_key and values:
                sid = parse(values[0])["stream_id"]
                self._push_live_run_event(sid, {"type": "run.started", "sequence": 1})
                self._push_live_run_event(sid, {"type": "assistant.delta", "text": "instant", "sequence": 2})
                self._push_live_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 3})
                self._push_inbox_reply(stream_id=sid, text="instant")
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

    def test_agui_response_exposes_stream_id_header_for_explicit_cancel_and_cors(self):
        captured: dict[str, str] = {}

        async def producer():
            while not self.redis.lists.get(self.egress_key):
                await asyncio.sleep(0.002)
            env = parse(self.redis.lists[self.egress_key].pop(0))
            sid = env["stream_id"]
            captured["stream_id"] = sid
            self._push_live_run_event(sid, {"type": "run.started", "sequence": 1})
            self._push_live_run_event(sid, {"type": "assistant.delta", "text": "ok", "sequence": 2})
            self._push_live_run_event(sid, {"type": "run.completed", "status": "completed", "sequence": 3})
            self._push_inbox_reply(stream_id=sid, text="ok")

        code, headers, _ = run_agui_post(self.app, "/agents/bob/ag-ui", self._valid_body(), background=producer)
        self.assertEqual(code, 200)
        header_sid = headers.get("x-h-mesh-stream-id")
        self.assertEqual(header_sid, captured["stream_id"])

        # Explicit cancel using X-H-Mesh-Stream-Id sets the real server cancel_key for that stream_id
        c_code, _, _ = run_agui_post(self.app, f"/agents/bob/runs/{header_sid}/cancel", {})
        self.assertEqual(c_code, 202)
        ckey = cancel_key(POD, TENANT, "bob", captured["stream_id"])
        self.assertEqual(self.redis.exists(ckey), 1)

        # Published CORS config exposes X-H-Mesh-Stream-Id to browser/AG-UI clients
        cors_app = create_app(
            settings=ApiSettings(
                pod=POD,
                tenant=TENANT,
                api_token=TOKEN,
                api_published=True,
                api_cors_origins=("https://ui.example",),
            ),
            redis_client=self.redis,
        )
        req_headers = [
            (b"authorization", f"Bearer {TOKEN}".encode("ascii")),
            (b"origin", b"https://ui.example"),
        ]
        seen_headers: dict[str, str] = {}

        async def run_cors_probe():
            sent = False

            async def receive():
                nonlocal sent
                if not sent:
                    sent = True
                    return {"type": "http.request", "body": b"", "more_body": False}
                return {"type": "http.disconnect"}

            async def send(message):
                if message["type"] == "http.response.start":
                    for k, v in message.get("headers", []):
                        seen_headers[k.decode("latin1").lower()] = v.decode("latin1")

            scope = {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "GET",
                "scheme": "http",
                "path": "/health",
                "raw_path": b"/health",
                "query_string": b"",
                "headers": req_headers,
                "client": ("127.0.0.1", 12345),
                "server": ("127.0.0.1", 8080),
            }
            await cors_app(scope, receive, send)

        asyncio.run(run_cors_probe())
        self.assertIn("X-H-Mesh-Stream-Id", seen_headers.get("access-control-expose-headers", ""))


if __name__ == "__main__":
    unittest.main()
