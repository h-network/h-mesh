import asyncio
import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import build, encode
from core.keys import prefix
from core.service import Switch
from lib.coop_tokens import grant
from lib.run_control import cancel_key
from modules.api import server as server_module
from modules.api.server import ApiSettings, create_app
from tests import test_api_v2 as base
from tests.test_api import FakeRedis, request
from tests.test_api_webui import StreamRedis

TOKEN = "secret"
A, B = "a" * 32, "b" * 32


def sse(app, path, *, query="", headers=(), seconds=0.6, token=TOKEN):
    """Open an SSE route on the real ASGI app for a moment and return what it wrote."""
    chunks = []
    first = True

    async def receive():
        nonlocal first
        if first:
            first = False
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.sleep(3600)

    async def send(message):
        if message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET", "scheme": "http",
        "path": path, "raw_path": path.encode(), "query_string": query.encode(),
        "headers": [(b"authorization", f"Bearer {token}".encode()), *headers],
        "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8080), "root_path": "",
    }

    async def run():
        task = asyncio.ensure_future(app(scope, receive, send))
        await asyncio.sleep(seconds)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    with patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.01):
        asyncio.run(run())
    return b"".join(chunks).decode()


def frames(text):
    """[(id, event, data-dict)] from an SSE transcript."""
    out = []
    for block in text.split("\n\n"):
        fields = dict(line.split(": ", 1) for line in block.splitlines() if ": " in line and not line.startswith(":"))
        if "event" in fields and "data" in fields:
            out.append((fields.get("id"), fields["event"], json.loads(fields["data"])))
    return out


class RunStreamTests(base.RealRedisCase):
    def key(self):
        return prefix(self.pod, self.tenant, agent="bob", resource="runs.stream")

    def add(self, *values):
        return [self.r.xadd(self.key(), {"event": v}) for v in values]

    @staticmethod
    def event(stream_id, seq, kind="assistant.delta", **extra):
        return json.dumps({"ts": "t", "agent": "bob", "stream_id": stream_id, "run_id": "r1", "sequence": seq, "type": kind, **extra})

    def test_events_stream_as_run_frames_and_resume_from_after_or_last_event_id(self):
        ids = self.add(self.event(A, 1, "run.started"), self.event(A, 2, text="hi"), self.event(A, 3, "run.completed"))
        got = frames(sse(self.app, "/agents/bob/runs/stream"))
        self.assertEqual([(i, e) for i, e, _ in got], [(ids[0].decode(), "run"), (ids[1].decode(), "run"), (ids[2].decode(), "run")])
        self.assertEqual(got[1][2]["text"], "hi")
        after = frames(sse(self.app, "/agents/bob/runs/stream", query=f"after={ids[0].decode()}"))
        self.assertEqual([i for i, _, _ in after], [ids[1].decode(), ids[2].decode()])
        header = frames(sse(self.app, "/agents/bob/runs/stream", headers=[(b"last-event-id", ids[1])]))
        self.assertEqual([i for i, _, _ in header], [ids[2].decode()])

    def test_stream_id_filters_and_bad_entries_never_break_or_stall_it(self):
        self.add(*["[1]"] * 120)
        self.add(self.event(A, 1), b"\xff\xfe", "null", self.event(B, 1), '"x"', self.event(A, 2))
        got = frames(sse(self.app, "/agents/bob/runs/stream", query=f"stream_id={A}"))
        self.assertEqual([d["sequence"] for _, _, d in got], [1, 2])
        self.assertTrue(all(d["stream_id"] == A for _, _, d in got))
        everything = frames(sse(self.app, "/agents/bob/runs/stream"))
        self.assertEqual(len(everything), 3)  # A1, B1, A2: the five bad entries are skipped
        self.assertNotIn("event: error", sse(self.app, "/agents/bob/runs/stream"))

    def test_the_route_validates_agent_and_stream_id(self):
        self.assertEqual(self.call("GET", "/agents/bob/runs/stream?stream_id=nope")[0], 400)
        self.assertEqual(self.call("GET", f"/agents/bob/runs/stream?stream_id={'A' * 32}")[0], 400)
        self.assertEqual(self.call("GET", "/agents/nobody/runs/stream")[0], 404)
        self.assertEqual(self.call("GET", "/agents/BAD_NAME/runs/stream")[0], 404)
        self.assertEqual(self.call("GET", "/agents/alice/runs/stream")[0], 400)  # a tmux agent has no live runs
        self.assertEqual(self.call("GET", "/agents/api/runs/stream")[0], 400)  # nor does an api client

    def test_an_openshell_agent_streams_its_own_run_events(self):
        shell_key = prefix(self.pod, self.tenant, agent="shell", resource="runs.stream")
        for seq, kind in ((1, "run.started"), (2, "run.completed")):
            self.r.xadd(shell_key, {"event": json.dumps({
                "ts": "t", "agent": "shell", "stream_id": A, "run_id": "r1", "sequence": seq, "type": kind})})
        self.add(self.event(A, 1, "run.started"))  # bob's own stream never leaks into shell's
        got = frames(sse(self.app, "/agents/shell/runs/stream", query=f"stream_id={A}"))
        self.assertEqual([(e, d["agent"], d["type"]) for _, e, d in got],
                         [("run", "shell", "run.started"), ("run", "shell", "run.completed")])

    def test_it_needs_the_operator_token(self):
        self.assertEqual(request(self.app, "GET", "/agents/bob/runs/stream")[0], 401)


class CancelRunTests(base.RealRedisCase):
    def test_cancel_writes_a_ttl_bounded_key_and_returns_202(self):
        status, body = self.call("POST", "/agents/bob/runs/run-abc123/cancel")
        self.assertEqual((status, body), (202, {"agent": "bob", "run_id": "run-abc123", "status": "cancel_requested"}))
        key = cancel_key(self.pod, self.tenant, "bob", "run-abc123")
        self.assertTrue(self.r.exists(key))
        self.assertTrue(0 < self.r.ttl(key) <= 300)
        self.assertEqual(self.call("POST", f"/agents/bob/runs/{A}/cancel")[0], 202)  # a message's stream_id works too

    def test_an_openshell_agent_cancel_writes_the_shared_marker_its_port_polls(self):
        status, body = self.call("POST", f"/agents/shell/runs/{A}/cancel")
        self.assertEqual((status, body), (202, {"agent": "shell", "run_id": A, "status": "cancel_requested"}))
        key = cancel_key(self.pod, self.tenant, "shell", A)
        self.assertTrue(0 < self.r.ttl(key) <= 300)
        self.assertFalse(self.r.exists(cancel_key(self.pod, self.tenant, "bob", A)))

    def test_an_all_digit_32_hex_id_is_accepted_and_uses_the_shared_key(self):
        for ident in ("0" * 32, "1234567890" * 3 + "12"):
            with self.subTest(ident=ident):
                self.assertEqual(self.call("POST", f"/agents/bob/runs/{ident}/cancel")[0], 202)
                self.assertTrue(self.r.exists(cancel_key(self.pod, self.tenant, "bob", ident)))

    def test_cancel_validates_the_agent_and_the_id_and_writes_nothing_on_refusal(self):
        for path, expected in (
            ("/agents/nobody/runs/r1/cancel", 404), ("/agents/BAD_NAME/runs/r1/cancel", 404),
            ("/agents/alice/runs/r1/cancel", 400), ("/agents/api/runs/r1/cancel", 400), ("/agents/bob/runs/BAD/cancel", 400),
            ("/agents/shell/runs/BAD/cancel", 400),
            ("/agents/bob/runs/a.b/cancel", 400), ("/agents/bob/runs/a_b/cancel", 400),
            (f"/agents/bob/runs/{'x' * 70}/cancel", 400),
        ):
            with self.subTest(path=path):
                self.assertEqual(self.call("POST", path)[0], expected)
        for agent in ("bob", "shell", "alice", "api"):
            self.assertEqual(self.r.keys(prefix(self.pod, self.tenant, agent=agent) + ":run.cancel.*"), [])

    def test_only_post_is_allowed_and_the_token_is_required(self):
        self.assertEqual(self.call("GET", "/agents/bob/runs/r1/cancel")[0], 405)
        self.assertEqual(request(self.app, "POST", "/agents/bob/runs/r1/cancel")[0], 401)


class EventsStreamTests(base.RealRedisCase):
    def key(self):
        return prefix(self.pod, self.tenant, resource="events")

    def add(self, *values):
        return [self.r.xadd(self.key(), {"data": v}) for v in values]

    PRESENCE = {
        "event": "presence", "agent": "bob", "state": "working", "previous_state": "idle",
        "since": "2026-08-09T12:00:15.000Z", "last_activity": "2026-08-09T12:00:15.000Z",
        "ts": "2026-08-09T12:00:20.000Z",
    }

    def test_one_connection_carries_message_run_alert_and_presence_frames_in_order(self):
        ids = self.add(
            json.dumps({"event": "message", "source": "alice", "destination": "bob", "text": "hi"}),
            json.dumps({"event": "run", "type": "run.started", "agent": "bob"}),
            json.dumps(self.PRESENCE),
            json.dumps({"event": "alert", "kind": "blocked", "agent": "bob"}),
        )
        got = frames(sse(self.app, "/events/stream"))
        self.assertEqual([e for _, e, _ in got], ["message", "run", "presence", "alert"])
        self.assertEqual([i for i, _, _ in got], [i.decode() for i in ids])
        self.assertEqual(got[0][2]["text"], "hi")
        self.assertEqual({k: v for k, v in got[2][2].items() if k != "cursor"}, self.PRESENCE)
        self.assertEqual(got[3][2]["kind"], "blocked")

    def test_unknown_events_and_bad_entries_are_skipped_and_the_cursor_moves_on(self):
        self.add(*["[1]"] * 130)
        self.add(json.dumps({"event": "mystery"}), json.dumps({"no": "event"}), b"\xff", "null",
                 json.dumps({"event": "activity", "agent": "bob"}),
                 json.dumps({"event": "run", "type": "run.completed"}),
                 json.dumps(self.PRESENCE))
        text = sse(self.app, "/events/stream")
        self.assertEqual([e for _, e, _ in frames(text)], ["run", "presence"])
        self.assertNotIn("event: error", text)

    def test_resume_with_after_and_last_event_id(self):
        ids = self.add(*[json.dumps({"event": "run", "n": n}) for n in range(3)])
        self.assertEqual([d["n"] for _, _, d in frames(sse(self.app, "/events/stream", query=f"after={ids[0].decode()}"))], [1, 2])
        self.assertEqual([d["n"] for _, _, d in frames(sse(self.app, "/events/stream", headers=[(b"last-event-id", ids[1])]))], [2])

    def test_resume_crosses_presence_frames_without_losing_or_repeating_one(self):
        ids = self.add(
            json.dumps({"event": "run", "n": 0}),
            json.dumps({**self.PRESENCE, "state": "idle", "previous_state": None}),
            json.dumps({"event": "run", "n": 1}),
            json.dumps(self.PRESENCE),
            json.dumps({"event": "alert", "kind": "blocked", "n": 2}),
        )
        shape = lambda text: [(e, d.get("state", d.get("n"))) for _, e, d in frames(text)]
        self.assertEqual(shape(sse(self.app, "/events/stream", query=f"after={ids[1].decode()}")),
                         [("run", 1), ("presence", "working"), ("alert", 2)])
        self.assertEqual(shape(sse(self.app, "/events/stream", headers=[(b"last-event-id", ids[3])])), [("alert", 2)])
        self.assertEqual(shape(sse(self.app, "/events/stream", query=f"after={ids[4].decode()}")), [])

    def test_it_needs_the_operator_token(self):
        self.assertEqual(request(self.app, "GET", "/events/stream")[0], 401)


class EventProducerTests(unittest.TestCase):
    def test_the_switch_adds_each_forwarded_message_to_the_event_stream(self):
        r = StreamRedis()
        frame = build("Message", "alice", "bob", {"text": "hello", "context": "c1"}, pod="mesh", tenant="office")
        switch = Switch(r, pod="mesh", tenant="office", poll_seconds=1, kick=lambda *a: None)
        switch._record_feed(encode(frame), ["bob"])
        events = [json.loads(f["data"]) for _id, f in r.streams[prefix("mesh", "office", resource="events")]]
        (event,) = events
        self.assertEqual((event["event"], event["source"], event["destination"], event["text"], event["context"]),
                         ("message", "alice", "bob", "hello", "c1"))
        feed = [json.loads(f["message"]) for _id, f in r.streams[prefix("mesh", "office", resource="feed")]]
        self.assertEqual(feed[0]["stream_id"], event["stream_id"])

    def test_an_event_stream_failure_never_loses_the_feed_record(self):
        class Flaky(StreamRedis):
            def xadd(self, key, fields, **kwargs):
                if key.endswith(":events"):
                    raise RuntimeError("down")
                return super().xadd(key, fields, **kwargs)

        r = Flaky()
        frame = build("Message", "alice", "bob", {"text": "hello"}, pod="mesh", tenant="office")
        Switch(r, pod="mesh", tenant="office", poll_seconds=1, kick=lambda *a: None)._record_feed(encode(frame), ["bob"])
        self.assertEqual(len(r.streams[prefix("mesh", "office", resource="feed")]), 1)

    def test_the_watchdog_adds_alerts_to_the_event_stream(self):
        from modules.watchdog import service

        r = StreamRedis()
        watchdog = types.SimpleNamespace(r=r, pod="mesh", tenant="office")
        with patch.object(service, "mirror"), patch("builtins.print"):
            service.Watchdog._alert(watchdog, {"v": 1, "kind": "blocked", "agent": "bob"})
        (alert,) = [json.loads(f["data"]) for _id, f in r.streams[prefix("mesh", "office", resource="events")]]
        self.assertEqual((alert["event"], alert["kind"], alert["writer"]), ("alert", "blocked", "watchdog"))
        self.assertEqual(len(r.streams[prefix("mesh", "office", resource="alerts")]), 1)

    def test_an_event_stream_failure_never_blocks_an_alert(self):
        from modules.watchdog import service

        class Flaky(StreamRedis):
            def xadd(self, key, fields, **kwargs):
                if key.endswith(":events"):
                    raise RuntimeError("down")
                return super().xadd(key, fields, **kwargs)

        r = Flaky()
        with patch.object(service, "mirror"), patch("builtins.print"):
            service.Watchdog._alert(types.SimpleNamespace(r=r, pod="mesh", tenant="office"), {"kind": "x"})
        self.assertEqual(len(r.streams[prefix("mesh", "office", resource="alerts")]), 1)


class CoopAndSchemaTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.redis.registry.update({"coop-a": "api", "bob": "headless"})
        self.app = create_app(settings=ApiSettings(pod="test", tenant="office", api_token=TOKEN), redis_client=self.redis)

    def test_the_new_routes_are_403_for_a_cooperation_token(self):
        _, coop = grant(self.redis, "test", "office", "coop-a")
        for method, path in (
            ("GET", "/agents/bob/runs/stream"), ("GET", f"/agents/bob/runs/stream?stream_id={A}"),
            ("POST", "/agents/bob/runs/r1/cancel"), ("GET", "/events/stream"),
        ):
            with self.subTest(path=path):
                self.assertEqual(request(self.app, method, path, token=coop)[0], 403)

    def test_openapi_types_the_cancel_route_and_restdoc_documents_all_three(self):
        _, spec = request(self.app, "GET", "/openapi.json", token=TOKEN)
        op = spec["paths"]["/agents/{agent}/runs/{run_id}/cancel"]["post"]
        self.assertIn("202", op["responses"])
        self.assertEqual(op["responses"]["202"]["content"]["application/json"]["schema"], {"$ref": "#/components/schemas/RunCancelResponse"})
        status_schema = spec["components"]["schemas"]["RunCancelResponse"]["properties"]["status"]
        self.assertEqual(status_schema.get("const", (status_schema.get("enum") or [None])[0]), "cancel_requested")
        html = server_module._render_restdoc_html(self.app)
        for needle in ("/agents/{agent}/runs/stream", "/agents/{agent}/runs/{run_id}/cancel", "/events/stream"):
            self.assertIn(needle, html)


if __name__ == "__main__":
    unittest.main()
