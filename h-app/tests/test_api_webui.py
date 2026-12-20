import asyncio
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.channels import send
from core.envelope import parse
from core.keys import prefix
from core.service import Switch
from lib.chat_memory import ChatMemory
from modules.api import server as server_module
from modules.api.server import ApiSettings, create_app
from tests.test_api import FakeRedis, request
from tests import test_channels

POD, TENANT = "test", "office"
FEED = prefix(POD, TENANT, resource="feed")
TOKEN = "secret"


class WebUiApiTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.redis.registry.update({"bob": "headless", "shell": "openshell"})
        self.app = create_app(
            settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=self.redis
        )

    def call(self, method, path, body=None):
        return request(self.app, method, path, token=TOKEN, body=body)

    def sent(self, kind):
        """Frames the API queued for the host, parsed."""
        egress = prefix(POD, TENANT, "api", "egress")
        return [parse(raw) for raw in self.redis.lists.get(egress, []) if parse(raw)["kind"] == kind]

    # GET /agents
    def test_agents_keeps_names_and_adds_details_without_secrets(self):
        self.redis.kv[prefix(POD, TENANT, "bob", "launch")] = b"codex"
        self.redis.kv[prefix(POD, TENANT, "bob", "provider")] = b"local"
        status, body = self.call("GET", "/agents")
        self.assertEqual(status, 200)
        self.assertEqual(body["agents"], sorted(body["agents"]))
        details = {item["agent"]: item for item in body["agent_details"]}
        bob = details["bob"]
        self.assertEqual({k: bob[k] for k in ("agent", "port_type", "cli", "provider")},
                         {"agent": "bob", "port_type": "headless", "cli": "codex", "provider": "local"})
        # additive capability fields (see tests/test_api_capabilities.py for the full contract)
        self.assertEqual(sorted(bob), ["agent", "capabilities", "cli", "delivery_unverified", "effort", "model",
                                       "paused", "port_type", "presence", "provider"])
        self.assertEqual(details["api"]["cli"], None)
        self.assertEqual(set(details), set(body["agents"]))

    # POST /agents
    def test_hire_queues_start_agent_for_the_host(self):
        status, body = self.call("POST", "/agents", {"name": "carol", "cli": "codex", "provider": "local", "model": "m1", "effort": "low", "cwd": "/work"})
        self.assertEqual(status, 202)
        self.assertEqual((body["agent"], body["cli"], body["port_type"]), ("carol", "codex", "headless"))
        frames = self.sent("StartAgent")
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0]["l2"]["destination"], "host")
        self.assertEqual(frames[0]["payload"], {
            "agent": "carol", "port_type": "headless", "cli": "codex",
            "provider": "local", "model": "m1", "effort": "low", "cwd": "/work",
        })

    def test_hire_sends_resume_false_only_for_tmux(self):
        for kind in ("tmux", "headless", "openshell"):
            self.assertEqual(self.call("POST", "/agents", {"name": f"n-{kind}", "port_type": kind})[0], 202)
        payloads = {f["payload"]["agent"]: f["payload"] for f in self.sent("StartAgent")}
        self.assertEqual(payloads["n-tmux"], {"agent": "n-tmux", "port_type": "tmux", "cli": "claude", "resume": False})
        self.assertEqual(payloads["n-headless"], {"agent": "n-headless", "port_type": "headless", "cli": "claude"})
        self.assertEqual(payloads["n-openshell"], {"agent": "n-openshell", "port_type": "openshell", "cli": "claude"})

    def test_hire_rejects_bad_requests_with_400_and_queues_nothing(self):
        bad = [
            {},
            {"name": 7},
            {"name": "Carol"},
            {"name": "123"},
            {"name": "host"},
            {"name": "all"},
            {"name": "carol", "cli": "vim"},
            {"name": "carol", "port_type": "api"},
            {"name": "carol", "effort": "max"},
            {"name": "carol", "provider": "Bad Name"},
            {"name": "carol", "model": "a\nb"},
            {"name": "carol", "port_type": "tmux", "model": "m"},
            {"name": "carol", "port_type": "openshell", "cwd": "/x"},
            {"name": "carol", "surprise": 1},
        ]
        for body in bad:
            with self.subTest(body=body):
                self.assertEqual(self.call("POST", "/agents", body)[0], 400)
        self.assertEqual(self.sent("StartAgent"), [])

    def test_hire_existing_agent_is_409(self):
        self.assertEqual(self.call("POST", "/agents", {"name": "bob"})[0], 409)
        self.assertEqual(self.sent("StartAgent"), [])

    # DELETE /agents/{agent}
    def test_retire_queues_stop_agent(self):
        status, body = self.call("DELETE", "/agents/bob")
        self.assertEqual(status, 202)
        self.assertEqual(body["agent"], "bob")
        frames = self.sent("StopAgent")
        self.assertEqual([f["payload"] for f in frames], [{"agent": "bob"}])
        self.assertEqual(frames[0]["l2"]["destination"], "host")

    def test_retire_refuses_system_unknown_and_non_colleague_agents(self):
        self.assertEqual(self.call("DELETE", "/agents/host")[0], 403)
        self.assertEqual(self.call("DELETE", "/agents/api")[0], 403)
        self.assertEqual(self.call("DELETE", "/agents/nobody")[0], 404)
        self.assertEqual(self.call("DELETE", "/agents/telegram")[0], 400)
        self.assertEqual(self.sent("StopAgent"), [])

    # GET /providers
    def test_providers_lists_names_without_token_values(self):
        listed = [{"name": "local", "url": "http://x:1", "model": "m", "small_model": None, "has_token": True}]
        with patch("modules.api.server.provider_config.list_providers", return_value=listed) as lp:
            status, body = self.call("GET", "/providers")
        self.assertEqual((status, body), (200, {"providers": listed}))
        lp.assert_called_once_with(TENANT)

    def test_providers_unreadable_store_is_a_generic_500(self):
        from lib.provider_config import ProviderConfigError

        with patch("modules.api.server.provider_config.list_providers", side_effect=ProviderConfigError("/secret/path bad")):
            status, body = self.call("GET", "/providers")
        self.assertEqual(status, 500)
        self.assertNotIn("/secret/path", json.dumps(body))

    # GET /messages
    def _feed(self, count):
        for n in range(count):
            record = {"ts": "t", "source": "alice", "destination": "bob", "text": f"m{n}"}
            self.redis.xadd(FEED, {"message": json.dumps(record)})

    def test_messages_pages_with_a_cursor(self):
        self._feed(3)
        status, body = self.call("GET", "/messages?limit=2")
        self.assertEqual(status, 200)
        self.assertEqual([m["text"] for m in body["messages"]], ["m0", "m1"])
        self.assertEqual(body["next_cursor"], body["messages"][-1]["cursor"])
        status, body = self.call("GET", f"/messages?after={body['next_cursor']}")
        self.assertEqual([m["text"] for m in body["messages"]], ["m2"])

    def test_messages_empty_feed_keeps_the_caller_cursor(self):
        self.assertEqual(self.call("GET", "/messages"), (200, {"messages": [], "next_cursor": None}))
        self.assertEqual(self.call("GET", "/messages?limit=0")[0], 422)

    def _stream(self, query="", headers=()):
        """Open /messages/stream, let it run briefly, return the bytes written."""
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
            "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET",
            "scheme": "http", "path": "/messages/stream", "raw_path": b"/messages/stream",
            "query_string": query.encode(),
            "headers": [(b"authorization", b"Bearer secret"), *headers],
            "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8080), "root_path": "",
        }

        async def run():
            task = asyncio.ensure_future(self.app(scope, receive, send))
            await asyncio.sleep(0.3)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        with patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.01):
            asyncio.run(run())
        return b"".join(chunks).decode()

    def test_messages_stream_replays_then_resumes_from_after_and_last_event_id(self):
        self._feed(3)
        full = self._stream()
        self.assertEqual([line for line in full.splitlines() if line.startswith("id: ")], ["id: 1-0", "id: 2-0", "id: 3-0"])
        self.assertIn("event: message", full)
        self.assertIn('"text": "m0"', full)
        by_query = self._stream("after=1-0")
        self.assertNotIn("id: 1-0", by_query)
        self.assertIn("id: 2-0", by_query)
        by_header = self._stream(headers=[(b"last-event-id", b"2-0")])
        self.assertEqual([line for line in by_header.splitlines() if line.startswith("id: ")], ["id: 3-0"])

    def test_messages_requires_the_api_token(self):
        self.assertEqual(request(self.app, "GET", "/messages")[0], 401)

    # GET /agents/{agent}/contexts/{context}
    def test_context_turns_are_readable_and_validated(self):
        memory = ChatMemory(self.redis, POD, TENANT, "bob", ttl_seconds_max=3600)
        with patch.object(ChatMemory, "read_turns", return_value=[{"role": "user", "text": "hi"}]) as read:
            status, body = self.call("GET", "/agents/bob/contexts/bgp-1")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"agent": "bob", "context": "bgp-1", "turns": [{"role": "user", "text": "hi"}]})
        read.assert_called_once_with("bgp-1")
        self.assertEqual(self.call("GET", "/agents/bob/contexts/Bad.Name")[0], 400)
        self.assertEqual(self.call("GET", "/agents/alice/contexts/x")[0], 404)
        self.assertEqual(self.call("GET", "/agents/nobody/contexts/x")[0], 404)
        del memory


class SwitchFeedTests(unittest.TestCase):
    def _switch(self, r):
        r.hashes[prefix("mesh", "office", resource="registry")].update({"alice": "tmux", "bob": "tmux", "carol": "tmux"})
        return Switch(r, pod="mesh", tenant="office", poll_seconds=1, kick=lambda *a: None)

    def _feed(self, r):
        key = prefix("mesh", "office", resource="feed")
        return [json.loads(fields["message"]) for _id, fields in r.streams.get(key, [])]

    def _run(self, r, destination, payload, **kw):
        switch = self._switch(r)
        send(r, pod="mesh", tenant="office", source="alice", destination=destination, payload=payload, **kw)
        with patch("core.service._emit_observation"), patch("core.service._log_observation"):
            switch.step(timeout=0)

    def test_message_forward_is_recorded_with_text_and_context(self):
        r = StreamRedis()
        self._run(r, "bob", {"text": "hello", "context": "c1"})
        (record,) = self._feed(r)
        self.assertEqual((record["source"], record["destination"], record["text"], record["context"]), ("alice", "bob", "hello", "c1"))
        self.assertTrue(record["ts"].endswith("Z"))
        self.assertTrue(record["stream_id"])

    def test_broadcast_records_one_entry_per_recipient(self):
        r = StreamRedis()
        self._run(r, "all", {"text": "hey"})
        self.assertEqual(sorted(m["destination"] for m in self._feed(r)), ["bob", "carol"])

    def test_non_message_kinds_are_not_recorded(self):
        r = StreamRedis()
        self._run(r, "bob", {}, kind="ListContexts")
        self.assertEqual(self._feed(r), [])

    def test_text_is_capped(self):
        r = StreamRedis()
        self._run(r, "bob", {"text": "x" * (Switch.FEED_TEXT_MAX + 50)})
        self.assertEqual(len(self._feed(r)[0]["text"]), Switch.FEED_TEXT_MAX)

    def test_feed_failure_never_blocks_delivery(self):
        r = StreamRedis()
        kicks = []
        r.hashes[prefix("mesh", "office", resource="registry")].update({"alice": "tmux", "bob": "tmux"})
        switch = Switch(r, pod="mesh", tenant="office", poll_seconds=1, kick=lambda *a: kicks.append(a))
        send(r, pod="mesh", tenant="office", source="alice", destination="bob", payload={"text": "hi"})
        with patch.object(StreamRedis, "xadd", side_effect=RuntimeError("down")), \
                patch("core.service._emit_observation"), patch("core.service._log_observation"):
            switch.step(timeout=0)
        self.assertEqual(len(kicks), 1)


class StreamRedis(test_channels.FakeRedis):
    def __init__(self):
        super().__init__()
        self.streams = {}

    def xadd(self, key, fields, maxlen=None, approximate=True):
        entries = self.streams.setdefault(key, [])
        entries.append((f"{len(entries) + 1}-0", fields))
        if maxlen and len(entries) > maxlen:
            del entries[:-maxlen]
        return entries[-1][0]


if __name__ == "__main__":
    unittest.main()
