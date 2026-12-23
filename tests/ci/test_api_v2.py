import asyncio
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.channels import send
from core.envelope import HEADER_WIDTH, build, encode
from core.keys import prefix
from lib.chat_memory import ChatMemory
from lib.coop_tokens import grant
from modules.api import server as server_module
from modules.api.server import ApiSettings, create_app
from test_api import FakeRedis, request
from test_api_webui import StreamRedis

TOKEN = "secret"
SECRET_URL_PW = "hunter2-url-password"
SECRET_TOKEN = "sk-live-0123456789"


class ProvidersApiTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name)
        env = patch.dict(os.environ, {"H_MESH_STATE_DIR": str(self.state)})
        env.start()
        self.addCleanup(env.stop)
        for key in [k for k in os.environ if k.startswith("PROVIDER_")]:
            os.environ.pop(key)
        self.app = create_app(
            settings=ApiSettings(pod="test", tenant="office", api_token=TOKEN), redis_client=FakeRedis()
        )

    def call(self, method, path, body=None):
        return request(self.app, method, path, token=TOKEN, body=body)

    def add(self, **overrides):
        body = {"name": "local", "url": "http://10.0.0.5:8000/v1/", "model": "m1", "token": SECRET_TOKEN}
        body.update(overrides)
        return self.call("POST", "/providers", body)

    def test_create_then_update_is_201_then_200_and_redacted(self):
        status, body = self.add()
        self.assertEqual(status, 201)
        self.assertEqual(
            body,
            {"name": "local", "url": "http://10.0.0.5:8000", "model": "m1", "small_model": None, "has_token": True, "existed": False},
        )
        status, body = self.add(model="m2", small_model="s2", token=None)
        self.assertEqual((status, body["existed"], body["has_token"], body["model"], body["small_model"]), (200, True, False, "m2", "s2"))

    def test_the_token_is_never_returned_or_listed(self):
        _, created = self.add()
        _, listed = self.call("GET", "/providers")
        for payload in (created, listed):
            self.assertNotIn(SECRET_TOKEN, json.dumps(payload))
        self.assertEqual([p["name"] for p in listed["providers"]], ["local"])
        self.assertTrue(listed["providers"][0]["has_token"])

    def test_bad_input_is_400_and_never_echoes_the_url_or_token(self):
        bad = [
            {"url": f"http://user:{SECRET_URL_PW}@host:1"},
            {"url": f"http://host:1/?key={SECRET_URL_PW}"},
            {"url": f"ftp://host/{SECRET_URL_PW}"},
            {"url": f"http://host name/{SECRET_URL_PW}"},
            {"url": 5},
            {"name": "Bad Name"},
            {"name": "123"},
            {"name": 7},
            {"model": ""},
            {"model": None},
            {"model": "a b"},
            {"token": f"{SECRET_TOKEN} extra"},
            {"token": f"{SECRET_TOKEN}\nx"},
            {"token": 5},
            {"surprise": 1},
            {f"http://u:{SECRET_URL_PW}@h/{SECRET_TOKEN}": 1},
        ]
        for overrides in bad:
            with self.subTest(overrides={k: type(v).__name__ for k, v in overrides.items()}):
                status, body = self.add(**overrides)
                self.assertEqual(status, 400)
                text = json.dumps(body)
                for secret in (SECRET_URL_PW, SECRET_TOKEN):
                    self.assertNotIn(secret, text)
        self.assertEqual(self.call("GET", "/providers")[1], {"providers": []})

    def test_delete_removes_and_unknown_or_invalid_names_are_refused(self):
        self.add()
        self.assertEqual(self.call("DELETE", "/providers/local"), (200, {"removed": "local"}))
        self.assertEqual(self.call("GET", "/providers")[1], {"providers": []})
        self.assertEqual(self.call("DELETE", "/providers/local")[0], 404)
        self.assertEqual(self.call("DELETE", "/providers/Bad_Name")[0], 400)
        self.assertEqual(self.call("DELETE", "/providers/123")[0], 400)

    def test_a_corrupt_store_is_a_generic_500(self):
        path = self.state / "office" / "providers.json"
        path.parent.mkdir(parents=True)
        path.write_text(f"{{not json {SECRET_TOKEN}")
        for status, body in (self.add(), self.call("DELETE", "/providers/local"), self.call("GET", "/providers")):
            self.assertEqual(status, 500)
            self.assertNotIn(SECRET_TOKEN, json.dumps(body))
            self.assertNotIn(str(path), json.dumps(body))


class RealRedisCase(unittest.TestCase):
    def setUp(self):
        self.r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        try:
            self.r.ping()
        except Exception:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.pod = "test"
        self.tenant = f"apiv2-{os.urandom(4).hex()}"
        registry = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(registry, mapping={"bob": "headless", "alice": "tmux", "api": "api", "shell": "openshell"})
        self.addCleanup(self.cleanup)
        self.app = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN), redis_client=self.r
        )

    def cleanup(self):
        keys = self.r.keys(prefix(self.pod, self.tenant) + ":*")
        if keys:
            self.r.delete(*keys)

    def call(self, method, path, body=None):
        return request(self.app, method, path, token=TOKEN, body=body)


class ContextSummaryTests(RealRedisCase):
    def test_summaries_report_turns_time_and_ttl_without_changing_storage(self):
        memory = ChatMemory(self.r, self.pod, self.tenant, "bob", ttl_seconds_max=3600)
        memory.write_turn("bgp", "user", "hi", 3600)
        memory.write_turn("bgp", "assistant", "yo", 3600)
        memory.write_turn("ospf", "user", "x", 3600)
        keys_before = sorted(self.r.keys(prefix(self.pod, self.tenant) + ":*"))
        summaries = {s["context"]: s for s in memory.list_chat_summaries()}
        self.assertEqual(sorted(summaries), ["bgp", "ospf"])
        self.assertEqual(summaries["bgp"]["turn_count"], 2)
        self.assertEqual(summaries["ospf"]["turn_count"], 1)
        self.assertRegex(summaries["bgp"]["updated_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertTrue(0 < summaries["bgp"]["ttl_seconds"] <= 3600)
        self.assertEqual(sorted(self.r.keys(prefix(self.pod, self.tenant) + ":*")), keys_before)

    def test_a_context_with_no_live_turn_has_no_updated_at(self):
        memory = ChatMemory(self.r, self.pod, self.tenant, "bob", ttl_seconds_max=3600)
        turn_key = memory.write_turn("gone", "user", "x", 3600)
        self.r.delete(turn_key)  # the turn expired; the index key is still there
        (summary,) = memory.list_chat_summaries()
        self.assertEqual((summary["context"], summary["turn_count"], summary["updated_at"]), ("gone", 0, None))

    def test_endpoint_adds_context_details_and_keeps_contexts(self):
        memory = ChatMemory(self.r, self.pod, self.tenant, "bob", ttl_seconds_max=3600)
        memory.write_turn("bgp", "user", "hi", 3600)
        status, body = self.call("GET", "/agents/bob/contexts")
        self.assertEqual(status, 200)
        self.assertEqual(body["contexts"], ["bgp"])
        self.assertEqual(body["agent"], "bob")
        (detail,) = body["context_details"]
        self.assertEqual(set(detail), {"context", "turn_count", "updated_at", "ttl_seconds"})
        self.assertEqual(self.call("GET", "/agents/bob/contexts")[1]["context_details"][0]["turn_count"], 1)


class DeliveryAndDeadTests(RealRedisCase):
    def test_delivery_status_follows_the_stream_id(self):
        stream_id = send(self.r, pod=self.pod, tenant=self.tenant, source="alice", destination="bob", payload={"text": "hi"})
        status, body = self.call("GET", f"/deliveries/{stream_id}")
        self.assertEqual(status, 200)
        self.assertEqual((body["stream_id"], body["state"]), (stream_id, "queued"))
        self.assertEqual([loc["stage"] for loc in body["locations"]], ["egress"])

    def test_unknown_stream_id_is_unknown_and_malformed_ids_are_400(self):
        self.assertEqual(self.call("GET", f"/deliveries/{'0' * 32}")[1]["state"], "unknown")
        for bad in ("short", "A" * 32, "g" * 32, "0" * 31, "0" * 33):
            self.assertEqual(self.call("GET", f"/deliveries/{bad}")[0], 400, bad)

    def test_a_broadcast_with_copies_at_different_stages_is_partial(self):
        frame = build("Message", "alice", "bob", {"text": "all hands"}, pod=self.pod, tenant=self.tenant)
        raw = encode(frame)
        self.r.rpush(prefix(self.pod, self.tenant, "bob", "ingress"), raw)
        self.r.rpush(prefix(self.pod, self.tenant, "alice", "dead"), raw)
        status, body = self.call("GET", f"/deliveries/{frame['stream_id']}")
        self.assertEqual((status, body["state"]), (200, "partial"))
        self.assertEqual(sorted(loc["stage"] for loc in body["locations"]), ["dead", "ingress"])

    def seed_dead(self):
        key = prefix(self.pod, self.tenant, "bob", "dead")
        frames = [
            encode(build("Message", "alice", "bob", {"text": f"msg {n}"}, pod=self.pod, tenant=self.tenant))
            for n in range(3)
        ]
        self.r.rpush(key, frames[0], b"\xff\xfenot an envelope", frames[1], frames[2])
        return frames

    def test_dead_letters_are_newest_first_bounded_and_survive_garbage(self):
        self.seed_dead()
        status, body = self.call("GET", "/agents/bob/dead")
        self.assertEqual(status, 200)
        self.assertEqual((body["agent"], body["depth"]), ("bob", 4))
        texts = [d["text"] for d in body["dead"]]
        self.assertEqual(texts, ["msg 2", "msg 1", None, "msg 0"])
        garbage = body["dead"][2]
        self.assertFalse(garbage["valid"])
        self.assertTrue(garbage["error"])
        self.assertEqual(body["dead"][0]["source"], "alice")
        self.assertEqual([d["position"] for d in body["dead"]], [0, 1, 2, 3])
        _, limited = self.call("GET", "/agents/bob/dead?limit=2")
        self.assertEqual([d["text"] for d in limited["dead"]], ["msg 2", "msg 1"])
        self.assertEqual(limited["depth"], 4)

    def test_dead_letter_text_is_capped_and_limits_are_validated(self):
        key = prefix(self.pod, self.tenant, "bob", "dead")
        self.r.rpush(key, encode(build("Message", "alice", "bob", {"text": "x" * 900}, pod=self.pod, tenant=self.tenant)))
        self.assertEqual(len(self.call("GET", "/agents/bob/dead")[1]["dead"][0]["text"]), 500)
        for bad in ("limit=0", "limit=201", "limit=x"):
            self.assertEqual(self.call("GET", f"/agents/bob/dead?{bad}")[0], 422, bad)
        self.assertEqual(self.call("GET", "/agents/nobody/dead")[0], 404)
        self.assertEqual(self.call("GET", "/agents/BAD_NAME/dead")[0], 404)
        self.assertEqual(self.call("GET", "/agents/alice/dead")[1], {"agent": "alice", "depth": 0, "dead": []})


def _tamper(frame_text: str, **body_changes) -> str:
    """The same frame with its JSON body rewritten (the header bytes stay as the switch stamped them)."""
    body = json.loads(frame_text[HEADER_WIDTH:])
    body.update(body_changes)
    return frame_text[:HEADER_WIDTH] + json.dumps(body, separators=(",", ":"))


class MalformedRecordTests(RealRedisCase):
    def frame(self, text="ok"):
        return build("Message", "alice", "bob", {"text": text}, pod=self.pod, tenant=self.tenant)

    def test_one_malformed_dead_letter_does_not_hide_its_neighbours(self):
        good = self.frame("good")
        raws = [
            encode(good),
            _tamper(encode(self.frame("odd reply")), in_reply_to=5),
            _tamper(encode(self.frame("spoof")), stream_id=7, correlation_id=[1], l2={"source": 3, "destination": None}),
            _tamper(encode(self.frame("kindless")), kind=["x"]),
            b"\xff\xfe",
            encode(self.frame("last")),
        ]
        self.r.rpush(prefix(self.pod, self.tenant, "bob", "dead"), *raws)
        status, body = self.call("GET", "/agents/bob/dead")
        self.assertEqual(status, 200)
        self.assertEqual(len(body["dead"]), 6)
        by_text = {d["text"]: d for d in body["dead"] if d.get("text")}
        self.assertEqual(by_text["good"]["stream_id"], good["stream_id"])
        self.assertEqual(by_text["odd reply"]["in_reply_to"], None)
        spoof = by_text["spoof"]
        self.assertTrue(spoof["valid"])
        self.assertEqual((spoof["source"], spoof["destination"]), ("alice", "bob"))
        self.assertRegex(spoof["stream_id"], r"^[0-9a-f]{32}$")
        self.assertEqual(sum(1 for d in body["dead"] if not d["valid"]), 2)  # kindless + bytes
        self.assertEqual(by_text["last"]["position"], 0)

    def test_a_feed_record_with_non_text_fields_is_nulled_not_fatal(self):
        key = prefix(self.pod, self.tenant, resource="feed")
        self.r.xadd(key, {"message": json.dumps({"ts": "t", "source": "alice", "destination": "bob", "text": "fine"})})
        self.r.xadd(key, {"message": json.dumps({"ts": 1, "stream_id": 5, "in_reply_to": [1], "text": {"x": 1}, "source": "alice"})})
        status, body = self.call("GET", "/messages")
        self.assertEqual(status, 200)
        self.assertEqual([m["text"] for m in body["messages"]], ["fine", None])
        self.assertEqual(body["messages"][1]["in_reply_to"], None)

    def feed(self, *values):
        key = prefix(self.pod, self.tenant, resource="feed")
        return [self.r.xadd(key, {"message": v}) for v in values]

    @staticmethod
    def good(text):
        return json.dumps({"ts": "t", "source": "alice", "destination": "bob", "text": text})

    def stream(self, query="", seconds=0.6):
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
            "query_string": query.encode(), "headers": [(b"authorization", b"Bearer secret")],
            "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8080), "root_path": "",
        }

        async def run():
            task = asyncio.ensure_future(self.app(scope, receive, send))
            await asyncio.sleep(seconds)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        with patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.01):
            asyncio.run(run())
        return b"".join(chunks).decode()

    def test_the_feed_survives_undecodable_null_and_array_entries(self):
        ids = self.feed(self.good("one"), b"\xff\xfe{", "null", "[1, 2]", '"text"', self.good("two"))
        status, body = self.call("GET", "/messages")
        self.assertEqual(status, 200)
        self.assertEqual([m["text"] for m in body["messages"]], ["one", "two"])
        self.assertEqual(body["next_cursor"], ids[-1].decode())
        sse = self.stream()
        self.assertNotIn("event: error", sse)
        self.assertEqual([line for line in sse.splitlines() if line.startswith("id: ")], [f"id: {ids[0].decode()}", f"id: {ids[-1].decode()}"])

    def test_a_page_of_bad_entries_advances_the_cursor_instead_of_stalling(self):
        ids = self.feed(*[b"\xff"] * 3, "null", self.good("late"))
        status, first = self.call("GET", "/messages?limit=2")
        self.assertEqual((status, first["messages"]), (200, []))
        self.assertEqual(first["next_cursor"], ids[1].decode())
        _, second = self.call("GET", f"/messages?limit=2&after={first['next_cursor']}")
        self.assertEqual(second["messages"], [])
        self.assertEqual(second["next_cursor"], ids[3].decode())
        _, third = self.call("GET", f"/messages?limit=2&after={second['next_cursor']}")
        self.assertEqual([m["text"] for m in third["messages"]], ["late"])
        # a clean feed still pages by limit/after: full page, then the remainder
        self.feed(self.good("m0"), self.good("m1"), self.good("m2"))
        _, page = self.call("GET", f"/messages?limit=2&after={third['next_cursor']}")
        self.assertEqual([m["text"] for m in page["messages"]], ["m0", "m1"])
        self.assertEqual(page["next_cursor"], page["messages"][-1]["cursor"])
        _, rest = self.call("GET", f"/messages?after={page['next_cursor']}")
        self.assertEqual([m["text"] for m in rest["messages"]], ["m2"])

    def test_sse_reads_past_a_full_page_of_bad_entries(self):
        self.feed(*["[1]"] * 150)
        (good_id,) = self.feed(self.good("after the storm"))
        sse = self.stream()
        self.assertIn(f"id: {good_id.decode()}", sse)
        self.assertIn("after the storm", sse)
        self.assertNotIn("event: error", sse)

    def test_sse_applies_the_same_field_cleanup_as_rest(self):
        self.feed(json.dumps({"ts": 1, "stream_id": 5, "in_reply_to": [1], "text": {"x": 1}, "source": "alice"}))
        sse = self.stream()
        data = next(line for line in sse.splitlines() if line.startswith("data: "))
        record = json.loads(data[len("data: "):])
        self.assertEqual((record["text"], record["in_reply_to"], record["stream_id"]), (None, None, None))

    def test_the_switch_feed_reads_identity_from_the_header_and_nulls_a_bad_reply_id(self):
        from core.service import Switch

        r = StreamRedis()
        frame = self.frame("hello")
        raw = _tamper(encode(frame), in_reply_to=5, stream_id=7, l2={"source": "mallory", "destination": "x"})
        switch = Switch(r, pod=self.pod, tenant=self.tenant, poll_seconds=1, kick=lambda *a: None)
        switch._record_feed(raw, ["bob"])
        (record,) = [json.loads(f["message"]) for _id, f in r.streams[prefix(self.pod, self.tenant, resource="feed")]]
        self.assertEqual(
            (record["stream_id"], record["source"], record["in_reply_to"], record["destination"]),
            (frame["stream_id"], "alice", None, "bob"),
        )


class UsageTests(RealRedisCase):
    def seed(self):
        stream = prefix(self.pod, self.tenant, resource="usage")
        for agent, ts, tokens in (("alice", "2026-01-01T00:00:00Z", 1000), ("alice", "2026-06-01T00:00:00Z", 500)):
            self.r.xadd(stream, {"usage": json.dumps({
                "agent": agent, "cli": "claude", "model": "unpriced-model", "ts": ts,
                "input": tokens, "cache_read": 0, "cache_write": 0, "output": 10,
            })})
        key = prefix(self.pod, self.tenant, agent="bob", resource="headless.usage")
        for n, ts in ((2, "2026-06-02T00:00:00Z"), (1, "2026-01-02T00:00:00Z")):  # newest first
            self.r.rpush(key, json.dumps({
                "ts": ts, "agent": "bob", "cli": "claude", "model": "m", "run_id": f"run-{n}",
                "usage": {"input_tokens": 3 * n, "output_tokens": 2}, "usage_is_incomplete": n == 1,
            }))
        self.r.rpush(key, "{not json")

    def test_office_usage_matches_the_cli_data_and_adds_by_agent(self):
        self.seed()
        status, body = self.call("GET", "/usage")
        self.assertEqual(status, 200)
        (row,) = body["rows"]
        self.assertEqual((row["agent"], row["input"], row["output"], row["unpriced"], row["usd"]), ("alice", 1500, 20, True, None))
        (headless,) = body["headless"]
        self.assertEqual((headless["agent"], headless["runs"], headless["usage"]), ("bob", 2, {"input_tokens": 9, "output_tokens": 4}))
        self.assertTrue(headless["usage_is_incomplete"])
        self.assertEqual(body["total_usd"], 0)
        self.assertEqual(
            body["by_agent"], [{"agent": "alice", "usd": 0.0, "headless_runs": 0}, {"agent": "bob", "usd": 0.0, "headless_runs": 2}]
        )
        from modules.office.usage_report import collect_usage

        report = collect_usage(self.r, self.pod, self.tenant)
        self.assertEqual(body["rows"], report["rows"])
        self.assertEqual(body["headless"], report["headless"])

    def test_since_filters_and_a_bad_timestamp_is_400(self):
        self.seed()
        _, body = self.call("GET", "/usage?since=2026-03-01T00:00:00Z")
        self.assertEqual(body["rows"][0]["input"], 500)
        self.assertEqual(body["headless"][0]["runs"], 1)
        for bad in ("yesterday", "2026-13-45", "x" * 40):
            self.assertEqual(self.call("GET", f"/usage?since={bad}")[0], 400, bad)

    def test_malformed_usage_records_are_skipped_beside_valid_ones(self):
        stream = prefix(self.pod, self.tenant, resource="usage")
        good = {"agent": "alice", "cli": "claude", "model": "unpriced-model", "ts": "2026-06-01T00:00:00Z",
                "input": 7, "cache_read": 0, "cache_write": 0, "output": 1}
        bad_records = [
            b"{\"agent\": \"alice\", \"model\": \"\xff\xfe\"}",
            json.dumps({**good, "model": ["unhashable"]}),
            json.dumps({**good, "agent": {"x": 1}}),
            json.dumps({**good, "input": "abc"}),
            json.dumps({**good, "output": [1]}),
            json.dumps({**good, "rate_limits": "oops"}),  # valid; the odd rate_limits is ignored
            '{"agent": "alice", "cli": "claude", "model": "m", "input": NaN}',
            "[1, 2]",
            "not json",
        ]
        self.r.xadd(stream, {"usage": json.dumps(good)})
        for raw in bad_records:
            self.r.xadd(stream, {"usage": raw})
        self.r.xadd(stream, {"usage": json.dumps(good)})
        key = prefix(self.pod, self.tenant, agent="bob", resource="headless.usage")
        self.r.rpush(
            key,
            json.dumps({"cli": "claude", "model": ["x"], "usage": {"input_tokens": 100}}),
            '{"cli": "claude", "model": "m", "usage": {"input_tokens": NaN}}',
            json.dumps({"cli": ["claude"], "model": "m", "usage": {"input_tokens": 100}}),
            json.dumps({"cli": "claude", "model": "m", "usage": {"input_tokens": 4, "bad": "x", "worse": None}}),
            b"\xff",
        )
        status, body = self.call("GET", "/usage")
        self.assertEqual(status, 200)
        (row,) = body["rows"]  # the undecodable record is skipped, not lossily decoded
        self.assertEqual((row["input"], row["output"]), (21, 3))  # two good + the one with odd rate_limits
        self.assertNotIn("rate_limits", row)
        (headless,) = body["headless"]
        self.assertEqual((headless["runs"], headless["usage"]), (1, {"input_tokens": 4}))

    def test_malformed_rate_limits_and_huge_numbers_keep_valid_rows_and_never_crash_the_cli(self):
        from contextlib import redirect_stdout
        from modules.office import cli

        stream = prefix(self.pod, self.tenant, resource="usage")
        base = {"cli": "codex", "model": "unpriced", "cache_read": 0, "cache_write": 0, "output": 1}
        good_limits = {"primary": {"used_percent": 42}, "plan_type": "plus"}
        for agent, limits in (
            ("a-good", good_limits),
            ("a-str-primary", {"primary": "oops"}),
            ("a-text-percent", {"primary": {"used_percent": "n/a"}}),
            ("a-list-secondary", {"secondary": [1]}),
            ("a-plan-num", {"plan_type": 5}),
            ("a-limits-str", "nope"),
        ):
            self.r.xadd(stream, {"usage": json.dumps({**base, "agent": agent, "input": 5, "rate_limits": limits})})
        for agent, input_value in (("b-huge-int", "1" + "0" * 400), ("b-huge-float", "1e300"), ("b-neg", "-" + "9" * 40)):
            self.r.xadd(stream, {"usage": f'{{"agent": "{agent}", "cli": "c", "model": "m", "input": {input_value}}}'})
        self.r.rpush(
            prefix(self.pod, self.tenant, agent="bob", resource="headless.usage"),
            '{"cli": "claude", "model": "m", "usage": {"input_tokens": 3, "huge": ' + "9" * 400 + "}}",
            json.dumps({"cli": "claude", "model": "m", "usage": {"input_tokens": 4}}),
        )
        status, body = self.call("GET", "/usage")
        self.assertEqual(status, 200)
        by_agent = {row["agent"]: row for row in body["rows"]}
        self.assertEqual(sorted(by_agent), ["a-good", "a-limits-str", "a-list-secondary", "a-plan-num", "a-str-primary", "a-text-percent"])
        self.assertTrue(all(row["input"] == 5 for row in by_agent.values()))
        self.assertIn("rate_limits", by_agent["a-good"])
        self.assertNotIn("rate_limits", by_agent["a-str-primary"])
        (headless,) = body["headless"]
        self.assertEqual((headless["runs"], headless["usage"]), (2, {"input_tokens": 7}))
        for argv in ([], ["--json"]):
            out = io.StringIO()
            with patch.object(cli, "_context", return_value=(self.r, self.pod, self.tenant, "alice")), redirect_stdout(out):
                cli._usage_command(argv)
            text = out.getvalue()
            self.assertIn("a-str-primary", text)
            self.assertNotIn("b-huge", text)
        out = io.StringIO()
        with patch.object(cli, "_context", return_value=(self.r, self.pod, self.tenant, "alice")), redirect_stdout(out):
            cli._usage_command([])
        self.assertIn("42% (plus)", out.getvalue())

    def test_agent_usage_drops_huge_counters_but_keeps_the_run_and_the_totals(self):
        key = prefix(self.pod, self.tenant, agent="bob", resource="headless.usage")
        self.r.rpush(
            key,
            '{"run_id": "big", "usage": {"input_tokens": ' + "7" * 400 + ', "output_tokens": 1e300}}',
            json.dumps({"run_id": "ok", "usage": {"input_tokens": 2}}),
        )
        status, body = self.call("GET", "/agents/bob/usage")
        self.assertEqual(status, 200)
        self.assertEqual([r["run_id"] for r in body["runs"]], ["big", "ok"])
        self.assertEqual(body["summary"]["usage"], {"input_tokens": 2})

    def test_the_cli_prints_the_same_report_without_crashing(self):
        from contextlib import redirect_stdout
        from modules.office import cli

        self.seed()
        self.r.xadd(prefix(self.pod, self.tenant, resource="usage"), {"usage": json.dumps({"agent": "alice", "model": ["x"], "input": "q"})})
        for argv in ([], ["--json"]):
            out = io.StringIO()
            with patch.object(cli, "_context", return_value=(self.r, self.pod, self.tenant, "alice")), redirect_stdout(out):
                cli._usage_command(argv)
            self.assertIn("alice", out.getvalue())
            self.assertIn("bob", out.getvalue())

    def test_since_near_the_datetime_bounds_is_400_not_500(self):
        self.seed()
        for bad in ("0001-01-01T00:00:00%2B23:59", "9999-12-31T23:59:59-23:59"):
            self.assertEqual(self.call("GET", f"/usage?since={bad}")[0], 400, bad)
        # a record stamped near the bound is kept, not fatal
        stream = prefix(self.pod, self.tenant, resource="usage")
        self.r.xadd(stream, {"usage": json.dumps({"agent": "alice", "cli": "c", "model": "m", "ts": "0001-01-01T00:00:00+23:59", "input": 1})})
        self.assertEqual(self.call("GET", "/usage?since=2026-01-01T00:00:00Z")[0], 200)

    def test_agent_usage_skips_nan_and_unreadable_runs(self):
        key = prefix(self.pod, self.tenant, agent="bob", resource="headless.usage")
        self.r.rpush(
            key, '{"run_id": "bad", "usage": {"input_tokens": NaN}}', b"\xff",
            '{"run_id": "huge", "usage": {"input_tokens": 1e999}}',
            json.dumps({"run_id": "ok", "usage": {"input_tokens": 2, "weird": [1], "text": "x"}}),
        )
        status, body = self.call("GET", "/agents/bob/usage")
        self.assertEqual(status, 200)
        self.assertEqual([run["run_id"] for run in body["runs"]], ["ok"])
        self.assertEqual(body["summary"]["usage"], {"input_tokens": 2})

    def test_agent_usage_lists_raw_runs_newest_first_with_summary(self):
        self.seed()
        status, body = self.call("GET", "/agents/bob/usage")
        self.assertEqual(status, 200)
        self.assertEqual([run["run_id"] for run in body["runs"]], ["run-2", "run-1"])
        self.assertEqual(body["summary"], {"runs": 2, "usage": {"input_tokens": 9, "output_tokens": 4}, "usage_is_incomplete": True})
        _, limited = self.call("GET", "/agents/bob/usage?limit=1")
        self.assertEqual([run["run_id"] for run in limited["runs"]], ["run-2"])
        self.assertFalse(limited["summary"]["usage_is_incomplete"])

    def test_agent_usage_validates_the_agent_and_limit(self):
        self.assertEqual(self.call("GET", "/agents/nobody/usage")[0], 404)
        self.assertEqual(self.call("GET", "/agents/alice/usage")[1]["summary"], {"runs": 0, "usage": {}, "usage_is_incomplete": False})
        for bad in ("limit=0", "limit=501"):
            self.assertEqual(self.call("GET", f"/agents/bob/usage?{bad}")[0], 422, bad)


class CoopAndOpenApiTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.redis.registry.update({"coop-a": "api", "bob": "headless"})
        self.app = create_app(
            settings=ApiSettings(pod="test", tenant="office", api_token=TOKEN), redis_client=self.redis
        )

    def test_every_new_route_is_403_for_a_cooperation_token(self):
        _, coop = grant(self.redis, "test", "office", "coop-a")
        stream_id = "0" * 32
        calls = [
            ("POST", "/agents", {"name": "carol"}),
            ("DELETE", "/agents/bob", None),
            ("GET", "/providers", None),
            ("POST", "/providers", {"name": "x", "url": "http://h:1", "model": "m"}),
            ("DELETE", "/providers/x", None),
            ("GET", "/messages", None),
            ("GET", "/messages/stream", None),
            ("GET", "/agents/bob/contexts", None),
            ("GET", "/agents/bob/contexts/c1", None),
            ("GET", f"/deliveries/{stream_id}", None),
            ("GET", "/agents/bob/dead", None),
            ("GET", "/usage", None),
            ("GET", "/agents/bob/usage", None),
        ]
        for method, path, body in calls:
            with self.subTest(method=method, path=path):
                self.assertEqual(request(self.app, method, path, token=coop, body=body)[0], 403)

    def test_openapi_is_3_1_with_typed_schemas_for_the_wave_1_routes(self):
        status, spec = request(self.app, "GET", "/openapi.json", token=TOKEN)
        self.assertEqual(status, 200)
        self.assertTrue(spec["openapi"].startswith("3.1"))
        expected = {
            ("get", "/health"), ("get", "/whoami"), ("get", "/agents"), ("post", "/agents"),
            ("delete", "/agents/{agent}"), ("get", "/providers"), ("post", "/providers"),
            ("delete", "/providers/{name}"), ("get", "/messages"), ("get", "/agents/{agent}/contexts"),
            ("get", "/agents/{agent}/contexts/{context}"), ("get", "/deliveries/{stream_id}"),
            ("get", "/agents/{agent}/dead"), ("get", "/usage"), ("get", "/agents/{agent}/usage"),
        }
        present = {(method, path) for path, ops in spec["paths"].items() for method in ops}
        self.assertTrue(expected <= present, expected - present)
        for method, path in sorted(expected):
            ok = next(code for code in spec["paths"][path][method]["responses"] if code.startswith("2"))
            schema = spec["paths"][path][method]["responses"][ok]["content"]["application/json"]["schema"]
            self.assertIn("$ref", schema, (method, path))
        schemas = spec["components"]["schemas"]
        for name in ("AgentsResponse", "HireRequest", "HireResponse", "ProviderWriteRequest", "ProviderWriteResponse",
                     "ContextsResponse", "DeliveryResponse", "DeadLettersResponse", "UsageResponse", "AgentUsageResponse",
                     "MessagesResponse", "WhoamiResponse"):
            self.assertIn(name, schemas)
        self.assertEqual(schemas["ContextsResponse"]["required"], ["agent", "contexts", "context_details"])
        for path, name in (("/agents", "HireRequest"), ("/providers", "ProviderWriteRequest")):
            ref = spec["paths"][path]["post"]["requestBody"]["content"]["application/json"]["schema"]
            self.assertEqual(ref, {"$ref": f"#/components/schemas/{name}"})
        self.assertEqual(schemas["HireRequest"]["required"], ["name"])
        self.assertFalse(schemas["HireRequest"]["additionalProperties"])
        self.assertEqual(sorted(schemas["ProviderWriteRequest"]["required"]), ["model", "name", "url"])

        paths = spec["paths"]
        # Wave 3 routes and their request/response models
        for path, methods in (
            ("/documents", {"get", "post"}),
            ("/documents/{ref}", {"get"}),
            ("/documents/{ref}/raw", {"get"}),
            ("/coops", {"get", "post"}),
            ("/coops/{token_id}", {"delete"}),
            ("/offices", {"get", "post"}),
            ("/offices/{name}", {"delete"}),
            ("/agents/{agent}/board", {"get", "post"}),
            ("/agents/{agent}/board/{ticket_id}", {"patch", "delete"}),
        ):
            self.assertIn(path, paths, path)
            self.assertTrue(methods <= set(paths[path]), (path, sorted(paths[path])))
        for name in (
            "DocumentCreateRequest", "DocumentCreateResponse", "DocumentsListResponse", "DocumentDetailResponse",
            "CoopGrantRequest", "CoopsListResponse", "CoopGrantResponse", "CoopRevokeResponse",
            "OfficeWriteRequest", "OfficesListResponse", "OfficeInfo", "OfficeRemoveResponse",
            "BoardTicketCreateRequest", "BoardTicketQueuedResponse", "BoardTicketPatchRequest",
            "BoardTicketMutationResponse", "BoardTicketDeleteResponse",
        ):
            self.assertIn(name, schemas, name)
        # the raw document body is octet-stream only
        raw_200 = paths["/documents/{ref}/raw"]["get"]["responses"]["200"]
        self.assertEqual(set(raw_200["content"]), {"application/octet-stream"})
        # run cancel: typed 202 with the fixed status literal
        cancel = paths["/agents/{agent}/runs/{run_id}/cancel"]["post"]["responses"]["202"]
        self.assertEqual(
            cancel["content"]["application/json"]["schema"], {"$ref": "#/components/schemas/RunCancelResponse"}
        )
        cancel_status = schemas["RunCancelResponse"]["properties"]["status"]
        self.assertEqual(cancel_status.get("const", (cancel_status.get("enum") or [None])[0]), "cancel_requested")
        # AG-UI: typed request, SSE response, required message fields
        agui = paths["/agents/{agent}/ag-ui"]["post"]
        self.assertEqual(
            agui["requestBody"]["content"]["application/json"]["schema"],
            {"$ref": "#/components/schemas/RunAgentInput"},
        )
        self.assertIn("text/event-stream", agui["responses"]["200"]["content"])
        self.assertTrue({"id", "role"} <= set(schemas["AgUiMessage"]["required"]))
        # capabilities
        self.assertEqual(
            paths["/capabilities"]["get"]["responses"]["200"]["content"]["application/json"]["schema"],
            {"$ref": "#/components/schemas/CapabilitiesResponse"},
        )
        for name in ("CapabilitiesResponse", "TargetCapabilities", "CapabilityGrants", "CapabilityLimits"):
            self.assertIn(name, schemas, name)
        # paused is a required boolean on both agent models
        for name in ("AgentDetail", "AgentStatusResponse"):
            self.assertEqual(schemas[name]["properties"]["paused"]["type"], "boolean", name)
            self.assertIn("paused", schemas[name]["required"], name)

        def refs(node):
            if isinstance(node, dict):
                for key, value in node.items():
                    if key == "$ref":
                        yield value
                    else:
                        yield from refs(value)
            elif isinstance(node, list):
                for item in node:
                    yield from refs(item)

        for ref in set(refs(spec)):  # every route's schema reference resolves
            target = spec
            for part in ref.removeprefix("#/").split("/"):
                target = target[part]

    def test_existing_json_shapes_are_unchanged(self):
        def get(path):
            return request(self.app, "GET", path, token=TOKEN)[1]

        self.assertEqual(get("/health"), {"status": "ok"})
        self.assertEqual(get("/whoami"), {"office": "test/office", "participant": None, "kinds": ["*"], "api": 1})
        self.assertEqual(sorted(get("/agents")), ["agent_details", "agents", "events_cursor", "lead"])
        status = get("/agents/bob")
        self.assertEqual(sorted(status), ["agent", "cluster", "context", "delivery_unverified", "depths", "events_cursor", "ingress_stalled", "lead", "paused", "port_type", "presence", "switching"])
        self.assertEqual(sorted(status["depths"]), ["dead", "egress", "ingress"])


if __name__ == "__main__":
    unittest.main()
