"""The telegram-office API contract: Idempotency-Key, SSE replay gaps, presence passthrough
and the read-only delivery trace. Every test runs on a real Redis in a throwaway tenant."""

import asyncio
import json
import os
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import quote
from uuid import uuid4

import redis

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import build, encode
from core.keys import prefix
from lib.coop_tokens import grant
from modules.api import idempotency
from modules.api import server as server_module
from modules.api.server import ApiSettings, create_app
from tests.test_api import FakeRedis
from tests.test_api_v2_wave3 import raw_request

TOKEN = "secret"
POD = "test"


def make_client():
    """The real Redis of the runner, or None when there is none."""
    client = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
    try:
        client.ping()
    except Exception:
        return None
    return client


def open_stream(app, path, *, headers=(), seconds=0.25):
    """GET an SSE route on the real ASGI app: (status, body bytes). An error answer ends at once;
    a 200 stream is read for `seconds` and then dropped, as a client closing it would."""
    status = 0
    chunks = []
    first = True

    async def receive():
        nonlocal first
        if first:
            first = False
            return {"type": "http.request", "body": b"", "more_body": False}
        await asyncio.sleep(3600)

    async def send(message):
        nonlocal status
        if message["type"] == "http.response.start":
            status = message["status"]
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    path_only, _, query = path.partition("?")
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET", "scheme": "http",
        "path": path_only, "raw_path": path_only.encode(), "query_string": query.encode(),
        "headers": [(b"authorization", f"Bearer {TOKEN}".encode()), *headers],
        "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8080), "root_path": "",
    }

    async def run():
        task = asyncio.ensure_future(app(scope, receive, send))
        await asyncio.wait({task}, timeout=seconds)
        if not task.done():
            task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    with patch.object(server_module, "SSE_POLL_INTERVAL_S", 0.01):
        asyncio.run(run())
    return status, b"".join(chunks)


def post_with_header_pairs(app, path, body, pairs):
    """POST with raw (name, value) header pairs, so a header can be sent twice."""
    status = 0
    chunks = []
    payload = json.dumps(body).encode()
    sent = False

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": payload, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        nonlocal status
        if message["type"] == "http.response.start":
            status = message["status"]
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST", "scheme": "http",
        "path": path, "raw_path": path.encode(), "query_string": b"",
        "headers": [(b"authorization", f"Bearer {TOKEN}".encode()), (b"content-type", b"application/json"),
                    *[(k.lower().encode(), v.encode()) for k, v in pairs]],
        "client": ("127.0.0.1", 1234), "server": ("127.0.0.1", 8080), "root_path": "",
    }
    asyncio.run(app(scope, receive, send))
    return status, json.loads(b"".join(chunks))


class TelegramOfficeCase(unittest.TestCase):
    def setUp(self):
        self.r = make_client()
        if self.r is None:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.pod = POD
        self.tenant = f"tgoffice-{uuid4().hex[:10]}"
        self.addCleanup(self._cleanup)
        self.r.hset(prefix(self.pod, self.tenant, resource="registry"), mapping={
            "api": "api", "telegram": "api", "coop-a": "api", "alice": "tmux", "bob": "headless",
        })
        self.app = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN), redis_client=self.r
        )

    def _cleanup(self):
        keys = self.r.keys(prefix(self.pod, self.tenant) + ":*")
        if keys:
            self.r.delete(*keys)
        self.r.close()

    def key(self, agent=None, resource=None):
        return prefix(self.pod, self.tenant, agent=agent, resource=resource)

    def call(self, method, path, body=None, *, token=TOKEN, headers=None):
        code, response_headers, raw = raw_request(self.app, method, path, token=token, body=body, headers=headers)
        return code, raw

    def jcall(self, method, path, body=None, *, token=TOKEN, headers=None):
        code, raw = self.call(method, path, body, token=token, headers=headers)
        return code, (json.loads(raw) if raw else None)

    def post(self, agent, body, key=None, *, token=TOKEN, extra=None):
        headers = dict(extra or {})
        if key is not None:
            headers["Idempotency-Key"] = key
        return self.jcall("POST", f"/agents/{agent}/envelopes", body, token=token, headers=headers)

    def egress_depth(self, agent="api"):
        return self.r.llen(self.key(agent, "egress"))

    def idem_keys(self):
        return self.r.keys(self.key() + ":idem.*")


class IdempotencyKeyTests(TelegramOfficeCase):
    def test_a_retry_with_the_same_key_returns_the_original_202_and_sends_once(self):
        first = self.post("alice", {"text": "hello"}, "retry-1")
        again = self.post("alice", {"text": "hello"}, "retry-1")
        self.assertEqual(first[0], 202)
        self.assertEqual(again, first)
        self.assertEqual(set(first[1]), {"stream_id", "correlation_id"})
        self.assertEqual(self.egress_depth(), 1)

    def test_without_a_key_every_post_is_a_new_message(self):
        one = self.post("alice", {"text": "hello"})
        two = self.post("alice", {"text": "hello"})
        self.assertNotEqual(one[1]["stream_id"], two[1]["stream_id"])
        self.assertEqual(self.egress_depth(), 2)
        self.assertEqual(self.idem_keys(), [])

    def test_the_same_request_in_another_spelling_is_still_the_same_request(self):
        first = self.post("alice", {"text": "hello"}, "spelling")
        sugar_free = self.post("alice", {"kind": "Message", "payload": {"text": "hello"}}, "spelling")
        qualified = self.post(f"{self.pod}:{self.tenant}:alice", {"text": "hello"}, "spelling")
        self.assertEqual(sugar_free, first)
        self.assertEqual(qualified, first)
        self.assertEqual(self.egress_depth(), 1)

    def test_a_different_payload_target_or_kind_under_the_same_key_is_409(self):
        self.assertEqual(self.post("alice", {"text": "hello"}, "k")[0], 202)
        for label, agent, body in (
            ("payload", "alice", {"text": "something else"}),
            ("target", "bob", {"text": "hello"}),
            ("kind", "alice", {"kind": "Command", "payload": {"text": "hello"}}),
        ):
            with self.subTest(changed=label):
                code, body = self.post(agent, body, "k")
                self.assertEqual(code, 409)
                self.assertIn("idempotency key conflict", body["detail"])
        self.assertEqual(self.egress_depth(), 1)

    def test_a_different_sender_identity_under_the_same_key_is_not_a_replay(self):
        as_api = self.post("alice", {"text": "hello"}, "who")
        as_telegram = self.post("alice", {"text": "hello", "as": "telegram"}, "who")
        self.assertEqual((as_api[0], as_telegram[0]), (202, 202))
        self.assertNotEqual(as_api[1]["stream_id"], as_telegram[1]["stream_id"])

    def test_invalid_keys_are_400_and_send_nothing(self):
        for label, key in (
            ("empty", ""), ("space", "has space"), ("tab", "tab\there"), ("control", "ctl\x01"),
            ("overlong", "k" * 129), ("non-ascii", "kéy"),
        ):
            with self.subTest(key=label):
                code, body = self.post("alice", {"text": "hello"}, key)
                self.assertEqual(code, 400)
                self.assertIn("Idempotency-Key", body["detail"])
        self.assertEqual(self.egress_depth(), 0)
        self.assertEqual(self.idem_keys(), [])

    def test_a_key_sent_twice_is_400_even_when_both_values_agree(self):
        for pairs in ((("Idempotency-Key", "dup"), ("Idempotency-Key", "dup")),
                      (("Idempotency-Key", "one"), ("Idempotency-Key", "two"))):
            with self.subTest(values=[v for _, v in pairs]):
                code, body = post_with_header_pairs(self.app, "/agents/alice/envelopes", {"text": "x"}, pairs)
                self.assertEqual(code, 400)
                self.assertIn("once", body["detail"])
        self.assertEqual(self.egress_depth(), 0)
        self.assertEqual(self.idem_keys(), [])

    def test_a_failure_after_the_message_was_queued_keeps_the_key_so_a_retry_cannot_duplicate(self):
        from modules.api.server import send as real_send

        def queue_then_lose_the_reply(*args, **kwargs):
            real_send(*args, **kwargs)
            raise redis.exceptions.ConnectionError("connection reset by peer")

        with patch.object(server_module, "send", queue_then_lose_the_reply):
            with self.assertRaises(redis.exceptions.ConnectionError):
                self.post("alice", {"text": "hello"}, "unknown-outcome")
        self.assertEqual(self.egress_depth(), 1)
        self.assertEqual(len(self.idem_keys()), 1)
        code, body = self.post("alice", {"text": "hello"}, "unknown-outcome")
        self.assertEqual(code, 409)
        self.assertIn("still in progress", body["detail"])
        self.assertEqual(self.egress_depth(), 1)  # the retry queued nothing

    def test_a_refused_signature_attachment_or_oversize_leaves_no_reservation(self):
        published = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN, api_published=True),
            redis_client=self.r,
        )
        code, _, _ = raw_request(
            published, "POST", "/agents/alice/envelopes", token=TOKEN,
            body={"text": "hi", "as": "telegram"}, headers={"Idempotency-Key": "unsigned"},
        )
        self.assertEqual(code, 401)  # `as` on a published door needs kid/sig
        for label, body in (
            ("attachment", {"kind": "Attachment", "payload": {"filename": "x"}}),
            ("oversize", {"text": "x" * 1_100_000}),
        ):
            with self.subTest(case=label):
                code, _ = self.post("alice", body, f"refused-{label}")
                self.assertEqual(code, 422)
        self.assertEqual(self.idem_keys(), [])
        self.assertEqual(self.egress_depth(), 0)

    def test_the_longest_key_and_every_printable_character_are_accepted(self):
        for key in ("k" * 128, "!~#$%&'()*+,-./:;<=>?@[\\]^_`{|}"):
            with self.subTest(length=len(key)):
                self.assertEqual(self.post("alice", {"text": "hello"}, key)[0], 202)

    def test_a_rejected_request_never_reserves_the_key(self):
        cases = (
            ("unknown agent", "nobody", {"text": "x"}, TOKEN),
            ("bad as", "alice", {"text": "x", "as": "alice"}, TOKEN),
            ("no token", "alice", {"text": "x"}, None),
        )
        for label, agent, body, token in cases:
            with self.subTest(case=label):
                code, _ = self.post(agent, body, "never-reserved", token=token)
                self.assertIn(code, (401, 404, 422))
                self.assertEqual(self.idem_keys(), [])
        self.assertEqual(self.post("alice", {"text": "x"}, "never-reserved")[0], 202)

    def test_a_pre_enqueue_failure_releases_the_key_so_a_corrected_payload_can_retry(self):
        code, _ = self.post("alice", {"kind": "Message", "payload": "not an object"}, "fixable")
        self.assertEqual(code, 422)
        self.assertEqual(self.idem_keys(), [])
        code, body = self.post("alice", {"text": "fixed"}, "fixable")
        self.assertEqual(code, 202)
        self.assertEqual(self.egress_depth(), 1)

    def test_the_reservation_lives_24_hours_and_stores_no_message_text(self):
        self.post("alice", {"text": "private words"}, "ttl")
        (stored,) = self.idem_keys()
        ttl = self.r.ttl(stored)
        self.assertTrue(86300 < ttl <= idempotency.TTL_SECONDS, ttl)
        value = self.r.get(stored).decode()
        self.assertNotIn("private words", value)
        self.assertNotIn("ttl", stored.decode().replace("tgoffice", ""))  # the key itself is hashed

    def test_callers_are_isolated_by_principal(self):
        _, coop_token = grant(self.r, self.pod, self.tenant, "coop-a")
        operator = self.post("alice", {"text": "hello"}, "shared", token=TOKEN)
        coop = self.post("alice", {"text": "hello"}, "shared", token=coop_token)
        other_coop_body = self.post("alice", {"text": "different"}, "shared", token=coop_token)
        self.assertEqual((operator[0], coop[0]), (202, 202))
        self.assertNotEqual(operator[1]["stream_id"], coop[1]["stream_id"])
        # the coop caller's key is its own: a different body there is a conflict, not a hit on the operator's
        self.assertEqual(other_coop_body[0], 409)
        self.assertEqual(self.post("alice", {"text": "hello"}, "shared", token=coop_token), coop)
        self.assertEqual(len(self.idem_keys()), 2)

    def test_a_key_still_in_progress_waits_then_409s(self):
        key = idempotency.redis_key(self.pod, self.tenant, "operator:api", "slow")
        fp = idempotency.fingerprint(destination="alice", source="api", kind="Message", payload={"text": "hello"})
        self.r.set(key, json.dumps({"fp": fp, "state": "pending"}), ex=60)
        started = time.monotonic()
        code, body = self.post("alice", {"text": "hello"}, "slow")
        elapsed = time.monotonic() - started
        self.assertEqual(code, 409)
        self.assertIn("still in progress", body["detail"])
        self.assertTrue(0.4 <= elapsed < 5, elapsed)
        self.assertEqual(self.egress_depth(), 0)

    def test_a_retry_that_arrives_mid_send_gets_the_original_answer(self):
        key = idempotency.redis_key(self.pod, self.tenant, "operator:api", "mid-send")
        fp = idempotency.fingerprint(destination="alice", source="api", kind="Message", payload={"text": "hello"})
        self.r.set(key, json.dumps({"fp": fp, "state": "pending"}), ex=60)
        original = {"stream_id": "a" * 32, "correlation_id": "b" * 32}

        def finish():
            time.sleep(0.1)
            idempotency.complete(self.r, key, fp, original)

        worker = threading.Thread(target=finish)
        worker.start()
        try:
            code, body = self.post("alice", {"text": "hello"}, "mid-send")
        finally:
            worker.join(timeout=5)
        self.assertEqual((code, body), (202, original))
        self.assertEqual(self.egress_depth(), 0)


class ReplayGapTests(TelegramOfficeCase):
    """Entry ids start at 2000 and 3000, so 1500-0 asks for entries that no longer exist."""

    STREAMS = (
        ("/events/stream", None, "events", "data", "message"),
        ("/messages/stream", None, "feed", "message", "message"),
        ("/alerts/stream", None, "alerts", "alert", "alert"),
        ("/agents/api/messages/stream", "api", "inbox", "envelope", "message"),
        ("/agents/alice/activity/stream", "alice", "activity", "event", "activity"),
        ("/agents/bob/runs/stream", "bob", "runs.stream", "event", "run"),
    )

    def seed(self, agent, resource, field, event):
        key = self.key(agent, resource)
        for ms in (2000, 3000):
            self.r.xadd(key, {field: json.dumps({"event": event, "n": ms})}, id=f"{ms}-0")

    def stream(self, path, cursor=None, *, header=None):
        query = "" if cursor is None else f"?after={quote(cursor, safe='')}"
        headers = () if header is None else [(b"last-event-id", header.encode())]
        code, raw = open_stream(self.app, path + query, headers=headers)
        text = raw.decode() if raw else ""
        if code != 200:
            return code, json.loads(text)
        frames = [line.split(": ", 1)[1] for line in text.splitlines() if line.startswith("id: ")]
        return code, frames

    def test_a_trimmed_cursor_is_410_on_every_stream_before_any_sse_byte(self):
        for path, agent, resource, field, event in self.STREAMS:
            self.seed(agent, resource, field, event)
            with self.subTest(stream=path):
                code, body = self.stream(path, "1500-0")
                self.assertEqual(code, 410)
                self.assertIn("replay gap", body["detail"])
                self.assertIn("2000-0", body["detail"])

    def test_the_oldest_cursor_and_newer_resume_normally(self):
        for path, agent, resource, field, event in self.STREAMS:
            self.seed(agent, resource, field, event)
            with self.subTest(stream=path):
                self.assertEqual(self.stream(path, "2000-0"), (200, ["3000-0"]))
                self.assertEqual(self.stream(path, "3000-0"), (200, []))
                self.assertEqual(self.stream(path, "9999999999999-0"), (200, []))

    def test_0_0_and_no_cursor_read_from_the_start(self):
        for path, agent, resource, field, event in self.STREAMS:
            self.seed(agent, resource, field, event)
            with self.subTest(stream=path):
                self.assertEqual(self.stream(path, "0-0"), (200, ["2000-0", "3000-0"]))
                self.assertEqual(self.stream(path), (200, ["2000-0", "3000-0"]))

    def test_a_malformed_cursor_is_400_not_a_redis_error_inside_the_stream(self):
        for path, agent, resource, field, event in self.STREAMS:
            self.seed(agent, resource, field, event)
            for bad in (
                "", "abc", "1500", "1-", "-1", "1-2-3", "1.5-0", "$", "(2000-0", " 2000-0", "2000-0 ",
                "9" * 21 + "-0", "1-" + "9" * 21,
                "\u0660-\u0660", "\uff12\uff10\uff10\uff10-0",  # non-ASCII digits, which \d would accept
                "18446744073709551616-0", "0-18446744073709551616",  # one past uint64
                "18446744073709551615-18446744073709551615",  # the last id: nothing can follow it
            ):
                with self.subTest(stream=path, cursor=bad):
                    code, body = self.stream(path, bad)
                    self.assertEqual(code, 400)
                    self.assertIn("cursor", body["detail"])
            with self.subTest(stream=path, cursor="largest usable"):
                self.assertEqual(self.stream(path, "18446744073709551615-0"), (200, []))
                self.assertEqual(self.stream(path, "0-18446744073709551615")[0], 410)

    def test_last_event_id_gets_the_same_checks_and_after_wins_over_it(self):
        path, agent, resource, field, event = self.STREAMS[0]
        self.seed(agent, resource, field, event)
        self.assertEqual(self.stream(path, header="1500-0")[0], 410)
        self.assertEqual(self.stream(path, header="junk")[0], 400)
        # given but empty is a value, never a reason to fall back or to open from the start
        self.assertEqual(self.stream(path, header="")[0], 400)
        self.assertEqual(self.stream(path, "", header="2000-0")[0], 400)
        self.assertEqual(self.stream(path, "2000-0", header="")[0], 200)
        self.assertEqual(self.stream(path, header="2000-0"), (200, ["3000-0"]))
        self.assertEqual(self.stream(path, "2000-0", header="1-0"), (200, ["3000-0"]))
        self.assertEqual(self.stream(path, "1500-0", header="2000-0")[0], 410)

    def test_an_empty_stream_never_answers_410(self):
        for path, *_ in self.STREAMS:
            with self.subTest(stream=path):
                self.assertEqual(self.stream(path, "1500-0"), (200, []))

    def test_a_stream_trimmed_after_the_cursor_was_issued_gaps_on_the_next_resume(self):
        path, agent, resource, field, event = self.STREAMS[0]
        self.seed(agent, resource, field, event)
        self.assertEqual(self.stream(path, "2000-0"), (200, ["3000-0"]))
        self.r.xtrim(self.key(agent, resource), minid="3000-0", approximate=False)
        self.assertEqual(self.stream(path, "2000-0")[0], 410)
        self.assertEqual(self.stream(path, "3000-0"), (200, []))


class CorsPreflightTests(unittest.TestCase):
    """A browser client of a published door must be allowed to send the new request headers."""

    def setUp(self):
        self.app = create_app(
            settings=ApiSettings(
                pod=POD, tenant="office", api_token=TOKEN, api_published=True,
                api_cors_origins=("https://ui.example",),
            ),
            redis_client=FakeRedis(),
        )

    def preflight(self, path, method, headers, origin="https://ui.example"):
        code, response, _ = raw_request(
            self.app, "OPTIONS", path, token=None,
            headers={"Origin": origin, "Access-Control-Request-Method": method,
                     "Access-Control-Request-Headers": headers},
        )
        return code, response

    def test_idempotency_key_and_last_event_id_pass_the_preflight(self):
        for path, method in (("/agents/bob/envelopes", "POST"), ("/events/stream", "GET")):
            with self.subTest(path=path):
                code, response = self.preflight(
                    path, method, "authorization, content-type, idempotency-key, last-event-id"
                )
                self.assertEqual(code, 200)
                allowed = response["access-control-allow-headers"].lower()
                for name in ("authorization", "content-type", "idempotency-key", "last-event-id"):
                    self.assertIn(name, allowed)
                self.assertEqual(response["access-control-allow-origin"], "https://ui.example")

    def test_other_headers_and_other_origins_are_still_refused(self):
        self.assertEqual(self.preflight("/agents/bob/envelopes", "POST", "x-evil")[0], 400)
        self.assertEqual(self.preflight("/agents/bob/envelopes", "POST", "idempotency-key", origin="https://evil.example")[0], 400)


class PresenceFrameTests(TelegramOfficeCase):
    FRAME = {
        "event": "presence", "agent": "alice", "state": "working", "previous_state": "idle",
        "since": "2026-08-09T12:00:15.000Z", "last_activity": "2026-08-09T12:00:15.000Z",
        "ts": "2026-08-09T12:00:20.000Z",
    }

    def test_presence_entries_reach_events_stream_beside_the_other_event_kinds(self):
        key = self.key(resource="events")
        for event in ("message", "run", "alert", "activity", "nonsense"):
            self.r.xadd(key, {"data": json.dumps({"event": event, "agent": "bob"})})
        self.r.xadd(key, {"data": json.dumps(self.FRAME, separators=(",", ":"))})
        code, raw = open_stream(self.app, "/events/stream")
        self.assertEqual(code, 200)
        lines = raw.decode().splitlines()
        names = [line.split(": ", 1)[1] for line in lines if line.startswith("event: ")]
        self.assertEqual(names, ["message", "run", "alert", "presence"])  # activity/nonsense stay out
        data = [json.loads(line.split(": ", 1)[1]) for line in lines if line.startswith("data: ")]
        presence = data[-1]
        self.assertEqual({k: v for k, v in presence.items() if k != "cursor"}, self.FRAME)
        self.assertRegex(presence["cursor"], r"^\d+-\d+$")

    def test_presence_is_replayable_from_a_cursor_like_every_other_event(self):
        key = self.key(resource="events")
        first = self.r.xadd(key, {"data": json.dumps({**self.FRAME, "state": "idle", "previous_state": None})}).decode()
        self.r.xadd(key, {"data": json.dumps(self.FRAME)})
        code, raw = open_stream(self.app, f"/events/stream?after={first}")
        self.assertEqual(code, 200)
        data = [json.loads(line.split(": ", 1)[1]) for line in raw.decode().splitlines() if line.startswith("data: ")]
        self.assertEqual([item["state"] for item in data], ["working"])


class _HookedRedis:
    """The real client, except that the first call to `method` first runs `hook` (a write that
    lands while a snapshot is being read)."""

    def __init__(self, client, method, hook):
        self._client, self._method, self._hook = client, method, hook

    def __getattr__(self, name):
        attr = getattr(self._client, name)
        if name != self._method or self._hook is None:
            return attr

        def hooked(*args, **kwargs):
            hook, self._hook = self._hook, None
            hook()
            return attr(*args, **kwargs)
        return hooked


class EventsCursorTests(TelegramOfficeCase):
    SNAPSHOTS = (("/agents", "hkeys"), ("/agents/alice", "hexists"), ("/alerts", "xrange"))

    def hooked_app(self, method, hook):
        return create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN),
            redis_client=_HookedRedis(self.r, method, hook),
        )

    def add_event(self, name):
        return self.r.xadd(self.key(resource="events"), {"data": json.dumps({"event": "alert", "kind": name})}).decode()

    def test_an_empty_events_stream_gives_null_on_all_three_snapshots(self):
        for path, _ in self.SNAPSHOTS:
            code, body = self.jcall("GET", path)
            self.assertEqual(code, 200, path)
            self.assertIn("events_cursor", body)
            self.assertIsNone(body["events_cursor"], path)

    def test_a_populated_stream_gives_the_newest_id_which_events_stream_accepts_as_after(self):
        self.add_event("old")
        newest = self.add_event("new")
        for path, _ in self.SNAPSHOTS:
            code, body = self.jcall("GET", path)
            self.assertEqual(body["events_cursor"], newest, path)
        code, raw = open_stream(self.app, f"/events/stream?after={newest}")
        self.assertEqual(code, 200)
        self.assertNotIn("data:", raw.decode())

    def test_the_cursor_is_read_before_the_snapshot_so_a_write_during_it_is_not_missed(self):
        newest = self.add_event("before")
        for path, method in self.SNAPSHOTS:
            landed = []
            app = self.hooked_app(method, lambda: landed.append(self.add_event("during")))
            code, _, raw = raw_request(app, "GET", path, token=TOKEN)
            self.assertEqual(code, 200, path)
            self.assertEqual(len(landed), 1, path)
            self.assertEqual(json.loads(raw)["events_cursor"], newest, path)  # not the write made mid-read
            code, stream = open_stream(self.app, f"/events/stream?after={newest}")
            self.assertEqual(code, 200)
            self.assertIn(f"id: {landed[0]}", stream.decode(), path)
            newest = landed[0]

    def test_an_unknown_agent_is_still_404_and_the_openapi_schema_lists_the_field(self):
        self.assertEqual(self.jcall("GET", "/agents/nobody")[0], 404)
        schemas = self.jcall("GET", "/openapi.json")[1]["components"]["schemas"]
        for name in ("AgentsResponse", "AgentStatusResponse", "AlertsResponse"):
            self.assertIn("events_cursor", schemas[name]["properties"], name)


class EventsCursorHelperTests(unittest.TestCase):
    class Stream:
        def __init__(self, newest=None, fail=False):
            self.newest, self.fail = newest, fail

        def xrevrange(self, key, max="+", min="-", count=None):
            if self.fail:
                raise redis.exceptions.ConnectionError("down")
            return [(self.newest, {})] if self.newest else []

        xrange = xrevrange

    def test_the_newest_id_is_returned_and_an_empty_stream_is_none(self):
        self.assertEqual(server_module._events_cursor(self.Stream(b"1700000000000-3"), "k"), "1700000000000-3")
        self.assertIsNone(server_module._events_cursor(self.Stream(), "k"))

    def test_an_unreadable_stream_and_the_maximal_id_are_none_never_a_resume_point(self):
        self.assertIsNone(server_module._events_cursor(self.Stream(fail=True), "k"))
        maximal = b"18446744073709551615-18446744073709551615"
        self.assertIsNone(server_module._events_cursor(self.Stream(maximal), "k"))
        self.assertEqual(
            server_module._events_cursor(self.Stream(b"18446744073709551615-18446744073709551614"), "k"),
            "18446744073709551615-18446744073709551614",
        )


class DeliveryTraceTests(TelegramOfficeCase):
    def snapshot(self):
        return {
            key: (self.r.type(key), self.r.dump(key), self.r.pttl(key) > 0)
            for key in self.r.keys(self.key() + ":*")
        }

    def trace_twice(self, stream_id):
        before = self.snapshot()
        first = self.jcall("GET", f"/deliveries/{stream_id}")
        second = self.jcall("GET", f"/deliveries/{stream_id}")
        self.assertEqual(first, second)
        self.assertEqual(self.snapshot(), before)  # reading changed nothing, not even a TTL
        return first

    def test_every_state_reads_the_same_twice_and_writes_nothing(self):
        code, queued = self.post("alice", {"text": "queued"})
        self.assertEqual(code, 202)
        got = self.trace_twice(queued["stream_id"])
        self.assertEqual(got[0], 200)
        self.assertEqual(got[1]["state"], "queued")
        self.assertEqual(got[1]["locations"], [{"agent": "api", "stage": "egress"}])

        dead_env = build("Message", "api", "alice", {"text": "dead"}, pod=self.pod, tenant=self.tenant)
        self.r.rpush(self.key("alice", "dead"), encode(dead_env))
        got = self.trace_twice(dead_env["stream_id"])
        self.assertEqual((got[1]["state"], got[1]["locations"]), ("failed", [{"agent": "alice", "stage": "dead"}]))

        inbox_env = build("Message", "alice", "api", {"text": "hi"}, pod=self.pod, tenant=self.tenant)
        self.r.xadd(self.key("api", "inbox"), {"envelope": json.dumps(inbox_env)})
        got = self.trace_twice(inbox_env["stream_id"])
        self.assertEqual(got[1]["state"], "delivered")
        self.assertEqual(got[1]["locations"], [{"agent": "api", "stage": "inbox"}])
        self.assertIsNone(got[1]["confirmation"])  # an api mailbox is never "confirmed"

        got = self.trace_twice("f" * 32)
        self.assertEqual((got[1]["stream_id"], got[1]["state"], got[1]["locations"]), ("f" * 32, "unknown", []))

    def test_a_malformed_stream_id_is_400_and_unauthenticated_is_401(self):
        self.assertEqual(self.jcall("GET", "/deliveries/not-an-id")[0], 400)
        self.assertEqual(self.jcall("GET", "/deliveries/" + "a" * 32, token=None)[0], 401)


if __name__ == "__main__":
    unittest.main()
