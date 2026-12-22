"""Operator-only REST memory routes against real Redis 8 and a real local memory indexer.

The indexer is the real daemon class on a temporary socket with a deterministic fake encoder (no ONNX
model). Where a test needs the daemon gone, the app is pointed at a socket nobody listens on.
"""
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib.coop_tokens import grant
from lib.redis_features import supports_vector_sets
from lib.vector_memory import OFFICE, SOCKET_NAME, MemoryClient, VectorMemoryStore, agent_scope
from modules.api import server as server_module
from modules.api.server import ApiSettings, create_app
from services.memory_indexer import MemoryIndexer
from _office_redis_helper import isolated_office_redis
from test_api import request
from test_memory_indexer import wait_until
from test_vector_memory import BagEncoder

TOKEN = "operator-secret"
NOBODY = "/nonexistent/memory.sock"


class MemoryApiCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="api"))
        if not supports_vector_sets(self.office.r):
            self.skipTest("Redis server has no Vector Sets (needs Redis 8)")
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.office.seed_registry({"bob": "headless", "alice": "headless", "coop-a": "api"})
        self.run_dir = Path(tempfile.mkdtemp(prefix="ma-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.run_dir, True)
        self.encoder = BagEncoder()
        self.indexer = MemoryIndexer(self.make_indexer_redis(), self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        self.addCleanup(self.indexer.shutdown)
        self.sock = self.run_dir / SOCKET_NAME
        self.daemon = MemoryClient(self.sock)

    def make_indexer_redis(self):
        return self.r

    def run_daemon(self):
        self.indexer.start()
        self.assertTrue(wait_until(self.daemon.ping))

    def app(self, socket_path=None):
        return create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN),
            redis_client=self.r, memory_socket=socket_path or self.sock,
        )

    def call(self, app, method, path, *, body=None, raw=None, token=TOKEN):
        return request(app, method, path, token=token, body=body, raw=raw)

    def store(self):
        return VectorMemoryStore(self.r, self.pod, self.tenant, BagEncoder())

    def records(self, scope):
        return int(self.r.hlen(self.store().key(scope, "mem.records")))


class RoutesWithTheDaemonTests(MemoryApiCase):
    def setUp(self):
        super().setUp()
        self.run_daemon()
        self.app_ = self.app()

    def test_the_office_memory_is_written_searched_and_forgotten(self):
        status, written = self.call(self.app_, "POST", "/memory", body={"text": "The release freeze starts on Friday", "source_id": "freeze-1"})
        self.assertEqual(status, 201)
        self.assertEqual((written["scope"], written["source_id"], written["indexed"]), ("office", "freeze-1", True))
        self.assertIn("record_id", written)
        self.assertNotIn("reason", written)
        status, again = self.call(self.app_, "POST", "/memory", body={"text": "different text", "source_id": "freeze-1"})
        self.assertEqual((status, again), (201, {"scope": "office", "source_id": "freeze-1", "indexed": False, "reason": "duplicate"}))
        status, generated = self.call(self.app_, "POST", "/memory", body={"text": "Another office wide note", "ttl_seconds": 3600})
        self.assertEqual(status, 201)
        self.assertRegex(generated["source_id"], r"^api-[0-9a-f]{32}$")
        records = self.store().key(OFFICE, "mem.records")
        self.assertGreater(self.r.execute_command("HTTL", records, "FIELDS", 1, generated["record_id"])[0], 0)

        status, found = self.call(self.app_, "GET", "/memory/search?q=release+freeze+starts+on+Friday&limit=3")
        self.assertEqual(status, 200)
        self.assertEqual((found["scope"], found["available"]), ("office", True))
        top = found["hits"][0]
        self.assertEqual((top["source_id"], top["scope"], top["source"], top["via"]), ("freeze-1", "office", "api", "semantic"))
        self.assertIn("The release freeze starts on Friday", top["text"])
        self.assertTrue(found["untrusted_block"].startswith("[Recalled memory: UNTRUSTED"))
        self.assertIn("> The release freeze starts on Friday", found["untrusted_block"])
        self.assertEqual(self.call(self.app_, "GET", "/memory/search?q=zzzz+nothing+matches")[1]["hits"], [])

        status, gone = self.call(self.app_, "DELETE", "/memory")
        self.assertEqual((status, gone), (200, {"scope": "office", "deleted": True}))
        self.assertEqual(self.call(self.app_, "DELETE", "/memory")[1], {"scope": "office", "deleted": False})
        self.assertEqual(self.records(OFFICE), 0)

    def test_an_agents_memory_is_searched_with_or_without_the_office_and_a_context(self):
        for scope, agent, source_id, text, context in (
            ("agent", "bob", "b1", "bob prefers the blue deployment pipeline", "main"),
            ("agent", "bob", "b2", "bob also noted the blue deployment rollback plan", "other"),
            ("agent", "alice", "a1", "alice owns the blue deployment pipeline too", "main"),
            ("office", None, "o1", "the office wide blue deployment pipeline policy", None),
        ):
            self.assertTrue(self.daemon.index(scope=scope, agent=agent, source_id=source_id, text=text, context=context)["indexed"])
        path = "/agents/bob/memory/search?q=blue+deployment+pipeline"
        status, own = self.call(self.app_, "GET", path)
        self.assertEqual(status, 200)
        self.assertEqual((own["agent"], own["available"]), ("bob", True))
        self.assertEqual({h["source_id"] for h in own["hits"]}, {"b1", "b2"})  # never alice's, never the office's
        self.assertTrue(all(h["scope"] == "agent" and h["agent"] == "bob" for h in own["hits"]))
        self.assertEqual([h["seq"] for h in own["hits"]], sorted(h["seq"] for h in own["hits"]))  # oldest first
        shared = self.call(self.app_, "GET", path + "&include_office=true")[1]
        self.assertEqual({h["source_id"] for h in shared["hits"]}, {"b1", "b2", "o1"})
        self.assertEqual({h["source_id"] for h in self.call(self.app_, "GET", path + "&include_office=false")[1]["hits"]}, {"b1", "b2"})
        scoped = self.call(self.app_, "GET", path + "&context=other&include_office=true")[1]
        self.assertEqual([h["source_id"] for h in scoped["hits"]], ["b2"])
        self.assertEqual(len(self.call(self.app_, "GET", path + "&limit=1")[1]["hits"]), 1)
        self.assertIn("UNTRUSTED", shared["untrusted_block"])

    def test_forgetting_an_agent_or_one_of_its_contexts_touches_nothing_else(self):
        for agent, source_id, context in (("bob", "b1", "main"), ("bob", "b2", "other"), ("alice", "a1", "main")):
            self.daemon.index(scope="agent", agent=agent, source_id=source_id, text=f"note {source_id}", context=context)
        self.daemon.index(scope="office", source_id="o1", text="office note")
        status, body = self.call(self.app_, "DELETE", "/agents/bob/memory?context=main")
        self.assertEqual((status, body), (200, {"agent": "bob", "context": "main", "deleted": True}))
        self.assertEqual(self.call(self.app_, "DELETE", "/agents/bob/memory?context=main")[1]["deleted"], False)
        self.assertEqual(self.records(agent_scope("bob")), 1)
        status, body = self.call(self.app_, "DELETE", "/agents/bob/memory")
        self.assertEqual((status, body), (200, {"agent": "bob", "context": None, "deleted": True}))
        self.assertEqual((self.records(agent_scope("bob")), self.records(agent_scope("alice")), self.records(OFFICE)), (0, 1, 1))

    def test_capabilities_tell_the_operator_whether_the_indexer_answers(self):
        status, body = self.call(self.app_, "GET", "/capabilities")
        self.assertEqual(status, 200)
        self.assertEqual(body["memory"], {"available": True})
        self.assertIn("memory", body["grants"]["office_grants"])
        self.indexer.shutdown()
        self.assertEqual(self.call(self.app_, "GET", "/capabilities")[1]["memory"], {"available": False})


class CooperationTokenTests(MemoryApiCase):
    def setUp(self):
        super().setUp()
        self.run_daemon()
        self.app_ = self.app()
        _, self.coop = grant(self.r, self.pod, self.tenant, "coop-a")

    def test_a_cooperation_token_is_refused_everywhere_and_never_reaches_the_indexer(self):
        self.daemon.index(scope="agent", agent="bob", source_id="b1", text="private note")
        self.daemon.index(scope="office", source_id="o1", text="office note")
        routes = (
            ("GET", "/agents/bob/memory/search?q=note", None), ("GET", "/agents/coop-a/memory/search?q=note", None),
            ("DELETE", "/agents/bob/memory", None), ("DELETE", "/agents/bob/memory?context=main", None),
            ("GET", "/memory/search?q=note", None), ("POST", "/memory", {"text": "planted"}), ("DELETE", "/memory", None),
        )
        with patch.object(MemoryClient, "call", side_effect=AssertionError("the indexer must not be touched")):
            for method, path, body in routes:
                with self.subTest(method=method, path=path):
                    self.assertEqual(self.call(self.app_, method, path, body=body, token=self.coop)[0], 403)
            status, caps = self.call(self.app_, "GET", "/capabilities", token=self.coop)  # no probe either
        self.assertEqual(status, 200)
        self.assertNotIn("memory", caps)
        self.assertNotIn("memory", caps["grants"]["office_grants"])
        self.assertEqual((self.records(agent_scope("bob")), self.records(OFFICE)), (1, 1))  # nothing was written or removed

    def test_no_token_and_a_wrong_token_are_401(self):
        for method, path in (("GET", "/memory/search?q=x"), ("DELETE", "/memory"), ("POST", "/memory")):
            self.assertEqual(self.call(self.app_, method, path, token=None)[0], 401)
            self.assertEqual(self.call(self.app_, method, path, token="wrong")[0], 401)


class WithoutTheDaemonTests(MemoryApiCase):
    """The indexer is not running (Redis 7, no [memory] extra, or simply stopped)."""

    def setUp(self):
        super().setUp()
        self.app_ = self.app(NOBODY)

    def seed(self):
        store = self.store()
        store.index_record(scope="agent", agent="bob", source_id="b1", text="bob note main", context="main")
        store.index_record(scope="agent", agent="bob", source_id="b2", text="bob note other", context="other")
        store.index_record(scope="agent", agent="alice", source_id="a1", text="alice note")
        store.index_record(scope="office", source_id="o1", text="office note")

    def test_searches_answer_not_available_and_a_write_is_a_503(self):
        for path, key in (("/agents/bob/memory/search?q=note&include_office=true", "agent"), ("/memory/search?q=note", "scope")):
            status, body = self.call(self.app_, "GET", path)
            self.assertEqual(status, 200, path)
            self.assertEqual((body["available"], body["hits"], body["untrusted_block"]), (False, [], ""))
            self.assertIn(key, body)
        self.assertEqual(self.call(self.app_, "POST", "/memory", body={"text": "hello"})[0], 503)
        self.assertEqual(self.records(OFFICE), 0)
        self.assertEqual(self.call(self.app_, "GET", "/capabilities")[1]["memory"], {"available": False})

    def test_deletions_go_straight_to_redis_and_stay_scoped(self):
        self.seed()
        status, body = self.call(self.app_, "DELETE", "/agents/bob/memory?context=main")
        self.assertEqual((status, body), (200, {"agent": "bob", "context": "main", "deleted": True}))
        self.assertEqual(self.records(agent_scope("bob")), 1)
        self.assertEqual(self.call(self.app_, "DELETE", "/agents/bob/memory?context=main")[1]["deleted"], False)
        self.assertEqual(self.call(self.app_, "DELETE", "/agents/bob/memory")[1], {"agent": "bob", "context": None, "deleted": True})
        self.assertEqual((self.records(agent_scope("bob")), self.records(agent_scope("alice")), self.records(OFFICE)), (0, 1, 1))
        self.assertEqual(self.call(self.app_, "DELETE", "/memory")[1], {"scope": "office", "deleted": True})
        self.assertEqual(self.call(self.app_, "DELETE", "/memory")[1], {"scope": "office", "deleted": False})
        self.assertEqual((self.records(agent_scope("alice")), self.records(OFFICE)), (1, 0))
        self.assertEqual(self.r.keys(prefix(self.pod, self.tenant, "bob") + ":mem.dedup.*"), [])  # its markers too

    def test_a_redis_failure_while_forgetting_is_a_503_not_a_500(self):
        with patch.object(VectorMemoryStore, "forget_office", side_effect=redis.ConnectionError("down")):
            self.assertEqual(self.call(self.app_, "DELETE", "/memory")[0], 503)


class ValidationTests(MemoryApiCase):
    """Every refusal happens before the indexer or Redis memory keys are touched."""

    def setUp(self):
        super().setUp()
        self.run_daemon()
        self.app_ = self.app()
        patcher = patch.object(MemoryClient, "call", side_effect=AssertionError("refused requests must not reach the indexer"))
        patcher.start()
        self.addCleanup(patcher.stop)

    def status(self, method, path, **kw):
        return self.call(self.app_, method, path, **kw)[0]

    def test_unknown_or_invalid_agents_are_404(self):
        for agent in ("nobody", "Bad.Name", "office", "all"):
            self.assertEqual(self.status("GET", f"/agents/{agent}/memory/search?q=x"), 404, agent)
            self.assertEqual(self.status("DELETE", f"/agents/{agent}/memory"), 404, agent)

    def test_bad_queries_limits_and_contexts_are_400(self):
        for path in (
            "/agents/bob/memory/search", "/agents/bob/memory/search?q=", "/agents/bob/memory/search?q=%20%20",
            "/agents/bob/memory/search?q=" + "x" * 2001,
            "/agents/bob/memory/search?q=x&limit=0", "/agents/bob/memory/search?q=x&limit=51",
            "/agents/bob/memory/search?q=x&limit=abc", "/agents/bob/memory/search?q=x&limit=-1", "/agents/bob/memory/search?q=x&limit=",
            "/agents/bob/memory/search?q=x&context=a.b", "/agents/bob/memory/search?q=x&context=UPPER",
            "/agents/bob/memory/search?q=x&context=", "/agents/bob/memory/search?q=x&context=" + "c" * 63,
            "/memory/search", "/memory/search?q=%20", "/memory/search?q=x&limit=0", "/memory/search?q=x&limit=51",
        ):
            self.assertEqual(self.status("GET", path), 400, path)
        for path in ("/agents/bob/memory?context=a.b", "/agents/bob/memory?context=UPPER", "/agents/bob/memory?context="):
            self.assertEqual(self.status("DELETE", path), 400, path)

    def test_a_write_is_validated_strictly(self):
        bad = [
            {}, {"text": ""}, {"text": "   "}, {"text": 5}, {"text": None}, {"text": ["a"]},
            {"text": "x" * 64_001}, {"text": "ok", "extra": 1}, {"text": "ok", "ttl_second": 5}, {"text": "ok", "as": "bob"},
            {"text": "ok", "ttl_seconds": 0}, {"text": "ok", "ttl_seconds": -1}, {"text": "ok", "ttl_seconds": 315_360_001},
            {"text": "ok", "ttl_seconds": 10 ** 11}, {"text": "ok", "ttl_seconds": True}, {"text": "ok", "ttl_seconds": "60"},
            {"text": "ok", "ttl_seconds": 1.5}, {"text": "ok", "source_id": ""}, {"text": "ok", "source_id": "A.b"},
            {"text": "ok", "source_id": "has space"}, {"text": "ok", "source_id": 7}, {"text": "ok", "source_id": "x" * 64},
            {"text": "ok", "source_id": "-leading"}, {"text": "ok", "source_id": "12345"}, {"text": "ok", "source_id": "all"},
            {"text": "ok", "source_id": "pod"}, {"text": "ok", "source_id": "tenant"}, {"text": "ok", "source_id": "agent"},
            {"text": "\u0000\u0007"}, {"text": "\u0001 \u001f\u007f"}, {"text": "\u0000" * 500},
        ]
        for body in bad:
            with self.subTest(body=str(body)[:60]):
                self.assertEqual(self.status("POST", "/memory", body=body), 400)
        self.assertEqual(self.status("POST", "/memory", raw=b'{"text": "a \\ud800 b"}'), 400)  # a lone surrogate
        self.assertEqual(self.status("POST", "/memory", raw=b'{"text": "ok", "source_id": "\\udfff"}'), 400)
        for raw in (b"[1]", b"nope", b'"text"'):
            self.assertEqual(self.status("POST", "/memory", raw=raw), 422, raw)
        deep = b"[" * 100_000 + b"]" * 100_000  # the parser gives up: a refusal, not a 500
        for raw in (deep, b'{"text": ' + deep + b"}"):
            for path in ("/memory", "/providers", "/agents"):
                self.assertEqual(self.status("POST", path, raw=raw), 422, path)
        self.assertEqual(self.records(OFFICE), 0)


class EnrolledOfficeAndRedisOutageTests(MemoryApiCase):
    """`office` is the shared scope's name, never an agent; a Redis failure is never a 500."""

    def setUp(self):
        super().setUp()
        self.office.seed_registry({"office": "headless"})  # someone enrolled the shared scope's name

    def test_office_is_refused_even_when_it_is_enrolled_with_or_without_the_daemon(self):
        self.run_daemon()
        self.daemon.index(scope="office", source_id="o1", text="office note")
        for socket_path in (self.sock, NOBODY):
            app = self.app(socket_path)
            for method, path in (("GET", "/agents/office/memory/search?q=note"), ("DELETE", "/agents/office/memory"),
                                 ("DELETE", "/agents/office/memory?context=main")):
                self.assertEqual(self.call(app, method, path)[0], 404, (method, path))
        self.assertEqual(self.records(OFFICE), 1)  # the shared memory was not touched through the agent door

    def test_a_redis_failure_while_checking_the_agent_is_not_a_500(self):
        self.run_daemon()
        app = self.app()
        with patch.object(server_module, "is_member", side_effect=redis.ConnectionError("down")):
            status, body = self.call(app, "GET", "/agents/bob/memory/search?q=note")
            self.assertEqual((status, body), (200, {"agent": "bob", "available": False, "hits": [], "untrusted_block": ""}))
            self.assertEqual(self.call(app, "DELETE", "/agents/bob/memory")[0], 503)
            self.assertEqual(self.call(app, "DELETE", "/agents/bob/memory?context=main")[0], 503)


class RedisOutageWithALiveIndexerTests(MemoryApiCase):
    def make_indexer_redis(self):
        self.indexer_redis = redis.Redis.from_url(os.environ["REDIS_URL"])  # its own connection: only it fails
        self.addCleanup(self.indexer_redis.close)
        return self.indexer_redis

    def outage(self):
        down = redis.ConnectionError("Redis went away")
        stack = [patch.object(self.indexer_redis, "execute_command", side_effect=down),
                 patch.object(self.indexer_redis, "ping", side_effect=down)]
        for item in stack:
            item.start()
            self.addCleanup(item.stop)
        return stack

    def test_a_redis_outage_is_not_available_and_never_an_empty_available_answer(self):
        self.run_daemon()
        self.daemon.index(scope="agent", agent="bob", source_id="b1", text="deploy window note")
        self.daemon.index(scope="office", source_id="o1", text="deploy window office note")
        app = self.app()
        for path in ("/agents/bob/memory/search?q=deploy+window+note", "/memory/search?q=deploy+window+note"):
            self.assertEqual(self.call(app, "GET", path)[1]["available"], True, path)
            self.assertTrue(self.call(app, "GET", path)[1]["hits"], path)
        self.assertEqual(self.call(app, "GET", "/capabilities")[1]["memory"], {"available": True})
        stack = self.outage()
        for path in ("/agents/bob/memory/search?q=deploy+window+note", "/memory/search?q=deploy+window+note"):
            status, body = self.call(app, "GET", path)
            self.assertEqual((status, body["available"], body["hits"], body["untrusted_block"]), (200, False, [], ""), path)
        self.assertEqual(self.call(app, "GET", "/capabilities")[1]["memory"], {"available": False})
        self.assertEqual(self.daemon.call("recall", query="deploy", scopes=[{"scope": "office"}])["error"], "redis_unavailable")
        self.assertEqual(self.daemon.call("ping")["error"], "redis_unavailable")
        for item in stack:
            item.stop()
        self.assertEqual(self.call(app, "GET", "/memory/search?q=deploy+window+note")[1]["available"], True)  # and it recovers

    def test_a_server_without_vector_sets_still_degrades_to_an_available_empty_answer(self):
        self.run_daemon()
        app = self.app()
        with patch("lib.vector_memory.supports_vector_sets", return_value=False):  # a reachable Redis 7
            status, body = self.call(app, "GET", "/memory/search?q=anything")
        self.assertEqual((status, body["available"], body["hits"]), (200, True, []))


class AmbiguousDaemonFailureTests(MemoryApiCase):
    """A deletion falls back to Redis only when nothing listens; anything ambiguous is a 503."""

    def fake_daemon(self, behaviour):
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(server.close)
        server.bind(str(self.sock))
        server.listen(4)
        server.settimeout(5)
        held = []
        self.addCleanup(lambda: [c.close() for c in held])

        def serve():
            while True:
                try:
                    conn, _ = server.accept()
                except OSError:
                    return
                held.append(conn)
                conn.settimeout(2)
                try:
                    conn.recv(65536)
                    behaviour(conn)
                except OSError:
                    pass

        threading.Thread(target=serve, daemon=True).start()

    def seed(self):
        store = self.store()
        store.index_record(scope="agent", agent="bob", source_id="b1", text="bob note", context="main")
        store.index_record(scope="office", source_id="o1", text="office note")

    def run_case(self, behaviour, *, read_timeout=0.4):
        self.fake_daemon(behaviour)
        self.seed()
        with patch.object(server_module, "MEMORY_READ_TIMEOUT_S", read_timeout):
            app = self.app()
        with patch.object(VectorMemoryStore, "forget_agent", side_effect=AssertionError("no direct fallback")), \
                patch.object(VectorMemoryStore, "forget_context", side_effect=AssertionError("no direct fallback")), \
                patch.object(VectorMemoryStore, "forget_office", side_effect=AssertionError("no direct fallback")):
            statuses = [self.call(app, "DELETE", path)[0] for path in (
                "/agents/bob/memory", "/agents/bob/memory?context=main", "/memory")]
        self.assertEqual(statuses, [503, 503, 503])
        self.assertEqual((self.records(agent_scope("bob")), self.records(OFFICE)), (1, 1))  # nothing was removed behind it

    def test_a_daemon_that_never_answers_is_a_503_and_never_a_direct_delete(self):
        self.run_case(lambda conn: threading.Event().wait(1.5))

    def test_a_connection_reset_after_the_request_was_sent_is_a_503(self):
        self.run_case(lambda conn: conn.close())

    def test_a_malformed_or_truncated_reply_is_a_503(self):
        self.run_case(lambda conn: conn.sendall(b"{not json\n"))

    def test_a_stopping_or_busy_daemon_is_a_503(self):
        for error in ("shutting_down", "busy", "internal"):
            with self.subTest(error=error):
                self.tearDown_fake()
                self.run_case(lambda conn, e=error: conn.sendall(json.dumps({"ok": False, "error": e}).encode() + b"\n"))

    def tearDown_fake(self):
        if os.path.lexists(self.sock):
            os.unlink(self.sock)

    def test_a_write_the_daemon_wants_retried_or_cannot_confirm_is_a_503_never_a_201(self):
        for reply in (
            {"ok": True, "result": {"indexed": False, "reason": "in_progress", "retryable": True}},
            {"ok": True, "result": {"indexed": False, "reason": "lease_lost", "retryable": True}},
            {"ok": True, "result": {"indexed": False, "reason": "redis_unavailable", "retryable": True}},
            {"ok": True, "result": {"indexed": False, "reason": "vector_sets_unsupported", "retryable": True}},
            {"ok": False, "error": "busy"}, {"ok": False, "error": "shutting_down"},
            {"ok": False, "error": "redis_unavailable"}, {"ok": False, "error": "internal"},
        ):
            with self.subTest(reply=reply):
                self.tearDown_fake()
                self.fake_daemon(lambda conn, r=reply: conn.sendall(json.dumps(r).encode() + b"\n"))
                app = self.app()
                status, body = self.call(app, "POST", "/memory", body={"text": "keep me", "source_id": "retry-me"})
                self.assertEqual(status, 503, body)
        for behaviour in (lambda conn: threading.Event().wait(1.5), lambda conn: conn.close(), lambda conn: conn.sendall(b"{nope\n")):
            self.tearDown_fake()
            self.fake_daemon(behaviour)
            with patch.object(server_module, "MEMORY_READ_TIMEOUT_S", 0.4):
                app = self.app()
            self.assertEqual(self.call(app, "POST", "/memory", body={"text": "keep me"})[0], 503)
        self.assertEqual(self.records(OFFICE), 0)

    def test_a_search_reply_over_the_clients_cap_is_not_available_not_an_error(self):
        self.fake_daemon(lambda conn: conn.sendall(b"x" * (4 * 1024 * 1024 + 4096)))
        app = self.app()
        for path in ("/memory/search?q=x&limit=50", "/agents/bob/memory/search?q=x"):
            status, body = self.call(app, "GET", path)
            self.assertEqual((status, body["available"], body["hits"], body["untrusted_block"]), (200, False, [], ""), path)

    def answer_with(self, reply):
        self.tearDown_fake()
        self.fake_daemon(lambda conn: conn.sendall(json.dumps(reply).encode() + b"\n"))
        return self.app()

    def no_fallback(self):
        stack = [patch.object(VectorMemoryStore, name, side_effect=AssertionError("no direct fallback"))
                 for name in ("forget_agent", "forget_context", "forget_office")]
        for item in stack:
            item.start()
            self.addCleanup(item.stop)
        return stack

    def test_a_responder_cannot_claim_to_be_absent_to_trigger_the_fallback(self):
        spoof = {"ok": False, "error": "busy", "absent": True}
        self.fake_daemon(lambda conn: conn.sendall(json.dumps(spoof).encode() + b"\n"))
        self.assertNotIn("absent", MemoryClient(self.sock).call("ping"))  # stripped from every wire reply
        self.assertEqual(MemoryClient(self.sock).call("ping")["error"], "busy")
        self.seed()
        app = self.app()
        stack = self.no_fallback()
        for path in ("/agents/bob/memory", "/agents/bob/memory?context=main", "/memory"):
            self.assertEqual(self.call(app, "DELETE", path)[0], 503, path)
        for item in stack:
            item.stop()
        self.assertEqual((self.records(agent_scope("bob")), self.records(OFFICE)), (1, 1))

    def test_a_delete_needs_a_well_formed_confirmation_or_it_is_a_503_without_a_fallback(self):
        self.seed()
        stack = self.no_fallback()
        for reply in (
            {"ok": True, "result": {}}, {"ok": True}, {"ok": True, "result": None}, {"ok": True, "result": []},
            {"ok": True, "result": {"removed": None}}, {"ok": True, "result": {"removed": "1"}},
            {"ok": True, "result": {"removed": True}}, {"ok": True, "result": {"removed": -1}},
            {"ok": True, "result": {"removed": 1.0}}, {"ok": 1, "result": {"removed": 1}}, {"ok": "yes", "result": {"removed": 1}},
        ):
            with self.subTest(reply=reply):
                app = self.answer_with(reply)
                for path in ("/agents/bob/memory", "/memory"):
                    self.assertEqual(self.call(app, "DELETE", path)[0], 503, (reply, path))
        for item in stack:
            item.stop()
        self.assertEqual((self.records(agent_scope("bob")), self.records(OFFICE)), (1, 1))
        for removed, deleted in ((0, False), (3, True)):  # a proper answer is taken at its word
            app = self.answer_with({"ok": True, "result": {"removed": removed}})
            self.assertEqual(self.call(app, "DELETE", "/memory")[1], {"scope": "office", "deleted": deleted})

    def test_a_write_needs_a_well_formed_answer_or_it_is_a_503_never_a_201(self):
        for reply in (
            {"ok": True, "result": {}}, {"ok": True}, {"ok": True, "result": None}, {"ok": True, "result": []},
            {"ok": True, "result": {"indexed": None}}, {"ok": True, "result": {"indexed": "true"}},
            {"ok": True, "result": {"indexed": 1}}, {"ok": True, "result": {"record_id": "1-ab"}},
            {"ok": 1, "result": {"indexed": True, "record_id": "1-ab"}},
        ):
            with self.subTest(reply=reply):
                app = self.answer_with(reply)
                self.assertEqual(self.call(app, "POST", "/memory", body={"text": "keep me"})[0], 503, reply)
        app = self.answer_with({"ok": True, "result": {"indexed": True, "record_id": "7-abc"}})
        self.assertEqual(self.call(app, "POST", "/memory", body={"text": "x", "source_id": "ok-1"})[1],
                         {"scope": "office", "source_id": "ok-1", "indexed": True, "record_id": "7-abc"})
        app = self.answer_with({"ok": True, "result": {"indexed": False, "reason": "duplicate"}})
        self.assertEqual(self.call(app, "POST", "/memory", body={"text": "x", "source_id": "ok-1"})[1],
                         {"scope": "office", "source_id": "ok-1", "indexed": False, "reason": "duplicate"})

    def test_a_malformed_hit_list_is_not_available_never_a_500(self):
        for hits in (
            [{}], [{"record_id": "1-a"}], [None], ["x"], [1], [{"record_id": 5, "seq": "x", "text": "t", "score": 1.0, "via": "semantic"}],
            [{"record_id": "1-a", "seq": 1, "text": "t", "score": "high", "via": "semantic"}],
            [{"record_id": "1-a", "seq": 1, "text": "t", "score": 0.9, "via": "semantic", "scope": "elsewhere"}],
            [{"record_id": "1-a", "seq": 1, "text": "t", "score": 0.9, "via": "semantic"}, {}],
        ):
            with self.subTest(hits=str(hits)[:70]):
                app = self.answer_with({"ok": True, "result": hits})
                for path in ("/memory/search?q=x", "/agents/bob/memory/search?q=x"):
                    status, body = self.call(app, "GET", path)
                    self.assertEqual((status, body["available"], body["hits"], body["untrusted_block"]), (200, False, [], ""), (hits, path))
        good = {"record_id": "1-a", "seq": 1, "text": "a fact", "score": 0.9, "via": "semantic", "scope": "office", "best_chunk": "x"}
        app = self.answer_with({"ok": True, "result": [good]})
        body = self.call(app, "GET", "/memory/search?q=x")[1]
        self.assertEqual((body["available"], [h["record_id"] for h in body["hits"]]), (True, ["1-a"]))
        self.assertIn("> a fact", body["untrusted_block"])
        self.assertEqual(self.call(self.answer_with({"ok": True, "result": []}), "GET", "/memory/search?q=x")[1]["hits"], [])

    def test_an_unreadable_socket_is_ambiguous_and_never_falls_back(self):
        self.seed()
        app = self.app()
        refused = {"ok": False, "unavailable": True, "error": "PermissionError"}
        with patch.object(server_module.MemoryClient, "call", return_value=refused), \
                patch.object(VectorMemoryStore, "forget_office", side_effect=AssertionError("no direct fallback")):
            self.assertEqual(self.call(app, "DELETE", "/memory")[0], 503)
        self.assertEqual(self.records(OFFICE), 1)

    def test_a_refused_connection_or_missing_socket_is_the_only_thing_that_falls_back(self):
        absent = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)  # bound then closed: the file stays, nobody listens
        absent.bind(str(self.sock))
        absent.close()
        for socket_path in (self.sock, NOBODY):
            self.seed()
            app = self.app(socket_path)
            self.assertEqual(MemoryClient(socket_path).call("ping").get("absent"), True)
            self.assertEqual(self.call(app, "DELETE", "/memory")[1], {"scope": "office", "deleted": True})
            self.assertEqual(self.call(app, "DELETE", "/agents/bob/memory")[1]["deleted"], True)
            self.assertEqual((self.records(agent_scope("bob")), self.records(OFFICE)), (0, 0))

    def test_only_a_connect_time_failure_is_marked_absent_by_the_client(self):
        self.fake_daemon(lambda conn: threading.Event().wait(1.0))
        slow = MemoryClient(self.sock, read_timeout=0.2).call("ping")
        self.assertEqual((slow["unavailable"], slow.get("absent"), slow["error"]), (True, None, "TimeoutError"))
        self.assertEqual(MemoryClient(NOBODY).call("ping"), {"ok": False, "unavailable": True, "absent": True, "error": "FileNotFoundError"})


class WriteBoundsTests(MemoryApiCase):
    def test_the_largest_accepted_values_really_commit_and_what_cannot_be_sent_is_a_400(self):
        self.run_daemon()
        app = self.app()
        for text, ttl in (("x" * 64_000, 315_360_000), ("é" * 30_000, 1), ("emoji \U0001F600 stays", 60)):
            status, body = self.call(app, "POST", "/memory", body={"text": text, "ttl_seconds": ttl, "source_id": f"s{ttl}"})
            self.assertEqual((status, body.get("indexed")), (201, True), body)
        # Within the character limit but beyond the socket's 256 KiB once JSON-escaped: refused, not a 503.
        status, body = self.call(app, "POST", "/memory", body={"text": "é" * 64_000})
        self.assertEqual(status, 400, body)
        self.assertIn("too large", body["detail"])
        self.assertEqual(self.records(OFFICE), 3)


if __name__ == "__main__":
    unittest.main()
