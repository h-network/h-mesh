"""The shared memory indexer daemon: socket RPC, queue consumer, shutdown, conditional start.

Real Redis 8 with a deterministic fake encoder (no ONNX model needed). Tests that
need Vector Sets skip cleanly where REDIS_URL is unset or the server is Redis 7.
"""
import json
import os
import shutil
import socket
import stat
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib.redis_features import supports_vector_sets
from lib.vector_memory import MAX_REQUEST_BYTES, OFFICE, SOCKET_NAME, MemoryClient, agent_scope, enqueue_index_job, queue_key
from services import daemons, memory_indexer
from services.memory_indexer import GROUP, MemoryIndexer, SocketPathError
from _office_redis_helper import isolated_office_redis
from test_vector_memory import BagEncoder


def wait_until(predicate, timeout=8.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def raw_exchange(path, payload: bytes, *, read=True) -> bytes:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.settimeout(5)
        conn.connect(str(path))
        try:
            conn.sendall(payload)
        except OSError:
            pass  # the daemon may answer an oversized request before it has read all of it
        if not read:
            return b""
        data = b""
        while not data.endswith(b"\n"):
            chunk = conn.recv(65536)
            if not chunk:
                break
            data += chunk
        return data


class IndexerCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="idx"))
        if not supports_vector_sets(self.office.r):
            self.skipTest("Redis server has no Vector Sets (needs Redis 8)")
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.run_dir = Path(tempfile.mkdtemp(prefix="mi-", dir="/tmp"))  # short: AF_UNIX paths are bounded
        self.addCleanup(shutil.rmtree, self.run_dir, True)
        self.encoder = BagEncoder()
        self.indexer = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        self.addCleanup(self.indexer.shutdown)
        self.sock = self.run_dir / SOCKET_NAME
        self.client = MemoryClient(self.sock)

    def start(self):
        self.indexer.start()
        self.assertTrue(wait_until(self.client.ping))


class SocketTests(IndexerCase):
    def test_the_socket_is_private_and_serves_every_method(self):
        self.start()
        mode = os.lstat(self.sock)
        self.assertTrue(stat.S_ISSOCK(mode.st_mode))
        self.assertEqual(stat.S_IMODE(mode.st_mode), 0o600)
        self.assertEqual(self.client.call("ping")["result"]["tenant"], self.tenant)

        done = self.client.index(scope="agent", agent="bob", source_id="s1", text="deploy window is friday", context="main")
        self.assertEqual((done["indexed"], done["seq"]), (True, 1))
        self.assertEqual(self.client.index(scope="agent", agent="bob", source_id="s1", text="again")["reason"], "duplicate")
        self.client.index(scope="office", source_id="o1", text="office wide deploy notice")

        hits = self.client.recall("deploy window", scopes=[{"scope": "agent", "agent": "bob"}], min_score=0.0)
        self.assertEqual([h["source_id"] for h in hits], ["s1"])
        office = self.client.recall("deploy", scopes=[{"scope": "office"}], min_score=0.0)
        self.assertEqual([h["source_id"] for h in office], ["o1"])
        self.assertEqual(self.client.recall("deploy", scopes=[{"scope": "agent", "agent": "alice"}], min_score=0.0), [])

        stats = self.client.stats({"scope": "agent", "agent": "bob"})
        self.assertEqual((stats["vectors"], stats["records"], stats["vector_sets"]), (1, 1, True))
        self.assertEqual(self.client.stats()["scope"], "office")

        self.assertEqual(self.client.forget(agent="bob", context="main")["result"], {"removed": 1})
        self.assertEqual(self.client.forget(agent="bob")["result"], {"removed": 0})
        self.assertEqual(self.client.forget(office=True)["result"], {"removed": 1})
        self.assertEqual(self.client.stats()["records"], 0)

    def test_oversized_bad_and_unknown_requests_are_answered_and_the_daemon_survives(self):
        self.start()
        too_big = raw_exchange(self.sock, b"x" * (MAX_REQUEST_BYTES + 10))
        self.assertEqual(json.loads(too_big), {"ok": False, "error": "request_too_large"})
        also_big = raw_exchange(self.sock, json.dumps({"method": "ping", "params": {"pad": "y" * (MAX_REQUEST_BYTES + 5)}}).encode() + b"\n")
        self.assertEqual(json.loads(also_big)["error"], "request_too_large")
        self.assertEqual(self.client.call("ping")["ok"], True)  # an oversized body was not buffered into the daemon
        self.assertEqual(json.loads(raw_exchange(self.sock, b"{nope\n")), {"ok": False, "error": "bad_json"})
        self.assertEqual(json.loads(raw_exchange(self.sock, b"\xff\xfe\n"))["error"], "bad_json")
        self.assertEqual(json.loads(raw_exchange(self.sock, b"[1]\n"))["error"], "bad_request")
        self.assertEqual(json.loads(raw_exchange(self.sock, b'{"method": 7}\n'))["error"], "bad_request")
        self.assertEqual(json.loads(raw_exchange(self.sock, b'{"method": "ping", "params": 3}\n'))["error"], "bad_request")
        self.assertEqual(self.client.call("explode")["error"], "unknown_method")
        raw_exchange(self.sock, b'{"method": "ping"', read=False)  # a client that vanishes mid-request
        self.assertTrue(self.client.ping())

    def test_invalid_parameters_are_refused_without_touching_memory(self):
        self.start()
        cases = [
            ("index", dict(scope="agent", source_id="s1", text="hello")),  # an agent scope needs an agent
            ("index", dict(scope="agent", agent="office", source_id="s1", text="hello")),
            ("index", dict(scope="agent", agent="bob", source_id="a.b", text="hello")),
            ("index", dict(scope="office", source_id="s1")),  # no text
            ("recall", dict(query="hello")),  # no scopes
            ("recall", dict(query="hello", scopes=[{"agent": "bob"}])),
            ("forget", dict()),
            ("forget", dict(agent="office")),
            ("forget", dict(office=True, agent="bob")),
            ("forget", dict(agent="bob", context="a.b")),
        ]
        for method, params in cases:
            with self.subTest(method=method, params=params):
                reply = self.client.call(method, **params)
                self.assertEqual((reply["ok"], reply["error"]), (False, "invalid"))
        written = [k for k in self.r.keys(prefix(self.pod, self.tenant) + ":*") if not k.endswith(b":mem.queue")]
        self.assertEqual(written, [])  # (the queue stream itself is the daemon's own)

    def test_a_peer_of_another_user_is_refused(self):
        self.start()
        with patch.object(memory_indexer.os, "geteuid", return_value=os.geteuid() + 1):
            reply = self.client.call("ping")
        self.assertEqual(reply, {"ok": False, "error": "forbidden"})
        self.assertTrue(self.client.ping())

    def test_a_redis_outage_is_an_error_reply_not_a_dead_daemon(self):
        self.start()
        with patch.object(self.indexer.store, "stats", side_effect=memory_indexer.redis.ConnectionError("down")):
            self.assertEqual(self.client.call("stats")["error"], "redis_unavailable")
        with patch.object(self.indexer.store, "stats", side_effect=RuntimeError("boom with /secret/path")):
            reply = self.client.call("stats")
        self.assertEqual(reply, {"ok": False, "error": "internal"})
        self.assertTrue(self.client.ping())


class SocketPathTests(IndexerCase):
    def test_a_symlinked_socket_or_directory_or_foreign_file_is_refused(self):
        target = self.run_dir / "elsewhere"
        target.write_text("precious")
        os.symlink(target, self.sock)
        with self.assertRaises(SocketPathError):
            self.indexer.start()
        self.assertEqual(target.read_text(), "precious")
        os.unlink(self.sock)

        self.sock.write_text("not a socket")
        with self.assertRaises(SocketPathError):
            self.indexer.start()
        self.assertEqual(self.sock.read_text(), "not a socket")  # never removed
        os.unlink(self.sock)

        real = self.run_dir / "real"
        real.mkdir()
        linked = self.run_dir / "linked"
        os.symlink(real, linked)
        other = MemoryIndexer(self.r, self.pod, self.tenant, linked, encoder=self.encoder)
        with self.assertRaises(SocketPathError):
            other.start()
        self.assertEqual(list(real.iterdir()), [])

    def test_a_second_indexer_is_refused_and_a_stale_socket_is_replaced(self):
        self.start()
        second = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        with self.assertRaises(SocketPathError):
            second.start()
        self.assertTrue(self.client.ping())  # the first is untouched
        self.indexer.shutdown()
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(self.sock))
        stale.close()  # the file stays, nobody listens
        self.assertTrue(os.path.exists(self.sock))
        replacement = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        self.addCleanup(replacement.shutdown)
        replacement.start()
        self.assertTrue(wait_until(self.client.ping))

    def test_shutdown_removes_the_socket_and_joins_the_workers_and_clients_see_it_gone(self):
        self.start()
        workers = list(self.indexer._threads)
        self.assertEqual(len(workers), 2)
        self.indexer.shutdown()
        self.assertFalse(os.path.lexists(self.sock))
        self.assertFalse(any(t.is_alive() for t in workers))
        self.assertEqual(self.client.call("ping")["unavailable"], True)
        self.indexer.shutdown()  # twice is harmless


class QueueTests(IndexerCase):
    def indexed(self, scope, source_id):
        return self.r.exists(self.indexer.store.dedup_key(scope, source_id)) and \
            self.r.get(self.indexer.store.dedup_key(scope, source_id)) != b"pending"

    def pending(self):
        info = self.r.xpending(queue_key(self.pod, self.tenant), GROUP)
        return info["pending"]

    def test_queued_jobs_are_indexed_acknowledged_and_removed(self):
        self.start()
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "q1", "text": "queued fact alpha"})
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "office", "source_id": "q2", "text": "queued fact beta", "context": "main"})
        self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "q1") and self.indexed(OFFICE, "q2")))
        self.assertEqual(self.client.stats({"scope": "agent", "agent": "bob"})["records"], 1)
        self.assertTrue(wait_until(lambda: self.pending() == 0 and self.r.xlen(queue_key(self.pod, self.tenant)) == 0))
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "q1", "text": "queued fact alpha"})
        self.assertTrue(wait_until(lambda: self.r.xlen(queue_key(self.pod, self.tenant)) == 0))
        self.assertEqual(self.client.stats({"scope": "agent", "agent": "bob"})["records"], 1)  # a repeated job is a no-op

    def test_jobs_that_can_never_succeed_are_dropped_and_later_jobs_still_run(self):
        key = queue_key(self.pod, self.tenant)
        self.r.xadd(key, {"job": "not json"})
        self.r.xadd(key, {"job": json.dumps([1, 2])})
        self.r.xadd(key, {"job": json.dumps({"scope": "agent", "text": "no source id"})})
        self.r.xadd(key, {"job": json.dumps({"scope": "agent", "agent": "Bad Name", "source_id": "x", "text": "hello"})})
        self.r.xadd(key, {"other": "field"})
        self.start()
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "good", "text": "good job"})
        self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "good")))
        self.assertTrue(wait_until(lambda: self.pending() == 0 and self.r.xlen(key) == 0))
        self.assertEqual(self.indexer.dropped, 5)
        self.assertEqual(self.client.stats({"scope": "agent", "agent": "bob"})["records"], 1)

    def test_a_transient_failure_leaves_the_job_pending_and_it_is_retried(self):
        class Flaky(BagEncoder):
            failures = 2

            def encode(self, texts):
                if self.failures:
                    self.failures -= 1
                    raise RuntimeError("model busy")
                return super().encode(texts)

        self.indexer.store._encoder = Flaky()
        self.start()
        with patch.object(memory_indexer, "QUEUE_RETRY_SECONDS", 0.05):
            enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "r1", "text": "retried fact"})
            self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "r1")))
        self.assertEqual(self.indexer.store._encoder.failures, 0)
        self.assertEqual(self.client.stats({"scope": "agent", "agent": "bob"})["records"], 1)  # indexed exactly once
        self.assertTrue(wait_until(lambda: self.pending() == 0))
        self.assertEqual(self.indexer.dropped, 0)

    def test_an_entry_read_but_never_acknowledged_by_a_crashed_run_is_picked_up_again(self):
        key = queue_key(self.pod, self.tenant)
        self.r.xgroup_create(key, GROUP, id="0", mkstream=True)
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "c1", "text": "crashed mid job"})
        self.r.xreadgroup(GROUP, f"indexer-{os.getpid()}", {key: ">"}, count=10)  # read, then "crash"
        self.assertEqual(self.pending(), 1)
        self.start()
        self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "c1")))
        self.assertTrue(wait_until(lambda: self.pending() == 0))

    def test_the_queue_survives_a_redis_error_in_the_consumer(self):
        real = self.r.xreadgroup
        calls = []

        def flaky(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                raise memory_indexer.redis.ConnectionError("blip")
            return real(*args, **kwargs)

        with patch.object(memory_indexer, "QUEUE_RETRY_SECONDS", 0.05), patch.object(self.r, "xreadgroup", side_effect=flaky):
            self.start()
            enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "b1", "text": "after the blip"})
            self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "b1")))


class ConditionalStartTests(unittest.TestCase):
    def setUp(self):
        daemons._memory_skip_noted.clear()
        self.addCleanup(daemons._memory_skip_noted.clear)

    def ready(self, *, vector_sets=True, model=Path("/opt/model"), modules=True):
        stack = [
            patch("importlib.util.find_spec", return_value=object() if modules else None),
            patch("lib.redis_features.resolve_memory_model_dir", return_value=model),
            patch("lib.redis_features.supports_vector_sets", return_value=vector_sets),
            patch("redis.Redis.from_url", return_value=MagicMock()),
        ]
        for item in stack:
            item.start()
            self.addCleanup(item.stop)

    def test_it_is_off_unless_every_prerequisite_holds(self):
        self.ready()
        self.assertIsNone(daemons.memory_indexer_skip_reason({}))
        self.assertIn("H_MESH_MEMORY_ENABLED=0", daemons.memory_indexer_skip_reason({"H_MESH_MEMORY_ENABLED": "0"}))
        for kwargs, fragment in (
            (dict(modules=False), "[memory] extra"),
            (dict(model=None), "model directory"),
            (dict(vector_sets=False), "Vector Sets"),
        ):
            with self.subTest(kwargs):
                self.ready(**kwargs)
                self.assertIn(fragment, daemons.memory_indexer_skip_reason({}))

    def test_a_redis_that_cannot_be_reached_is_a_skip_not_an_error(self):
        self.ready()
        with patch("redis.Redis.from_url", side_effect=OSError("refused")):
            self.assertIn("could not be reached", daemons.memory_indexer_skip_reason({}))

    def test_enabled_modules_gain_the_indexer_only_when_it_can_run_and_it_is_stoppable(self):
        self.assertEqual(daemons.OPTIONAL_DAEMON_MODULES["memory_indexer"], "services.memory_indexer")
        self.assertIn("memory_indexer", daemons.ALL_DAEMON_MODULES)
        self.assertNotIn("memory_indexer", daemons.DAEMON_MODULES)
        with patch.object(daemons, "memory_indexer_skip_reason", return_value="because"):
            self.assertEqual(set(daemons.enabled_daemon_modules({})), set(daemons.DAEMON_MODULES))
        with patch.object(daemons, "memory_indexer_skip_reason", return_value=None):
            self.assertEqual(daemons.enabled_daemon_modules({})["memory_indexer"], "services.memory_indexer")

    def test_a_skip_is_logged_once_per_reason_and_without_spamming(self):
        with patch.object(daemons, "memory_indexer_skip_reason", return_value="because"), \
                self.assertLogs("daemons", level="INFO") as logged:
            for _ in range(3):
                daemons.enabled_daemon_modules({})
        self.assertEqual([r.getMessage() for r in logged.records], ["memory indexer not started: because"])

    def test_the_real_redis_probe_agrees_with_the_server(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        import redis
        probe = redis.Redis.from_url(os.environ["REDIS_URL"])
        self.addCleanup(probe.close)
        expected = supports_vector_sets(probe)
        with patch("importlib.util.find_spec", return_value=object()), \
                patch("lib.redis_features.resolve_memory_model_dir", return_value=Path("/opt/model")):
            reason = daemons.memory_indexer_skip_reason({"REDIS_URL": os.environ["REDIS_URL"]})
        self.assertEqual(reason is None, expected)

    def test_main_refuses_to_run_without_vector_sets_or_an_encoder(self):
        env = {"POD": "acme", "TENANT": "hq"}
        with patch.dict(os.environ, env), patch("redis.Redis.from_url", return_value=MagicMock()), \
                patch("lib.redis_features.supports_vector_sets", return_value=False):
            with self.assertRaises(SystemExit) as stopped:
                memory_indexer.main()
        self.assertIn("Vector Sets", str(stopped.exception))
        with patch.dict(os.environ, env), patch("redis.Redis.from_url", return_value=MagicMock()), \
                patch("lib.redis_features.supports_vector_sets", return_value=True), \
                patch("lib.vector_memory.MiniLMEncoder", side_effect=RuntimeError("no model")):
            with self.assertRaises(SystemExit) as stopped:
                memory_indexer.main()
        self.assertIn("no model", str(stopped.exception))


if __name__ == "__main__":
    unittest.main()
