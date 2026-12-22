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
import threading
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


def errno_code(name):
    import errno
    return getattr(errno, name)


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


    def test_forget_selectors_are_strict_and_a_refused_forget_removes_nothing(self):
        self.start()
        self.client.index(scope="agent", agent="bob", source_id="s1", text="keep me")
        self.client.index(scope="office", source_id="o1", text="keep me too")
        bad = [
            dict(office="false"), dict(office="true"), dict(office=1), dict(office=0), dict(office=None, agent=None),
            dict(office=True, agent="bob"), dict(office=True, context="main"), dict(agent="bob", office="false"),
            dict(), dict(context="main"), dict(agent=5), dict(agent=["bob"]), dict(agent="office"), dict(agent="Bob"),
            dict(agent="bob", context=3), dict(agent="bob", everything=True), dict(office=True, extra=1),
        ]
        for params in bad:
            with self.subTest(params=params):
                reply = self.client.call("forget", **params)
                self.assertEqual((reply["ok"], reply["error"]), (False, "invalid"), params)
        self.assertEqual(self.client.stats({"scope": "agent", "agent": "bob"})["records"], 1)
        self.assertEqual(self.client.stats()["records"], 1)
        self.assertEqual(self.client.forget(agent="bob", office=False)["result"], {"removed": 1})  # a real false is fine
        self.assertEqual(self.client.forget(office=True)["result"], {"removed": 1})

    def test_forget_waits_for_an_index_in_flight_and_an_index_waits_for_a_forget(self):
        self.start()
        started, release = threading.Event(), threading.Event()

        class Slow(BagEncoder):
            def encode(self, texts):
                started.set()
                release.wait(5)
                return super().encode(texts)

        self.indexer.store._encoder = Slow()
        outcome = {}
        worker = threading.Thread(target=lambda: outcome.update(
            index=self.client.index(scope="agent", agent="bob", source_id="s1", text="slow fact")))
        worker.start()
        self.assertTrue(started.wait(5))
        forgetting = threading.Thread(target=lambda: outcome.update(forget=self.client.forget(agent="bob")))
        forgetting.start()
        time.sleep(0.3)
        self.assertNotIn("forget", outcome)  # queued behind the index, not interleaved with it
        release.set()
        worker.join(5)
        forgetting.join(5)
        self.assertEqual(outcome["index"]["indexed"], True)
        self.assertEqual(outcome["forget"]["result"], {"removed": 1})  # it ran after, so it saw the record
        self.assertEqual(self.client.stats({"scope": "agent", "agent": "bob"})["records"], 0)

    def test_a_request_nested_too_deep_is_refused_and_the_daemon_survives(self):
        self.start()
        deep = b"[" * 100_000 + b"]" * 100_000 + b"\n"
        self.assertLess(len(deep), MAX_REQUEST_BYTES)
        self.assertEqual(json.loads(raw_exchange(self.sock, deep))["error"], "bad_json")
        nested = b'{"method":"ping","params":{"x":' + b"[" * 100_000 + b"]" * 100_000 + b"}}\n"
        self.assertEqual(json.loads(raw_exchange(self.sock, nested))["error"], "bad_json")
        self.assertTrue(self.client.ping())

    def test_peer_credentials_that_cannot_be_read_or_do_not_match_are_refused(self):
        import struct
        same_user = struct.pack("3i", 1, os.geteuid(), 1)
        other = struct.pack("3i", 1, os.geteuid() + 1, 1)
        conn = MagicMock()
        for creds, expected in ((same_user, True), (other, False), (b"\x00\x01", False), (b"", False)):
            conn.getsockopt.return_value = creds
            self.assertEqual(MemoryIndexer._same_user(conn), expected, creds)
        for failure in (OSError("no creds"), ValueError("x"), TypeError("y")):
            conn.getsockopt.side_effect = failure
            self.assertFalse(MemoryIndexer._same_user(conn), failure)
        self.start()
        with patch.object(MemoryIndexer, "_same_user", staticmethod(lambda conn: False)):
            self.assertEqual(self.client.call("ping"), {"ok": False, "error": "forbidden"})  # refused, not served
        self.assertEqual(self.client.call("ping")["ok"], True)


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


    def test_only_a_refused_connection_marks_a_socket_stale(self):
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(self.sock))
        stale.close()
        before = os.lstat(self.sock)
        for failure in (TimeoutError("busy backlog"), PermissionError("no access"), OSError(errno_code("EAGAIN"), "again")):
            probe = MagicMock()
            probe.connect.side_effect = failure
            with self.subTest(failure=failure), patch.object(memory_indexer.socket, "socket", return_value=probe):
                other = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
                with self.assertRaises(SocketPathError):
                    other.start()
            after = os.lstat(self.sock)
            self.assertEqual((after.st_dev, after.st_ino), (before.st_dev, before.st_ino))  # never unlinked
        self.start()  # a genuinely refused (dead) socket is still replaced
        self.assertTrue(self.client.ping())

    def test_a_socket_swapped_while_it_is_being_checked_is_not_removed(self):
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(self.sock))
        stale.close()
        probe, real_socket = MagicMock(), socket.socket

        def refused_after_a_swap(_path):
            os.unlink(self.sock)  # someone replaced the file between the check and the removal
            replacement = real_socket(socket.AF_UNIX, socket.SOCK_STREAM)
            replacement.bind(str(self.sock))
            self.addCleanup(replacement.close)
            raise ConnectionRefusedError()

        probe.connect.side_effect = refused_after_a_swap
        with patch.object(memory_indexer.socket, "socket", return_value=probe), self.assertRaises(SocketPathError):
            self.indexer.start()
        self.assertTrue(os.path.lexists(self.sock))

    @staticmethod
    def pinned(path):
        """True if this process holds an open descriptor on `path` (the O_PATH pin)."""
        for fd in os.listdir("/proc/self/fd"):
            try:
                if os.readlink(f"/proc/self/fd/{fd}").removesuffix(" (deleted)") == str(path):
                    return True
            except OSError:
                continue
        return False

    def test_the_socket_inode_is_pinned_across_the_stale_check_and_for_the_life_of_the_daemon(self):
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(self.sock))
        stale.close()
        seen = []
        probe, real_socket = MagicMock(), socket.socket

        def refused(_path):
            seen.append(self.pinned(self.sock))  # held while the probe runs ...
            os.unlink(self.sock)
            replacement = real_socket(socket.AF_UNIX, socket.SOCK_STREAM)
            replacement.bind(str(self.sock))
            self.addCleanup(replacement.close)
            seen.append(os.lstat(self.sock).st_ino)
            raise ConnectionRefusedError()

        stale_inode = os.lstat(self.sock).st_ino
        probe.connect.side_effect = refused
        with patch.object(memory_indexer.socket, "socket", return_value=probe), self.assertRaises(SocketPathError):
            self.indexer.start()
        self.assertTrue(seen[0])
        self.assertNotEqual(seen[1], stale_inode)  # ... so the replacement could not reuse the inode number
        self.assertFalse(self.pinned(self.sock))  # and the pin is released afterwards
        os.unlink(self.sock)
        self.start()
        self.assertTrue(self.pinned(self.sock))  # our own socket stays pinned while we run
        self.indexer.shutdown()
        self.assertFalse(self.pinned(self.sock))
        self.assertFalse(os.path.lexists(self.sock))

    def test_without_o_path_the_daemon_still_binds_and_removes_only_its_own_socket(self):
        with patch.object(memory_indexer, "_pin", return_value=None):
            stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            stale.bind(str(self.sock))
            stale.close()
            self.start()
            self.assertEqual(self.indexer._socket_pin, None)
            self.indexer.shutdown()
        self.assertFalse(os.path.lexists(self.sock))

    def test_a_socket_that_vanishes_between_the_check_and_the_pin_is_refused_cleanly(self):
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(self.sock))
        stale.close()
        real_pin = memory_indexer._pin

        def vanished(path):
            os.unlink(path)
            return real_pin(path)

        with patch.object(memory_indexer, "_pin", side_effect=vanished), self.assertRaises(SocketPathError):
            self.indexer.start()

    def test_shutdown_removes_only_the_socket_this_instance_created(self):
        self.start()
        mine = os.lstat(self.sock)
        os.unlink(self.sock)  # another instance took over the path ...
        successor = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        self.addCleanup(successor.shutdown)
        successor.start()
        theirs = os.lstat(self.sock)
        self.assertNotEqual((theirs.st_dev, theirs.st_ino), (mine.st_dev, mine.st_ino))
        self.indexer.shutdown()
        self.assertTrue(wait_until(self.client.ping))  # ... and the old one's shutdown left it alone
        self.assertEqual(os.lstat(self.sock).st_ino, theirs.st_ino)

    def test_a_refused_start_never_removes_the_socket_of_the_instance_that_holds_it(self):
        self.start()
        second = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        with self.assertRaises(SocketPathError):
            second.start()
        second.shutdown()
        self.assertTrue(self.client.ping())

    def test_shutdown_closes_idle_clients_joins_every_worker_and_bounds_a_stuck_operation(self):
        self.start()
        idle = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(idle.close)
        idle.connect(str(self.sock))
        self.assertTrue(wait_until(lambda: len(self.indexer._conns) == 1))
        workers = [*self.indexer._threads, *self.indexer._conn_threads]
        began = time.monotonic()
        self.indexer.shutdown()
        self.assertLess(time.monotonic() - began, 3)  # an idle client does not hold it up
        self.assertFalse(any(t.is_alive() for t in workers))
        idle.settimeout(2)
        self.assertEqual(idle.recv(10), b"")  # the client was closed from our side
        self.assertEqual((self.indexer._conns, self.indexer._conn_threads), (set(), set()))

    def test_nothing_commits_after_shutdown_returns_even_when_an_operation_was_stuck(self):
        self.start()
        started, release = threading.Event(), threading.Event()

        class Stuck(BagEncoder):
            def encode(self, texts):
                started.set()
                release.wait(10)
                return super().encode(texts)

        self.indexer.store._encoder = Stuck()
        reply = {}
        worker = threading.Thread(target=lambda: reply.update(self.client.call("index", scope="agent", agent="bob", source_id="s1", text="late fact")))
        worker.start()
        self.assertTrue(started.wait(5))
        with patch.object(memory_indexer, "SHUTDOWN_SECONDS", 0.3):
            self.indexer.shutdown()  # gives up on the stuck operation at its deadline
        release.set()
        worker.join(5)
        time.sleep(0.2)
        scope = agent_scope("bob")
        self.assertEqual(self.r.hlen(self.indexer.store.key(scope, "mem.records")), 0)
        self.assertEqual(int(self.r.execute_command("VCARD", self.indexer.store.key(scope, "mem.vec"))), 0)
        self.assertFalse(self.r.exists(self.indexer.store.dedup_key(scope, "s1")))
        self.assertNotEqual(reply.get("result", {}).get("indexed"), True)
        with self.assertRaises(memory_indexer.ShuttingDown):
            with self.indexer._operation():
                pass


class QueueTests(IndexerCase):
    def indexed(self, scope, source_id):
        marker = self.r.get(self.indexer.store.dedup_key(scope, source_id))  # one read: it can expire between two
        return marker is not None and not marker.startswith(b"pending:")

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

    def test_an_entry_a_dead_consumer_left_pending_is_claimed_once_it_has_idled(self):
        key = queue_key(self.pod, self.tenant)
        self.r.xgroup_create(key, GROUP, id="0", mkstream=True)
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "c1", "text": "crashed mid job"})
        self.r.xreadgroup(GROUP, "indexer-424242", {key: ">"}, count=10)  # an old, differently named run: read, then "crash"
        self.assertEqual(self.pending(), 1)
        with patch.object(memory_indexer, "CLAIM_MIN_IDLE_MS", 0):
            self.start()
            self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "c1")))
        self.assertTrue(wait_until(lambda: self.pending() == 0))

    def test_a_job_another_consumer_is_still_working_on_is_not_stolen(self):
        key = queue_key(self.pod, self.tenant)
        self.r.xgroup_create(key, GROUP, id="0", mkstream=True)
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "c1", "text": "in flight elsewhere"})
        self.r.xreadgroup(GROUP, "indexer-424242", {key: ">"}, count=10)
        self.start()  # CLAIM_MIN_IDLE_MS is 30 s: far longer than this test
        time.sleep(0.6)
        self.assertEqual(self.pending(), 1)
        self.assertFalse(self.r.exists(self.indexer.store.dedup_key(agent_scope("bob"), "c1")))

    def test_a_restart_is_the_same_consumer_so_its_own_pending_jobs_are_retried_at_once(self):
        self.assertEqual(memory_indexer.CONSUMER, "indexer")  # no pid in the name
        gate = {"down": True}

        class Unavailable(BagEncoder):
            def encode(self, texts):
                if gate["down"]:
                    raise RuntimeError("model busy")
                return super().encode(texts)

        self.indexer.store._encoder = Unavailable()
        with patch.object(memory_indexer, "QUEUE_RETRY_SECONDS", 0.05):
            self.start()
            enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "p1", "text": "left pending"})
            self.assertTrue(wait_until(lambda: self.pending() == 1))
            self.indexer.shutdown()
            gate["down"] = False
            restarted = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=BagEncoder())  # another process
            self.addCleanup(restarted.shutdown)
            restarted.start()
            self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "p1")))
        self.assertTrue(wait_until(lambda: self.pending() == 0))
        names = [c["name"] for c in self.r.xinfo_consumers(queue_key(self.pod, self.tenant), GROUP)]
        self.assertEqual({n.decode() if isinstance(n, bytes) else n for n in names}, {"indexer"})

    def test_a_result_that_indexed_nothing_leaves_the_job_pending_and_nothing_is_acknowledged(self):
        for reason in ("vector_sets_unsupported", "redis_unavailable", "in_progress"):
            with self.subTest(reason=reason), patch.object(
                    self.indexer.store, "index_record", return_value={"indexed": False, "reason": reason, "retryable": True}):
                self.assertEqual(self.indexer._process({b"job": json.dumps({"scope": "office", "source_id": "j1", "text": "hello"}).encode()}), "retry")
        for result, outcome in (
            ({"indexed": True, "seq": 1}, "done"), ({"indexed": False, "reason": "duplicate"}, "done"),
            ({"indexed": False, "reason": "empty"}, "done"), ({"indexed": False, "reason": "interrupted"}, "dropped"),
        ):
            with self.subTest(result=result), patch.object(self.indexer.store, "index_record", return_value=result):
                self.assertEqual(self.indexer._process({b"job": json.dumps({"scope": "office", "source_id": "j1", "text": "hello"}).encode()}), outcome)

    def test_a_job_is_kept_while_vector_sets_are_unavailable_and_indexed_once_they_return(self):
        down = {"on": True}
        real = self.indexer.store.index_record

        def index(**job):
            if down["on"]:
                return {"indexed": False, "reason": "vector_sets_unsupported", "retryable": True}
            return real(**job)

        with patch.object(self.indexer.store, "index_record", side_effect=index), \
                patch.object(memory_indexer, "QUEUE_RETRY_SECONDS", 0.05):
            self.start()
            enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "k1", "text": "keep this job"})
            time.sleep(0.5)
            self.assertEqual((self.pending(), self.r.xlen(queue_key(self.pod, self.tenant))), (1, 1))  # not acked, not deleted
            self.assertEqual(self.indexer.dropped, 0)
            down["on"] = False
            self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "k1")))
        self.assertTrue(wait_until(lambda: self.pending() == 0))

    def test_a_job_that_keeps_being_retried_does_not_starve_newer_jobs(self):
        real = self.indexer.store.index_record

        def index(**job):
            if job["source_id"] == "stuck":
                return {"indexed": False, "reason": "in_progress", "retryable": True}
            return real(**job)

        with patch.object(self.indexer.store, "index_record", side_effect=index), \
                patch.object(memory_indexer, "QUEUE_RETRY_SECONDS", 0.05):
            enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "stuck", "text": "never done"})
            self.start()
            for n in range(3):
                enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": f"new{n}", "text": f"newer job {n}"})
            self.assertTrue(wait_until(lambda: all(self.indexed(agent_scope("bob"), f"new{n}") for n in range(3))))
            self.assertEqual(self.pending(), 1)  # only the stuck one remains, and it is still being retried
            self.assertEqual(self.indexer.dropped, 0)

    def test_oversized_and_too_deeply_nested_stream_entries_are_dropped_for_good(self):
        key = queue_key(self.pod, self.tenant)
        self.r.xadd(key, {"job": b"[" * 100_000 + b"]" * 100_000})
        self.r.xadd(key, {"job": json.dumps({"scope": "office", "source_id": "big", "text": "x" * (MAX_REQUEST_BYTES + 10)})})
        self.start()
        enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "ok", "text": "fine job"})
        self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "ok")))
        self.assertTrue(wait_until(lambda: self.pending() == 0 and self.r.xlen(key) == 0))
        self.assertEqual(self.indexer.dropped, 2)
        self.assertEqual(self.client.stats()["records"], 0)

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


    def test_an_encoder_failure_of_any_kind_keeps_a_valid_job_pending_instead_of_dropping_it(self):
        job = {b"job": json.dumps({"scope": "agent", "agent": "bob", "source_id": "e1", "text": "valid job"}).encode()}
        for failure in (ValueError("encoder said no"), TypeError("encoder tripped"), KeyError("k"), RuntimeError("busy")):
            with self.subTest(failure=type(failure).__name__), patch.object(self.indexer.store, "index_record", side_effect=failure):
                self.assertEqual(self.indexer._process(job), "retry")
        self.assertEqual(self.indexer.dropped, 0)

        class Flaky(BagEncoder):
            failures = [ValueError("a"), TypeError("b")]

            def encode(self, texts):
                if self.failures:
                    raise self.failures.pop(0)
                return super().encode(texts)

        self.indexer.store._encoder = Flaky()
        with patch.object(memory_indexer, "QUEUE_RETRY_SECONDS", 0.05):
            self.start()
            enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": "e2", "text": "indexed after two failures"})
            self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "e2")))
        self.assertEqual(self.indexer.dropped, 0)
        self.assertTrue(wait_until(lambda: self.pending() == 0))

    def test_only_a_malformed_entry_is_dropped_and_each_kind_is_caught_while_reading_it(self):
        for fields in (
            {b"job": b"not json"}, {b"job": b"[1]"}, {b"other": b"x"}, {b"job": b"\xff"},
            {b"job": json.dumps({"scope": "agent", "text": "no source"}).encode()},
            {b"job": json.dumps({"scope": "agent", "agent": "Bad Name", "source_id": "x", "text": "t"}).encode()},
            {b"job": json.dumps({"scope": "office", "source_id": "x", "text": 5}).encode()},
            {b"job": json.dumps({"scope": "office", "source_id": "x", "text": "t", "ttl_seconds": 0}).encode()},
        ):
            with self.subTest(fields=fields), patch.object(self.indexer.store, "index_record", side_effect=AssertionError("must not be reached")):
                self.assertEqual(self.indexer._process(fields), "dropped")
        self.assertEqual(self.indexer.dropped, 8)

    def test_an_unknown_or_misspelled_field_and_unencodable_text_are_refused_not_silently_accepted(self):
        self.start()
        base = dict(scope="agent", agent="bob", source_id="s1", text="hello world")
        for change in (
            dict(ttl_second=60), dict(contxt="main"), dict(extra=1), dict(text="a \ud800 b"),
            dict(pairs=[{"role": "user", "content": "x\udfff"}]), dict(ttl_seconds=315_360_001),
        ):
            with self.subTest(change=change):
                reply = self.client.call("index", **{**base, **change})
                self.assertEqual((reply["ok"], reply["error"]), (False, "invalid"), change)
        self.assertEqual(self.client.stats({"scope": "agent", "agent": "bob"})["records"], 0)
        self.assertEqual(self.client.index(**base)["indexed"], True)  # the same job without the typo is fine

    def test_a_queue_entry_with_an_unknown_field_or_unencodable_text_is_dropped_for_good(self):
        for job in (
            {"scope": "office", "source_id": "x", "text": "t", "ttl_second": 60},
            {"scope": "office", "source_id": "x", "text": "a \ud800 b"},
            {"scope": "office", "source_id": "x", "text": "ok", "pairs": [{"role": "user", "content": "\udfff"}]},
            {"scope": "office", "source_id": "x", "text": "ok", "ttl_seconds": 10 ** 11},
        ):
            with self.subTest(job=job), patch.object(self.indexer.store, "index_record", side_effect=AssertionError("must not be reached")):
                self.assertEqual(self.indexer._process({b"job": json.dumps(job).encode()}), "dropped")
        self.assertEqual(self.indexer.dropped, 4)

    def test_the_pending_cursor_rotates_so_a_full_slice_of_failing_jobs_cannot_starve_the_next(self):
        key = queue_key(self.pod, self.tenant)
        self.r.xgroup_create(key, GROUP, id="0", mkstream=True)
        for name in ("stuck1", "stuck2", "reachable"):
            enqueue_index_job(self.r, self.pod, self.tenant, {"scope": "agent", "agent": "bob", "source_id": name, "text": f"job {name}"})
        self.r.xreadgroup(GROUP, memory_indexer.CONSUMER, {key: ">"}, count=10)  # all three pending, as after a restart
        self.assertEqual(self.pending(), 3)
        real = self.indexer.store.index_record

        def index(**job):
            if job["source_id"].startswith("stuck"):
                return {"indexed": False, "reason": "in_progress", "retryable": True}
            return real(**job)

        with patch.object(self.indexer.store, "index_record", side_effect=index), \
                patch.object(memory_indexer, "MAX_PENDING_PER_CYCLE", 2), patch.object(memory_indexer, "QUEUE_BATCH", 1), \
                patch.object(memory_indexer, "QUEUE_RETRY_SECONDS", 0.05):
            self.start()
            self.assertTrue(wait_until(lambda: self.indexed(agent_scope("bob"), "reachable")))
            self.assertEqual(self.pending(), 2)  # the stuck ones stay, and are still tried

    def test_a_client_accepted_as_shutdown_begins_is_refused_not_missed_or_joined_unstarted(self):
        self.start()
        late = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(late.close)
        late.settimeout(5)
        with self.indexer._track:  # the accept loop reaches registration and waits here
            late.connect(str(self.sock))
            time.sleep(0.3)
            self.indexer.stop.set()  # shutdown has begun before the client is registered
        reply = b""
        while not reply.endswith(b"\n"):
            chunk = late.recv(4096)
            if not chunk:
                break
            reply += chunk
        self.assertEqual(json.loads(reply), {"ok": False, "error": "shutting_down"})
        self.assertEqual((self.indexer._conns, self.indexer._conn_threads), (set(), set()))
        self.indexer.shutdown()  # joins only started threads: no RuntimeError

    def test_a_connection_thread_that_cannot_start_is_unregistered_and_its_client_closed(self):
        self.start()
        real_start = threading.Thread.start

        def start(thread):
            if thread.name == "memory-conn":
                raise RuntimeError("can't start new thread")
            return real_start(thread)

        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(client.close)
        client.settimeout(5)
        with patch.object(threading.Thread, "start", start):
            client.connect(str(self.sock))
            self.assertEqual(json.loads(client.recv(4096)), {"ok": False, "error": "shutting_down"})
            self.assertEqual((self.indexer._conns, self.indexer._conn_threads), (set(), set()))
        self.assertTrue(wait_until(self.client.ping))  # the slot was returned and the daemon still serves
        self.indexer.shutdown()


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

    def test_the_model_is_checked_against_its_checksums_before_the_indexer_is_enabled(self):
        self.ready()
        with patch("lib.redis_features.resolve_memory_model_dir", return_value=Path("/opt/model")) as resolve:
            self.assertIsNone(daemons.memory_indexer_skip_reason({}))
        self.assertIs(resolve.call_args.kwargs["verify_checksums"], True)
        with patch("lib.redis_features.resolve_memory_model_dir", return_value=None):
            self.assertIn("model directory", daemons.memory_indexer_skip_reason({}))  # a failed checksum is a skip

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
