"""Host-side vector memory for the headless and openshell ports.

Covers the h-agent context metrics in ``lib/h_agent_contract.py``, ``ChatMemory.trim_hot``, the
helpers of ``lib/port_memory.py`` and BOTH ports end to end on real Redis 8 with the real memory
indexer (deterministic fake encoder), a fake ``h-agent`` executable and a fake OpenShell client.
"""
import dataclasses
import itertools
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import redis
from openshell import ExecResult

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))
TESTS = Path(__file__).resolve().parent
for extra in (TESTS, TESTS.parent):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

import fake_h_agent
from core.channels import send
from core.envelope import parse
from core.keys import prefix
from lib import port_memory
from lib.chat_memory import ChatMemory
from lib.h_agent_contract import (
    HeadlessResult,
    StreamAccumulator,
    build_json_stdin,
    live_event,
    parse_json_result,
    parse_stream_event,
)
from lib.redis_features import supports_vector_sets
from lib.vector_memory import SOCKET_NAME, clean_text, MemoryClient, VectorMemoryStore, agent_scope, queue_key
from modules.headless.port import deliver_headless
from modules.openshell.port import deliver_openshell
from _office_redis_helper import isolated_office_redis
from test_memory_indexer import wait_until
from test_openshell_port import _json_result, _wire_stream
from test_vector_memory import BagEncoder
from services.memory_indexer import MemoryIndexer

METRICS = ("history_bytes_included", "rendered_prompt_bytes", "context_tokens")
# The test encoder is a bag of words and recall keeps hits scoring >= 0.55, so the question repeats the fact's words.
FACT = "deploy window friday evening"
ASK = "remind me deploy window friday evening"
AGAIN = "again deploy window friday evening"


def completed(**extra):
    base = {"run_id": "r1", "provider": "claude", "status": "completed", "response": "hi", "duration_ms": 7}
    base.update(extra)
    return base


class ContractMetricsTests(unittest.TestCase):
    def test_the_three_metrics_are_parsed_from_a_json_result(self):
        result = parse_json_result(json.dumps(completed(history_bytes_included=10, rendered_prompt_bytes=20, context_tokens=30)), 0)
        self.assertTrue(result.ok)
        self.assertEqual((result.history_bytes_included, result.rendered_prompt_bytes, result.context_tokens), (10, 20, 30))
        zero = parse_json_result(json.dumps(completed(history_bytes_included=0, rendered_prompt_bytes=0, context_tokens=0)), 0)
        self.assertEqual((zero.history_bytes_included, zero.rendered_prompt_bytes, zero.context_tokens), (0, 0, 0))

    def test_an_older_h_agent_that_omits_them_leaves_them_none(self):
        result = parse_json_result(json.dumps(completed()), 0)
        self.assertTrue(result.ok)
        self.assertEqual([getattr(result, name) for name in METRICS], [None, None, None])
        self.assertEqual([getattr(HeadlessResult(returncode=0, status="completed"), name) for name in METRICS], [None] * 3)

    def test_an_invalid_metric_reads_as_absent_and_never_fails_the_run(self):
        for bad in (True, False, -1, 1.5, "5", None, [3], {"n": 3}, float("nan")):
            for name in METRICS:
                with self.subTest(name=name, bad=repr(bad)):
                    text = json.dumps(completed(**{name: bad, "context_tokens": 9} if name != "context_tokens" else {name: bad}))
                    result = parse_json_result(text, 0)
                    self.assertTrue(result.ok, (name, bad))
                    self.assertIsNone(getattr(result, name))
        mixed = parse_json_result(json.dumps(completed(history_bytes_included=True, rendered_prompt_bytes=5, context_tokens=-3)), 0)
        self.assertEqual((mixed.history_bytes_included, mixed.rendered_prompt_bytes, mixed.context_tokens), (None, 5, None))

    def test_a_failed_result_keeps_the_metrics_it_reported(self):
        body = {"run_id": "r1", "provider": "claude", "status": "failed", "duration_ms": 3, "context_tokens": 77,
                "error": {"code": "vendor_error", "message": "x"}}
        result = parse_json_result(json.dumps(body), 1)
        self.assertEqual((result.status, result.context_tokens), ("failed", 77))

    def stream(self, terminal_type="run.completed", **fields):
        lines = [{"run_id": "r1", "provider": "claude", "sequence": 1, "type": "run.started"}]
        terminal = {"run_id": "r1", "provider": "claude", "sequence": 2, "type": terminal_type,
                    "status": terminal_type.split(".")[1], "duration_ms": 4}
        if terminal_type == "run.completed":
            terminal["response"] = "answer"
        terminal.update(fields)
        lines.append(terminal)
        return lines

    def fold(self, lines, returncode=0):
        accumulator = StreamAccumulator()
        for line in lines:
            accumulator.feed(json.dumps(line))
        return accumulator.finalize(returncode)

    def test_the_stream_accumulator_exposes_the_metrics_of_the_terminal_event(self):
        result = self.fold(self.stream(history_bytes_included=11, rendered_prompt_bytes=22, context_tokens=33))
        self.assertTrue(result.ok)
        self.assertEqual((result.history_bytes_included, result.rendered_prompt_bytes, result.context_tokens), (11, 22, 33))
        absent = self.fold(self.stream())
        self.assertTrue(absent.ok)
        self.assertEqual([getattr(absent, name) for name in METRICS], [None] * 3)
        invalid = self.fold(self.stream(history_bytes_included=True, rendered_prompt_bytes=-1, context_tokens="9"))
        self.assertTrue(invalid.ok)
        self.assertEqual([getattr(invalid, name) for name in METRICS], [None] * 3)

    def test_a_stream_that_failed_or_contradicts_itself_still_reports_what_it_measured(self):
        failed = self.fold(self.stream("run.failed", context_tokens=5, error={"code": "vendor_error", "message": "x"}), 1)
        self.assertEqual((failed.status, failed.context_tokens), ("failed", 5))
        lying = self.fold(self.stream(status="cancelled", rendered_prompt_bytes=8))  # run.completed claiming "cancelled"
        self.assertEqual((lying.status, lying.rendered_prompt_bytes), ("failed", 8))
        interrupted = self.fold(self.stream("run.cancelled", history_bytes_included=2), 0)
        self.assertEqual((interrupted.status, interrupted.history_bytes_included), ("cancelled", 2))

    def test_a_completed_event_with_a_failing_exit_keeps_its_metrics(self):
        result = self.fold(self.stream(history_bytes_included=1, rendered_prompt_bytes=2, context_tokens=3, usage={"input_tokens": 4}), 1)
        self.assertEqual((result.status, result.error["code"], result.usage), ("failed", "invalid_result", {"input_tokens": 4}))
        self.assertEqual((result.history_bytes_included, result.rendered_prompt_bytes, result.context_tokens), (1, 2, 3))

    def test_the_metric_fields_come_after_every_older_field_so_positional_use_is_unchanged(self):
        names = [f.name for f in dataclasses.fields(HeadlessResult)]
        self.assertEqual(names[-3:], list(METRICS))
        self.assertEqual(names[-5:-3], ["error", "stderr"])
        self.assertEqual(HeadlessResult(0, "completed", "r", "run", "claude", 5).duration_ms, 5)

    def test_live_events_carry_only_valid_metrics_and_only_on_a_terminal_event(self):
        event = parse_stream_event(json.dumps(self.stream(history_bytes_included=1, rendered_prompt_bytes=True, context_tokens=3)[1]))
        live = live_event(event)
        self.assertEqual((live["history_bytes_included"], live["context_tokens"]), (1, 3))
        self.assertNotIn("rendered_prompt_bytes", live)  # a bool is not a size
        started = parse_stream_event(json.dumps({"run_id": "r1", "provider": "claude", "sequence": 1, "type": "run.started", "context_tokens": 4}))
        self.assertNotIn("context_tokens", live_event(started))
        plain = live_event(parse_stream_event(json.dumps(self.stream()[1])))
        self.assertTrue(all(name not in plain for name in METRICS))  # older h-agent: the event is unchanged


class RealRedisCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="pm"))
        if not supports_vector_sets(self.office.r):
            self.skipTest("Redis server has no Vector Sets (needs Redis 8)")
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant


class TrimHotTests(RealRedisCase):
    def setUp(self):
        super().setUp()
        self.memory = ChatMemory(self.r, self.pod, self.tenant, "bob", ttl_seconds_max=3600)

    def commit(self, chat, n):
        for i in range(1, n + 1):
            self.assertTrue(self.memory.commit_exchange(chat, f"q{i}", f"a{i}", stream_id=f"s{i}", ttl_seconds=3600))

    def contents(self, chat):
        return [t["content"] for t in self.memory.read_turns(chat)]

    def test_the_oldest_turns_go_the_newest_stay_and_their_keys_are_deleted(self):
        self.commit("c", 4)
        index = self.memory._index_key("c")
        doomed = [k for k in self.r.zrange(index, 0, 3)]
        self.assertEqual(self.memory.trim_hot("c", 4), 4)
        self.assertEqual(self.contents("c"), ["q3", "a3", "q4", "a4"])
        self.assertEqual(self.r.zcard(index), 4)
        self.assertEqual(self.r.exists(*doomed), 0)  # the trimmed turns are really gone, not just unindexed
        self.assertEqual(self.memory.trim_hot("c", 4), 0)  # idempotent
        self.assertEqual(self.contents("c"), ["q3", "a3", "q4", "a4"])

    def test_dedup_markers_survive_so_a_retried_stream_id_is_still_a_no_op(self):
        self.commit("c", 3)
        self.memory.trim_hot("c", 2)
        self.assertEqual(self.contents("c"), ["q3", "a3"])
        self.assertFalse(self.memory.commit_exchange("c", "again", "again", stream_id="s1", ttl_seconds=3600))
        self.assertEqual(self.contents("c"), ["q3", "a3"])
        self.assertTrue(self.memory.commit_exchange("c", "q4", "a4", stream_id="s4", ttl_seconds=3600))
        self.assertEqual(self.contents("c"), ["q3", "a3", "q4", "a4"])

    def test_it_touches_only_its_own_chat_and_agent(self):
        self.commit("c", 3)
        self.commit("other", 3)
        ChatMemory(self.r, self.pod, self.tenant, "alice", ttl_seconds_max=3600).commit_exchange(
            "c", "alice-q", "alice-a", stream_id="x1", ttl_seconds=3600)
        self.memory.trim_hot("c", 2)
        self.assertEqual(len(self.memory.read_turns("other")), 6)
        self.assertEqual(len(ChatMemory(self.r, self.pod, self.tenant, "alice", ttl_seconds_max=3600).read_turns("c")), 2)

    def test_zero_clears_the_hot_buffer_and_an_unknown_chat_is_a_no_op(self):
        self.commit("c", 2)
        self.assertEqual(self.memory.trim_hot("c", 0), 4)
        self.assertEqual(self.memory.read_turns("c"), [])
        self.assertEqual(self.memory.trim_hot("never-seen", 2), 0)
        self.assertEqual(self.memory.trim_hot("c", 10), 0)

    def test_an_odd_count_may_leave_an_orphan_that_the_history_pairs_drop(self):
        self.commit("c", 2)
        self.assertEqual(self.memory.trim_hot("c", 3), 1)
        self.assertEqual(self.contents("c"), ["a1", "q2", "a2"])
        self.assertEqual([m["content"] for m in json.loads(build_json_stdin("now", self.memory.read_turns("c")))["history"]], ["q2", "a2"])

    def foreign_members(self, chat):
        """One member of each kind `_TRIM_HOT` must refuse, with the key it names present in Redis."""
        members = {
            "a dedup key": self.memory._dedup_key(chat, "s1"),
            "another chat's turn": self.memory._turn_key("other", 5),
            "a malformed timestamp": self.memory._turn_key(chat, 7) + "x",
            "no timestamp": self.memory._turn_key(chat, 7)[:-1],
        }
        for key in members.values():
            self.r.set(key, "x")  # the dedup marker already exists; a plain value stands in for the rest
        return members

    def test_a_foreign_member_aborts_the_whole_trim_with_no_partial_mutation(self):
        self.commit("c", 3)
        index = self.memory._index_key("c")
        turns = self.r.zrange(index, 0, -1)
        foreign = list(self.foreign_members("c").values())
        self.r.zadd(index, {key: n for n, key in enumerate(foreign)})  # the lowest scores: all four sort first
        before = self.r.zrange(index, 0, -1, withscores=True)
        self.assertEqual(len(before), len(turns) + len(foreign))
        for keep in (0, 2, 5, 6, len(before) - 1):  # every size that dooms at least one foreign member
            with self.subTest(keep=keep), self.assertRaises(redis.ResponseError):
                self.memory.trim_hot("c", keep)
            self.assertEqual(self.r.zrange(index, 0, -1, withscores=True), before)
            self.assertEqual(self.r.exists(*foreign, *turns), len(foreign) + len(turns))  # every key is still there
        self.assertEqual(self.memory.trim_hot("c", len(before)), 0)  # nothing is doomed: a no-op, not an error
        self.assertEqual(self.r.zrange(index, 0, -1, withscores=True), before)
        self.r.zrem(index, *foreign)
        self.assertEqual(len(self.memory.read_turns("c")), 6)
        self.assertEqual(self.memory.trim_hot("c", 2), 4)
        self.assertEqual(self.contents("c"), ["q3", "a3"])

    def test_every_kind_of_foreign_member_is_refused_before_a_legitimate_turn_is_deleted(self):
        kinds = self.foreign_members("probe")
        for n, (kind, key) in enumerate(kinds.items()):
            chat = f"kind{n}"
            self.commit(chat, 3)
            index = self.memory._index_key(chat)
            turns = self.r.zrange(index, 0, -1)
            scores = [score for _, score in self.r.zrange(index, 0, -1, withscores=True)]
            member = key.replace("probe", chat)
            self.r.set(member, "x")
            # sorted AFTER the oldest exchange but before the rest: the legitimate turns ahead of it would be
            # deleted first if the check ran per member instead of as a preflight
            self.r.zadd(index, {member: (scores[1] + scores[2]) / 2})
            before = self.r.zrange(index, 0, -1, withscores=True)
            self.assertEqual([m for m, _ in before][2], member.encode(), kind)
            with self.subTest(kind=kind), self.assertRaises(redis.ResponseError):
                self.memory.trim_hot(chat, 4)
            self.assertEqual(self.r.zrange(index, 0, -1, withscores=True), before, kind)
            self.assertEqual(self.r.exists(member, *turns), 1 + len(turns), kind)
            self.r.zrem(index, member)
            self.assertEqual(self.memory.trim_hot(chat, 4), 2, kind)  # without it the same trim goes through

    def test_bad_arguments_and_a_wrong_typed_index_are_errors_that_change_nothing(self):
        self.commit("c", 2)
        for bad in (-1, True, 1.5, "2", None, 2 ** 31):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.memory.trim_hot("c", bad)
        for chat in ("", "a.b"):
            with self.assertRaises(ValueError):
                self.memory.trim_hot(chat, 2)
        self.assertEqual(len(self.memory.read_turns("c")), 4)
        self.r.set(self.memory._index_key("broken"), "not a zset")
        with self.assertRaises(redis.ResponseError):
            self.memory.trim_hot("broken", 2)
        self.assertEqual(self.r.get(self.memory._index_key("broken")), b"not a zset")


class PortMemoryHelperTests(unittest.TestCase):
    """The pure parts of lib/port_memory.py (no Redis, no daemon)."""

    def hit(self, seq, text, *, agent="bob", context="ctx", scope="agent", **extra):
        return {"record_id": f"{seq}-ab", "scope": scope, "agent": agent, "context": context, "seq": seq,
                "text": text, "score": 0.9, "via": "semantic", "source_id": f"s{seq}", **extra}

    def recall(self, found, hot=(), **kwargs):
        with patch.object(MemoryClient, "recall", return_value=found) as call:
            out = port_memory.recall_for_turn("what was the plan", agent="bob", context="ctx", hot_turns=list(hot),
                                              socket_path="/nonexistent/memory.sock", enabled_env={}, **kwargs)
        return out, call

    def test_the_switches_make_it_a_no_op_that_never_asks_the_daemon(self):
        base = dict(agent="bob", socket_path="/nonexistent/s", hot_turns=[])
        with patch.object(MemoryClient, "recall", side_effect=AssertionError("must not be asked")):
            self.assertEqual(port_memory.recall_for_turn("q", context=None, enabled_env={}, **base), ([], ""))
            for prompt in ("", "   ", None, 5):
                self.assertEqual(port_memory.recall_for_turn(prompt, context="ctx", enabled_env={}, **base), ([], ""))
            self.assertEqual(port_memory.recall_for_turn("q", context="ctx", enabled_env={"H_MESH_MEMORY_ENABLED": "0"}, **base), ([], ""))
            self.assertEqual(port_memory.recall_for_turn("q", context="ctx", enabled_env={"H_MESH_PORT_MEMORY_RECALL": "0"}, **base), ([], ""))

    def test_the_switches_ignore_surrounding_whitespace_like_the_daemon_does(self):
        for value in ("0", " 0 ", "\t0\n"):
            self.assertFalse(port_memory.memory_enabled({"H_MESH_MEMORY_ENABLED": value}), repr(value))
        for value in ("1", "", " ", "00", "false"):
            self.assertTrue(port_memory.memory_enabled({"H_MESH_MEMORY_ENABLED": value}), repr(value))
        with patch.object(MemoryClient, "recall", side_effect=AssertionError("must not be asked")):
            for name in ("H_MESH_MEMORY_ENABLED", "H_MESH_PORT_MEMORY_RECALL"):
                self.assertEqual(port_memory.recall_for_turn("q", agent="bob", context="ctx", hot_turns=[],
                                 socket_path="/nonexistent/s", enabled_env={name: " 0 "}), ([], ""))
        self.assertEqual(self.enqueue_checked("q", "a", enabled_env={"H_MESH_MEMORY_ENABLED": " 0 "}), (False, []))

    def test_any_failure_after_the_commit_is_swallowed_so_the_reply_still_goes_out(self):
        for failure in (RuntimeError("boom"), OSError("disk"), redis.ConnectionError("down"), KeyError("k"), MemoryError("m")):
            with self.subTest(failure=type(failure).__name__):
                with patch.object(port_memory, "supports_vector_sets", return_value=True), \
                        patch.object(port_memory, "enqueue_index_job", side_effect=failure):
                    self.assertFalse(port_memory.enqueue_exchange_memory(
                        MagicMock(), "testpod", "t", "bob", context="ctx", stream_id="e" * 32, user_text="q", assistant_text="a",
                        cli="claude", source="headless", enabled_env={}))
                with patch.object(port_memory, "supports_vector_sets", side_effect=failure):
                    self.assertFalse(port_memory.enqueue_exchange_memory(
                        MagicMock(), "testpod", "t", "bob", context="ctx", stream_id="e" * 32, user_text="q", assistant_text="a",
                        cli="claude", source="headless", enabled_env={}))
                memory = MagicMock()
                memory.trim_hot.side_effect = failure
                self.assertFalse(port_memory.maybe_rollover_hot_memory(
                    memory, "ctx", self.result(context_tokens=9), environ={"HEADLESS_ROLLOVER_TOKENS": "1"}))

    def trickle(self, interval=0.3):
        """A daemon stand-in that answers every request with one byte at a time, never ending the line."""
        run_dir = Path(tempfile.mkdtemp(prefix="pm-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, run_dir, True)
        path = run_dir / "memory.sock"
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(str(path))
        server.listen(4)
        stop = threading.Event()

        def serve():
            server.settimeout(0.1)
            while not stop.is_set():
                try:
                    conn, _ = server.accept()
                except (socket.timeout, OSError):
                    continue
                with conn:
                    try:
                        conn.recv(65536)
                        while not stop.is_set():
                            conn.sendall(b"x")
                            time.sleep(interval)
                    except OSError:
                        pass

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()

        def close():
            stop.set()
            thread.join(5)
            server.close()

        self.addCleanup(close)
        return path

    def test_a_peer_trickling_bytes_inside_the_read_timeout_cannot_stall_a_call_past_the_total_timeout(self):
        path = self.trickle()
        began = time.monotonic()
        reply = MemoryClient(path, connect_timeout=0.15, read_timeout=1.0, total_timeout=0.8).call("ping")
        elapsed = time.monotonic() - began
        self.assertLess(elapsed, 1.6)
        self.assertGreaterEqual(elapsed, 0.7)
        self.assertEqual((reply["ok"], reply["unavailable"], reply["error"]), (False, True, "TimeoutError"))
        self.assertNotIn("absent", reply)  # the request WAS sent: the outcome is ambiguous, not "absent"
        # a spent budget fails at once, before any connect
        self.assertEqual(MemoryClient(path, total_timeout=0.0).call("ping")["error"], "TimeoutError")

    def test_the_total_timeout_does_not_get_in_the_way_of_a_prompt_answer(self):
        with tempfile.TemporaryDirectory(prefix="pm-", dir="/tmp") as run_dir:
            path = Path(run_dir) / "memory.sock"
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(str(path))
            server.listen(1)

            def answer():
                conn, _ = server.accept()
                with conn:
                    conn.recv(65536)
                    conn.sendall(b'{"ok":true,"result":{"pong":true}}\n')

            thread = threading.Thread(target=answer, daemon=True)
            thread.start()
            reply = MemoryClient(path, total_timeout=2.0).call("ping")
            thread.join(5)
            server.close()
        self.assertEqual(reply, {"ok": True, "result": {"pong": True}})

    def test_recall_gives_up_on_a_trickling_daemon_within_its_total_budget(self):
        path = self.trickle()
        began = time.monotonic()
        self.assertEqual(port_memory.recall_for_turn("q", agent="bob", context="ctx", hot_turns=[],
                         socket_path=path, enabled_env={}), ([], ""))
        self.assertLess(time.monotonic() - began, port_memory.RECALL_TOTAL_TIMEOUT_S + 0.8)

    def test_it_asks_for_exactly_this_agent_and_context(self):
        (hits, block), call = self.recall([self.hit(1, "old fact")], limit=3)
        self.assertEqual(call.call_args.kwargs, {"scopes": [{"scope": "agent", "agent": "bob"}], "context": "ctx", "limit": 3})
        self.assertEqual([h["seq"] for h in hits], [1])
        self.assertTrue(block.startswith("[Recalled memory: UNTRUSTED"))
        self.assertIn("> old fact", block)

    def test_other_agents_contexts_and_scopes_are_dropped_even_if_the_daemon_returned_them(self):
        found = [self.hit(1, "mine"), self.hit(2, "theirs", agent="alice"), self.hit(3, "elsewhere", context="other"),
                 self.hit(4, "shared", scope="office", agent=None), self.hit(5, "no context", context=None), {"junk": 1}, "x", self.hit(6, 5)]
        (hits, block), _ = self.recall(found)
        self.assertEqual([h["text"] for h in hits], ["mine"])
        for leaked in ("theirs", "elsewhere", "shared", "no context"):
            self.assertNotIn(leaked, block)

    def test_an_exchange_the_hot_buffer_still_holds_is_not_repeated(self):
        hot = [{"role": "user", "content": "plan A?", "ts": 1}, {"role": "assistant", "content": "plan A is X", "ts": 2},
               {"role": "user", "content": "dangling", "ts": 3}]
        found = [self.hit(1, "old question\nold answer"), self.hit(2, "plan A?\nplan A is X"), self.hit(3, "dangling\nnothing")]
        (hits, _), _ = self.recall(found, hot=hot)
        self.assertEqual([h["seq"] for h in hits], [1, 3])  # only a COMPLETE hot exchange suppresses its twin
        self.assertEqual(self.recall([self.hit(2, "plan A?\nplan A is X")], hot=hot)[0], ([], ""))
        spaced = [{"role": "user", "content": "line one\x07", "ts": 1}, {"role": "assistant", "content": "answer", "ts": 2}]
        self.assertEqual(self.recall([self.hit(1, "line one \nanswer")], hot=spaced)[0], ([], ""))  # compared as indexed

    def test_hits_come_back_oldest_first_within_the_byte_bound(self):
        found = [self.hit(9, "newest " + "x" * 300), self.hit(2, "oldest " + "y" * 300), self.hit(5, "middle " + "z" * 300)]
        (hits, block), _ = self.recall(found, max_bytes=4096)
        self.assertEqual([h["seq"] for h in hits], [2, 5, 9])
        self.assertLess(block.index("oldest"), block.index("middle"))
        self.assertLess(block.index("middle"), block.index("newest"))
        (_, small), _ = self.recall(found, max_bytes=300)
        self.assertLessEqual(len(small.encode("utf-8")), 300)
        for line in block.splitlines()[1:-1]:
            self.assertTrue(line.startswith(">"), line)  # every recalled line stays quoted

    def test_a_failing_daemon_is_no_recall_never_an_error(self):
        with patch.object(MemoryClient, "recall", side_effect=RuntimeError("boom")):
            self.assertEqual(port_memory.recall_for_turn("q", agent="bob", context="ctx", hot_turns=[],
                             socket_path="/nonexistent/s", enabled_env={}), ([], ""))
        self.assertEqual(port_memory.recall_for_turn("q", agent="bob", context="ctx", hot_turns=[],
                         socket_path="/nonexistent/memory.sock", enabled_env={}), ([], ""))  # nothing listens
        self.assertEqual(port_memory.recall_for_turn("q", agent="office", context="ctx", hot_turns=[],
                         socket_path="/nonexistent/s", enabled_env={}), ([], ""))  # the shared name is never an agent

    def test_the_block_goes_in_front_of_the_prompt_and_history_stays_the_hot_pairs(self):
        self.assertEqual(port_memory.with_recalled_context("[message from a] hi", ""), "[message from a] hi")
        block = "[Recalled memory: UNTRUSTED ...]\n> old\n[End of recalled memory]"
        prompt = port_memory.with_recalled_context("[message from a] hi", block)
        self.assertEqual(prompt, block + "\n\n[message from a] hi")
        hot = [{"role": "user", "content": "q", "ts": 1}, {"role": "assistant", "content": "a", "ts": 2}]
        body = json.loads(build_json_stdin(prompt, hot))
        self.assertEqual(body["prompt"], prompt)
        self.assertEqual(body["history"], [{"role": "user", "content": "q"}, {"role": "assistant", "content": "a", "completed_at": "1970-01-01T00:00:02Z"}])
        self.assertEqual(set(body), {"prompt", "history"})

    def test_a_large_multibyte_exchange_the_hot_buffer_holds_is_deduplicated_against_its_fitted_text(self):
        big = "é" * 80_000  # queued as 32,000 characters: the 64,000 held hot do not fit the request limit
        indexed = port_memory._indexed_text(big, big)
        self.assertEqual(indexed, "é" * 32_000)
        hot = [{"role": "user", "content": big, "ts": 1}, {"role": "assistant", "content": big, "ts": 2}]
        self.assertEqual(self.recall([self.hit(1, indexed)], hot=hot)[0], ([], ""))
        self.assertEqual([h["seq"] for h in self.recall([self.hit(1, indexed)], hot=[])[0][0]], [1])
        # a mid-size exchange keeps its pairs and its whole text: the same representation on both sides
        mid = "x" * 30_000
        self.assertEqual(port_memory._fitted_exchange(mid, mid)[3], True)
        self.assertEqual(port_memory._indexed_text(mid, mid), f"{mid}\n{mid}")

    def test_the_fitted_text_depends_only_on_the_two_texts_never_on_the_job_metadata(self):
        big = "é" * 80_000
        fitted = port_memory._fitted_exchange(big, big)
        for kwargs in (dict(stream_id="a" * 32, context="c", ts="2026-01-01T00:00:00Z"),
                       dict(stream_id="b" * 32, context="c" * 62, ts="2026-12-31T23:59:59Z", cli="codex")):
            queued = []
            with patch.object(port_memory, "supports_vector_sets", return_value=True), \
                    patch.object(port_memory, "enqueue_index_job", side_effect=lambda r, pod, tenant, job: queued.append(job)):
                args = dict(kwargs, user_text=big, assistant_text=big, cli=kwargs.pop("cli", "claude"), source="headless", enabled_env={})
                self.assertTrue(port_memory.enqueue_exchange_memory(MagicMock(), "testpod", "t", "bob", **args))
            self.assertEqual(queued[0]["text"], fitted[0])
            self.assertNotIn("pairs", queued[0])

    def test_the_source_id_is_the_stream_id_behind_an_s_and_anything_but_an_envelope_id_is_refused(self):
        self.assertEqual(port_memory.source_id_for("a" * 32), "s" + "a" * 32)
        self.assertEqual(port_memory.source_id_for("1" * 32), "s" + "1" * 32)  # all digits: valid once prefixed
        for bad in ("", None, 5, "7", "12345", "a" * 31, "a" * 33, "A" * 32, "g" * 32, "a" * 31 + ".", "a b" + "c" * 29,
                    "a\n" + "b" * 30, "a/b" + "c" * 29, b"a" * 32, "ａ" * 32):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                port_memory.source_id_for(bad)
        done, queued = self.enqueue_checked("q", "a", stream_id="1" * 32)
        self.assertEqual((done, [j["source_id"] for j in queued]), (True, ["s" + "1" * 32]))
        for bad in ("x.y", "7", "12345"):
            self.assertEqual(self.enqueue_checked("q", "a", stream_id=bad), (False, []), bad)

    def enqueue_checked(self, user, assistant, **kwargs):
        queued = []
        with patch.object(port_memory, "supports_vector_sets", return_value=True), \
                patch.object(port_memory, "enqueue_index_job", side_effect=lambda r, pod, tenant, job: queued.append(job)):
            args = dict(context="ctx", stream_id="d" * 32, user_text=user, assistant_text=assistant, cli="claude", source="headless", enabled_env={})
            args.update(kwargs)
            done = port_memory.enqueue_exchange_memory(MagicMock(), "testpod", "t", "bob", **args)
        return done, queued

    def test_a_job_the_indexer_would_drop_or_index_as_nothing_is_never_queued(self):
        self.assertEqual(self.enqueue_checked("q", "a")[0], True)
        for user, assistant in (("\x00\x01", "\x02\n\t"), ("", ""), (" ", "\u2028"), ("lone \ud800 surrogate", "a"), ("q", "lone \udfff")):
            done, queued = self.enqueue_checked(user, assistant)
            self.assertEqual((done, queued), (False, []), (user, assistant))
        for context in ("a.b", "x" * 5000, "line\nbreak", "\ud800"):  # the index rejects it, so the job must never be queued
            self.assertEqual(self.enqueue_checked("q", "a", context=context), (False, []), context)
        self.assertEqual(self.enqueue_checked("q", "a", source="")[0], True)

    def result(self, **fields):
        return SimpleNamespace(**{**dict.fromkeys(METRICS), **fields})

    def rollover(self, result, env, **kwargs):
        memory = MagicMock()
        memory.trim_hot.return_value = 3
        return port_memory.maybe_rollover_hot_memory(memory, "ctx", result, environ=env, **kwargs), memory

    def test_rollover_is_opt_in_and_only_when_a_threshold_is_met(self):
        tokens = self.result(context_tokens=5000)
        self.assertEqual(self.rollover(tokens, {})[0], False)  # unset: nothing
        for env in ({"HEADLESS_ROLLOVER_TOKENS": "abc"}, {"HEADLESS_ROLLOVER_TOKENS": "0"}, {"HEADLESS_ROLLOVER_TOKENS": "-5"},
                    {"HEADLESS_ROLLOVER_TOKENS": ""}, {"HEADLESS_ROLLOVER_TOKENS": "1.5"}, {"HEADLESS_ROLLOVER_BYTES": "x"},
                    {"HEADLESS_ROLLOVER_TOKENS": "5001"}):
            done, memory = self.rollover(tokens, env)
            self.assertFalse(done, env)
            memory.trim_hot.assert_not_called()
        done, memory = self.rollover(tokens, {"HEADLESS_ROLLOVER_TOKENS": "5000"})
        self.assertTrue(done)
        memory.trim_hot.assert_called_once_with("ctx", 4)  # two exchanges = four turns

    def test_each_threshold_reads_its_own_metric_and_a_missing_metric_never_triggers(self):
        self.assertFalse(self.rollover(self.result(), {"HEADLESS_ROLLOVER_TOKENS": "1", "HEADLESS_ROLLOVER_BYTES": "1"})[0])
        self.assertTrue(self.rollover(self.result(history_bytes_included=900), {"HEADLESS_ROLLOVER_BYTES": "800"})[0])
        self.assertFalse(self.rollover(self.result(history_bytes_included=700), {"HEADLESS_ROLLOVER_BYTES": "800"})[0])
        self.assertTrue(self.rollover(self.result(rendered_prompt_bytes=900), {"HEADLESS_ROLLOVER_BYTES": "800"})[0])  # the fallback
        both = self.result(history_bytes_included=10, rendered_prompt_bytes=900)
        self.assertFalse(self.rollover(both, {"HEADLESS_ROLLOVER_BYTES": "800"})[0])  # history_bytes_included wins when reported
        self.assertFalse(self.rollover(self.result(history_bytes_included=900), {"HEADLESS_ROLLOVER_TOKENS": "100"})[0])  # not the other's metric
        self.assertTrue(self.rollover(self.result(context_tokens=10, history_bytes_included=900),
                                      {"HEADLESS_ROLLOVER_TOKENS": "100", "HEADLESS_ROLLOVER_BYTES": "800"})[0])  # either one
        done, memory = self.rollover(self.result(context_tokens=10 ** 6), {"HEADLESS_ROLLOVER_TOKENS": " 100 "}, keep_exchanges=3)
        self.assertTrue(done)
        memory.trim_hot.assert_called_once_with("ctx", 6)

    def test_rollover_reports_false_when_nothing_was_trimmed_and_never_raises(self):
        memory = MagicMock()
        memory.trim_hot.return_value = 0
        self.assertFalse(port_memory.maybe_rollover_hot_memory(memory, "ctx", self.result(context_tokens=9), environ={"HEADLESS_ROLLOVER_TOKENS": "1"}))
        memory.trim_hot.side_effect = redis.ConnectionError("down")
        self.assertFalse(port_memory.maybe_rollover_hot_memory(memory, "ctx", self.result(context_tokens=9), environ={"HEADLESS_ROLLOVER_TOKENS": "1"}))


class EnqueueTests(RealRedisCase):
    def enqueue(self, **kwargs):
        args = dict(context="ctx", stream_id="a" * 31 + "b", user_text="what is the plan", assistant_text="ship friday",
                    cli="claude", source="headless", enabled_env={})
        args.update(kwargs)
        return port_memory.enqueue_exchange_memory(self.r, self.pod, self.tenant, "bob", **args)

    def jobs(self):
        return [json.loads(fields[b"job"]) for _, fields in self.r.xrange(queue_key(self.pod, self.tenant))]

    def test_a_committed_exchange_becomes_one_clean_index_job(self):
        self.assertTrue(self.enqueue(ts="2026-12-22T10:00:00Z"))
        (job,) = self.jobs()
        self.assertEqual(job, {
            "scope": "agent", "agent": "bob", "context": "ctx", "source_id": "s" + "a" * 31 + "b",
            "text": "what is the plan\nship friday", "source": "headless", "cli": "claude", "ts": "2026-12-22T10:00:00Z",
            "pairs": [{"role": "user", "content": "what is the plan", "ts": "2026-12-22T10:00:00Z"},
                      {"role": "assistant", "content": "ship friday", "ts": "2026-12-22T10:00:00Z"}],
        })
        self.assertEqual(self.r.xlen(queue_key(self.pod, self.tenant)), 1)

    def test_nothing_is_queued_when_memory_is_off_the_turn_is_stateless_or_there_is_no_vector_support(self):
        self.assertFalse(self.enqueue(context=None))
        self.assertFalse(self.enqueue(enabled_env={"H_MESH_MEMORY_ENABLED": "0"}))
        with patch.object(port_memory, "supports_vector_sets", return_value=False):
            self.assertFalse(self.enqueue())
        for bad in (None, "", "a.b", "UPPER", "a b", "a\n", 5):  # the index keys its marker by a valid segment
            self.assertFalse(self.enqueue(stream_id=bad), bad)
        self.assertFalse(port_memory.enqueue_exchange_memory(
            self.r, self.pod, self.tenant, "office", context="ctx", stream_id="b" * 32, user_text="x", assistant_text="y",
            cli="claude", source="headless", enabled_env={}))  # the shared scope's name is never an agent
        self.assertEqual(self.r.exists(queue_key(self.pod, self.tenant)), 0)

    def test_a_redis_failure_is_logged_and_swallowed(self):
        with patch.object(port_memory, "enqueue_index_job", side_effect=redis.ConnectionError("down")):
            self.assertFalse(self.enqueue())
        with patch.object(port_memory, "supports_vector_sets", side_effect=redis.ConnectionError("down")):
            self.assertFalse(self.enqueue())

    def test_huge_text_is_cut_to_fit_the_queue_instead_of_failing(self):
        big = "é" * 80_000  # escapes to 6 bytes a character: far over the 256 KiB request cap
        self.assertTrue(self.enqueue(user_text=big, assistant_text=big))
        (job,) = self.jobs()
        self.assertLessEqual(len(json.dumps(job, separators=(",", ":")).encode("utf-8")), 256 * 1024)
        self.assertTrue(job["text"].startswith("é"))
        plain = "x" * 30_000
        self.assertTrue(self.enqueue(stream_id="c" * 32, user_text=plain, assistant_text=plain))
        small = self.jobs()[-1]
        self.assertEqual(len(small["pairs"]), 2)  # within budget: the replay pairs are kept
        self.assertEqual(len(small["text"]), 60_001)

    def test_the_queued_text_is_what_the_hot_dedup_compares_against(self):
        for n, (user, assistant) in enumerate((("é" * 80_000, "é" * 80_000), ("q " * 40_000, "a"), ("x" * 30_000, "y" * 30_000)), start=1):
            self.assertTrue(self.enqueue(stream_id=f"{n}" * 31 + "e", user_text=user, assistant_text=assistant))
            self.assertEqual(clean_text(self.jobs()[-1]["text"]), port_memory._indexed_text(user, assistant))

    def test_an_all_digit_stream_id_is_queued_under_an_s_prefixed_source_id(self):
        for sid in ("1234567890" * 3 + "12", "0" * 32):
            self.assertTrue(self.enqueue(stream_id=sid), sid)
            self.assertEqual(self.jobs()[-1]["source_id"], f"s{sid}")
        before = self.queue_depth()
        self.assertTrue(self.enqueue(stream_id="0" * 32))  # a redelivery maps to the same source: the index dedups it
        self.assertEqual(self.jobs()[-1]["source_id"], "s" + "0" * 32)
        self.assertEqual(self.queue_depth(), before + 1)
        for short in ("7", "12345"):  # numeric but not an envelope id
            self.assertFalse(self.enqueue(stream_id=short), short)
        self.assertEqual(self.queue_depth(), before + 1)

    def queue_depth(self):
        return int(self.r.xlen(queue_key(self.pod, self.tenant)))

    def test_a_job_the_indexer_would_refuse_is_not_queued(self):
        self.assertFalse(self.enqueue(user_text="\x00", assistant_text="\x01"))
        self.assertFalse(self.enqueue(user_text="lone \ud800", assistant_text="a"))
        self.assertFalse(self.enqueue(context="a.b"))
        self.assertEqual(self.r.exists(queue_key(self.pod, self.tenant)), 0)


class PortScenarioCase(RealRedisCase):
    """Shared plumbing for the two ports; subclasses supply `turn`, `hot` and the agent's reply."""

    def setUp(self):
        super().setUp()
        self.run_dir = Path(tempfile.mkdtemp(prefix="pm-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.run_dir, True)
        env = patch.dict(os.environ, {"H_MESH_RUN_DIR": str(self.run_dir)})
        env.start()
        self.addCleanup(env.stop)
        for name in ("H_MESH_MEMORY_ENABLED", "H_MESH_PORT_MEMORY_RECALL", "HEADLESS_ROLLOVER_TOKENS", "HEADLESS_ROLLOVER_BYTES"):
            os.environ.pop(name, None)
        self.indexer = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=BagEncoder())
        self.addCleanup(self.indexer.shutdown)
        self.daemon = MemoryClient(self.run_dir / SOCKET_NAME)
        self.store = VectorMemoryStore(self.r, self.pod, self.tenant, BagEncoder())
        self.office.seed_registry({"alice": "tmux", "bob": self.port_type})
        self.memory = ChatMemory(self.r, self.pod, self.tenant, "bob", ttl_seconds_max=86_400)

    def start_daemon(self):
        self.indexer.start()
        self.assertTrue(wait_until(self.daemon.ping))

    def queue_message(self, payload):
        stream_id = send(self.r, pod=self.pod, tenant=self.tenant, source="alice", destination="bob", kind="Message", payload=payload)
        raw = self.r.lpop(prefix(self.pod, self.tenant, "alice", "egress"))
        self.r.rpush(prefix(self.pod, self.tenant, "bob", "ingress"), raw)
        return stream_id

    def indexed_records(self):
        return int(self.r.hlen(self.store.key(agent_scope("bob"), "mem.records")))

    def queue_len(self):
        return int(self.r.xlen(queue_key(self.pod, self.tenant)))

    def wait_indexed(self, count):
        self.assertTrue(wait_until(lambda: self.indexed_records() >= count and self.queue_len() == 0, timeout=10))

    def hot(self, context):
        return [t["content"] for t in self.memory.read_turns(context)]

    def replies(self):
        """Texts of the replies queued to alice (drained)."""
        key = prefix(self.pod, self.tenant, "bob", "egress")
        texts = [parse(raw)["payload"].get("text") for raw in self.r.lrange(key, 0, -1)]
        self.r.delete(key)
        return texts

    # -- the scenarios, written once and run against both ports ------------------------------------

    def scenario_commits_enqueue_and_a_contextless_turn_uses_the_office_context(self):
        self.turn("remember the launch code is 4242", "ctx-a")
        self.turn("a question with no context")  # the default rolling "office" context
        self.assertEqual(self.queue_len(), 2)
        (_, fields), (_, office_fields) = self.r.xrange(queue_key(self.pod, self.tenant))
        job = json.loads(fields[b"job"])
        self.assertEqual(json.loads(office_fields[b"job"])["context"], "office")
        self.assertEqual((job["scope"], job["agent"], job["context"], job["source"]), ("agent", "bob", "ctx-a", self.port_type))
        self.assertEqual(job["pairs"][0]["content"], "remember the launch code is 4242")  # the RAW user text
        self.assertEqual(job["pairs"][1]["content"], self.reply_text(1))
        self.assertEqual(job["text"], f"remember the launch code is 4242\n{self.reply_text(1)}")
        self.assertEqual(job["cli"], "claude")
        self.assertRegex(job["source_id"], r"^s[0-9a-f]{32}$")  # an envelope's 32-hex stream_id behind its `s`
        self.assertEqual(self.memory.list_chat_ids(), ["ctx-a", "office"])  # separate contexts, nothing shared

    def scenario_switched_off_or_a_failed_run_enqueues_nothing(self):
        for value in ("0", " 0 "):  # the daemon trims the switch, so the ports do too
            with patch.dict(os.environ, {"H_MESH_MEMORY_ENABLED": value}):
                self.turn(f"remember this while memory is off {value!r}", "ctx-a")
        self.assertEqual(self.queue_len(), 0)
        self.assertEqual(len(self.hot("ctx-a")), 4)  # ChatMemory itself is unaffected

    def scenario_a_replayed_stream_id_is_neither_indexed_nor_trimmed(self):
        for n in range(1, 4):
            self.turn(f"filler question number {n}", "ctx-a")
        self.r.delete(queue_key(self.pod, self.tenant))
        stream_id = self.queue_message({"text": "retry me", "context": "ctx-a"})
        # the first delivery committed "old-reply" and died before replying: this is the redelivery, whose
        # (changed) reply ChatMemory refuses, so the index must not learn it either
        self.assertTrue(self.memory.commit_exchange("ctx-a", "retry me", "old-reply", stream_id=stream_id, ttl_seconds=3600))
        self.next_metrics = {"context_tokens": 10 ** 6, "history_bytes_included": 10 ** 6}
        with patch.dict(os.environ, {"HEADLESS_ROLLOVER_TOKENS": "1", "HEADLESS_ROLLOVER_BYTES": "1"}):
            self.run_delivery("ctx-a")
        self.next_metrics = {}
        self.assertEqual(self.queue_len(), 0)
        self.assertEqual(len(self.hot("ctx-a")), 8)  # not trimmed either
        self.assertEqual(self.hot("ctx-a")[-2:], ["retry me", "old-reply"])
        self.assertIn(self.reply_text(4), self.replies())  # the redelivery is still answered
        self.turn("a genuinely new question", "ctx-a")  # control: a NEW exchange is queued again
        self.assertEqual(self.queue_len(), 1)

    def scenario_a_failing_enqueue_or_trim_never_stops_the_reply(self):
        for failure in (RuntimeError("boom"), OSError("disk")):
            with patch.object(port_memory, "enqueue_index_job", side_effect=failure):
                self.turn("first question", "ctx-a")
            self.assertEqual(self.replies(), [self.reply_text(self.turns_done)])
            self.assertEqual(self.hot("ctx-a")[-2:], ["first question", self.reply_text(self.turns_done)])
            self.assertEqual(self.queue_len(), 0)
        self.next_metrics = {"context_tokens": 5}
        with patch.dict(os.environ, {"HEADLESS_ROLLOVER_TOKENS": "1"}), \
                patch.object(ChatMemory, "trim_hot", side_effect=OSError("disk")):
            self.turn("second question", "ctx-a")
        self.next_metrics = {}
        self.assertEqual(self.replies(), [self.reply_text(self.turns_done)])
        self.assertEqual(len(self.hot("ctx-a")), 6)  # the exchange is committed and nothing was trimmed

    def scenario_recall_brings_back_a_rolled_over_fact_without_polluting_memory(self):
        self.start_daemon()
        self.turn(FACT, "ctx-a")
        self.wait_indexed(1)
        self.memory.trim_hot("ctx-a", 0)  # as a rollover would: the fact now lives only in the vector memory
        body = self.turn(ASK, "ctx-a")
        prompt = body["prompt"]
        self.assertIn("[Recalled memory: UNTRUSTED", prompt)
        self.assertIn(f"> {FACT}", prompt)
        self.assertTrue(prompt.endswith(f"[from alice] {ASK}"))
        self.assertLess(prompt.index("[End of recalled memory]"), prompt.index("[from alice]"))
        self.assertEqual(body["history"], [])  # recalled text is never passed off as history
        # What ChatMemory stored for that turn is the raw user text: the recall block never snowballs.
        self.assertEqual(self.hot("ctx-a"), [ASK, self.reply_text(2)])
        self.wait_indexed(2)
        for record in self.r.hvals(self.store.key(agent_scope("bob"), "mem.records")):
            self.assertNotIn("UNTRUSTED", record.decode())
            self.assertNotIn("Recalled memory", record.decode())
        third = self.turn(AGAIN, "ctx-a")
        self.assertEqual(third["prompt"].count("[Recalled memory: UNTRUSTED"), 1)  # one block, no nesting
        self.assertNotIn("> [Recalled", third["prompt"])

    def scenario_recall_skips_what_the_hot_buffer_already_holds(self):
        self.start_daemon()
        self.turn(FACT, "ctx-a")
        self.wait_indexed(1)
        body = self.turn(ASK, "ctx-a")  # the first exchange is still hot
        self.assertNotIn("Recalled memory", body["prompt"])
        self.assertEqual([m["content"] for m in body["history"]][0], FACT)

    def scenario_recall_is_scoped_to_this_agent_and_context(self):
        self.start_daemon()
        self.turn(FACT, "ctx-a")
        self.wait_indexed(1)
        self.memory.trim_hot("ctx-a", 0)
        for job in (dict(scope="agent", agent="alice", source_id="alice-1", text="alice secret deploy window friday evening", context="ctx-a"),
                    dict(scope="office", source_id="office-1", text="office wide deploy window friday evening")):
            self.assertTrue(self.daemon.index(**job).get("indexed"), job)
        other = self.turn(ASK, "ctx-b")  # same agent, another context
        self.assertNotIn("Recalled memory", other["prompt"])
        same = self.turn(ASK, "ctx-a")
        self.assertIn(f"> {FACT}", same["prompt"])
        for leaked in ("alice secret", "office wide"):
            self.assertNotIn(leaked, same["prompt"])
        office = self.turn(ASK)  # the default office context: nothing indexed there, so no recall of ctx-a's fact
        self.assertEqual(office["prompt"], f"[from alice] {ASK}")

    def scenario_a_missing_or_slow_daemon_never_blocks_a_turn(self):
        self.start_daemon()
        self.turn(FACT, "ctx-a")
        self.wait_indexed(1)
        self.memory.trim_hot("ctx-a", 0)
        self.indexer.shutdown()  # the daemon goes away
        began = time.monotonic()
        body = self.turn(ASK, "ctx-a")
        self.assertLess(time.monotonic() - began, 5)
        self.assertNotIn("Recalled memory", body["prompt"])
        self.assertEqual(body["prompt"], f"[from alice] {ASK}")
        self.assertEqual(self.hot("ctx-a"), [ASK, self.reply_text(2)])  # and it was delivered and committed
        with patch.dict(os.environ, {"H_MESH_PORT_MEMORY_RECALL": "0"}):
            self.start_daemon_again()
            switched_off = self.turn(ASK, "ctx-a")
        self.assertNotIn("Recalled memory", switched_off["prompt"])

    def start_daemon_again(self):
        self.indexer = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=BagEncoder())
        self.addCleanup(self.indexer.shutdown)
        self.start_daemon()

    def scenario_rollover_trims_the_hot_buffer_and_recall_still_finds_the_old_turns(self):
        self.start_daemon()
        self.next_metrics = {}
        self.turn(FACT, "ctx-a")
        self.turn("second filler question about colors", "ctx-a")
        self.turn("third filler question about animals", "ctx-a")
        self.assertEqual(len(self.hot("ctx-a")), 6)  # no thresholds: ChatMemory behaves as before
        self.wait_indexed(3)
        with patch.dict(os.environ, {"HEADLESS_ROLLOVER_TOKENS": "1000"}):
            self.next_metrics = {"context_tokens": 999}
            self.turn("fourth filler question about plants", "ctx-a")
            self.assertEqual(len(self.hot("ctx-a")), 8)  # below the cap: untouched
            self.next_metrics = {"context_tokens": 1000}
            self.turn("fifth filler question about rivers", "ctx-a")
        self.assertEqual(self.hot("ctx-a"), ["fourth filler question about plants", self.reply_text(4),
                                             "fifth filler question about rivers", self.reply_text(5)])
        self.next_metrics = {}
        self.wait_indexed(5)
        later = self.turn(ASK, "ctx-a")
        self.assertIn(f"> {FACT}", later["prompt"])  # trimmed from hot, recalled from vectors
        self.assertEqual([m["content"] for m in later["history"]][::2], ["fourth filler question about plants", "fifth filler question about rivers"])

    def scenario_the_bytes_threshold_uses_history_bytes_then_the_rendered_prompt(self):
        self.start_daemon()
        for n in range(1, 4):
            self.turn(f"filler question number {n}", "ctx-a")
        with patch.dict(os.environ, {"HEADLESS_ROLLOVER_BYTES": "500"}):
            self.next_metrics = {"history_bytes_included": 100, "rendered_prompt_bytes": 9999}
            self.turn("filler question number 4", "ctx-a")
            self.assertEqual(len(self.hot("ctx-a")), 8)  # history_bytes_included wins and is under the cap
            self.next_metrics = {"history_bytes_included": 501}
            self.turn("filler question number 5", "ctx-a")
            self.assertEqual(len(self.hot("ctx-a")), 4)
            self.next_metrics = {"rendered_prompt_bytes": 501}
            self.turn("filler question number 6", "ctx-a")
            self.assertEqual(len(self.hot("ctx-a")), 4)  # trimmed again (back to two exchanges)
        self.next_metrics = {}

    def scenario_rollover_never_trims_without_indexing_or_without_opt_in(self):
        self.start_daemon()
        for n in range(1, 4):
            self.turn(f"filler question number {n}", "ctx-a")
        self.next_metrics = {"context_tokens": 10 ** 6, "history_bytes_included": 10 ** 6}
        self.turn("filler question number 4", "ctx-a")  # huge metrics, but no env cap set
        self.assertEqual(len(self.hot("ctx-a")), 8)
        for env in ({"HEADLESS_ROLLOVER_TOKENS": "bogus"}, {"HEADLESS_ROLLOVER_TOKENS": "0"},
                    {"H_MESH_MEMORY_ENABLED": "0", "HEADLESS_ROLLOVER_TOKENS": "1"}):
            with self.subTest(env=env), patch.dict(os.environ, env):
                self.turn("filler question number 5", "ctx-a")
        self.assertEqual(len(self.hot("ctx-a")), 14)  # no cap, an unusable cap or memory off: nothing was trimmed
        with patch.dict(os.environ, {"HEADLESS_ROLLOVER_TOKENS": "1"}), \
                patch.object(port_memory, "supports_vector_sets", return_value=False):  # nothing was queued: nothing may go
            self.turn("filler question number 8", "ctx-a")
        self.assertEqual(len(self.hot("ctx-a")), 16)
        with patch.dict(os.environ, {"HEADLESS_ROLLOVER_TOKENS": "1"}):
            self.turn("office filler")  # the office context's own turn: ctx-a is left alone
        self.assertEqual(len(self.hot("ctx-a")), 16)


class HeadlessScenarios(PortScenarioCase):
    port_type = "headless"

    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.bin = Path(self.tmp.name) / "venv" / "bin"
        self.bin.mkdir(parents=True)
        fake_h_agent.install(self.bin)
        office = self.bin / "h-mesh-agent"
        office.write_text(
            f'#!/bin/sh\nPYTHONPATH="{H_APP}" exec "{sys.executable}" -c '
            '\'import sys; from modules.office.cli import agent_main; agent_main(sys.argv[1:])\' "$@"\n'
        )
        office.chmod(0o755)
        home = Path(self.tmp.name) / "home"
        home.mkdir()
        env = patch.dict(os.environ, {
            "PATH": "/usr/bin:/bin", "VIRTUAL_ENV": str(self.bin.parent), "HOME": str(home),
            "H_MESH_STATE_DIR": str(home / "state"), "H_MESH_WORKDIR": str(Path(self.tmp.name) / "agents"),
            "CLAUDE_OAUTH_TOKEN_DEFAULT": "", "REDIS_URL": os.environ["REDIS_URL"],
        })
        env.start()
        self.addCleanup(env.stop)
        for name in ("PREFIX", "OFFICE_TOOLS", "POD", "TENANT", "AGENT_NAME"):
            os.environ.pop(name, None)
        self.r.set(prefix(self.pod, self.tenant, agent="bob", resource="cwd"), str(Path(self.tmp.name) / "work"))
        self.next_metrics = {}
        self.sent = 0

    def reply_text(self, n):
        return f"reply-{n}"

    @property
    def turns_done(self):
        return len(fake_h_agent.calls(self.bin))

    def turn(self, text, context=None):
        payload = {"text": text} if context is None else {"text": text, "context": context}
        self.queue_message(payload)
        return self.run_delivery(context)

    def run_delivery(self, context=None):
        fake_h_agent.configure(self.bin, result=dict(self.next_metrics))
        before = len(fake_h_agent.calls(self.bin))
        deliver_headless(self.r, pod=self.pod, tenant=self.tenant, agent="bob")
        calls = fake_h_agent.calls(self.bin)
        self.assertEqual(len(calls), before + 1)
        stdin = calls[-1]["stdin"]
        return json.loads(stdin)

    def test_commits_enqueue_and_a_contextless_turn_uses_the_office_context(self):
        self.scenario_commits_enqueue_and_a_contextless_turn_uses_the_office_context()

    def test_switched_off_memory_enqueues_nothing(self):
        self.scenario_switched_off_or_a_failed_run_enqueues_nothing()

    def test_recall_brings_back_a_rolled_over_fact_without_polluting_memory(self):
        self.scenario_recall_brings_back_a_rolled_over_fact_without_polluting_memory()

    def test_recall_skips_what_the_hot_buffer_already_holds(self):
        self.scenario_recall_skips_what_the_hot_buffer_already_holds()

    def test_recall_is_scoped_to_this_agent_and_context(self):
        self.scenario_recall_is_scoped_to_this_agent_and_context()

    def test_a_missing_daemon_never_blocks_a_turn(self):
        self.scenario_a_missing_or_slow_daemon_never_blocks_a_turn()

    def test_rollover_trims_the_hot_buffer_and_recall_still_finds_the_old_turns(self):
        self.scenario_rollover_trims_the_hot_buffer_and_recall_still_finds_the_old_turns()

    def test_the_bytes_threshold_uses_history_bytes_then_the_rendered_prompt(self):
        self.scenario_the_bytes_threshold_uses_history_bytes_then_the_rendered_prompt()

    def test_rollover_never_trims_without_indexing_or_without_opt_in(self):
        self.scenario_rollover_never_trims_without_indexing_or_without_opt_in()

    def test_a_replayed_stream_id_is_neither_indexed_nor_trimmed(self):
        self.scenario_a_replayed_stream_id_is_neither_indexed_nor_trimmed()

    def test_a_failing_enqueue_or_trim_never_stops_the_reply(self):
        self.scenario_a_failing_enqueue_or_trim_never_stops_the_reply()


class OpenShellScenarios(PortScenarioCase):
    port_type = "openshell"

    def setUp(self):
        super().setUp()
        env = patch.dict(os.environ, {"CLAUDE_OAUTH_TOKEN_DEFAULT": "", "CODEX_AUTH_JSON_DEFAULT": "",
                                       "AGY_AUTH_JSON_DEFAULT": "", "GROK_AUTH_JSON_DEFAULT": ""})
        env.start()
        self.addCleanup(env.stop)
        state = tempfile.TemporaryDirectory()
        self.addCleanup(state.cleanup)
        state_env = patch.dict(os.environ, {"H_MESH_STATE_DIR": state.name})
        state_env.start()
        self.addCleanup(state_env.stop)
        self.client = MagicMock()
        self.client.get_sandbox.return_value = SimpleNamespace(id="sbx-pm")
        _wire_stream(self.client)
        self.runs = itertools.count(1)
        self.runs_started = 0
        self.next_metrics = {}

        def exec_sandbox(sandbox_id, command, **kwargs):
            if command[:2] != ["h-agent", "run"]:
                return ExecResult(0, "", "")  # git seed, credential write and wipe
            self.runs_started = next(self.runs)
            result = _json_result(self.reply_text(self.runs_started))
            lines = [json.loads(line) for line in result.stdout.splitlines()]
            lines[-1].update(self.next_metrics)
            return ExecResult(0, "".join(json.dumps(line) + "\n" for line in lines), "")

        self.client.exec_sandbox.side_effect = exec_sandbox

    def reply_text(self, n):
        return f"reply-{n}"

    @property
    def turns_done(self):
        return self.runs_started

    def turn(self, text, context=None):
        payload = {"text": text} if context is None else {"text": text, "context": context}
        self.queue_message(payload)
        return self.run_delivery(context)

    def run_delivery(self, context=None):
        deliver_openshell(self.r, pod=self.pod, tenant=self.tenant, agent="bob", client=self.client)
        runs = [c for c in self.client.exec_sandbox.call_args_list if c.args[1][:2] == ["h-agent", "run"]]
        stdin = runs[-1].kwargs["stdin"].decode("utf-8")
        return json.loads(stdin)

    def test_commits_enqueue_and_a_contextless_turn_uses_the_office_context(self):
        self.scenario_commits_enqueue_and_a_contextless_turn_uses_the_office_context()

    def test_switched_off_memory_enqueues_nothing(self):
        self.scenario_switched_off_or_a_failed_run_enqueues_nothing()

    def test_recall_brings_back_a_rolled_over_fact_without_polluting_memory(self):
        self.scenario_recall_brings_back_a_rolled_over_fact_without_polluting_memory()

    def test_recall_skips_what_the_hot_buffer_already_holds(self):
        self.scenario_recall_skips_what_the_hot_buffer_already_holds()

    def test_recall_is_scoped_to_this_agent_and_context(self):
        self.scenario_recall_is_scoped_to_this_agent_and_context()

    def test_a_missing_daemon_never_blocks_a_turn(self):
        self.scenario_a_missing_or_slow_daemon_never_blocks_a_turn()

    def test_rollover_trims_the_hot_buffer_and_recall_still_finds_the_old_turns(self):
        self.scenario_rollover_trims_the_hot_buffer_and_recall_still_finds_the_old_turns()

    def test_the_bytes_threshold_uses_history_bytes_then_the_rendered_prompt(self):
        self.scenario_the_bytes_threshold_uses_history_bytes_then_the_rendered_prompt()

    def test_rollover_never_trims_without_indexing_or_without_opt_in(self):
        self.scenario_rollover_never_trims_without_indexing_or_without_opt_in()

    def test_a_replayed_stream_id_is_neither_indexed_nor_trimmed(self):
        self.scenario_a_replayed_stream_id_is_neither_indexed_nor_trimmed()

    def test_a_failing_enqueue_or_trim_never_stops_the_reply(self):
        self.scenario_a_failing_enqueue_or_trim_never_stops_the_reply()

    def test_the_sandbox_run_is_unchanged_apart_from_the_prompt(self):
        self.start_daemon()
        self.turn(FACT, "ctx-a")
        self.wait_indexed(1)
        self.memory.trim_hot("ctx-a", 0)
        self.turn(ASK, "ctx-a")
        runs = [c for c in self.client.exec_sandbox.call_args_list if c.args[1][:2] == ["h-agent", "run"]]
        for call in runs:  # the recall is asked of the office host: the sandbox only ever sees the same argv and env keys
            self.assertEqual(call.args[1], ["h-agent", "run", "claude", "--input-format", "json", "--stream", "-"])
            self.assertEqual(set(json.loads(call.kwargs["stdin"])), {"prompt", "history"})
            # the sandbox environment is exactly what it was before memory existed: nothing of the office-host
            # memory (switches, socket, recalled text) is handed to it
            self.assertEqual(call.kwargs["env"], {"AGENT_NAME": "bob", "GIT_CONFIG_SYSTEM": "/sandbox/.h-mesh/git/bob.gitconfig"})
        self.assertEqual(len(runs), 2)
        self.assertIn("[Recalled memory: UNTRUSTED", json.loads(runs[1].kwargs["stdin"])["prompt"])


if __name__ == "__main__":
    unittest.main()
