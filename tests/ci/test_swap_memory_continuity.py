"""Long-term memory survives a tmux <-> headless swap: same context, same source ids, no duplicate indexing.

A pane archive is tagged with the ``office`` context a headless port recalls from; the hot-tail pairs a swap
carries keep the ``source_id`` the index already holds them under (so the way back adds nothing); and a recall
never repeats an exchange the hot history still has, whichever side formatted it. Real Redis (Vector Sets) and the
real indexer in a throwaway tenant; the CLI transcript and the model run are stubbed."""

import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
for path in (str(ROOT / "h-app"), str(ROOT / "tests"), str(Path(__file__).resolve().parent)):
    if path not in sys.path:
        sys.path.insert(0, path)

from _office_redis_helper import isolated_office_redis

from core.keys import prefix
from lib import port_memory
from lib.chat_memory import HOT_KEEP_COUNT, TTL_SECONDS_MAX, ChatMemory
from lib.h_agent_contract import build_json_stdin
from lib.redis_features import supports_vector_sets
from lib.vector_memory import SOCKET_NAME, MemoryClient, VectorMemoryStore, agent_scope, queue_key
from modules.headless import port as headless_port
from modules.office import swap_hooks
from modules.openshell import port as openshell_port
from modules.tmux import context_monitor as cm
from services.memory_indexer import MemoryIndexer
from test_memory_indexer import wait_until
from test_vector_memory import BagEncoder

AGENT = "bob"
SESSION = "sess-25"


def exchange(n, user=None, assistant=None, source_id=None):
    user = user or f"filler{n} item{n}"
    assistant = assistant or f"reply{n} done{n}"
    return {
        "source_id": source_id or f"tx-{n:024d}",
        "text": f"User: {user}\nAssistant: {assistant}",
        "ts": "2026-01-01T00:00:00Z",
        "pairs": [{"role": "user", "content": user}, {"role": "assistant", "content": assistant}],
    }


def rollout():
    """25 synthetic exchanges: CHG-418 in the first, LAST-925 in the last."""
    items = [exchange(n) for n in range(1, 26)]
    items[0] = exchange(1, "CHG-418 change request", "CHG-418 maps to area 10")
    items[24] = exchange(25, "LAST-925 final topic", "LAST-925 is the final answer")
    return items


class StoreClient:
    """What `cm._index_exchanges` calls (`client.call("index", **job)`), answered by the real store in-process."""

    def __init__(self, store):
        self.store = store

    def call(self, method, **job):
        assert method == "index"
        job.pop("expected_incarnation", None)
        return {"ok": True, "result": self.store.index_record(**job)}


class ChatMemoryTests(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="sw"))
        self.memory = ChatMemory(self.office.r, self.office.pod, self.office.tenant, AGENT, ttl_seconds_max=TTL_SECONDS_MAX)

    def commit(self, stream_id, **kwargs):
        return self.memory.commit_exchange("office", "question", "answer", stream_id=stream_id, ttl_seconds=3600, **kwargs)

    def test_a_source_id_is_stored_on_both_turns_and_never_reaches_the_h_agent_stdin(self):
        self.assertTrue(self.commit("one", source_id="tx-abc"))
        turns = self.memory.read_turns("office")
        self.assertEqual([(t["role"], t["source_id"]) for t in turns], [("user", "tx-abc"), ("assistant", "tx-abc")])
        stdin = json.loads(build_json_stdin("next", turns))
        self.assertEqual({k for pair in stdin["history"] for k in pair}, {"role", "content", "completed_at"})
        self.assertNotIn("source_id", json.dumps(stdin))

    def test_without_a_source_id_the_stored_turn_is_unchanged(self):
        self.commit("one")
        self.assertTrue(all("source_id" not in t for t in self.memory.read_turns("office")))

    def test_an_invalid_source_id_is_refused_before_anything_is_written(self):
        for bad in ("", "a.b", 5, ["x"]):
            with self.assertRaises(ValueError, msg=bad):
                self.commit("one", source_id=bad)
        self.assertEqual(self.memory.read_turns("office"), [])


class SwapCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="sw"))
        if not supports_vector_sets(self.office.r):
            self.skipTest("Redis server has no Vector Sets (needs Redis 8)")
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.run_dir = Path(tempfile.mkdtemp(prefix="sw-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.run_dir, True)
        env = patch.dict(os.environ, {"H_MESH_RUN_DIR": str(self.run_dir)})
        env.start()
        self.addCleanup(env.stop)
        for name in ("H_MESH_MEMORY_ENABLED", "H_MESH_PORT_MEMORY_RECALL", "HEADLESS_ROLLOVER_TOKENS", "HEADLESS_ROLLOVER_BYTES"):
            os.environ.pop(name, None)
        self.office.seed_registry({AGENT: "tmux"})
        self.r.set(prefix(self.pod, self.tenant, agent=AGENT, resource="launch"), "claude")
        self.encoder = BagEncoder()
        self.store = VectorMemoryStore(self.r, self.pod, self.tenant, self.encoder)
        self.indexer = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=BagEncoder())
        self.addCleanup(self.indexer.shutdown)
        self.daemon = MemoryClient(self.run_dir / SOCKET_NAME)
        self.memory = ChatMemory(self.r, self.pod, self.tenant, AGENT, ttl_seconds_max=TTL_SECONDS_MAX)

    # -- the two directions of the swap -------------------------------------------------------------

    def start_daemon(self):
        self.indexer.start()
        self.assertTrue(wait_until(self.daemon.ping))

    def tmux_to_headless(self, exchanges, rolled=False):
        if rolled:
            self.r.set(prefix(self.pod, self.tenant, agent=AGENT, resource=cm.ROLLED_SESSION_RESOURCE), SESSION)
        with patch.object(swap_hooks, "_session_id", return_value=SESSION), \
                patch.object(swap_hooks.cm, "extract_session_exchanges", return_value=exchanges):
            return swap_hooks.flush_tmux_hot_tail(
                self.r, self.pod, self.tenant, AGENT, session_name="s", socket=None, memory_client=StoreClient(self.store),
            )

    def headless_to_tmux(self):
        return swap_hooks.flush_headless_hot_tail(self.r, self.pod, self.tenant, AGENT)

    # -- observations -------------------------------------------------------------------------------

    def records(self):
        raw = self.r.hgetall(self.store.key(agent_scope(AGENT), "mem.records"))
        return [json.loads(v) for v in raw.values()]

    def queued_jobs(self):
        return [json.loads(fields[b"job"]) for _, fields in self.r.xrange(queue_key(self.pod, self.tenant))]

    def drain(self):
        self.assertTrue(wait_until(lambda: self.r.xlen(queue_key(self.pod, self.tenant)) == 0, timeout=10))

    def recall(self, query, context="office", hot=None):
        return port_memory.recall_for_turn(
            query, agent=AGENT, context=context, hot_turns=self.memory.read_turns("office") if hot is None else hot,
            socket_path=self.run_dir / SOCKET_NAME,
        )[0]

    def recalled(self, marker, **kwargs):
        """The texts of the recalled hits that mention `marker` (the encoder may also return unrelated neighbours)."""
        return [hit["text"] for hit in self.recall(marker, **kwargs) if marker.split()[0] in hit["text"]]

    def headless_turn(self, text, stream_id="e" * 32):
        """Run the real headless `_deliver_message` (real recall, real ChatMemory, real enqueue); return the stdin."""
        result = SimpleNamespace(ok=True, status="completed", response=f"answer to {text}", returncode=0, run_id="run-1", error=None)
        seen = {}

        def run(command, stdin, *args, **kwargs):
            seen["stdin"] = stdin
            return result

        envelope = {
            "stream_id": stream_id, "correlation_id": stream_id, "ttl": 15, "hops": 1, "kind": "Message",
            "l2": {"source": "alice", "destination": AGENT}, "payload": {"text": text},
        }
        with patch.object(headless_port, "_prepare_run_config", return_value=("claude", None, None, ["h-agent"])), \
                patch.object(headless_port, "_abort_if_pre_cancelled"), \
                patch.object(headless_port, "_build_env", return_value={}), \
                patch.object(headless_port, "_agent_cwd", return_value=("/tmp", False)), \
                patch.object(headless_port, "_seed_guide"), \
                patch.object(headless_port, "_set_presence"), \
                patch.object(headless_port, "_RunEvents"), \
                patch.object(headless_port, "_run_h_agent", side_effect=run), \
                patch.object(headless_port, "_record_usage"), \
                patch.object(headless_port, "log_record"):
            headless_port._deliver_message(self.r, self.pod, self.tenant, AGENT, envelope)
        return json.loads(seen["stdin"])


class TmuxToHeadlessTests(SwapCase):
    def test_the_archive_is_tagged_office_and_the_hot_tail_keeps_the_ids_it_was_archived_under(self):
        items = rollout()
        result = self.tmux_to_headless(items)
        self.assertEqual((result["exchanges"], result["indexed"], result["seeded"]), (25, True, HOT_KEEP_COUNT // 2))
        records = self.records()
        self.assertEqual(len(records), 25)
        self.assertEqual({r["context"] for r in records}, {"office"})
        turns = self.memory.read_turns("office")
        self.assertEqual([t["source_id"] for t in turns[::2]], [e["source_id"] for e in items[-(HOT_KEEP_COUNT // 2):]])
        self.assertEqual([t["source_id"] for t in turns[::2]], [t["source_id"] for t in turns[1::2]])

    def test_headless_office_recall_finds_an_archived_exchange_and_history_carries_no_source_id(self):
        self.tmux_to_headless(rollout())
        self.start_daemon()
        stdin = self.headless_turn("CHG-418 area")
        self.assertIn("area 10", stdin["prompt"])
        self.assertEqual(len(stdin["history"]), HOT_KEEP_COUNT)
        self.assertNotIn("source_id", json.dumps(stdin))

    def test_an_unrelated_context_recalls_nothing(self):
        self.tmux_to_headless(rollout())
        self.start_daemon()
        self.assertEqual(self.recall("CHG-418 area", context="other"), [])
        self.assertTrue(self.recalled("CHG-418 area"))  # the same query in the office context does hit

    def test_a_hot_exchange_is_not_recalled_by_source_id_or_by_either_text_shape(self):
        self.tmux_to_headless(rollout())
        self.start_daemon()
        hot = self.memory.read_turns("office")
        self.assertEqual(self.recalled("LAST-925 final", hot=hot), [])  # by source_id
        legacy = [{k: v for k, v in turn.items() if k != "source_id"} for turn in hot]
        self.assertEqual(self.recalled("LAST-925 final", hot=legacy), [])  # by the role-labelled text
        self.assertTrue(self.recalled("LAST-925 final", hot=[]))  # and it IS in the index when the hot tail does not hold it

    def test_an_older_exchange_with_the_same_words_as_a_hot_one_is_still_recalled(self):
        text, reply = "shared question twin", "shared answer twin"
        for source_id in ("id-a", "id-b"):
            self.store.index_record(
                scope="agent", agent=AGENT, source_id=source_id, text=f"{text}\n{reply}", context="office", ts="2026-01-01T00:00:00Z",
            )
        self.start_daemon()
        self.memory.commit_exchange("office", text, reply, stream_id="hot", ttl_seconds=3600, source_id="id-a")
        hot = self.memory.read_turns("office")
        self.assertEqual([hit["source_id"] for hit in self.recall(text, hot=hot)], ["id-b"])  # A (hot) dropped, B kept
        legacy = [{k: v for k, v in turn.items() if k != "source_id"} for turn in hot]
        self.assertEqual(self.recall(text, hot=legacy), [])  # a legacy hot turn is still matched by its text
        self.assertEqual({hit["source_id"] for hit in self.recall(text, hot=[])}, {"id-a", "id-b"})

    def test_a_hot_pair_is_id_backed_only_when_both_halves_carry_the_same_id(self):
        text, reply = "shared question twin", "shared answer twin"
        for source_id, body in (("id-x", f"{text} extra words"), ("id-y", f"{text} other words"), ("id-t", f"{text}\n{reply}")):
            self.store.index_record(scope="agent", agent=AGENT, source_id=source_id, text=body, context="office", ts="2026-01-01T00:00:00Z")
        self.start_daemon()

        def pair(user_id, assistant_id):
            user, assistant = {"role": "user", "content": text}, {"role": "assistant", "content": reply}
            if user_id:
                user["source_id"] = user_id
            if assistant_id:
                assistant["source_id"] = assistant_id
            return [user, assistant]

        def ids(hot):
            return {hit["source_id"] for hit in self.recall(text, hot=hot)}

        self.assertEqual(ids(pair("id-x", "id-x")), {"id-y", "id-t"})  # same id on both: excluded by id alone
        # half missing: a legacy pair, so id-x is NOT excluded by the id on one half, but its text still is
        self.assertEqual(ids(pair("id-x", None)), {"id-x", "id-y"})
        self.assertEqual(ids(pair(None, "id-x")), {"id-x", "id-y"})
        # disagreeing ids: also legacy; neither id excludes anything, the text match drops id-t
        self.assertEqual(ids(pair("id-x", "id-y")), {"id-x", "id-y"})
        self.assertEqual(ids(pair(None, None)), {"id-x", "id-y"})

    def test_a_hot_exchange_is_excluded_by_source_id_even_when_its_text_differs(self):
        items = rollout()
        self.tmux_to_headless(items)
        self.start_daemon()
        edited = [dict(t, content=t["content"] + " (edited)") for t in self.memory.read_turns("office")]
        self.assertEqual(self.recalled("LAST-925 final", hot=edited), [])

    def test_a_session_a_rollover_already_archived_is_recalled_after_the_swap(self):
        items = rollout()
        ok, _ = cm._index_exchanges(StoreClient(self.store), agent=AGENT, session_id=SESSION, cli="claude", exchanges=items)
        self.assertTrue(ok)  # the rollover's own call: no explicit context
        result = self.tmux_to_headless(items, rolled=True)
        self.assertEqual((result["indexed"], len(self.records())), (True, 25))
        self.assertEqual({r["context"] for r in self.records()}, {"office"})
        self.start_daemon()
        self.assertTrue(any("area 10" in text for text in self.recalled("CHG-418 area")))


class HeadlessToTmuxTests(SwapCase):
    def test_the_way_back_queues_the_hot_pairs_under_their_original_ids_and_adds_no_record(self):
        items = rollout()
        self.tmux_to_headless(items)
        result = self.headless_to_tmux()
        self.assertEqual(result["queued"], HOT_KEEP_COUNT // 2)
        jobs = self.queued_jobs()
        self.assertEqual([j["source_id"] for j in jobs], [e["source_id"] for e in items[-(HOT_KEEP_COUNT // 2):]])
        self.assertEqual({j["context"] for j in jobs}, {"office"})
        self.start_daemon()
        self.drain()
        self.assertEqual(len(self.records()), 25)  # not 35

    def test_two_identical_messages_at_different_times_stay_two_records(self):
        twins = [exchange(1, "same question", "same answer", source_id="tx-" + "1" * 24),
                 exchange(2, "same question", "same answer", source_id="tx-" + "2" * 24)]
        self.tmux_to_headless(twins)
        self.assertEqual(self.headless_to_tmux()["queued"], 2)
        self.start_daemon()
        self.drain()
        self.assertEqual(len(self.records()), 2)

    def test_a_turn_stored_before_source_ids_existed_falls_back_to_a_derived_id(self):
        self.memory.commit_exchange("office", "old question", "old answer", stream_id="legacy", ttl_seconds=3600)
        self.assertEqual(self.headless_to_tmux()["queued"], 1)
        (job,) = self.queued_jobs()
        self.assertRegex(job["source_id"], r"^s[0-9a-f]{32}$")
        self.assertEqual(self.headless_to_tmux()["queued"], 1)  # idempotent: the same derived id again
        self.assertEqual(self.queued_jobs()[0]["source_id"], self.queued_jobs()[1]["source_id"])

    def test_identical_legacy_twins_stay_two_records_and_a_repeated_flush_is_idempotent(self):
        for stream_id in ("t1", "t2"):  # same text, usually the same second: nothing but their rank tells them apart
            self.memory.commit_exchange("office", "same question", "same answer", stream_id=stream_id, ttl_seconds=3600)
        self.assertEqual(self.headless_to_tmux()["queued"], 2)
        self.assertEqual(self.headless_to_tmux()["queued"], 2)
        jobs = self.queued_jobs()
        self.assertEqual(len({j["source_id"] for j in jobs[:2]}), 2)
        self.assertEqual({j["source_id"] for j in jobs[:2]}, {j["source_id"] for j in jobs[2:]})
        self.start_daemon()
        self.drain()
        self.assertEqual(len(self.records()), 2)
        self.headless_to_tmux()
        self.drain()
        self.assertEqual(len(self.records()), 2)

    def test_disagreeing_ids_on_the_two_halves_are_treated_as_a_legacy_turn(self):
        self.memory.commit_exchange("office", "q", "a", stream_id="x", ttl_seconds=3600, source_id="tx-one")
        key = self.memory._index_key("office")
        newest = self.r.zrevrange(key, 0, 0)[0]
        turn = json.loads(self.r.get(newest))
        turn["source_id"] = "tx-two"
        self.r.set(newest, json.dumps(turn), keepttl=True)
        self.headless_to_tmux()
        (job,) = self.queued_jobs()
        self.assertRegex(job["source_id"], r"^s[0-9a-f]{32}$")


class HeadlessTurnTests(SwapCase):
    def test_a_normal_headless_turn_is_indexed_once_and_the_swap_back_adds_nothing(self):
        stream_id = "a1" * 16
        self.start_daemon()
        self.headless_turn("remember the codeword zebra", stream_id=stream_id)
        turns = self.memory.read_turns("office")
        self.assertEqual({t["source_id"] for t in turns}, {f"s{stream_id}"})
        self.drain()
        self.assertEqual([r["source_id"] for r in self.records()], [f"s{stream_id}"])
        self.assertEqual(self.headless_to_tmux()["queued"], 1)
        self.drain()
        self.assertEqual(len(self.records()), 1)  # the swap's queued copy was a duplicate of the port's own

    def test_a_turn_without_an_envelope_stream_id_stores_no_source_id(self):
        self.assertIsNone(port_memory.exchange_source_id("not-an-id"))
        self.assertIsNone(port_memory.exchange_source_id(None))
        self.assertEqual(port_memory.exchange_source_id("a" * 32), "s" + "a" * 32)


class OpenShellTurnTests(SwapCase):
    def test_an_openshell_turn_stores_the_source_id_it_is_indexed_under(self):
        stream_id = "c3" * 16
        envelope = {"stream_id": stream_id, "l2": {"source": "alice", "destination": AGENT}, "payload": {"text": "q"}}
        result = SimpleNamespace(ok=True, status="completed", response="ans", returncode=0)
        with patch.object(openshell_port, "_reply"):
            openshell_port._finish_delivery(
                self.r, self.pod, self.tenant, AGENT, "alice", envelope, result=result, context="office", raw_text="q",
                memory=self.memory, cli="claude",
            )
        self.assertEqual({t["source_id"] for t in self.memory.read_turns("office")}, {f"s{stream_id}"})
        self.assertEqual([j["source_id"] for j in self.queued_jobs()], [f"s{stream_id}"])


class EnqueueTests(SwapCase):
    def test_an_explicit_source_id_wins_and_a_non_string_one_queues_nothing(self):
        kwargs = dict(context="office", user_text="q text", assistant_text="a text", cli="claude", source="t")
        self.assertTrue(port_memory.enqueue_exchange_memory(self.r, self.pod, self.tenant, AGENT, stream_id=None, source_id="tx-given", **kwargs))
        self.assertEqual(self.queued_jobs()[0]["source_id"], "tx-given")
        self.assertFalse(port_memory.enqueue_exchange_memory(self.r, self.pod, self.tenant, AGENT, stream_id=None, source_id=5, **kwargs))
        self.assertFalse(port_memory.enqueue_exchange_memory(self.r, self.pod, self.tenant, AGENT, stream_id=None, source_id="a.b", **kwargs))
        self.assertTrue(port_memory.enqueue_exchange_memory(self.r, self.pod, self.tenant, AGENT, stream_id="b" * 32, **kwargs))
        self.assertEqual(self.queued_jobs()[-1]["source_id"], "s" + "b" * 32)
        self.assertEqual(len(self.queued_jobs()), 2)

    def test_the_archive_job_carries_the_context_only_when_one_is_named(self):
        client = MagicMock()
        client.call.return_value = {"ok": True, "result": {"indexed": True}}
        for kwargs, expected in (({}, "office"), ({"context": "work"}, "work"), ({"context": None}, None)):
            client.reset_mock()
            cm._index_exchanges(client, agent=AGENT, session_id=SESSION, cli="claude", exchanges=[exchange(1)], **kwargs)
            self.assertEqual(client.call.call_args.kwargs.get("context"), expected)


if __name__ == "__main__":
    unittest.main()
