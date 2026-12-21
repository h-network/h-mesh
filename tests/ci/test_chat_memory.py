import os
import sys
import unittest
from unittest import mock
from pathlib import Path
from uuid import uuid4

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from lib.chat_memory import ChatMemory

POD = "testpod"


class ChatMemoryTests(unittest.TestCase):
    def setUp(self):
        self.redis = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        try:
            self.redis.ping()
        except Exception:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.tenant = f"chatmem-{uuid4().hex[:12]}"
        self.memory = ChatMemory(self.redis, POD, self.tenant, "bob", ttl_seconds_max=3600)

    def test_a_chat_id_never_written_reads_back_empty(self):
        self.assertEqual(self.memory.read_turns("never-seen"), [])

    def test_turns_read_back_oldest_first(self):
        self.memory.write_turn("chat-1", "user", "hi", 3600)
        self.memory.write_turn("chat-1", "assistant", "hello", 3600)
        self.memory.write_turn("chat-1", "user", "how are you", 3600)

        turns = self.memory.read_turns("chat-1")
        self.assertEqual([t["content"] for t in turns], ["hi", "hello", "how are you"])
        self.assertEqual([t["role"] for t in turns], ["user", "assistant", "user"])

    def test_different_chat_ids_are_isolated(self):
        self.memory.write_turn("chat-a", "user", "a-message", 3600)
        self.memory.write_turn("chat-b", "user", "b-message", 3600)

        self.assertEqual([t["content"] for t in self.memory.read_turns("chat-a")], ["a-message"])
        self.assertEqual([t["content"] for t in self.memory.read_turns("chat-b")], ["b-message"])

    def test_different_agents_are_isolated(self):
        bob_memory = self.memory
        alice_memory = ChatMemory(self.redis, POD, self.tenant, "alice", ttl_seconds_max=3600)

        bob_memory.write_turn("shared-chat-id", "user", "for bob", 3600)
        alice_memory.write_turn("shared-chat-id", "user", "for alice", 3600)

        self.assertEqual([t["content"] for t in bob_memory.read_turns("shared-chat-id")], ["for bob"])
        self.assertEqual([t["content"] for t in alice_memory.read_turns("shared-chat-id")], ["for alice"])

    def test_ttl_is_applied_to_the_turn_key(self):
        turn_key = self.memory.write_turn("chat-1", "user", "hi", 120)
        ttl = self.redis.ttl(turn_key)
        self.assertGreater(ttl, 0)
        self.assertLessEqual(ttl, 120)

    def test_hot_keep_count_trims_the_index_to_the_most_recent_n(self):
        for i in range(5):
            self.memory.write_turn("chat-1", "user", f"turn-{i}", 3600, hot_keep_count=3)

        turns = self.memory.read_turns("chat-1")
        self.assertEqual([t["content"] for t in turns], ["turn-2", "turn-3", "turn-4"])

    def test_all_digit_chat_id_does_not_break_key_construction(self):
        # chat_id flows into a core.keys resource segment, which rejects
        # all-digit segments -- the "c"/"t" prefixes in _turn_key/_index_key
        # exist specifically so an all-digit chat_id or ts_ns doesn't hit
        # that rejection. A caller-named context (modules/headless/port.py
        # validates it with core.keys.validate_segment before it ever
        # reaches here, which already forbids all-digit) shouldn't produce
        # one in practice, but nothing in this class enforces that itself,
        # so this is a structural guarantee, not a "can't happen" argument.
        turn_key = self.memory.write_turn("1234567890", "user", "hi", 3600)
        self.assertIn("c1234567890", turn_key)
        self.assertEqual([t["content"] for t in self.memory.read_turns("1234567890")], ["hi"])

    def test_list_chat_ids_is_empty_for_a_fresh_agent(self):
        self.assertEqual(self.memory.list_chat_ids(), [])

    def test_list_chat_ids_returns_every_live_context_sorted(self):
        self.memory.write_turn("ospf-area0", "user", "hi", 3600)
        self.memory.write_turn("bgp-65001", "user", "hi", 3600)

        self.assertEqual(self.memory.list_chat_ids(), ["bgp-65001", "ospf-area0"])

    def test_list_chat_ids_does_not_include_other_agents(self):
        other = ChatMemory(self.redis, POD, self.tenant, "alice", ttl_seconds_max=3600)
        self.memory.write_turn("bob-context", "user", "hi", 3600)
        other.write_turn("alice-context", "user", "hi", 3600)

        self.assertEqual(self.memory.list_chat_ids(), ["bob-context"])
        self.assertEqual(other.list_chat_ids(), ["alice-context"])

    def _contents(self, memory, chat_id):
        return [t["content"] for t in memory.read_turns(chat_id)]

    def test_commit_exchange_writes_both_turns_user_then_assistant(self):
        self.assertTrue(self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600))
        turns = self.memory.read_turns("c1")
        self.assertEqual([(t["role"], t["content"]) for t in turns], [("user", "q"), ("assistant", "a")])
        scores = [s for _, s in self.redis.zrange(self.memory._index_key("c1"), 0, -1, withscores=True)]
        self.assertEqual(len(scores), 2)
        self.assertLess(scores[0], scores[1])

    def test_commit_exchange_retry_with_same_stream_id_writes_nothing(self):
        self.assertTrue(self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600))
        self.assertFalse(self.memory.commit_exchange("c1", "q2", "a2", stream_id="s1", ttl_seconds=3600))
        self.assertEqual(self._contents(self.memory, "c1"), ["q", "a"])

    def test_commit_exchange_distinct_stream_ids_accumulate_in_order(self):
        self.memory.commit_exchange("c1", "q1", "a1", stream_id="s1", ttl_seconds=3600)
        self.memory.commit_exchange("c1", "q2", "a2", stream_id="s2", ttl_seconds=3600)
        self.assertEqual(self._contents(self.memory, "c1"), ["q1", "a1", "q2", "a2"])

    def test_commit_exchange_dedup_is_scoped_to_chat_and_agent(self):
        other = ChatMemory(self.redis, POD, self.tenant, "alice", ttl_seconds_max=3600)
        self.assertTrue(self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600))
        self.assertTrue(self.memory.commit_exchange("c2", "q", "a", stream_id="s1", ttl_seconds=3600))
        self.assertTrue(other.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600))
        self.assertEqual(self._contents(other, "c1"), ["q", "a"])

    def test_commit_exchange_digit_only_stream_id_is_key_safe(self):
        self.assertTrue(self.memory.commit_exchange("c1", "q", "a", stream_id="12345", ttl_seconds=3600))
        self.assertFalse(self.memory.commit_exchange("c1", "q", "a", stream_id="12345", ttl_seconds=3600))

    def test_commit_exchange_applies_ttl_to_turns_index_and_dedup(self):
        self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=120)
        keys = self.redis.zrange(self.memory._index_key("c1"), 0, -1)
        self.assertEqual(len(keys), 2)
        for key in keys:
            self.assertTrue(0 < self.redis.ttl(key) <= 120)
        self.assertTrue(0 < self.redis.ttl(self.memory._dedup_key("c1", "s1")) <= 120)
        self.assertTrue(0 < self.redis.ttl(self.memory._index_key("c1")) <= 3600)

    def test_commit_exchange_hot_keep_count_trims_index(self):
        for i in range(3):
            self.memory.commit_exchange("c1", f"q{i}", f"a{i}", stream_id=f"s{i}", ttl_seconds=3600, hot_keep_count=3)
        self.assertEqual(self._contents(self.memory, "c1"), ["a1", "q2", "a2"])

    def test_commit_exchange_stores_text_verbatim(self):
        text = '  {"x": "\u00e9"}\n<tag> \u2603  '
        self.memory.commit_exchange("c1", text, text + "!", stream_id="s1", ttl_seconds=3600)
        self.assertEqual(self._contents(self.memory, "c1"), [text, text + "!"])

    def test_commit_exchange_validates_arguments_and_writes_nothing(self):
        for kwargs in ({"stream_id": ""}, {"stream_id": "s", "ttl_seconds": 0}):
            args = {"stream_id": "s", "ttl_seconds": 60, **kwargs}
            with self.assertRaises(ValueError):
                self.memory.commit_exchange("c1", "q", "a", **args)
        self.assertEqual(self.memory.read_turns("c1"), [])
        self.assertEqual(self.memory.list_chat_ids(), [])

    def test_commit_exchange_coexists_with_write_turn(self):
        self.memory.write_turn("c1", "user", "old", 3600)
        self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600)
        self.assertEqual(self._contents(self.memory, "c1"), ["old", "q", "a"])

    def test_forget_removes_turns_index_and_dedup_keys(self):
        self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600)
        self.memory.commit_exchange("c1", "q", "a", stream_id="s2", ttl_seconds=3600)
        self.memory.write_turn("c1", "user", "w", 3600)
        turn_keys = self.redis.zrange(self.memory._index_key("c1"), 0, -1)
        self.assertEqual(self.memory.forget("c1"), len(turn_keys) + 1 + 2)
        self.assertEqual(self.memory.read_turns("c1"), [])
        self.assertEqual(self.memory.list_chat_ids(), [])
        self.assertEqual(self.redis.exists(*turn_keys), 0)
        self.assertEqual(list(self.redis.scan_iter(match=f"*{self.tenant}*")), [])
        # a forgotten stream_id can be committed again
        self.assertTrue(self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600))

    def test_forget_is_idempotent_on_unknown_chat_id(self):
        self.assertEqual(self.memory.forget("never-seen"), 0)
        self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600)
        self.assertGreater(self.memory.forget("c1"), 0)
        self.assertEqual(self.memory.forget("c1"), 0)

    def test_forget_leaves_other_chats_and_agents_alone(self):
        other = ChatMemory(self.redis, POD, self.tenant, "alice", ttl_seconds_max=3600)
        for m in (self.memory, other):
            m.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600)
        self.memory.commit_exchange("c10", "q", "a", stream_id="s1", ttl_seconds=3600)
        self.memory.forget("c1")
        self.assertEqual(self._contents(other, "c1"), ["q", "a"])
        self.assertEqual(self._contents(self.memory, "c10"), ["q", "a"])
        self.assertFalse(self.memory.commit_exchange("c10", "x", "y", stream_id="s1", ttl_seconds=3600))
        self.assertFalse(other.commit_exchange("c1", "x", "y", stream_id="s1", ttl_seconds=3600))

    def test_forget_removes_turn_keys_trimmed_out_of_the_index(self):
        self.memory.commit_exchange("c1", "q1", "a1", stream_id="s1", ttl_seconds=3600, hot_keep_count=2)
        self.memory.commit_exchange("c1", "q2", "a2", stream_id="s2", ttl_seconds=3600, hot_keep_count=2)
        self.memory.write_turn("c1", "user", "w1", 3600, hot_keep_count=1)
        self.memory.write_turn("c10", "user", "other", 3600)
        pattern = self.memory._turn_key("c1", 0)[:-1] + "*"
        self.assertGreater(len(list(self.redis.scan_iter(match=pattern))), len(self.redis.zrange(self.memory._index_key("c1"), 0, -1)))
        self.memory.forget("c1")
        self.assertEqual(list(self.redis.scan_iter(match=pattern)), [])
        self.assertEqual(self._contents(self.memory, "c10"), ["other"])

    def test_scores_stay_strictly_ordered_with_frozen_time_across_writers(self):
        with mock.patch("lib.chat_memory.time.time_ns", return_value=1_800_000_000_000_000_000):
            self.memory.commit_exchange("c1", "q1", "a1", stream_id="s1", ttl_seconds=3600)
            self.memory.commit_exchange("c1", "q2", "a2", stream_id="s2", ttl_seconds=3600)
            self.memory.write_turn("c1", "user", "w", 3600)
        self.assertEqual(self._contents(self.memory, "c1"), ["q1", "a1", "q2", "a2", "w"])
        scores = [s for _, s in self.redis.zrange(self.memory._index_key("c1"), 0, -1, withscores=True)]
        self.assertEqual(scores, sorted(set(scores)))

    def test_commit_exchange_wrong_type_index_leaves_no_marker_and_retry_works(self):
        index_key = self.memory._index_key("c1")
        self.redis.set(index_key, "not-a-zset")
        with self.assertRaises(redis.ResponseError):
            self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600)
        self.assertEqual(self.redis.exists(self.memory._dedup_key("c1", "s1")), 0)
        self.assertEqual(list(self.redis.scan_iter(match=self.memory._turn_key("c1", 0)[:-1] + "*")), [])
        self.redis.delete(index_key)
        self.assertTrue(self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=3600))

    def test_commit_exchange_bad_script_arguments_write_nothing(self):
        keys = [self.memory._dedup_key("c1", "s1"), self.memory._index_key("c1"),
                self.memory._turn_key("c1", 1), self.memory._turn_key("c1", 2)]
        args = ["u", "a", "1.0", "2.0", "60", "3600", "0", ""]
        from lib.chat_memory import _COMMIT_EXCHANGE
        bad_cases = [(2, "x"), (2, "nan"), (3, "inf"), (6, "-inf"), (4, "0"), (4, "1.5"),
                     (4, str(10**30)), (5, "nan-ish"), (5, "1.5"), (5, str(10**30)),
                     (7, "0"), (7, "1.5"), (7, str(10**30)), (7, "nan")]
        for index, bad in bad_cases:
            bad_args = list(args)
            bad_args[index] = bad
            with self.assertRaises(redis.ResponseError, msg=(index, bad)):
                self.redis.eval(_COMMIT_EXCHANGE, 4, *keys, *bad_args)
            self.assertEqual(self.redis.exists(*keys), 0, msg=(index, bad))
        self.assertEqual(self.redis.eval(_COMMIT_EXCHANGE, 4, *keys, *args), 1)

    def test_commit_exchange_rejects_non_integral_ttl_and_keep_count(self):
        for kwargs in ({"ttl_seconds": 1.5}, {"ttl_seconds": True}, {"ttl_seconds": 10**30},
                       {"ttl_seconds": 60, "hot_keep_count": 1.5},
                       {"ttl_seconds": 60, "hot_keep_count": 10**30}):
            with self.assertRaises(ValueError, msg=kwargs):
                self.memory.commit_exchange("c1", "q", "a", stream_id="s1", **kwargs)
        self.assertEqual(self.redis.exists(self.memory._dedup_key("c1", "s1")), 0)
        self.assertTrue(self.memory.commit_exchange("c1", "q", "a", stream_id="s1", ttl_seconds=60))

    def test_dotted_ids_are_rejected_at_the_boundary(self):
        for chat_id, stream_id in (("a.sb", "s1"), ("c1", "s.1"), ("", "s1")):
            with self.assertRaises(ValueError):
                self.memory.commit_exchange(chat_id, "q", "a", stream_id=stream_id, ttl_seconds=60)
        for chat_id in ("a.sb", ""):
            with self.assertRaises(ValueError):
                self.memory.forget(chat_id)

    def test_forget_does_not_match_a_longer_dotted_chat_ids_dedup_keys(self):
        self.memory.commit_exchange("a", "q", "a", stream_id="s1", ttl_seconds=3600)
        # a dedup key a dotted chat id could only have gotten by bypassing the library
        foreign = self.memory._dedup_key("a", "") .replace(".s", ".sb.s", 1) + "x"
        self.redis.set(foreign, "1", ex=3600)
        self.memory.forget("a")
        self.assertEqual(self.redis.exists(foreign), 1)

    def test_forget_leaves_dotted_sibling_chat_ids_untouched(self):
        self.memory.write_turn("a", "user", "mine", 3600)
        self.memory.write_turn("a.t1", "user", "sibling", 3600)
        self.memory.write_turn("a.sb", "user", "sibling2", 3600)
        self.memory.forget("a")
        self.assertEqual(self.memory.read_turns("a"), [])
        self.assertEqual(self._contents(self.memory, "a.t1"), ["sibling"])
        self.assertEqual(self._contents(self.memory, "a.sb"), ["sibling2"])
