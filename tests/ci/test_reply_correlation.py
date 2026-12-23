import json
import os
import sys
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import build, encode
from core.keys import incarnation_key, prefix
from lib import reply_correlation
from lib.reply_correlation import (
    DELIVERED_TTL_SECONDS,
    claim_unanswered,
    is_valid_reply_id,
    mark_answered,
    record_delivered,
    was_delivered,
)
from modules.api.port import deliver_api


VALID_ID = "a" * 32
DIGIT_ONLY_ID = "1" * 32  # all-digit but still a valid 32-hex-char id
INCARNATION = "1" * 32    # digit-only incarnation covering the "i" prefix hazard


def _key(pod, tenant, agent, stream_id, incarnation=INCARNATION):
    return prefix(pod, tenant, agent=agent, resource=f"delivered.s{stream_id}.i{incarnation}")


class ReplyCorrelationTests(unittest.TestCase):
    """Exercises real isolated Redis for every reply-correlation contract."""

    def setUp(self):
        url = os.environ.get("REDIS_URL")
        if not url:
            raise unittest.SkipTest("REDIS_URL not set")
        self.r = redis.Redis.from_url(url)
        try:
            self.r.ping()
        except redis.RedisError as exc:
            raise unittest.SkipTest(f"Redis not reachable: {exc}") from exc
        self.pod = "real-reply-correlation-test"
        self.tenant = f"tenant-{uuid.uuid4().hex[:8]}"

    def tearDown(self):
        keys = list(self.r.scan_iter(f"pod:{self.pod}:tenant:{self.tenant}:*"))
        if keys:
            self.r.delete(*keys)
        self.r.close()

    def _incarnate(self, agent, value=INCARNATION):
        self.r.set(incarnation_key(self.pod, self.tenant, agent), value)

    def test_is_valid_reply_id_accepts_only_32_lowercase_hex(self):
        self.assertTrue(is_valid_reply_id(VALID_ID))
        self.assertFalse(is_valid_reply_id("A" * 32))
        self.assertFalse(is_valid_reply_id("a" * 31))
        self.assertFalse(is_valid_reply_id("a" * 33))
        self.assertFalse(is_valid_reply_id("z" * 32))
        self.assertFalse(is_valid_reply_id(None))
        self.assertFalse(is_valid_reply_id(12345))

    def test_delivered_id_is_later_found_with_matching_source_only(self):
        self._incarnate("bob")
        self._incarnate("alice", value="2" * 32)
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        self.assertTrue(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="webconsole")
        )
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="alice", stream_id=VALID_ID, source="telegram")
        )

    def test_undelivered_id_is_not_found(self):
        self._incarnate("bob")
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )

    def test_malformed_id_is_never_recorded_or_matched(self):
        self._incarnate("bob")
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id="not-an-id", source="telegram")
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id="not-an-id", source="telegram")
        )
        keys = list(self.r.scan_iter(f"pod:{self.pod}:tenant:{self.tenant}:*"))
        self.assertEqual(keys, [incarnation_key(self.pod, self.tenant, "bob").encode()])

    def test_digit_only_stream_id_round_trips_against_real_redis(self):
        self._incarnate("bob")
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=DIGIT_ONLY_ID, source="telegram")
        self.assertTrue(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=DIGIT_ONLY_ID, source="telegram")
        )

    def test_ttl_is_set_against_real_redis(self):
        self._incarnate("bob")
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        key = _key(self.pod, self.tenant, "bob", VALID_ID)
        ttl = self.r.ttl(key)
        self.assertGreater(ttl, 0)
        self.assertLessEqual(ttl, DELIVERED_TTL_SECONDS)

    def test_expiry_actually_removes_the_entry(self):
        self._incarnate("bob")
        with patch.object(reply_correlation, "DELIVERED_TTL_SECONDS", 1):
            record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        self.assertTrue(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )
        time.sleep(1.5)
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )

    def test_redelivery_resets_ttl_against_real_redis(self):
        self._incarnate("bob")
        with patch.object(reply_correlation, "DELIVERED_TTL_SECONDS", 60):
            record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
            key = _key(self.pod, self.tenant, "bob", VALID_ID)
            # Push the key close to expiry via PEXPIRE, verify positive bounded PTTL,
            # then re-deliver and assert BOTH refreshed PTTL and lookup success.
            self.assertTrue(self.r.pexpire(key, 500))
            before_pttl = self.r.pttl(key)
            self.assertGreater(before_pttl, 0)
            self.assertLessEqual(before_pttl, 500)
            record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
            after_pttl = self.r.pttl(key)
            self.assertGreater(after_pttl, before_pttl)
            self.assertGreater(after_pttl, 30_000)
            self.assertTrue(
                was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
            )

    def test_a_wrong_typed_existing_key_does_not_break_the_write_and_self_heals(self):
        self._incarnate("bob")
        key = _key(self.pod, self.tenant, "bob", VALID_ID)
        self.r.rpush(key, "unrelated-list-value")
        self.assertEqual(self.r.type(key), b"list")
        # Before healing, reading a WRONGTYPE key returns None (could not verify), not False.
        self.assertIsNone(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )

        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")

        self.assertEqual(self.r.type(key), b"string")
        self.assertTrue(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )

    def test_record_delivered_swallows_write_errors_and_logs(self):
        self._incarnate("bob")
        with patch.object(self.r, "set", side_effect=ConnectionError("redis unavailable")):
            record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )

    def test_was_delivered_returns_none_not_false_on_redis_error(self):
        with patch.object(self.r, "get", side_effect=ConnectionError("redis unavailable")):
            result = was_delivered(
                self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram"
            )
        self.assertIsNone(result)

    def test_no_incarnation_established_means_record_delivered_writes_nothing(self):
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        self.assertEqual(list(self.r.scan_iter(f"pod:{self.pod}:tenant:{self.tenant}:*")), [])

    def test_no_incarnation_established_means_was_delivered_is_false_not_none(self):
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )

    def test_successor_incarnation_cannot_validate_predecessors_claim_against_real_redis(self):
        self._incarnate("bob", value="predecessor-incarnation")
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        self.assertTrue(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )
        self._incarnate("bob", value="successor-incarnation")
        self.assertFalse(
            was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        )

    def test_race_between_the_two_incarnation_reads_never_validates_as_true(self):
        self._incarnate("bob", value="predecessor-incarnation")
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram")
        self._incarnate("bob", value="successor-incarnation")
        with patch.object(reply_correlation, "_incarnation", return_value="predecessor-incarnation"):
            result = was_delivered(
                self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=VALID_ID, source="telegram"
            )
        self.assertIn(result, (False, None))
        self.assertIsNot(result, True)


class AutoCorrelationTests(unittest.TestCase):
    """The newest-unanswered pointer and `deliver_api`'s use of it, on real isolated Redis."""

    A, B, C = "a" * 32, "b" * 32, "c" * 32

    def setUp(self):
        url = os.environ.get("REDIS_URL")
        if not url:
            raise unittest.SkipTest("REDIS_URL not set")
        self.r = redis.Redis.from_url(url)
        try:
            self.r.ping()
        except redis.RedisError as exc:
            raise unittest.SkipTest(f"Redis not reachable: {exc}") from exc
        self.pod = "real-auto-correlation-test"
        self.tenant = f"tenant-{uuid.uuid4().hex[:8]}"
        self.r.set(incarnation_key(self.pod, self.tenant, "bob"), INCARNATION)
        self.r.set(incarnation_key(self.pod, self.tenant, "carol"), INCARNATION)

    def tearDown(self):
        keys = list(self.r.scan_iter(f"pod:{self.pod}:tenant:{self.tenant}:*"))
        if keys:
            self.r.delete(*keys)
        self.r.close()

    def delivered(self, stream_id, source="telegram", agent="bob"):
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent=agent, stream_id=stream_id, source=source)

    def claim(self, source="telegram", agent="bob"):
        return claim_unanswered(self.r, pod=self.pod, tenant=self.tenant, agent=agent, source=source)

    NO_REPLY_TO = object()

    def reply(self, to="telegram", agent="bob", kind="Message", in_reply_to=NO_REPLY_TO):
        """One envelope from `agent` to the api participant `to`, through the real deliver_api; returns the stored mailbox record.

        `in_reply_to` is a valid id, or any (even malformed) value a hostile sender could put on the wire."""
        placeholder = "e" * 32
        carried = in_reply_to is not self.NO_REPLY_TO
        envelope = build(
            kind, agent, to, {"text": "an answer"}, pod=self.pod, tenant=self.tenant,
            in_reply_to=placeholder if carried else None,
        )
        raw = encode(envelope)
        if carried:  # encode() refuses a malformed id, so write the wire value in directly
            raw = raw.replace(f'"in_reply_to":"{placeholder}"', f'"in_reply_to":{json.dumps(in_reply_to)}')
        self.r.rpush(prefix(self.pod, self.tenant, to, "ingress"), raw)
        deliver_api(r=self.r, pod=self.pod, tenant=self.tenant, agent=to)
        entries = self.r.xrange(prefix(self.pod, self.tenant, agent=to, resource="inbox"))
        return json.loads(entries[-1][1][b"envelope"])

    # -- the pointer ----------------------------------------------------------------------------------

    def test_a_delivery_leaves_a_ttl_bound_pointer_and_the_newest_one_wins(self):
        self.delivered(self.A)
        self.delivered(self.B)
        (key,) = [k for k in self.r.scan_iter(f"pod:{self.pod}:tenant:{self.tenant}:agent:bob:unanswered.*")]
        self.assertGreater(self.r.ttl(key), 0)
        self.assertLessEqual(self.r.ttl(key), DELIVERED_TTL_SECONDS)
        self.assertEqual(self.claim(), self.B)

    def test_a_claim_is_taken_exactly_once(self):
        self.delivered(self.A)
        self.assertEqual(self.claim(), self.A)
        self.assertIsNone(self.claim())

    def test_concurrent_claims_never_both_win(self):
        self.delivered(self.A)
        results, barrier = [], threading.Barrier(8)

        def attempt():
            barrier.wait()
            results.append(self.claim())

        threads = [threading.Thread(target=attempt) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(sorted(r for r in results if r), [self.A])

    def test_pointers_are_per_source_and_per_agent(self):
        self.delivered(self.A, source="telegram")
        self.delivered(self.B, source="webconsole")
        self.delivered(self.C, source="telegram", agent="carol")
        self.assertEqual(self.claim(source="webconsole"), self.B)
        self.assertEqual(self.claim(source="telegram"), self.A)
        self.assertEqual(self.claim(source="telegram", agent="carol"), self.C)
        self.assertIsNone(self.claim(source="nobody"))

    def test_a_stale_incarnation_or_a_missing_one_claims_nothing(self):
        self.delivered(self.A)
        self.r.set(incarnation_key(self.pod, self.tenant, "bob"), "9" * 32)  # a stop and rehire
        self.assertIsNone(self.claim())
        self.r.delete(incarnation_key(self.pod, self.tenant, "bob"))
        self.assertIsNone(self.claim())

    def test_an_expired_pointer_claims_nothing(self):
        with patch.object(reply_correlation, "DELIVERED_TTL_SECONDS", 1):
            self.delivered(self.A)
        time.sleep(1.5)
        self.assertIsNone(self.claim())

    def test_a_malformed_stored_pointer_or_a_storage_error_claims_nothing(self):
        self.delivered(self.A)
        (key,) = [k for k in self.r.scan_iter(f"pod:{self.pod}:tenant:{self.tenant}:agent:bob:unanswered.*")]
        self.r.set(key, "not-a-stream-id")
        self.assertIsNone(self.claim())
        self.delivered(self.A)
        with patch.object(self.r, "eval", side_effect=ConnectionError("redis unavailable")):
            self.assertIsNone(self.claim())

    def test_an_unrepresentable_source_name_is_skipped_quietly(self):
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=self.A, source="Not A Segment")
        self.assertIsNone(self.claim(source="Not A Segment"))
        self.assertTrue(was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=self.A, source="Not A Segment"))

    def test_mark_answered_clears_only_the_pointer_that_names_that_stream(self):
        self.delivered(self.A)
        mark_answered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", source="telegram", stream_id=self.B)
        self.assertEqual(self.claim(), self.A)  # B was not the pending one: A is untouched
        self.delivered(self.A)
        mark_answered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", source="telegram", stream_id=self.A)
        self.assertIsNone(self.claim())

    # -- deliver_api ----------------------------------------------------------------------------------

    def test_a_reply_without_in_reply_to_gets_the_newest_unanswered_prompt_once(self):
        self.delivered(self.A)
        self.delivered(self.B)
        first = self.reply()
        self.assertEqual(first["in_reply_to"], self.B)
        second = self.reply()  # proactive, after the prompt was answered
        self.assertNotIn("in_reply_to", second)

    def test_an_explicit_in_reply_to_is_kept_and_marks_its_prompt_answered(self):
        self.delivered(self.A)
        kept = self.reply(in_reply_to=self.A)
        self.assertEqual(kept["in_reply_to"], self.A)
        self.assertNotIn("in_reply_to", self.reply())  # nothing left to infer from

    def test_an_untrustworthy_explicit_in_reply_to_is_dropped_not_replaced(self):
        self.delivered(self.A)
        for bad in (self.C, "not-an-id", None, 5):
            with self.subTest(bad=bad):
                self.assertNotIn("in_reply_to", self.reply(in_reply_to=bad))
        self.assertEqual(self.claim(), self.A)  # the pending prompt was never consumed by those

    def test_two_api_clients_are_never_crossed(self):
        self.delivered(self.A, source="telegram")
        self.delivered(self.B, source="webconsole")
        self.assertEqual(self.reply(to="webconsole")["in_reply_to"], self.B)
        self.assertEqual(self.reply(to="telegram")["in_reply_to"], self.A)

    def test_another_agents_reply_is_not_correlated_to_bobs_prompt(self):
        self.delivered(self.A)
        self.assertNotIn("in_reply_to", self.reply(agent="carol"))
        self.assertEqual(self.claim(), self.A)

    def test_only_a_message_is_auto_correlated(self):
        self.delivered(self.A)
        self.assertNotIn("in_reply_to", self.reply(kind="Attachment"))
        self.assertEqual(self.claim(), self.A)

    def test_a_storage_error_never_blocks_the_delivery(self):
        self.delivered(self.A)
        with patch.object(self.r, "eval", side_effect=ConnectionError("redis unavailable")):
            stored = self.reply()
        self.assertEqual(stored["payload"], {"text": "an answer"})
        self.assertNotIn("in_reply_to", stored)

    def pointer_key(self):
        (key,) = list(self.r.scan_iter(f"pod:{self.pod}:tenant:{self.tenant}:agent:bob:unanswered.*"))
        return key

    def test_corrupt_bytes_in_the_stored_claim_or_pointer_fail_closed_and_never_abort_a_delivery(self):
        self.delivered(self.A)
        self.r.set(_key(self.pod, self.tenant, "bob", self.A), b"\xff\xfe")  # the delivery claim
        self.r.set(self.pointer_key(), b"\xff\xfe")  # and the newest-unanswered pointer
        self.assertFalse(was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=self.A, source="telegram"))
        self.assertIsNone(self.claim())
        explicit = self.reply(in_reply_to=self.A)
        self.assertNotIn("in_reply_to", explicit)  # dropped, and the message still arrived
        self.assertEqual(explicit["payload"], {"text": "an answer"})
        plain = self.reply()
        self.assertNotIn("in_reply_to", plain)
        self.assertEqual(plain["payload"], {"text": "an answer"})

    def test_a_corrupt_incarnation_never_raises_out_of_a_delivery(self):
        self.delivered(self.A)
        self.r.set(incarnation_key(self.pod, self.tenant, "bob"), b"\xff\xfe")
        self.assertIn(was_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=self.A, source="telegram"), (False, None))
        self.assertIsNone(self.claim())
        record_delivered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", stream_id=self.B, source="telegram")
        mark_answered(self.r, pod=self.pod, tenant=self.tenant, agent="bob", source="telegram", stream_id=self.A)
        for extra in ({}, {"in_reply_to": self.A}):
            stored = self.reply(**extra)
            self.assertNotIn("in_reply_to", stored)
            self.assertEqual(stored["payload"], {"text": "an answer"})

    def test_a_stale_incarnation_is_never_inferred(self):
        self.delivered(self.A)
        self.r.set(incarnation_key(self.pod, self.tenant, "bob"), "9" * 32)
        self.assertNotIn("in_reply_to", self.reply())


if __name__ == "__main__":
    unittest.main()
