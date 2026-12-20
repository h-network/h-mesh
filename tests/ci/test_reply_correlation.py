import os
import sys
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import incarnation_key, prefix
from lib import reply_correlation
from lib.reply_correlation import (
    DELIVERED_TTL_SECONDS,
    is_valid_reply_id,
    record_delivered,
    was_delivered,
)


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


if __name__ == "__main__":
    unittest.main()
