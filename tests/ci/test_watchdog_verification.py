import contextlib
import io
import json
import os
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from modules.tmux.port import mark_delivery_pending
from modules.watchdog import verification
from modules.watchdog.verification import DeliveryVerifier


POD = "acme"
NOW = datetime(2026, 8, 9, 12, 0, 20, tzinfo=timezone.utc)


def _real_redis() -> redis.Redis:
    url = os.environ.get("REDIS_URL")
    if not url:
        raise unittest.SkipTest("REDIS_URL not set")
    client = redis.Redis.from_url(url, decode_responses=False)
    try:
        client.ping()
    except redis.RedisError as exc:
        raise unittest.SkipTest(f"Redis not reachable: {exc}") from exc
    return client


def _ms(ts_iso: str) -> int:
    dt = datetime.fromisoformat(ts_iso.replace("Z", "+00:00")).astimezone(timezone.utc)
    return int(dt.timestamp() * 1000)


def _capture(fn):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        fn()
    return buf.getvalue()


class DeliveryVerifierTests(unittest.TestCase):
    def setUp(self):
        self.r = _real_redis()
        self.tenant = f"hq-{uuid.uuid4().hex[:8]}"

    def tearDown(self):
        keys = list(self.r.scan_iter(f"pod:{POD}:tenant:{self.tenant}:*"))
        if keys:
            self.r.delete(*keys)
        self.r.close()

    def _key(self, resource: str) -> str:
        return prefix(POD, self.tenant, "sme-2", resource)

    def _add_marker(self, stream_id: str, timestamp: str, seq: int = 0) -> bytes:
        return self.r.xadd(
            self._key("pending.verify"),
            {"stream_id": stream_id, "ts": timestamp},
            id=f"{_ms(timestamp)}-{seq}",
        )

    def _add_activity(
        self,
        kind: str,
        timestamp: str,
        *,
        entry_id: str | None = None,
        seq: int = 0,
    ) -> bytes:
        event = json.dumps({"v": 1, "agent": "sme-2", "ts": timestamp, "kind": kind})
        sid = entry_id or f"{_ms(timestamp)}-{seq}"
        return self.r.xadd(self._key("activity"), {"event": event}, id=sid)

    def test_later_input_verifies_and_drops_marker_without_log(self):
        self._add_marker("delivered", "2026-08-09T12:00:00Z")
        self._add_activity("input", "2026-08-09T12:00:01Z")
        self.r.hset(self._key("blocked"), mapping={"since": "old", "stream_id": "old"})

        out = _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=NOW))

        self.assertEqual(self.r.xrange(self._key("pending.verify"), min="-", max="+"), [])
        self.assertEqual(self.r.hgetall(self._key("blocked")), {})
        self.assertEqual(out, "")

    def test_later_output_verifies_and_drops_marker_without_log(self):
        self._add_marker("delivered", "2026-08-09T12:00:00Z")
        self._add_activity("output", "2026-08-09T12:00:05Z")
        self.r.hset(self._key("blocked"), mapping={"since": "old", "stream_id": "old"})

        out = _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=NOW))

        self.assertEqual(self.r.xrange(self._key("pending.verify"), min="-", max="+"), [])
        self.assertEqual(self.r.hgetall(self._key("blocked")), {})
        self.assertEqual(out, "")

    def test_no_activity_after_marker_is_surfaced_and_not_retried(self):
        self._add_marker("not-confirmed", "2026-08-09T12:00:00Z")
        self.r.set(self._key("activity.offset"), "observed")

        out = _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=NOW))

        record = json.loads(out)
        self.assertEqual(record["module"], "switch")
        self.assertEqual(record["event"], "delivery_unverified")
        self.assertEqual(record["stream_id"], "not-confirmed")
        self.assertEqual(record["destination"], "sme-2")
        self.assertEqual(record["waited"], 20)
        self.assertEqual(record["reason"], (
            "not confirmed by a later CLI activity event; "
            "not retried because verification cannot distinguish loss from a landed paste"
        ))
        self.assertNotIn("lost", json.dumps(record))
        self.assertEqual(self.r.xrange(self._key("pending.verify"), min="-", max="+"), [])
        self.assertEqual(self.r.hgetall(self._key("blocked")), {
            b"since": b"2026-08-09T12:00:00Z",
            b"stream_id": b"not-confirmed",
        })

    def test_activity_before_marker_does_not_verify(self):
        self._add_marker("ordered", "2026-08-09T12:00:00Z")
        # 1. Older event with an older stream ID (excluded by XRANGE min).
        self._add_activity("tool", "2026-08-09T11:59:58Z")
        # 2. Exact-boundary event AT marker timestamp (not strictly after).
        self._add_activity("output", "2026-08-09T12:00:00Z", seq=0)
        # 3. Older event ingested late with a newer Redis stream ID (returned by
        #    XRANGE, must still be rejected by authoritative event ts <= marker).
        self._add_activity(
            "tool",
            "2026-08-09T11:59:59Z",
            entry_id=f"{_ms('2026-08-09T12:00:05Z')}-0",
        )

        out = _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=NOW))

        self.assertEqual(json.loads(out)["event"], "delivery_unverified")
        self.assertEqual(self.r.hgetall(self._key("blocked"))[b"stream_id"], b"ordered")

    def test_activity_read_starts_at_earliest_eligible_marker(self):
        marker_time = datetime(2026, 8, 9, 12, 0, 0, tzinfo=timezone.utc)
        self._add_activity("output", "2026-08-09T11:59:59Z")
        self._add_activity("output", "2026-08-09T12:00:01Z")

        xrange_calls = []
        real_xrange = self.r.xrange

        def spy_xrange(name, min="-", max="+", count=None):
            xrange_calls.append((name, min, max))
            return real_xrange(name, min=min, max=max, count=count)

        with patch.object(self.r, "xrange", side_effect=spy_xrange):
            times = DeliveryVerifier(self.r, pod=POD, tenant=self.tenant)._input_times(
                "sme-2", marker_time
            )

        self.assertEqual(xrange_calls, [(self._key("activity"), "1786276800000-0", "+")])
        self.assertEqual(times, [datetime(2026, 8, 9, 12, 0, 1, tzinfo=timezone.utc)])

    def test_input_only_negative_control_flips_output_evidence(self):
        """The widened-evidence control fails at the evidence reader's locus."""
        marker_time = datetime(2026, 8, 9, 12, 0, 0, tzinfo=timezone.utc)
        self._add_activity("output", "2026-08-09T12:00:01Z")
        verifier = DeliveryVerifier(self.r, pod=POD, tenant=self.tenant)

        self.assertEqual(
            verifier._input_times("sme-2", marker_time),
            [datetime(2026, 8, 9, 12, 0, 1, tzinfo=timezone.utc)],
        )
        with patch.object(verification, "VERIFICATION_ACTIVITY_KINDS", frozenset(("input",))):
            self.assertEqual(verifier._input_times("sme-2", marker_time), [])

            self._add_marker("control", "2026-08-09T12:00:00Z")
            verifier.verify_after_seconds = 10
            out = _capture(lambda: verifier.poll({"sme-2"}, now=NOW))
        self.assertEqual(json.loads(out)["event"], "delivery_unverified")

    def test_default_verification_window_is_two_minutes(self):
        self.assertEqual(
            DeliveryVerifier(object(), pod=POD, tenant=self.tenant).verify_after_seconds, 120.0
        )

    def test_first_unverified_delivery_preserves_blocked_since_and_stream_id(self):
        self.r.set(self._key("activity.offset"), "observed")
        self.r.hset(
            self._key("blocked"),
            mapping={"since": "2026-08-09T11:00:00Z", "stream_id": "first"},
        )
        self._add_marker("second", "2026-08-09T12:00:00Z")

        _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=NOW))

        self.assertEqual(
            self.r.hgetall(self._key("blocked")),
            {b"since": b"2026-08-09T11:00:00Z", b"stream_id": b"first"},
        )

    def test_first_delivery_without_activity_history_is_dropped_unjudged(self):
        self._add_marker("first", "2026-08-09T12:00:00Z")

        out = _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=NOW))

        record = json.loads(out)
        self.assertEqual(record, {
            "ts": record["ts"],
            "module": "switch",
            "event": "delivery_unjudged",
            "writer": "switch",
            "stream_id": "first",
            "destination": "sme-2",
            "reason": "agent has no activity history; first delivery is not judged",
            "waited": 20,
        })
        self.assertEqual(self.r.xrange(self._key("pending.verify"), min="-", max="+"), [])
        self.assertEqual(self.r.hgetall(self._key("blocked")), {})

    def test_marker_younger_than_threshold_remains_pending(self):
        entry_id = self._add_marker("young", "2026-08-09T12:00:15Z")
        self._add_activity("input", "2026-08-09T12:00:16Z")

        out = _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=NOW))

        pending = self.r.xrange(self._key("pending.verify"), min="-", max="+")
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0][0], entry_id)
        self.assertEqual(out, "")

    def test_responsive_agent_never_reads_blocked(self):
        """A `blocked` entry self-heals on later activity without a new marker."""
        self.r.hset(
            self._key("blocked"),
            mapping={"since": "2026-08-09T11:00:00Z", "stream_id": "stale"},
        )
        self._add_activity("tool", "2026-08-09T11:30:00Z")

        DeliveryVerifier(self.r, pod=POD, tenant=self.tenant).poll({"sme-2"}, now=NOW)

        self.assertFalse(self.r.hgetall(self._key("blocked")))

    def test_self_heal_requires_activity_strictly_after_since_not_at_it(self):
        """Activity AT or BEFORE `blocked.since` must not clear the block."""
        self.r.hset(
            self._key("blocked"),
            mapping={"since": "2026-08-09T11:00:00Z", "stream_id": "stale"},
        )
        self._add_activity("tool", "2026-08-09T10:55:00Z")
        self._add_activity("tool", "2026-08-09T11:00:00Z")
        # Late-ingested older event whose Redis ID is newer than `since`.
        self._add_activity(
            "tool",
            "2026-08-09T10:59:59Z",
            entry_id=f"{_ms('2026-08-09T11:05:00Z')}-0",
        )

        DeliveryVerifier(self.r, pod=POD, tenant=self.tenant).poll({"sme-2"}, now=NOW)

        self.assertTrue(self.r.hgetall(self._key("blocked")))

    def test_mark_delivery_pending_round_trips_into_verifier(self):
        """Direct producer -> consumer proof: mark_delivery_pending -> DeliveryVerifier."""
        self.r.set(self._key("launch"), "claude")
        self.r.hset(self._key("blocked"), mapping={"since": "old", "stream_id": "old"})
        mark_delivery_pending(self.r, POD, self.tenant, "sme-2", "real-marker")

        pending = self.r.xrange(self._key("pending.verify"), min="-", max="+")
        self.assertEqual(len(pending), 1)
        marker_ts = pending[0][1][b"ts"].decode()
        later = datetime.fromisoformat(marker_ts.replace("Z", "+00:00")) + timedelta(seconds=2)
        later_iso = later.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self._add_activity("output", later_iso)

        out = _capture(lambda: DeliveryVerifier(
            self.r, pod=POD, tenant=self.tenant, verify_after_seconds=10
        ).poll({"sme-2"}, now=later + timedelta(seconds=30)))

        self.assertEqual(out, "")
        self.assertEqual(self.r.xrange(self._key("pending.verify"), min="-", max="+"), [])
        self.assertFalse(self.r.hgetall(self._key("blocked")))

    def test_pending_verify_key_follows_the_dotted_resource_convention(self):
        """Resources compose with a dot, like tasks.todo and activity.offset."""
        self.assertEqual(
            prefix(POD, "hq", "sme-2", "pending.verify"),
            "pod:acme:tenant:hq:agent:sme-2:pending.verify",
        )


if __name__ == "__main__":
    unittest.main()
