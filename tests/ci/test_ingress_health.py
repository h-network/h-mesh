import json
import os
import sys
import unittest
import uuid
from pathlib import Path
from unittest.mock import MagicMock, patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import build, encode
from core.ingress_health import IngressStallMonitor
from core.keys import delivery_lock_key, ingress_stalled_key, prefix
from core.service import Switch


POD = "mesh"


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


def frame(tenant: str, text="hello", destination="bob"):
    envelope = build("Message", "alice", destination, {"text": text}, pod=POD, tenant=tenant)
    return envelope["stream_id"], encode(envelope).encode()


class IngressStallMonitorTests(unittest.TestCase):
    def setUp(self):
        self.r = _real_redis()
        self.tenant = f"office-{uuid.uuid4().hex[:8]}"
        self.now = 1000.0
        self.monitor = IngressStallMonitor(
            self.r, pod=POD, tenant=self.tenant, stall_seconds=60, clock=lambda: self.now
        )
        self.ingress = prefix(POD, self.tenant, "bob", "ingress")
        self.key = ingress_stalled_key(POD, self.tenant)
        self.members = {"alice": "tmux", "bob": "tmux"}
        patcher = patch("core.ingress_health._log_record")
        self.log = patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        keys = list(self.r.scan_iter(f"pod:{POD}:tenant:{self.tenant}:*"))
        if keys:
            self.r.delete(*keys)
        self.r.close()

    def _stalled(self) -> dict[str, str]:
        return {k.decode(): v.decode() for k, v in self.r.hgetall(self.key).items()}

    def events(self):
        return [call.args[1] for call in self.log.call_args_list]

    def tick(self, seconds):
        self.now += seconds
        self.monitor.poll(self.members)

    def test_unchanged_head_below_threshold_is_not_a_stall(self):
        self.r.rpush(self.ingress, frame(self.tenant)[1])
        self.tick(0)
        self.tick(59)
        self.assertEqual(self._stalled(), {})
        self.assertEqual(self.events(), [])

    def test_unchanged_head_past_threshold_is_flagged_once_with_evidence(self):
        stream_id, raw = frame(self.tenant)
        self.r.rpush(self.ingress, raw, frame(self.tenant, "second")[1])
        self.tick(0)
        self.tick(61)
        self.tick(30)  # still stalled: updated in place, not announced again

        record = json.loads(self._stalled()["bob"])
        self.assertEqual(record["head_stream_id"], stream_id)
        self.assertEqual(record["depth"], 2)
        self.assertEqual(record["lease"], "absent")
        self.assertEqual(record["port_type"], "tmux")
        self.assertTrue(record["since"].endswith("Z"))
        self.assertEqual(self.events(), ["ingress_stalled"])
        kwargs = self.log.call_args.kwargs
        self.assertEqual(kwargs["destination"], "bob")
        self.assertEqual(kwargs["stream_id"], stream_id)
        self.assertEqual(kwargs["count"], 2)
        self.assertIn("lease absent", kwargs["reason"])

    def test_held_lease_is_reported_as_a_hung_consumer(self):
        self.r.rpush(self.ingress, frame(self.tenant)[1])
        self.r.set(delivery_lock_key(POD, self.tenant, "bob"), b"token")
        self.tick(0)
        self.tick(61)
        self.assertEqual(json.loads(self._stalled()["bob"])["lease"], "held")
        self.assertIn("lease held", self.log.call_args.kwargs["reason"])

    def test_since_is_kept_across_polls(self):
        self.r.rpush(self.ingress, frame(self.tenant)[1])
        self.tick(0)
        self.tick(61)
        first = json.loads(self._stalled()["bob"])["since"]
        self.tick(5)
        self.assertEqual(json.loads(self._stalled()["bob"])["since"], first)

    def test_progress_resets_the_clock_and_clears_a_flag(self):
        self.r.rpush(self.ingress, frame(self.tenant, "one")[1], frame(self.tenant, "two")[1])
        self.tick(0)
        self.tick(61)
        self.assertIn("bob", self._stalled())

        self.r.lpop(self.ingress)  # the consumer took the head
        self.tick(1)
        self.assertNotIn("bob", self._stalled())
        self.assertEqual(self.events(), ["ingress_stalled", "ingress_recovered"])

        self.tick(59)  # new head, clock restarted: not yet a stall
        self.assertNotIn("bob", self._stalled())

    def test_drained_queue_clears_the_flag(self):
        self.r.rpush(self.ingress, frame(self.tenant)[1])
        self.tick(0)
        self.tick(61)
        self.r.delete(self.ingress)
        self.tick(1)
        self.assertEqual(self._stalled(), {})
        self.assertEqual(self.events(), ["ingress_stalled", "ingress_recovered"])

    def test_paused_agent_is_never_flagged(self):
        self.r.rpush(self.ingress, frame(self.tenant)[1])
        self.r.set(prefix(POD, self.tenant, "bob", "paused"), b"1")
        self.tick(0)
        self.tick(600)
        self.assertEqual(self._stalled(), {})

    def test_retired_agent_entry_is_removed(self):
        self.r.rpush(self.ingress, frame(self.tenant)[1])
        self.tick(0)
        self.tick(61)
        del self.members["bob"]
        self.tick(1)
        self.assertEqual(self._stalled(), {})
        self.assertEqual(self.events(), ["ingress_stalled", "ingress_recovered"])

    def test_detection_reads_only_the_header_never_the_body(self):
        stream_id, raw = frame(self.tenant)
        corrupt = raw[:256] + b"{this is not json and must never be parsed"
        self.r.rpush(self.ingress, corrupt)
        with patch("core.ingress_health.json.loads", wraps=json.loads) as loads:
            self.tick(0)
            self.tick(61)
        self.assertEqual(json.loads(self._stalled()["bob"])["head_stream_id"], stream_id)
        for call in loads.call_args_list:
            self.assertNotIn("must never be parsed", str(call.args[0]))

    def test_malformed_head_without_a_header_still_stalls(self):
        self.r.rpush(self.ingress, b"garbage")
        self.tick(0)
        self.tick(61)
        record = json.loads(self._stalled()["bob"])
        self.assertIsNone(record["head_stream_id"])

    def test_logging_failure_does_not_undo_the_flag(self):
        self.log.side_effect = RuntimeError("stdout closed")
        self.r.rpush(self.ingress, frame(self.tenant)[1])
        self.tick(0)
        self.tick(61)
        self.assertIn("bob", self._stalled())

    def test_nonpositive_threshold_is_rejected(self):
        with self.assertRaises(ValueError):
            IngressStallMonitor(self.r, pod=POD, tenant=self.tenant, stall_seconds=0)


class SwitchStallWiringTests(unittest.TestCase):
    def _run_once(self, monitor):
        r = MagicMock()
        r.hgetall.return_value = {}
        switch = Switch(r, pod=POD, tenant="office", poll_seconds=1)
        switch._reconcile_ingress = MagicMock()
        switch.step = MagicMock(side_effect=KeyboardInterrupt)
        with (
            patch("core.service.member_types", return_value={"bob": "tmux"}),
            patch("core.service._emit_observation") as emit,
            self.assertRaises(KeyboardInterrupt),
        ):
            switch.run(stall_monitor=monitor)
        return emit

    def test_maintenance_pass_polls_the_monitor_with_the_registry_snapshot(self):
        monitor = MagicMock()
        self._run_once(monitor)
        monitor.poll.assert_called_once_with({"bob": "tmux"})

    def test_a_failing_monitor_is_reported_and_does_not_stop_the_loop(self):
        monitor = MagicMock()
        monitor.poll.side_effect = redis.exceptions.ConnectionError("down")
        emit = self._run_once(monitor)
        reasons = [c.kwargs.get("reason", "") for c in emit.call_args_list]
        self.assertTrue(any("ingress stall pass failed: ConnectionError" in x for x in reasons))


if __name__ == "__main__":
    unittest.main()
