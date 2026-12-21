import json
import os
import sys
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from modules.watchdog.presence import PresenceSampler


POD = "acme"
NOW = datetime(2026, 8, 9, 12, 1, 0, tzinfo=timezone.utc)


def _real_redis() -> redis.Redis:
    url = os.environ.get("REDIS_URL")
    if not url:
        raise unittest.SkipTest("REDIS_URL not set")
    client = redis.Redis.from_url(url, decode_responses=True)
    try:
        client.ping()
    except redis.RedisError as exc:
        raise unittest.SkipTest(f"Redis not reachable: {exc}") from exc
    return client


class PresenceSamplerTests(unittest.TestCase):
    def setUp(self):
        self.r = _real_redis()
        self.tenant = f"hq-{uuid.uuid4().hex[:8]}"

    def tearDown(self):
        keys = list(self.r.scan_iter(f"pod:{POD}:tenant:{self.tenant}:*"))
        if keys:
            self.r.delete(*keys)
        self.r.close()

    def _add_activity(self, agent: str, timestamp: str, entry_id: str | None = None) -> None:
        event = json.dumps({"v": 1, "agent": agent, "ts": timestamp, "kind": "tool", "tool": "Read"})
        kwargs = {"id": entry_id} if entry_id else {}
        self.r.xadd(prefix(POD, self.tenant, agent, "activity"), {"event": event}, **kwargs)

    def _presence(self, agent: str) -> dict[str, str]:
        return self.r.hgetall(prefix(POD, self.tenant, agent, "presence"))

    def test_presence_samples_working_idle_and_unknown(self):
        self.r.set(prefix(POD, self.tenant, "working", "launch"), "claude")
        self.r.set(prefix(POD, self.tenant, "idle", "launch"), "codex")
        self._add_activity("working", "2026-08-09T12:00:50Z", "1-0")
        self._add_activity("idle", "2026-08-09T11:59:00Z", "1-0")

        PresenceSampler(self.r, pod=POD, tenant=self.tenant, working_seconds=30).poll(
            {"working", "idle", "unknown"}, now=NOW
        )

        self.assertEqual(self._presence("working"), {
            "state": "working",
            "since": "2026-08-09T12:00:50.000Z",
            "last_activity": "2026-08-09T12:00:50.000Z",
        })
        self.assertEqual(self._presence("idle"), {
            "state": "idle",
            "since": "2026-08-09T11:59:30.000Z",
            "last_activity": "2026-08-09T11:59:00.000Z",
        })
        self.assertEqual(self._presence("unknown"), {
            "state": "unknown",
            "since": "2026-08-09T12:01:00.000Z",
            "last_activity": "",
        })

    def test_presence_since_changes_only_on_state_transition(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "launch"), "claude")
        self._add_activity("sme-2", "2026-08-09T12:00:50Z", "1-0")
        sampler = PresenceSampler(self.r, pod=POD, tenant=self.tenant, working_seconds=30)
        sampler.poll({"sme-2"}, now=NOW)

        self._add_activity("sme-2", "2026-08-09T12:01:05Z", "2-0")
        sampler.poll({"sme-2"}, now=datetime(2026, 8, 9, 12, 1, 10, tzinfo=timezone.utc))

        self.assertEqual(self._presence("sme-2")["since"], "2026-08-09T12:00:50.000Z")
        self.assertEqual(self._presence("sme-2")["last_activity"], "2026-08-09T12:01:05.000Z")

    def test_malformed_latest_activity_falls_back_to_last_valid_event(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "launch"), "claude")
        key = prefix(POD, self.tenant, "sme-2", "activity")
        self._add_activity("sme-2", "2026-08-09T12:00:50Z", "1-0")
        self.r.xadd(key, {"event": "not-json"}, id="2-0")

        reverse_counts = []
        real_xrevrange = self.r.xrevrange

        def spy_xrevrange(name, max="+", min="-", count=None):
            if count is not None:
                reverse_counts.append(count)
            return real_xrevrange(name, max=max, min=min, count=count)

        with patch.object(self.r, "xrevrange", side_effect=spy_xrevrange):
            PresenceSampler(self.r, pod=POD, tenant=self.tenant).poll({"sme-2"}, now=NOW)

        self.assertEqual(self._presence("sme-2")["state"], "working")
        self.assertEqual(reverse_counts, [10])

    def test_agy_reads_working_from_its_own_activity_stream(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "launch"), "agy")
        self._add_activity("sme-2", "2026-08-09T12:00:59Z", "1-0")
        PresenceSampler(self.r, pod=POD, tenant=self.tenant).poll({"sme-2"}, now=NOW)
        self.assertEqual(self._presence("sme-2")["state"], "working")
        self.assertEqual(self._presence("sme-2")["last_activity"], "2026-08-09T12:00:59.000Z")

    def test_agy_with_no_activity_yet_is_idle_not_unknown(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "launch"), "agy")
        PresenceSampler(self.r, pod=POD, tenant=self.tenant).poll({"sme-2"}, now=NOW)
        self.assertEqual(self._presence("sme-2")["state"], "idle")

    def test_a_fresh_tailable_agent_is_idle_not_unknown(self):
        self.r.set(prefix(POD, self.tenant, "fresh", "launch"), "claude")
        # 'shell' has no launch key at all
        PresenceSampler(self.r, pod=POD, tenant=self.tenant).poll({"fresh", "shell"}, now=NOW)
        self.assertEqual(self._presence("fresh")["state"], "idle")
        self.assertEqual(self._presence("shell")["state"], "unknown")


if __name__ == "__main__":
    unittest.main()
