"""Tests for low-volume transition-only ``event: presence`` publication onto the office events stream."""

from __future__ import annotations

import json
import sys
import unittest
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib.presence_events import (
    PRESENCE_EVENTS_MAXLEN,
    publish_presence_transition,
)
from modules.headless import port as headless_port
from modules.openshell import port as openshell_port
from modules.watchdog.presence import PresenceSampler


POD = "acme"
TENANT = "hq"
T0 = datetime(2026, 8, 9, 12, 0, 0, tzinfo=timezone.utc)


class FakeRedis:
    """Minimal in-memory Redis double supporting presence hashes and streams."""

    def __init__(self, *, fail_xadd: bool = False, fail_hset: bool = False, fail_hget: bool = False):
        self.values: dict[str, object] = {}
        self.hashes: dict[str, dict[object, object]] = defaultdict(dict)
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = defaultdict(list)
        self.xadd_calls: list[tuple[str, dict[str, str], int | None, bool]] = []
        self.fail_xadd = fail_xadd
        self.fail_hset = fail_hset
        self.fail_hget = fail_hget

    def get(self, key: str):
        return self.values.get(key)

    def hget(self, key: str, field: str):
        if self.fail_hget:
            raise RuntimeError("hget down")
        bucket = self.hashes.get(key, {})
        if field in bucket:
            return bucket[field]
        return bucket.get(field.encode())

    def hgetall(self, key: str):
        return dict(self.hashes.get(key, {}))

    def hset(self, key: str, field=None, value=None, mapping=None):
        if self.fail_hset:
            raise RuntimeError("hset down")
        if mapping is not None:
            self.hashes[key].update(mapping)
            return len(mapping)
        self.hashes[key][field] = value
        return 1

    def xadd(self, key: str, fields: dict[str, str], maxlen=None, approximate=True):
        if self.fail_xadd:
            raise RuntimeError("xadd down")
        entry_id = f"{len(self.streams[key]) + 1}-0"
        self.streams[key].append((entry_id, dict(fields)))
        self.xadd_calls.append((key, dict(fields), maxlen, approximate))
        return entry_id

    def xrevrange(self, key: str, max="+", min="-", count=None):
        entries = list(reversed(self.streams.get(key, [])))
        if count is not None:
            return entries[:count]
        return entries


def _activity(agent: str, timestamp: str, entry_id: str):
    event = json.dumps({"v": 1, "agent": agent, "ts": timestamp, "kind": "tool", "tool": "Read"})
    return entry_id, {"event": event}


def _office_events(r: FakeRedis) -> list[dict]:
    key = prefix(POD, TENANT, resource="events")
    return [json.loads(fields["data"]) for _id, fields in r.streams.get(key, [])]


class PresenceEventsTests(unittest.TestCase):
    def test_publish_presence_transition_schema_maxlen_and_steady_state(self):
        self.assertEqual(PRESENCE_EVENTS_MAXLEN, 1000)
        r = FakeRedis()

        # Initial observation emits one record onto the office events stream only
        emitted = publish_presence_transition(
            r,
            pod=POD,
            tenant=TENANT,
            agent="alice",
            state="idle",
            previous_state=None,
            since="2026-08-09T12:00:00.000Z",
            last_activity="",
            ts="2026-08-09T12:00:00.000Z",
        )
        self.assertTrue(emitted)
        self.assertEqual(list(r.streams.keys()), [prefix(POD, TENANT, resource="events")])
        self.assertEqual(len(r.xadd_calls), 1)
        key, _fields, maxlen, approximate = r.xadd_calls[0]
        self.assertEqual(key, prefix(POD, TENANT, resource="events"))
        self.assertEqual(maxlen, PRESENCE_EVENTS_MAXLEN)
        self.assertTrue(approximate)
        self.assertEqual(
            _office_events(r),
            [
                {
                    "event": "presence",
                    "agent": "alice",
                    "state": "idle",
                    "previous_state": None,
                    "since": "2026-08-09T12:00:00.000Z",
                    "last_activity": "",
                    "ts": "2026-08-09T12:00:00.000Z",
                }
            ],
        )

        # Steady-state (both str and bytes) is skipped with zero writes
        self.assertFalse(
            publish_presence_transition(
                r,
                pod=POD,
                tenant=TENANT,
                agent="alice",
                state="idle",
                previous_state="idle",
                since="2026-08-09T12:00:00.000Z",
                last_activity="",
                ts="2026-08-09T12:00:05.000Z",
            )
        )
        self.assertFalse(
            publish_presence_transition(
                r,
                pod=POD,
                tenant=TENANT,
                agent="alice",
                state="idle",
                previous_state=b"idle",
                since="2026-08-09T12:00:00.000Z",
                last_activity="",
                ts="2026-08-09T12:00:10.000Z",
            )
        )
        self.assertEqual(len(r.xadd_calls), 1)

        # Invalid UTF-8 previous_state degrades cleanly to None and publishes
        self.assertTrue(
            publish_presence_transition(
                r,
                pod=POD,
                tenant=TENANT,
                agent="alice",
                state="working",
                previous_state=b"\xff",
                since="2026-08-09T12:00:15.000Z",
                last_activity="2026-08-09T12:00:15.000Z",
                ts="2026-08-09T12:00:15.000Z",
            )
        )
        self.assertIsNone(_office_events(r)[-1]["previous_state"])

        # Advisory: xadd failure returns False and never raises
        broken = FakeRedis(fail_xadd=True)
        self.assertFalse(
            publish_presence_transition(
                broken,
                pod=POD,
                tenant=TENANT,
                agent="alice",
                state="working",
                previous_state="idle",
                since="2026-08-09T12:00:20.000Z",
                last_activity="2026-08-09T12:00:20.000Z",
                ts="2026-08-09T12:00:20.000Z",
            )
        )

    def test_presence_sampler_emits_only_on_initial_and_transitions(self):
        r = FakeRedis()
        r.values[prefix(POD, TENANT, "alice", "launch")] = "claude"
        act_key = prefix(POD, TENANT, "alice", "activity")
        sampler = PresenceSampler(r, pod=POD, tenant=TENANT, working_seconds=30)

        # Initial observation: idle (previous_state=None)
        sampler.poll({"alice"}, now=T0)
        events = _office_events(r)
        self.assertEqual(
            events,
            [
                {
                    "event": "presence",
                    "agent": "alice",
                    "state": "idle",
                    "previous_state": None,
                    "since": "2026-08-09T12:00:00.000Z",
                    "last_activity": "",
                    "ts": "2026-08-09T12:00:00.000Z",
                }
            ],
        )

        # Repeated steady-state polls emit ZERO new events
        sampler.poll({"alice"}, now=T0 + timedelta(seconds=5))
        sampler.poll({"alice"}, now=T0 + timedelta(seconds=10))
        self.assertEqual(len(_office_events(r)), 1)

        # Transition idle -> working
        r.streams[act_key] = [_activity("alice", "2026-08-09T12:00:15Z", "1-0")]
        t_work = T0 + timedelta(seconds=20)
        sampler.poll({"alice"}, now=t_work)
        self.assertEqual(len(_office_events(r)), 2)
        self.assertEqual(
            _office_events(r)[1],
            {
                "event": "presence",
                "agent": "alice",
                "state": "working",
                "previous_state": "idle",
                "since": "2026-08-09T12:00:15.000Z",
                "last_activity": "2026-08-09T12:00:15.000Z",
                "ts": "2026-08-09T12:00:20.000Z",
            },
        )

        # Steady-state working with newer activity still emits ZERO new events
        r.streams[act_key].append(_activity("alice", "2026-08-09T12:00:25Z", "2-0"))
        sampler.poll({"alice"}, now=T0 + timedelta(seconds=30))
        self.assertEqual(len(_office_events(r)), 2)

        # Transition working -> idle after working_seconds elapses
        t_idle = T0 + timedelta(seconds=70)
        sampler.poll({"alice"}, now=t_idle)
        self.assertEqual(len(_office_events(r)), 3)
        self.assertEqual(
            _office_events(r)[2],
            {
                "event": "presence",
                "agent": "alice",
                "state": "idle",
                "previous_state": "working",
                "since": "2026-08-09T12:00:55.000Z",
                "last_activity": "2026-08-09T12:00:25.000Z",
                "ts": "2026-08-09T12:01:10.000Z",
            },
        )

        # Repeated idle poll emits ZERO new events; never wrote to any per-agent stream other than activity fixture
        sampler.poll({"alice"}, now=T0 + timedelta(seconds=80))
        self.assertEqual(len(_office_events(r)), 3)
        self.assertEqual(
            set(r.streams.keys()),
            {act_key, prefix(POD, TENANT, resource="events")},
        )

    def test_presence_sampler_poll_survives_xadd_failure_and_corrupt_state(self):
        r = FakeRedis(fail_xadd=True)
        r.values[prefix(POD, TENANT, "alice", "launch")] = "claude"
        r.values[prefix(POD, TENANT, "bob", "launch")] = "codex"
        r.hashes[prefix(POD, TENANT, "alice", "presence")] = {b"state": b"\xff"}

        sampler = PresenceSampler(r, pod=POD, tenant=TENANT, working_seconds=30)
        sampler.poll({"alice", "bob"}, now=T0)

        self.assertEqual(r.hashes[prefix(POD, TENANT, "alice", "presence")]["state"], "idle")
        self.assertEqual(r.hashes[prefix(POD, TENANT, "bob", "presence")]["state"], "idle")

    def test_headless_set_presence_emits_transitions_only_and_is_advisory(self):
        r = FakeRedis()
        events_key = prefix(POD, TENANT, resource="events")
        presence_key = prefix(POD, TENANT, agent="bob", resource="presence")

        # Initial working -> 1 event (previous_state=None)
        headless_port._set_presence(r, POD, TENANT, "bob", "working")
        events = _office_events(r)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["event"], "presence")
        self.assertEqual(events[0]["agent"], "bob")
        self.assertEqual(events[0]["state"], "working")
        self.assertIsNone(events[0]["previous_state"])
        self.assertEqual(events[0]["since"], r.hashes[presence_key]["since"])
        self.assertEqual(events[0]["last_activity"], r.hashes[presence_key]["last_activity"])
        self.assertEqual(events[0]["ts"], r.hashes[presence_key]["since"])

        # Repeated working -> 0 new events
        headless_port._set_presence(r, POD, TENANT, "bob", "working")
        self.assertEqual(len(_office_events(r)), 1)

        # Transition working -> idle -> 1 new event
        headless_port._set_presence(r, POD, TENANT, "bob", "idle")
        events = _office_events(r)
        self.assertEqual(len(events), 2)
        self.assertEqual((events[1]["state"], events[1]["previous_state"]), ("idle", "working"))

        # Repeated idle -> 0 new events, and only office events stream was touched
        headless_port._set_presence(r, POD, TENANT, "bob", "idle")
        self.assertEqual(len(_office_events(r)), 2)
        self.assertEqual(list(r.streams.keys()), [events_key])

        # Corrupt stored state heals cleanly and emits previous_state=None
        r.hashes[presence_key] = {b"state": b"\xff"}
        headless_port._set_presence(r, POD, TENANT, "bob", "working")
        self.assertEqual(len(_office_events(r)), 3)
        self.assertIsNone(_office_events(r)[2]["previous_state"])

        # xadd failure is advisory (presence hash still updated, no exception)
        r_xadd_fail = FakeRedis(fail_xadd=True)
        headless_port._set_presence(r_xadd_fail, POD, TENANT, "bob", "working")
        self.assertEqual(r_xadd_fail.hashes[presence_key]["state"], "working")

        # hset failure is advisory AND emits zero bogus presence events
        r_hset_fail = FakeRedis(fail_hset=True)
        headless_port._set_presence(r_hset_fail, POD, TENANT, "bob", "working")
        self.assertEqual(_office_events(r_hset_fail), [])

        # Transient read-only HGET failure during working -> idle STILL persists "idle"
        # in the presence hash and suppresses spurious events
        r_hget_fail = FakeRedis(fail_hget=True)
        r_hget_fail.hashes[presence_key] = {"state": "working"}
        headless_port._set_presence(r_hget_fail, POD, TENANT, "bob", "idle")
        self.assertEqual(r_hget_fail.hashes[presence_key]["state"], "idle")
        self.assertEqual(_office_events(r_hget_fail), [])

    def test_openshell_set_presence_emits_transitions_only_and_is_advisory(self):
        r = FakeRedis()
        events_key = prefix(POD, TENANT, resource="events")
        presence_key = prefix(POD, TENANT, agent="carol", resource="presence")

        # Initial working -> 1 event (previous_state=None)
        openshell_port._set_presence(r, POD, TENANT, "carol", "working")
        events = _office_events(r)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["event"], "presence")
        self.assertEqual(events[0]["agent"], "carol")
        self.assertEqual(events[0]["state"], "working")
        self.assertIsNone(events[0]["previous_state"])
        self.assertEqual(events[0]["since"], r.hashes[presence_key]["since"])
        self.assertEqual(events[0]["last_activity"], r.hashes[presence_key]["last_activity"])
        self.assertEqual(events[0]["ts"], r.hashes[presence_key]["since"])

        # Repeated working -> 0 new events
        openshell_port._set_presence(r, POD, TENANT, "carol", "working")
        self.assertEqual(len(_office_events(r)), 1)

        # Transition working -> idle -> 1 new event
        openshell_port._set_presence(r, POD, TENANT, "carol", "idle")
        events = _office_events(r)
        self.assertEqual(len(events), 2)
        self.assertEqual((events[1]["state"], events[1]["previous_state"]), ("idle", "working"))

        # Repeated idle -> 0 new events, and only office events stream was touched
        openshell_port._set_presence(r, POD, TENANT, "carol", "idle")
        self.assertEqual(len(_office_events(r)), 2)
        self.assertEqual(list(r.streams.keys()), [events_key])

        # Corrupt stored state heals cleanly and emits previous_state=None
        r.hashes[presence_key] = {b"state": b"\xff"}
        openshell_port._set_presence(r, POD, TENANT, "carol", "working")
        self.assertEqual(len(_office_events(r)), 3)
        self.assertIsNone(_office_events(r)[2]["previous_state"])

        # xadd failure is advisory (presence hash still updated, no exception)
        r_xadd_fail = FakeRedis(fail_xadd=True)
        openshell_port._set_presence(r_xadd_fail, POD, TENANT, "carol", "working")
        self.assertEqual(r_xadd_fail.hashes[presence_key]["state"], "working")

        # hset failure is advisory AND emits zero bogus presence events
        r_hset_fail = FakeRedis(fail_hset=True)
        openshell_port._set_presence(r_hset_fail, POD, TENANT, "carol", "working")
        self.assertEqual(_office_events(r_hset_fail), [])

        # Transient read-only HGET failure during working -> idle STILL persists "idle"
        # in the presence hash and suppresses spurious events
        r_hget_fail = FakeRedis(fail_hget=True)
        r_hget_fail.hashes[presence_key] = {"state": "working"}
        openshell_port._set_presence(r_hget_fail, POD, TENANT, "carol", "idle")
        self.assertEqual(r_hget_fail.hashes[presence_key]["state"], "idle")
        self.assertEqual(_office_events(r_hget_fail), [])


if __name__ == "__main__":
    unittest.main()
