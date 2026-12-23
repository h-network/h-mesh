"""Live tmux <-> headless port swap: SwitchPort lifecycle, hot-tail flush hooks, the receive() outcome and the
frozen `lib.port_switch` contract. Real Redis in a throwaway tenant (REDIS_URL, as the other real-Redis suites)."""

import json
import os
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
for path in (str(H_APP), str(Path(__file__).resolve().parents[1])):
    if path not in sys.path:
        sys.path.insert(0, path)

from _office_redis_helper import isolated_office_redis

from core.channels import receive
from core.dispatch import delivery_lock_key
from core.envelope import build, encode, parse
from core.keys import incarnation_key, prefix
from core.receipts import trace
from lib import port_switch
from lib.agentlifecycle.lifecycle import (
    ProvableLifecycleRejection, SwitchPortRejection, pause_agent, resume_agent, stop_agent, switch_port,
)
from lib.chat_memory import HOT_KEEP_COUNT, ChatMemory
from lib.port_switch import SwitchHooks
from modules.office import swap_hooks
from modules.office.port import _lifecycle_opener


def _envelope(pod, tenant, payload, kind="SwitchPort"):
    return parse(encode(build(kind, "api", "host", payload, pod=pod, tenant=tenant)))


class SwapCase(unittest.TestCase):
    """alice: tmux (claude) with tmux-only state; bob: headless (claude) with model/effort; shell: openshell."""

    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="swap"))
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.office.seed_registry({"api": "api", "host": "office", "alice": "tmux", "bob": "headless", "shell": "openshell"})
        self.office.set_lead("alice")
        for agent in ("alice", "bob", "shell"):
            self.r.set(self.k(agent, "launch"), "claude")
            self.r.set(incarnation_key(self.pod, self.tenant, agent), f"inc-{agent}")
            self.r.rpush(self.k(agent, "tasks.todo"), json.dumps({"id": "t" * 32, "title": f"{agent} ticket"}))
        for resource in ("context", "tmux.fresh-session", "tmux.rolled-session"):
            self.r.set(self.k("alice", resource), "sess-1")
        self.r.set(self.k("bob", "model"), "old-model")
        self.r.set(self.k("bob", "effort"), "high")
        self.calls = []

    def k(self, agent, resource):
        return prefix(self.pod, self.tenant, agent=agent, resource=resource)

    def registry(self, agent):
        value = self.r.hget(prefix(self.pod, self.tenant, resource="registry"), agent)
        return value.decode() if value else None

    def text(self, agent, resource):
        value = self.r.get(self.k(agent, resource))
        return value.decode() if value is not None else None

    def snapshot(self, agent, label):
        """What an observer would see at this moment of the swap."""
        self.calls.append((label, {
            "type": self.registry(agent),
            "paused": self.r.exists(self.k(agent, "paused")) == 1,
            "locked": self.r.exists(delivery_lock_key(self.pod, self.tenant, agent)) == 1,
            "marker": port_switch.read_marker(self.r, self.pod, self.tenant, agent),
        }))

    def hooks(self, agent, **overrides):
        def recorder(label, result=None):
            def hook(name, *args):
                self.snapshot(name, label)
                return result
            return hook

        base = dict(
            flush_tmux=recorder("flush_tmux"), flush_headless=recorder("flush_headless"),
            kill_window=recorder("kill_window"), await_window=recorder("await_window", True),
            hand_off=recorder("hand_off"), kick_agent=recorder("kick"),
        )
        base.update(overrides)
        return SwitchHooks(**base)

    def swap(self, agent, port_type, hooks=None, **extra):
        payload = {"agent": agent, "port_type": port_type, **extra}
        envelope = _envelope(self.pod, self.tenant, payload)
        self.envelope = envelope
        return switch_port(
            self.r, pod=self.pod, tenant=self.tenant, envelope=envelope,
            hooks=hooks or self.hooks(agent), drain_timeout=2, window_timeout=1,
        )

    def labels(self):
        return [label for label, _ in self.calls]

    def frames(self):
        raw = self.r.xrange(prefix(self.pod, self.tenant, resource="events"))
        return [json.loads(fields[b"data"]) for _, fields in raw]

    def outcome(self):
        return port_switch.read_outcome(self.r, self.pod, self.tenant, self.envelope["stream_id"])

    def assert_untouched(self, agent, port_type, **keys):
        self.assertEqual(self.registry(agent), port_type)
        self.assertIsNone(port_switch.read_marker(self.r, self.pod, self.tenant, agent))
        self.assertFalse(self.r.exists(self.k(agent, "switching")))
        for resource, value in keys.items():
            self.assertEqual(self.text(agent, resource.replace("_", "-")), value, resource)


class TmuxToHeadlessTests(SwapCase):
    def test_flips_the_registry_and_only_the_tmux_state_and_keeps_everything_else(self):
        self.r.set(self.k("alice", "model"), "stale")  # a leftover from before: cleared, not kept
        self.swap("alice", "headless", model="opus", effort="medium")
        self.assertEqual(self.registry("alice"), "headless")
        self.assertEqual((self.text("alice", "model"), self.text("alice", "effort")), ("opus", "medium"))
        for resource in ("context", "tmux.fresh-session", "tmux.rolled-session"):
            self.assertFalse(self.r.exists(self.k("alice", resource)), resource)
        # zero flicker: incarnation, board, workspace config and lead are never rewritten
        self.assertEqual(self.text("alice", "launch"), "claude")
        self.assertEqual(self.r.get(incarnation_key(self.pod, self.tenant, "alice")), b"inc-alice")
        self.assertEqual(self.r.llen(self.k("alice", "tasks.todo")), 1)
        self.assertEqual(self.r.get(prefix(self.pod, self.tenant, resource="lead")), b"alice")
        self.assert_untouched("alice", "headless")
        self.assertFalse(self.r.exists(self.k("alice", "paused")))
        self.assertEqual(self.outcome(), {"state": "delivered", "reason": None})

    def test_omitted_model_and_effort_clear_the_old_ones_instead_of_keeping_them(self):
        self.r.set(self.k("alice", "model"), "stale")
        self.r.set(self.k("alice", "effort"), "low")
        self.swap("alice", "headless")
        self.assertIsNone(self.text("alice", "model"))
        self.assertIsNone(self.text("alice", "effort"))

    def test_the_flush_runs_paused_under_the_delivery_lock_before_the_flip_and_the_window_dies_after_it(self):
        self.swap("alice", "headless")
        self.assertEqual(self.labels(), ["flush_tmux", "kill_window"])
        flush, kill = (state for _, state in self.calls)
        self.assertEqual((flush["type"], flush["paused"], flush["locked"]), ("tmux", True, True))
        self.assertEqual(flush["marker"]["to"], "headless")
        # killed only once the registry no longer lists a tmux row, or the reconciler would respawn it
        self.assertEqual((kill["type"], kill["paused"], kill["locked"]), ("headless", True, True))

    def test_a_pane_that_cannot_be_flushed_or_killed_does_not_fail_the_committed_swap(self):
        def boom(agent, *args):
            raise RuntimeError("tmux is gone")

        with patch("lib.agentlifecycle.lifecycle._lifecycle_log") as log:
            self.swap("alice", "headless", hooks=self.hooks("alice", flush_tmux=boom, kill_window=boom))
        self.assertEqual(self.registry("alice"), "headless")
        self.assertEqual(self.outcome(), {"state": "delivered", "reason": None})
        steps = [c.kwargs["reason"] for c in log.call_args_list if c.args and c.args[0] == "switch_port_step_failed"]
        self.assertEqual(len(steps), 2, steps)

    def test_queued_messages_are_kicked_once_each_after_the_swap_and_none_while_it_runs(self):
        for n in range(3):
            self.r.rpush(self.k("alice", "ingress"), f"m{n}")
        self.swap("alice", "headless")
        kicks = [state for label, state in self.calls if label == "kick"]
        self.assertEqual(len(kicks), 3)
        self.assertTrue(all(not k["paused"] and k["marker"] is not None for k in kicks))

    def test_an_agent_that_was_already_paused_stays_paused_and_is_not_kicked(self):
        self.r.set(self.k("alice", "paused"), 1)
        self.r.rpush(self.k("alice", "ingress"), "queued")
        self.swap("alice", "headless")
        self.assertTrue(self.r.exists(self.k("alice", "paused")))
        self.assertNotIn("kick", self.labels())
        self.assertEqual(self.registry("alice"), "headless")

    def test_the_lead_stays_the_lead_of_a_swapped_agent(self):
        self.swap("alice", "headless")
        self.assertEqual(self.r.get(prefix(self.pod, self.tenant, resource="lead")), b"alice")


class HeadlessToTmuxTests(SwapCase):
    def test_flips_the_registry_clears_the_headless_settings_and_keeps_the_rest(self):
        self.swap("bob", "tmux")
        self.assertEqual(self.registry("bob"), "tmux")
        self.assertIsNone(self.text("bob", "model"))
        self.assertIsNone(self.text("bob", "effort"))
        self.assertEqual(self.text("bob", "resume"), "0")  # a fresh session: the handoff message carries the context
        self.assertEqual(self.text("bob", "launch"), "claude")
        self.assertEqual(self.r.get(incarnation_key(self.pod, self.tenant, "bob")), b"inc-bob")
        self.assertEqual(self.r.llen(self.k("bob", "tasks.todo")), 1)
        self.assert_untouched("bob", "tmux")
        self.assertEqual(self.outcome(), {"state": "delivered", "reason": None})

    def test_order_is_flush_then_flip_then_window_then_handoff_then_kicks(self):
        self.r.rpush(self.k("bob", "ingress"), "queued")
        self.swap("bob", "tmux")
        self.assertEqual(self.labels(), ["flush_headless", "await_window", "hand_off", "kick"])
        states = dict(self.calls)
        self.assertEqual(states["flush_headless"]["type"], "headless")
        self.assertEqual(states["await_window"]["type"], "tmux")
        self.assertEqual(states["hand_off"]["type"], "tmux")
        self.assertFalse(states["kick"]["paused"])

    def test_without_a_window_there_is_no_handoff_and_no_kick_but_the_swap_still_completes(self):
        self.r.rpush(self.k("bob", "ingress"), "queued")
        self.swap("bob", "tmux", hooks=self.hooks("bob", await_window=lambda agent, timeout: False))
        self.assertEqual(self.labels(), ["flush_headless"])
        self.assertEqual(self.registry("bob"), "tmux")
        self.assertEqual(self.outcome(), {"state": "delivered", "reason": None})
        self.assertFalse(self.r.exists(self.k("bob", "paused")))

    def test_a_custom_workspace_cannot_move_to_tmux(self):
        self.r.set(self.k("bob", "cwd"), "/srv/project")
        with self.assertRaises(SwitchPortRejection) as caught:
            self.swap("bob", "tmux")
        self.assertEqual(caught.exception.reason, "invalid_state")
        self.assertIn("cwd", caught.exception.detail)
        self.assert_untouched("bob", "headless", model="old-model", effort="high")


class RefusalTests(SwapCase):
    def refused(self, agent, port_type, reason="invalid_state", **extra):
        with self.assertRaises(SwitchPortRejection) as caught:
            self.swap(agent, port_type, **extra)
        self.assertEqual(caught.exception.reason, reason)
        self.assertEqual(self.outcome(), {"state": "failed", "reason": reason})
        self.assertEqual(self.calls, [])
        self.assertEqual(self.frames(), [])  # nothing was announced: the swap never started
        return caught.exception

    def test_unknown_openshell_fixed_and_same_port_are_invalid_state_and_change_nothing(self):
        self.refused("ghost", "headless")
        self.refused("shell", "tmux")
        self.refused("api", "tmux")
        self.refused("host", "headless")
        self.refused("alice", "tmux")
        self.refused("bob", "headless")
        self.assert_untouched("alice", "tmux", context="sess-1")
        self.assert_untouched("bob", "headless", model="old-model")

    def test_a_headless_swap_needs_a_cli_that_can_run_headless(self):
        self.r.set(self.k("alice", "launch"), "bash")
        self.refused("alice", "headless")
        self.r.delete(self.k("alice", "launch"))
        self.refused("alice", "headless")

    def test_model_and_effort_only_apply_to_headless(self):
        self.refused("bob", "tmux", model="opus")
        self.refused("bob", "tmux", effort="low")
        self.refused("alice", "headless", effort="extreme")
        self.refused("alice", "headless", model="")
        self.refused("alice", "headless", model="two\nlines")

    def test_a_malformed_payload_is_invalid_state(self):
        for payload in ({"agent": "alice"}, {"agent": "alice", "port_type": "openshell"}, {"agent": 5, "port_type": "headless"},
                        {"agent": "alice", "port_type": "headless", "cwd": "/x"}, {"port_type": "headless"}):
            with self.subTest(payload=payload):
                envelope = _envelope(self.pod, self.tenant, payload)
                with self.assertRaises(SwitchPortRejection) as caught:
                    switch_port(self.r, pod=self.pod, tenant=self.tenant, envelope=envelope, hooks=self.hooks("alice"))
                self.assertEqual(caught.exception.reason, "invalid_state")
        self.assert_untouched("alice", "tmux", context="sess-1")

    def test_a_second_swap_while_one_is_in_flight_is_refused_and_leaves_the_first_untouched(self):
        marker = port_switch.marker_json("tmux", "headless", "a" * 32)
        self.r.set(self.k("alice", "switching"), marker, ex=100)
        error = self.refused("alice", "headless")
        self.assertEqual(error.detail, "swap_in_progress")
        self.assertEqual(self.r.get(self.k("alice", "switching")), marker.encode())
        self.assertEqual(self.registry("alice"), "tmux")
        self.assertFalse(self.r.exists(self.k("alice", "paused")))

    def test_pause_resume_and_stop_are_refused_while_a_swap_is_in_flight(self):
        self.r.set(self.k("alice", "switching"), port_switch.marker_json("tmux", "headless", "a" * 32), ex=100)
        envelope = _envelope(self.pod, self.tenant, {"agent": "alice"}, kind="PauseAgent")
        calls = {
            "pause": lambda: pause_agent(self.r, pod=self.pod, tenant=self.tenant, envelope=envelope, interrupt_window=lambda a: None),
            "resume": lambda: resume_agent(self.r, pod=self.pod, tenant=self.tenant, envelope=envelope,
                                          resume_window=lambda a: None, kick_agent=lambda a: None),
            "stop": lambda: stop_agent(self.r, pod=self.pod, tenant=self.tenant, envelope=envelope, kill_window=lambda a: None),
        }
        for name, call in calls.items():
            with self.subTest(name):
                with self.assertRaisesRegex(ProvableLifecycleRejection, "swap_in_progress"):
                    call()
        self.assertEqual(self.registry("alice"), "tmux")
        self.assertFalse(self.r.exists(self.k("alice", "paused")))
        self.assertEqual(self.r.llen(self.k("alice", "tasks.todo")), 1)

    def test_even_a_corrupt_marker_blocks_them(self):
        self.r.set(self.k("alice", "switching"), "{not json", ex=100)
        envelope = _envelope(self.pod, self.tenant, {"agent": "alice"}, kind="StopAgent")
        with self.assertRaisesRegex(ProvableLifecycleRejection, "swap_in_progress"):
            stop_agent(self.r, pod=self.pod, tenant=self.tenant, envelope=envelope, kill_window=lambda a: None)
        self.assertIsNone(port_switch.read_marker(self.r, self.pod, self.tenant, "alice"))  # read fail-closed as null


class DrainTests(SwapCase):
    def test_an_active_turn_is_waited_for_then_aborted_without_killing_it(self):
        lock = delivery_lock_key(self.pod, self.tenant, "bob")
        self.r.set(lock, "the-running-turn", px=30_000)
        started = time.monotonic()
        with self.assertRaises(SwitchPortRejection) as caught:
            switch_port(
                self.r, pod=self.pod, tenant=self.tenant, envelope=_envelope(self.pod, self.tenant, {"agent": "bob", "port_type": "tmux"}),
                hooks=self.hooks("bob"), drain_timeout=0.4,
            )
        self.assertGreaterEqual(time.monotonic() - started, 0.35)
        self.assertEqual(caught.exception.reason, "drain_timeout")
        # the running turn's lease is intact; the agent is exactly as found
        self.assertEqual(self.r.get(lock), b"the-running-turn")
        self.assert_untouched("bob", "headless", model="old-model", effort="high")
        self.assertFalse(self.r.exists(self.k("bob", "paused")))
        self.assertEqual(self.calls, [])

    def test_a_drain_timeout_announces_the_start_and_the_end_and_is_recorded_for_deliveries(self):
        self.r.set(delivery_lock_key(self.pod, self.tenant, "bob"), "turn", px=30_000)
        envelope = _envelope(self.pod, self.tenant, {"agent": "bob", "port_type": "tmux"})
        with self.assertRaises(SwitchPortRejection):
            switch_port(self.r, pod=self.pod, tenant=self.tenant, envelope=envelope, hooks=self.hooks("bob"), drain_timeout=0.2)
        self.assertEqual(port_switch.read_outcome(self.r, self.pod, self.tenant, envelope["stream_id"]),
                         {"state": "failed", "reason": "drain_timeout"})
        frames = [f for f in self.frames() if f["agent"] == "bob"]
        self.assertEqual([f["switching"] and (f["switching"]["from"], f["switching"]["to"]) for f in frames], [("headless", "tmux"), None])

    def test_an_already_paused_agent_is_still_paused_after_a_drain_timeout(self):
        self.r.set(self.k("bob", "paused"), 1)
        self.r.set(delivery_lock_key(self.pod, self.tenant, "bob"), "turn", px=30_000)
        with self.assertRaises(SwitchPortRejection):
            switch_port(
                self.r, pod=self.pod, tenant=self.tenant, envelope=_envelope(self.pod, self.tenant, {"agent": "bob", "port_type": "tmux"}),
                hooks=self.hooks("bob"), drain_timeout=0.2,
            )
        self.assertTrue(self.r.exists(self.k("bob", "paused")))

    def test_a_turn_that_finishes_during_the_wait_lets_the_swap_proceed(self):
        import threading

        lock = delivery_lock_key(self.pod, self.tenant, "bob")
        self.r.set(lock, "the-running-turn", px=30_000)
        threading.Timer(0.3, lambda: self.r.delete(lock)).start()
        started = time.monotonic()
        self.envelope = _envelope(self.pod, self.tenant, {"agent": "bob", "port_type": "tmux"})
        switch_port(self.r, pod=self.pod, tenant=self.tenant, envelope=self.envelope, hooks=self.hooks("bob"), drain_timeout=5)
        self.assertGreaterEqual(time.monotonic() - started, 0.25)
        self.assertEqual(self.registry("bob"), "tmux")
        self.assertEqual(self.outcome(), {"state": "delivered", "reason": None})
        # the first state observed with the new lock held is after the turn ended: the swap held it itself
        self.assertTrue(all(state["locked"] for label, state in self.calls if label != "kick"))

    def test_the_drain_timeout_is_configurable_and_a_bad_value_falls_back_to_sixty_seconds(self):
        self.assertEqual(port_switch.drain_timeout_s({}), 60.0)
        self.assertEqual(port_switch.drain_timeout_s({"SWITCH_PORT_DRAIN_TIMEOUT_S": "2.5"}), 2.5)
        # never longer than half the marker's TTL, or the marker would expire during the wait
        self.assertEqual(port_switch.drain_timeout_s({"SWITCH_PORT_DRAIN_TIMEOUT_S": "9999"}), port_switch.MARKER_TTL_SECONDS / 2)
        for bad in ("", "abc", "0", "-3", "nan", "inf"):
            with self.subTest(bad=bad):
                self.assertEqual(port_switch.drain_timeout_s({"SWITCH_PORT_DRAIN_TIMEOUT_S": bad}), 60.0)


class AnnouncementTests(SwapCase):
    def test_the_marker_is_visible_during_the_swap_and_gone_after_with_start_and_end_frames(self):
        self.swap("alice", "headless")
        self.assertTrue(all(state["marker"] is not None for _, state in self.calls))
        marker = self.calls[0][1]["marker"]
        self.assertEqual(set(marker), {"from", "to", "since", "stream_id"})
        self.assertEqual((marker["from"], marker["to"], marker["stream_id"]), ("tmux", "headless", self.envelope["stream_id"]))
        self.assertRegex(marker["since"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
        self.assertFalse(self.r.exists(self.k("alice", "switching")))
        start, end = [f for f in self.frames() if f["agent"] == "alice"]
        self.assertEqual(start["event"], "presence")
        self.assertEqual(start["switching"], marker)
        self.assertIsNone(end["switching"])
        self.assertEqual({"event", "agent", "state", "previous_state", "since", "last_activity", "ts", "switching"}, set(end))

    def test_the_marker_has_a_ttl_as_a_safety_net_for_a_dead_host(self):
        seen = {}

        def look(agent, *args):
            seen["ttl"] = self.r.ttl(self.k(agent, "switching"))
            seen["pause_ttl"] = self.r.ttl(self.k(agent, "paused"))

        self.swap("alice", "headless", hooks=self.hooks("alice", flush_tmux=look))
        self.assertTrue(0 < seen["ttl"] <= port_switch.MARKER_TTL_SECONDS)
        self.assertTrue(0 < seen["pause_ttl"] <= port_switch.MARKER_TTL_SECONDS)  # the swap's own pause expires with it

    def test_a_corrupt_stored_marker_reads_null(self):
        for raw in ("{not json", "[]", json.dumps({"from": "tmux", "to": "tmux", "since": "x", "stream_id": "a" * 32}),
                    json.dumps({"from": "tmux", "to": "headless", "since": "x", "stream_id": "short"}),
                    json.dumps({"from": "tmux", "to": "headless", "since": "x", "stream_id": "a" * 32, "extra": 1}),
                    b"\xff\xfe"):
            with self.subTest(raw=raw):
                self.r.set(self.k("alice", "switching"), raw)
                self.assertIsNone(port_switch.read_marker(self.r, self.pod, self.tenant, "alice"))
        self.r.set(self.k("alice", "switching"), port_switch.marker_json("tmux", "headless", "a" * 32))
        self.assertEqual(port_switch.read_marker(self.r, self.pod, self.tenant, "alice")["to"], "headless")


class FailureTests(SwapCase):
    def test_a_registry_that_changed_under_the_swap_aborts_it_and_leaves_the_new_row_alone(self):
        def retire_it(agent, *args):
            self.r.hset(prefix(self.pod, self.tenant, resource="registry"), agent, "headless")

        with self.assertRaises(SwitchPortRejection) as caught:
            self.swap("alice", "headless", hooks=self.hooks("alice", flush_tmux=retire_it))
        self.assertEqual(caught.exception.reason, "invalid_state")
        self.assertEqual(self.registry("alice"), "headless")  # nobody else's write was overwritten
        self.assertEqual(self.text("alice", "context"), "sess-1")  # and no tmux key was deleted by the failed flip
        self.assertFalse(self.r.exists(self.k("alice", "switching")))
        self.assertFalse(self.r.exists(self.k("alice", "paused")))
        self.assertEqual(self.outcome(), {"state": "failed", "reason": "invalid_state"})

    def test_a_marker_that_was_taken_away_means_nothing_is_flipped(self):
        def lose_it(agent, *args):
            self.r.delete(self.k(agent, "switching"))

        with self.assertRaises(SwitchPortRejection):
            self.swap("alice", "headless", hooks=self.hooks("alice", flush_tmux=lose_it))
        self.assertEqual(self.registry("alice"), "tmux")
        self.assertEqual(self.text("alice", "context"), "sess-1")

    def test_a_redis_failure_before_the_flip_is_a_host_error_that_gives_the_agent_back(self):
        with patch("lib.port_switch.flip_registry", side_effect=ConnectionError("down")):
            with self.assertRaises(SwitchPortRejection) as caught:
                self.swap("alice", "headless")
        self.assertEqual(caught.exception.reason, "host_error")
        self.assertIn("before the registry flip", caught.exception.detail)
        self.assert_untouched("alice", "tmux", context="sess-1")
        self.assertFalse(self.r.exists(self.k("alice", "paused")))
        self.assertEqual(self.outcome(), {"state": "failed", "reason": "host_error"})
        self.assertIsNone([f for f in self.frames() if f["agent"] == "alice"][-1]["switching"])

    def test_a_failure_after_the_flip_is_a_host_error_but_the_agent_is_on_the_new_port_and_released(self):
        def blow_up(agent, *args):
            raise RuntimeError("never raised: hooks are best effort")

        class Failing:
            """Delegates to the real client but cannot read the ingress depth."""

            def __init__(self, inner):
                self.inner = inner

            def __getattr__(self, name):
                return getattr(self.inner, name)

            def llen(self, key):
                raise ConnectionError("down")

        self.envelope = _envelope(self.pod, self.tenant, {"agent": "alice", "port_type": "headless"})
        with self.assertRaises(SwitchPortRejection) as caught:
            switch_port(
                Failing(self.r), pod=self.pod, tenant=self.tenant, envelope=self.envelope,
                hooks=self.hooks("alice", kill_window=blow_up), drain_timeout=2,
            )
        self.assertEqual(caught.exception.reason, "host_error")
        self.assertIn("after the registry flip", caught.exception.detail)
        self.assertEqual(self.registry("alice"), "headless")
        self.assertFalse(self.r.exists(self.k("alice", "switching")))
        self.assertFalse(self.r.exists(self.k("alice", "paused")))


class ReceiveOutcomeTests(SwapCase):
    """The envelope through the real receive(): `delivered` on success, `failed` plus a stable reason otherwise."""

    def run_host(self, payload, hooks=None, **timeouts):
        envelope = build("SwitchPort", "api", "host", payload, pod=self.pod, tenant=self.tenant)
        self.r.rpush(prefix(self.pod, self.tenant, "host", "ingress"), encode(envelope))
        swap_hooks_ = hooks or self.hooks(payload.get("agent", "alice"))
        receive(
            self.r, pod=self.pod, tenant=self.tenant, agent="host", timeout=0, blocking=False, module="office",
            openers={"SwitchPort": lambda env: _lifecycle_opener(
                switch_port, r=self.r, pod=self.pod, tenant=self.tenant, envelope=env, hooks=swap_hooks_,
                drain_timeout=timeouts.get("drain", 2), window_timeout=1,
            )},
        )
        return envelope["stream_id"]

    def state(self, stream_id):
        return trace(self.r, pod=self.pod, tenant=self.tenant, stream_id=stream_id)["state"]

    def test_a_completed_swap_is_delivered(self):
        stream_id = self.run_host({"agent": "alice", "port_type": "headless"})
        self.assertEqual(self.state(stream_id), "delivered")
        self.assertEqual(port_switch.read_outcome(self.r, self.pod, self.tenant, stream_id), {"state": "delivered", "reason": None})

    def test_each_failure_is_a_dead_letter_with_its_stable_reason(self):
        invalid = self.run_host({"agent": "shell", "port_type": "tmux"})
        self.r.set(delivery_lock_key(self.pod, self.tenant, "bob"), "turn", px=30_000)
        drained = self.run_host({"agent": "bob", "port_type": "tmux"}, drain=0.2)
        self.r.delete(delivery_lock_key(self.pod, self.tenant, "bob"))
        with patch("lib.port_switch.flip_registry", side_effect=ConnectionError("down")):
            errored = self.run_host({"agent": "alice", "port_type": "headless"})
        for stream_id, reason in ((invalid, "invalid_state"), (drained, "drain_timeout"), (errored, "host_error")):
            with self.subTest(reason=reason):
                self.assertEqual(self.state(stream_id), "failed")
                self.assertEqual(port_switch.read_outcome(self.r, self.pod, self.tenant, stream_id), {"state": "failed", "reason": reason})
        self.assertEqual(self.registry("shell"), "openshell")
        self.assertEqual(self.registry("bob"), "headless")
        self.assertEqual(self.registry("alice"), "tmux")

    def test_the_outcome_record_expires_and_only_holds_the_stable_vocabulary(self):
        stream_id = self.run_host({"agent": "alice", "port_type": "headless"})
        ttl = self.r.ttl(port_switch.outcome_key(self.pod, self.tenant, stream_id))
        self.assertTrue(0 < ttl <= port_switch.OUTCOME_TTL_SECONDS)
        key = port_switch.outcome_key(self.pod, self.tenant, stream_id)
        for raw in ("{", json.dumps({"state": "failed", "reason": "made_up"}), json.dumps({"state": "delivered", "reason": "x"}), "[]"):
            self.r.set(key, raw)
            self.assertIsNone(port_switch.read_outcome(self.r, self.pod, self.tenant, stream_id))
        self.assertIsNone(port_switch.read_outcome(self.r, self.pod, self.tenant, "f" * 32))


class RequestTests(unittest.TestCase):
    def test_parse_request_accepts_the_frozen_shape(self):
        request = port_switch.parse_request({"agent": "a", "port_type": "headless", "model": "m", "effort": "low"})
        self.assertEqual((request.agent, request.port_type, request.model, request.effort), ("a", "headless", "m", "low"))
        request = port_switch.parse_request({"agent": "a", "port_type": "tmux", "model": None, "effort": None})
        self.assertEqual((request.model, request.effort), (None, None))

    def test_parse_request_rejects_everything_else_as_invalid_state(self):
        bad = [
            None, [], {"agent": "a"}, {"agent": "a", "port_type": "api"}, {"agent": "A b", "port_type": "tmux"},
            {"agent": "a", "port_type": "headless", "model": 3}, {"agent": "a", "port_type": "headless", "effort": "max"},
            {"agent": "a", "port_type": "tmux", "model": "m"}, {"agent": "a", "port_type": "tmux", "effort": "low"},
            {"agent": "a", "port_type": "headless", "extra": 1}, {"agent": "a", "port_type": "headless", "model": "x\ny"},
        ]
        for payload in bad:
            with self.subTest(payload=payload):
                with self.assertRaises(port_switch.SwitchPortError) as caught:
                    port_switch.parse_request(payload)
                self.assertEqual(caught.exception.reason, "invalid_state")


class HookTests(SwapCase):
    def exchange(self, n):
        return {
            "source_id": f"tx-{n:024d}", "text": f"User: q{n}\nAssistant: a{n}", "ts": "2026-01-01T00:00:00Z",
            "pairs": [{"role": "user", "content": f"q{n}"}, {"role": "assistant", "content": f"a{n}"}],
        }

    def flush(self, exchanges, rolled=False, **patches):
        if not rolled:
            self.r.delete(self.k("alice", "tmux.rolled-session"))  # setUp's alice already rolled "sess-1"
        defaults = dict(
            _session_id=lambda *a, **k: "sess-1",
        )
        defaults.update(patches)
        with patch.object(swap_hooks, "_session_id", defaults["_session_id"]), \
                patch.object(swap_hooks.cm, "extract_session_exchanges", return_value=exchanges) as extract, \
                patch.object(swap_hooks.cm, "_index_exchanges", return_value=patches.get("index", (True, "ok"))) as index:
            result = swap_hooks.flush_tmux_hot_tail(
                self.r, self.pod, self.tenant, "alice", session_name="s", socket=None, memory_client=object(),
            )
        return result, extract, index

    def office_turns(self, agent="alice"):
        return ChatMemory(self.r, self.pod, self.tenant, agent, ttl_seconds_max=86_400).read_turns("office")

    def test_the_newest_exchanges_up_to_the_hot_keep_count_are_seeded_oldest_first(self):
        exchanges = [self.exchange(n) for n in range(25)]
        result, extract, index = self.flush(exchanges)
        self.assertEqual((result["exchanges"], result["indexed"], result["seeded"]), (25, True, HOT_KEEP_COUNT // 2))
        turns = self.office_turns()
        self.assertEqual(len(turns), HOT_KEEP_COUNT)
        self.assertEqual([t["content"] for t in turns[:2]], ["q15", "a15"])
        self.assertEqual([t["content"] for t in turns[-2:]], ["q24", "a24"])
        self.assertEqual([t["role"] for t in turns], ["user", "assistant"] * (HOT_KEEP_COUNT // 2))
        # every exchange is indexed to private memory, not only the seeded tail
        self.assertEqual(index.call_args.kwargs["exchanges"], exchanges)
        self.assertEqual((index.call_args.kwargs["agent"], index.call_args.kwargs["session_id"]), ("alice", "sess-1"))

    def test_a_second_flush_of_the_same_session_commits_nothing_twice(self):
        exchanges = [self.exchange(n) for n in range(3)]
        self.flush(exchanges)
        result, _, _ = self.flush(exchanges)
        self.assertEqual(result["seeded"], 0)
        self.assertEqual(len(self.office_turns()), 6)

    def test_a_session_a_rollover_already_archived_is_not_indexed_again_but_is_still_seeded(self):
        self.r.set(self.k("alice", "tmux.rolled-session"), "sess-1")
        result, _, index = self.flush([self.exchange(1)], rolled=True)
        index.assert_not_called()
        self.assertEqual((result["indexed"], result["seeded"]), (True, 1))

    def test_an_indexer_that_is_down_still_seeds_the_hot_tail(self):
        result, _, _ = self.flush([self.exchange(1), self.exchange(2)], index=(False, "unavailable"))
        self.assertEqual((result["indexed"], result["seeded"]), (False, 2))
        self.assertEqual(len(self.office_turns()), 4)

    def test_no_session_no_transcript_or_a_cli_without_transcripts_flush_nothing_and_never_raise(self):
        result, _, _ = self.flush([self.exchange(1)], _session_id=lambda *a, **k: None)
        self.assertEqual(result, {"exchanges": 0, "indexed": False, "seeded": 0})
        result, _, index = self.flush([])
        self.assertEqual((result["exchanges"], result["seeded"]), (0, 0))
        index.assert_not_called()
        self.r.set(self.k("alice", "launch"), "bash")
        result, extract, _ = self.flush([self.exchange(1)])
        extract.assert_not_called()
        self.assertEqual(self.office_turns(), [])
        with patch.object(swap_hooks, "_setting", side_effect=RuntimeError("redis")):
            self.assertEqual(swap_hooks.flush_tmux_hot_tail(self.r, self.pod, self.tenant, "alice", session_name="s", socket=None)["seeded"], 0)

    def test_the_headless_flush_queues_every_complete_hot_exchange_of_every_context(self):
        memory = ChatMemory(self.r, self.pod, self.tenant, "bob", ttl_seconds_max=86_400)
        memory.commit_exchange("office", "q1", "a1", stream_id="s" + "1" * 31, ttl_seconds=3600)
        memory.commit_exchange("office", "q2", "a2", stream_id="s" + "2" * 31, ttl_seconds=3600)
        memory.commit_exchange("bgp", "q3", "a3", stream_id="s" + "3" * 31, ttl_seconds=3600)
        memory.write_turn("bgp", "user", "unanswered", 3600)  # an incomplete exchange is not an exchange
        with patch.object(swap_hooks, "enqueue_exchange_memory", return_value=True) as enqueue:
            result = swap_hooks.flush_headless_hot_tail(self.r, self.pod, self.tenant, "bob")
        self.assertEqual(result, {"queued": 3})
        queued = sorted((c.kwargs["context"], c.kwargs["user_text"], c.kwargs["assistant_text"]) for c in enqueue.call_args_list)
        self.assertEqual(queued, [("bgp", "q3", "a3"), ("office", "q1", "a1"), ("office", "q2", "a2")])
        for call in enqueue.call_args_list:
            self.assertRegex(call.kwargs["stream_id"], r"^[0-9a-f]{32}$")
            self.assertEqual((call.kwargs["source"], call.kwargs["cli"]), ("port-swap", "claude"))
        ids = [c.kwargs["stream_id"] for c in enqueue.call_args_list]
        with patch.object(swap_hooks, "enqueue_exchange_memory", return_value=True) as again:
            swap_hooks.flush_headless_hot_tail(self.r, self.pod, self.tenant, "bob")
        self.assertEqual(sorted(c.kwargs["stream_id"] for c in again.call_args_list), sorted(ids))  # idempotent source ids

    def test_the_headless_flush_never_raises(self):
        with patch.object(swap_hooks, "ChatMemory", side_effect=RuntimeError("boom")):
            self.assertEqual(swap_hooks.flush_headless_hot_tail(self.r, self.pod, self.tenant, "bob"), {"queued": 0})

    def test_the_handoff_is_a_watchdog_message_in_the_agents_ingress_that_names_the_open_ticket(self):
        self.r.rpush(self.k("bob", "tasks.doing"), json.dumps({"id": "d" * 32, "title": "Fix the thing", "notes": []}))
        self.assertTrue(swap_hooks.admit_handoff(self.r, self.pod, self.tenant, "bob"))
        (raw,) = self.r.lrange(self.k("bob", "ingress"), 0, -1)
        handoff = parse(raw)
        self.assertEqual((handoff["kind"], handoff["l2"]["source"]), ("Message", "watchdog"))
        self.assertIn("Fix the thing", handoff["payload"]["text"])
        self.assertIn("recall", handoff["payload"]["text"])

    def test_waiting_for_the_window_polls_until_it_appears_and_gives_up_at_the_timeout(self):
        clock = {"now": 0.0}
        sleeps = []

        def sleep(seconds):
            sleeps.append(seconds)
            clock["now"] += seconds

        seen = iter([set(), set(), {"bob"}])
        with patch.object(swap_hooks, "list_windows", side_effect=lambda *a, **k: next(seen)):
            self.assertTrue(swap_hooks.wait_for_window("bob", 5, session_name="s", socket=None, sleep=sleep, clock=lambda: clock["now"]))
        self.assertEqual(len(sleeps), 2)
        with patch.object(swap_hooks, "list_windows", side_effect=RuntimeError("no server")):
            self.assertFalse(swap_hooks.wait_for_window("bob", 1, session_name="s", socket=None, sleep=sleep, clock=lambda: clock["now"]))

    def test_build_hooks_wires_every_step_to_the_swap(self):
        hooks = swap_hooks.build_hooks(
            self.r, self.pod, self.tenant, session_name="s", socket=None,
            kill_window=lambda a: self.calls.append(("kill", a)), kick_agent=lambda a: self.calls.append(("kick", a)),
        )
        hooks.kill_window("alice")
        hooks.kick_agent("alice")
        self.assertEqual(self.calls, [("kill", "alice"), ("kick", "alice")])
        with patch.object(swap_hooks, "flush_headless_hot_tail", return_value={}) as flush:
            hooks.flush_headless("bob")
        flush.assert_called_once_with(self.r, self.pod, self.tenant, "bob")


if __name__ == "__main__":
    unittest.main()
