"""OpenShellReconciler self-heals sandboxes stuck in SANDBOX_PHASE_ERROR (bounded backoff), and
`modules.openshell` loads its port lazily so `python -m modules.openshell.port` starts without a runpy warning."""

import contextlib
import io
import subprocess
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

from openshell._proto import openshell_pb2

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

from core.keys import prefix
from modules.openshell.client import OpenShellNotFound, OpenShellUnavailable
from modules.openshell.naming import sandbox_name
from modules.openshell import reconciler as reconciler_module
from modules.openshell.reconciler import (
    FAILED_GRACE_SECONDS, OpenShellReconciler, _failed_phase_ints, _is_failed_sandbox, _is_ready_sandbox, _ready_phase_ints, ownership_labels,
)
from test_openshell_reconciler import _FakeOpenShellClient, _RegistryFakeRedis

POD = "testpod"
TENANT = "testtenant"
PB = openshell_pb2


class Clock:
    def __init__(self):
        self.now = 1000.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        """The reconciler's injected wait: time passes, nothing really sleeps, no stop was requested."""
        self.sleeps.append(seconds)
        self.now += seconds
        return False


def ref(agent, phase, *, name=None, pod=POD, tenant=TENANT, sandbox_id=None):
    name = name or sandbox_name(agent)
    return SimpleNamespace(
        id=sandbox_id or f"id-{name}", name=name, labels=ownership_labels(pod, tenant, agent), status=SimpleNamespace(phase=phase),
    )


class HealClient(_FakeOpenShellClient):
    def __init__(self):
        super().__init__()
        self.delete_error: Exception | None = None
        self.create_error: Exception | None = None
        self.exec_calls: list[str] = []
        self.order: list[str] = []
        self.reuse_ids = False  # True: a recreated sandbox gets its predecessor's id (the old id's seed mark matters then)
        self._created = 0

    def delete_sandbox(self, name):
        self.order.append("delete")
        if self.delete_error is not None:
            if isinstance(self.delete_error, OpenShellNotFound):
                self.sandboxes.pop(name, None)  # it really was gone already
            raise self.delete_error
        return super().delete_sandbox(name)

    def create_sandbox(self, name, **kwargs):
        self.order.append("create")
        if self.create_error is not None:
            raise self.create_error
        created = super().create_sandbox(name, **kwargs)
        self._created += 1
        if not self.reuse_ids:
            created.id = f"{created.id}-{self._created}"
        return created

    def exec_sandbox(self, sandbox_id, command, *, stdin=b"", env=None):
        self.exec_calls.append(sandbox_id)
        return SimpleNamespace(exit_code=0, stdout="", stderr="")


class AsyncDeleteClient(HealClient):
    """A gateway whose DeleteSandbox may only accept the request (v0.1.12): the sandbox goes to DELETING.

    mode "sync": deleted at once; "polls": gone after `polls_needed` get_sandbox calls; "stuck": stays DELETING
    until DeleteSandbox is sent a second time. Like the real one it refuses a create over an existing name
    (ALREADY_EXISTS) and an exec into a sandbox that is not READY (FAILED_PRECONDITION).
    """

    def __init__(self, mode="sync", polls_needed=2):
        super().__init__()
        self.mode, self.polls_needed, self.polls = mode, polls_needed, 0
        self.delete_calls = 0
        self.already_exists = 0
        self.exec_not_ready = 0

    def delete_sandbox(self, name):
        self.order.append("delete")
        self.delete_calls += 1
        sandbox = self.sandboxes.get(name)
        if sandbox is None:
            raise OpenShellNotFound(name)
        if self.mode == "sync" or (self.mode == "stuck" and self.delete_calls >= 2):
            self.deleted.append(name)
            del self.sandboxes[name]
        else:
            sandbox.status = SimpleNamespace(phase=PB.SANDBOX_PHASE_DELETING)
            self.polls = 0
        return True

    def get_sandbox(self, name):
        sandbox = self.sandboxes.get(name)
        if self.mode == "polls" and sandbox is not None and sandbox.status.phase == PB.SANDBOX_PHASE_DELETING:
            self.polls += 1
            if self.polls >= self.polls_needed:
                del self.sandboxes[name]
        return super().get_sandbox(name)

    def create_sandbox(self, name, **kwargs):
        if name in self.sandboxes:
            self.already_exists += 1
            raise OpenShellUnavailable(f"ALREADY_EXISTS: {name}")
        return super().create_sandbox(name, **kwargs)

    def exec_sandbox(self, sandbox_id, command, *, stdin=b"", env=None):
        sandbox = next((s for s in self.sandboxes.values() if s.id == sandbox_id), None)
        if sandbox is None or sandbox.status.phase != PB.SANDBOX_PHASE_READY:
            self.exec_not_ready += 1
            raise OpenShellUnavailable("FAILED_PRECONDITION: sandbox is not ready")
        return super().exec_sandbox(sandbox_id, command, stdin=stdin, env=env)


class FailedPhaseTests(unittest.TestCase):
    def test_only_error_and_failed_phases_count_as_failed(self):
        self.assertEqual(_failed_phase_ints(PB), frozenset({PB.SANDBOX_PHASE_ERROR}))
        for phase in (3, "error", " ERROR ", "SANDBOX_PHASE_ERROR", "sandbox_phase_error", "failed", "SANDBOX_PHASE_FAILED"):
            with self.subTest(phase=phase):
                self.assertTrue(_is_failed_sandbox(SimpleNamespace(status=SimpleNamespace(phase=phase))))
        healthy_or_transitional = (
            PB.SANDBOX_PHASE_UNSPECIFIED, PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_READY, PB.SANDBOX_PHASE_DELETING,
            PB.SANDBOX_PHASE_UNKNOWN, PB.SANDBOX_PHASE_STOPPING, PB.SANDBOX_PHASE_STOPPED, PB.SANDBOX_PHASE_STARTING,
            PB.SANDBOX_PHASE_SUSPENDING, PB.SANDBOX_PHASE_SUSPENDED, PB.SANDBOX_PHASE_COMPLETED,
            "provisioning", "starting", "ready", "deleting", "stopped", "suspended", "unknown", "unspecified", "", None, True, 3.0, [],
        )
        for phase in healthy_or_transitional:
            with self.subTest(phase=phase):
                self.assertFalse(_is_failed_sandbox(SimpleNamespace(status=SimpleNamespace(phase=phase))))
        self.assertFalse(_is_failed_sandbox(SimpleNamespace()))
        self.assertFalse(_is_failed_sandbox(SimpleNamespace(status=None)))

    def test_only_an_explicit_ready_phase_is_ready(self):
        self.assertEqual(_ready_phase_ints(PB), frozenset({PB.SANDBOX_PHASE_READY}))
        self.assertEqual(_ready_phase_ints(SimpleNamespace()), frozenset())
        for phase in (2, "ready", " READY ", "SANDBOX_PHASE_READY", "sandbox_phase_ready"):
            with self.subTest(phase=phase):
                self.assertTrue(_is_ready_sandbox(SimpleNamespace(status=SimpleNamespace(phase=phase))))
        for phase in (PB.SANDBOX_PHASE_UNSPECIFIED, PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_STARTING, PB.SANDBOX_PHASE_STOPPING,
                      PB.SANDBOX_PHASE_DELETING, PB.SANDBOX_PHASE_UNKNOWN, PB.SANDBOX_PHASE_ERROR, PB.SANDBOX_PHASE_STOPPED,
                      "provisioning", "starting", "error", "", None, True, 2.0, []):
            with self.subTest(phase=phase):
                self.assertFalse(_is_ready_sandbox(SimpleNamespace(status=SimpleNamespace(phase=phase))))
        self.assertFalse(_is_ready_sandbox(SimpleNamespace()))

    def test_a_proto_without_the_failed_phase_names_is_not_an_error(self):
        self.assertEqual(_failed_phase_ints(SimpleNamespace()), frozenset())
        self.assertEqual(_failed_phase_ints(SimpleNamespace(SANDBOX_PHASE_FAILED=13)), frozenset({13}))


class SelfHealTests(unittest.TestCase):
    def setUp(self):
        self.redis = _RegistryFakeRedis()
        self.registry = prefix(POD, TENANT, resource="registry")
        self.client = HealClient()
        self.clock = Clock()
        self.rec = OpenShellReconciler(
            pod=POD, tenant=TENANT, redis_url="redis://unused", image="img:1", policy={"run_as_user": "sandbox"},
            clock=self.clock, wait=self.clock.sleep,
        )

    def enrol(self, agent="bob"):
        self.redis.hset(self.registry, agent, "openshell")

    def fail_sandbox(self, agent="bob", phase=PB.SANDBOX_PHASE_ERROR, *, cluster=None):
        """The sandbox is failed AND has been seen so for FAILED_GRACE_SECONDS already (the grace has its own tests)."""
        self.client.sandboxes[sandbox_name(agent)] = ref(agent, phase)
        self.rec._failed_since[(cluster, agent)] = ("id-" + sandbox_name(agent), self.clock.now - FAILED_GRACE_SECONDS)

    def run_pass(self, **kwargs):
        return self.rec.reconcile_once(self.redis, self.client, **kwargs)

    def test_an_error_sandbox_is_deleted_recreated_reseeded_and_reported(self):
        for phase in (3, "error", "SANDBOX_PHASE_ERROR"):
            with self.subTest(phase=phase):
                self.setUp()
                self.enrol()
                self.fail_sandbox(phase=phase)
                old_id = self.client.sandboxes[sandbox_name("bob")].id
                summary = self.run_pass()
                self.assertEqual(summary["recreated"], ["bob"])
                self.assertEqual((summary["created"], summary["started"], summary["deleted"], summary["errors"]), ([], [], [], []))
                self.assertEqual(self.client.order, ["delete", "create"])
                self.assertEqual(self.client.deleted, [sandbox_name("bob")])
                (call,) = self.client.created_calls
                self.assertEqual((call["name"], call["image"], call["labels"], call["kwargs"]), (
                    sandbox_name("bob"), "img:1", ownership_labels(POD, TENANT, "bob"), {"run_as_user": "sandbox"}))
                new = self.client.sandboxes[sandbox_name("bob")]
                self.assertEqual(new.status.phase, PB.SANDBOX_PHASE_READY)
                self.assertEqual(self.client.exec_calls, [new.id])  # the git identity is seeded in the new sandbox
                self.assertNotIn(old_id, self.rec._git_seeded)

    def test_the_old_sandbox_ids_seed_mark_is_dropped_so_a_reused_id_is_seeded_again(self):
        self.enrol()
        self.fail_sandbox()
        self.client.reuse_ids = True
        self.rec._git_seeded.add("id-" + sandbox_name("bob"))  # the failed sandbox had been seeded
        self.run_pass()
        self.assertEqual(len(self.client.exec_calls), 1)

    def test_the_cluster_image_and_policy_are_used_not_the_defaults(self):
        self.enrol()
        self.fail_sandbox(cluster="dc-a")
        self.run_pass(cluster="dc-a", image="dc-image:2", policy={"run_as_group": "g"}, assignments={"bob": "dc-a"})
        (call,) = self.client.created_calls
        self.assertEqual((call["image"], call["kwargs"]), ("dc-image:2", {"run_as_group": "g"}))

    def test_a_paused_agent_is_not_recreated(self):
        self.enrol()
        self.fail_sandbox()
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="paused"), 1)
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"]), ([], []))
        self.assertEqual((self.client.deleted, self.client.created_calls), ([], []))
        self.assertEqual(self.rec._heal_backoff, {})  # nothing was attempted, so nothing is backing off
        self.redis.kv.pop(prefix(POD, TENANT, agent="bob", resource="paused"))
        self.assertEqual(self.run_pass()["recreated"], ["bob"])

    def test_a_sandbox_that_is_not_ours_is_never_deleted_or_recreated(self):
        self.enrol()
        for label, sandbox in (
            ("other tenant", ref("bob", PB.SANDBOX_PHASE_ERROR, tenant="elsewhere")),
            ("other pod", ref("bob", PB.SANDBOX_PHASE_ERROR, pod="elsewhere")),
            ("other agent", ref("alice", PB.SANDBOX_PHASE_ERROR, name=sandbox_name("bob"))),
            ("wrong name", ref("bob", PB.SANDBOX_PHASE_ERROR, name="renamed")),
            ("no labels", SimpleNamespace(id="x", name=sandbox_name("bob"), labels={}, status=SimpleNamespace(phase=PB.SANDBOX_PHASE_ERROR))),
        ):
            with self.subTest(label):
                self.client.sandboxes[sandbox_name("bob")] = sandbox
                summary = self.run_pass()
                self.assertEqual(summary["recreated"], [])
                self.assertTrue(any("ownership mismatch bob" in e for e in summary["errors"]))
                self.assertEqual((self.client.deleted, self.client.created_calls), ([], []))

    def test_transitional_and_healthy_phases_are_left_alone(self):
        self.enrol()
        for phase in (PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_STARTING, PB.SANDBOX_PHASE_READY, PB.SANDBOX_PHASE_DELETING,
                      PB.SANDBOX_PHASE_UNKNOWN, PB.SANDBOX_PHASE_UNSPECIFIED, PB.SANDBOX_PHASE_STOPPING):
            with self.subTest(phase=phase):
                self.fail_sandbox(phase=phase)
                summary = self.run_pass()
                self.assertEqual((summary["recreated"], summary["errors"]), ([], []))
                self.assertEqual((self.client.deleted, self.client.created_calls), ([], []))

    def test_backoff_is_immediate_then_10_20_40_80_160_300_capped(self):
        self.enrol()
        waits = []
        for attempt in range(8):
            self.fail_sandbox()  # the recreated sandbox fails again
            self.assertEqual(self.run_pass()["recreated"], ["bob"], f"attempt {attempt}")
            start = self.clock.now
            _, next_allowed = self.rec._heal_backoff[(None, "bob")]
            waits.append(next_allowed - start)
            self.clock.now = next_allowed - 0.5  # just too early: nothing happens
            self.fail_sandbox()
            self.assertEqual(self.run_pass()["recreated"], [])
            self.clock.now = next_allowed  # due
        self.assertEqual(waits, [10, 20, 40, 80, 160, 300, 300, 300])
        self.assertEqual(len(self.client.created_calls), 8)

    def test_a_permanently_broken_sandbox_never_overflows_the_backoff(self):
        self.rec._heal_backoff[(None, "bob")] = (5000, 0.0)
        self.rec._heal_attempted(None, "bob")
        self.assertEqual(self.rec._heal_backoff[(None, "bob")], (5001, self.clock.now + 300))

    def test_a_failed_sandbox_is_not_touched_every_poll(self):
        self.enrol()
        self.fail_sandbox()
        recreated = []
        for tick in range(12):  # a 5 s poll for a minute
            self.fail_sandbox()
            recreated.append(len(self.run_pass()["recreated"]))
            self.clock.now += 5
        self.assertEqual(sum(recreated), 3)  # at 0 s, 10 s and 30 s (the next is due at 70 s)
        self.assertEqual(recreated[:7], [1, 0, 1, 0, 0, 0, 1])

    def test_backoff_resets_only_once_the_sandbox_has_stayed_healthy_past_its_wait(self):
        self.enrol()
        self.fail_sandbox()
        self.run_pass()  # attempt 1: next one allowed in 10 s
        self.clock.now += 5
        summary = self.run_pass()  # the recreated sandbox is READY: inside the wait it must not reset
        self.assertEqual(summary["recreated"], [])
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1)
        self.fail_sandbox()  # ... it died 2 s later: the 10 s wait still holds
        self.clock.now += 2
        self.assertEqual(self.run_pass()["recreated"], [])
        self.clock.now += 3
        self.assertEqual(self.run_pass()["recreated"], ["bob"])  # attempt 2
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 2)
        self.clock.now += 25  # healthy through the whole 20 s wait
        self.run_pass()
        self.assertNotIn((None, "bob"), self.rec._heal_backoff)
        self.fail_sandbox()
        self.assertEqual(self.run_pass()["recreated"], ["bob"])  # the next failure starts over, immediately
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1)

    def test_a_slow_failing_sandbox_does_not_reset_the_backoff_but_a_ready_one_does(self):
        transitional = (PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_STARTING, PB.SANDBOX_PHASE_UNKNOWN, PB.SANDBOX_PHASE_UNSPECIFIED,
                        PB.SANDBOX_PHASE_STOPPING, PB.SANDBOX_PHASE_DELETING, None)
        for phase in transitional:
            with self.subTest(phase=phase):
                self.setUp()
                self.enrol()
                self.fail_sandbox()
                self.run_pass()  # attempt 1: the next one is due in 10 s
                self.client.sandboxes[sandbox_name("bob")] = ref("bob", phase)
                self.clock.now += 11  # the wait is over, but the sandbox only ever got as far as `phase`
                self.run_pass()
                self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1, phase)
                self.fail_sandbox()  # ... and then it fails: this is attempt 2, 20 s from now, not a fresh start
                self.assertEqual(self.run_pass()["recreated"], ["bob"])
                self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 2)
        self.setUp()
        self.enrol()
        self.fail_sandbox()
        self.run_pass()
        self.client.sandboxes[sandbox_name("bob")] = ref("bob", PB.SANDBOX_PHASE_READY)
        self.clock.now += 11
        self.run_pass()
        self.assertNotIn((None, "bob"), self.rec._heal_backoff)  # READY after the wait: cleared
        for ready in (2, "ready", "SANDBOX_PHASE_READY"):
            self.setUp()
            self.enrol()
            self.fail_sandbox()
            self.run_pass()
            self.client.sandboxes[sandbox_name("bob")] = ref("bob", ready)
            self.clock.now += 11
            self.run_pass()
            self.assertNotIn((None, "bob"), self.rec._heal_backoff, ready)

    def test_backoff_is_per_cluster_and_agent_and_is_pruned_when_the_agent_leaves(self):
        for agent in ("bob", "carol"):
            self.enrol(agent)
            self.fail_sandbox(agent)
        self.run_pass(cluster=None)
        second = HealClient()
        for agent in ("bob", "carol"):
            second.sandboxes[sandbox_name(agent)] = ref(agent, PB.SANDBOX_PHASE_ERROR)
            self.rec._failed_since[("dc-a", agent)] = ("id-" + sandbox_name(agent), self.clock.now - FAILED_GRACE_SECONDS)
        both = {"bob": "dc-a", "carol": "dc-a"}
        self.assertEqual(self.rec.reconcile_once(self.redis, second, cluster="dc-a", assignments=both)["recreated"], ["bob", "carol"])  # not held back by the default's
        self.assertEqual(set(self.rec._heal_backoff), {(None, "bob"), (None, "carol"), ("dc-a", "bob"), ("dc-a", "carol")})
        self.redis.hdel(self.registry, "carol")
        self.run_pass(cluster=None)
        self.assertEqual({k for k in self.rec._heal_backoff if k[0] is None}, {(None, "bob")})
        self.assertIn(("dc-a", "carol"), self.rec._heal_backoff)  # another cluster's pass does not prune it
        self.rec.reconcile_once(self.redis, second, cluster="dc-a", assignments={"bob": "dc-a"})  # carol left dc-a
        self.assertEqual({k for k in self.rec._heal_backoff if k[0] == "dc-a"}, {("dc-a", "bob")})

    def test_a_delete_that_finds_nothing_goes_on_to_recreate(self):
        self.enrol()
        self.fail_sandbox()
        self.client.delete_error = OpenShellNotFound("gone already")
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"]), (["bob"], []))
        self.assertEqual(self.client.order, ["delete", "create"])

    def test_a_delete_that_cannot_reach_the_gateway_records_an_error_and_never_creates(self):
        self.enrol()
        self.fail_sandbox()
        self.client.delete_error = OpenShellUnavailable("gateway down")
        summary = self.run_pass()
        self.assertEqual(summary["recreated"], [])
        self.assertTrue(any("recreate bob" in e and "gateway down" in e for e in summary["errors"]))
        self.assertEqual((self.client.created_calls, self.client.order), ([], ["delete"]))
        self.assertEqual(self.run_pass()["recreated"], [])  # the backoff stays on, so it is not retried at once
        self.assertEqual(self.client.order, ["delete"])
        self.clock.now += 10
        self.client.delete_error = None
        self.assertEqual(self.run_pass()["recreated"], ["bob"])

    def test_a_failed_create_is_reported_and_the_next_attempt_waits(self):
        self.enrol()
        self.fail_sandbox()
        for error in (OpenShellUnavailable("quota"), ValueError("bad policy")):
            self.client.create_error = error
            summary = self.run_pass()
            self.assertEqual(summary["recreated"], [])
            self.assertTrue(any("recreate bob: create" in e for e in summary["errors"]))
            self.assertNotIn(sandbox_name("bob"), self.client.sandboxes)  # deleted, not yet back
            self.client.sandboxes[sandbox_name("bob")] = ref("bob", PB.SANDBOX_PHASE_ERROR)
            self.assertEqual(self.run_pass()["errors"], [])  # still waiting
            self.clock.now += 400

    def test_a_sandbox_left_absent_by_a_failed_recreate_is_created_only_as_the_backoff_allows(self):
        self.enrol()
        self.fail_sandbox()
        self.client.create_error = OpenShellUnavailable("quota")
        self.run_pass()  # attempt 1: deleted, create failed, the sandbox is now absent; next due in 10 s
        self.assertEqual((self.rec._heal_backoff[(None, "bob")][0], len(self.client.created_calls)), (1, 0))
        self.assertEqual(self.client.order, ["delete", "create"])
        for _ in range(3):  # the 5 s polls inside the window never reach create_sandbox
            self.clock.now += 3
            summary = self.run_pass()
            self.assertEqual((summary["created"], summary["errors"]), ([], []))
        self.assertEqual(self.client.order, ["delete", "create"])
        self.clock.now += 2  # 11 s: due; the ordinary create runs and fails again, so the wait doubles
        summary = self.run_pass()
        self.assertEqual(self.client.order, ["delete", "create", "create"])
        self.assertTrue(any("create bob" in e for e in summary["errors"]))
        attempts, next_allowed = self.rec._heal_backoff[(None, "bob")]
        self.assertEqual((attempts, next_allowed - self.clock.now), (2, 20))
        self.clock.now += 19
        self.run_pass()
        self.assertEqual(self.client.order, ["delete", "create", "create"])  # still inside the 20 s
        self.clock.now += 1
        self.client.create_error = None
        summary = self.run_pass()  # due and the gateway is back: created, counted as attempt 3, not a reset
        self.assertEqual((summary["created"], self.rec._heal_backoff[(None, "bob")][0]), (["bob"], 3))
        self.clock.now += 100
        self.run_pass()  # READY past its wait
        self.assertNotIn((None, "bob"), self.rec._heal_backoff)

    def test_an_agent_that_never_failed_is_created_at_once_as_before(self):
        self.enrol()
        self.assertEqual(self.run_pass()["created"], ["bob"])
        self.assertEqual(self.rec._heal_backoff, {})

    def test_a_create_that_finds_no_workspace_asks_for_it_to_be_ensured_again(self):
        self.enrol()
        self.fail_sandbox()
        self.run_pass(cluster=None)
        self.assertEqual(self.client.ensure_workspace_calls, 1)
        self.fail_sandbox()
        self.clock.now += 400
        self.client.create_error = OpenShellNotFound("workspace gone")
        self.run_pass(cluster=None)
        self.run_pass(cluster=None)
        self.assertEqual(self.client.ensure_workspace_calls, 2)

    def test_the_summary_keeps_every_existing_key(self):
        self.enrol()
        self.assertEqual(set(self.run_pass()), {"created", "started", "deleted", "recreated", "errors"})

    def test_reconcile_all_carries_recreated_per_cluster_and_in_its_error_fallback(self):
        self.enrol()
        self.fail_sandbox()
        self.rec._clients[None] = (None, self.client)
        result = self.rec.reconcile_all(self.redis, environ={"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:1"})
        self.assertEqual(result["clusters"]["default"]["recreated"], ["bob"])
        self.assertEqual(result["errors"], [])


class FailedGraceTests(unittest.TestCase):
    """A failed sandbox is only watched for FAILED_GRACE_SECONDS before it is deleted, so a gateway that has just
    restarted can finish starting up (its driver watch must be subscribed before a DeleteSandbox lands)."""

    def setUp(self):
        self.redis = _RegistryFakeRedis()
        self.registry = prefix(POD, TENANT, resource="registry")
        self.client = AsyncDeleteClient("sync")
        self.clock = Clock()
        self.rec = OpenShellReconciler(
            pod=POD, tenant=TENANT, redis_url="redis://unused", image="img:1", clock=self.clock, wait=self.clock.sleep,
        )
        self.redis.hset(self.registry, "bob", "openshell")

    def put(self, phase, sandbox_id=None, agent="bob"):
        self.client.sandboxes[sandbox_name(agent)] = ref(agent, phase, sandbox_id=sandbox_id)

    def run_pass(self, **kwargs):
        return self.rec.reconcile_once(self.redis, self.client, **kwargs)

    def test_the_grace_is_ten_seconds(self):
        self.assertEqual(FAILED_GRACE_SECONDS, 10.0)

    def test_a_first_sighting_deletes_nothing_and_the_recreate_comes_once_the_grace_is_over(self):
        self.put(PB.SANDBOX_PHASE_ERROR)
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"], self.client.order), ([], [], []))  # 0 s: passive
        self.assertEqual(self.rec._failed_since[(None, "bob")], ("id-" + sandbox_name("bob"), 1000.0))
        self.assertEqual(self.rec._heal_backoff, {})  # nothing was attempted, so nothing is backing off
        for elapsed in (0.339, 5.0, 9.999):  # the 339 ms of the real race, and every poll before 10 s
            self.clock.now = 1000.0 + elapsed
            self.assertEqual(self.run_pass()["recreated"], [], elapsed)
        self.assertEqual(self.client.order, [])
        self.clock.now = 1010.0
        summary = self.run_pass()  # the first pass at >= 10 s
        self.assertEqual((summary["recreated"], summary["errors"]), (["bob"], []))
        self.assertEqual(self.client.order, ["delete", "create"])
        self.assertEqual(self.rec._failed_since, {})  # cleared by the delete: the next failure starts a new grace

    def test_a_new_failed_sandbox_id_restarts_the_grace(self):
        self.put(PB.SANDBOX_PHASE_ERROR, sandbox_id="first")
        self.run_pass()
        self.clock.now = 1008.0
        self.put(PB.SANDBOX_PHASE_ERROR, sandbox_id="second")  # a different sandbox failed meanwhile
        self.run_pass()
        self.assertEqual(self.rec._failed_since[(None, "bob")], ("second", 1008.0))
        self.clock.now = 1017.9
        self.assertEqual(self.run_pass()["recreated"], [])
        self.clock.now = 1018.0
        self.assertEqual(self.run_pass()["recreated"], ["bob"])

    def test_a_sandbox_that_recovers_clears_the_grace_so_the_next_failure_starts_again(self):
        for recovered in (PB.SANDBOX_PHASE_READY, PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_STOPPED, PB.SANDBOX_PHASE_DELETING):
            with self.subTest(phase=recovered):
                self.setUp()
                self.put(PB.SANDBOX_PHASE_ERROR)
                self.run_pass()
                self.assertIn((None, "bob"), self.rec._failed_since)
                self.clock.now = 1009.0
                self.put(recovered)
                self.run_pass()
                self.assertNotIn((None, "bob"), self.rec._failed_since)
                self.clock.now = 1012.0  # 12 s after the first sighting, but it was not failed in between
                self.put(PB.SANDBOX_PHASE_ERROR)
                self.assertEqual(self.run_pass()["recreated"], [])
                self.assertEqual(self.rec._failed_since[(None, "bob")][1], 1012.0)

    def test_a_vanished_sandbox_clears_the_grace(self):
        self.put(PB.SANDBOX_PHASE_ERROR)
        self.run_pass()
        del self.client.sandboxes[sandbox_name("bob")]
        self.run_pass()  # not found: created the ordinary way
        self.assertNotIn((None, "bob"), self.rec._failed_since)

    def test_a_paused_agent_is_never_recreated_past_the_grace_and_starts_no_timer(self):
        self.put(PB.SANDBOX_PHASE_ERROR)
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="paused"), 1)
        for now in (1000.0, 1011.0, 1100.0):
            self.clock.now = now
            summary = self.run_pass()
            self.assertEqual((summary["recreated"], summary["errors"], self.client.order), ([], [], []))
        self.assertEqual(self.rec._failed_since, {})
        self.redis.kv.pop(prefix(POD, TENANT, agent="bob", resource="paused"))
        self.assertEqual(self.run_pass()["recreated"], [])  # unpaused: the grace starts now
        self.clock.now = 1110.0
        self.assertEqual(self.run_pass()["recreated"], ["bob"])

    def test_a_paused_agent_keeps_its_grace_if_paused_after_it_started(self):
        self.put(PB.SANDBOX_PHASE_ERROR)
        self.run_pass()
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="paused"), 1)
        self.clock.now = 1050.0
        self.assertEqual(self.run_pass()["recreated"], [])
        self.redis.kv.pop(prefix(POD, TENANT, agent="bob", resource="paused"))
        self.assertEqual(self.run_pass()["recreated"], ["bob"])  # it has been failed for 50 s by now

    def test_the_grace_is_per_agent_and_cluster_and_pruned_on_retirement_and_cluster_removal(self):
        self.redis.hset(self.registry, "carol", "openshell")
        for agent in ("bob", "carol"):
            self.put(PB.SANDBOX_PHASE_ERROR, agent=agent)
        self.run_pass()
        self.clock.now = 1005.0
        self.rec._failed_since[("dc-a", "bob")] = ("x", 1000.0)
        self.rec._failed_since[("dc-a", "carol")] = ("y", 1000.0)
        self.redis.hdel(self.registry, "carol")
        self.run_pass()  # the default gateway's pass: carol retired
        self.assertEqual(set(self.rec._failed_since), {(None, "bob"), ("dc-a", "bob"), ("dc-a", "carol")})
        self.put(PB.SANDBOX_PHASE_ERROR, sandbox_id="y", agent="carol")
        self.rec.reconcile_once(self.redis, self.client, cluster="dc-a", assignments={"bob": "dc-a"})  # carol moved off dc-a
        self.assertNotIn(("dc-a", "carol"), self.rec._failed_since)
        self.rec._clients[None] = (None, self.client)
        self.rec.reconcile_all(self.redis, environ={"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:1"})  # dc-a is not registered
        self.assertEqual({key[0] for key in self.rec._failed_since}, {None})

    def test_a_delete_the_gateway_failed_keeps_the_grace_and_the_backoff_governs_the_retry(self):
        self.client = HealClient()  # honours delete_error
        self.put(PB.SANDBOX_PHASE_ERROR)
        self.run_pass()
        self.clock.now = 1010.0
        self.client.delete_error = OpenShellUnavailable("gateway down")
        self.assertEqual(self.run_pass()["recreated"], [])
        self.assertEqual(self.rec._failed_since[(None, "bob")][1], 1000.0)  # not restarted
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1)
        self.clock.now = 1015.0  # past the grace, inside the 10 s backoff: nothing
        self.run_pass()
        self.assertEqual(self.client.order, ["delete"])  # the one failed attempt, no second try yet
        self.clock.now = 1020.0
        self.client.delete_error = None
        self.assertEqual(self.run_pass()["recreated"], ["bob"])

    def test_a_stuck_deleting_sandbox_recovers_on_its_own_grace_not_this_one(self):
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.run_pass()
        self.assertEqual(self.rec._failed_since, {})
        self.clock.now = 1010.0
        self.assertEqual(self.run_pass()["recreated"], ["bob"])  # one 10 s grace in total, not two in a row


class AsyncDeleteTests(unittest.TestCase):
    def setUp(self):
        self.redis = _RegistryFakeRedis()
        self.registry = prefix(POD, TENANT, resource="registry")
        self.clock = Clock()
        self.rec = OpenShellReconciler(
            pod=POD, tenant=TENANT, redis_url="redis://unused", image="img:1", clock=self.clock, wait=self.clock.sleep,
        )
        self.redis.hset(self.registry, "bob", "openshell")

    def use(self, client):
        self.client = client
        return client

    def put(self, phase, agent="bob", **kwargs):
        self.client.sandboxes[sandbox_name(agent)] = ref(agent, phase, **kwargs)
        if phase == PB.SANDBOX_PHASE_ERROR:  # seen failed for the whole grace already (it has its own tests)
            sandbox_id = self.client.sandboxes[sandbox_name(agent)].id
            self.rec._failed_since[(None, agent)] = (sandbox_id, self.clock.now - FAILED_GRACE_SECONDS)
        return self.client.sandboxes[sandbox_name(agent)]

    def run_pass(self, **kwargs):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.summary = self.rec.reconcile_once(self.redis, self.client, **kwargs)
        self.log = out.getvalue()
        return self.summary

    # -- the delete is awaited before the create --------------------------------------------------------------

    def test_a_synchronous_delete_recreates_at_once_without_sleeping(self):
        self.use(AsyncDeleteClient("sync"))
        self.put(PB.SANDBOX_PHASE_ERROR)
        self.assertEqual(self.run_pass()["recreated"], ["bob"])
        self.assertEqual(self.clock.sleeps, [])
        self.assertEqual((self.client.already_exists, self.rec._deleting_since), (0, {}))

    def test_an_async_delete_that_finishes_on_the_second_poll_recreates_in_the_same_pass(self):
        self.use(AsyncDeleteClient("polls", polls_needed=2))
        self.put(PB.SANDBOX_PHASE_ERROR)
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"]), (["bob"], []))
        self.assertEqual(self.client.already_exists, 0)  # no doomed create
        self.assertEqual(self.client.order, ["delete", "create"])
        self.assertEqual(self.clock.sleeps, [0.25])  # one poll interval, nowhere near the 5 s
        self.assertEqual(self.client.sandboxes[sandbox_name("bob")].status.phase, PB.SANDBOX_PHASE_READY)
        self.assertEqual(self.rec._deleting_since, {})
        self.assertEqual(self.client.exec_not_ready, 0)

    def test_an_async_delete_that_stays_deleting_is_not_created_over_and_recovers_after_the_grace(self):
        self.use(AsyncDeleteClient("stuck"))
        self.put(PB.SANDBOX_PHASE_ERROR)
        summary = self.run_pass()
        self.assertEqual(summary["recreated"], [])
        self.assertTrue(any("recreate bob: delete pending" in e for e in summary["errors"]), summary["errors"])
        self.assertIn("sandbox_recreate_delete_pending", self.log)
        self.assertEqual(self.client.order, ["delete"])  # create_sandbox was never called
        self.assertEqual((self.client.already_exists, round(sum(self.clock.sleeps), 2)), (0, 5.0))
        self.assertEqual(self.clock.sleeps[0], 0.25)
        self.assertEqual(self.rec._deleting_since[(None, "bob")][1], 1000.0)  # the grace counts from the delete
        for _ in range(3):  # polls inside the 10 s grace: nothing is sent, nothing is exec'd
            self.clock.now += 1
            self.assertEqual(self.run_pass()["errors"], [])
        self.assertEqual((self.client.order, self.client.exec_not_ready, self.client.exec_calls), (["delete"], 0, []))
        self.clock.now = 1010.0  # past the grace and the earned 10 s backoff: delete again, which clears it
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"]), (["bob"], []))
        self.assertEqual((self.client.delete_calls, self.client.already_exists), (2, 0))
        self.assertEqual(self.client.sandboxes[sandbox_name("bob")].status.phase, PB.SANDBOX_PHASE_READY)
        self.assertEqual(self.rec._deleting_since, {})
        self.assertEqual(self.client.exec_not_ready, 0)

    def test_a_delete_that_is_still_pending_after_the_wait_is_never_followed_by_a_create_even_if_stuck_for_good(self):
        self.use(AsyncDeleteClient("polls", polls_needed=10**9))
        self.put(PB.SANDBOX_PHASE_ERROR)
        for tick in range(30):
            self.run_pass()
            self.clock.now += 5
        self.assertEqual((self.client.already_exists, "create" in self.client.order), (0, False))
        self.assertGreater(self.client.delete_calls, 1)  # re-issued, but only on the backoff schedule
        self.assertLessEqual(self.client.delete_calls, 5)

    # -- _wait_until_deleted ----------------------------------------------------------------------------------

    def wait_until_deleted(self, old_id="id-" + sandbox_name("bob")):
        return self.rec._wait_until_deleted(self.client, "bob", sandbox_name("bob"), old_id, self.clock.now)

    def test_waiting_aborts_on_an_unreachable_gateway(self):
        self.use(AsyncDeleteClient("polls"))
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.client.lookup_errors[sandbox_name("bob")] = OpenShellUnavailable("gateway down")
        self.assertEqual(self.wait_until_deleted(), ("unavailable", "gateway down"))
        summary = {"errors": [], "recreated": []}
        self.client.sandboxes[sandbox_name("bob")].status.phase = PB.SANDBOX_PHASE_ERROR
        self.rec._recreate_failed(self.client, None, "bob", self.client.sandboxes[sandbox_name("bob")], sandbox_name("bob"), "img", {}, summary)
        self.assertEqual(summary["recreated"], [])
        self.assertTrue(any("delete: gateway down" in e for e in summary["errors"]))
        self.assertNotIn("create", self.client.order)
        self.assertEqual(self.rec._deleting_since, {})

    def test_waiting_never_clobbers_a_different_sandbox(self):
        self.use(AsyncDeleteClient("polls", polls_needed=10**9))
        self.put(PB.SANDBOX_PHASE_READY, sandbox_id="a-new-incarnation")
        outcome, detail = self.wait_until_deleted()
        self.assertEqual(outcome, "replaced")
        self.put(PB.SANDBOX_PHASE_DELETING, tenant="elsewhere")  # same id, someone else's labels
        self.assertEqual(self.wait_until_deleted()[0], "replaced")
        summary = {"errors": [], "recreated": []}
        self.put(PB.SANDBOX_PHASE_ERROR, sandbox_id="old")
        old = self.client.sandboxes[sandbox_name("bob")]
        self.client.delete_sandbox = lambda name: self.put(PB.SANDBOX_PHASE_READY, sandbox_id="replacement")  # swapped meanwhile
        self.rec._recreate_failed(self.client, None, "bob", old, sandbox_name("bob"), "img", {}, summary)
        self.assertEqual(summary["recreated"], [])
        self.assertTrue(any("no longer the sandbox that was deleted" in e for e in summary["errors"]))
        self.assertEqual(self.client.created_calls, [])

    def test_waiting_stops_at_once_when_a_stop_is_requested(self):
        self.use(AsyncDeleteClient("polls", polls_needed=10**9))
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.rec.request_stop()
        self.assertEqual(self.wait_until_deleted(), ("pending", "stopping"))
        self.assertEqual(self.clock.sleeps, [])
        self.rec._stop_event.clear()
        self.rec._wait = lambda seconds: True  # the stop arrives during the sleep (Event.wait returns True)
        self.assertEqual(self.wait_until_deleted(), ("pending", "stopping"))

    def test_waiting_never_sleeps_past_the_deadline(self):
        self.use(AsyncDeleteClient("polls", polls_needed=10**9))
        self.put(PB.SANDBOX_PHASE_DELETING)
        outcome, detail = self.wait_until_deleted()
        self.assertEqual(outcome, "pending")
        self.assertIn("5s", detail)
        self.assertEqual(len(self.clock.sleeps), 20)
        self.assertEqual(self.clock.now, 1005.0)

    def test_the_production_wait_is_the_stop_event_so_sigterm_ends_a_poll_immediately(self):
        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")
        self.assertEqual(rec._wait, rec._stop_event.wait)
        rec.request_stop()
        self.assertTrue(rec._wait(30))  # returns at once, True: a stop was requested

    # -- a sandbox seen in DELETING ----------------------------------------------------------------------------

    def test_an_externally_deleting_sandbox_waits_through_the_grace_then_is_replaced(self):
        self.use(AsyncDeleteClient("sync"))
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.assertEqual(self.run_pass()["errors"], [])  # first sight: the grace starts now
        self.assertEqual(self.rec._deleting_since[(None, "bob")], ("id-" + sandbox_name("bob"), 1000.0))
        self.clock.now = 1009.9
        self.run_pass()
        self.assertEqual((self.client.delete_calls, self.client.exec_calls, self.client.exec_not_ready), (0, [], 0))
        self.clock.now = 1010.0
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"]), (["bob"], []))
        self.assertEqual(self.client.sandboxes[sandbox_name("bob")].status.phase, PB.SANDBOX_PHASE_READY)

    def test_a_new_sandbox_in_deleting_restarts_the_grace(self):
        self.use(AsyncDeleteClient("sync"))
        self.put(PB.SANDBOX_PHASE_DELETING, sandbox_id="first")
        self.run_pass()
        self.clock.now = 1008.0
        self.put(PB.SANDBOX_PHASE_DELETING, sandbox_id="second")  # not the one we have been watching
        self.run_pass()
        self.assertEqual(self.rec._deleting_since[(None, "bob")], ("second", 1008.0))
        self.clock.now = 1012.0
        self.assertEqual(self.run_pass()["recreated"], [])
        self.assertEqual(self.client.delete_calls, 0)

    def test_a_paused_agents_stuck_deleting_sandbox_is_left_alone(self):
        self.use(AsyncDeleteClient("sync"))
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="paused"), 1)
        self.run_pass()
        self.clock.now += 60
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"], self.client.delete_calls), ([], [], 0))
        self.redis.kv.pop(prefix(POD, TENANT, agent="bob", resource="paused"))
        self.assertEqual(self.run_pass()["recreated"], ["bob"])

    def test_a_deleting_sandbox_that_is_not_ours_is_never_touched(self):
        self.use(AsyncDeleteClient("sync"))
        for kwargs in ({"tenant": "elsewhere"}, {"pod": "elsewhere"}, {"name": "renamed"}):
            self.put(PB.SANDBOX_PHASE_DELETING, **kwargs)
            self.run_pass()
            self.clock.now += 60
            summary = self.run_pass()
            self.assertEqual((summary["recreated"], self.client.delete_calls, self.rec._deleting_since), ([], 0, {}), kwargs)
            self.assertTrue(any("ownership mismatch" in e for e in summary["errors"]))

    def test_recovery_from_stuck_deleting_obeys_the_same_backoff(self):
        self.use(AsyncDeleteClient("polls", polls_needed=10**9))
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.run_pass()
        self.clock.now = 1010.0
        self.run_pass()  # attempt 1 (delete re-issued, still deleting after 5 s)
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1)
        calls = self.client.delete_calls
        self.clock.now += 11  # the grace is long over, but attempt 1 earned a 10 s wait that began before the 5 s wait
        self.run_pass()
        self.assertEqual(self.client.delete_calls, calls + 1)
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 2)
        self.clock.now += 1
        self.run_pass()
        self.assertEqual(self.client.delete_calls, calls + 1)  # now 20 s: not due

    # -- only READY is exec'd into ----------------------------------------------------------------------------

    def test_git_identity_is_seeded_only_into_a_ready_sandbox(self):
        self.use(AsyncDeleteClient("sync"))
        for phase in (PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_STARTING, PB.SANDBOX_PHASE_DELETING, PB.SANDBOX_PHASE_UNKNOWN,
                      PB.SANDBOX_PHASE_UNSPECIFIED, PB.SANDBOX_PHASE_STOPPING, None):
            with self.subTest(phase=phase):
                self.put(phase)
                for _ in range(3):
                    self.run_pass()
                    self.clock.now += 1
                self.assertEqual((self.client.exec_calls, self.client.exec_not_ready), ([], 0))
        self.client.sandboxes[sandbox_name("bob")].status.phase = PB.SANDBOX_PHASE_READY
        self.run_pass()
        self.run_pass()
        self.assertEqual(self.client.exec_calls, ["id-" + sandbox_name("bob")])  # once, then remembered
        self.assertEqual(self.client.exec_not_ready, 0)

    def test_a_sandbox_that_becomes_ready_later_is_seeded_then(self):
        self.use(AsyncDeleteClient("sync"))
        sandbox = self.put(PB.SANDBOX_PHASE_PROVISIONING)
        self.run_pass()
        self.assertEqual(self.client.exec_calls, [])
        sandbox.status.phase = PB.SANDBOX_PHASE_READY
        self.run_pass()
        self.assertEqual(self.client.exec_calls, [sandbox.id])

    # -- the stuck-deleting state does not leak ----------------------------------------------------------------

    def test_the_deleting_state_is_cleared_when_the_sandbox_is_ready_stopped_failed_or_gone(self):
        self.use(AsyncDeleteClient("sync"))
        for phase in (PB.SANDBOX_PHASE_READY, PB.SANDBOX_PHASE_STOPPED, PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_ERROR):
            with self.subTest(phase=phase):
                self.setUp()
                self.use(AsyncDeleteClient("sync"))
                self.put(PB.SANDBOX_PHASE_DELETING)
                self.run_pass()
                self.assertIn((None, "bob"), self.rec._deleting_since)
                self.put(phase)
                self.run_pass()
                self.assertNotIn((None, "bob"), self.rec._deleting_since)
        self.setUp()
        self.use(AsyncDeleteClient("sync"))
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.run_pass()
        del self.client.sandboxes[sandbox_name("bob")]  # gone: the missing-sandbox path creates it
        self.run_pass()
        self.assertNotIn((None, "bob"), self.rec._deleting_since)

    def test_the_deleting_state_is_pruned_for_a_retired_agent_and_an_unregistered_cluster(self):
        self.use(AsyncDeleteClient("sync"))
        self.put(PB.SANDBOX_PHASE_DELETING)
        self.run_pass()
        self.rec._deleting_since[("dc-a", "bob")] = ("x", 1.0)
        self.rec._deleting_since[("dc-a", "carol")] = ("y", 999.0)  # inside the grace
        self.redis.hdel(self.registry, "bob")
        self.run_pass()  # the default gateway's pass: bob retired
        self.assertEqual(set(self.rec._deleting_since), {("dc-a", "bob"), ("dc-a", "carol")})  # another cluster's is not its business
        self.put(PB.SANDBOX_PHASE_DELETING, agent="carol", sandbox_id="y")
        self.rec.reconcile_once(self.redis, self.client, cluster="dc-a", assignments={"carol": "dc-a"})
        self.assertEqual(set(self.rec._deleting_since), {("dc-a", "carol")})
        self.rec._clients[None] = (None, self.client)
        self.rec.reconcile_all(self.redis, environ={"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:1"})  # dc-a is not registered
        self.assertEqual(self.rec._deleting_since, {})


class LazyPackageTests(unittest.TestCase):
    def run_python(self, *args, code=None):
        command = [sys.executable, *args] + (["-c", code] if code else [])
        env = {"PYTHONPATH": str(H_APP), "PATH": "/usr/bin:/bin", "POD": POD, "TENANT": TENANT}
        return subprocess.run(command, cwd=str(H_APP), env=env, capture_output=True, text=True, timeout=60)

    def test_running_the_port_as_a_module_prints_no_runpy_warning(self):
        done = self.run_python("-W", "error::RuntimeWarning", "-m", "modules.openshell.port")
        self.assertEqual(done.returncode, 1, done.stderr)  # the usage line, not a crash
        self.assertIn("usage: python -m modules.openshell.port", done.stderr)
        self.assertNotIn("RuntimeWarning", done.stderr)
        self.assertNotIn("runpy", done.stderr)

    def test_the_package_names_still_import_and_the_port_loads_only_on_first_use(self):
        code = (
            "import sys\n"
            "import modules.openshell as m\n"
            "assert 'modules.openshell.port' not in sys.modules\n"
            "from modules.openshell import SUPPORTED_CLIS, build_h_agent_run_command, OpenShellClient, OpenShellReconciler\n"
            "assert 'modules.openshell.port' in sys.modules\n"
            "assert isinstance(SUPPORTED_CLIS, frozenset) and 'claude' in SUPPORTED_CLIS and callable(build_h_agent_run_command)\n"
            "from modules.openshell import port\n"
            "assert m.SUPPORTED_CLIS is port.SUPPORTED_CLIS and m.build_h_agent_run_command is port.build_h_agent_run_command\n"
            "assert {'SUPPORTED_CLIS', 'build_h_agent_run_command'} <= set(m.__all__) <= set(dir(m))\n"
            "try:\n    m.nope\nexcept AttributeError as exc:\n    assert 'nope' in str(exc)\n"
            "else:\n    raise SystemExit('unknown attribute did not raise')\n"
            "from modules.openshell import *\n"
            "assert SUPPORTED_CLIS and sandbox_name and workspace_name and short_name\n"
        )
        done = self.run_python(code=code)
        self.assertEqual(done.returncode, 0, done.stderr)

    def test_from_import_of_an_unknown_name_is_an_import_error(self):
        done = self.run_python(code="from modules.openshell import not_there")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("ImportError", done.stderr)


if __name__ == "__main__":
    unittest.main()
