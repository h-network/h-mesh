"""OpenShellReconciler self-heals sandboxes stuck in SANDBOX_PHASE_ERROR (bounded backoff), and
`modules.openshell` loads its port lazily so `python -m modules.openshell.port` starts without a runpy warning."""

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
    OpenShellReconciler, _failed_phase_ints, _is_failed_sandbox, _is_ready_sandbox, _ready_phase_ints, ownership_labels,
)
from test_openshell_reconciler import _FakeOpenShellClient, _RegistryFakeRedis

POD = "testpod"
TENANT = "testtenant"
PB = openshell_pb2


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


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

    def delete_sandbox(self, name):
        self.order.append("delete")
        if self.delete_error is not None:
            raise self.delete_error
        return super().delete_sandbox(name)

    def create_sandbox(self, name, **kwargs):
        self.order.append("create")
        if self.create_error is not None:
            raise self.create_error
        return super().create_sandbox(name, **kwargs)

    def exec_sandbox(self, sandbox_id, command, *, stdin=b"", env=None):
        self.exec_calls.append(sandbox_id)
        return SimpleNamespace(exit_code=0, stdout="", stderr="")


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
            pod=POD, tenant=TENANT, redis_url="redis://unused", image="img:1", policy={"run_as_user": "sandbox"}, clock=self.clock,
        )

    def enrol(self, agent="bob"):
        self.redis.hset(self.registry, agent, "openshell")

    def fail(self, agent="bob", phase=PB.SANDBOX_PHASE_ERROR):
        self.client.sandboxes[sandbox_name(agent)] = ref(agent, phase)

    def run_pass(self, **kwargs):
        return self.rec.reconcile_once(self.redis, self.client, **kwargs)

    def test_an_error_sandbox_is_deleted_recreated_reseeded_and_reported(self):
        for phase in (3, "error", "SANDBOX_PHASE_ERROR"):
            with self.subTest(phase=phase):
                self.setUp()
                self.enrol()
                self.fail(phase=phase)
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
        self.fail()
        self.rec._git_seeded.add("id-" + sandbox_name("bob"))  # the failed sandbox had been seeded
        self.run_pass()
        self.assertEqual(len(self.client.exec_calls), 1)

    def test_the_cluster_image_and_policy_are_used_not_the_defaults(self):
        self.enrol()
        self.fail()
        self.run_pass(cluster="dc-a", image="dc-image:2", policy={"run_as_group": "g"}, assignments={"bob": "dc-a"})
        (call,) = self.client.created_calls
        self.assertEqual((call["image"], call["kwargs"]), ("dc-image:2", {"run_as_group": "g"}))

    def test_a_paused_agent_is_not_recreated(self):
        self.enrol()
        self.fail()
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
                self.fail(phase=phase)
                summary = self.run_pass()
                self.assertEqual((summary["recreated"], summary["errors"]), ([], []))
                self.assertEqual((self.client.deleted, self.client.created_calls), ([], []))

    def test_backoff_is_immediate_then_10_20_40_80_160_300_capped(self):
        self.enrol()
        waits = []
        for attempt in range(8):
            self.fail()  # the recreated sandbox fails again
            self.assertEqual(self.run_pass()["recreated"], ["bob"], f"attempt {attempt}")
            start = self.clock.now
            _, next_allowed = self.rec._heal_backoff[(None, "bob")]
            waits.append(next_allowed - start)
            self.clock.now = next_allowed - 0.5  # just too early: nothing happens
            self.fail()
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
        self.fail()
        recreated = []
        for tick in range(12):  # a 5 s poll for a minute
            self.fail()
            recreated.append(len(self.run_pass()["recreated"]))
            self.clock.now += 5
        self.assertEqual(sum(recreated), 3)  # at 0 s, 10 s and 30 s (the next is due at 70 s)
        self.assertEqual(recreated[:7], [1, 0, 1, 0, 0, 0, 1])

    def test_backoff_resets_only_once_the_sandbox_has_stayed_healthy_past_its_wait(self):
        self.enrol()
        self.fail()
        self.run_pass()  # attempt 1: next one allowed in 10 s
        self.clock.now += 5
        summary = self.run_pass()  # the recreated sandbox is READY: inside the wait it must not reset
        self.assertEqual(summary["recreated"], [])
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1)
        self.fail()  # ... it died 2 s later: the 10 s wait still holds
        self.clock.now += 2
        self.assertEqual(self.run_pass()["recreated"], [])
        self.clock.now += 3
        self.assertEqual(self.run_pass()["recreated"], ["bob"])  # attempt 2
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 2)
        self.clock.now += 25  # healthy through the whole 20 s wait
        self.run_pass()
        self.assertNotIn((None, "bob"), self.rec._heal_backoff)
        self.fail()
        self.assertEqual(self.run_pass()["recreated"], ["bob"])  # the next failure starts over, immediately
        self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1)

    def test_a_slow_failing_sandbox_does_not_reset_the_backoff_but_a_ready_one_does(self):
        transitional = (PB.SANDBOX_PHASE_PROVISIONING, PB.SANDBOX_PHASE_STARTING, PB.SANDBOX_PHASE_UNKNOWN, PB.SANDBOX_PHASE_UNSPECIFIED,
                        PB.SANDBOX_PHASE_STOPPING, PB.SANDBOX_PHASE_DELETING, None)
        for phase in transitional:
            with self.subTest(phase=phase):
                self.setUp()
                self.enrol()
                self.fail()
                self.run_pass()  # attempt 1: the next one is due in 10 s
                self.client.sandboxes[sandbox_name("bob")] = ref("bob", phase)
                self.clock.now += 11  # the wait is over, but the sandbox only ever got as far as `phase`
                self.run_pass()
                self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 1, phase)
                self.fail()  # ... and then it fails: this is attempt 2, 20 s from now, not a fresh start
                self.assertEqual(self.run_pass()["recreated"], ["bob"])
                self.assertEqual(self.rec._heal_backoff[(None, "bob")][0], 2)
        self.setUp()
        self.enrol()
        self.fail()
        self.run_pass()
        self.client.sandboxes[sandbox_name("bob")] = ref("bob", PB.SANDBOX_PHASE_READY)
        self.clock.now += 11
        self.run_pass()
        self.assertNotIn((None, "bob"), self.rec._heal_backoff)  # READY after the wait: cleared
        for ready in (2, "ready", "SANDBOX_PHASE_READY"):
            self.setUp()
            self.enrol()
            self.fail()
            self.run_pass()
            self.client.sandboxes[sandbox_name("bob")] = ref("bob", ready)
            self.clock.now += 11
            self.run_pass()
            self.assertNotIn((None, "bob"), self.rec._heal_backoff, ready)

    def test_backoff_is_per_cluster_and_agent_and_is_pruned_when_the_agent_leaves(self):
        for agent in ("bob", "carol"):
            self.enrol(agent)
            self.fail(agent)
        self.run_pass(cluster=None)
        second = HealClient()
        for agent in ("bob", "carol"):
            second.sandboxes[sandbox_name(agent)] = ref(agent, PB.SANDBOX_PHASE_ERROR)
        self.assertEqual(self.rec.reconcile_once(self.redis, second, cluster="dc-a")["recreated"], ["bob", "carol"])  # not held back by the default's
        self.assertEqual(set(self.rec._heal_backoff), {(None, "bob"), (None, "carol"), ("dc-a", "bob"), ("dc-a", "carol")})
        self.redis.hdel(self.registry, "carol")
        self.run_pass(cluster=None)
        self.assertEqual({k for k in self.rec._heal_backoff if k[0] is None}, {(None, "bob")})
        self.assertIn(("dc-a", "carol"), self.rec._heal_backoff)  # another cluster's pass does not prune it
        self.rec.reconcile_once(self.redis, second, cluster="dc-a")
        self.assertEqual({k for k in self.rec._heal_backoff if k[0] == "dc-a"}, {("dc-a", "bob")})

    def test_a_delete_that_finds_nothing_goes_on_to_recreate(self):
        self.enrol()
        self.fail()
        self.client.delete_error = OpenShellNotFound("gone already")
        summary = self.run_pass()
        self.assertEqual((summary["recreated"], summary["errors"]), (["bob"], []))
        self.assertEqual(self.client.order, ["delete", "create"])

    def test_a_delete_that_cannot_reach_the_gateway_records_an_error_and_never_creates(self):
        self.enrol()
        self.fail()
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
        self.fail()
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
        self.fail()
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
        self.fail()
        self.run_pass(cluster=None)
        self.assertEqual(self.client.ensure_workspace_calls, 1)
        self.fail()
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
        self.fail()
        self.rec._clients[None] = (None, self.client)
        result = self.rec.reconcile_all(self.redis, environ={"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:1"})
        self.assertEqual(result["clusters"]["default"]["recreated"], ["bob"])
        self.assertEqual(result["errors"], [])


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
