import base64
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import grpc
from openshell import ExecResult
from openshell._proto import openshell_pb2

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

from core.keys import prefix
from modules.openshell.client import (
    OpenShellClient,
    OpenShellNotFound,
    OpenShellUnavailable,
)
from modules.openshell.naming import sandbox_name
from modules.openshell.reconciler import (
    LABEL_AGENT,
    LABEL_MANAGED_BY,
    LABEL_MANAGED_BY_VALUE,
    LABEL_POD,
    LABEL_TENANT,
    OpenShellReconciler,
    ownership_labels,
    parse_policy_json,
)
from services.daemons import (
    DAEMON_MODULES,
    OPTIONAL_DAEMON_MODULES,
    enabled_daemon_modules,
)
from test_tmux_port import FakeRedis

POD = "testpod"
TENANT = "testtenant"


class _RegistryFakeRedis(FakeRedis):
    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))


class _FakeOpenShellClient:
    def __init__(self):
        self.ensure_workspace_calls = 0
        self.ensure_workspace_error: Exception | None = None
        self.sandboxes: dict[str, SimpleNamespace] = {}
        self.created_calls: list[dict] = []
        self.started: list[str] = []
        self.deleted: list[str] = []
        self.lookup_errors: dict[str, Exception] = {}

    def ensure_workspace(self) -> None:
        self.ensure_workspace_calls += 1
        if self.ensure_workspace_error is not None:
            raise self.ensure_workspace_error

    def get_sandbox(self, name: str):
        if name in self.lookup_errors:
            raise self.lookup_errors[name]
        if name not in self.sandboxes:
            raise OpenShellNotFound(f"not found: {name}")
        return self.sandboxes[name]

    def create_sandbox(
        self,
        name: str,
        *,
        image: str | None = None,
        labels: dict[str, str] | None = None,
        environment: dict[str, str] | None = None,
        **kwargs,
    ):
        self.created_calls.append(
            {
                "name": name,
                "image": image,
                "labels": dict(labels or {}),
                "environment": environment,
                "kwargs": dict(kwargs),
            }
        )
        ref = SimpleNamespace(
            id=f"id-{name}",
            name=name,
            labels=dict(labels or {}),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.sandboxes[name] = ref
        return ref

    def start_sandbox(self, name: str):
        self.started.append(name)
        ref = self.sandboxes[name]
        ref.status = SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY)
        return ref

    def list_sandboxes(self):
        return list(self.sandboxes.values())

    def delete_sandbox(self, name: str):
        self.deleted.append(name)
        self.sandboxes.pop(name, None)
        return True

    def close(self) -> None:
        pass


class _NotFoundRpcError(grpc.RpcError, grpc.Call):
    def code(self):
        return grpc.StatusCode.NOT_FOUND

    def details(self):
        return "not found"

    def initial_metadata(self):
        return ()

    def trailing_metadata(self):
        return ()

    def is_active(self):
        return False

    def time_remaining(self):
        return None

    def cancel(self):
        return False

    def add_callback(self, callback):
        return False


class OpenShellReconcilerTests(unittest.TestCase):
    def setUp(self):
        self.redis = _RegistryFakeRedis()
        self.registry = prefix(POD, TENANT, resource="registry")
        self.client = _FakeOpenShellClient()

    def test_ensure_workspace_once_and_create_missing_sandboxes(self):
        self.redis.hset(self.registry, "alice", "tmux")
        self.redis.hset(self.registry, "sbx-bob", "openshell")
        self.redis.hset(self.registry, "worker", "headless")

        rec = OpenShellReconciler(
            pod=POD,
            tenant=TENANT,
            redis_url="redis://unused",
            image="ghcr.io/h-network/h-agent-sandbox:latest",
        )
        first = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(first["created"], ["sbx-bob"])
        self.assertEqual(first["started"], [])
        self.assertEqual(first["deleted"], [])
        self.assertEqual(first["errors"], [])
        self.assertEqual(self.client.ensure_workspace_calls, 1)
        self.assertEqual(len(self.client.created_calls), 1)
        created = self.client.created_calls[0]
        self.assertEqual(created["name"], sandbox_name("sbx-bob"))
        self.assertEqual(created["image"], "ghcr.io/h-network/h-agent-sandbox:latest")
        self.assertEqual(
            created["labels"], ownership_labels(POD, TENANT, "sbx-bob")
        )
        self.assertIsNone(created["environment"])

        # Second pass is idempotent: ensure_workspace not repeated, nothing recreated.
        second = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(self.client.ensure_workspace_calls, 1)
        self.assertEqual(second["created"], [])
        self.assertEqual(second["deleted"], [])

    def test_starts_stopped_or_suspended_sandbox_unless_paused(self):
        self.redis.hset(self.registry, "bob", "openshell")
        self.redis.hset(self.registry, "carol", "openshell")
        self.redis.hset(self.registry, "dave", "openshell")
        self.redis.set(prefix(POD, TENANT, agent="dave", resource="paused"), 1)

        self.client.sandboxes[sandbox_name("bob")] = SimpleNamespace(
            id="id-bob",
            name=sandbox_name("bob"),
            labels=ownership_labels(POD, TENANT, "bob"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_STOPPED),
        )
        self.client.sandboxes[sandbox_name("carol")] = SimpleNamespace(
            id="id-carol",
            name=sandbox_name("carol"),
            labels=ownership_labels(POD, TENANT, "carol"),
            status=SimpleNamespace(phase="SUSPENDED"),
        )
        self.client.sandboxes[sandbox_name("dave")] = SimpleNamespace(
            id="id-dave",
            name=sandbox_name("dave"),
            labels=ownership_labels(POD, TENANT, "dave"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_STOPPED),
        )

        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")
        summary = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(summary["started"], ["bob", "carol"])
        self.assertEqual(
            self.client.started, [sandbox_name("bob"), sandbox_name("carol")]
        )
        self.assertNotIn(sandbox_name("dave"), self.client.started)

    def test_deletes_only_retired_sandboxes_owned_by_this_pod_and_tenant(self):
        self.redis.hset(self.registry, "active", "openshell")
        self.redis.hset(self.registry, "switched-to-tmux", "tmux")

        self.client.sandboxes["active"] = SimpleNamespace(
            id="id-active",
            name="active",
            labels=ownership_labels(POD, TENANT, "active"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.client.sandboxes["retired"] = SimpleNamespace(
            id="id-retired",
            name="retired",
            labels=ownership_labels(POD, TENANT, "retired"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.client.sandboxes[sandbox_name("switched-to-tmux")] = SimpleNamespace(
            id="id-switched",
            name=sandbox_name("switched-to-tmux"),
            labels=ownership_labels(POD, TENANT, "switched-to-tmux"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        # Foreign pod, foreign tenant, and unmanaged manual sandboxes MUST survive.
        self.client.sandboxes["other-pod"] = SimpleNamespace(
            id="id-op",
            name="other-pod",
            labels=ownership_labels("otherpod", TENANT, "retired"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.client.sandboxes["other-tenant"] = SimpleNamespace(
            id="id-ot",
            name="other-tenant",
            labels=ownership_labels(POD, "othertenant", "retired"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.client.sandboxes["manual"] = SimpleNamespace(
            id="id-manual",
            name="manual",
            labels={LABEL_POD: POD, LABEL_TENANT: TENANT, LABEL_AGENT: "retired"},
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )

        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")
        summary = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(sorted(summary["deleted"]), ["retired", "switched-to-tmux"])
        self.assertIn("active", self.client.sandboxes)
        self.assertIn("other-pod", self.client.sandboxes)
        self.assertIn("other-tenant", self.client.sandboxes)
        self.assertIn("manual", self.client.sandboxes)
        self.assertNotIn("retired", self.client.sandboxes)
        self.assertNotIn(sandbox_name("switched-to-tmux"), self.client.sandboxes)

    def test_long_agent_name_reconciles_via_full_agent_label(self):
        long_agent = "very-long-openshell-agent-name-over-nineteen-chars"
        self.redis.hset(self.registry, long_agent, "openshell")
        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")

        s1 = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(s1["created"], [long_agent])
        sbx = self.client.sandboxes[sandbox_name(long_agent)]
        self.assertEqual(sbx.labels[LABEL_AGENT], long_agent)
        self.assertEqual(sbx.labels[LABEL_MANAGED_BY], LABEL_MANAGED_BY_VALUE)

        # Still enrolled -> kept.
        s2 = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(s2["deleted"], [])
        self.assertIn(sandbox_name(long_agent), self.client.sandboxes)

        # Retired -> deleted cleanly.
        self.redis.hdel(self.registry, long_agent)
        s3 = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(s3["deleted"], [long_agent])
        self.assertNotIn(sandbox_name(long_agent), self.client.sandboxes)

    def test_transient_lookup_error_does_not_recreate(self):
        self.redis.hset(self.registry, "flaky", "openshell")
        self.redis.hset(self.registry, "healthy", "openshell")
        self.client.lookup_errors[sandbox_name("flaky")] = OpenShellUnavailable(
            "deadline exceeded"
        )

        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")
        summary = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(summary["created"], ["healthy"])
        self.assertEqual(len(summary["errors"]), 1)
        self.assertIn("flaky", summary["errors"][0])

    def test_ensure_workspace_failure_fails_closed_and_retries(self):
        self.client.sandboxes["orphan"] = SimpleNamespace(
            id="id-orphan",
            name="orphan",
            labels=ownership_labels(POD, TENANT, "orphan"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.client.ensure_workspace_error = OpenShellUnavailable("gateway down")

        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")
        s1 = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(len(s1["errors"]), 1)
        self.assertEqual(s1["deleted"], [])
        self.assertIn("orphan", self.client.sandboxes)

        # Once gateway recovers, workspace is ensured and orphan is cleaned up.
        self.client.ensure_workspace_error = None
        s2 = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(self.client.ensure_workspace_calls, 2)
        self.assertEqual(s2["deleted"], ["orphan"])

    def test_policy_json_parsing_and_forwarding(self):
        raw_policy = json.dumps(
            {
                "run_as_user": "sandbox",
                "network_allow": {
                    "api": [{"host": "api.anthropic.com", "port": 443, "protocol": "https"}]
                },
            }
        )
        policy = parse_policy_json(raw_policy)
        self.redis.hset(self.registry, "pol-agent", "openshell")
        rec = OpenShellReconciler(
            pod=POD, tenant=TENANT, redis_url="redis://unused", policy=policy
        )
        rec.reconcile_once(self.redis, self.client)
        self.assertEqual(self.client.created_calls[0]["kwargs"], policy)

        self.assertEqual(parse_policy_json(None), {})
        self.assertEqual(parse_policy_json("   "), {})
        with self.assertRaises(ValueError):
            parse_policy_json("{bad json")
        with self.assertRaises(ValueError):
            parse_policy_json('["not", "an", "object"]')
        with self.assertRaises(ValueError):
            parse_policy_json('{"environment": {"SECRET": "nope"}}')

    def test_client_not_found_image_template_and_pager_list(self):
        fake_sbx_client = MagicMock()
        fake_ws_client = MagicMock()
        fake_sbx_client.get.side_effect = _NotFoundRpcError()
        fake_sbx_client.wait_ready.return_value = SimpleNamespace(id="sbx-created")
        fake_sbx_client.list.return_value = iter([SimpleNamespace(name="a")])

        client = OpenShellClient(
            "pod-tenant",
            sandbox_client=fake_sbx_client,
            workspace_client=fake_ws_client,
        )
        with self.assertRaises(OpenShellNotFound):
            client.get_sandbox("missing")

        client.create_sandbox(
            "worker",
            image="ghcr.io/h-network/h-agent-sandbox:v1",
            labels={"k": "v"},
        )
        spec = fake_sbx_client.create.call_args.kwargs["spec"]
        self.assertEqual(spec.template.image, "ghcr.io/h-network/h-agent-sandbox:v1")
        self.assertEqual(fake_sbx_client.create.call_args.kwargs["labels"], {"k": "v"})

        listed = client.list_sandboxes(limit=50)
        self.assertEqual([s.name for s in listed], ["a"])
        fake_sbx_client.list.assert_called_once_with(
            workspace="pod-tenant", page_size=50, label_selector=None
        )

    def test_daemons_enables_openshell_reconciler_only_when_endpoint_configured(self):
        self.assertNotIn("openshell_reconciler", enabled_daemon_modules({}))
        self.assertNotIn(
            "openshell_reconciler",
            enabled_daemon_modules({"OPENSHELL_GATEWAY_ENDPOINT": "   "}),
        )
        modules = enabled_daemon_modules(
            {"OPENSHELL_GATEWAY_ENDPOINT": "https://openshell.local:443"}
        )
        self.assertEqual(
            set(modules), set(DAEMON_MODULES) | {"openshell_reconciler"}
        )
        self.assertEqual(
            modules["openshell_reconciler"],
            OPTIONAL_DAEMON_MODULES["openshell_reconciler"],
        )

    def test_refuses_to_start_stopped_sandbox_with_missing_or_mismatched_labels(self):
        self.redis.hset(self.registry, "bob", "openshell")
        self.redis.hset(self.registry, "carol", "openshell")
        self.redis.hset(self.registry, "erin", "openshell")
        self.redis.hset(self.registry, "frank", "openshell")

        # Same-named stopped sandbox with NO ownership labels
        self.client.sandboxes[sandbox_name("bob")] = SimpleNamespace(
            id="id-bob-unowned",
            name=sandbox_name("bob"),
            labels={},
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_STOPPED),
        )
        # Same-named stopped sandbox owned by a different tenant
        self.client.sandboxes[sandbox_name("carol")] = SimpleNamespace(
            id="id-carol-foreign",
            name=sandbox_name("carol"),
            labels=ownership_labels(POD, "othertenant", "carol"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_STOPPED),
        )
        # Correct ownership labels, but ref.name is None
        self.client.sandboxes[sandbox_name("erin")] = SimpleNamespace(
            id="id-erin-none-name",
            name=None,
            labels=ownership_labels(POD, TENANT, "erin"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_STOPPED),
        )
        # Correct ownership labels, but .name attribute is absent altogether
        self.client.sandboxes[sandbox_name("frank")] = SimpleNamespace(
            id="id-frank-absent-name",
            labels=ownership_labels(POD, TENANT, "frank"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_STOPPED),
        )

        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")
        summary = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(summary["started"], [])
        self.assertEqual(self.client.started, [])
        self.assertEqual(len(summary["errors"]), 4)

    def test_delete_skips_missing_name_mismatched_name_and_replaced_refs(self):
        # 1. Listed sandbox carries ownership labels for retired agent "ghost"
        #    but lacks a real .name — must NOT fall back to derived name and
        #    must NOT delete an existing same-named sandbox.
        missing_name_entry = SimpleNamespace(
            id="id-missing-name",
            name="",
            labels=ownership_labels(POD, TENANT, "ghost"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        # 2. Listed sandbox claims retired agent "old" but its actual .name
        #    does not match sandbox_name("old").
        mismatched_name_entry = SimpleNamespace(
            id="id-mismatch",
            name="unrelated-sandbox",
            labels=ownership_labels(POD, TENANT, "old"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        # 3. Listed sandbox matches retired agent "replaced", but between
        #    list_sandboxes() and get_sandbox() the live sandbox with that
        #    name was replaced by a different id / different owner.
        listed_stale = SimpleNamespace(
            id="id-old-instance",
            name=sandbox_name("replaced"),
            labels=ownership_labels(POD, TENANT, "replaced"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        live_replacement = SimpleNamespace(
            id="id-new-instance",
            name=sandbox_name("replaced"),
            labels=ownership_labels(POD, "othertenant", "replaced"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.client.sandboxes[sandbox_name("ghost")] = SimpleNamespace(
            id="id-innocent-ghost",
            name=sandbox_name("ghost"),
            labels={},
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_READY),
        )
        self.client.sandboxes[sandbox_name("replaced")] = live_replacement
        self.client.list_sandboxes = lambda: [
            missing_name_entry,
            mismatched_name_entry,
            listed_stale,
        ]

        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")
        summary = rec.reconcile_once(self.redis, self.client)
        self.assertEqual(summary["deleted"], [])
        self.assertEqual(self.client.deleted, [])
        self.assertEqual(len(summary["errors"]), 3)
        self.assertIn(sandbox_name("ghost"), self.client.sandboxes)
        self.assertIn(sandbox_name("replaced"), self.client.sandboxes)

    def test_reconciler_seeds_sandbox_git_identity_once_per_sandbox_id(self):
        class _ExecFakeClient(_FakeOpenShellClient):
            def __init__(self):
                super().__init__()
                self.exec_calls: list[dict] = []
                self.next_exec_results: list[object] = []
                self._seq = 0

            def create_sandbox(self, name, *, image=None, labels=None, environment=None, **kwargs):
                ref = super().create_sandbox(
                    name, image=image, labels=labels, environment=environment, **kwargs
                )
                self._seq += 1
                ref.id = f"id-{name}-{self._seq}"
                return ref

            def exec_sandbox(self, sandbox_id, command, *, stdin=b"", env=None):
                self.exec_calls.append(
                    {
                        "sandbox_id": sandbox_id,
                        "command": list(command),
                        "stdin": stdin,
                        "env": env,
                    }
                )
                if self.next_exec_results:
                    nxt = self.next_exec_results.pop(0)
                    if isinstance(nxt, Exception):
                        raise nxt
                    return nxt
                return ExecResult(0, "", "")

        client = _ExecFakeClient()
        # First seed fails transiently on create; second pass retries and succeeds; create env remains empty.
        client.next_exec_results = [ExecResult(1, "", "transient seed failure"), ExecResult(0, "", "")]
        self.redis.hset(self.registry, "sbx-bob", "openshell")
        rec = OpenShellReconciler(pod=POD, tenant=TENANT, redis_url="redis://unused")

        rec.reconcile_once(self.redis, client)
        self.assertIsNone(client.created_calls[0]["environment"])
        self.assertEqual(len(client.exec_calls), 1)
        # Retry on next pass recovers and caches sandbox id.
        rec.reconcile_once(self.redis, client)
        self.assertEqual(len(client.exec_calls), 2)
        call = client.exec_calls[1]
        self.assertEqual(call["sandbox_id"], "id-sbx-bob-1")
        self.assertEqual(call["command"][-2:], ["/sandbox/.h-mesh/git", "/sandbox/.h-mesh/git/sbx-bob.gitconfig"])
        decoded = base64.b64decode(call["stdin"]).decode("utf-8")
        self.assertIn("name = sbx-bob", decoded)
        self.assertIn("email = 116771890+h-network@users.noreply.github.com", decoded)
        self.assertIn("[include]\n\tpath = /etc/gitconfig", decoded)
        self.assertLess(decoded.index("[user]"), decoded.index("[include]"))

        # Third pass on same sandbox id does not re-seed.
        rec.reconcile_once(self.redis, client)
        self.assertEqual(len(client.exec_calls), 2)

        # Retire, delete, and re-hire -> new sandbox id gets seeded again.
        self.redis.hdel(self.registry, "sbx-bob")
        rec.reconcile_once(self.redis, client)
        self.redis.hset(self.registry, "sbx-bob", "openshell")
        rec.reconcile_once(self.redis, client)
        self.assertEqual(len(client.exec_calls), 3)
        self.assertEqual(client.exec_calls[2]["sandbox_id"], "id-sbx-bob-2")

        # Stopped + paused sandbox is not exec'd until unpaused and started.
        self.redis.hset(self.registry, "carol", "openshell")
        self.redis.set(prefix(POD, TENANT, agent="carol", resource="paused"), 1)
        client.sandboxes[sandbox_name("carol")] = SimpleNamespace(
            id="id-carol-stopped",
            name=sandbox_name("carol"),
            labels=ownership_labels(POD, TENANT, "carol"),
            status=SimpleNamespace(phase=openshell_pb2.SANDBOX_PHASE_STOPPED),
        )
        rec.reconcile_once(self.redis, client)
        self.assertEqual(len(client.exec_calls), 3)

        self.redis.kv.pop(prefix(POD, TENANT, agent="carol", resource="paused"), None)
        rec.reconcile_once(self.redis, client)
        self.assertEqual(len(client.exec_calls), 4)
        self.assertEqual(client.exec_calls[3]["sandbox_id"], "id-carol-stopped")
        self.assertEqual(
            client.exec_calls[3]["command"][-1],
            "/sandbox/.h-mesh/git/carol.gitconfig",
        )


class StoppedPhaseGuardTests(unittest.TestCase):
    """`SANDBOX_PHASE_SUSPENDED` is absent from openshell 0.0.116: that must not break the import."""

    def test_a_proto_without_suspended_is_skipped_not_an_error(self):
        from modules.openshell.reconciler import _stopped_phase_ints

        self.assertEqual(_stopped_phase_ints(SimpleNamespace(SANDBOX_PHASE_STOPPED=7)), frozenset({7}))
        both = SimpleNamespace(SANDBOX_PHASE_STOPPED=7, SANDBOX_PHASE_SUSPENDED=9)
        self.assertEqual(_stopped_phase_ints(both), frozenset({7, 9}))
        self.assertEqual(_stopped_phase_ints(SimpleNamespace()), frozenset())

    def test_the_installed_proto_yields_exactly_the_stopped_phases_it_defines(self):
        from modules.openshell.reconciler import _STOPPED_PHASE_INTS

        expected = {
            getattr(openshell_pb2, name)
            for name in ("SANDBOX_PHASE_STOPPED", "SANDBOX_PHASE_SUSPENDED")
            if hasattr(openshell_pb2, name)
        }
        self.assertTrue(expected)
        self.assertEqual(_STOPPED_PHASE_INTS, expected)


if __name__ == "__main__":
    unittest.main()
