"""Unit tests for operator OpenShell cluster CLI (`cluster-add`/`clusters`/`cluster-rm`),
`hire --cluster`, `status` cluster display, `ClusterSummary.error` schema wording,
and Watchdog remote OpenShell cluster & sandbox liveness monitoring (`kind: "sandbox"`).
"""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
H_APP = REPO_ROOT / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib import openshell_clusters
from modules.api import schemas as api_schemas
from modules.office import cli as office_cli
from modules.office import dispatcher
from modules.openshell.naming import sandbox_name
from modules.watchdog.service import Watchdog


class _FakeClusterRedis:
    """Minimal in-memory Redis implementing the hashes, keys, streams, and Lua ops used by clusters + watchdog."""

    def __init__(self) -> None:
        self.kv: dict[str, bytes] = {}
        self.hashes: dict[str, dict[bytes, bytes]] = {}
        self.lists: dict[str, list[bytes]] = {}
        self.streams: dict[str, list[tuple[str, dict[bytes, bytes]]]] = {}
        self._stream_seq = 0

    @staticmethod
    def _b(val) -> bytes:
        return val if isinstance(val, bytes) else str(val).encode("utf-8")

    def get(self, key: str):
        return self.kv.get(key)

    def set(self, key: str, value, **_kw):
        self.kv[key] = self._b(value)
        return True

    def hget(self, key: str, field):
        return self.hashes.get(key, {}).get(self._b(field))

    def hset(self, key: str, field, value):
        self.hashes.setdefault(key, {})[self._b(field)] = self._b(value)
        return 1

    def hdel(self, key: str, *fields):
        h = self.hashes.get(key, {})
        removed = 0
        for field in fields:
            if h.pop(self._b(field), None) is not None:
                removed += 1
        return removed

    def hexists(self, key: str, field) -> bool:
        return self._b(field) in self.hashes.get(key, {})

    def hkeys(self, key: str):
        return list(self.hashes.get(key, {}).keys())

    def hlen(self, key: str) -> int:
        return len(self.hashes.get(key, {}))

    def hgetall(self, key: str):
        return dict(self.hashes.get(key, {}))

    def llen(self, key: str) -> int:
        return len(self.lists.get(key, ()))

    def lrange(self, key: str, start: int, end: int):
        items = self.lists.get(key, [])
        if end == -1:
            return list(items[start:])
        return list(items[start : end + 1])

    def xadd(self, key: str, fields: dict, **_kw) -> str:
        self._stream_seq += 1
        entry_id = f"1700000000000-{self._stream_seq}"
        encoded = {self._b(k): self._b(v) for k, v in fields.items()}
        self.streams.setdefault(key, []).append((entry_id, encoded))
        return entry_id

    def eval(self, script: str, numkeys: int, *keys_and_args):
        keys = keys_and_args[:numkeys]
        args = keys_and_args[numkeys:]
        if "openshell cluster add" in script:
            clusters_key = keys[0]
            name, record_json, max_clusters = args[0], args[1], int(args[2])
            h = self.hashes.setdefault(clusters_key, {})
            if self._b(name) in h:
                return b"exists"
            if len(h) >= max_clusters:
                return b"limit"
            h[self._b(name)] = self._b(record_json)
            return b"ok"
        if "openshell cluster remove" in script:
            clusters_key, registry_key = keys[0], keys[1]
            name, agent_prefix, binding_suffix = args[0], args[1], args[2]
            h = self.hashes.get(clusters_key, {})
            if self._b(name) not in h:
                return b"unknown"
            for raw_agent, raw_pt in self.hashes.get(registry_key, {}).items():
                if raw_pt == b"openshell":
                    agent = raw_agent.decode("utf-8")
                    bound = self.kv.get(f"{agent_prefix}{agent}{binding_suffix}")
                    if bound == self._b(name):
                        return b"in_use"
            del h[self._b(name)]
            return b"ok"
        raise AssertionError(f"unexpected Lua script: {script[:60]}")


def _write_tls_material(root: Path) -> tuple[Path, Path, Path]:
    ca = root / "ca.pem"
    cert = root / "client.pem"
    key = root / "client.key"
    ca.write_text("-----BEGIN CERTIFICATE-----\nCA_BODY\n-----END CERTIFICATE-----\n", encoding="utf-8")
    cert.write_text("-----BEGIN CERTIFICATE-----\nCERT_BODY\n-----END CERTIFICATE-----\n", encoding="utf-8")
    key.write_text("-----BEGIN PRIVATE KEY-----\nSUPER_SECRET_PRIVATE_KEY_BYTES\n-----END PRIVATE KEY-----\n", encoding="utf-8")
    os.chmod(ca, 0o644)
    os.chmod(cert, 0o644)
    os.chmod(key, 0o600)
    return ca, cert, key


class ClusterCliTests(unittest.TestCase):
    def setUp(self):
        self.pod = "lab"
        self.tenant = "ops"
        self.r = _FakeClusterRedis()

    def _run_main(self, argv: list[str], *, env_extra: dict[str, str] | None = None):
        out, err = io.StringIO(), io.StringIO()
        env_patch = env_extra or {}
        with (
            patch.dict(os.environ, env_patch, clear=False),
            patch.object(office_cli, "_context", return_value=(self.r, self.pod, self.tenant, "pm")),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            try:
                dispatcher.main(argv)
                rc = 0
            except SystemExit as exc:
                rc = int(exc.code) if isinstance(exc.code, int) else 1
        return rc, out.getvalue(), err.getvalue()

    def test_cluster_add_list_remove_policy_file_guards_and_operator_only_gating(self):
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            ca, cert, key = _write_tls_material(tmp)
            policy_file = tmp / "policy.json"
            policy_file.write_text(
                json.dumps({"network_allow": {"api": [{"host": "api.anthropic.com", "port": 443}]}}),
                encoding="utf-8",
            )
            secret_token = "tok-never-echo-998877"

            # 1. Non-loopback plaintext refused before writing to Redis.
            rc_plain, _out, err_plain = self._run_main(
                ["cluster-add", "dc-plain", "--endpoint", "10.0.0.5:17670"]
            )
            self.assertEqual(rc_plain, 1)
            self.assertIn("tls_ca", err_plain)
            self.assertEqual(self.r.hlen(openshell_clusters.clusters_key(self.pod, self.tenant)), 0)

            # 2. --policy-file refuses symlinks (leaf and ancestor), FIFOs, and oversized files.
            sym_policy = tmp / "sym-policy.json"
            sym_policy.symlink_to(policy_file)
            rc_sym, _, err_sym = self._run_main(
                ["cluster-add", "dc-sym", "--endpoint", "127.0.0.1:17670", "--policy-file", str(sym_policy)]
            )
            self.assertEqual(rc_sym, 1)
            self.assertIn("symlink", err_sym.lower())

            sym_dir = tmp / "sym-dir"
            sym_dir.symlink_to(tmp)
            rc_pdir, _, err_pdir = self._run_main(
                ["cluster-add", "dc-pdir", "--endpoint", "127.0.0.1:17670", "--policy-file", str(sym_dir / "policy.json")]
            )
            self.assertEqual(rc_pdir, 1)
            self.assertIn("symlink", err_pdir.lower())

            fifo_policy = tmp / "fifo.json"
            os.mkfifo(fifo_policy, 0o600)
            rc_fifo, _, err_fifo = self._run_main(
                ["cluster-add", "dc-fifo", "--endpoint", "127.0.0.1:17670", "--policy-file", str(fifo_policy)]
            )
            self.assertEqual(rc_fifo, 1)
            self.assertIn("regular file", err_fifo.lower())

            big_policy = tmp / "big.json"
            big_policy.write_text("{" + " " * (openshell_clusters.MAX_POLICY_JSON + 10) + "}", encoding="utf-8")
            rc_big, _, err_big = self._run_main(
                ["cluster-add", "dc-big", "--endpoint", "127.0.0.1:17670", "--policy-file", str(big_policy)]
            )
            self.assertEqual(rc_big, 1)
            self.assertIn("maximum size", err_big.lower())

            # 3. Happy path remote mTLS cluster with --bearer-token-env & --policy-file (--json + secret redaction).
            rc_add, out_add, err_add = self._run_main(
                [
                    "cluster-add", "dc-a",
                    "--endpoint", "172.16.1.29:17670",
                    "--tls-ca", str(ca),
                    "--tls-cert", str(cert),
                    "--tls-key", str(key),
                    "--bearer-token-env", "OPENSHELL_CLUSTER_TOKEN_DCA",
                    "--image", "ghcr.io/example/sandbox:v1",
                    "--policy-file", str(policy_file),
                    "--description", "West DC",
                    "--json",
                ],
                env_extra={"OPENSHELL_CLUSTER_TOKEN_DCA": secret_token},
            )
            self.assertEqual(rc_add, 0, err_add)
            summary = json.loads(out_add)
            self.assertEqual(summary["name"], "dc-a")
            self.assertEqual(summary["endpoint"], "172.16.1.29:17670")
            self.assertEqual(summary["tls_mode"], "mtls")
            self.assertTrue(summary["has_bearer_token"])
            self.assertTrue(summary["has_policy"])
            self.assertEqual(summary["image"], "ghcr.io/example/sandbox:v1")
            self.assertEqual(summary["description"], "West DC")
            combined_out = out_add + err_add
            self.assertNotIn(secret_token, combined_out)
            self.assertNotIn("SUPER_SECRET_PRIVATE_KEY_BYTES", combined_out)
            self.assertNotIn(str(key), combined_out)

            # Add a second loopback cluster in human output mode + seed a corrupt row + bind an agent.
            rc_lb, out_lb, err_lb = self._run_main(
                ["cluster-add", "local-dev", "--endpoint", "127.0.0.1:17670"]
            )
            self.assertEqual(rc_lb, 0, err_lb)
            self.assertIn("added cluster local-dev", out_lb)
            self.assertIn("tls=plaintext-loopback", out_lb)

            self.r.hset(openshell_clusters.clusters_key(self.pod, self.tenant), "broken-row", "{not-json")
            self.r.hset(prefix(self.pod, self.tenant, resource="registry"), "worker-1", "openshell")
            self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "worker-1"), "dc-a")

            # 4. `h-mesh clusters` (table + --json) lists env default + registered + corrupt row without crashing.
            env_with_default = {
                "OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:17671",
                "OPENSHELL_CLUSTER_TOKEN_DCA": secret_token,
            }
            rc_ls_j, out_ls_j, err_ls_j = self._run_main(["clusters", "--json"], env_extra=env_with_default)
            self.assertEqual(rc_ls_j, 0, err_ls_j)
            rows = json.loads(out_ls_j)["clusters"]
            by_name = {row["name"]: row for row in rows}
            self.assertEqual(by_name["default"]["source"], "env")
            self.assertEqual(by_name["dc-a"]["agent_count"], 1)
            self.assertIs(by_name["broken-row"]["valid"], False)
            self.assertNotIn(secret_token, out_ls_j)

            rc_ls, out_ls, err_ls = self._run_main(["clusters"], env_extra=env_with_default)
            self.assertEqual(rc_ls, 0, err_ls)
            self.assertIn("default", out_ls)
            self.assertIn("dc-a", out_ls)
            self.assertIn("broken-row", out_ls)
            self.assertIn("invalid:", out_ls)
            self.assertNotIn(secret_token, out_ls)

            # 5. `cluster-rm` refuses "default" and refuses in-use clusters; succeeds once unbound.
            rc_rm_def, _, err_rm_def = self._run_main(["cluster-rm", "default"])
            self.assertEqual(rc_rm_def, 1)
            self.assertIn("default", err_rm_def)

            rc_rm_use, _, err_rm_use = self._run_main(["cluster-rm", "dc-a"])
            self.assertEqual(rc_rm_use, 1)
            self.assertIn("still has enrolled agents", err_rm_use)

            self.r.hdel(prefix(self.pod, self.tenant, resource="registry"), "worker-1")
            rc_rm_ok, out_rm_ok, err_rm_ok = self._run_main(["cluster-rm", "dc-a"])
            self.assertEqual(rc_rm_ok, 0, err_rm_ok)
            self.assertIn("removed cluster dc-a", out_rm_ok)

            # 6. Strictly operator-only: h-mesh-agent refuses all 3 with exit 2 for BOTH colleague and lead.
            for is_lead in (False, True):
                for cmd in ("cluster-add", "clusters", "cluster-rm"):
                    err_gate = io.StringIO()
                    with (
                        patch.object(office_cli, "_caller_is_lead", return_value=is_lead),
                        redirect_stderr(err_gate),
                    ):
                        with self.assertRaises(SystemExit) as sysex:
                            office_cli.agent_main([cmd])
                    self.assertEqual(sysex.exception.code, 2, (is_lead, cmd))
                    self.assertIn("operator-only command", err_gate.getvalue())
                    self.assertIn(f"h-mesh {cmd}", err_gate.getvalue())

    def test_hire_cluster_validation_status_display_and_schema_wording(self):
        # Register one valid loopback cluster.
        openshell_clusters.add_cluster(self.r, self.pod, self.tenant, "dc-east", {"endpoint": "127.0.0.1:17670"})
        sent: list[dict] = []

        def fake_send(_r, **kw):
            sent.append(kw)
            return "a" * 32

        with (
            patch.object(office_cli, "_context", return_value=(self.r, self.pod, self.tenant, "pm")),
            patch.object(office_cli, "send", side_effect=fake_send),
            patch.object(office_cli, "_await_hire_confirmation", return_value=("unknown", None)),
        ):
            # 1. `hire --port openshell --cluster dc-east` works via operator `h-mesh` AND lead `h-mesh-agent`.
            out1, err1 = io.StringIO(), io.StringIO()
            with redirect_stdout(out1), redirect_stderr(err1):
                dispatcher.main(["hire", "sbx-1", "--port", "openshell", "--cluster", "dc-east"])
            self.assertEqual(sent[-1]["kind"], "StartAgent")
            self.assertEqual(sent[-1]["payload"]["port_type"], "openshell")
            self.assertEqual(sent[-1]["payload"]["cluster"], "dc-east")

            out2, err2 = io.StringIO(), io.StringIO()
            with (
                patch.object(office_cli, "_caller_is_lead", return_value=True),
                redirect_stdout(out2),
                redirect_stderr(err2),
            ):
                office_cli.agent_main(["hire", "sbx-2", "--port", "openshell", "--cluster", "dc-east"])
            self.assertEqual(sent[-1]["payload"]["agent"], "sbx-2")
            self.assertEqual(sent[-1]["payload"]["cluster"], "dc-east")

            count_before = len(sent)
            # 2. `--cluster` rejected on non-openshell ports and for "default"/invalid names before send().
            for bad_argv in (
                ["hire", "w1", "--port", "tmux", "--cluster", "dc-east"],
                ["hire", "w1", "--port", "headless", "--cluster", "dc-east"],
                ["hire", "w1", "--headless", "--cluster", "dc-east"],
                ["hire", "w1", "--port", "openshell", "--cluster", "default"],
                ["hire", "w1", "--port", "openshell", "--cluster", "Bad Name"],
            ):
                err_b = io.StringIO()
                with redirect_stderr(err_b):
                    with self.assertRaises(SystemExit) as sysex:
                        office_cli.main(bad_argv)
                self.assertEqual(sysex.exception.code, office_cli._HIRE_USAGE_ERROR_EXIT, bad_argv)
            # Unknown cluster fails closed before send().
            err_u = io.StringIO()
            with redirect_stderr(err_u):
                with self.assertRaises(SystemExit) as sysex:
                    office_cli.main(["hire", "w1", "--port", "openshell", "--cluster", "no-such-cluster"])
            self.assertEqual(sysex.exception.code, 1)
            self.assertIn("unknown cluster", err_u.getvalue())
            self.assertEqual(len(sent), count_before)

        # 3. `status` displays bound cluster, default cluster, and corrupt binding cleanly.
        reg_key = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(reg_key, "sbx-bound", "openshell")
        self.r.hset(reg_key, "sbx-def", "openshell")
        self.r.hset(reg_key, "sbx-bad", "openshell")
        self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "sbx-bound"), "dc-east")
        self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "sbx-bad"), b"\xff\xfe")
        self.r.set(prefix(self.pod, self.tenant, agent="sbx-bound", resource="launch"), "claude")
        self.r.set(prefix(self.pod, self.tenant, agent="sbx-def", resource="launch"), "codex")

        rc_st, out_st, err_st = self._run_main(["status"])
        self.assertEqual(rc_st, 0, err_st)
        self.assertIn("sbx-bound", out_st)
        self.assertIn("cluster=dc-east", out_st)
        self.assertIn("sbx-def", out_st)
        self.assertIn("cluster=default", out_st)
        self.assertIn("sbx-bad", out_st)
        self.assertIn("cluster=(invalid)", out_st)

        # 4. PR #151 minor OpenAPI wording fix on ClusterSummary.error.
        err_field = api_schemas.ClusterSummary.model_fields["error"]
        self.assertEqual(err_field.description, "why a cluster is unusable; present only with `valid: false`")


class WatchdogSandboxLivenessTests(unittest.TestCase):
    def setUp(self):
        self.pod = "lab"
        self.tenant = "ops"
        self.r = _FakeClusterRedis()
        self.alerts: list[dict] = []

    def _make_watchdog(self, client_factory, *, grace: float = 15.0) -> Watchdog:
        wd = Watchdog(
            self.r,
            pod=self.pod,
            tenant=self.tenant,
            session_name=self.tenant,
            sandbox_rpc_timeout_seconds=2.5,
            sandbox_startup_grace_seconds=grace,
            openshell_client_factory=client_factory,
        )
        wd._alert = lambda record: self.alerts.append(dict(record))  # type: ignore[method-assign]
        return wd

    def _sbx(self, agent: str, phase) -> SimpleNamespace:
        return SimpleNamespace(name=sandbox_name(agent), status=SimpleNamespace(phase=phase))

    def test_cluster_unreachable_dedup_no_agent_spam_isolation_and_recovery(self):
        openshell_clusters.add_cluster(self.r, self.pod, self.tenant, "dc-bad", {"endpoint": "127.0.0.1:17670"})
        openshell_clusters.add_cluster(self.r, self.pod, self.tenant, "dc-good", {"endpoint": "127.0.0.1:17671"})
        # Also store a corrupt cluster row to verify `invalid_config` static reason.
        self.r.hset(openshell_clusters.clusters_key(self.pod, self.tenant), "dc-corrupt", "{bad-json")

        reg_key = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(reg_key, "a1", "openshell")
        self.r.hset(reg_key, "a2", "openshell")
        self.r.hset(reg_key, "g1", "openshell")
        self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "a1"), "dc-bad")
        self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "a2"), "dc-bad")
        self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "g1"), "dc-good")

        bad_up = [False]
        closed_clients: list[str] = []
        seen_timeouts: list[float] = []

        class _FakeClient:
            def __init__(self, cname: str):
                self.cname = cname

            def list_sandboxes(self):
                if self.cname == "dc-bad" and not bad_up[0]:
                    raise RuntimeError("gRPC failed: /etc/secret/client.key OPENSHELL_CLUSTER_TOKEN_SECRET leaked")
                if self.cname == "dc-bad":
                    return [self._ready("a1"), self._ready("a2")]
                return [self._ready("g1")]

            def _ready(self, ag: str):
                return SimpleNamespace(name=sandbox_name(ag), status=SimpleNamespace(phase=2))

            def close(self):
                closed_clients.append(self.cname)

        def factory(cname, _cfg, _ws, timeout):
            seen_timeouts.append(timeout)
            return _FakeClient(cname)

        wd = self._make_watchdog(factory, grace=0.0)
        t0 = datetime(2026, 12, 23, 21, 0, 0, tzinfo=timezone.utc)

        # Pass 1: dc-bad unreachable, dc-corrupt invalid_config, dc-good healthy (no alert for dc-good!).
        wd.check_sandboxes(now=t0, monotonic_now=100.0, environ={})
        self.assertEqual(seen_timeouts, [2.5, 2.5])
        self.assertEqual(sorted(closed_clients), ["dc-bad", "dc-good"])
        self.assertEqual(len(self.alerts), 2)
        by_cluster = {a["cluster"]: a for a in self.alerts}
        self.assertEqual(
            by_cluster["dc-bad"],
            {
                "v": 1,
                "ts": "2026-12-23T21:00:00.000Z",
                "kind": "sandbox",
                "cluster": "dc-bad",
                "status": "unreachable",
                "reason": "gateway_unavailable",
            },
        )
        self.assertEqual(
            by_cluster["dc-corrupt"],
            {
                "v": 1,
                "ts": "2026-12-23T21:00:00.000Z",
                "kind": "sandbox",
                "cluster": "dc-corrupt",
                "status": "unreachable",
                "reason": "invalid_config",
            },
        )
        # No secret/path/token name leaked, and ZERO per-agent spam for a1/a2 on unreachable dc-bad!
        dumped = json.dumps(self.alerts)
        self.assertNotIn("client.key", dumped)
        self.assertNotIn("OPENSHELL_CLUSTER_TOKEN_SECRET", dumped)
        self.assertFalse(any("agent" in a for a in self.alerts))

        # Pass 2 (unchanged): strictly deduplicated -> zero new alerts.
        self.alerts.clear()
        wd.check_sandboxes(now=t0, monotonic_now=130.0, environ={})
        self.assertEqual(self.alerts, [])

        # Pass 3: dc-bad recovers -> emits single cluster ready alert; dc-good still emits nothing.
        bad_up[0] = True
        wd.check_sandboxes(now=t0, monotonic_now=160.0, environ={})
        self.assertEqual(
            self.alerts,
            [
                {
                    "v": 1,
                    "ts": "2026-12-23T21:00:00.000Z",
                    "kind": "sandbox",
                    "cluster": "dc-bad",
                    "status": "ready",
                }
            ],
        )
        # Pass 4: stays healthy -> no duplicate ready alert.
        self.alerts.clear()
        wd.check_sandboxes(now=t0, monotonic_now=190.0, environ={})
        self.assertEqual(self.alerts, [])

        # Remove dc-corrupt -> stale dedup field pruned from sandbox.alerted.
        self.r.hdel(openshell_clusters.clusters_key(self.pod, self.tenant), "dc-corrupt")
        wd.check_sandboxes(now=t0, monotonic_now=220.0, environ={})
        alerted_key = prefix(self.pod, self.tenant, resource="sandbox.alerted")
        self.assertIsNone(self.r.hget(alerted_key, "cluster:dc-corrupt"))

    def test_sandbox_missing_grace_not_ready_recovery_stale_pruning_and_background_thread(self):
        openshell_clusters.add_cluster(self.r, self.pod, self.tenant, "dc-a", {"endpoint": "127.0.0.1:17670"})
        reg_key = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(reg_key, "w-miss", "openshell")
        self.r.hset(reg_key, "w-stop", "openshell")
        self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "w-miss"), "dc-a")
        self.r.set(openshell_clusters.binding_key(self.pod, self.tenant, "w-stop"), "dc-a")

        sandboxes_state: list = [self._sbx("w-stop", "stopped")]

        class _ListClient:
            def list_sandboxes(self):
                return list(sandboxes_state)

            def close(self):
                pass

        wd = self._make_watchdog(lambda *_a: _ListClient(), grace=15.0)
        t0 = datetime(2026, 12, 23, 21, 5, 0, tzinfo=timezone.utc)

        # Pass 1 (t=100): w-miss is within 15s grace (no alert!), w-stop is stopped -> alerts not_ready immediately.
        wd.check_sandboxes(now=t0, monotonic_now=100.0, environ={})
        self.assertEqual(
            self.alerts,
            [
                {
                    "v": 1,
                    "ts": "2026-12-23T21:05:00.000Z",
                    "kind": "sandbox",
                    "cluster": "dc-a",
                    "agent": "w-stop",
                    "status": "unready",
                    "reason": "not_ready",
                }
            ],
        )

        # Pass 2 (t=110, still < 15s grace): still no missing alert, and w-stop deduplicated.
        self.alerts.clear()
        wd.check_sandboxes(now=t0, monotonic_now=110.0, environ={})
        self.assertEqual(self.alerts, [])

        # Pass 3 (t=120, >= 15s grace elapsed): w-miss now emits `missing`.
        wd.check_sandboxes(now=t0, monotonic_now=120.0, environ={})
        self.assertEqual(
            self.alerts,
            [
                {
                    "v": 1,
                    "ts": "2026-12-23T21:05:00.000Z",
                    "kind": "sandbox",
                    "cluster": "dc-a",
                    "agent": "w-miss",
                    "status": "unready",
                    "reason": "missing",
                }
            ],
        )

        # Pass 4: both sandboxes become READY -> both emit single `ready` recovery alert.
        self.alerts.clear()
        sandboxes_state[:] = [self._sbx("w-miss", 2), self._sbx("w-stop", "ready")]
        wd.check_sandboxes(now=t0, monotonic_now=150.0, environ={})
        self.assertEqual(len(self.alerts), 2)
        self.assertEqual({a["agent"] for a in self.alerts}, {"w-miss", "w-stop"})
        self.assertTrue(all(a["status"] == "ready" and "reason" not in a for a in self.alerts))

        # Stale agent field pruned when agent retires.
        alerted_key = prefix(self.pod, self.tenant, resource="sandbox.alerted")
        self.r.hset(alerted_key, "agent:dc-a:retired-bot", "unready:missing")
        wd.check_sandboxes(now=t0, monotonic_now=180.0, environ={})
        self.assertIsNone(self.r.hget(alerted_key, "agent:dc-a:retired-bot"))

        # Non-overlapping background thread skips while an in-flight probe is running, and stop_sandbox_monitor joins cleanly.
        entered = threading.Event()
        release = threading.Event()

        class _SlowClient:
            def list_sandboxes(self):
                entered.set()
                release.wait(timeout=5.0)
                return list(sandboxes_state)

            def close(self):
                pass

        wd_bg = self._make_watchdog(lambda *_a: _SlowClient(), grace=0.0)
        self.assertTrue(wd_bg.trigger_sandbox_check())
        self.assertTrue(entered.wait(timeout=2.0))
        # Second trigger while first is in flight is skipped cleanly (no pile-up).
        self.assertFalse(wd_bg.trigger_sandbox_check())
        release.set()
        wd_bg.stop_sandbox_monitor(timeout=3.0)
        self.assertFalse(wd_bg.trigger_sandbox_check())


if __name__ == "__main__":
    unittest.main()
