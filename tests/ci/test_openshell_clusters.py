"""Named remote OpenShell clusters: the registry (`lib/openshell_clusters.py`), the per-agent binding
(StartAgent / StopAgent), the multi-cluster reconciler, the port's strict routing and `OpenShellClient.from_cluster`.
The pure validation tests need no Redis; the rest run on a real Redis in a throwaway tenant (REDIS_URL)."""

import contextlib
import io
import json
import os
import socket
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
for path in (str(H_APP), str(Path(__file__).resolve().parents[1]), str(Path(__file__).resolve().parent)):
    if path not in sys.path:
        sys.path.insert(0, path)

from _office_redis_helper import isolated_office_redis
import grpc
from openshell import Page, Pager
from openshell._proto import openshell_pb2

from core.channels import send
from core.envelope import build, encode, parse
from core.keys import incarnation_key, prefix
from lib import openshell_clusters as oc
from lib.agentlifecycle.lifecycle import (
    ProvableLifecycleRejection, _PUBLISH_HEADLESS_MEMBERSHIP_LUA, start_agent, stop_agent,
)
from modules.openshell import client as client_module
from modules.openshell import port as port_module
from modules.openshell import reconciler as reconciler_module
from modules.openshell.client import OpenShellClient, OpenShellNotFound, OpenShellUnavailable
from modules.openshell.naming import sandbox_name
from modules.openshell.port import deliver_openshell
from modules.openshell.reconciler import OpenShellReconciler, ownership_labels
from services import daemons

POD = "acme"
DEEP_JSON = '{"a":' + "[" * 8000 + "]" * 8000 + "}"  # the deepest a 16 KiB policy can be
DEEPER_JSON = '{"a":' + "[" * 20000 + "]" * 20000 + "}"  # past the parser's recursion limit (RecursionError)


def _record(**overrides):
    base = {"endpoint": "127.0.0.1:50051"}
    base.update(overrides)
    return base


class EndpointTests(unittest.TestCase):
    def test_host_port_and_https_forms_normalize_to_what_the_sdk_dials(self):
        for raw, expected in (
            ("127.0.0.1:50051", "127.0.0.1:50051"),
            ("GW.Example.COM:8443", "gw.example.com:8443"),
            ("[::1]:50051", "[::1]:50051"),
            ("[0:0:0:0:0:0:0:1]:50051", "[::1]:50051"),
            ("localhost:1", "localhost:1"),
            ("10.1.2.3:65535", "10.1.2.3:65535"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(oc.normalize_endpoint(raw), expected)

    def test_a_url_scheme_is_refused_with_a_message_naming_the_bare_form(self):
        for raw in ("https://172.16.1.29:17670", "http://127.0.0.1:50051"):
            with self.assertRaisesRegex(oc.ClusterError, "bare host:port"):
                oc.normalize_endpoint(raw)

    def test_everything_else_is_refused(self):
        for raw in (
            "", None, 5, "host", "host:", "host:0", "host:65536", "host:-1", "host:1x", "host:١٢",
            "http://host:80", "https://gw.example.com:443", "HTTPS://gw.example.com:443", "ftp://host:1", "grpc://host:1", "user@host:1", "user:pw@host:1", "host:1/path",
            "host:1?x=1", "host:1#frag", "host :1", "ho st:1", "host:1\n", "host\x00:1", "ho\\st:1", "-host:1", "host-:1",
            "::1:50051", "[::1:50051", "[zz]:1", "999.1.1.1:1", "1.2.3:1", "a" * 300 + ":1", "ünï.example:1",
        ):
            with self.subTest(raw=raw):
                with self.assertRaises(oc.ClusterError) as caught:
                    oc.normalize_endpoint(raw)
                self.assertEqual(caught.exception.code, "invalid")


class RecordTests(unittest.TestCase):
    def test_a_minimal_loopback_record_is_plaintext_and_valid(self):
        config = oc.parse_record("lab", _record())
        self.assertEqual((config.endpoint, config.tls_mode, config.loopback), ("127.0.0.1:50051", "plaintext-loopback", True))

    def test_plaintext_is_for_literal_loopback_only(self):
        for host in ("127.0.0.1", "localhost", "[::1]"):
            self.assertTrue(oc.parse_record("lab", _record(endpoint=f"{host}:1")).loopback, host)
        for host in ("127.0.0.2", "10.0.0.5", "gw.example.com", "0.0.0.0", "[::2]", "localhost.example.com"):
            with self.subTest(host=host):
                with self.assertRaisesRegex(oc.ClusterError, "requires TLS"):
                    oc.parse_record("lab", _record(endpoint=f"{host}:1"))

    def test_a_remote_endpoint_with_a_ca_is_tls_and_with_a_client_pair_is_mtls(self):
        remote = _record(endpoint="gw.example.com:443", tls_ca="/etc/h/ca.pem")
        self.assertEqual(oc.parse_record("lab", remote).tls_mode, "tls")
        mtls = oc.parse_record("lab", {**remote, "tls_cert": "/etc/h/c.pem", "tls_key": "/etc/h/k.pem"})
        self.assertEqual(mtls.tls_mode, "mtls")

    def test_half_configured_mtls_is_refused_either_way(self):
        remote = _record(endpoint="gw.example.com:443", tls_ca="/etc/h/ca.pem")
        for extra in ({"tls_cert": "/etc/h/c.pem"}, {"tls_key": "/etc/h/k.pem"}):
            with self.subTest(extra=extra):
                with self.assertRaisesRegex(oc.ClusterError, "together"):
                    oc.parse_record("lab", {**remote, **extra})
        with self.assertRaisesRegex(oc.ClusterError, "together"):
            oc.parse_record("lab", _record(tls_cert="/etc/h/c.pem"))  # even on loopback

    def test_a_client_pair_without_a_ca_is_not_enough_for_a_remote_endpoint(self):
        with self.assertRaisesRegex(oc.ClusterError, "requires TLS"):
            oc.parse_record("lab", _record(endpoint="gw.example.com:443", tls_cert="/a/c", tls_key="/a/k"))

    def test_paths_must_be_absolute_normalized_and_clean(self):
        for bad in ("relative.pem", "/a/../b.pem", "/a//b.pem", "/a/./b.pem", "/", "", "/a/b\n.pem", "/a/b\x00", 5, "/" + "x" * 5000):
            with self.subTest(path=repr(bad)[:30]):
                with self.assertRaises(oc.ClusterError):
                    oc.parse_record("lab", _record(tls_ca=bad))

    def test_the_bearer_token_is_a_variable_name_never_a_value(self):
        self.assertEqual(oc.parse_record("lab", _record(bearer_token_env="OPENSHELL_CLUSTER_TOKEN_LAB")).bearer_token_env,
                         "OPENSHELL_CLUSTER_TOKEN_LAB")
        for bad in ("eyJhbGciOi.secret.value", "OPENSHELL_CLUSTER_TOKEN_", "openshell_cluster_token_lab", "PATH",
                    "OPENSHELL_CLUSTER_TOKEN_lab", "OPENSHELL_CLUSTER_TOKEN_A B", "OPENSHELL_CLUSTER_TOKEN_A\n", 7):
            with self.subTest(value=bad):
                with self.assertRaises(oc.ClusterError):
                    oc.parse_record("lab", _record(bearer_token_env=bad))

    def test_image_policy_and_description_are_validated(self):
        ok = oc.parse_record("lab", _record(image="ghcr.io/h/sbx:1", policy_json='{"run_as_user": "sandbox"}', description="lab DC"))
        self.assertEqual((ok.image, ok.policy, ok.description), ("ghcr.io/h/sbx:1", {"run_as_user": "sandbox"}, "lab DC"))
        for field, bad in (
            ("image", ""), ("image", "has space"), ("image", "x\ny"), ("image", "i" * 600), ("image", 3),
            ("policy_json", "not json"), ("policy_json", "[]"), ("policy_json", '{"surprise": 1}'), ("policy_json", {"run_as_user": "x"}),
            ("policy_json", "x" * 20000), ("description", "é"), ("description", "x" * 201), ("description", "a\nb"), ("description", 1),
        ):
            with self.subTest(field=field, value=repr(bad)[:30]):
                with self.assertRaises(oc.ClusterError):
                    oc.parse_record("lab", _record(**{field: bad}))

    def test_a_deeply_nested_policy_is_invalid_not_a_crash(self):
        self.assertLessEqual(len(DEEP_JSON), oc.MAX_POLICY_JSON)
        for deep in (DEEP_JSON, DEEPER_JSON):
            with self.assertRaises(oc.ClusterError) as caught:
                oc.parse_record("lab", _record(policy_json=deep))
            self.assertEqual(caught.exception.code, "invalid")
            with self.assertRaises(oc.ClusterError):
                oc.ClusterConfig(name="lab", endpoint="127.0.0.1:1", policy_json=deep).policy
        # below the size cap the parser itself is what must hold: RecursionError becomes ValueError / ClusterError
        with self.assertRaises(ValueError) as caught:
            reconciler_module.parse_policy_json(DEEPER_JSON)
        self.assertNotIsInstance(caught.exception, RecursionError)
        self.assertIn("nested too deeply", str(caught.exception))
        with self.assertRaises(oc.ClusterError) as caught:
            oc._parse_policy(DEEPER_JSON)
        self.assertEqual(caught.exception.code, "invalid")

    def test_a_lone_surrogate_is_invalid_text_not_a_crash(self):
        lone = "\ud800"
        remote = _record(endpoint="gw.example.com:443", tls_ca="/etc/h/ca.pem")
        for field in ("tls_ca", "tls_cert", "tls_key"):
            for value in (f"/etc/h/{lone}.pem", lone, "/etc/h/ok.pem" + lone):
                data = {**remote, "tls_cert": "/etc/h/c.pem", "tls_key": "/etc/h/k.pem"}
                data[field] = value
                with self.subTest(field=field, value=value):
                    with self.assertRaisesRegex(oc.ClusterError, "UTF-8|absolute"):
                        oc.parse_record("lab", data)
        for field in ("image", "description", "policy_json", "bearer_token_env", "endpoint"):
            with self.subTest(field=field):
                with self.assertRaises(oc.ClusterError):
                    oc.parse_record("lab", _record(**{field: "a" + lone}))
        with self.assertRaises(oc.ClusterError):
            oc.parse_record(lone, _record())
        with self.assertRaises(oc.ClusterError):  # even a path that slipped past parsing cannot crash the file check
            oc.check_file("tls_ca", "/etc/h/" + lone)

    def test_names_are_segments_and_never_default(self):
        for bad in ("default", "Lab", "lab_1", "123", "a b", "", "x" * 200, None):
            with self.subTest(name=bad):
                with self.assertRaises(oc.ClusterError):
                    oc.parse_record(bad, _record())

    def test_unknown_fields_and_non_objects_are_refused(self):
        for data in (_record(surprise=1), "x", [], None, {}):
            with self.assertRaises(oc.ClusterError):
                oc.parse_record("lab", data)


class TlsFileTests(unittest.TestCase):
    def setUp(self):
        self.dir = Path(os.path.realpath(self.enterContext(tempfile.TemporaryDirectory())))
        self.ca = self.make("ca.pem", 0o644)
        self.cert = self.make("cert.pem", 0o644)
        self.key = self.make("key.pem", 0o600)

    def make(self, name, mode):
        path = self.dir / name
        path.write_text("pem")
        path.chmod(mode)
        return str(path)

    def config(self, **fields):
        return oc.parse_record("lab", _record(endpoint="gw.example.com:443", tls_ca=self.ca, **fields))

    def test_plain_regular_files_with_a_private_key_pass(self):
        oc.verify_files(self.config(tls_cert=self.cert, tls_key=self.key))

    def test_a_key_readable_by_group_or_others_is_refused(self):
        for mode in (0o640, 0o604, 0o644, 0o660, 0o666, 0o700 | 0o010):
            with self.subTest(mode=oct(mode)):
                os.chmod(self.key, mode)
                with self.assertRaisesRegex(oc.ClusterError, "chmod 600"):
                    oc.verify_files(self.config(tls_cert=self.cert, tls_key=self.key))
        for mode in (0o600, 0o400):
            os.chmod(self.key, mode)
            oc.verify_files(self.config(tls_cert=self.cert, tls_key=self.key))

    def test_a_symlink_to_a_file_is_refused(self):
        link = self.dir / "link.pem"
        link.symlink_to(self.ca)
        with self.assertRaises(oc.ClusterError):
            oc.check_file("tls_ca", str(link))

    def test_a_symlink_anywhere_on_the_path_is_refused(self):
        (self.dir / "real").mkdir()
        (self.dir / "real" / "ca.pem").write_text("pem")
        (self.dir / "alias").symlink_to(self.dir / "real")
        with self.assertRaises(oc.ClusterError):
            oc.check_file("tls_ca", str(self.dir / "alias" / "ca.pem"))
        oc.check_file("tls_ca", str(self.dir / "real" / "ca.pem"))

    def test_a_fifo_a_directory_and_a_missing_file_are_refused_without_blocking(self):
        fifo = self.dir / "fifo.pem"
        os.mkfifo(fifo)
        for path in (str(fifo), str(self.dir), str(self.dir / "missing.pem")):
            with self.subTest(path=Path(path).name):
                with self.assertRaises(oc.ClusterError):
                    oc.check_file("tls_ca", path)

    def test_a_socket_and_a_device_are_not_regular_files(self):
        sock_path = self.dir / "s.sock"
        server = socket.socket(socket.AF_UNIX)
        self.addCleanup(server.close)
        server.bind(str(sock_path))
        with self.assertRaises(oc.ClusterError):
            oc.check_file("tls_ca", str(sock_path))
        with self.assertRaises(oc.ClusterError):
            oc.check_file("tls_ca", "/dev/null")

    def test_error_text_never_echoes_file_contents(self):
        Path(self.key).write_text("-----BEGIN PRIVATE KEY----- SECRET")
        os.chmod(self.key, 0o644)
        with self.assertRaises(oc.ClusterError) as caught:
            oc.check_file("tls_key", self.key, private=True)
        self.assertNotIn("SECRET", str(caught.exception))


class SummaryTests(unittest.TestCase):
    def test_the_summary_exposes_no_path_token_or_secret(self):
        config = oc.parse_record("lab", _record(
            endpoint="gw.example.com:443", tls_ca="/secret/dir/ca.pem", tls_cert="/secret/dir/c.pem", tls_key="/secret/dir/k.pem",
            bearer_token_env="OPENSHELL_CLUSTER_TOKEN_LAB", image="img:1", policy_json='{"run_as_user": "u"}', description="d",
        ))
        env = {"OPENSHELL_CLUSTER_TOKEN_LAB": "s3cr3t-token-value"}
        summary = oc.cluster_summary(config, 2, env)
        self.assertEqual(summary, {
            "name": "lab", "source": "registry", "endpoint": "gw.example.com:443", "tls_mode": "mtls", "has_bearer_token": True,
            "image": "img:1", "has_policy": True, "description": "d", "agent_count": 2,
        })
        text = json.dumps(summary)
        for secret in ("/secret/dir", "s3cr3t-token-value", "OPENSHELL_CLUSTER_TOKEN_LAB", "run_as_user"):
            self.assertNotIn(secret, text)
        self.assertFalse(oc.cluster_summary(config, 0, {})["has_bearer_token"])
        self.assertFalse(oc.cluster_summary(config, 0, {"OPENSHELL_CLUSTER_TOKEN_LAB": "  "})["has_bearer_token"])

    def test_the_env_default_is_marked_env_and_summarized_like_a_cluster(self):
        self.assertIsNone(oc.default_summary({}, 0))
        self.assertIsNone(oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": "  "}, 0))
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(os.path.realpath(raw))
            for name, mode in (("ca", 0o644), ("cert", 0o644), ("key", 0o600)):
                (tmp / name).write_text("pem")
                (tmp / name).chmod(mode)
            env = {
                "OPENSHELL_GATEWAY_ENDPOINT": "GW.example.com:443", "OPENSHELL_GATEWAY_TLS_CA": str(tmp / "ca"),
                "OPENSHELL_GATEWAY_TLS_CERT": str(tmp / "cert"), "OPENSHELL_GATEWAY_TLS_KEY": str(tmp / "key"),
                "OPENSHELL_GATEWAY_BEARER_TOKEN": "tok-value", "OPENSHELL_SANDBOX_IMAGE": "img:2", "OPENSHELL_SANDBOX_POLICY_JSON": "{}",
            }
            summary = oc.default_summary(env, 3)
            self.assertEqual((summary["name"], summary["source"], summary["endpoint"], summary["tls_mode"]), ("default", "env", "gw.example.com:443", "mtls"))
            self.assertEqual((summary["has_bearer_token"], summary["image"], summary["has_policy"], summary["agent_count"]), (True, "img:2", True, 3))
            self.assertNotIn("valid", summary)
            self.assertNotIn("tok-value", json.dumps(summary))
            self.assertNotIn(str(tmp), json.dumps(summary))
            ca_only = {k: v for k, v in env.items() if k not in ("OPENSHELL_GATEWAY_TLS_CERT", "OPENSHELL_GATEWAY_TLS_KEY")}
            self.assertEqual(oc.default_summary(ca_only, 0)["tls_mode"], "tls")
            (tmp / "key").chmod(0o640)  # a loose key makes the default unusable, and the summary says so
            loose = oc.default_summary(env, 3)
            self.assertIs(loose["valid"], False)
            self.assertIn("chmod 600", loose["error"])
            self.assertNotIn("tls_mode", loose)
        self.assertEqual(oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:1"}, 0)["tls_mode"], "plaintext-loopback")
        self.assertEqual(oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": "localhost:1"}, 0)["tls_mode"], "plaintext-loopback")
        self.assertEqual(oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": "[::1]:1"}, 0)["tls_mode"], "plaintext-loopback")

    def test_a_non_loopback_default_without_a_ca_is_reported_invalid_never_plaintext(self):
        for endpoint in ("gw.example.com:443", "10.0.0.5:17670", "127.0.0.2:1", "0.0.0.0:1"):
            with self.subTest(endpoint=endpoint):
                summary = oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": endpoint}, 1)
                self.assertIs(summary["valid"], False)
                self.assertIn("OPENSHELL_GATEWAY_TLS_CA", summary["error"])
                self.assertEqual((summary["name"], summary["source"], summary["endpoint"], summary["agent_count"]), ("default", "env", endpoint, 1))
                self.assertNotIn("tls_mode", summary)
        half = {"OPENSHELL_GATEWAY_ENDPOINT": "gw.example.com:443", "OPENSHELL_GATEWAY_TLS_CA": "/p/ca", "OPENSHELL_GATEWAY_TLS_CERT": "/p/c"}
        self.assertIn("together", oc.default_summary(half, 0)["error"])
        self.assertIn("OPENSHELL_GATEWAY_TLS_CA", oc.default_summary({**half, "OPENSHELL_GATEWAY_TLS_CERT": ""}, 0)["valid"] is False and
                      oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": "gw.example.com:443", "OPENSHELL_GATEWAY_TLS_CERT": "/p/c", "OPENSHELL_GATEWAY_TLS_KEY": "/p/k"}, 0)["error"])
        missing = oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": "gw.example.com:443", "OPENSHELL_GATEWAY_TLS_CA": "/nonexistent/ca.pem"}, 0)
        self.assertIs(missing["valid"], False)
        relative = oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": "gw.example.com:443", "OPENSHELL_GATEWAY_TLS_CA": "ca.pem"}, 0)
        self.assertIs(relative["valid"], False)

    def test_a_malformed_default_endpoint_is_invalid_and_never_echoed(self):
        for raw in ("user:hunter2@gw:1", "https://gw.example.com:443", "http://127.0.0.1:1", "gw.example.com"):
            summary = oc.default_summary({"OPENSHELL_GATEWAY_ENDPOINT": raw}, 0)
            self.assertIs(summary["valid"], False, raw)
            self.assertEqual(summary["endpoint"], "(invalid)")
            self.assertNotIn("hunter2", json.dumps(summary))

    def test_bearer_token_reads_the_environment_and_fails_closed_when_it_is_missing(self):
        config = oc.parse_record("lab", _record(bearer_token_env="OPENSHELL_CLUSTER_TOKEN_LAB"))
        self.assertEqual(oc.bearer_token(config, {"OPENSHELL_CLUSTER_TOKEN_LAB": "abc"}), "abc")
        for env in ({}, {"OPENSHELL_CLUSTER_TOKEN_LAB": ""}, {"OPENSHELL_CLUSTER_TOKEN_LAB": "  "}):
            with self.assertRaisesRegex(oc.ClusterError, "not set"):
                oc.bearer_token(config, env)
        self.assertIsNone(oc.bearer_token(oc.parse_record("lab", _record()), {}))


class RedisCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(pod=POD, tenant_prefix="oscl"))
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.tmp = Path(os.path.realpath(self.enterContext(tempfile.TemporaryDirectory())))
        self.ca = self.file("ca.pem", 0o644)
        self.cert = self.file("cert.pem", 0o644)
        self.key = self.file("key.pem", 0o600)

    def file(self, name, mode):
        path = self.tmp / name
        path.write_text("pem")
        path.chmod(mode)
        return str(path)

    def remote(self, **overrides):
        return {"endpoint": "gw.example.com:443", "tls_ca": self.ca, "tls_cert": self.cert, "tls_key": self.key, **overrides}

    def add(self, name="lab", **overrides):
        return oc.add_cluster(self.r, self.pod, self.tenant, name, self.remote(**overrides))

    def k(self, agent, resource):
        return prefix(self.pod, self.tenant, agent=agent, resource=resource)

    def enrol(self, agent, kind="openshell", cluster=None):
        self.office.seed_registry({agent: kind})
        if cluster:
            self.r.set(self.k(agent, "openshell.cluster"), cluster)

    def raw_row(self, name):
        return self.r.hget(oc.clusters_key(self.pod, self.tenant), name)


class RegistryTests(RedisCase):
    def test_a_registered_cluster_round_trips_and_stores_no_secret(self):
        os.environ["OPENSHELL_CLUSTER_TOKEN_LAB"] = "super-secret-token"
        self.addCleanup(os.environ.pop, "OPENSHELL_CLUSTER_TOKEN_LAB", None)
        self.add(bearer_token_env="OPENSHELL_CLUSTER_TOKEN_LAB", image="img:1", description="lab")
        config = oc.get_cluster(self.r, self.pod, self.tenant, "lab")
        self.assertEqual((config.name, config.endpoint, config.tls_key, config.bearer_token_env), ("lab", "gw.example.com:443", self.key, "OPENSHELL_CLUSTER_TOKEN_LAB"))
        stored = self.raw_row("lab").decode()
        self.assertNotIn("super-secret-token", stored)
        for key in self.r.scan_iter(f"{prefix(self.pod, self.tenant)}:*"):
            self.assertNotIn(b"super-secret-token", self.r.dump(key))
        record = json.loads(stored)
        self.assertEqual(set(record), {"endpoint", "tls_ca", "tls_cert", "tls_key", "bearer_token_env", "image", "description", "created_at"})

    def test_the_files_are_checked_at_registration(self):
        os.chmod(self.key, 0o644)
        with self.assertRaisesRegex(oc.ClusterError, "chmod 600"):
            self.add()
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 0)
        os.chmod(self.key, 0o600)
        (self.tmp / "ln.pem").symlink_to(self.ca)
        with self.assertRaises(oc.ClusterError):
            self.add(tls_ca=str(self.tmp / "ln.pem"))
        fifo = self.tmp / "f.pem"
        os.mkfifo(fifo)
        with self.assertRaises(oc.ClusterError):
            self.add(tls_ca=str(fifo))
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 0)

    def test_a_duplicate_name_and_the_32_cluster_limit_are_refused_atomically(self):
        self.add("lab")
        with self.assertRaises(oc.ClusterError) as caught:
            self.add("lab", endpoint="other.example.com:443")
        self.assertEqual(caught.exception.code, "exists")
        self.assertEqual(oc.get_cluster(self.r, self.pod, self.tenant, "lab").endpoint, "gw.example.com:443")
        for n in range(1, oc.MAX_CLUSTERS):
            self.add(f"c{n}x")
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), oc.MAX_CLUSTERS)
        with self.assertRaises(oc.ClusterError) as caught:
            self.add("onetoomany")
        self.assertEqual(caught.exception.code, "limit")

    def test_unknown_and_created_at_fields_are_not_writable(self):
        for extra in ({"surprise": 1}, {"created_at": "2020-01-01T00:00:00Z"}):
            with self.assertRaises(oc.ClusterError):
                self.add(**extra)

    def test_one_corrupt_row_never_breaks_its_siblings(self):
        self.add("good-one")
        self.add("good-two")
        table = oc.clusters_key(self.pod, self.tenant)
        self.r.hset(table, "garbage", "{not json")
        self.r.hset(table, "plain", json.dumps({"endpoint": "gw.example.com:443"}))  # remote, no TLS: invalid on read too
        self.r.hset(table, "binary", b"\xff\xfe\x00")
        self.r.hset(table, "unknownkey", json.dumps({"endpoint": "127.0.0.1:1", "extra": 1}))
        self.r.hset(table, "Bad Name", json.dumps({"endpoint": "127.0.0.1:1"}))
        entries = {entry.name: entry for entry in oc.read_all(self.r, self.pod, self.tenant)}
        self.assertEqual({n for n, e in entries.items() if e.config}, {"good-one", "good-two"})
        for name in ("garbage", "plain", "binary", "unknownkey", "Bad Name"):
            self.assertIsNone(entries[name].config, name)
            self.assertTrue(entries[name].error, name)
        with self.assertRaises(oc.ClusterError) as caught:
            oc.get_cluster(self.r, self.pod, self.tenant, "garbage")
        self.assertEqual(caught.exception.code, "corrupt")
        self.assertEqual(oc.get_cluster(self.r, self.pod, self.tenant, "good-one").name, "good-one")

    def test_a_deeply_nested_policy_in_a_stored_row_is_isolated_like_any_corrupt_row(self):
        self.add("good")
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "deep", json.dumps({"endpoint": "127.0.0.1:1", "policy_json": DEEP_JSON}))
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "deeper", json.dumps({"endpoint": "127.0.0.1:1", "policy_json": DEEPER_JSON}))
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "deeprow", "[" * 30000 + "]" * 30000)  # the row itself nested too deeply
        entries = {entry.name: entry for entry in oc.read_all(self.r, self.pod, self.tenant)}
        self.assertIsNotNone(entries["good"].config)
        for name in ("deep", "deeper", "deeprow"):
            self.assertIsNone(entries[name].config, name)
            self.assertTrue(entries[name].error, name)
        with self.assertRaises(oc.ClusterError) as caught:
            oc.get_cluster(self.r, self.pod, self.tenant, "deep")
        self.assertEqual(caught.exception.code, "corrupt")
        with self.assertRaises(oc.ClusterError):
            self.add("rejected", policy_json=DEEP_JSON)
        self.assertFalse(self.r.hexists(oc.clusters_key(self.pod, self.tenant), "rejected"))

    def test_a_lone_surrogate_in_a_stored_row_is_isolated_and_a_write_is_refused(self):
        self.add("good")
        table = oc.clusters_key(self.pod, self.tenant)
        for name, field in (("bad-ca", "tls_ca"), ("bad-cert", "tls_cert"), ("bad-key", "tls_key")):
            row = {"endpoint": "gw.example.com:443", "tls_ca": self.ca, "tls_cert": self.cert, "tls_key": self.key}
            row[field] = "/etc/h/\ud800.pem"
            self.r.hset(table, name, json.dumps(row))  # json.dumps writes the \ud800 escape
        entries = {entry.name: entry for entry in oc.read_all(self.r, self.pod, self.tenant)}
        self.assertIsNotNone(entries["good"].config)
        for name in ("bad-ca", "bad-cert", "bad-key"):
            self.assertIsNone(entries[name].config, name)
        for field in ("tls_ca", "tls_cert", "tls_key"):
            with self.assertRaises(oc.ClusterError):
                self.add("rejected", **{field: "/etc/h/\ud800.pem"})
        self.assertFalse(self.r.hexists(table, "rejected"))

    def test_a_row_that_would_not_pass_today_is_not_trusted_from_redis(self):
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "weak", json.dumps({"endpoint": "gw.example.com:443", "tls_cert": "/a", "tls_key": "/b"}))
        with self.assertRaises(oc.ClusterError):
            oc.get_cluster(self.r, self.pod, self.tenant, "weak")

    def test_unknown_cluster(self):
        with self.assertRaises(oc.ClusterError) as caught:
            oc.get_cluster(self.r, self.pod, self.tenant, "nope")
        self.assertEqual(caught.exception.code, "unknown")


class RemoveTests(RedisCase):
    def test_remove_refuses_while_any_enrolled_agent_is_bound_and_then_succeeds(self):
        self.add("lab")
        self.add("other")
        self.enrol("sbx", cluster="lab")
        with self.assertRaises(oc.ClusterError) as caught:
            oc.remove_cluster(self.r, self.pod, self.tenant, "lab")
        self.assertEqual(caught.exception.code, "in_use")
        self.assertEqual(oc.get_cluster(self.r, self.pod, self.tenant, "lab").name, "lab")
        oc.remove_cluster(self.r, self.pod, self.tenant, "other")  # nobody is bound to it
        self.r.hdel(prefix(self.pod, self.tenant, resource="registry"), "sbx")  # retired
        oc.remove_cluster(self.r, self.pod, self.tenant, "lab")
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 0)

    def test_only_openshell_agents_count_and_a_stale_binding_of_a_retired_name_does_not(self):
        self.add("lab")
        self.enrol("worker", kind="headless", cluster="lab")  # a leftover key on a non-openshell agent
        self.r.set(self.k("gone", "openshell.cluster"), "lab")  # not enrolled at all
        oc.remove_cluster(self.r, self.pod, self.tenant, "lab")

    def test_unknown_and_corrupt_rows(self):
        with self.assertRaises(oc.ClusterError) as caught:
            oc.remove_cluster(self.r, self.pod, self.tenant, "nope")
        self.assertEqual(caught.exception.code, "unknown")
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "garbage", "{")
        oc.remove_cluster(self.r, self.pod, self.tenant, "garbage")  # an operator can clear a corrupt row
        self.assertFalse(self.r.hexists(oc.clusters_key(self.pod, self.tenant), "garbage"))

    def test_a_corrupt_row_still_in_use_is_kept(self):
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "garbage", "{")
        self.enrol("sbx", cluster="garbage")
        with self.assertRaises(oc.ClusterError) as caught:
            oc.remove_cluster(self.r, self.pod, self.tenant, "garbage")
        self.assertEqual(caught.exception.code, "in_use")

    def test_bindings_report_each_agent_and_an_unreadable_one_as_an_error(self):
        self.enrol("a1", cluster="lab")
        self.enrol("a2")
        self.enrol("a3")
        self.r.set(self.k("a3", "openshell.cluster"), "Not A Name")
        self.enrol("t1", kind="tmux")
        found = oc.bindings(self.r, self.pod, self.tenant)
        self.assertEqual(set(found), {"a1", "a2", "a3"})
        self.assertEqual((found["a1"], found["a2"]), ("lab", None))
        self.assertIsInstance(found["a3"], oc.ClusterError)


class LifecycleBindingTests(RedisCase):
    def start(self, agent, **payload):
        envelope = {"kind": "StartAgent", "payload": {"agent": agent, **payload}, "correlation_id": "c" * 32}
        start_agent(
            self.r, pod=self.pod, tenant=self.tenant, envelope=envelope,
            replace_window=lambda name: None, available_profiles=lambda pod, tenant: None,
        )

    def test_an_openshell_start_binds_the_cluster_atomically_with_the_registry_row(self):
        self.add("lab")
        self.start("sbx", port_type="openshell", cli="claude", cluster="lab")
        self.assertEqual(self.r.get(self.k("sbx", "openshell.cluster")), b"lab")
        self.assertEqual(self.r.hget(prefix(self.pod, self.tenant, resource="registry"), "sbx"), b"openshell")
        self.assertIsNotNone(self.r.get(incarnation_key(self.pod, self.tenant, "sbx")))

    def test_omitting_the_cluster_means_the_default_gateway_and_clears_a_stale_binding(self):
        self.add("lab")
        self.start("sbx", port_type="openshell", cli="claude", cluster="lab")
        self.start("sbx", port_type="openshell", cli="claude")  # re-enrol: never inherits the old cluster
        self.assertFalse(self.r.exists(self.k("sbx", "openshell.cluster")))

    def test_re_enrolling_a_name_as_headless_does_not_keep_an_openshell_binding(self):
        self.add("lab")
        self.start("sbx", port_type="openshell", cli="claude", cluster="lab")
        self.start("sbx", port_type="headless", cli="claude")
        self.assertFalse(self.r.exists(self.k("sbx", "openshell.cluster")))

    def test_cluster_is_refused_for_every_other_port_type_before_any_write(self):
        self.add("lab")
        for kind in ("tmux", "headless", "api"):
            with self.subTest(kind=kind):
                with self.assertRaisesRegex(ProvableLifecycleRejection, "only applies to port_type 'openshell'"):
                    self.start("sbx", port_type=kind, cli="claude", cluster="lab")
        self.assertFalse(self.r.hexists(prefix(self.pod, self.tenant, resource="registry"), "sbx"))

    def test_an_unknown_corrupt_default_or_malformed_cluster_is_refused_before_any_write(self):
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "garbage", "{")
        for cluster in ("nope", "garbage", "default", "", "Bad Name", 5, ["lab"]):
            with self.subTest(cluster=cluster):
                with self.assertRaises(ProvableLifecycleRejection):
                    self.start("sbx", port_type="openshell", cli="claude", cluster=cluster)
        self.assertFalse(self.r.hexists(prefix(self.pod, self.tenant, resource="registry"), "sbx"))
        self.assertFalse(self.r.exists(self.k("sbx", "openshell.cluster")))

    def test_the_publish_script_refuses_a_cluster_removed_in_the_gap_and_writes_nothing(self):
        keys = [
            prefix(self.pod, self.tenant, resource="registry"), incarnation_key(self.pod, self.tenant, "sbx"),
            *(self.k("sbx", r) for r in ("launch", "profile", "provider", "model", "effort", "cwd", "skip-permissions", "claude-tools")),
            self.k("sbx", "openshell.cluster"), oc.clusters_key(self.pod, self.tenant),
        ]
        args = ["sbx", "openshell", "inc", "claude", "", "", "", "", "", "", "0", "", "ghost"]
        self.assertEqual(self.r.eval(_PUBLISH_HEADLESS_MEMBERSHIP_LUA, 12, *keys, *args), 0)
        self.assertFalse(self.r.hexists(keys[0], "sbx"))
        self.assertFalse(self.r.exists(self.k("sbx", "launch")))
        self.assertFalse(self.r.exists(keys[10]))

    def test_the_old_ten_key_call_still_works(self):
        keys = [
            prefix(self.pod, self.tenant, resource="registry"), incarnation_key(self.pod, self.tenant, "sbx"),
            *(self.k("sbx", r) for r in ("launch", "profile", "provider", "model", "effort", "cwd", "skip-permissions", "claude-tools")),
        ]
        args = ["sbx", "headless", "inc", "claude", "", "", "", "", "", "", "0", ""]
        self.assertEqual(self.r.eval(_PUBLISH_HEADLESS_MEMBERSHIP_LUA, 10, *keys, *args), 1)
        self.assertEqual(self.r.hget(keys[0], "sbx"), b"headless")

    def test_remove_cluster_and_a_start_cannot_both_win(self):
        self.add("lab")
        oc.remove_cluster(self.r, self.pod, self.tenant, "lab")
        with self.assertRaises(ProvableLifecycleRejection):
            self.start("sbx", port_type="openshell", cli="claude", cluster="lab")

    def test_stop_deletes_the_binding_and_nothing_else_of_the_clusters(self):
        self.add("lab")
        self.start("sbx", port_type="openshell", cli="claude", cluster="lab")
        stop_agent(self.r, pod=self.pod, tenant=self.tenant, envelope={"kind": "StopAgent", "payload": {"agent": "sbx"}}, kill_window=lambda a: None)
        self.assertFalse(self.r.exists(self.k("sbx", "openshell.cluster")))
        self.assertFalse(self.r.hexists(prefix(self.pod, self.tenant, resource="registry"), "sbx"))
        self.assertEqual(oc.get_cluster(self.r, self.pod, self.tenant, "lab").name, "lab")
        oc.remove_cluster(self.r, self.pod, self.tenant, "lab")  # no longer in use


def _ref(name, agent, pod, tenant, phase=openshell_pb2.SANDBOX_PHASE_READY):
    return SimpleNamespace(id=f"id-{name}", name=name, labels=ownership_labels(pod, tenant, agent), status=SimpleNamespace(phase=phase))


class FakeGateway:
    """One cluster's gateway: a stand-in for OpenShellClient with its own sandboxes."""

    def __init__(self, label, pod, tenant):
        self.label, self.pod, self.tenant = label, pod, tenant
        self.sandboxes = {}
        self.created = []
        self.deleted = []
        self.ensure_calls = 0
        self.down = False
        self.closed = False

    def _check(self):
        if self.down:
            raise OpenShellUnavailable(f"{self.label} is unreachable")

    def ensure_workspace(self):
        self.ensure_calls += 1
        self._check()

    def get_sandbox(self, name):
        self._check()
        if name not in self.sandboxes:
            raise OpenShellNotFound(name)
        return self.sandboxes[name]

    def create_sandbox(self, name, *, image=None, labels=None, **policy):
        self._check()
        agent = (labels or {}).get("h-mesh.agent")
        self.created.append({"agent": agent, "image": image, "policy": policy})
        self.sandboxes[name] = _ref(name, agent, self.pod, self.tenant)
        return self.sandboxes[name]

    def list_sandboxes(self):
        self._check()
        return list(self.sandboxes.values())

    def delete_sandbox(self, name):
        self._check()
        self.deleted.append(name)
        self.sandboxes.pop(name, None)

    def start_sandbox(self, name):
        return self.sandboxes[name]

    def close(self):
        self.closed = True


class MultiClusterReconcilerTests(RedisCase):
    def setUp(self):
        super().setUp()
        self.gateways = {}
        self.env = {"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:50051"}
        gateways = self.gateways
        outer = self

        class Factory:
            def __new__(cls, workspace, **kwargs):
                return gateways.setdefault(None, FakeGateway("default", outer.pod, outer.tenant))

            @staticmethod
            def from_cluster(workspace, config, **kwargs):
                gateway = gateways.setdefault(config.name, FakeGateway(config.name, outer.pod, outer.tenant))
                gateway.config = config
                return gateway

        patcher = patch.object(reconciler_module, "OpenShellClient", Factory)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.rec = OpenShellReconciler(
            pod=self.pod, tenant=self.tenant, redis_url="redis://unused", image="env-image:1", policy={"run_as_user": "envuser"},
        )

    def run_pass(self):
        return self.rec.reconcile_all(self.r, environ=self.env)

    def gw(self, label=None):
        return self.gateways[label]

    def test_each_agent_is_created_on_its_own_cluster_with_that_clusters_image_and_policy(self):
        self.add("dc-a", image="a-image:1", policy_json='{"run_as_user": "ausr"}')
        self.add("dc-b")  # sets nothing: the env defaults apply
        self.enrol("on-a", cluster="dc-a")
        self.enrol("on-b", cluster="dc-b")
        self.enrol("on-default")
        result = self.run_pass()
        self.assertEqual(set(result["clusters"]), {"default", "dc-a", "dc-b"})
        self.assertEqual(result["errors"], [])
        self.assertEqual(self.gw("dc-a").created, [{"agent": "on-a", "image": "a-image:1", "policy": {"run_as_user": "ausr"}}])
        self.assertEqual(self.gw("dc-b").created, [{"agent": "on-b", "image": "env-image:1", "policy": {"run_as_user": "envuser"}}])
        self.assertEqual(self.gw().created, [{"agent": "on-default", "image": "env-image:1", "policy": {"run_as_user": "envuser"}}])

    def test_an_unreachable_cluster_never_blocks_the_healthy_ones(self):
        self.add("dc-a")
        self.add("dc-b")
        self.enrol("on-a", cluster="dc-a")
        self.enrol("on-b", cluster="dc-b")
        self.enrol("on-default")
        self.run_pass()
        self.gw("dc-a").down = True
        self.enrol("late-b", cluster="dc-b")
        self.enrol("late-default")
        result = self.run_pass()
        self.assertTrue(result["clusters"]["dc-a"]["errors"])
        self.assertEqual(result["clusters"]["dc-b"]["created"], ["late-b"])
        self.assertEqual(result["clusters"]["default"]["created"], ["late-default"])

    def test_a_cluster_whose_client_cannot_be_built_is_its_own_error_and_is_retried(self):
        self.add("dc-a")
        self.add("dc-b")
        self.enrol("on-a", cluster="dc-a")
        self.enrol("on-b", cluster="dc-b")
        real = reconciler_module.OpenShellClient.from_cluster
        attempts = []

        def flaky(workspace, config, **kwargs):
            if config.name == "dc-a" and not attempts:
                attempts.append(1)
                raise OpenShellUnavailable("tls_key must not be readable by group or others")
            return real(workspace, config, **kwargs)

        with patch.object(reconciler_module.OpenShellClient, "from_cluster", staticmethod(flaky)):
            first = self.run_pass()
            self.assertEqual(first["clusters"]["dc-b"]["created"], ["on-b"])
            self.assertIn("tls_key", first["clusters"]["dc-a"]["errors"][0])
            second = self.run_pass()
        self.assertEqual(second["clusters"]["dc-a"]["created"], ["on-a"])

    def test_a_corrupt_row_is_reported_and_its_agents_are_left_alone_everywhere(self):
        self.add("good")
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "broken", "{not json")
        self.enrol("on-good", cluster="good")
        self.enrol("on-broken", cluster="broken")
        self.enrol("on-missing", cluster="never-registered")
        result = self.run_pass()
        self.assertEqual(result["clusters"]["good"]["created"], ["on-good"])
        self.assertEqual(self.gw().created, [])  # never routed to another cluster
        self.assertTrue(any("cluster broken" in e for e in result["errors"]))
        self.assertTrue(any("on-broken" in e for e in result["errors"]))
        self.assertTrue(any("on-missing" in e for e in result["errors"]))
        self.assertNotIn("broken", result["clusters"])

    def test_an_agent_with_an_unreadable_binding_is_never_created_or_deleted_anywhere(self):
        self.enrol("odd")
        self.r.set(self.k("odd", "openshell.cluster"), "Not A Name")
        self.run_pass()  # builds the default gateway
        self.gw().sandboxes[sandbox_name("odd")] = _ref(sandbox_name("odd"), "odd", self.pod, self.tenant)
        result = self.run_pass()
        self.assertEqual(self.gw().created, [])
        self.assertEqual(self.gw().deleted, [])
        self.assertTrue(any("odd" in e for e in result["errors"]))

    def test_a_retired_agents_sandbox_is_collected_from_its_cluster_after_the_binding_is_gone(self):
        self.add("dc-a")
        self.enrol("sbx", cluster="dc-a")
        self.run_pass()
        self.assertIn(sandbox_name("sbx"), self.gw("dc-a").sandboxes)
        stop_agent(self.r, pod=self.pod, tenant=self.tenant, envelope={"kind": "StopAgent", "payload": {"agent": "sbx"}}, kill_window=lambda a: None)
        self.assertFalse(self.r.exists(self.k("sbx", "openshell.cluster")))
        result = self.run_pass()
        self.assertEqual(result["clusters"]["dc-a"]["deleted"], ["sbx"])
        self.assertNotIn(sandbox_name("sbx"), self.gw("dc-a").sandboxes)

    def test_only_sandboxes_with_our_labels_are_collected_and_a_foreign_one_is_kept(self):
        self.add("dc-a")
        self.enrol("kept", cluster="dc-a")
        self.run_pass()
        gateway = self.gw("dc-a")
        gateway.sandboxes["foreign"] = SimpleNamespace(id="id-f", name="foreign", labels={"h-mesh.managed-by": "someone-else"}, status=None)
        gateway.sandboxes["othertenant"] = _ref("othertenant", "x", self.pod, "another-tenant")
        self.run_pass()
        self.assertEqual(gateway.deleted, [])

    def test_a_stale_sandbox_on_the_wrong_cluster_is_retired_but_the_right_one_is_kept(self):
        self.add("dc-a")
        self.add("dc-b")
        self.enrol("sbx", cluster="dc-b")
        self.run_pass()
        stale = sandbox_name("sbx")
        self.gw("dc-a").sandboxes[stale] = _ref(stale, "sbx", self.pod, self.tenant)
        result = self.run_pass()
        self.assertEqual(result["clusters"]["dc-a"]["deleted"], ["sbx"])
        self.assertIn(stale, self.gw("dc-b").sandboxes)

    def test_without_a_default_gateway_unbound_agents_are_reported_not_routed_elsewhere(self):
        self.env = {}
        self.add("dc-a")
        self.enrol("orphan")
        self.enrol("on-a", cluster="dc-a")
        result = self.run_pass()
        self.assertNotIn("default", result["clusters"])
        self.assertTrue(any("OPENSHELL_GATEWAY_ENDPOINT" in e for e in result["errors"]))
        self.assertEqual(result["clusters"]["dc-a"]["created"], ["on-a"])
        self.assertEqual([c["agent"] for g in self.gateways.values() for c in g.created], ["on-a"])

    def test_a_cluster_that_changed_gets_a_fresh_client_and_a_removed_one_is_closed(self):
        self.add("dc-a")
        self.enrol("sbx", cluster="dc-a")
        self.run_pass()
        first = self.gw("dc-a")
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "dc-a", json.dumps({**json.loads(self.raw_row("dc-a")), "image": "new:2"}))
        self.run_pass()
        self.assertTrue(first.closed)
        self.assertEqual(self.gw("dc-a").config.image, "new:2")
        self.r.hdel(prefix(self.pod, self.tenant, resource="registry"), "sbx")
        oc.remove_cluster(self.r, self.pod, self.tenant, "dc-a")
        before = self.gw("dc-a")
        self.run_pass()
        self.assertTrue(before.closed)
        self.assertNotIn("dc-a", self.rec._clients)

    def test_a_default_gateway_that_fails_the_tls_policy_is_isolated_from_the_clusters(self):
        self.add("dc-a")
        self.enrol("on-a", cluster="dc-a")
        self.enrol("on-default")
        real_default = reconciler_module.OpenShellClient

        class Refusing(real_default):
            def __new__(cls, workspace, **kwargs):
                raise OpenShellUnavailable("OpenShell gateway cannot be used: a non-loopback OPENSHELL_GATEWAY_ENDPOINT requires TLS")

        Refusing.from_cluster = real_default.from_cluster
        with patch.object(reconciler_module, "OpenShellClient", Refusing):
            result = self.run_pass()
        self.assertEqual(result["clusters"]["dc-a"]["created"], ["on-a"])
        self.assertTrue(any("requires TLS" in e for e in result["errors"]) or result["clusters"].get("default", {}).get("errors"))
        self.assertEqual(self.gw("dc-a").created[0]["agent"], "on-a")
        self.assertNotIn(None, self.gateways)  # nothing was created on a default gateway

    def test_the_legacy_single_client_pass_is_unchanged_for_unbound_agents(self):
        self.enrol("sbx")
        gateway = FakeGateway("legacy", self.pod, self.tenant)
        summary = self.rec.reconcile_once(self.r, gateway)
        self.assertEqual(summary["created"], ["sbx"])
        self.assertEqual(gateway.created[0]["image"], "env-image:1")


class PortRoutingTests(RedisCase):
    def setUp(self):
        super().setUp()
        self.enrol("bob", cluster=None)
        self.add("dc-a")
        self.default_client = MagicMock(name="default-client")
        self.cluster_client = MagicMock(name="cluster-client")
        for client in (self.default_client, self.cluster_client):
            client.get_sandbox.return_value = SimpleNamespace(id="sbx-1")
            client.exec_sandbox.return_value = SimpleNamespace(exit_code=0, stdout="", stderr="")
        self.constructed = patch.object(port_module, "OpenShellClient", MagicMock(return_value=self.default_client))
        self.fake_class = self.constructed.start()
        self.addCleanup(self.constructed.stop)
        self.fake_class.from_cluster = MagicMock(return_value=self.cluster_client)

    def queue(self, kind="Message", payload=None):
        stream_id = send(self.r, pod=self.pod, tenant=self.tenant, source="api", destination="bob", kind=kind, payload=payload or {"text": "hi"})
        raw = self.r.lpop(prefix(self.pod, self.tenant, "api", "egress"))
        self.r.rpush(prefix(self.pod, self.tenant, "bob", "ingress"), raw)
        return stream_id

    def dead(self):
        return [parse(raw)["stream_id"] for raw in self.r.lrange(prefix(self.pod, self.tenant, "bob", "dead"), 0, -1)]

    def deliver(self):
        with patch.object(port_module, "_run_turn", return_value=None) as run:
            deliver_openshell(self.r, pod=self.pod, tenant=self.tenant, agent="bob")
        return run

    def test_an_unbound_agent_uses_the_default_gateway_client(self):
        self.queue()
        run = self.deliver()
        self.fake_class.assert_called_once()
        self.fake_class.from_cluster.assert_not_called()
        self.assertIs(run.call_args.args[5], self.default_client)

    def test_a_bound_agent_uses_exactly_its_clusters_client_and_never_builds_the_default(self):
        self.r.set(self.k("bob", "openshell.cluster"), "dc-a")
        self.queue()
        run = self.deliver()
        self.fake_class.assert_not_called()
        built = self.fake_class.from_cluster.call_args
        self.assertEqual(built.args[1].name, "dc-a")
        self.assertIs(run.call_args.args[5], self.cluster_client)
        self.cluster_client.close.assert_called_once()
        self.default_client.close.assert_not_called()

    def test_a_missing_corrupt_or_unusable_cluster_is_a_dead_letter_and_never_another_cluster(self):
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "broken", "{")
        for label, binding, prep in (
            ("missing", "gone", None), ("corrupt row", "broken", None), ("corrupt binding", "Not A Name", None),
            ("unusable", "dc-a", lambda: setattr(self.fake_class.from_cluster, "side_effect", OpenShellUnavailable("tls_key must not be readable"))),
        ):
            with self.subTest(label):
                if prep:
                    prep()
                self.r.set(self.k("bob", "openshell.cluster"), binding)
                stream_id = self.queue()
                run = self.deliver()
                run.assert_not_called()
                self.assertEqual(self.dead()[-1], stream_id)
                self.fake_class.assert_not_called()  # the default gateway was never constructed
        self.default_client.exec_sandbox.assert_not_called()

    def test_a_turn_that_needs_no_sandbox_does_not_need_the_cluster(self):
        self.r.set(self.k("bob", "openshell.cluster"), "gone")
        self.queue("AddTicket", {"title": "t"})
        self.deliver()
        self.assertEqual(self.dead(), [])
        self.assertEqual(self.r.llen(self.k("bob", "tasks.todo")), 1)

    def test_the_dead_letter_reason_names_gateway_unavailable(self):
        self.r.set(self.k("bob", "openshell.cluster"), "gone")
        self.queue()
        out = io.StringIO()
        with patch.object(port_module, "_run_turn", return_value=None), contextlib.redirect_stdout(out):
            deliver_openshell(self.r, pod=self.pod, tenant=self.tenant, agent="bob")
        self.assertIn("gateway_unavailable", out.getvalue())


class FromClusterTests(unittest.TestCase):
    def setUp(self):
        self.dir = Path(os.path.realpath(self.enterContext(tempfile.TemporaryDirectory())))
        for name, mode in (("ca.pem", 0o644), ("cert.pem", 0o644), ("key.pem", 0o600)):
            (self.dir / name).write_text("pem")
            (self.dir / name).chmod(mode)
        self.sandbox_client = patch.object(client_module, "SandboxClient")
        self.fake = self.sandbox_client.start()
        self.addCleanup(self.sandbox_client.stop)

    def config(self, **fields):
        base = {"endpoint": "gw.example.com:443", "tls_ca": str(self.dir / "ca.pem")}
        base.update(fields)
        return oc.parse_record("lab", base)

    def test_a_mtls_cluster_builds_a_tls_channel_with_the_bearer_token_from_the_environment(self):
        config = self.config(tls_cert=str(self.dir / "cert.pem"), tls_key=str(self.dir / "key.pem"), bearer_token_env="OPENSHELL_CLUSTER_TOKEN_LAB")
        client = OpenShellClient.from_cluster("ws", config, environ={"OPENSHELL_CLUSTER_TOKEN_LAB": "tok"}, timeout=7)
        self.assertEqual(client.workspace, "ws")
        call = self.fake.call_args
        self.assertEqual(call.args, ("gw.example.com:443",))
        self.assertEqual(call.kwargs["bearer_token"], "tok")
        self.assertEqual(call.kwargs["cluster_name"], "lab")
        tls = call.kwargs["tls"]
        self.assertEqual((str(tls.ca_path), str(tls.cert_path), str(tls.key_path)), tuple(str(self.dir / n) for n in ("ca.pem", "cert.pem", "key.pem")))

    def test_a_loopback_plaintext_cluster_has_no_tls(self):
        OpenShellClient.from_cluster("ws", oc.parse_record("lab", {"endpoint": "127.0.0.1:50051"}), environ={})
        self.assertIsNone(self.fake.call_args.kwargs["tls"])
        self.assertIsNone(self.fake.call_args.kwargs["bearer_token"])

    def test_every_check_is_repeated_at_connect_time_and_fails_closed(self):
        key = self.dir / "key.pem"
        config = self.config(tls_cert=str(self.dir / "cert.pem"), tls_key=str(key))
        os.chmod(key, 0o644)  # loosened after registration
        with self.assertRaisesRegex(OpenShellUnavailable, "chmod 600"):
            OpenShellClient.from_cluster("ws", config, environ={})
        os.chmod(key, 0o600)
        key.unlink()
        key.symlink_to(self.dir / "ca.pem")  # swapped for a symlink
        with self.assertRaises(OpenShellUnavailable):
            OpenShellClient.from_cluster("ws", config, environ={})
        key.unlink()
        os.mkfifo(key)  # swapped for a FIFO: refused without blocking
        with self.assertRaises(OpenShellUnavailable):
            OpenShellClient.from_cluster("ws", config, environ={})
        self.fake.assert_not_called()

    def test_a_missing_bearer_token_variable_is_not_a_silent_downgrade(self):
        config = self.config(bearer_token_env="OPENSHELL_CLUSTER_TOKEN_LAB")
        with self.assertRaisesRegex(OpenShellUnavailable, "not set"):
            OpenShellClient.from_cluster("ws", config, environ={})
        self.fake.assert_not_called()

    def test_a_remote_config_that_lost_its_ca_is_refused(self):
        config = oc.ClusterConfig(name="lab", endpoint="gw.example.com:443")  # built around parse_record
        with self.assertRaisesRegex(OpenShellUnavailable, "requires TLS"):
            OpenShellClient.from_cluster("ws", config, environ={})

    def test_the_error_never_contains_the_token(self):
        config = self.config(bearer_token_env="OPENSHELL_CLUSTER_TOKEN_LAB", tls_cert=str(self.dir / "cert.pem"), tls_key=str(self.dir / "key.pem"))
        os.chmod(self.dir / "key.pem", 0o644)
        with self.assertRaises(OpenShellUnavailable) as caught:
            OpenShellClient.from_cluster("ws", config, environ={"OPENSHELL_CLUSTER_TOKEN_LAB": "tok-secret-123"})
        self.assertNotIn("tok-secret-123", str(caught.exception))


class _NotFound(grpc.RpcError, grpc.Call):
    def code(self):
        return grpc.StatusCode.NOT_FOUND

    def details(self):
        return "workspace not found"


class _Unavailable(_NotFound):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE


class ListSandboxesTests(RedisCase):
    """Ground truth from a live OpenShell v0.1.12 run: `list` yields `Page`s, and a new workspace is NOT_FOUND."""

    def client(self, listing):
        sdk = MagicMock()
        sdk.list.side_effect = listing if isinstance(listing, BaseException) else None
        if not isinstance(listing, BaseException):
            sdk.list.return_value = listing
        return OpenShellClient(f"{self.pod}-{self.tenant}", sandbox_client=sdk, workspace_client=MagicMock()), sdk

    def test_pages_from_the_real_pager_are_flattened_across_continuation_tokens(self):
        pages = {"": Page(items=[_ref("a", "a", self.pod, self.tenant)], next_page_token="t1"),
                 "t1": Page(items=[_ref("b", "b", self.pod, self.tenant), _ref("c", "c", self.pod, self.tenant)], next_page_token="")}
        client, _ = self.client(Pager(lambda token: pages[token]))
        self.assertEqual([ref.name for ref in client.list_sandboxes()], ["a", "b", "c"])

    def test_direct_refs_and_empty_pages_still_work(self):
        client, _ = self.client(iter([_ref("a", "a", self.pod, self.tenant)]))
        self.assertEqual([ref.name for ref in client.list_sandboxes()], ["a"])
        client, _ = self.client(iter([Page(items=[], next_page_token="")]))
        self.assertEqual(client.list_sandboxes(), [])

    def test_a_workspace_that_does_not_exist_yet_has_no_sandboxes(self):
        client, _ = self.client(_NotFound())
        self.assertEqual(client.list_sandboxes(), [])

    def test_a_not_found_raised_while_paging_is_also_empty_but_other_errors_are_an_outage(self):
        def broken(token):
            raise _NotFound()
        client, _ = self.client(Pager(broken))
        self.assertEqual(client.list_sandboxes(), [])
        client, _ = self.client(_Unavailable())
        with self.assertRaises(OpenShellUnavailable):
            client.list_sandboxes()

    def test_the_reconciler_retires_a_let_go_agents_sandbox_listed_as_a_page(self):
        stale = _ref(sandbox_name("gone"), "gone", self.pod, self.tenant)
        kept = _ref(sandbox_name("sbx"), "sbx", self.pod, self.tenant)
        self.enrol("sbx")
        client, sdk = self.client(Pager(lambda token: Page(items=[stale, kept], next_page_token="")))
        sdk.get.side_effect = lambda name, **kw: {stale.name: stale, kept.name: kept}[name]
        rec = OpenShellReconciler(pod=self.pod, tenant=self.tenant, redis_url="redis://unused", image="img:1")
        summary = rec.reconcile_once(self.r, client)
        self.assertEqual(summary["deleted"], ["gone"])
        sdk.delete.assert_called_once()
        self.assertEqual(sdk.delete.call_args.args[0], stale.name)

    def test_the_reconciler_creates_the_first_sandbox_of_a_workspace_that_does_not_exist_yet(self):
        self.enrol("sbx")
        client, sdk = self.client(_NotFound())
        sdk.get.side_effect = _NotFound()
        sdk.wait_ready.return_value = SimpleNamespace(id="id-new", name=sandbox_name("sbx"))
        rec = OpenShellReconciler(pod=self.pod, tenant=self.tenant, redis_url="redis://unused", image="img:1")
        summary = rec.reconcile_once(self.r, client)
        self.assertEqual(summary["created"], ["sbx"])
        self.assertEqual(summary["errors"], [])


class EnvGatewayClientTests(unittest.TestCase):
    """The env-backed `default` gateway is held to the same fail-closed policy as a registered cluster."""

    def setUp(self):
        self.dir = Path(os.path.realpath(self.enterContext(tempfile.TemporaryDirectory())))
        for name, mode in (("ca.pem", 0o644), ("cert.pem", 0o644), ("key.pem", 0o600)):
            (self.dir / name).write_text("pem")
            (self.dir / name).chmod(mode)
        self.fake = self.enterContext(patch.object(client_module, "SandboxClient"))
        self.env = self.enterContext(patch.dict(os.environ))
        for name in [n for n in os.environ if n.startswith("OPENSHELL_GATEWAY_")]:
            os.environ.pop(name)

    def configure(self, endpoint, **tls):
        for name in [n for n in os.environ if n.startswith("OPENSHELL_GATEWAY_TLS_")]:
            os.environ.pop(name)
        os.environ["OPENSHELL_GATEWAY_ENDPOINT"] = endpoint
        for key, value in tls.items():
            os.environ[f"OPENSHELL_GATEWAY_TLS_{key.upper()}"] = str(self.dir / value) if value else ""

    def test_plaintext_is_for_literal_loopback_only(self):
        for endpoint in ("127.0.0.1:50051", "localhost:50051", "[::1]:50051"):
            self.configure(endpoint)
            OpenShellClient("ws")
            self.assertIsNone(self.fake.call_args.kwargs["tls"], endpoint)
        self.fake.reset_mock()
        for endpoint in ("172.16.1.29:17670", "gw.example.com:443", "127.0.0.2:1", "0.0.0.0:1"):
            self.configure(endpoint)
            with self.assertRaisesRegex(OpenShellUnavailable, "OPENSHELL_GATEWAY_TLS_CA"):
                OpenShellClient("ws")
        self.fake.assert_not_called()  # no channel of any kind was built

    def test_an_explicit_endpoint_is_held_to_the_same_rule(self):
        self.configure("127.0.0.1:1")
        with self.assertRaisesRegex(OpenShellUnavailable, "OPENSHELL_GATEWAY_TLS_CA"):
            OpenShellClient("ws", endpoint="10.0.0.5:17670")
        self.fake.assert_not_called()

    def test_a_remote_gateway_with_a_ca_or_mtls_builds_a_tls_channel_with_the_env_bearer_token(self):
        self.configure("172.16.1.29:17670", ca="ca.pem")
        OpenShellClient("ws")
        tls = self.fake.call_args.kwargs["tls"]
        self.assertEqual((str(tls.ca_path), tls.cert_path, tls.key_path), (str(self.dir / "ca.pem"), None, None))
        os.environ["OPENSHELL_GATEWAY_BEARER_TOKEN"] = "env-token"
        self.configure("172.16.1.29:17670", ca="ca.pem", cert="cert.pem", key="key.pem")
        OpenShellClient("ws")
        call = self.fake.call_args
        self.assertEqual(call.args, ("172.16.1.29:17670",))
        self.assertEqual((str(call.kwargs["tls"].cert_path), str(call.kwargs["tls"].key_path)), (str(self.dir / "cert.pem"), str(self.dir / "key.pem")))
        self.assertEqual(call.kwargs["bearer_token"], "env-token")

    def test_half_mtls_is_refused_even_on_loopback(self):
        for tls in ({"cert": "cert.pem"}, {"key": "key.pem"}, {"ca": "ca.pem", "cert": "cert.pem"}):
            self.configure("127.0.0.1:1", **tls)
            with self.assertRaisesRegex(OpenShellUnavailable, "together"):
                OpenShellClient("ws")
        self.fake.assert_not_called()

    def test_the_tls_files_are_checked_like_a_clusters(self):
        self.configure("172.16.1.29:17670", ca="ca.pem", cert="cert.pem", key="key.pem")
        key = self.dir / "key.pem"
        key.chmod(0o644)
        with self.assertRaisesRegex(OpenShellUnavailable, "chmod 600"):
            OpenShellClient("ws")
        key.chmod(0o600)
        key.unlink()
        key.symlink_to(self.dir / "ca.pem")
        with self.assertRaises(OpenShellUnavailable):
            OpenShellClient("ws")
        key.unlink()
        os.mkfifo(key)
        with self.assertRaises(OpenShellUnavailable):
            OpenShellClient("ws")
        self.configure("172.16.1.29:17670", ca="missing.pem")
        with self.assertRaises(OpenShellUnavailable):
            OpenShellClient("ws")
        os.environ["OPENSHELL_GATEWAY_TLS_CA"] = "relative/ca.pem"
        with self.assertRaises(OpenShellUnavailable):
            OpenShellClient("ws")
        self.fake.assert_not_called()

    def test_an_empty_tls_variable_is_unset_not_a_path(self):
        self.configure("127.0.0.1:1", ca="", cert="", key="")
        OpenShellClient("ws")
        self.assertIsNone(self.fake.call_args.kwargs["tls"])

    def test_no_endpoint_is_still_unavailable(self):
        with self.assertRaisesRegex(OpenShellUnavailable, "no OpenShell gateway endpoint"):
            OpenShellClient("ws")


class EnvEndpointTests(unittest.TestCase):
    def test_a_url_in_the_gateway_endpoint_is_refused_before_dialling(self):
        for url in ("https://172.16.1.29:17670", "http://127.0.0.1:50051"):
            with self.assertRaisesRegex(OpenShellUnavailable, "bare host:port"):
                client_module._endpoint(url)
        self.assertEqual(client_module._endpoint("172.16.1.29:17670"), "172.16.1.29:17670")
        self.assertEqual(client_module._endpoint("[::1]:17670"), "[::1]:17670")


class DaemonEligibilityTests(RedisCase):
    def env(self, **extra):
        return {"POD": self.pod, "TENANT": self.tenant, "REDIS_URL": os.environ["REDIS_URL"], **extra}

    def test_registered_clusters_enable_the_reconciler_without_a_gateway_endpoint(self):
        self.assertNotIn("openshell_reconciler", daemons.enabled_daemon_modules(self.env()))
        self.add("lab")
        self.assertEqual(
            daemons.enabled_daemon_modules(self.env())["openshell_reconciler"], daemons.OPTIONAL_DAEMON_MODULES["openshell_reconciler"],
        )

    def test_the_endpoint_alone_still_enables_it(self):
        self.assertIn("openshell_reconciler", daemons.enabled_daemon_modules(self.env(OPENSHELL_GATEWAY_ENDPOINT="127.0.0.1:1")))

    def test_without_an_office_identity_or_with_unreachable_redis_it_is_off_and_never_raises(self):
        self.add("lab")
        self.assertNotIn("openshell_reconciler", daemons.enabled_daemon_modules({}))
        self.assertNotIn("openshell_reconciler", daemons.enabled_daemon_modules({"POD": self.pod}))
        unreachable = self.env(REDIS_URL="redis://127.0.0.1:1/0")
        self.assertNotIn("openshell_reconciler", daemons.enabled_daemon_modules(unreachable))


if __name__ == "__main__":
    unittest.main()
