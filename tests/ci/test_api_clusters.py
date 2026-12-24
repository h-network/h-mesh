"""Operator REST for named OpenShell clusters: `GET/POST /clusters`, `DELETE /clusters/{name}`, the `cluster` field of
`POST /agents`, and the additive `cluster` on the roster and agent status. Operator only: 403 for paired devices and
cooperation tokens. Nothing secret is ever accepted or returned. Real Redis in a throwaway tenant (REDIS_URL)."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
for path in (str(H_APP), str(Path(__file__).resolve().parents[1]), str(Path(__file__).resolve().parent)):
    if path not in sys.path:
        sys.path.insert(0, path)

from _office_redis_helper import isolated_office_redis
from test_api_v2_wave3 import raw_request

from core.keys import prefix
from core.envelope import parse
from lib import openshell_clusters as oc
from lib.coop_tokens import grant
from lib.device_pairing import DeviceStore
from modules.api import capabilities
from modules.api.server import ApiSettings, create_app

TOKEN = "operator-secret"
SECRET_ENV = "OPENSHELL_CLUSTER_TOKEN_LAB"
SECRET_VALUE = "tok-super-secret-value"


class ClusterApiCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="clapi"))
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.office.seed_registry({"api": "api", "host": "office", "alice": "tmux", "bob": "headless", "sbx": "openshell", "coop-a": "api"})
        self.office.set_lead("alice")
        self.app = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN), redis_client=self.r,
            memory_socket="/nonexistent/memory.sock",
        )
        self.device_token = DeviceStore(self.r, self.pod, self.tenant).add("Phone")[1]
        self.coop_token = grant(self.r, self.pod, self.tenant, "coop-a")[1]
        self.tmp = Path(os.path.realpath(self.enterContext(tempfile.TemporaryDirectory())))
        self.ca, self.cert, self.key = (self.file(n, m) for n, m in (("ca.pem", 0o644), ("cert.pem", 0o644), ("key.pem", 0o600)))
        self.enterContext(patch.dict(os.environ, {SECRET_ENV: SECRET_VALUE}))
        for name in ("OPENSHELL_GATEWAY_ENDPOINT", "OPENSHELL_GATEWAY_TLS_CA", "OPENSHELL_GATEWAY_TLS_CERT", "OPENSHELL_GATEWAY_TLS_KEY",
                     "OPENSHELL_GATEWAY_BEARER_TOKEN", "OPENSHELL_SANDBOX_IMAGE", "OPENSHELL_SANDBOX_POLICY_JSON"):
            self.enterContext(patch.dict(os.environ)).pop(name, None)

    def file(self, name, mode):
        path = self.tmp / name
        path.write_text("pem")
        path.chmod(mode)
        return str(path)

    def k(self, agent, resource):
        return prefix(self.pod, self.tenant, agent=agent, resource=resource)

    def call(self, method, path, body=None, *, token=TOKEN):
        code, _, raw = raw_request(self.app, method, path, token=token, body=body)
        return code, (json.loads(raw) if raw else None), raw

    def body(self, **overrides):
        base = {"name": "lab", "endpoint": "gw.example.com:443", "tls_ca": self.ca, "tls_cert": self.cert, "tls_key": self.key}
        base.update(overrides)
        return base

    def create(self, **overrides):
        return self.call("POST", "/clusters", self.body(**overrides))

    def sent(self, kind="StartAgent"):
        frames = [parse(raw) for raw in self.r.lrange(prefix(self.pod, self.tenant, "api", "egress"), 0, -1)]
        return [f for f in frames if f["kind"] == kind]


class ClusterRouteTests(ClusterApiCase):
    def test_create_is_201_with_the_redacted_summary_and_list_shows_it(self):
        code, body, raw = self.create(bearer_token_env=SECRET_ENV, image="img:1", policy_json='{"run_as_user": "u"}', description="lab")
        self.assertEqual(code, 201, body)
        self.assertEqual(body, {
            "name": "lab", "source": "registry", "endpoint": "gw.example.com:443", "tls_mode": "mtls", "has_bearer_token": True,
            "image": "img:1", "has_policy": True, "description": "lab", "agent_count": 0,
        })
        code, listing, raw = self.call("GET", "/clusters")
        self.assertEqual((code, listing), (200, {"clusters": [body]}))
        for secret in (SECRET_VALUE, SECRET_ENV, self.key, self.cert, self.ca, str(self.tmp), "run_as_user"):
            self.assertNotIn(secret, raw.decode())

    def test_nothing_secret_is_stored_in_redis(self):
        self.create(bearer_token_env=SECRET_ENV)
        for key in self.r.scan_iter(f"{prefix(self.pod, self.tenant)}:*"):
            self.assertNotIn(SECRET_VALUE.encode(), self.r.dump(key))
        stored = json.loads(self.r.hget(oc.clusters_key(self.pod, self.tenant), "lab"))
        self.assertEqual(stored["bearer_token_env"], SECRET_ENV)
        self.assertEqual(stored["tls_key"], self.key)

    def test_a_bearer_token_value_in_place_of_a_variable_name_is_refused_and_never_echoed(self):
        code, body, raw = self.create(bearer_token_env=SECRET_VALUE)
        self.assertEqual(code, 400)
        self.assertNotIn(SECRET_VALUE, raw.decode())
        code, body, _ = self.create(bearer_token=SECRET_VALUE)
        self.assertEqual(code, 400)
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 0)

    def test_the_has_bearer_token_flag_reflects_the_host_environment_only(self):
        self.create(bearer_token_env=SECRET_ENV)
        os.environ.pop(SECRET_ENV)
        self.assertFalse(self.call("GET", "/clusters")[1]["clusters"][0]["has_bearer_token"])

    def test_invalid_requests_are_400_and_register_nothing(self):
        os.chmod(self.key, 0o644)
        (self.tmp / "ln.pem").symlink_to(self.ca)
        for label, overrides in (
            ("loose key mode", {}),
            ("plaintext remote", {"tls_ca": None, "tls_cert": None, "tls_key": None}),
            ("half mtls", {"tls_key": None}),
            ("symlinked ca", {"tls_key": self.file("k2.pem", 0o600), "tls_ca": str(self.tmp / "ln.pem")}),
            ("relative path", {"tls_key": self.file("k3.pem", 0o600), "tls_ca": "ca.pem"}),
            ("missing file", {"tls_key": self.file("k4.pem", 0o600), "tls_ca": str(self.tmp / "none.pem")}),
            ("userinfo endpoint", {"tls_key": self.file("k5.pem", 0o600), "endpoint": "u:p@gw.example.com:443"}),
            ("https scheme", {"tls_key": self.file("ke.pem", 0o600), "endpoint": "https://gw.example.com:443"}),
            ("endpoint with a path", {"tls_key": self.file("k6.pem", 0o600), "endpoint": "gw.example.com:443/x"}),
            ("port 0", {"tls_key": self.file("k7.pem", 0o600), "endpoint": "gw.example.com:0"}),
            ("name default", {"tls_key": self.file("k8.pem", 0o600), "name": "default"}),
            ("bad name", {"tls_key": self.file("k9.pem", 0o600), "name": "Bad Name"}),
            ("name not a string", {"tls_key": self.file("ka.pem", 0o600), "name": 5}),
            ("unknown field", {"tls_key": self.file("kb.pem", 0o600), "surprise": 1}),
            ("bad policy", {"tls_key": self.file("kc.pem", 0o600), "policy_json": '{"nope": 1}'}),
            ("bad description", {"tls_key": self.file("kd.pem", 0o600), "description": "é"}),
        ):
            with self.subTest(label):
                body = self.body(**overrides)
                body = {k: v for k, v in body.items() if v is not None}
                self.assertEqual(self.call("POST", "/clusters", body)[0], 400, label)
        self.assertIn(self.call("POST", "/clusters", None)[0], (400, 422))
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 0)

    def test_a_deeply_nested_policy_is_400_not_500_and_a_stored_one_never_breaks_the_listing(self):
        deep = '{"a":' + "[" * 8000 + "]" * 8000 + "}"
        for nested in (deep, '{"a":' + "[" * 20000 + "]" * 20000 + "}"):
            code, body, _ = self.create(policy_json=nested)
            self.assertEqual(code, 400, body)
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 0)
        self.assertEqual(self.create()[0], 201)
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "deep", json.dumps({"endpoint": "127.0.0.1:1", "policy_json": deep}))
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "deeprow", "[" * 30000 + "]" * 30000)
        code, body, _ = self.call("GET", "/clusters")
        self.assertEqual(code, 200)
        rows = {c["name"]: c for c in body["clusters"]}
        self.assertEqual(rows["lab"]["endpoint"], "gw.example.com:443")
        self.assertIs(rows["deep"]["valid"], False)
        self.assertIs(rows["deeprow"]["valid"], False)
        self.assertEqual(self.call("DELETE", "/clusters/deep")[0], 200)

    def test_a_lone_surrogate_is_400_not_500_and_the_listing_survives_a_stored_one(self):
        for field in ("tls_ca", "tls_cert", "tls_key"):
            with self.subTest(field=field):
                body = self.body()
                body[field] = "/etc/h/\ud800.pem"
                code, _, _ = raw_request(self.app, "POST", "/clusters", token=TOKEN, body=body)
                self.assertEqual(code, 400)
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 0)
        self.assertEqual(self.create()[0], 201)
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "bad", json.dumps({**{k: v for k, v in self.body().items() if k != "name"}, "tls_ca": "/x/\ud800"}))
        code, body, _ = self.call("GET", "/clusters")
        self.assertEqual(code, 200)
        self.assertIs({c["name"]: c for c in body["clusters"]}["bad"]["valid"], False)

    def test_a_duplicate_name_and_the_limit_are_409(self):
        self.assertEqual(self.create()[0], 201)
        self.assertEqual(self.create(endpoint="other.example.com:443")[0], 409)
        for n in range(1, oc.MAX_CLUSTERS):
            self.assertEqual(self.create(name=f"c{n}x")[0], 201)
        self.assertEqual(self.create(name="onetoomany")[0], 409)

    def test_a_loopback_plaintext_cluster_is_allowed(self):
        code, body, _ = self.call("POST", "/clusters", {"name": "local", "endpoint": "127.0.0.1:50051"})
        self.assertEqual((code, body["tls_mode"]), (201, "plaintext-loopback"))

    def test_the_default_gateway_is_listed_from_the_environment_and_cannot_be_deleted(self):
        self.assertEqual(self.call("GET", "/clusters")[1], {"clusters": []})
        env = {"OPENSHELL_GATEWAY_ENDPOINT": "gw.example.com:443", "OPENSHELL_GATEWAY_TLS_CA": self.ca,
               "OPENSHELL_GATEWAY_BEARER_TOKEN": "env-bearer-value", "OPENSHELL_SANDBOX_IMAGE": "env:1"}
        with patch.dict(os.environ, env):
            self.create()
            code, body, raw = self.call("GET", "/clusters")
            names = [(c["name"], c["source"]) for c in body["clusters"]]
            self.assertEqual(names, [("default", "env"), ("lab", "registry")])
            default = body["clusters"][0]
            self.assertEqual((default["endpoint"], default["tls_mode"], default["has_bearer_token"], default["image"]),
                             ("gw.example.com:443", "tls", True, "env:1"))
            self.assertNotIn("env-bearer-value", raw.decode())
            self.assertNotIn(self.ca, raw.decode())
            self.assertEqual(self.call("DELETE", "/clusters/default")[0], 400)
            self.assertEqual(self.call("POST", "/clusters", {"name": "default", "endpoint": "127.0.0.1:1"})[0], 400)

    def test_a_default_gateway_that_would_be_plaintext_to_a_remote_host_is_listed_invalid(self):
        with patch.dict(os.environ, {"OPENSHELL_GATEWAY_ENDPOINT": "172.16.1.29:17670"}):
            code, body, _ = self.call("GET", "/clusters")
        self.assertEqual(code, 200)
        (default,) = body["clusters"]
        self.assertEqual((default["name"], default["source"], default["valid"]), ("default", "env", False))
        self.assertIn("OPENSHELL_GATEWAY_TLS_CA", default["error"])
        self.assertNotIn("tls_mode", default)
        with patch.dict(os.environ, {"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:50051"}):
            self.assertEqual(self.call("GET", "/clusters")[1]["clusters"][0]["tls_mode"], "plaintext-loopback")

    def test_agent_counts_include_unbound_agents_on_the_default(self):
        self.create()
        self.r.set(self.k("sbx", "openshell.cluster"), "lab")
        self.r.hset(prefix(self.pod, self.tenant, resource="registry"), "sbx2", "openshell")
        with patch.dict(os.environ, {"OPENSHELL_GATEWAY_ENDPOINT": "127.0.0.1:1"}):
            counts = {c["name"]: c["agent_count"] for c in self.call("GET", "/clusters")[1]["clusters"]}
        self.assertEqual(counts, {"default": 1, "lab": 1})

    def test_a_corrupt_row_is_listed_as_invalid_without_breaking_the_rest(self):
        self.create()
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "broken", "{not json")
        code, body, _ = self.call("GET", "/clusters")
        self.assertEqual(code, 200)
        rows = {c["name"]: c for c in body["clusters"]}
        self.assertEqual(rows["lab"]["endpoint"], "gw.example.com:443")
        self.assertIs(rows["broken"]["valid"], False)
        self.assertEqual(self.call("DELETE", "/clusters/broken")[0], 200)

    def test_delete_200_404_and_409_while_in_use(self):
        self.create()
        self.office.seed_registry({"bound": "openshell"})
        self.r.set(self.k("bound", "openshell.cluster"), "lab")
        code, body, _ = self.call("DELETE", "/clusters/lab")
        self.assertEqual(code, 409, body)
        self.assertEqual(self.call("GET", "/clusters")[1]["clusters"][0]["agent_count"], 1)
        self.r.hdel(prefix(self.pod, self.tenant, resource="registry"), "bound")
        self.assertEqual(self.call("DELETE", "/clusters/lab"), (200, {"deleted": "lab"}, b'{"deleted":"lab"}'))
        self.assertEqual(self.call("DELETE", "/clusters/lab")[0], 404)
        self.assertEqual(self.call("DELETE", "/clusters/Bad%20Name")[0], 404)
        self.assertEqual(self.call("GET", "/clusters")[1], {"clusters": []})


class ClusterAccessTests(ClusterApiCase):
    def test_the_grant_is_operator_only(self):
        self.assertIn("clusters", capabilities.OPERATOR_OFFICE_GRANTS)
        self.assertNotIn("clusters", capabilities.DEVICE_OFFICE_GRANTS)

    def test_devices_and_cooperation_tokens_get_403_on_every_cluster_route(self):
        self.create()
        for token in (self.device_token, self.coop_token):
            for method, path, body in (
                ("GET", "/clusters", None), ("POST", "/clusters", self.body(name="other")),
                ("DELETE", "/clusters/lab", None), ("DELETE", "/clusters/default", None),
            ):
                with self.subTest(method=method, path=path, token=token[:6]):
                    self.assertEqual(self.call(method, path, body, token=token)[0], 403)
        self.assertEqual(self.call("GET", "/clusters", token="wrong-token")[0], 401)
        self.assertEqual(self.r.hlen(oc.clusters_key(self.pod, self.tenant)), 1)

    def test_a_device_cannot_choose_a_cluster_when_hiring(self):
        self.create()
        self.assertEqual(self.call("POST", "/agents", {"name": "carol", "port_type": "openshell", "cluster": "lab"}, token=self.device_token)[0], 403)
        self.assertEqual(self.sent(), [])

    def test_whoami_and_capabilities_advertise_clusters_to_the_operator_only(self):
        operator = self.call("GET", "/capabilities")[1]
        self.assertIn("clusters", json.dumps(operator))
        for token in (self.device_token, self.coop_token):
            code, body, raw = self.call("GET", "/capabilities", token=token)
            if code == 200:
                self.assertNotIn("clusters", raw.decode())


class ClusterDocsTests(ClusterApiCase):
    def test_restdoc_documents_the_routes_and_the_security_rules(self):
        code, _, raw = raw_request(self.app, "GET", "/restdoc", token=TOKEN)
        page = raw.decode()
        self.assertEqual(code, 200)
        for text in ("/clusters", "/clusters/{name}", "bare `host:port`", "OPENSHELL_CLUSTER_TOKEN_", "mode 0600", "plaintext-loopback"):
            self.assertIn(text.replace("`", ""), page.replace("`", ""))

    def test_the_openapi_spec_lists_the_routes_with_their_statuses(self):
        paths = self.call("GET", "/openapi.json")[1]["paths"]
        self.assertEqual(set(paths["/clusters"]), {"get", "post"})
        self.assertIn("201", paths["/clusters"]["post"]["responses"])
        self.assertEqual(set(paths["/clusters/{name}"]), {"delete"})


class HireClusterTests(ClusterApiCase):
    def test_an_openshell_hire_carries_the_cluster_to_start_agent(self):
        self.create()
        code, body, _ = self.call("POST", "/agents", {"name": "carol", "port_type": "openshell", "cluster": "lab"})
        self.assertEqual(code, 202, body)
        (frame,) = self.sent()
        self.assertEqual(frame["payload"], {"agent": "carol", "port_type": "openshell", "cli": "claude", "cluster": "lab"})

    def test_omitting_the_cluster_sends_none(self):
        self.assertEqual(self.call("POST", "/agents", {"name": "carol", "port_type": "openshell"})[0], 202)
        self.assertNotIn("cluster", self.sent()[0]["payload"])

    def test_cluster_is_400_for_every_other_port_type_and_for_unknown_default_or_malformed_names(self):
        self.create()
        self.r.hset(oc.clusters_key(self.pod, self.tenant), "broken", "{")
        for label, body in (
            ("tmux", {"name": "carol", "port_type": "tmux", "cluster": "lab"}),
            ("headless", {"name": "carol", "cluster": "lab"}),
            ("unknown", {"name": "carol", "port_type": "openshell", "cluster": "nope"}),
            ("corrupt", {"name": "carol", "port_type": "openshell", "cluster": "broken"}),
            ("default", {"name": "carol", "port_type": "openshell", "cluster": "default"}),
            ("malformed", {"name": "carol", "port_type": "openshell", "cluster": "Bad Name"}),
            ("not a string", {"name": "carol", "port_type": "openshell", "cluster": 5}),
        ):
            with self.subTest(label):
                self.assertEqual(self.call("POST", "/agents", body)[0], 400, label)
        self.assertEqual(self.sent(), [])


class AgentClusterFieldTests(ClusterApiCase):
    def test_the_roster_and_status_expose_the_cluster_additively(self):
        self.create()
        self.r.set(self.k("sbx", "openshell.cluster"), "lab")
        self.office.seed_registry({"plain": "openshell"})
        details = {d["agent"]: d for d in self.call("GET", "/agents")[1]["agent_details"]}
        self.assertEqual(details["sbx"]["cluster"], "lab")
        self.assertEqual(details["plain"]["cluster"], "default")
        for agent in ("alice", "bob", "host", "api"):
            self.assertIn("cluster", details[agent])
            self.assertIsNone(details[agent]["cluster"], agent)
        self.assertEqual(self.call("GET", "/agents/sbx")[1]["cluster"], "lab")
        self.assertEqual(self.call("GET", "/agents/plain")[1]["cluster"], "default")
        self.assertIsNone(self.call("GET", "/agents/bob")[1]["cluster"])
        self.assertIsNone(self.call("GET", "/agents/alice")[1]["cluster"])

    def test_an_unreadable_binding_reads_null_never_a_guess(self):
        self.r.set(self.k("sbx", "openshell.cluster"), "Not A Name")
        self.assertIsNone(self.call("GET", "/agents/sbx")[1]["cluster"])

    def test_the_schemas_declare_the_new_fields(self):
        schemas = self.call("GET", "/openapi.json")[1]["components"]["schemas"]
        self.assertIn("cluster", schemas["AgentDetail"]["properties"])
        self.assertIn("cluster", schemas["AgentStatusResponse"]["properties"])
        self.assertIn("cluster", schemas["HireRequest"]["properties"])
        for name in ("ClusterCreateRequest", "ClusterSummary", "ClustersResponse", "ClusterDeleteResponse"):
            self.assertIn(name, schemas)
        self.assertNotIn("bearer_token", schemas["ClusterCreateRequest"]["properties"])
        self.assertNotIn("tls_key_pem", schemas["ClusterCreateRequest"]["properties"])


if __name__ == "__main__":
    unittest.main()
