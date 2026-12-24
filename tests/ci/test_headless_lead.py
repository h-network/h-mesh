"""The first colleague of ANY colleague port type (`tmux`, `headless`, `openshell`) claims the office lead: the claim
is atomic with the registry row (`_PUBLISH_HEADLESS_MEMBERSHIP_LUA`), keeps an incumbent, and a rejected hire claims
nothing. Real Redis in a throwaway tenant (REDIS_URL), through the lifecycle functions and the REST API."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

H_APP = Path(__file__).resolve().parents[2] / "h-app"
for path in (str(H_APP), str(Path(__file__).resolve().parents[1]), str(Path(__file__).resolve().parent)):
    if path not in sys.path:
        sys.path.insert(0, path)

from _office_redis_helper import isolated_office_redis
from test_api_v2_wave3 import raw_request

from core.keys import incarnation_key, prefix
from lib import openshell_clusters as oc
from lib.agentlifecycle.lifecycle import (
    _PUBLISH_HEADLESS_MEMBERSHIP_LUA, ProvableLifecycleRejection, start_agent, stop_agent, switch_port,
)
from lib.port_switch import SwitchHooks
from modules.api.server import ApiSettings, create_app

TOKEN = "operator-secret"


class LeadCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="hlead"))
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.office.seed_registry({"api": "api", "host": "office"})
        self.app = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN), redis_client=self.r,
            memory_socket="/nonexistent/memory.sock",
        )
        self.tmp = Path(os.path.realpath(self.enterContext(tempfile.TemporaryDirectory())))

    @property
    def lead_key(self):
        return prefix(self.pod, self.tenant, resource="lead")

    def lead(self):
        value = self.r.get(self.lead_key)
        return value.decode() if value is not None else None

    def start(self, agent, port_type, **payload):
        envelope = {"kind": "StartAgent", "payload": {"agent": agent, "port_type": port_type, "cli": "claude", **payload}, "correlation_id": "c" * 32}
        start_agent(
            self.r, pod=self.pod, tenant=self.tenant, envelope=envelope,
            replace_window=lambda name: None, available_profiles=lambda pod, tenant: None,
        )

    def stop(self, agent):
        stop_agent(self.r, pod=self.pod, tenant=self.tenant, envelope={"kind": "StopAgent", "payload": {"agent": agent}}, kill_window=lambda a: None)

    def api(self, path):
        code, _, raw = raw_request(self.app, "GET", path, token=TOKEN)
        return code, json.loads(raw)

    def add_cluster(self, name="dc-a"):
        files = {}
        for label, mode in (("ca", 0o644), ("cert", 0o644), ("key", 0o600)):
            path = self.tmp / f"{name}-{label}.pem"
            path.write_text("pem")
            path.chmod(mode)
            files[f"tls_{label}"] = str(path)
        oc.add_cluster(self.r, self.pod, self.tenant, name, {"endpoint": "gw.example.com:443", **files})


class FirstColleagueClaimsLeadTests(LeadCase):
    def test_the_first_headless_hire_claims_the_lead(self):
        self.start("hal", "headless")
        self.assertEqual(self.lead(), "hal")

    def test_later_hires_of_any_colleague_port_type_keep_the_incumbent(self):
        self.start("hal", "headless")
        for agent, port_type in (("ivy", "headless"), ("tess", "tmux"), ("olga", "openshell")):
            self.start(agent, port_type)
            self.assertEqual(self.lead(), "hal", agent)

    def test_a_tmux_lead_is_kept_by_later_headless_and_openshell_hires(self):
        self.start("tess", "tmux")
        self.assertEqual(self.lead(), "tess")
        self.start("hal", "headless")
        self.start("olga", "openshell")
        self.assertEqual(self.lead(), "tess")

    def test_the_first_openshell_hire_claims_the_lead_default_gateway_or_named_cluster(self):
        self.start("olga", "openshell")
        self.assertEqual(self.lead(), "olga")
        self.r.delete(self.lead_key)
        self.add_cluster()
        self.stop("olga")
        self.start("clara", "openshell", cluster="dc-a")
        self.assertEqual(self.lead(), "clara")

    def test_a_rejected_openshell_hire_claims_no_lead_and_writes_nothing(self):
        with self.assertRaises(ProvableLifecycleRejection):
            self.start("olga", "openshell", cluster="missing")
        self.assertIsNone(self.lead())
        self.assertFalse(self.r.hexists(prefix(self.pod, self.tenant, resource="registry"), "olga"))
        # the script itself, called as the lifecycle does when the cluster is removed between check and publish
        keys = [
            prefix(self.pod, self.tenant, resource="registry"), incarnation_key(self.pod, self.tenant, "olga"),
            *(prefix(self.pod, self.tenant, agent="olga", resource=r) for r in ("launch", "profile", "provider", "model", "effort", "cwd", "skip-permissions", "claude-tools")),
            prefix(self.pod, self.tenant, agent="olga", resource="openshell.cluster"), oc.clusters_key(self.pod, self.tenant), self.lead_key,
        ]
        args = ["olga", "openshell", "inc", "claude", "", "", "", "", "", "", "0", "", "ghost"]
        self.assertEqual(self.r.eval(_PUBLISH_HEADLESS_MEMBERSHIP_LUA, 13, *keys, *args), 0)
        self.assertIsNone(self.lead())
        self.assertFalse(self.r.hexists(keys[0], "olga"))

    def test_a_rejected_hire_does_not_displace_or_set_the_incumbent_either(self):
        self.start("hal", "headless")
        with self.assertRaises(ProvableLifecycleRejection):
            self.start("olga", "openshell", cluster="missing")
        self.assertEqual(self.lead(), "hal")

    def test_an_api_participant_never_claims_the_lead_and_the_first_headless_colleague_after_it_does(self):
        self.office.seed_registry({"relay-1": "api"})
        self.assertIsNone(self.lead())
        self.start("hal", "headless")
        self.assertEqual(self.lead(), "hal")

    def test_a_non_colleague_start_does_not_claim_the_lead(self):
        self.start("hook", "api")
        self.assertIsNone(self.lead())
        self.start("hal", "headless")
        self.assertEqual(self.lead(), "hal")

    def test_re_enrolling_the_incumbent_or_another_agent_changes_nothing_and_an_empty_lead_is_claimed(self):
        self.start("hal", "headless")
        self.start("hal", "headless")
        self.assertEqual(self.lead(), "hal")
        self.r.set(self.lead_key, "")  # an office created before this change, or one whose lead key was cleared
        self.start("ivy", "headless")
        self.assertEqual(self.lead(), "ivy")

    def test_a_lead_key_of_the_wrong_type_fails_before_anything_is_written(self):
        self.r.hset(self.lead_key, "x", "y")  # WRONGTYPE for GET
        with self.assertRaises(Exception):
            self.start("hal", "headless")
        self.assertFalse(self.r.hexists(prefix(self.pod, self.tenant, resource="registry"), "hal"))
        self.assertFalse(self.r.exists(incarnation_key(self.pod, self.tenant, "hal")))

    def test_the_script_still_works_with_the_old_ten_and_twelve_key_calls_and_claims_no_lead_there(self):
        for arity in (10, 12):
            keys = [
                prefix(self.pod, self.tenant, resource="registry"), incarnation_key(self.pod, self.tenant, "old"),
                *(prefix(self.pod, self.tenant, agent="old", resource=r) for r in ("launch", "profile", "provider", "model", "effort", "cwd", "skip-permissions", "claude-tools")),
                prefix(self.pod, self.tenant, agent="old", resource="openshell.cluster"), oc.clusters_key(self.pod, self.tenant),
            ][:arity]
            args = ["old", "headless", "inc", "claude", "", "", "", "", "", "", "0", ""] + (["" ] if arity == 12 else [])
            self.assertEqual(self.r.eval(_PUBLISH_HEADLESS_MEMBERSHIP_LUA, arity, *keys, *args), 1)
            self.assertEqual(self.r.hget(keys[0], "old"), b"headless")
        self.assertIsNone(self.lead())


class LeadRetirementTests(LeadCase):
    def test_retiring_a_headless_lead_clears_the_lead_and_the_next_hire_claims_it(self):
        self.start("hal", "headless")
        self.start("ivy", "headless")
        self.stop("hal")
        self.assertIsNone(self.lead())
        self.start("olga", "openshell")
        self.assertEqual(self.lead(), "olga")

    def test_retiring_an_openshell_lead_clears_it_and_retiring_a_non_lead_keeps_it(self):
        self.start("olga", "openshell")
        self.start("hal", "headless")
        self.stop("hal")
        self.assertEqual(self.lead(), "olga")
        self.stop("olga")
        self.assertIsNone(self.lead())

    def test_a_retired_non_colleague_never_touches_the_lead(self):
        self.start("hal", "headless")
        self.office.seed_registry({"hook": "api"})
        self.stop("hook")
        self.assertEqual(self.lead(), "hal")


class LeadAcrossSwitchPortTests(LeadCase):
    def hooks(self):
        noop = lambda *args: None
        return SwitchHooks(
            flush_tmux=noop, flush_headless=noop, kill_window=noop, await_window=lambda agent, timeout: True, hand_off=noop, kick_agent=noop,
        )

    def swap(self, agent, port_type):
        from core.envelope import build, encode, parse

        envelope = parse(encode(build("SwitchPort", "api", "host", {"agent": agent, "port_type": port_type}, pod=self.pod, tenant=self.tenant)))
        switch_port(self.r, pod=self.pod, tenant=self.tenant, envelope=envelope, hooks=self.hooks(), drain_timeout=2, window_timeout=1)

    def test_a_headless_born_lead_stays_the_lead_across_headless_tmux_headless(self):
        self.start("hal", "headless")
        self.start("ivy", "headless")
        self.assertEqual(self.lead(), "hal")
        self.swap("hal", "tmux")
        self.assertEqual((self.lead(), self.r.hget(prefix(self.pod, self.tenant, resource="registry"), "hal")), ("hal", b"tmux"))
        self.assertEqual(self.api("/agents")[1]["lead"], "hal")
        self.swap("hal", "headless")
        self.assertEqual((self.lead(), self.r.hget(prefix(self.pod, self.tenant, resource="registry"), "hal")), ("hal", b"headless"))
        self.assertEqual(self.api("/agents")[1]["lead"], "hal")


class LeadOverTheApiTests(LeadCase):
    def test_roster_and_agent_status_report_a_headless_or_openshell_lead(self):
        self.start("hal", "headless")
        self.start("olga", "openshell")
        self.start("tess", "tmux")
        code, roster = self.api("/agents")
        self.assertEqual((code, roster["lead"]), (200, "hal"))
        flags = {d["agent"]: d["lead"] for d in roster["agent_details"]}
        self.assertEqual({a: flags[a] for a in ("hal", "olga", "tess", "api", "host")}, {"hal": True, "olga": False, "tess": False, "api": False, "host": False})
        self.assertIs(self.api("/agents/hal")[1]["lead"], True)
        self.assertIs(self.api("/agents/olga")[1]["lead"], False)

    def test_an_openshell_lead_is_reported_the_same_way(self):
        self.start("olga", "openshell")
        self.start("hal", "headless")
        code, roster = self.api("/agents")
        self.assertEqual(roster["lead"], "olga")
        self.assertIs(self.api("/agents/olga")[1]["lead"], True)
        self.assertIs(self.api("/agents/hal")[1]["lead"], False)

    def test_a_headless_only_office_no_longer_reads_lead_null(self):
        self.start("hal", "headless")
        roster = self.api("/agents")[1]
        self.assertEqual(roster["lead"], "hal")
        self.assertEqual([d["agent"] for d in roster["agent_details"] if d["lead"]], ["hal"])

    def test_retiring_the_lead_over_the_api_roster_reads_null_again(self):
        self.start("hal", "headless")
        self.stop("hal")
        self.assertIsNone(self.api("/agents")[1]["lead"])

    def test_an_api_participant_is_never_reported_as_lead_even_if_the_key_names_it(self):
        self.start("hal", "headless")
        self.r.set(self.lead_key, "api")
        roster = self.api("/agents")[1]
        self.assertIsNone(roster["lead"])
        self.assertFalse(any(d["lead"] for d in roster["agent_details"]))


if __name__ == "__main__":
    unittest.main()
