"""`POST /agents/{agent}/port` and the frozen h-ui contract around it: grants, 403 for devices and cooperation
tokens, 400/404/409, Idempotency-Key, `switching` on the roster, `swap_in_progress` on the racing lifecycle
requests, and the delivery outcome. Real Redis in a throwaway tenant (REDIS_URL)."""

import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

H_APP = Path(__file__).resolve().parents[2] / "h-app"
for path in (str(H_APP), str(Path(__file__).resolve().parents[1])):
    if path not in sys.path:
        sys.path.insert(0, path)

from _office_redis_helper import isolated_office_redis
from test_api_v2_wave3 import raw_request

from core.channels import receive
from core.envelope import encode, parse
from core.keys import prefix
from lib import port_switch
from lib.agentlifecycle.lifecycle import switch_port
from lib.coop_tokens import grant
from lib.device_pairing import DeviceStore
from lib.port_switch import SwitchHooks
from modules.api import capabilities
from modules.api.server import ApiSettings, create_app
from modules.office.port import _lifecycle_opener

TOKEN = "operator-secret"


class PortApiCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="portapi"))
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.office.seed_registry({
            "api": "api", "host": "office", "alice": "tmux", "bob": "headless", "shell": "openshell", "coop-a": "api",
        })
        self.office.set_lead("alice")
        for agent in ("alice", "bob", "shell"):
            self.r.set(self.k(agent, "launch"), "claude")
        self.app = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=TOKEN), redis_client=self.r,
            memory_socket="/nonexistent/memory.sock",
        )
        self.device_token = DeviceStore(self.r, self.pod, self.tenant).add("Phone")[1]
        self.coop_token = grant(self.r, self.pod, self.tenant, "coop-a")[1]

    def k(self, agent, resource):
        return prefix(self.pod, self.tenant, agent=agent, resource=resource)

    def call(self, method, path, body=None, *, token=TOKEN, headers=None):
        code, response_headers, raw = raw_request(self.app, method, path, token=token, body=body, headers=headers)
        return code, (json.loads(raw) if raw else None)

    def post_port(self, agent, body, **kwargs):
        return self.call("POST", f"/agents/{agent}/port", body, **kwargs)

    def queued(self, kind="SwitchPort"):
        frames = [parse(raw) for raw in self.r.lrange(prefix(self.pod, self.tenant, "api", "egress"), 0, -1)]
        return [f for f in frames if f["kind"] == kind]

    def mark_switching(self, agent="alice", from_type="tmux", to_type="headless"):
        marker = port_switch.marker_json(from_type, to_type, "c" * 32, since="2026-12-01T10:00:00.000Z")
        self.r.set(self.k(agent, "switching"), marker, ex=100)
        return json.loads(marker)


class SwitchPortRouteTests(PortApiCase):
    def test_a_valid_request_is_202_with_the_frozen_shape_and_queues_one_switchport_for_the_host(self):
        code, body = self.post_port("alice", {"port_type": "headless", "model": "opus", "effort": "high"})
        self.assertEqual(code, 202)
        self.assertEqual(set(body), {"agent", "from_port_type", "port_type", "stream_id"})
        self.assertEqual((body["agent"], body["from_port_type"], body["port_type"]), ("alice", "tmux", "headless"))
        (frame,) = self.queued()
        self.assertEqual(frame["stream_id"], body["stream_id"])
        self.assertEqual(frame["l2"]["destination"], "host")
        self.assertEqual(frame["payload"], {"agent": "alice", "port_type": "headless", "model": "opus", "effort": "high"})

    def test_the_other_direction_and_omitted_model_and_effort(self):
        code, body = self.post_port("bob", {"port_type": "tmux"})
        self.assertEqual((code, body["from_port_type"], body["port_type"]), (202, "headless", "tmux"))
        self.assertEqual(self.queued()[0]["payload"], {"agent": "bob", "port_type": "tmux"})
        code, _ = self.post_port("alice", {"port_type": "headless", "model": None, "effort": None})
        self.assertEqual(code, 202)
        self.assertEqual(self.queued()[1]["payload"], {"agent": "alice", "port_type": "headless"})

    def test_invalid_arguments_are_400_and_queue_nothing(self):
        for label, agent, body in (
            ("unknown field", "alice", {"port_type": "headless", "cwd": "/x"}),
            ("no port_type", "alice", {}),
            ("openshell is not a swap target", "alice", {"port_type": "openshell"}),
            ("api is not a swap target", "alice", {"port_type": "api"}),
            ("port_type not a string", "alice", {"port_type": 3}),
            ("tmux with a model", "bob", {"port_type": "tmux", "model": "opus"}),
            ("tmux with an effort", "bob", {"port_type": "tmux", "effort": "low"}),
            ("bad effort", "alice", {"port_type": "headless", "effort": "max"}),
            ("empty model", "alice", {"port_type": "headless", "model": ""}),
            ("multi-line model", "alice", {"port_type": "headless", "model": "a\nb"}),
            ("model not a string", "alice", {"port_type": "headless", "model": 7}),
        ):
            with self.subTest(label):
                code, body = self.post_port(agent, body)
                self.assertEqual(code, 400, body)
        self.assertEqual(self.queued(), [])

    def test_a_body_that_is_not_a_json_object_is_422_like_the_other_writes(self):
        code, _, _ = raw_request(self.app, "POST", "/agents/alice/port", token=TOKEN, body="[1]")
        self.assertEqual(code, 422)
        self.assertEqual(self.queued(), [])

    def test_unknown_and_system_participants_are_404(self):
        for agent in ("ghost", "host", "api", "Bad_Name", "123"):
            with self.subTest(agent=agent):
                self.assertEqual(self.post_port(agent, {"port_type": "headless"})[0], 404)
        self.assertEqual(self.queued(), [])

    def test_conflicts_are_409(self):
        self.r.set(self.k("bob", "cwd"), "/srv/project")
        self.r.set(self.k("alice", "launch"), "bash")
        self.r.hset(prefix(self.pod, self.tenant, resource="registry"), "tmuxbash", "tmux")
        for label, agent, body in (
            ("already headless", "bob", {"port_type": "headless"}),
            ("already tmux", "alice", {"port_type": "tmux"}),
            ("openshell colleague", "shell", {"port_type": "tmux"}),
            ("api participant", "coop-a", {"port_type": "tmux"}),
            ("custom workspace cannot go to tmux", "bob", {"port_type": "tmux"}),
            ("cli that cannot run headless", "alice", {"port_type": "headless"}),
        ):
            with self.subTest(label):
                self.assertEqual(self.post_port(agent, body)[0], 409, label)
        self.assertEqual(self.queued(), [])

    def test_a_swap_already_in_flight_is_409_swap_in_progress(self):
        self.mark_switching("alice")
        code, body = self.post_port("alice", {"port_type": "headless"})
        self.assertEqual((code, body["detail"], body["reason"]), (409, "swap_in_progress", "swap_in_progress"))
        self.assertEqual(self.post_port("bob", {"port_type": "tmux"})[0], 202)  # another agent is unaffected
        self.assertEqual(len(self.queued()), 1)

    def test_idempotency_key_replays_the_first_answer_and_queues_once(self):
        headers = {"Idempotency-Key": "swap-1"}
        first = self.post_port("alice", {"port_type": "headless", "model": "opus"}, headers=headers)
        again = self.post_port("alice", {"port_type": "headless", "model": "opus"}, headers=headers)
        self.assertEqual(first[0], 202)
        self.assertEqual(again, first)
        self.assertEqual(len(self.queued()), 1)
        changed = self.post_port("alice", {"port_type": "headless", "model": "sonnet"}, headers=headers)
        self.assertEqual(changed[0], 409)
        self.assertEqual(len(self.queued()), 1)

    def test_an_omitted_and_a_null_model_are_the_same_request_for_idempotency(self):
        headers = {"Idempotency-Key": "swap-null"}
        first = self.post_port("alice", {"port_type": "headless"}, headers=headers)
        self.assertEqual(self.post_port("alice", {"port_type": "headless", "model": None}, headers=headers), first)
        self.assertEqual(len(self.queued()), 1)

    def test_a_refused_request_does_not_burn_the_key(self):
        headers = {"Idempotency-Key": "swap-retry"}
        self.assertEqual(self.post_port("bob", {"port_type": "headless"}, headers=headers)[0], 409)
        self.assertEqual(self.post_port("bob", {"port_type": "tmux"}, headers=headers)[0], 202)

    def test_a_bad_idempotency_key_is_400(self):
        for key in ("", "has space", "k" * 129):
            with self.subTest(key=key):
                code, body = self.post_port("alice", {"port_type": "headless"}, headers={"Idempotency-Key": key})
                self.assertEqual(code, 400)
        self.assertEqual(self.queued(), [])

    def test_a_send_that_fails_releases_the_idempotency_key(self):
        from core.envelope import EnvelopeError

        headers = {"Idempotency-Key": "swap-boom"}
        with patch("modules.api.server.send", side_effect=EnvelopeError("nope")):
            self.assertEqual(self.post_port("alice", {"port_type": "headless"}, headers=headers)[0], 422)
        self.assertEqual(self.post_port("alice", {"port_type": "headless"}, headers=headers)[0], 202)


class OperatorOnlyTests(PortApiCase):
    def test_a_paired_device_gets_403_on_the_route_and_on_a_switchport_envelope(self):
        self.assertEqual(self.post_port("alice", {"port_type": "headless"}, token=self.device_token)[0], 403)
        envelope = {"kind": "SwitchPort", "payload": {"agent": "alice", "port_type": "headless"}}
        self.assertEqual(self.call("POST", "/agents/host/envelopes", envelope, token=self.device_token)[0], 403)
        self.assertEqual(self.queued(), [])
        # a device's pause is still fine: the allow-list did not shrink
        pause = {"kind": "PauseAgent", "payload": {"agent": "alice"}}
        self.assertEqual(self.call("POST", "/agents/host/envelopes", pause, token=self.device_token)[0], 202)

    def test_a_cooperation_token_gets_403_on_the_route_and_on_a_switchport_envelope(self):
        self.assertEqual(self.post_port("alice", {"port_type": "headless"}, token=self.coop_token)[0], 403)
        envelope = {"kind": "SwitchPort", "payload": {"agent": "alice", "port_type": "headless"}}
        self.assertEqual(self.call("POST", "/agents/host/envelopes", envelope, token=self.coop_token)[0], 403)
        self.assertEqual(self.call("POST", "/agents/alice/envelopes", envelope, token=self.coop_token)[0], 403)
        self.assertEqual(self.queued(), [])

    def test_no_token_is_401(self):
        self.assertEqual(self.post_port("alice", {"port_type": "headless"}, token=None)[0], 401)
        self.assertEqual(self.post_port("alice", {"port_type": "headless"}, token="wrong")[0], 401)

    def test_the_grant_is_the_operators_alone(self):
        self.assertIn("agents_switch_port", capabilities.OPERATOR_OFFICE_GRANTS)
        self.assertNotIn("agents_switch_port", capabilities.DEVICE_OFFICE_GRANTS)
        for token, expected in ((TOKEN, True), (self.device_token, False), (self.coop_token, False)):
            code, body = self.call("GET", "/capabilities", token=token)
            self.assertEqual(code, 200)
            self.assertEqual("agents_switch_port" in body["grants"]["office_grants"], expected)

    def test_the_operator_may_send_the_envelope_through_the_host_route_too(self):
        envelope = {"kind": "SwitchPort", "payload": {"agent": "alice", "port_type": "headless"}}
        self.assertEqual(self.call("POST", "/agents/host/envelopes", envelope)[0], 202)
        self.assertEqual(len(self.queued()), 1)


class SwitchingRosterTests(PortApiCase):
    def test_switching_is_null_for_everyone_when_nothing_is_in_flight(self):
        _, roster = self.call("GET", "/agents")
        self.assertTrue(all(row["switching"] is None for row in roster["agent_details"]))
        self.assertIsNone(self.call("GET", "/agents/alice")[1]["switching"])

    def test_an_in_flight_swap_shows_on_both_endpoints_and_lead_stays_steady(self):
        marker = self.mark_switching("alice")
        _, roster = self.call("GET", "/agents")
        rows = {row["agent"]: row for row in roster["agent_details"]}
        self.assertEqual(rows["alice"]["switching"], marker)
        self.assertEqual(set(rows["alice"]["switching"]), {"from", "to", "since", "stream_id"})
        self.assertIsNone(rows["bob"]["switching"])
        self.assertEqual((roster["lead"], rows["alice"]["lead"]), ("alice", True))
        status = self.call("GET", "/agents/alice")[1]
        self.assertEqual(status["switching"], marker)
        self.assertTrue(status["lead"])
        self.assertEqual(status["port_type"], "tmux")

    def test_a_corrupt_marker_reads_null_and_never_fails_the_listing(self):
        for raw in ("{nope", "[]", json.dumps({"from": "tmux", "to": "tmux", "since": "x", "stream_id": "a" * 32}), b"\xff\xfe"):
            with self.subTest(raw=raw):
                self.r.set(self.k("alice", "switching"), raw)
                code, roster = self.call("GET", "/agents")
                self.assertEqual(code, 200)
                self.assertTrue(all(row["switching"] is None for row in roster["agent_details"]))
                self.assertIsNone(self.call("GET", "/agents/alice")[1]["switching"])

    def test_a_marker_on_a_wrong_typed_key_reads_null(self):
        self.r.hset(self.k("alice", "switching"), "x", "y")
        self.assertEqual(self.call("GET", "/agents")[0], 200)
        self.assertIsNone(self.call("GET", "/agents/alice")[1]["switching"])

    def test_the_schema_names_switching_and_the_new_request_and_response(self):
        code, spec = self.call("GET", "/openapi.json")
        self.assertEqual(code, 200)
        schemas = spec["components"]["schemas"]
        for name in ("Switching", "SwitchPortRequest", "SwitchPortResponse"):
            self.assertIn(name, schemas)
        self.assertEqual(set(schemas["Switching"]["properties"]), {"from", "to", "since", "stream_id"})
        self.assertFalse(schemas["SwitchPortRequest"]["additionalProperties"])
        self.assertEqual(schemas["SwitchPortRequest"]["required"], ["port_type"])
        operation = spec["paths"]["/agents/{agent}/port"]["post"]
        self.assertEqual(operation["requestBody"]["content"]["application/json"]["schema"], {"$ref": "#/components/schemas/SwitchPortRequest"})
        self.assertIn("202", operation["responses"])

    def test_restdoc_documents_the_route(self):
        code, _, raw = raw_request(self.app, "GET", "/restdoc", token=TOKEN)
        page = raw.decode()
        self.assertEqual(code, 200)
        self.assertIn("/agents/{agent}/port", page)
        self.assertIn("drain_timeout", page)
        self.assertIn("unsent keystrokes", page)


class SwapInProgressTests(PortApiCase):
    def test_retire_pause_resume_stop_and_another_swap_are_409_while_a_swap_runs(self):
        self.mark_switching("alice")
        code, body = self.call("DELETE", "/agents/alice")
        self.assertEqual((code, body["detail"]), (409, "swap_in_progress"))
        for kind in ("PauseAgent", "ResumeAgent", "StopAgent", "SwitchPort"):
            with self.subTest(kind=kind):
                payload = {"agent": "alice"} if kind != "SwitchPort" else {"agent": "alice", "port_type": "headless"}
                code, body = self.call("POST", "/agents/host/envelopes", {"kind": kind, "payload": payload})
                self.assertEqual((code, body["detail"]), (409, "swap_in_progress"))
        self.assertEqual(self.queued("StopAgent") + self.queued("PauseAgent") + self.queued("ResumeAgent") + self.queued(), [])

    def test_a_device_pause_of_a_swapping_agent_is_409_too(self):
        self.mark_switching("alice")
        pause = {"kind": "PauseAgent", "payload": {"agent": "alice"}}
        self.assertEqual(self.call("POST", "/agents/host/envelopes", pause, token=self.device_token)[0], 409)

    def test_other_agents_and_plain_messages_are_not_blocked(self):
        self.mark_switching("alice")
        self.assertEqual(self.call("DELETE", "/agents/bob")[0], 202)
        pause = {"kind": "PauseAgent", "payload": {"agent": "bob"}}
        self.assertEqual(self.call("POST", "/agents/host/envelopes", pause)[0], 202)
        self.assertEqual(self.call("POST", "/agents/alice/envelopes", {"text": "hello"})[0], 202)

    def test_everything_is_allowed_again_once_the_marker_is_gone(self):
        self.mark_switching("alice")
        self.assertEqual(self.call("DELETE", "/agents/alice")[0], 409)
        self.r.delete(self.k("alice", "switching"))
        self.assertEqual(self.call("DELETE", "/agents/alice")[0], 202)


class DeliveryOutcomeTests(PortApiCase):
    def host_runs(self, stream_id, hooks=None, drain=2):
        """The host drains the queued SwitchPort through the real receive() and lifecycle."""
        egress = prefix(self.pod, self.tenant, "api", "egress")
        (raw,) = [r for r in self.r.lrange(egress, 0, -1) if parse(r)["stream_id"] == stream_id]
        self.r.lrem(egress, 1, raw)  # the switch forwards it: it leaves egress for the host's ingress
        self.r.rpush(prefix(self.pod, self.tenant, "host", "ingress"), raw)
        hooks = hooks or SwitchHooks()
        receive(
            self.r, pod=self.pod, tenant=self.tenant, agent="host", timeout=0, blocking=False, module="office",
            openers={"SwitchPort": lambda env: _lifecycle_opener(
                switch_port, r=self.r, pod=self.pod, tenant=self.tenant, envelope=env, hooks=hooks,
                drain_timeout=drain, window_timeout=0.2,
            )},
        )

    def test_a_completed_swap_is_delivered_and_the_roster_shows_the_new_port(self):
        _, body = self.post_port("alice", {"port_type": "headless", "model": "opus"})
        self.host_runs(body["stream_id"])
        code, delivery = self.call("GET", f"/deliveries/{body['stream_id']}")
        self.assertEqual((code, delivery["state"], delivery["reason"]), (200, "delivered", None))
        status = self.call("GET", "/agents/alice")[1]
        self.assertEqual((status["port_type"], status["switching"], status["lead"]), ("headless", None, True))
        row = next(r for r in self.call("GET", "/agents")[1]["agent_details"] if r["agent"] == "alice")
        self.assertEqual((row["port_type"], row["model"]), ("headless", "opus"))
        self.assertTrue(row["capabilities"]["supports_new_session"])  # the roster now reads the headless capabilities
        self.assertEqual(row["capabilities"]["tuning"]["model"]["fixed"], "opus")

    def test_each_failure_is_failed_with_its_stable_reason(self):
        # drain_timeout: bob is mid-turn
        _, drained = self.post_port("bob", {"port_type": "tmux"})
        self.r.set(prefix(self.pod, self.tenant, "bob", "delivering"), "running-turn", px=30_000)
        self.host_runs(drained["stream_id"], drain=0.2)
        self.r.delete(prefix(self.pod, self.tenant, "bob", "delivering"))
        # invalid_state: the agent became openshell between the 202 and the host
        _, invalid = self.post_port("alice", {"port_type": "headless"})
        self.r.hset(prefix(self.pod, self.tenant, resource="registry"), "alice", "openshell")
        self.host_runs(invalid["stream_id"])
        self.r.hset(prefix(self.pod, self.tenant, resource="registry"), "alice", "tmux")
        # host_error: Redis refused the flip
        _, errored = self.post_port("alice", {"port_type": "headless"})
        with patch("lib.port_switch.flip_registry", side_effect=ConnectionError("down")):
            self.host_runs(errored["stream_id"])
        for body, reason in ((drained, "drain_timeout"), (invalid, "invalid_state"), (errored, "host_error")):
            with self.subTest(reason=reason):
                code, delivery = self.call("GET", f"/deliveries/{body['stream_id']}")
                self.assertEqual((code, delivery["state"], delivery["reason"]), (200, "failed", reason))
        self.assertEqual(self.call("GET", "/agents/bob")[1]["port_type"], "headless")  # drain_timeout left it untouched
        self.assertIsNone(self.call("GET", "/agents/bob")[1]["switching"])

    def test_other_deliveries_carry_a_null_reason(self):
        _, sent = self.call("POST", "/agents/alice/envelopes", {"text": "hi"})
        code, delivery = self.call("GET", f"/deliveries/{sent['stream_id']}")
        self.assertEqual((code, delivery["reason"]), (200, None))
        code, delivery = self.call("GET", f"/deliveries/{uuid4().hex}")
        self.assertEqual((code, delivery["state"], delivery["reason"]), (200, "unknown", None))


if __name__ == "__main__":
    unittest.main()
