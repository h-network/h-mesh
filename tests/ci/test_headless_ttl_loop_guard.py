"""Headless/openshell auto-replies carry the delivered flow's ttl/hops/correlation_id and never answer a reply.

Only fields the v4 envelope already has are used: the switch-stamped `ttl`/`hops`, `correlation_id` and the
body's `in_reply_to`. Real Redis in a throwaway tenant (REDIS_URL); the model run itself is stubbed."""

import base64
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
for path in (str(ROOT / "h-app"), str(ROOT / "tests")):
    if path not in sys.path:
        sys.path.insert(0, path)

from _office_redis_helper import isolated_office_redis

from core.channels import send
from core.envelope import EnvelopeError, build, encode, parse
from core.keys import interoffice_participants_key, prefix
from core.service import Switch
from lib.reply_policy import reply_fields, should_auto_reply
from modules.office import cli as office_cli
from modules.headless import port as headless_port
from modules.openshell import port as openshell_port

A_STREAM = "a" * 32
A_FLOW = "b" * 32


class EnvelopeCounterTests(unittest.TestCase):
    def test_build_defaults_are_unchanged_and_explicit_counters_ride_the_header(self):
        fresh = build("Message", "a", "b", {"text": "x"})
        self.assertEqual((fresh["ttl"], fresh["hops"]), (16, 0))
        carried = build("Message", "a", "b", {"text": "x"}, ttl=5, hops=11)
        self.assertEqual((carried["ttl"], carried["hops"]), (5, 11))
        wire = parse(encode(carried))
        self.assertEqual((wire["ttl"], wire["hops"]), (5, 11))
        self.assertEqual(build("Message", "a", "b", {}, ttl=0, hops=999)["ttl"], 0)

    def test_invalid_counters_are_refused(self):
        for kwargs in ({"ttl": 1000}, {"ttl": -1}, {"ttl": True}, {"ttl": "3"}, {"hops": 1000}, {"hops": 1.5}, {"hops": False}):
            with self.assertRaises(EnvelopeError, msg=kwargs):
                build("Message", "a", "b", {}, **kwargs)


class TurnEnvReadTests(unittest.TestCase):
    def read(self, **env):
        with patch.dict(os.environ, {f"H_MESH_TURN_{k}": v for k, v in env.items()}):
            return office_cli._turn_env_values()

    def test_valid_values_are_read_and_malformed_ones_are_ignored(self):
        self.assertEqual(self.read(TTL="9", HOPS="0", CORRELATION_ID=A_FLOW), (9, 0, A_FLOW))
        self.assertEqual(self.read(TTL="0", HOPS="1000", CORRELATION_ID="nope"), (None, None, None))
        self.assertEqual(self.read(TTL="", HOPS="-1"), (None, None, None))

    def test_an_absurdly_long_digit_string_is_ignored_not_an_int_conversion_error(self):
        self.assertEqual(self.read(TTL="9" * 5000, HOPS="9" * 5000), (None, None, None))


class GateUnitTests(unittest.TestCase):
    def gate(self, envelope, source="architect", r=None):
        return should_auto_reply(r or MagicMock(), pod="p", tenant="t", envelope=envelope, source=source)

    def test_watchdog_is_never_answered(self):
        self.assertEqual(self.gate({"ttl": 16}, source="watchdog"), (False, "watchdog"))

    def test_an_exhausted_ttl_is_never_answered_and_a_malformed_one_is_ignored(self):
        for ttl in (1, 0):
            self.assertEqual(self.gate({"ttl": ttl}), (False, "ttl_exhausted"))
        for ttl in (2, 15, None, True, "1", 1.0, [1]):
            self.assertEqual(self.gate({"ttl": ttl}), (True, "ok"), ttl)
        self.assertEqual(self.gate({}), (True, "ok"))

    def test_a_malformed_in_reply_to_is_ignored(self):
        for value in (None, "", 5, ["x"], "short", "Z" * 32, "A" * 32, "a" * 33):
            self.assertEqual(self.gate({"ttl": 9, "in_reply_to": value}), (True, "ok"), value)

    def test_a_registry_fault_while_classifying_the_sender_fails_open(self):
        broken = MagicMock()
        broken.hget.side_effect = RuntimeError("redis down")
        self.assertEqual(self.gate({"ttl": 9, "in_reply_to": A_STREAM}, r=broken), (True, "classify_failed"))

    def test_reply_fields_never_lose_an_answer_to_a_bad_counter(self):
        self.assertEqual(
            reply_fields({"correlation_id": A_FLOW, "ttl": 7, "hops": 3}, A_STREAM),
            {"correlation_id": A_FLOW, "in_reply_to": A_STREAM, "ttl": 7, "hops": 3},
        )
        self.assertEqual(
            reply_fields({"correlation_id": "nope", "ttl": True, "hops": "3"}, A_STREAM),
            {"correlation_id": A_STREAM, "in_reply_to": A_STREAM},
        )
        self.assertEqual(reply_fields({}, A_STREAM), {"correlation_id": A_STREAM, "in_reply_to": A_STREAM})


class OfficeCase(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="ttl"))
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.office.seed_registry({
            "api": "api", "host": "office", "telegram": "api", "relay": "api",
            "architect": "headless", "coder": "headless", "reviewer": "headless", "worker": "openshell", "tess": "tmux",
        })
        self.office.set_lead("architect")
        self.switch = Switch(self.r, pod=self.pod, tenant=self.tenant, poll_seconds=1, kick=lambda *a: None)

    def key(self, agent, resource):
        return prefix(self.pod, self.tenant, agent, resource)

    def post(self, source, destination, text="hello", **kwargs):
        return send(self.r, pod=self.pod, tenant=self.tenant, source=source, destination=destination, payload={"text": text}, **kwargs)

    def pump(self):
        """Forward everything waiting in any egress through the real switch."""
        while self.switch.step(timeout=0.05):
            pass

    def take(self, agent):
        raw = self.r.lpop(self.key(agent, "ingress"))
        self.assertIsNotNone(raw, f"{agent} was delivered nothing")
        return parse(raw)

    def egress(self, agent):
        return [parse(raw) for raw in self.r.lrange(self.key(agent, "egress"), 0, -1)]

    def dead(self, agent):
        return self.r.llen(self.key(agent, "dead"))

    def no_ingress(self, agent):
        self.assertEqual(self.r.llen(self.key(agent, "ingress")), 0, f"{agent} was delivered something")


class HeadlessCase(OfficeCase):
    def turn(self, agent, envelope, response, deliver=None, cwd="/tmp"):
        """Run the real `_deliver_message` (or `deliver`) for `agent` with the model replaced; return what it saw."""
        result = SimpleNamespace(ok=True, status="completed", response=response, returncode=0, run_id="run-1", error=None)
        memory = MagicMock()
        memory.commit_exchange.return_value = False
        seen = {}

        def build_env(r, pod, tenant, name, profile, provider, venv_bin=None, cli=None, turn=None):
            seen["turn"] = turn
            return {}

        with patch.object(headless_port, "ChatMemory", return_value=memory), \
                patch.object(headless_port, "recall_for_turn", return_value=(None, "")), \
                patch.object(headless_port, "_prepare_run_config", return_value=("claude", None, None, ["h-agent"])), \
                patch.object(headless_port, "_abort_if_pre_cancelled"), \
                patch.object(headless_port, "_build_env", side_effect=build_env), \
                patch.object(headless_port, "_agent_cwd", return_value=(cwd, False)), \
                patch.object(headless_port, "_seed_guide"), \
                patch.object(headless_port, "_set_presence"), \
                patch.object(headless_port, "_RunEvents"), \
                patch.object(headless_port, "_run_h_agent", return_value=result) as run, \
                patch.object(headless_port, "_record_usage"), \
                patch.object(headless_port, "log_record") as log:
            (deliver or headless_port._deliver_message)(self.r, self.pod, self.tenant, agent, envelope)
        seen["ran"] = run.call_count
        seen["suppressed"] = [c.kwargs.get("reason") for c in log.call_args_list if c.args[1] == "auto_reply_suppressed"]
        return seen


class HeadlessTraceTests(HeadlessCase):
    def test_the_tg_hl_check_in_ends_after_one_answer_per_peer(self):
        s1 = self.post("api", "architect", "check in with both agents")
        self.pump()
        first = self.take("architect")
        self.assertEqual(first["ttl"], 15)
        # architect answers the human and asks both peers (what its model would do through h-mesh-agent send)
        s4 = self.post("architect", "coder", "please confirm you can receive messages")
        s5 = self.post("architect", "reviewer", "please confirm you can receive messages")
        self.pump()
        to_coder, to_reviewer = self.take("coder"), self.take("reviewer")
        self.assertEqual((to_coder["stream_id"], to_reviewer["stream_id"]), (s4, s5))
        self.assertEqual((to_coder["ttl"], to_coder["hops"]), (15, 1))

        for name, request in (("coder", to_coder), ("reviewer", to_reviewer)):
            seen = self.turn(name, request, f"{name} is online and receiving")
            self.assertEqual((seen["ran"], seen["suppressed"]), (1, []))
        self.pump()
        answer_c, answer_r = self.take("architect"), self.take("architect")
        by_source = {m["l2"]["source"]: m for m in (answer_c, answer_r)}
        coder_answer = by_source["coder"]
        self.assertEqual(coder_answer["in_reply_to"], s4)
        self.assertEqual(coder_answer["correlation_id"], to_coder["correlation_id"])
        self.assertEqual((coder_answer["ttl"], coder_answer["hops"]), (14, 2))
        self.assertEqual(coder_answer["payload"], {"text": "coder is online and receiving"})

        # architect wakes up on each answer, runs its turn, and its stdout goes nowhere
        for answer in (answer_c, answer_r):
            seen = self.turn("architect", answer, "Acknowledged - standing by.")
            self.assertEqual((seen["ran"], seen["suppressed"]), (1, ["reply_to_reply"]))
        self.pump()
        for agent in ("coder", "reviewer", "architect", "api"):
            self.no_ingress(agent)
            self.assertEqual(self.egress(agent), [])
        self.assertEqual(s1, first["stream_id"])

    def test_a_one_way_board_notice_runs_the_turn_and_sends_nothing(self):
        self.post("tess", "coder", "[board] tess assigned you ticket x. Notice only.", ttl=2)
        self.pump()
        notice = self.take("coder")
        self.assertEqual(notice["ttl"], 1)
        seen = self.turn("coder", notice, "Understood - starting.")
        self.assertEqual((seen["ran"], seen["suppressed"]), (1, ["ttl_exhausted"]))
        self.pump()
        self.no_ingress("tess")

    def test_a_direct_api_message_is_always_answered_even_when_it_sets_in_reply_to(self):
        for client, irt in (("api", None), ("telegram", A_STREAM), ("api", "garbage")):
            kwargs = {} if irt is None or irt == "garbage" else {"in_reply_to": irt}
            self.post(client, "coder", "status?", **kwargs)
            self.pump()
            request = self.take("coder")
            seen = self.turn("coder", request, "All green.")
            self.assertEqual(seen["suppressed"], [], (client, irt))
            self.pump()
            answer = self.take(client)
            self.assertEqual((answer["in_reply_to"], answer["correlation_id"]), (request["stream_id"], request["correlation_id"]))

    def test_an_interoffice_relay_reply_is_not_bounced(self):
        self.r.hset(interoffice_participants_key(self.pod, self.tenant), "relay", "1")
        self.post("relay", "coder", "result of your question", in_reply_to=A_STREAM)
        self.pump()
        seen = self.turn("coder", self.take("coder"), "Thanks, got it.")
        self.assertEqual(seen["suppressed"], ["reply_to_reply"])
        # but a fresh question from the relay is answered
        self.post("relay", "coder", "a new question")
        self.pump()
        seen = self.turn("coder", self.take("coder"), "Here is the answer.")
        self.assertEqual(seen["suppressed"], [])

    def test_a_malformed_in_reply_to_does_not_drop_the_first_reply(self):
        envelope = {
            "stream_id": A_STREAM, "correlation_id": A_FLOW, "ttl": 12, "hops": 3, "in_reply_to": ["not", "an", "id"],
            "l2": {"source": "architect", "destination": "coder"}, "payload": {"text": "hello"}, "kind": "Message",
        }
        seen = self.turn("coder", envelope, "hello back")
        self.assertEqual(seen["suppressed"], [])
        (answer,) = self.egress("coder")
        self.assertEqual((answer["in_reply_to"], answer["correlation_id"], answer["ttl"], answer["hops"]), (A_STREAM, A_FLOW, 12, 3))

    def test_an_explicit_empty_answer_and_the_watchdog_still_send_nothing(self):
        self.post("architect", "coder", "hello")
        self.pump()
        self.assertEqual(self.turn("coder", self.take("coder"), "   ")["suppressed"], [])
        self.assertEqual(self.egress("coder"), [])
        alert = {"stream_id": A_STREAM, "ttl": 15, "l2": {"source": "watchdog", "destination": "coder"}, "payload": {"text": "idle"}}
        self.turn("coder", alert, "ok")
        self.assertEqual(self.egress("coder"), [])

    def test_the_turn_environment_carries_the_remaining_budget_of_the_delivered_envelope(self):
        self.post("architect", "coder", "hello", ttl=9)
        self.pump()
        request = self.take("coder")
        env = headless_port._build_env(self.r, self.pod, self.tenant, "coder", None, None, turn=request)
        self.assertEqual(
            (env["H_MESH_TURN_TTL"], env["H_MESH_TURN_HOPS"], env["H_MESH_TURN_CORRELATION_ID"]),
            ("8", "1", request["correlation_id"]),
        )
        seen = self.turn("coder", request, "hi")
        self.assertIs(seen["turn"], request)

    def test_the_turn_environment_omits_invalid_fields_and_never_inherits_a_stale_value(self):
        with patch.dict(os.environ, {"H_MESH_TURN_TTL": "99", "H_MESH_TURN_HOPS": "9", "H_MESH_TURN_CORRELATION_ID": "x"}):
            env = headless_port._build_env(self.r, self.pod, self.tenant, "coder", None, None)
            self.assertFalse([k for k in env if k.startswith("H_MESH_TURN_")])
            env = headless_port._build_env(
                self.r, self.pod, self.tenant, "coder", None, None, turn={"ttl": True, "hops": "3", "correlation_id": "bad"},
            )
            self.assertFalse([k for k in env if k.startswith("H_MESH_TURN_")])
            env = headless_port._build_env(self.r, self.pod, self.tenant, "coder", None, None, turn={"ttl": 0, "hops": 0})
            self.assertEqual((env["H_MESH_TURN_TTL"], env["H_MESH_TURN_HOPS"]), ("0", "0"))
            self.assertNotIn("H_MESH_TURN_CORRELATION_ID", env)


class HeadlessAttachmentTests(HeadlessCase):
    """An Attachment notice runs the same kind of turn, so it must obey the same gate and export the same budget."""

    def attach(self, source, ttl=None, **kwargs):
        payload = {"filename": "note.txt", "mime_type": "text/plain", "content_base64": base64.b64encode(b"hi").decode("ascii")}
        send(
            self.r, pod=self.pod, tenant=self.tenant, source=source, destination="coder", kind="Attachment",
            payload=payload, **({"ttl": ttl} if ttl else {}), **kwargs,
        )
        self.pump()
        return self.take("coder")

    def deliver(self, envelope, response="Saw the file."):
        with tempfile.TemporaryDirectory() as cwd:
            return self.turn("coder", envelope, response, deliver=lambda *a: headless_port._deliver_attachment(*a), cwd=cwd)

    def test_the_turn_gets_the_delivered_envelope_and_its_answer_continues_the_flow(self):
        envelope = self.attach("telegram")
        seen = self.deliver(envelope)
        self.assertIs(seen["turn"], envelope)
        self.assertEqual(seen["suppressed"], [])
        self.pump()
        answer = self.take("telegram")
        self.assertEqual((answer["in_reply_to"], answer["correlation_id"]), (envelope["stream_id"], envelope["correlation_id"]))
        self.assertEqual((answer["ttl"], answer["hops"]), (envelope["ttl"] - 1, envelope["hops"] + 1))
        env = headless_port._turn_env(seen["turn"])
        self.assertEqual(
            env, {"H_MESH_TURN_TTL": str(envelope["ttl"]), "H_MESH_TURN_HOPS": "1", "H_MESH_TURN_CORRELATION_ID": envelope["correlation_id"]},
        )

    def test_an_attachment_with_an_exhausted_ttl_is_read_but_not_answered(self):
        envelope = self.attach("architect", ttl=2)
        self.assertEqual(envelope["ttl"], 1)
        seen = self.deliver(envelope)
        self.assertEqual((seen["ran"], seen["suppressed"]), (1, ["ttl_exhausted"]))
        self.assertEqual(self.egress("coder"), [])

    def test_an_attachment_that_is_itself_a_reply_is_not_answered_by_a_colleague_but_is_by_a_client(self):
        envelope = self.attach("architect", in_reply_to=A_STREAM)
        self.assertEqual(self.deliver(envelope)["suppressed"], ["reply_to_reply"])
        self.assertEqual(self.egress("coder"), [])
        envelope = self.attach("telegram", in_reply_to=A_STREAM)
        self.assertEqual(self.deliver(envelope)["suppressed"], [])
        self.assertEqual(len(self.egress("coder")), 1)


class SwitchTtlTests(OfficeCase):
    def test_a_chain_that_carries_its_counters_dead_letters_at_ttl_zero(self):
        self.post("architect", "coder", "ping", ttl=3)
        hop, delivered = 0, 0
        for _ in range(10):
            self.pump()
            target = "coder" if hop % 2 == 0 else "architect"
            if not self.r.llen(self.key(target, "ingress")):
                break
            envelope = self.take(target)
            delivered += 1
            hop += 1
            # what a port does for an answer that is allowed: continue the delivered budget
            send(
                self.r, pod=self.pod, tenant=self.tenant, source=target, destination="architect" if target == "coder" else "coder",
                payload={"text": "pong"}, **reply_fields(envelope, envelope["stream_id"]),
            )
        self.assertEqual(delivered, 2)  # ttl 3 -> delivered with 2 -> answer delivered with 1 -> its answer dies
        self.assertEqual(self.dead("coder") + self.dead("architect"), 1)

    def test_a_fresh_send_still_gets_the_full_default_budget(self):
        self.post("architect", "coder", "hello")
        self.pump()
        self.assertEqual(self.take("coder")["ttl"], 15)


class OpenShellReplyTests(OfficeCase):
    def reply(self, destination, envelope, text="done"):
        with patch.object(openshell_port, "log_record") as log:
            openshell_port._reply(self.r, self.pod, self.tenant, "worker", destination, envelope, text)
        return [c.kwargs.get("reason") for c in log.call_args_list if c.args[1] == "auto_reply_suppressed"]

    def test_the_reply_continues_the_flow_and_an_answer_to_an_answer_is_dropped(self):
        self.post("architect", "worker", "please review")
        self.pump()
        request = self.take("worker")
        self.assertEqual(self.reply("architect", request), [])
        self.pump()
        answer = self.take("architect")
        self.assertEqual((answer["in_reply_to"], answer["correlation_id"]), (request["stream_id"], request["correlation_id"]))
        self.assertEqual((answer["ttl"], answer["hops"]), (request["ttl"] - 1, request["hops"] + 1))
        self.assertEqual(self.reply("architect", answer, "Thanks!"), ["reply_to_reply"])
        self.assertEqual(self.egress("worker"), [])

    def test_a_board_notice_and_an_api_client_follow_the_same_gate(self):
        self.post("tess", "worker", "[board] notice", ttl=2)
        self.pump()
        self.assertEqual(self.reply("tess", self.take("worker")), ["ttl_exhausted"])
        self.post("telegram", "worker", "status?", in_reply_to=A_STREAM)
        self.pump()
        self.assertEqual(self.reply("telegram", self.take("worker")), [])
        self.assertEqual(len(self.egress("worker")), 1)


if __name__ == "__main__":
    unittest.main()
