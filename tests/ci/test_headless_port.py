import base64
import json
import os
import subprocess
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

import fake_h_agent
from core.channels import send
from core.service import Switch
from core.envelope import parse
from core.keys import incarnation_key, prefix
from lib.chat_memory import ChatMemory
from lib.run_control import cancel_key
from lib.h_agent_contract import (
    build_headless_command,
    build_json_stdin,
    format_history_pairs,
    parse_json_result,
)
from lib.profile_env import resolve_claude_profile_env
from modules.api.port import deliver_api
from modules.headless.port import deliver_headless

POD = "testpod"


class ContractTests(unittest.TestCase):
    def test_command_one_shot_and_json_input(self):
        self.assertEqual(build_headless_command("claude"), ["h-agent", "run", "claude", "--json", "-"])
        self.assertEqual(
            build_headless_command("codex", input_json=True, h_agent_bin="/x/h-agent"),
            ["/x/h-agent", "run", "codex", "--input-format", "json", "--json", "-"],
        )

    def test_model_only_without_provider_and_effort_when_set_and_never_session(self):
        cmd = build_headless_command("claude", model="m1", effort="high")
        self.assertEqual(cmd, ["h-agent", "run", "claude", "--model", "m1", "--effort", "high", "--json", "-"])
        cmd = build_headless_command("claude", model="m1", effort="high", provider={"name": "p"})
        self.assertNotIn("--model", cmd)
        self.assertIn("--effort", cmd)
        self.assertNotIn("--session", cmd)

    def test_unsupported_cli_is_rejected(self):
        with self.assertRaises(ValueError):
            build_headless_command("vim")

    def test_history_pairs_strip_ts_and_format_completed_at(self):
        turns = [
            {"role": "user", "content": "q", "ts": 1},
            {"role": "assistant", "content": "a", "ts": 1_700_000_000},
        ]
        self.assertEqual(
            format_history_pairs(turns),
            [
                {"role": "user", "content": "q"},
                {"role": "assistant", "content": "a", "completed_at": "2023-11-14T22:13:20Z"},
            ],
        )

    def test_history_pairs_omit_completed_at_without_valid_ts(self):
        for ts in (None, "x", True, float("nan"), 10**30):
            pairs = format_history_pairs([
                {"role": "user", "content": "q"}, {"role": "assistant", "content": "a", "ts": ts},
            ])
            self.assertEqual(pairs[1], {"role": "assistant", "content": "a"}, ts)

    def test_history_pairs_drop_orphans_and_malformed_turns(self):
        turns = [
            {"role": "assistant", "content": "orphan-a", "ts": 1},
            {"role": "user", "content": "q1", "ts": 1},
            {"role": "user", "content": "q2", "ts": 2},
            {"role": "assistant", "content": "a2", "ts": 2},
            {"role": "user", "content": "dangling", "ts": 3},
            {"role": "user", "content": 5},
            "junk",
        ]
        self.assertEqual(
            [p["content"] for p in format_history_pairs(turns)], ["q2", "a2"],
        )

    def test_json_stdin_is_compact_and_omits_unset_limits(self):
        body = json.loads(build_json_stdin("now", []))
        self.assertEqual(body, {"prompt": "now", "history": []})
        body = json.loads(build_json_stdin("now", [], history_turns=2, history_budget_bytes=100))
        self.assertEqual(body["history_turns"], 2)
        self.assertEqual(body["history_budget_bytes"], 100)
        self.assertNotIn(" ", build_json_stdin("x", []))

    def test_parse_completed_result(self):
        out = json.dumps({
            "run_id": "r", "provider": "claude", "status": "completed", "response": "hi",
            "duration_ms": 7, "model": "m", "usage": {"input_tokens": 1}, "usage_is_incomplete": False,
            "history_turns_included": 2, "history_truncated": False,
        })
        result = parse_json_result(out + "\n", 0)
        self.assertTrue(result.ok)
        self.assertEqual((result.response, result.model, result.usage), ("hi", "m", {"input_tokens": 1}))
        self.assertEqual(result.history_turns_included, 2)
        self.assertIs(result.history_truncated, False)

    def test_parse_preserves_history_truncated_true(self):
        out = json.dumps({
            "run_id": "r", "provider": "claude", "status": "completed", "response": "hi",
            "duration_ms": 7, "history_turns_included": 2, "history_truncated": True,
        })
        result = parse_json_result(out, 0)
        self.assertTrue(result.ok)
        self.assertIs(result.history_truncated, True)
        self.assertEqual(result.history_turns_included, 2)

    def test_parse_failure_shapes_never_raise_and_are_not_ok(self):
        for stdout, code in (("", 1), ("not json", 0), ("[1]", 0), ('{"status":"failed","error":{"code":"x"}}', 1),
                             ('{"status":"cancelled"}', 130), ('{"status":"completed","response":"x"}', 1),
                             ('{"status":"completed","response":5}', 0)):
            result = parse_json_result(stdout, code, "err")
            self.assertFalse(result.ok, (stdout, code))
        self.assertEqual(parse_json_result('{"status":"failed","error":{"code":"x"}}', 1).error, {"code": "x"})


    def test_malformed_or_contradictory_completions_fail_but_keep_accounting(self):
        good = {"run_id": "r", "provider": "claude", "status": "completed", "duration_ms": 3,
                "response": "hi", "usage": {"input_tokens": 4}, "usage_is_incomplete": True}
        self.assertTrue(parse_json_result(json.dumps(good), 0, expected_provider="claude").ok)
        bad_variants = [
            {"error": {"code": "failed"}},
            {"error": None},
            {"run_id": None}, {"run_id": ""}, {"run_id": 5},
            {"provider": None}, {"provider": 7}, {"provider": "codex"},
            {"duration_ms": None}, {"duration_ms": "5"}, {"duration_ms": True}, {"duration_ms": -1},
            {"response": None}, {"response": 3},
            {"model": 5}, {"usage": "lots"}, {"usage_is_incomplete": "yes"}, {"agent_name": 1},
        ]
        for change in bad_variants:
            result = parse_json_result(json.dumps({**good, **change}), 0, expected_provider="claude")
            self.assertFalse(result.ok, change)
            self.assertEqual(result.status, "failed", change)
            self.assertIsNone(result.response, change)
            self.assertEqual(result.error["code"] if result.error else None, "invalid_result", change)
            if "usage" not in change:
                self.assertEqual(result.usage, {"input_tokens": 4}, change)
                self.assertIs(result.usage_is_incomplete, True if "usage_is_incomplete" not in change else None)
        for key in ("run_id", "provider", "duration_ms", "response"):
            missing = {k: v for k, v in good.items() if k != key}
            self.assertFalse(parse_json_result(json.dumps(missing), 0).ok, key)

    def test_unhashable_or_unknown_status_fails_without_raising_and_keeps_usage(self):
        for status in ([], {}, [1], {"a": 1}, None, 5, "weird", True):
            out = json.dumps({"status": status, "usage": {"input_tokens": 7}, "response": "x"})
            result = parse_json_result(out, 0)
            self.assertFalse(result.ok, status)
            self.assertEqual(result.status, "failed", status)
            self.assertEqual(result.usage, {"input_tokens": 7}, status)
            self.assertEqual(result.error["code"], "invalid_result", status)

    def test_oversized_integers_and_deep_nesting_fail_without_raising(self):
        for out in ('{"duration_ms": ' + "9" * 5000 + "}", "[" * 100000):
            result = parse_json_result(out, 0)
            self.assertFalse(result.ok)
            self.assertEqual(result.error["code"], "invalid_output")

    def test_agent_name_is_parsed(self):
        out = json.dumps({"run_id": "r", "provider": "claude", "status": "completed",
                          "duration_ms": 1, "response": "x", "agent_name": "bob"})
        self.assertEqual(parse_json_result(out, 0).agent_name, "bob")


class ProfileEnvTests(unittest.TestCase):
    """lib/profile_env.py is shared by tmux and the headless port; these were
    standalone coverage in the retired claude_sdk port tests."""

    def setUp(self):
        env = patch.dict(os.environ, {"CLAUDE_OAUTH_TOKEN_DEFAULT": "", "CLAUDE_OAUTH_TOKEN_WORK": ""})
        env.start()
        self.addCleanup(env.stop)

    def test_unprofiled_agent_gets_no_config_dir_override(self):
        self.assertEqual(resolve_claude_profile_env(None), {})

    def test_profiled_agent_gets_config_dirs(self):
        self.assertEqual(
            resolve_claude_profile_env("work", home_dir="/home/test"),
            {"CLAUDE_CONFIG_DIR": "/home/test/.claude-work", "CODEX_HOME": "/home/test/.codex-work"},
        )

    def test_token_absent_is_omitted_not_empty(self):
        self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", resolve_claude_profile_env("work", home_dir="/h"))

    def test_token_present_is_included(self):
        with patch.dict(os.environ, {"CLAUDE_OAUTH_TOKEN_WORK": "tok-work"}):
            env = resolve_claude_profile_env("work", home_dir="/h")
        self.assertEqual(env["CLAUDE_CODE_OAUTH_TOKEN"], "tok-work")

    def test_unprofiled_agent_still_resolves_the_default_token(self):
        with patch.dict(os.environ, {"CLAUDE_OAUTH_TOKEN_DEFAULT": "tok-default"}):
            env = resolve_claude_profile_env(None, home_dir="/h")
        self.assertEqual(env, {"CLAUDE_CODE_OAUTH_TOKEN": "tok-default"})


class DefaultContextRoutingTests(unittest.TestCase):
    """The headless port's choice of context, prompt tag and reply, with no Redis and no h-agent."""

    SID = "d" * 32

    def message(self, payload, *, source="alice", stream_id=SID):
        from modules.headless import port as headless_port

        captured = {}
        envelope = {"l2": {"source": source}, "payload": payload, "stream_id": stream_id, "correlation_id": "c" * 32}
        with patch.object(headless_port, "_prepare_run_config", return_value=("claude", None, None, ["h-agent"])), \
                patch.object(headless_port, "_abort_if_pre_cancelled"), \
                patch.object(headless_port, "_run_headless_turn", side_effect=lambda *a, **kw: captured.update(kw)):
            headless_port._deliver_message(object(), "pod", "tenant", "bob", envelope)
        return captured

    def test_a_message_that_names_no_context_gets_the_office_context_and_the_minimal_tag(self):
        turn = self.message({"text": "hi"})
        self.assertEqual((turn["context"], turn["prompt"], turn["raw_text"]), ("office", "[from alice] hi", "hi"))
        self.assertEqual(self.message({"text": "hi", "context": None})["context"], "office")

    def test_an_explicit_context_is_kept_and_never_replaced_by_the_default(self):
        for context in ("ctx-a", "42", "a" * 62):
            self.assertEqual(self.message({"text": "hi", "context": context})["context"], context)

    def test_the_default_context_needs_a_usable_stream_id_and_is_otherwise_stateless(self):
        for bad in (None, "", "a.b", "UPPER", 5):
            turn = self.message({"text": "hi"}, stream_id=bad)
            self.assertIsNone(turn["context"], bad)
            self.assertEqual(turn["prompt"], "[from alice] hi")

    def test_a_watchdog_turn_is_run_like_any_other(self):
        turn = self.message({"text": "[alert from watchdog] look"}, source="watchdog")
        self.assertEqual((turn["context"], turn["prompt"]), ("office", "[from watchdog] [alert from watchdog] look"))

    def run_turn(self, source):
        from types import SimpleNamespace

        from modules.headless import port as headless_port

        result = SimpleNamespace(ok=True, status="completed", response="done", returncode=0, run_id="run-1", error=None)
        memory = unittest.mock.MagicMock()
        memory.commit_exchange.return_value = False
        with patch.object(headless_port, "ChatMemory", return_value=memory), \
                patch.object(headless_port, "recall_for_turn", return_value=(None, "")), \
                patch.object(headless_port, "_build_env", return_value={}), \
                patch.object(headless_port, "_agent_cwd", return_value=("/tmp", False)), \
                patch.object(headless_port, "_seed_guide"), \
                patch.object(headless_port, "_set_presence"), \
                patch.object(headless_port, "_RunEvents"), \
                patch.object(headless_port, "_run_h_agent", return_value=result), \
                patch.object(headless_port, "_record_usage"), \
                patch.object(headless_port, "record_delivered"), \
                patch.object(headless_port, "log_record") as log, \
                patch.object(headless_port, "send") as send:
            headless_port._run_headless_turn(
                object(), "pod", "tenant", "bob", source=source, stream_id=self.SID, correlation_id="c" * 32,
                prompt=f"[from {source}] x", cli="claude", profile=None, provider=None, command=["h-agent"],
                context="office", raw_text="x",
            )
        return send, log, memory

    def test_a_turn_for_the_watchdog_is_committed_but_no_reply_is_sent_to_it(self):
        send, log, memory = self.run_turn("watchdog")
        send.assert_not_called()
        memory.commit_exchange.assert_called_once()
        self.assertIn("watchdog_alert_handled", [c.args[1] for c in log.call_args_list])

    def test_a_turn_for_anyone_else_is_answered_with_a_correlated_reply(self):
        send, _, _ = self.run_turn("alice")
        send.assert_called_once()
        self.assertEqual((send.call_args.kwargs["destination"], send.call_args.kwargs["in_reply_to"]), ("alice", self.SID))


class HeadlessPortTests(unittest.TestCase):
    def setUp(self):
        self.redis = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        try:
            self.redis.ping()
        except Exception:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # A nonstandard venv holds the fake h-agent and a real h-mesh-agent
        # shim; the inherited PATH is minimal and lacks both, so only the
        # rebuilt child PATH can resolve them. HOME is a throwaway so a real
        # ~/.local/bin/h-agent never shadows the fake.
        self.venv = Path(self.tmp.name) / "venv"
        self.bin = self.venv / "bin"
        self.bin.mkdir(parents=True)
        fake_h_agent.install(self.bin)
        office = self.bin / "h-mesh-agent"
        office.write_text(
            f'#!/bin/sh\nPYTHONPATH="{H_APP}" exec "{sys.executable}" -c '
            '\'import sys; from modules.office.cli import agent_main; agent_main(sys.argv[1:])\' "$@"\n'
        )
        office.chmod(0o755)
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        self.workdir = Path(self.tmp.name) / "work"
        self.inherited_path = "/usr/bin:/bin"
        env = patch.dict(os.environ, {
            "PATH": self.inherited_path,
            "VIRTUAL_ENV": str(self.venv),
            "HOME": str(self.home),
            "H_MESH_STATE_DIR": str(self.home / "state"),
            "H_MESH_WORKDIR": str(Path(self.tmp.name) / "agents"),
            "CLAUDE_OAUTH_TOKEN_DEFAULT": "",
            "REDIS_URL": os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"),
        })
        env.start()
        self.addCleanup(env.stop)
        for name in ("PREFIX", "OFFICE_TOOLS", "POD", "TENANT", "AGENT_NAME"):
            os.environ.pop(name, None)
        self.tenant = f"headless-{uuid4().hex[:12]}"
        registry = prefix(POD, self.tenant, resource="registry")
        self.redis.hset(registry, "alice", "tmux")
        self.redis.hset(registry, "bob", "headless")
        self.set_config("cwd", str(self.workdir))
        self.addCleanup(self.cleanup_keys)

    def cleanup_keys(self):
        keys = self.redis.keys(prefix(POD, self.tenant) + ":*")
        if keys:
            self.redis.delete(*keys)

    def set_config(self, resource, value):
        self.redis.set(prefix(POD, self.tenant, agent="bob", resource=resource), value)

    def queue(self, kind="Message", payload=None):
        stream_id = send(
            self.redis, pod=POD, tenant=self.tenant, source="alice", destination="bob",
            kind=kind, payload=payload or {"text": "hello"},
        )
        raw = self.redis.lpop(prefix(POD, self.tenant, "alice", "egress"))
        self.redis.rpush(prefix(POD, self.tenant, "bob", "ingress"), raw)
        return stream_id

    def deliver(self):
        deliver_headless(self.redis, pod=POD, tenant=self.tenant, agent="bob")

    def calls(self):
        return fake_h_agent.calls(self.bin)

    def reply(self):
        raw = self.redis.lpop(prefix(POD, self.tenant, "bob", "egress"))
        return parse(raw) if raw else None

    def memory(self):
        return ChatMemory(self.redis, POD, self.tenant, "bob", ttl_seconds_max=86_400)

    def assert_only_failure_notice(self):
        # core.channels tells the sender a dead-lettered delivery failed; the
        # model's own response must never be sent.
        reply = self.reply()
        self.assertIsNotNone(reply)
        self.assertTrue(reply["payload"]["text"].startswith("Delivery to bob failed"))
        self.assertIsNone(self.reply())

    def dead(self):
        return self.redis.llen(prefix(POD, self.tenant, "bob", "dead"))

    def usage_rows(self):
        key = prefix(POD, self.tenant, agent="bob", resource="headless.usage")
        return [json.loads(x) for x in self.redis.lrange(key, 0, -1)]

    def test_a_message_without_a_context_runs_in_the_office_context_with_a_correlated_reply(self):
        stream_id = self.queue(payload={"text": "what is 2+2"})
        flow = parse(self.redis.lindex(prefix(POD, self.tenant, "bob", "ingress"), 0))["correlation_id"]
        self.deliver()

        (call,) = self.calls()
        self.assertEqual(call["argv"], ["run", "claude", "--input-format", "json", "--stream", "-"])
        self.assertEqual(json.loads(call["stdin"]), {"prompt": "[from alice] what is 2+2", "history": []})
        reply = self.reply()
        self.assertEqual(reply["payload"], {"text": "reply-1"})
        # The reply continues the delivered flow's correlation_id; in_reply_to names the delivery.
        self.assertEqual((reply["correlation_id"], reply["in_reply_to"]), (flow, stream_id))
        self.assertEqual((reply["l2"]["source"], reply["l2"]["destination"]), ("bob", "alice"))
        self.assertEqual(self.memory().list_chat_ids(), ["office"])
        self.assertEqual([t["content"] for t in self.memory().read_turns("office")], ["what is 2+2", "reply-1"])

    def test_the_office_context_rolls_across_messages_and_senders_but_never_mixes_with_an_explicit_context(self):
        self.queue(payload={"text": "first"})
        self.queue(payload={"text": "mine", "context": "ctx-a"})
        self.queue(payload={"text": "second"})
        self.deliver()

        first, mine, second = self.calls()
        self.assertEqual(json.loads(first["stdin"])["history"], [])
        self.assertEqual(json.loads(mine["stdin"]), {"prompt": "[from alice] mine", "history": []})  # not the office history
        history = json.loads(second["stdin"])["history"]
        self.assertEqual([m["content"] for m in history], ["first", "reply-1"])  # not ctx-a's turn
        self.assertEqual([t["content"] for t in self.memory().read_turns("ctx-a")], ["mine", "reply-2"])
        self.assertEqual(self.memory().list_chat_ids(), ["ctx-a", "office"])

    def _queue_from_the_watchdog(self, text="[alert from watchdog] sme-2 has been working on a ticket for 15 min"):
        from core.envelope import build, encode

        envelope = build("Message", "watchdog", "bob", {"text": text}, pod=POD, tenant=self.tenant)
        self.redis.rpush(prefix(POD, self.tenant, "bob", "ingress"), encode(envelope))
        return envelope["stream_id"]

    def test_a_watchdog_alert_runs_a_turn_in_the_office_context_and_is_never_answered(self):
        self._queue_from_the_watchdog()
        self.deliver()

        (call,) = self.calls()
        self.assertTrue(json.loads(call["stdin"])["prompt"].startswith("[from watchdog] [alert from watchdog]"))
        self.assertIsNone(self.reply())  # no envelope to the unenrolled `watchdog`
        self.assertEqual(self.dead(), 0)
        self.assertEqual(self.redis.llen(prefix(POD, self.tenant, "watchdog", "ingress")), 0)
        self.assertEqual(len(self.memory().read_turns("office")), 2)  # the turn is remembered like any other
        self.assertEqual(len(self.usage_rows()), 1)

    def test_a_watchdog_alert_then_a_colleague_message_share_the_office_conversation(self):
        self._queue_from_the_watchdog("[alert from watchdog] check the lead")
        self.queue(payload={"text": "status?"})
        self.deliver()

        _, second = self.calls()
        history = json.loads(second["stdin"])["history"]
        self.assertEqual([m["content"] for m in history], ["[alert from watchdog] check the lead", "reply-1"])
        self.assertEqual(self.reply()["payload"], {"text": "reply-2"})  # alice's message IS answered

    def test_the_default_context_names_agree_between_the_headless_and_openshell_ports(self):
        from modules.headless import port as headless_port
        from modules.openshell import port as openshell_port

        self.assertEqual(headless_port.DEFAULT_CONTEXT, openshell_port.DEFAULT_CONTEXT)
        self.assertEqual(headless_port.WATCHDOG_SOURCE, openshell_port.WATCHDOG_SOURCE)

    def test_blank_response_sends_no_reply(self):
        fake_h_agent.configure(self.bin, result={"response": "   "})
        self.queue()
        self.deliver()
        self.assertIsNone(self.reply())
        self.assertEqual(self.dead(), 0)

    def test_empty_text_and_unknown_kind_dead_letter_without_spawning(self):
        self.queue(payload={"text": ""})
        self.queue(kind="Command", payload={"text": "x"})
        self.deliver()
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), 2)

    def test_remembered_turn_sends_paired_history_and_commits_raw_exchange(self):
        self.queue(payload={"text": "first", "context": "ctx-a"})
        self.deliver()
        self.queue(payload={"text": "second", "context": "ctx-a"})
        self.deliver()

        first, second = self.calls()
        self.assertEqual(first["argv"], ["run", "claude", "--input-format", "json", "--stream", "-"])
        self.assertEqual(json.loads(first["stdin"]), {"prompt": "[from alice] first", "history": []})
        body = json.loads(second["stdin"])
        self.assertEqual(body["prompt"], "[from alice] second")
        self.assertEqual([m["role"] for m in body["history"]], ["user", "assistant"])
        self.assertEqual([m["content"] for m in body["history"]], ["first", "reply-1"])
        self.assertEqual(set(body["history"][0]), {"role", "content"})
        self.assertRegex(body["history"][1]["completed_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertEqual(set(body["history"][1]), {"role", "content", "completed_at"})
        turns = self.memory().read_turns("ctx-a")
        self.assertEqual([t["content"] for t in turns], ["first", "reply-1", "second", "reply-2"])

    def test_orphan_turn_in_memory_does_not_break_the_call(self):
        self.memory().write_turn("ctx-a", "assistant", "orphan", 3600)
        self.memory().write_turn("ctx-a", "user", "dangling-user", 3600)
        self.queue(payload={"text": "go", "context": "ctx-a"})
        self.deliver()
        (call,) = self.calls()
        self.assertEqual(json.loads(call["stdin"])["history"], [])

    def test_same_stream_id_is_committed_once(self):
        stream_id = self.queue(payload={"text": "retry me", "context": "ctx-a"})
        self.memory().commit_exchange("ctx-a", "old", "old-reply", stream_id=stream_id, ttl_seconds=3600)
        self.deliver()
        self.assertEqual(
            [t["content"] for t in self.memory().read_turns("ctx-a")], ["old", "old-reply"],
        )

    def test_failed_run_commits_nothing_records_usage_and_dead_letters(self):
        fake_h_agent.configure(
            self.bin, exit=1,
            result={"status": "failed", "response": None, "error": {"code": "vendor_error", "message": "x"},
                    "usage": {"input_tokens": 9}, "usage_is_incomplete": True},
        )
        self.queue(payload={"text": "boom", "context": "ctx-a"})
        self.deliver()

        self.assertEqual(self.memory().read_turns("ctx-a"), [])
        self.assert_only_failure_notice()
        self.assertEqual(self.dead(), 1)
        (row,) = self.usage_rows()
        self.assertEqual(row["usage"], {"input_tokens": 9})
        self.assertIs(row["usage_is_incomplete"], True)
        self.assertEqual((row["status"], row["agent"], row["cli"]), ("failed", "bob", "claude"))

    def test_zero_exit_with_non_completed_status_or_garbage_commits_nothing(self):
        for config in ({"result": {"status": "cancelled"}}, {"stdout": "garbage"}, {"stdout": ""},
                       {"result": {"response": 5}}):
            fake_h_agent.configure(self.bin, **config)
            self.queue(payload={"text": "x", "context": "ctx-a"})
            self.deliver()
        self.assertEqual(self.memory().read_turns("ctx-a"), [])
        self.assertEqual(self.dead(), 4)

    def test_invalid_completions_commit_and_reply_nothing_but_record_usage(self):
        base = {"run_id": "r", "provider": "claude", "status": "completed", "duration_ms": 1,
                "response": "answer", "usage": {"input_tokens": 6}}
        variants = [{"error": {"code": "failed"}}, {"duration_ms": "1"}, {"duration_ms": -1},
                    {"provider": "codex"}, {"response": 5}, {"response": None}]
        for change in variants:
            lines = [
                {"run_id": "r", "provider": base["provider"], "sequence": 1, "type": "run.started"},
                {**base, "sequence": 2, "type": "run.completed", **change},
            ]
            lines[0]["provider"] = change.get("provider", base["provider"])
            fake_h_agent.configure(self.bin, stdout="".join(json.dumps(line) + "\n" for line in lines))
            self.queue(payload={"text": "x", "context": "ctx-a"})
            self.deliver()
            self.assertEqual(self.memory().read_turns("ctx-a"), [], change)
            self.assert_only_failure_notice()
        self.assertEqual(self.dead(), len(variants))
        rows = self.usage_rows()
        self.assertEqual(len(rows), len(variants))
        self.assertTrue(all(row["usage"] == {"input_tokens": 6} for row in rows))

    def test_usage_is_recorded_unmodified_and_bounded(self):
        fake_h_agent.configure(self.bin, result={"usage": {"cached_input_tokens": 4, "weird": {"a": 1}}})
        with patch("modules.headless.port.USAGE_MAX_ENTRIES", 2):
            for _ in range(3):
                self.queue()
                self.deliver()
        rows = self.usage_rows()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["usage"], {"cached_input_tokens": 4, "weird": {"a": 1}})
        self.assertEqual(rows[0]["run_id"], "run-3")

    def test_no_usage_reported_records_nothing(self):
        fake_h_agent.configure(self.bin, result={"usage": None})
        self.queue()
        self.deliver()
        self.assertEqual(self.usage_rows(), [])

    def test_list_contexts_replies_with_live_contexts(self):
        self.memory().commit_exchange("ctx-a", "q", "a", stream_id="s1", ttl_seconds=3600)
        stream_id = self.queue(kind="ListContexts", payload={})
        self.deliver()
        reply = self.reply()
        self.assertEqual(reply["payload"], {"contexts": ["ctx-a"]})
        self.assertEqual(reply["in_reply_to"], stream_id)
        self.assertEqual(self.calls(), [])

    def test_numeric_all_and_62_char_contexts_deliver_and_persist_memory(self):
        ctx62 = "a" * 62
        for ctx in ("42", ctx62, "all"):
            self.queue(payload={"text": f"hi {ctx}", "context": ctx})
        self.deliver()
        self.assertEqual(len(self.calls()), 3)
        self.assertEqual(self.dead(), 0)
        self.assertEqual(self.memory().list_chat_ids(), sorted(["42", ctx62, "all"]))

    def test_drains_multiple_queued_messages_independently(self):
        self.queue(payload={"text": "first"})
        self.queue(payload={"text": "second"})
        self.deliver()
        self.assertEqual([self.reply()["payload"]["text"], self.reply()["payload"]["text"]], ["reply-1", "reply-2"])

    def test_replies_keep_in_reply_to_through_the_api_hop(self):
        # api strips an in_reply_to whose delivery provenance was never
        # recorded, so both reply kinds must record it before sending.
        self.redis.set(incarnation_key(POD, self.tenant, "bob"), "1" * 32)
        self.redis.hset(prefix(POD, self.tenant, resource="registry"), "alice", "api")
        message_id = self.queue(payload={"text": "hi", "context": "ctx-a"})
        contexts_id = self.queue(kind="ListContexts", payload={})
        self.deliver()
        for _ in range(2):
            self.redis.rpush(prefix(POD, self.tenant, "alice", "ingress"),
                             self.redis.lpop(prefix(POD, self.tenant, "bob", "egress")))
        deliver_api(r=self.redis, pod=POD, tenant=self.tenant, agent="alice")
        inbox = self.redis.xrange(prefix(POD, self.tenant, agent="alice", resource="inbox"))
        kept = {json.loads(fields[b"envelope"])["in_reply_to"] for _, fields in inbox}
        self.assertEqual(kept, {message_id, contexts_id})

    def test_invalid_contexts_dead_letter_before_spawning(self):
        bad = ["", "a.b", 5, "x" * 63, "Not_Valid!"]
        for context in bad:
            self.queue(payload={"text": "x", "context": context})
        self.deliver()
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), len(bad))

    def test_model_effort_and_cli_come_from_agent_config(self):
        self.set_config("launch", "codex")
        self.set_config("model", "gpt-x")
        self.set_config("effort", "high")
        self.queue()
        self.deliver()
        (call,) = self.calls()
        self.assertEqual(call["argv"], ["run", "codex", "--input-format", "json", "--model", "gpt-x", "--effort", "high", "--stream", "-"])

    def test_provider_wins_over_model_and_sets_agent_provider_env(self):
        self.set_config("model", "gpt-x")
        self.set_config("provider", "local-one")
        provider_env = {
            "PROVIDER_LOCAL_ONE_URL": "http://localhost:8000/", "PROVIDER_LOCAL_ONE_TOKEN": "tok",
            "PROVIDER_LOCAL_ONE_MODEL": "qwen", "PROVIDER_LOCAL_ONE_SMALL_MODEL": "qwen-s",
        }
        with patch.dict(os.environ, provider_env):
            self.queue()
            self.deliver()
        (call,) = self.calls()
        self.assertNotIn("--model", call["argv"])
        self.assertEqual(call["env"]["AGENT_PROVIDER_URL"], "http://localhost:8000")
        self.assertEqual(call["env"]["AGENT_PROVIDER_TOKEN"], "tok")
        self.assertEqual(call["env"]["AGENT_PROVIDER_MODEL"], "qwen")
        self.assertEqual(call["env"]["AGENT_PROVIDER_SMALL_MODEL"], "qwen-s")

    def test_provider_add_and_rm_are_live_without_a_restart(self):
        from lib import provider_config
        self.set_config("provider", "late-gpu")
        with patch.dict(os.environ, {"PROVIDER_LATE_GPU_URL": "http://stale:8000"}):
            # a runtime add beats the stale daemon environment
            provider_config.add_provider(self.tenant, "late-gpu", "http://fresh:9000/", "new-model", token="t2")
            self.queue()
            self.deliver()
            (call,) = self.calls()
            self.assertEqual(call["env"]["AGENT_PROVIDER_URL"], "http://fresh:9000")
            self.assertEqual(call["env"]["AGENT_PROVIDER_MODEL"], "new-model")
            self.assertEqual(call["env"]["AGENT_PROVIDER_TOKEN"], "t2")
            # a runtime rm hides it even though the old PROVIDER_* is still inherited
            provider_config.remove_provider(self.tenant, "late-gpu")
            self.queue()
            self.deliver()
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.dead(), 1)

    def test_unreadable_provider_store_dead_letters_instead_of_using_the_vendor(self):
        from lib import provider_config
        self.set_config("provider", "late-gpu")
        path = provider_config.store_path(self.tenant)
        path.parent.mkdir(parents=True)
        path.write_text("{broken")
        with patch.dict(os.environ, {"PROVIDER_LATE_GPU_URL": "http://stale:8000"}):
            self.queue()
            self.deliver()
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), 1)

    def test_provider_without_url_dead_letters_instead_of_using_the_vendor(self):
        self.set_config("provider", "nowhere")
        self.queue()
        self.deliver()
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), 1)

    def test_profile_env_name_and_cwd_reach_the_child_only(self):
        self.set_config("profile", "work")
        before = dict(os.environ)
        profile_home = Path(self.tmp.name) / "profile-home"
        profile_home.mkdir()
        with patch.dict(os.environ, {"CLAUDE_OAUTH_TOKEN_WORK": "tok-work", "HOME": str(profile_home)}):
            self.queue()
            self.deliver()
            after_keys = {k for k in ("CLAUDE_CONFIG_DIR", "AGENT_NAME", "CODEX_HOME") if k in os.environ}
        (call,) = self.calls()
        self.assertEqual(call["env"]["AGENT_NAME"], "bob")
        self.assertEqual(call["env"]["CLAUDE_CONFIG_DIR"], f"{profile_home}/.claude-work")
        self.assertNotIn("CODEX_HOME", call["env"])
        self.assertEqual(call["env"]["CLAUDE_CODE_OAUTH_TOKEN"], "tok-work")
        self.assertEqual(os.path.realpath(call["cwd"]), os.path.realpath(self.workdir))
        self.assertTrue(self.workdir.is_dir())
        self.assertEqual(after_keys, set(k for k in ("CLAUDE_CONFIG_DIR", "AGENT_NAME", "CODEX_HOME") if k in before))

    def _guide_call(self):
        fake_h_agent.configure(self.bin, read=["AGENTS.md", "CLAUDE.md"])
        self.queue()
        self.deliver()
        (call,) = self.calls()
        return call["files"]

    def test_guide_is_written_before_h_agent_runs(self):
        self.redis.set(prefix(POD, self.tenant, resource="lead"), "pm")
        files = self._guide_call()
        guide = files["AGENTS.md"]
        self.assertIn("You are **bob**, an agent in this office.", guide)
        self.assertIn("pm is the lead of this office", guide)
        self.assertIn("Do NOT also run", guide)
        self.assertIn("## Task board", guide)
        self.assertIn("no persistent session stays open", guide)

    def test_custom_cwd_keeps_a_project_agents_md_and_claude_md(self):
        self.workdir.mkdir()
        (self.workdir / "AGENTS.md").write_text("project rules\n")
        (self.workdir / "CLAUDE.md").write_text("my claude rules\n")
        files = self._guide_call()
        self.assertEqual(files, {"AGENTS.md": "project rules\n", "CLAUDE.md": "my claude rules\n"})
        self.assertEqual((self.workdir / "AGENTS.md").read_text(), "project rules\n")
        self.assertEqual((self.workdir / "CLAUDE.md").read_text(), "my claude rules\n")

    def test_custom_cwd_keeps_a_project_claude_md_but_still_gets_a_guide(self):
        self.workdir.mkdir()
        (self.workdir / "CLAUDE.md").write_text("my claude rules\n")
        files = self._guide_call()
        self.assertIn("an agent in this office", files["AGENTS.md"])
        self.assertEqual(files["CLAUDE.md"], "my claude rules\n")

    def test_custom_cwd_writes_when_absent_and_refreshes_its_own_guide(self):
        files = self._guide_call()
        self.assertNotIn("is the lead of this office", files["AGENTS.md"])
        self.redis.set(prefix(POD, self.tenant, resource="lead"), "pm")
        self.queue()
        self.deliver()
        self.assertIn("pm is the lead of this office", (self.workdir / "AGENTS.md").read_text())

    def test_default_workspace_always_refreshes_the_guide(self):
        from lib.paths import get_agent_workdir

        self.redis.delete(prefix(POD, self.tenant, agent="bob", resource="cwd"))
        default = Path(get_agent_workdir("bob"))
        default.mkdir(parents=True, exist_ok=True)
        (default / "AGENTS.md").write_text("stale\n")
        files = self._guide_call()
        self.assertIn("an agent in this office", files["AGENTS.md"])

    def test_delivery_never_touches_shared_cli_config(self):
        self.set_config("profile", "work")
        self.queue()
        self.deliver()
        self.assertEqual(sorted(p.name for p in self.home.iterdir() if p.name.startswith(".")), [])
        self.assertFalse((self.home / ".claude.json").exists())

    def test_clearing_cwd_mid_delivery_cannot_make_a_project_managed(self):
        from modules.headless import port

        self.workdir.mkdir()
        (self.workdir / "AGENTS.md").write_text("project rules\n")
        reads = []
        real = port._agent_setting

        def clearing(r, pod, tenant, agent, resource):
            value = real(r, pod, tenant, agent, resource)
            if resource == "cwd":
                reads.append(value)
                self.redis.delete(prefix(POD, self.tenant, agent="bob", resource="cwd"))
            return value

        with patch.object(port, "_agent_setting", clearing):
            self.queue()
            self.deliver()
        self.assertEqual(reads, [str(self.workdir)])
        self.assertEqual((self.workdir / "AGENTS.md").read_text(), "project rules\n")

    # --- live streaming, presence, cancellation -------------------------------

    def runs_events(self):
        key = prefix(POD, self.tenant, agent="bob", resource="runs.stream")
        return [json.loads(f[b"event"]) for _id, f in self.redis.xrange(key)]

    def office_events(self):
        key = prefix(POD, self.tenant, resource="events")
        return [json.loads(f[b"data"]) for _id, f in self.redis.xrange(key)]

    def presence(self):
        raw = self.redis.hgetall(prefix(POD, self.tenant, agent="bob", resource="presence"))
        return {k.decode(): v.decode() for k, v in raw.items()}

    def test_live_events_reach_both_streams_with_only_safe_fields(self):
        fake_h_agent.configure(self.bin, events=[
            {"type": "assistant.delta", "text": "dra"},
            {"type": "tool.started", "tool": "Bash", "call_id": "c1", "args": {"cmd": "cat secret"}, "output": "tok"},
            {"type": "tool.completed", "tool": "Bash", "call_id": "c1"},
            {"type": "assistant.message", "text": "draft"},
        ])
        stream_id = self.queue(payload={"text": "go", "context": "ctx-a"})
        self.deliver()
        events = self.runs_events()
        self.assertEqual([e["type"] for e in events],
                         ["run.started", "assistant.delta", "tool.started", "tool.completed", "assistant.message", "run.completed"])
        self.assertEqual([e["sequence"] for e in events], [1, 2, 3, 4, 5, 6])
        for event in events:
            self.assertEqual((event["agent"], event["stream_id"], event["context"], event["run_id"]), ("bob", stream_id, "ctx-a", "run-1"))
            self.assertTrue(event["ts"].endswith("Z"))
        dumped = json.dumps(events)
        for secret in ("cat secret", '"output"', '"tok"', "reply-1"):
            self.assertNotIn(secret, dumped)
        self.assertEqual(events[2]["tool"], "Bash")
        self.assertEqual(events[-1]["usage"], {"input_tokens": 3, "output_tokens": 2})
        office = self.office_events()
        self.assertEqual([e["event"] for e in office], ["presence", *(["run"] * 6), "presence"])
        self.assertEqual((office[0]["state"], office[-1]["state"]), ("working", "idle"))
        self.assertEqual([e["type"] for e in office[1:-1]], [e["type"] for e in events])

    def test_a_failed_run_publishes_run_failed_and_still_dead_letters(self):
        fake_h_agent.configure(self.bin, exit=1, terminal="failed")
        self.queue(payload={"text": "go", "context": "ctx-a"})
        self.deliver()
        self.assertEqual([e["type"] for e in self.runs_events()], ["run.started", "run.failed"])
        self.assertEqual(self.runs_events()[-1]["error"], {"code": "vendor_error", "message": "boom", "exit_code": 1})
        self.assertEqual(self.runs_events()[-1]["status"], "failed")
        self.assert_only_failure_notice()
        self.assertEqual(self.memory().read_turns("ctx-a"), [])

    def test_a_stream_without_a_terminal_event_gets_a_synthesized_run_failed(self):
        fake_h_agent.configure(self.bin, terminal="none")
        self.queue()
        self.deliver()
        last = self.runs_events()[-1]
        self.assertEqual((last["type"], last["error"]["code"]), ("run.failed", "incomplete_stream"))
        self.assert_only_failure_notice()

    def test_presence_is_working_during_the_run_and_idle_after(self):
        from modules.headless import port

        seen = []
        real = port._run_h_agent

        def spy(*args, **kwargs):
            seen.append(self.presence())
            return real(*args, **kwargs)

        with patch.object(port, "_run_h_agent", spy):
            self.queue()
            self.deliver()
        self.assertEqual(seen[0]["state"], "working")
        after = self.presence()
        self.assertEqual(after["state"], "idle")
        self.assertTrue(after["since"].endswith("Z") and after["last_activity"].endswith("Z"))
        self.assertEqual(self.reply()["payload"], {"text": "reply-1"})

    def test_presence_is_idle_again_after_a_failed_run(self):
        fake_h_agent.configure(self.bin, exit=1, terminal="failed")
        self.queue()
        self.deliver()
        self.assertEqual(self.presence()["state"], "idle")

    def test_presence_and_event_write_failures_never_fail_the_delivery(self):
        from modules.headless import port

        class Broken:
            def hset(self, *a, **k):
                raise redis.exceptions.ConnectionError("down")

            def pipeline(self, *a, **k):
                raise redis.exceptions.ConnectionError("down")

        port._set_presence(Broken(), POD, self.tenant, "bob", "working")
        events = port._RunEvents(Broken(), POD, self.tenant, "bob", stream_id="s", correlation_id="c", context=None)
        events.publish({"run_id": "r", "provider": "claude", "sequence": 1, "type": "run.started"})
        events.publish({"run_id": "r", "provider": "claude", "sequence": 2, "type": "run.completed", "status": "completed"})
        events.finish(port.HeadlessResult(returncode=1, status="failed", error={"code": "x"}))
        real_hset, real_pipeline = self.redis.hset, self.redis.pipeline

        def hset(key, *args, **kwargs):
            if str(key).endswith(":presence"):
                raise redis.exceptions.ConnectionError("down")
            return real_hset(key, *args, **kwargs)

        def pipeline(transaction=True, *args, **kwargs):
            if not transaction:  # the live-event publisher; usage and custody use transactions
                raise redis.exceptions.ConnectionError("down")
            return real_pipeline(transaction, *args, **kwargs)

        self.redis.hset, self.redis.pipeline = hset, pipeline
        try:
            self.queue()
            self.deliver()
        finally:
            del self.redis.hset, self.redis.pipeline
        self.assertEqual(self.reply()["payload"], {"text": "reply-1"})
        self.assertEqual(self.dead(), 0)

    def _start_in_thread(self):
        import threading

        thread = threading.Thread(target=self.deliver, daemon=True)
        thread.start()
        starts = self.bin / "starts.jsonl"
        import time

        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and not (starts.exists() and starts.read_text().strip()):
            time.sleep(0.05)
        self.assertTrue(starts.exists(), "the fake h-agent never started")
        return thread, json.loads(starts.read_text().splitlines()[0])

    @staticmethod
    def _alive(pid):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        try:  # a zombie is not alive
            return Path(f"/proc/{pid}/stat").read_text().split(") ")[1].split()[0] != "Z"
        except OSError:
            return False

    def _assert_cancelled(self, started, stream_id, thread):
        import time

        began = time.monotonic()
        thread.join(30)
        self.assertFalse(thread.is_alive())
        self.assertLess(time.monotonic() - began, 20)
        for pid in (started["pid"], started["child"]):
            deadline = time.monotonic() + 5
            while self._alive(pid) and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertFalse(self._alive(pid), f"process {pid} survived the cancel")
        self.assertEqual(self.runs_events()[-1]["type"], "run.cancelled")
        self.assertEqual(self.memory().read_turns("ctx-a"), [])
        self.assertEqual(self.dead(), 1)
        reply = self.reply()
        self.assertIn("cancelled", reply["payload"]["text"])
        self.assertIsNone(self.reply())
        self.assertEqual(self.presence()["state"], "idle")

    def test_cancelling_by_stream_id_kills_the_process_group_and_commits_nothing(self):
        fake_h_agent.configure(self.bin, hang=60, spawn_child=True, events=[{"type": "assistant.delta", "text": "partial"}])
        stream_id = self.queue(payload={"text": "slow", "context": "ctx-a"})
        thread, started = self._start_in_thread()
        self.assertEqual(self.presence()["state"], "working")
        self.redis.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)
        self._assert_cancelled(started, stream_id, thread)

    def test_cancelling_by_run_id_works_too(self):
        fake_h_agent.configure(self.bin, hang=60, spawn_child=True)
        stream_id = self.queue(payload={"text": "slow", "context": "ctx-a"})
        thread, started = self._start_in_thread()
        import time

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not self.runs_events():
            time.sleep(0.05)
        self.redis.set(cancel_key(POD, self.tenant, "bob", started["run_id"]), "1", ex=60)
        self._assert_cancelled(started, stream_id, thread)

    def test_a_timeout_kills_the_group_and_publishes_run_failed(self):
        fake_h_agent.configure(self.bin, hang=60, spawn_child=True)
        with patch("modules.headless.port.RUN_TIMEOUT_SECONDS", 1):
            self.queue(payload={"text": "slow", "context": "ctx-a"})
            thread, started = self._start_in_thread()
            thread.join(30)
        self.assertFalse(thread.is_alive())
        for pid in (started["pid"], started["child"]):
            self.assertFalse(self._alive(pid))
        self.assertEqual(self.runs_events()[-1]["type"], "run.failed")
        self.assertEqual(self.dead(), 1)
        self.assertEqual(self.memory().read_turns("ctx-a"), [])

    # --- terminal accuracy, pipes, descendants, cancellation grace --------------

    def terminals(self):
        return [e for e in self.runs_events() if e["type"] in ("run.completed", "run.failed", "run.cancelled")]

    def assert_failed_run(self, expected_terminal, *, code=None):
        self.assertEqual([e["type"] for e in self.terminals()], [expected_terminal])
        self.assertEqual(
            [
                e["type"]
                for e in self.office_events()
                if e.get("event") != "presence" and e["type"] in ("run.completed", "run.failed", "run.cancelled")
            ],
            [expected_terminal],
        )
        self.assertEqual(self.memory().read_turns("ctx-a"), [])
        self.assert_only_failure_notice()
        self.assertEqual(self.dead(), 1)
        if code is not None:
            self.assertEqual(self.terminals()[0]["error"]["code"], code)

    def test_a_completed_line_followed_by_a_failing_exit_is_published_once_as_failed(self):
        fake_h_agent.configure(self.bin, exit=1)
        self.queue(payload={"text": "x", "context": "ctx-a"})
        self.deliver()
        self.assert_failed_run("run.failed", code="invalid_result")
        self.assertEqual(self.usage_rows()[0]["usage"], {"input_tokens": 3, "output_tokens": 2})

    def test_a_contradictory_terminal_is_rejected_keeps_usage_and_commits_nothing(self):
        fake_h_agent.configure(self.bin, status_claim="cancelled")  # run.completed + status cancelled + a response, exit 0
        self.queue(payload={"text": "x", "context": "ctx-a"})
        self.deliver()
        self.assert_failed_run("run.failed", code="invalid_result")
        self.assertEqual(self.usage_rows()[0]["usage"], {"input_tokens": 3, "output_tokens": 2})

    def test_a_timeout_after_a_completed_line_is_published_once_as_failed(self):
        fake_h_agent.configure(self.bin, hang_after=60)
        with patch("modules.headless.port.RUN_TIMEOUT_SECONDS", 1):
            self.queue(payload={"text": "x", "context": "ctx-a"})
            self.deliver()
        self.assert_failed_run("run.failed")

    def test_a_cancel_after_a_completed_line_is_published_once_as_cancelled(self):
        fake_h_agent.configure(self.bin, hang_after=60)
        stream_id = self.queue(payload={"text": "x", "context": "ctx-a"})
        thread, _ = self._start_in_thread()
        import time

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not any(e["type"] == "run.started" for e in self.runs_events()):
            time.sleep(0.05)
        self.redis.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)
        thread.join(30)
        self.assertFalse(thread.is_alive())
        self.assert_failed_run("run.cancelled")

    def test_a_marker_that_arrives_between_polls_still_beats_a_fast_completion(self):
        from modules.headless import port
        from lib.h_agent_contract import build_headless_command

        calls = []

        def cancelled(run_id):
            calls.append(run_id)
            return len(calls) > 1  # quiet at the first poll, set by the time the run has finished

        env = {**os.environ, "PATH": f"{self.bin}:{os.environ['PATH']}"}
        result = port._run_h_agent(build_headless_command("claude", stream=True), "x", env, str(self.tmp.name), "claude",
                                   cancelled=cancelled)
        self.assertGreater(len(calls), 1)
        self.assertEqual((result.status, result.ok), ("cancelled", False))
        self.assertEqual(result.usage, {"input_tokens": 3, "output_tokens": 2})  # accounting is kept

    def test_the_leader_exiting_while_a_child_holds_stdout_and_stderr_neither_hangs_nor_leaks(self):
        import time

        fake_h_agent.configure(self.bin, spawn_child=True)
        self.queue()
        began = time.monotonic()
        self.deliver()
        self.assertLess(time.monotonic() - began, 15)
        started = json.loads((self.bin / "starts.jsonl").read_text().splitlines()[0])
        deadline = time.monotonic() + 5
        while self._alive(started["child"]) and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertFalse(self._alive(started["child"]), "a descendant outlived the run")
        self.assertEqual(self.reply()["payload"], {"text": "reply-1"})

    def test_a_child_in_its_own_session_holding_the_pipes_cannot_hang_the_delivery(self):
        import signal
        import time

        fake_h_agent.configure(self.bin, spawn_child="session")
        self.queue()
        began = time.monotonic()
        try:
            self.deliver()
            elapsed = time.monotonic() - began
        finally:
            started = json.loads((self.bin / "starts.jsonl").read_text().splitlines()[0])
            try:
                os.killpg(started["child"], signal.SIGKILL)  # out of reach of the port, by design
            except ProcessLookupError:
                pass
        self.assertLess(elapsed, 15)
        self.assertEqual(self.reply()["payload"], {"text": "reply-1"})

    def test_cancel_forwards_sigterm_so_the_vendor_session_dies_and_usage_survives(self):
        fake_h_agent.configure(self.bin, hang=60, spawn_child="session", term="forward")
        stream_id = self.queue(payload={"text": "slow", "context": "ctx-a"})
        thread, started = self._start_in_thread()
        self.redis.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)
        self._assert_cancelled(started, stream_id, thread)
        (terminal,) = self.terminals()
        self.assertEqual((terminal["type"], terminal["usage"], terminal["duration_ms"]), ("run.cancelled", {"input_tokens": 7}, 9))

    def test_output_keeps_draining_during_the_term_grace_so_a_full_pipe_cannot_block_exit(self):
        fake_h_agent.configure(self.bin, hang=60, term="forward", flood=300)  # 1.2 MB before run.cancelled
        stream_id = self.queue(payload={"text": "slow", "context": "ctx-a"})
        thread, started = self._start_in_thread()
        self.redis.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)
        thread.join(30)
        self.assertFalse(thread.is_alive())
        self.assertEqual(self.terminals()[0]["usage"], {"input_tokens": 7})
        self.assertEqual(self.terminals()[0]["type"], "run.cancelled")
        self.assertEqual(self.memory().read_turns("ctx-a"), [])

    def test_an_all_digit_32_hex_id_cancels_like_any_other(self):
        digits = "7" * 32
        fake_h_agent.configure(self.bin, hang=60, spawn_child=True, run_id=digits)
        stream_id = self.queue(payload={"text": "slow", "context": "ctx-a"})
        thread, started = self._start_in_thread()
        self.assertEqual(started["run_id"], digits)
        import time

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not self.runs_events():
            time.sleep(0.05)
        self.redis.set(cancel_key(POD, self.tenant, "bob", digits), "1", ex=60)
        self._assert_cancelled(started, stream_id, thread)

    # --- fail-closed edges ------------------------------------------------------

    def test_invalid_unicode_in_the_message_dead_letters_before_anything_is_spawned(self):
        self.queue(payload={"text": "bad \ud800 text", "context": "ctx-a"})
        self.deliver()
        self.assertFalse((self.bin / "starts.jsonl").exists())
        self.assertEqual(self.calls(), [])
        self.assert_only_failure_notice()
        self.assertEqual((self.dead(), self.runs_events(), self.memory().read_turns("ctx-a")), (1, [], []))
        self.assertNotEqual(self.presence().get("state"), "working")

    def test_a_setup_failure_after_the_spawn_reaps_the_child_and_closes_its_pipes(self):
        from modules.headless import port

        created = []
        real = subprocess.Popen

        def spy(*args, **kwargs):
            proc = real(*args, **kwargs)
            created.append(proc)
            return proc

        fake_h_agent.configure(self.bin, hang=60, spawn_child=True)
        self.queue()
        with patch.object(port.subprocess, "Popen", spy), \
                patch.object(port, "_drive_h_agent", side_effect=OSError("setup failed")):
            try:
                self.deliver()
            except Exception:
                pass
        (proc,) = created
        self.assertIsNotNone(proc.poll(), "the child was left running")
        for pipe in (proc.stdin, proc.stdout, proc.stderr):
            self.assertTrue(pipe.closed)
        with self.assertRaises(ProcessLookupError):
            os.killpg(proc.pid, 0)

    def test_a_hostile_error_code_never_reaches_the_notice_the_log_or_the_streams(self):
        fake_h_agent.configure(self.bin, exit=1, result={
            "status": "failed", "response": None,
            "error": {"code": {"nested": ["TOPSECRET"]}, "message": ["TOPSECRET"], "exit_code": 1},
        })
        self.queue(payload={"text": "x", "context": "ctx-a"})
        self.deliver()
        notice = self.reply()["payload"]["text"]
        self.assertIn("code=run_failed", notice)
        self.assertNotIn("TOPSECRET", notice)
        self.assertNotIn("TOPSECRET", json.dumps(self.runs_events() + self.office_events()))
        self.assertEqual(self.terminals()[0]["error"], {"code": "run_failed", "exit_code": 1})

    def test_guide_failure_never_fails_the_delivery(self):
        with patch("modules.headless.port.write_agent_guide", side_effect=OSError("disk full")):
            self.queue()
            self.deliver()
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.dead(), 0)
        self.assertEqual(self.reply()["payload"]["text"], "reply-1")

    def test_skip_permissions_and_claude_tools_only_when_configured(self):
        with patch.dict(os.environ):
            os.environ.pop("AGENT_SKIP_PERMISSIONS", None)
            os.environ.pop("AGENT_CLAUDE_TOOLS", None)
            self.queue()
            self.deliver()
            self.set_config("skip-permissions", "0")
            self.set_config("claude-tools", "")
            self.queue()
            self.deliver()
            self.set_config("skip-permissions", "1")
            self.set_config("claude-tools", "Read,Grep")
            self.queue()
            self.deliver()
        unset, restricted, permissive = self.calls()
        self.assertNotIn("AGENT_SKIP_PERMISSIONS", unset["env"])
        self.assertNotIn("AGENT_CLAUDE_TOOLS", unset["env"])
        self.assertEqual(restricted["env"]["AGENT_SKIP_PERMISSIONS"], "0")
        self.assertEqual(restricted["env"]["AGENT_CLAUDE_TOOLS"], "")
        self.assertEqual(permissive["env"]["AGENT_SKIP_PERMISSIONS"], "1")
        self.assertEqual(permissive["env"]["AGENT_CLAUDE_TOOLS"], "Read,Grep")

    def test_child_path_is_rebuilt_from_a_minimal_inherited_path(self):
        before = dict(os.environ)
        with patch.dict(os.environ, {"PATH": f"/opt/caller-bin:{self.inherited_path}"}):
            self.queue()
            self.deliver()
            inherited = os.environ["PATH"]
        (call,) = self.calls()
        entries = call["env"]["PATH"].split(":")
        # the venv bin is first, user/system dirs follow, caller entries survive
        self.assertEqual(entries[0], str(self.bin))
        self.assertIn(str(self.home / ".local" / "bin"), entries)
        self.assertIn("/opt/caller-bin", entries)
        self.assertIn("/usr/bin", entries)
        self.assertIn("/usr/local/bin", entries)
        self.assertEqual(len(entries), len(set(entries)))
        # this process's own environment is not touched
        self.assertEqual(inherited, f"/opt/caller-bin:{self.inherited_path}")
        self.assertEqual(dict(os.environ), before)

    def test_office_tools_defaults_to_h_mesh_office_and_an_explicit_value_wins(self):
        for value, expected in ((None, "h-mesh-agent"), ("", "h-mesh-agent"), ("  \t ", "h-mesh-agent"),
                                ("/custom/office-tools", "/custom/office-tools")):
            with patch.dict(os.environ):
                os.environ.pop("OFFICE_TOOLS", None)
                if value is not None:
                    os.environ["OFFICE_TOOLS"] = value
                self.queue()
                self.deliver()
            self.assertEqual(self.calls()[-1]["env"]["OFFICE_TOOLS"], expected, value)

    def test_child_gets_the_exact_agent_pod_and_tenant_without_changing_the_parent(self):
        with patch.dict(os.environ, {"POD": "someone-elses-pod", "TENANT": "someone-elses-tenant",
                                     "AGENT_NAME": "someone-else"}):
            self.queue()
            self.deliver()
            self.assertEqual(os.environ["POD"], "someone-elses-pod")
            self.assertEqual(os.environ["AGENT_NAME"], "someone-else")
        (call,) = self.calls()
        self.assertEqual((call["env"]["POD"], call["env"]["TENANT"], call["env"]["AGENT_NAME"]),
                         (POD, self.tenant, "bob"))

    def test_child_resolves_office_tools_help_without_a_tty_or_startup_files(self):
        fake_h_agent.configure(self.bin, office=[["--help"]])
        self.queue()
        self.deliver()
        (call,) = self.calls()
        (result,) = call["office"]
        self.assertEqual(result.get("returncode"), 0, result)
        self.assertTrue(result["stdout"].strip() or result["stderr"].strip())

    def test_headless_child_checks_in_with_a_peer_independently_of_the_reply(self):
        # The fake h-agent runs the real office CLI through OFFICE_TOOLS (found
        # only via the rebuilt PATH) against real Redis and a throwaway
        # pod/tenant: a directed check-in to peer-a, separate from the
        # automatic reply back to the original sender.
        self.redis.hset(prefix(POD, self.tenant, resource="registry"), "peer-a", "tmux")
        fake_h_agent.configure(self.bin, office=[["send", "-a", "peer-a", "checking in from bob"]])
        stream_id = self.queue(payload={"text": "please check in with peer-a"})
        self.deliver()

        (call,) = self.calls()
        (result,) = call["office"]
        self.assertEqual(result.get("returncode"), 0, result)
        # Route both messages with a tenant-scoped switch (no-op kick, bounded
        # waits) and check each recipient's ingress separately.
        switch = Switch(self.redis, pod=POD, tenant=self.tenant, poll_seconds=1,
                        kick=lambda agent, port_type_name, envelope: None)
        self.assertTrue(switch.step(timeout=1))
        self.assertTrue(switch.step(timeout=1))
        peer = [parse(raw) for raw in self.redis.lrange(prefix(POD, self.tenant, "peer-a", "ingress"), 0, -1)]
        sender = [parse(raw) for raw in self.redis.lrange(prefix(POD, self.tenant, "alice", "ingress"), 0, -1)]
        self.assertEqual(len(peer), 1)
        self.assertEqual(len(sender), 1)
        checkin, reply = peer[0], sender[0]
        self.assertEqual(checkin["l2"]["source"], "bob")
        self.assertIn("checking in from bob", json.dumps(checkin["payload"]))
        self.assertEqual(reply["payload"], {"text": "reply-1"})
        self.assertEqual(reply["in_reply_to"], stream_id)
        self.assertNotEqual(checkin["stream_id"], reply["stream_id"])
        self.assertNotIn("in_reply_to", checkin)

    def test_missing_h_agent_executable_dead_letters_cleanly(self):
        (self.bin / "h-agent").unlink()
        # The rebuilt PATH includes the system bin dirs, where a real h-agent
        # could be installed: pin the executable to a path that cannot exist.
        missing = str(Path(self.tmp.name) / "nowhere" / "h-agent")
        with patch("lib.h_agent_contract.DEFAULT_H_AGENT_BIN", missing):
            self.queue()
            self.deliver()
        self.assertEqual(self.dead(), 1)
        self.assert_only_failure_notice()

    # --- AddTicket & Attachment port parity ------------------------------------

    def test_add_ticket_writes_to_headless_board_without_spawning(self):
        ticket_id = "ab" * 16
        payload = {
            "v": 1,
            "id": ticket_id,
            "title": "Audit headless board",
            "description": "Verify AddTicket lands in tasks.todo",
            "created_by": "alice",
            "status": "todo",
            "created_ts": "2026-12-18T16:00:00.000Z",
            "started_ts": None,
            "done_ts": None,
            "held_ts": None,
            "priority": "high",
            "related": ["cd" * 16],
            "authority": {"text": "Approved by alice", "by": "forged-sender"},
        }
        self.queue(kind="AddTicket", payload=payload)
        self.deliver()

        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), 0)
        self.assertIsNone(self.reply())

        todo_key = prefix(POD, self.tenant, agent="bob", resource="tasks.todo")
        stored_raw = self.redis.lrange(todo_key, 0, -1)
        self.assertEqual(len(stored_raw), 1)
        stored = json.loads(stored_raw[0])
        self.assertEqual(stored["id"], ticket_id)
        self.assertEqual(stored["title"], "Audit headless board")
        self.assertEqual(stored["description"], "Verify AddTicket lands in tasks.todo")
        self.assertEqual(stored["related"], ["cd" * 16])
        self.assertEqual(
            stored["authority"],
            {"text": "Approved by alice", "by": "alice", "ts": "2026-12-18T16:00:00.000Z"},
        )

    def test_attachment_delivery_writes_decoded_file_and_records_delivered(self):
        from lib.reply_correlation import was_delivered

        self.redis.set(incarnation_key(POD, self.tenant, "bob"), "2" * 32)
        raw_bytes = b"hello headless attachment\x00\xff"
        payload = {
            "filename": "report.bin",
            "mime_type": "application/octet-stream",
            "content_base64": base64.b64encode(raw_bytes).decode("ascii"),
            "caption": "binary report",
        }
        stream_id = self.queue(kind="Attachment", payload=payload)
        flow = parse(self.redis.lindex(prefix(POD, self.tenant, "bob", "ingress"), 0))["correlation_id"]

        with patch("modules.headless.port.ensure_workdir_ownership") as own_mock, \
                patch("modules.headless.port.log_record") as log_mock:
            self.deliver()

        self.assertEqual(self.dead(), 0)
        target_dir = self.workdir / "attachments" / stream_id
        final_path = target_dir / "report.bin"
        self.assertTrue(final_path.is_file())
        self.assertFalse(final_path.is_symlink())
        self.assertEqual(final_path.read_bytes(), raw_bytes)
        self.assertEqual([p.name for p in target_dir.iterdir()], ["report.bin"])
        own_mock.assert_any_call(str(target_dir))

        (call,) = self.calls()
        self.assertEqual(call["argv"], ["run", "claude", "--stream", "-"])
        expected_notice = (
            f"[attachment from alice] saved to {final_path} "
            f"(application/octet-stream, {len(raw_bytes)} bytes)\n"
            "[attachment caption] binary report"
        )
        self.assertEqual(call["stdin"], expected_notice)

        reply = self.reply()
        self.assertIsNotNone(reply)
        self.assertEqual(reply["payload"], {"text": "reply-1"})
        # The reply continues the delivered flow's correlation_id; in_reply_to names the delivery.
        self.assertEqual((reply["correlation_id"], reply["in_reply_to"]), (flow, stream_id))
        self.assertEqual((reply["l2"]["source"], reply["l2"]["destination"]), ("bob", "alice"))
        self.assertTrue(
            was_delivered(self.redis, pod=POD, tenant=self.tenant, agent="bob", stream_id=stream_id, source="alice")
        )
        self.assertEqual([e["type"] for e in self.runs_events()], ["run.started", "run.completed"])
        self.assertEqual(self.presence()["state"], "idle")

        saved_logs = [
            call for call in log_mock.call_args_list
            if len(call.args) >= 2 and call.args[:2] == ("headless", "headless_attachment_saved")
        ]
        self.assertEqual(len(saved_logs), 1)
        self.assertEqual(saved_logs[0].kwargs["byte_count"], len(raw_bytes))
        self.assertEqual(saved_logs[0].kwargs["evidence"], "application/octet-stream")

    def test_attachment_failed_run_dead_letters_without_recording_delivered(self):
        from lib.reply_correlation import was_delivered

        self.redis.set(incarnation_key(POD, self.tenant, "bob"), "3" * 32)
        fake_h_agent.configure(self.bin, exit=1, terminal="failed")
        raw_bytes = b"sample-attachment"
        payload = {
            "filename": "notes.txt",
            "mime_type": "text/plain",
            "content_base64": base64.b64encode(raw_bytes).decode("ascii"),
            "caption": "please review",
        }
        stream_id = self.queue(kind="Attachment", payload=payload)
        self.deliver()

        final_path = self.workdir / "attachments" / stream_id / "notes.txt"
        self.assertTrue(final_path.is_file())
        self.assertEqual(final_path.read_bytes(), raw_bytes)
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.dead(), 1)
        self.assert_only_failure_notice()
        self.assertFalse(
            was_delivered(self.redis, pod=POD, tenant=self.tenant, agent="bob", stream_id=stream_id, source="alice")
        )
        self.assertEqual([e["type"] for e in self.runs_events()], ["run.started", "run.failed"])
        self.assertEqual(self.presence()["state"], "idle")
        self.assertEqual(len(self.usage_rows()), 1)

    def test_attachment_invalid_payloads_dead_letter_without_writing(self):
        from core.channels import DeadLetter
        from lib.attachment_schema import ATTACHMENT_MAX_BYTES
        from modules.headless.port import _deliver_attachment

        good_b64 = base64.b64encode(b"ok").decode("ascii")
        oversize_b64 = base64.b64encode(b"x" * (ATTACHMENT_MAX_BYTES + 1)).decode("ascii")
        bad_payloads = [
            {"filename": "../escape.txt", "mime_type": "text/plain", "content_base64": good_b64},
            {"filename": "nested/file.txt", "mime_type": "text/plain", "content_base64": good_b64},
            {"filename": "..", "mime_type": "text/plain", "content_base64": good_b64},
            {"filename": "bad.txt", "mime_type": "text/plain", "content_base64": "not!valid!b64="},
            {"filename": "big.bin", "mime_type": "application/octet-stream", "content_base64": oversize_b64},
            {"filename": "missing_b64.txt", "mime_type": "text/plain"},
            {"filename": "extra.txt", "mime_type": "text/plain", "content_base64": good_b64, "extra": 1},
        ]
        for payload in bad_payloads:
            self.queue(kind="Attachment", payload=payload)
        self.deliver()

        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), len(bad_payloads))
        self.assertFalse((self.workdir / "attachments").exists())

        # Direct opener check: traversal stream_id also dead-letters before any write.
        with self.assertRaises(DeadLetter):
            _deliver_attachment(
                self.redis, POD, self.tenant, "bob",
                {
                    "stream_id": "../escape",
                    "l2": {"source": "alice"},
                    "payload": {"filename": "a.txt", "mime_type": "text/plain", "content_base64": good_b64},
                },
            )
        self.assertFalse((self.workdir / "attachments").exists())

    def test_attachment_refuses_symlinks_and_existing_targets_without_clobbering(self):
        outside_dir = Path(self.tmp.name) / "outside"
        outside_dir.mkdir()
        victim = outside_dir / "victim.txt"
        victim.write_bytes(b"original-secret")
        self.workdir.mkdir(parents=True, exist_ok=True)

        # 1. Target filename is a symlink to victim.txt
        payload = {
            "filename": "note.txt",
            "mime_type": "text/plain",
            "content_base64": base64.b64encode(b"attacker-data").decode("ascii"),
        }
        stream_1 = self.queue(kind="Attachment", payload=payload)
        stream_dir = self.workdir / "attachments" / stream_1
        stream_dir.mkdir(parents=True)
        link_file = stream_dir / "note.txt"
        link_file.symlink_to(victim)
        self.deliver()

        self.assertEqual(self.dead(), 1)
        self.assertTrue(link_file.is_symlink())
        self.assertEqual(os.readlink(link_file), str(victim))
        self.assertEqual(victim.read_bytes(), b"original-secret")
        self.assertEqual([p.name for p in stream_dir.iterdir()], ["note.txt"])

        # 2. Existing regular file at target is not clobbered either
        stream_2 = self.queue(kind="Attachment", payload=payload)
        stream_dir_2 = self.workdir / "attachments" / stream_2
        stream_dir_2.mkdir(parents=True)
        existing = stream_dir_2 / "note.txt"
        existing.write_bytes(b"keep-me")
        self.deliver()

        self.assertEqual(self.dead(), 2)
        self.assertEqual(existing.read_bytes(), b"keep-me")
        self.assertEqual([p.name for p in stream_dir_2.iterdir()], ["note.txt"])

        # 3. Pre-existing symlink at <workdir>/attachments/<stream_id>
        stream_3 = self.queue(kind="Attachment", payload=payload)
        link_stream_dir = self.workdir / "attachments" / stream_3
        link_stream_dir.symlink_to(outside_dir)
        self.deliver()

        self.assertEqual(self.dead(), 3)
        self.assertTrue(link_stream_dir.is_symlink())
        self.assertFalse((outside_dir / "note.txt").exists())

        # 4. Pre-existing symlink at <workdir>/attachments
        alt_workdir = Path(self.tmp.name) / "work-symlink-attachments"
        alt_workdir.mkdir()
        (alt_workdir / "attachments").symlink_to(outside_dir)
        self.set_config("cwd", str(alt_workdir))
        self.queue(kind="Attachment", payload=payload)
        self.deliver()

        self.assertEqual(self.dead(), 4)
        self.assertTrue((alt_workdir / "attachments").is_symlink())
        self.assertEqual([p.name for p in outside_dir.iterdir()], ["victim.txt"])
        self.assertEqual(self.calls(), [])

    def test_pre_cancelled_attachment_writes_no_file_spawns_nothing_and_emits_cancelled(self):
        from lib.reply_correlation import was_delivered
        from modules.headless import port

        self.redis.set(incarnation_key(POD, self.tenant, "bob"), "4" * 32)
        payload = {
            "filename": "report.txt",
            "mime_type": "text/plain",
            "content_base64": base64.b64encode(b"do-not-write").decode("ascii"),
            "caption": "cancelled before start",
        }
        stream_id = self.queue(kind="Attachment", payload=payload)
        self.redis.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)

        with patch.object(port.subprocess, "Popen", side_effect=AssertionError("must not spawn")):
            self.deliver()

        self.assertFalse((self.workdir / "attachments").exists())
        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), 1)
        self.assert_only_failure_notice()
        self.assertEqual([e["type"] for e in self.runs_events()], ["run.cancelled"])
        self.assertEqual([e["type"] for e in self.office_events()], ["run.cancelled"])
        self.assertFalse(
            was_delivered(self.redis, pod=POD, tenant=self.tenant, agent="bob", stream_id=stream_id, source="alice")
        )

        # Also cover a cancel marker arriving during setup, immediately before Popen.
        stream_2 = self.queue(payload={"text": "race before popen"})
        real_seed = port._seed_guide

        def seed_then_cancel(*args, **kwargs):
            real_seed(*args, **kwargs)
            self.redis.set(cancel_key(POD, self.tenant, "bob", stream_2), "1", ex=60)

        with patch.object(port, "_seed_guide", seed_then_cancel), \
                patch.object(port.subprocess, "Popen", side_effect=AssertionError("must not spawn")):
            self.deliver()

        self.assertEqual(self.dead(), 2)
        self.assertEqual(self.calls(), [])
        self.assert_only_failure_notice()
        self.assertEqual(
            [e["type"] for e in self.runs_events() if e["stream_id"] == stream_2],
            ["run.cancelled"],
        )
        self.assertFalse(
            was_delivered(self.redis, pod=POD, tenant=self.tenant, agent="bob", stream_id=stream_2, source="alice")
        )

    def test_attachment_temp_name_collision_preserves_preexisting_file(self):
        payload = {
            "filename": "note.txt",
            "mime_type": "text/plain",
            "content_base64": base64.b64encode(b"new-bytes").decode("ascii"),
        }
        stream_id = self.queue(kind="Attachment", payload=payload)
        stream_dir = self.workdir / "attachments" / stream_id
        stream_dir.mkdir(parents=True)
        fixed_bytes = bytes.fromhex("0123456789abcdef")
        preexisting = stream_dir / ".tmp.0123456789abcdef"
        preexisting.write_bytes(b"precious-preexisting")

        with patch("modules.headless.port.os.urandom", return_value=fixed_bytes):
            self.deliver()

        self.assertEqual(self.dead(), 1)
        self.assertEqual(self.calls(), [])
        self.assertTrue(preexisting.is_file())
        self.assertEqual(preexisting.read_bytes(), b"precious-preexisting")
        self.assertFalse((stream_dir / "note.txt").exists())

    def test_non_directory_cwd_dead_letters_cleanly_pre_write(self):
        from core.keys import receive_unresolved_key
        from lib.reply_correlation import was_delivered

        self.redis.set(incarnation_key(POD, self.tenant, "bob"), "5" * 32)
        not_a_dir = Path(self.tmp.name) / "not-a-dir"
        not_a_dir.write_bytes(b"file-content")
        self.set_config("cwd", str(not_a_dir))

        att_id = self.queue(
            kind="Attachment",
            payload={
                "filename": "note.txt",
                "mime_type": "text/plain",
                "content_base64": base64.b64encode(b"hello").decode("ascii"),
            },
        )
        msg_id = self.queue(payload={"text": "hello"})
        self.deliver()

        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), 2)
        self.assertEqual(self.redis.llen(receive_unresolved_key(POD, self.tenant)), 0)
        self.assertTrue(not_a_dir.is_file())
        self.assertEqual(not_a_dir.read_bytes(), b"file-content")
        self.assertFalse(
            was_delivered(self.redis, pod=POD, tenant=self.tenant, agent="bob", stream_id=att_id, source="alice")
        )
        self.assertFalse(
            was_delivered(self.redis, pod=POD, tenant=self.tenant, agent="bob", stream_id=msg_id, source="alice")
        )


if __name__ == "__main__":
    unittest.main()
