import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import redis

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

import fake_h_agent
from core.channels import send
from core.envelope import parse
from core.keys import prefix
from core.registry import port_type
from lib.chat_memory import ChatMemory
from lib.h_agent_contract import (
    build_headless_command,
    build_json_stdin,
    format_history_pairs,
    parse_json_result,
)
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

    def test_parse_failure_shapes_never_raise_and_are_not_ok(self):
        for stdout, code in (("", 1), ("not json", 0), ("[1]", 0), ('{"status":"failed","error":{"code":"x"}}', 1),
                             ('{"status":"cancelled"}', 130), ('{"status":"completed","response":"x"}', 1),
                             ('{"status":"completed","response":5}', 0)):
            result = parse_json_result(stdout, code, "err")
            self.assertFalse(result.ok, (stdout, code))
        self.assertEqual(parse_json_result('{"status":"failed","error":{"code":"x"}}', 1).error, {"code": "x"})


class HeadlessPortTests(unittest.TestCase):
    def setUp(self):
        self.redis = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        try:
            self.redis.ping()
        except Exception:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.bin = Path(self.tmp.name) / "bin"
        self.bin.mkdir()
        fake_h_agent.install(self.bin)
        self.workdir = Path(self.tmp.name) / "work"
        env = patch.dict(os.environ, {
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "CLAUDE_OAUTH_TOKEN_DEFAULT": "",
        })
        env.start()
        self.addCleanup(env.stop)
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

    def test_registers_as_a_generic_port_type(self):
        self.assertEqual(port_type(self.redis, pod=POD, tenant=self.tenant, agent="bob"), "headless")

    def test_one_shot_plain_text_stdin_no_memory_and_correlated_reply(self):
        stream_id = self.queue(payload={"text": "what is 2+2"})
        self.deliver()

        (call,) = self.calls()
        self.assertEqual(call["argv"], ["run", "claude", "--json", "-"])
        self.assertEqual(call["stdin"], "[message from alice] what is 2+2")
        reply = self.reply()
        self.assertEqual(reply["payload"], {"text": "reply-1"})
        self.assertEqual((reply["correlation_id"], reply["in_reply_to"]), (stream_id, stream_id))
        self.assertEqual((reply["l2"]["source"], reply["l2"]["destination"]), ("bob", "alice"))
        self.assertEqual(self.memory().list_chat_ids(), [])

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
        self.assertEqual(first["argv"], ["run", "claude", "--input-format", "json", "--json", "-"])
        self.assertEqual(json.loads(first["stdin"]), {"prompt": "[message from alice] first", "history": []})
        body = json.loads(second["stdin"])
        self.assertEqual(body["prompt"], "[message from alice] second")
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
        self.assertEqual(call["argv"], ["run", "codex", "--model", "gpt-x", "--effort", "high", "--json", "-"])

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

    def test_provider_without_url_dead_letters_instead_of_using_the_vendor(self):
        self.set_config("provider", "nowhere")
        self.queue()
        self.deliver()
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.dead(), 1)

    def test_profile_env_name_and_cwd_reach_the_child_only(self):
        self.set_config("profile", "work")
        before = dict(os.environ)
        with patch.dict(os.environ, {"CLAUDE_OAUTH_TOKEN_WORK": "tok-work", "HOME": "/home/x"}):
            self.queue()
            self.deliver()
            after_keys = {k for k in ("CLAUDE_CONFIG_DIR", "AGENT_NAME", "CODEX_HOME") if k in os.environ}
        (call,) = self.calls()
        self.assertEqual(call["env"]["AGENT_NAME"], "bob")
        self.assertEqual(call["env"]["CLAUDE_CONFIG_DIR"], "/home/x/.claude-work")
        self.assertEqual(call["env"]["CODEX_HOME"], "/home/x/.codex-work")
        self.assertEqual(call["env"]["CLAUDE_CODE_OAUTH_TOKEN"], "tok-work")
        self.assertEqual(os.path.realpath(call["cwd"]), os.path.realpath(self.workdir))
        self.assertTrue(self.workdir.is_dir())
        self.assertEqual(after_keys, set(k for k in ("CLAUDE_CONFIG_DIR", "AGENT_NAME", "CODEX_HOME") if k in before))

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

    def test_missing_h_agent_executable_dead_letters_cleanly(self):
        (self.bin / "h-agent").unlink()
        with patch.dict(os.environ, {"PATH": str(self.bin)}):
            self.queue()
            self.deliver()
        self.assertEqual(self.dead(), 1)
        self.assert_only_failure_notice()


if __name__ == "__main__":
    unittest.main()
