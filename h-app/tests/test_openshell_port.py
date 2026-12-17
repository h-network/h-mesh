import base64
import json
import os
import tempfile
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import redis
from openshell import ExecResult

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

from core.channels import DeadLetter, send
from core.envelope import parse
from core.keys import incarnation_key, prefix
from lib.chat_memory import ChatMemory
from lib.h_agent_contract import format_history_pairs
from lib.reply_correlation import was_delivered
from modules.openshell.client import OpenShellUnavailable
from modules.openshell.naming import sandbox_name, short_name, workspace_name
from modules.openshell.port import (
    SUPPORTED_CLIS,
    USAGE_MAX_ENTRIES,
    _deliver_text,
    _exec_headless,
    build_h_agent_run_command,
    deliver_openshell,
)
from test_tmux_port import FakeRedis

POD = "testpod"
TENANT = "testtenant"


def _json_result(
    response: str = "reply",
    *,
    status: str = "completed",
    exit_code: int = 0,
    run_id: str = "run-1",
    provider: str = "claude",
    duration_ms: int = 12,
    usage: dict | None = None,
    usage_is_incomplete: bool | None = None,
    error: dict | None = None,
    model: str | None = None,
    stderr: str = "",
) -> ExecResult:
    payload: dict[str, object] = {
        "run_id": run_id,
        "provider": provider,
        "duration_ms": duration_ms,
        "status": status,
        "response": response,
    }
    if usage is not None:
        payload["usage"] = usage
    if usage_is_incomplete is not None:
        payload["usage_is_incomplete"] = usage_is_incomplete
    if error is not None:
        payload["error"] = error
    if model is not None:
        payload["model"] = model
    return ExecResult(exit_code, json.dumps(payload), stderr)


class _FakePipeline:
    def __init__(self, r):
        self._r = r
        self._ops = []

    def lpush(self, key, *values):
        self._ops.append(("lpush", key, values))
        return self

    def ltrim(self, key, start, stop):
        self._ops.append(("ltrim", key, (start, stop)))
        return self

    def execute(self):
        results = []
        for op, key, args in self._ops:
            if op == "lpush":
                results.append(self._r.lpush(key, *args))
            elif op == "ltrim":
                results.append(self._r.ltrim(key, *args))
        self._ops.clear()
        return results


class _TrimmingFakeRedis(FakeRedis):
    def lpush(self, key, *values):
        for val in values:
            self.lists[key].appendleft(val)
        return len(self.lists[key])

    def lrange(self, key, start, stop):
        items = list(self.lists[key])
        n = len(items)
        if start < 0:
            start = max(n + start, 0)
        if stop < 0:
            stop = n + stop
        if start > stop or start >= n or stop < 0:
            return []
        return items[start : stop + 1]

    def ltrim(self, key, start, stop):
        trimmed = self.lrange(key, start, stop)
        self.lists[key].clear()
        self.lists[key].extend(trimmed)
        return True

    def pipeline(self, transaction=True):
        return _FakePipeline(self)


class OpenShellPortTests(unittest.TestCase):
    def setUp(self):
        self.no_ambient_creds = patch.dict(
            os.environ,
            {
                "CLAUDE_OAUTH_TOKEN_DEFAULT": "",
                "CODEX_AUTH_JSON_DEFAULT": "",
                "AGY_AUTH_JSON_DEFAULT": "",
                "GROK_AUTH_JSON_DEFAULT": "",
            },
            clear=False,
        )
        self.no_ambient_creds.start()
        self.addCleanup(self.no_ambient_creds.stop)
        state = tempfile.TemporaryDirectory()
        self.addCleanup(state.cleanup)
        state_env = patch.dict(os.environ, {"H_MESH_STATE_DIR": state.name})
        state_env.start()
        self.addCleanup(state_env.stop)
        self.redis = _TrimmingFakeRedis()
        registry = prefix(POD, TENANT, resource="registry")
        self.redis.hset(registry, "alice", "tmux")
        self.redis.hset(registry, "bob", "openshell")
        self.client = MagicMock()
        self.client.get_sandbox.return_value = SimpleNamespace(id="sbx-1")
        self.client.exec_sandbox.return_value = _json_result("reply")

    def queue(self, kind="Message", payload=None):
        stream_id = send(
            self.redis,
            pod=POD,
            tenant=TENANT,
            source="alice",
            destination="bob",
            kind=kind,
            payload=payload if payload is not None else {"text": "hello"},
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "alice", "egress"))
        self.redis.rpush(prefix(POD, TENANT, "bob", "ingress"), raw)
        return stream_id

    def test_headless_commands_and_names(self):
        for cli in sorted(SUPPORTED_CLIS):
            cmd = build_h_agent_run_command(cli)
            self.assertEqual(cmd, ["h-agent", "run", cli, "--json", "-"])
            self.assertNotIn("--session", cmd)
        self.assertEqual(
            build_h_agent_run_command(
                "codex", model="gpt-5", effort="high", input_format="json"
            ),
            [
                "h-agent",
                "run",
                "codex",
                "--input-format",
                "json",
                "--model",
                "gpt-5",
                "--effort",
                "high",
                "--json",
                "-",
            ],
        )
        with self.assertRaises(ValueError):
            build_h_agent_run_command("unknown-cli")
        self.assertEqual(short_name("short"), "short")
        self.assertLessEqual(len(sandbox_name("a" * 63)), 19)
        self.assertEqual(workspace_name("pod", "tenant"), "pod-tenant")

    def test_message_executes_and_replies(self):
        stream_id = self.queue()
        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            calls[0].args[1][-2:],
            ["/sandbox/.h-mesh/git", "/sandbox/.h-mesh/git/bob.gitconfig"],
        )
        self.assertEqual(
            calls[1].args,
            ("sbx-1", ["h-agent", "run", "claude", "--json", "-"]),
        )
        self.assertEqual(calls[1].kwargs["stdin"], b"[message from alice] hello")
        self.assertEqual(
            calls[1].kwargs["env"],
            {
                "AGENT_NAME": "bob",
                "GIT_CONFIG_SYSTEM": "/sandbox/.h-mesh/git/bob.gitconfig",
            },
        )
        raw = self.redis.lpop(prefix(POD, TENANT, "bob", "egress"))
        reply = parse(raw)
        self.assertEqual(reply["payload"], {"text": "reply"})
        self.assertEqual(reply["correlation_id"], stream_id)
        # Openshell replies are generated mechanically in the same call that
        # received the envelope, so correlation is automatic and exact --
        # no --reply-to, no agent cooperation, unlike tmux.
        self.assertEqual(reply["in_reply_to"], stream_id)

    def test_reply_correlation_records_delivery_for_validation(self):
        self.redis.set(incarnation_key(POD, TENANT, "bob"), "test-incarnation")
        stream_id = self.queue()
        self.assertFalse(
            was_delivered(
                self.redis,
                pod=POD,
                tenant=TENANT,
                agent="bob",
                stream_id=stream_id,
                source="alice",
            )
        )
        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )
        self.assertTrue(
            was_delivered(
                self.redis,
                pod=POD,
                tenant=TENANT,
                agent="bob",
                stream_id=stream_id,
                source="alice",
            )
        )
        self.assertFalse(
            was_delivered(
                self.redis,
                pod=POD,
                tenant=TENANT,
                agent="bob",
                stream_id=stream_id,
                source="mallory",
            )
        )

    def test_command_has_no_message_prefix(self):
        self.queue("Command", {"text": "git status"})
        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )
        self.assertEqual(
            self.client.exec_sandbox.call_args.kwargs["stdin"], b"git status"
        )

    def test_remote_outcome_failure_is_unresolved_not_dead(self):
        stream_id = self.queue("Command", {"text": "may have executed"})
        self.client.exec_sandbox.side_effect = OpenShellUnavailable("response lost")

        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        unresolved = self.redis.lists[prefix(POD, TENANT, resource="unresolved")]
        self.assertEqual(
            [parse(json.loads(record)["envelope"])["stream_id"] for record in unresolved],
            [stream_id],
        )
        self.assertEqual(list(self.redis.lists[prefix(POD, TENANT, "bob", "dead")]), [])

    def test_sandbox_lookup_failure_is_proven_dead_before_submission(self):
        stream_id = self.queue("Command", {"text": "never submitted"})
        self.client.get_sandbox.side_effect = OpenShellUnavailable("lookup failed")

        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        dead = self.redis.lists[prefix(POD, TENANT, "bob", "dead")]
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], [stream_id])
        self.assertEqual(
            list(self.redis.lists[prefix(POD, TENANT, resource="unresolved")]), []
        )
        self.client.exec_sandbox.assert_not_called()

    def test_unsupported_cli_is_proven_dead_before_submission(self):
        stream_id = self.queue("Command", {"text": "never submitted"})
        self.redis.set(
            prefix(POD, TENANT, agent="bob", resource="launch"), "unsupported"
        )

        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        dead = self.redis.lists[prefix(POD, TENANT, "bob", "dead")]
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], [stream_id])
        self.assertEqual(
            list(self.redis.lists[prefix(POD, TENANT, resource="unresolved")]), []
        )
        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()

    def test_attachment_writes_atomically_then_notifies(self):
        stream_id = self.queue(
            "Attachment",
            {
                "filename": "note.txt",
                "mime_type": "text/plain",
                "content_base64": base64.b64encode(b"hello").decode(),
            },
        )
        self.client.exec_sandbox.side_effect = [
            ExecResult(0, "", ""),
            ExecResult(0, "", ""),
            _json_result("received"),
        ]
        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        write = self.client.exec_sandbox.call_args_list[0]
        self.assertEqual(
            write.args[1][:3],
            ["/bin/sh", "-c", 'mkdir -p "$1" && base64 -d > "$2" && mv -f "$2" "$3"'],
        )
        self.assertEqual(base64.b64decode(write.kwargs["stdin"]), b"hello")
        self.assertIn(f"/sandbox/attachments/{stream_id}/note.txt", write.args[1])
        notice = self.client.exec_sandbox.call_args_list[2].kwargs["stdin"]
        self.assertIn(b"[attachment from alice]", notice)
        raw = self.redis.lpop(prefix(POD, TENANT, "bob", "egress"))
        self.assertEqual(parse(raw)["payload"], {"text": "received"})

    def test_codex_credential_is_written_and_wiped_after_failed_exec(self):
        self.client.exec_sandbox.side_effect = [
            ExecResult(0, "", ""),
            ExecResult(0, "", ""),
            RuntimeError("cli failed"),
            ExecResult(0, "", ""),
        ]
        with patch.dict(
            os.environ, {"CODEX_AUTH_JSON_WORK": '{"token":"secret"}'}, clear=False
        ):
            with self.assertRaises(RuntimeError):
                _exec_headless(
                    self.client, "bob", "codex", "hello", profile="work", agent="bob"
                )

        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 4)
        self.assertEqual(calls[0].args[1][-1], "/sandbox/.h-mesh/git/bob.gitconfig")
        self.assertEqual(
            base64.b64decode(calls[1].kwargs["stdin"]), b'{"token":"secret"}'
        )
        self.assertEqual(calls[1].args[1][-1], "/sandbox/.codex/auth.json")
        self.assertEqual(calls[2].args[1], ["h-agent", "run", "codex", "--json", "-"])
        self.assertEqual(
            calls[3].args[1][2],
            'shred -u "$1" 2>/dev/null || rm -f "$1" 2>/dev/null || true',
        )
        self.assertEqual(calls[3].args[1][-1], "/sandbox/.codex/auth.json")

    def test_grok_agy_and_claude_credential_isolation(self):
        # Grok writes /sandbox/.grok/auth.json and wipes in finally.
        self.client.exec_sandbox.side_effect = [
            ExecResult(0, "", ""),
            ExecResult(0, "", ""),
            _json_result("grok ok", provider="grok"),
            ExecResult(0, "", ""),
        ]
        with patch.dict(
            os.environ, {"GROK_AUTH_JSON_TEAM_A": '{"api_key":"g"}'}, clear=False
        ):
            res = _exec_headless(
                self.client, "bob", "grok", "hi", profile="team-a", agent="bob"
            )
        self.assertEqual(res.exit_code, 0)
        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 4)
        self.assertEqual(calls[0].args[1][-1], "/sandbox/.h-mesh/git/bob.gitconfig")
        self.assertEqual(calls[1].args[1][-1], "/sandbox/.grok/auth.json")
        self.assertEqual(base64.b64decode(calls[1].kwargs["stdin"]), b'{"api_key":"g"}')
        self.assertEqual(calls[2].args[1], ["h-agent", "run", "grok", "--json", "-"])
        self.assertEqual(calls[3].args[1][-1], "/sandbox/.grok/auth.json")

        # Agy writes /sandbox/.gemini/antigravity-cli/antigravity-oauth-token and wipes.
        self.client.exec_sandbox.reset_mock()
        self.client.exec_sandbox.side_effect = [
            ExecResult(0, "", ""),
            ExecResult(0, "", ""),
            _json_result("agy ok", provider="agy"),
            ExecResult(0, "", ""),
        ]
        with patch.dict(
            os.environ, {"AGY_AUTH_JSON_DEFAULT": "oauth-tok"}, clear=False
        ):
            _exec_headless(self.client, "bob", "agy", "hi", agent="bob")
        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 4)
        self.assertEqual(
            calls[1].args[1][-1],
            "/sandbox/.gemini/antigravity-cli/antigravity-oauth-token",
        )
        self.assertEqual(
            calls[3].args[1][-1],
            "/sandbox/.gemini/antigravity-cli/antigravity-oauth-token",
        )

        # Claude injects CLAUDE_CODE_OAUTH_TOKEN in exec env only (no cred file write).
        self.client.exec_sandbox.reset_mock()
        self.client.exec_sandbox.side_effect = None
        self.client.exec_sandbox.return_value = _json_result("claude ok")
        with patch.dict(
            os.environ, {"CLAUDE_OAUTH_TOKEN_WORK": "sk-ant-oat"}, clear=False
        ):
            _exec_headless(
                self.client, "bob", "claude", "hi", profile="work", agent="bob"
            )
        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0].args[1][-1], "/sandbox/.h-mesh/git/bob.gitconfig")
        self.assertEqual(calls[1].args, ("sbx-1", ["h-agent", "run", "claude", "--json", "-"]))
        self.assertEqual(calls[1].kwargs["stdin"], b"hi")
        self.assertEqual(
            calls[1].kwargs["env"],
            {
                "AGENT_NAME": "bob",
                "GIT_CONFIG_SYSTEM": "/sandbox/.h-mesh/git/bob.gitconfig",
                "CLAUDE_CODE_OAUTH_TOKEN": "sk-ant-oat",
            },
        )

    def test_model_effort_skip_permissions_and_claude_tools_wiring(self):
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="launch"), "claude")
        self.redis.set(
            prefix(POD, TENANT, agent="bob", resource="model"), "claude-sonnet-4-5"
        )
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="effort"), "high")
        self.redis.set(
            prefix(POD, TENANT, agent="bob", resource="skip-permissions"), "0"
        )
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="claude-tools"), "")

        self.queue()
        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            calls[1].args,
            (
                "sbx-1",
                [
                    "h-agent",
                    "run",
                    "claude",
                    "--model",
                    "claude-sonnet-4-5",
                    "--effort",
                    "high",
                    "--json",
                    "-",
                ],
            ),
        )
        self.assertEqual(calls[1].kwargs["stdin"], b"[message from alice] hello")
        self.assertEqual(
            calls[1].kwargs["env"],
            {
                "AGENT_NAME": "bob",
                "GIT_CONFIG_SYSTEM": "/sandbox/.h-mesh/git/bob.gitconfig",
                "AGENT_SKIP_PERMISSIONS": "0",
                "AGENT_CLAUDE_TOOLS": "",
            },
        )

    def test_local_provider_omits_model_and_vendor_creds(self):
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="launch"), "claude")
        self.redis.set(
            prefix(POD, TENANT, agent="bob", resource="provider"), "local-gpu"
        )
        self.redis.set(
            prefix(POD, TENANT, agent="bob", resource="model"), "should-be-omitted"
        )
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="effort"), "medium")

        self.queue()
        with patch.dict(
            os.environ,
            {
                "PROVIDER_LOCAL_GPU_URL": "http://172.16.0.11:8000/",
                "PROVIDER_LOCAL_GPU_TOKEN": "local-tok",
                "PROVIDER_LOCAL_GPU_MODEL": "qwen4-35b",
                "PROVIDER_LOCAL_GPU_SMALL_MODEL": "qwen4-mini",
                "CLAUDE_OAUTH_TOKEN_DEFAULT": "vendor-secret-must-not-leak",
            },
            clear=False,
        ):
            deliver_openshell(
                self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
            )

        call = self.client.exec_sandbox.call_args
        self.assertEqual(
            call.args[1], ["h-agent", "run", "claude", "--effort", "medium", "--json", "-"]
        )
        self.assertNotIn("--model", call.args[1])
        self.assertEqual(
            call.kwargs["env"],
            {
                "AGENT_NAME": "bob",
                "GIT_CONFIG_SYSTEM": "/sandbox/.h-mesh/git/bob.gitconfig",
                "AGENT_PROVIDER_URL": "http://172.16.0.11:8000",
                "AGENT_PROVIDER_TOKEN": "local-tok",
                "AGENT_PROVIDER_MODEL": "qwen4-35b",
                "AGENT_PROVIDER_SMALL_MODEL": "qwen4-mini",
            },
        )
        self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", call.kwargs["env"])

    def test_missing_provider_url_dead_letters_pre_exec(self):
        self.redis.set(
            prefix(POD, TENANT, agent="bob", resource="provider"), "missing-gpu"
        )
        stream_id = self.queue()
        with patch.dict(os.environ, {"PROVIDER_MISSING_GPU_URL": ""}, clear=False):
            deliver_openshell(
                self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
            )
        dead = self.redis.lists[prefix(POD, TENANT, "bob", "dead")]
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], [stream_id])
        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()

    def test_provider_add_and_rm_are_live_without_a_restart(self):
        from lib import provider_config
        self.redis.set(prefix(POD, TENANT, agent="bob", resource="provider"), "late-gpu")
        with patch.dict(os.environ, {"PROVIDER_LATE_GPU_URL": "http://stale:8000"}):
            provider_config.add_provider(TENANT, "late-gpu", "http://fresh:9000/", "new-model", token="t2")
            self.queue()
            deliver_openshell(self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client)
            env = self.client.exec_sandbox.call_args.kwargs["env"]
            self.assertEqual(env["AGENT_PROVIDER_URL"], "http://fresh:9000")
            self.assertEqual(env["AGENT_PROVIDER_MODEL"], "new-model")
            self.assertEqual(env["AGENT_PROVIDER_TOKEN"], "t2")
            provider_config.remove_provider(TENANT, "late-gpu")
            self.client.exec_sandbox.reset_mock()
            stream_id = self.queue()
            deliver_openshell(self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client)
        self.client.exec_sandbox.assert_not_called()
        dead = self.redis.lists[prefix(POD, TENANT, "bob", "dead")]
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], [stream_id])

    def test_empty_text_and_invalid_context_dead_letter_pre_exec(self):
        bad_payloads = [
            {"text": "   "},
            {"text": "hi", "context": ""},
            {"text": "hi", "context": "a.b"},
            {"text": "hi", "context": "x" * 63},
            {"text": "hi", "context": 42},
        ]
        expected_ids = [self.queue("Message", payload) for payload in bad_payloads]
        for _ in bad_payloads:
            deliver_openshell(
                self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
            )
        dead = self.redis.lists[prefix(POD, TENANT, "bob", "dead")]
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], expected_ids)
        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()

    def test_invalid_or_missing_stream_id_with_context_dead_letters_pre_exec(self):
        config = {
            "cli": "claude",
            "profile": None,
            "provider": None,
            "model": None,
            "effort": None,
            "skip_permissions": None,
            "claude_tools": None,
        }
        for bad_sid in (None, "", "has.dot", "Bad_Id!"):
            envelope = {
                "stream_id": bad_sid,
                "l2": {"source": "alice", "destination": "bob"},
                "payload": {"text": "remember me", "context": "ctx-1"},
            }
            with self.assertRaises(DeadLetter):
                _deliver_text(
                    self.redis,
                    POD,
                    TENANT,
                    "bob",
                    envelope,
                    self.client,
                    "bob",
                    config,
                    is_message=True,
                )
        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()

    def test_format_h_agent_history_strips_unknown_fields_and_drops_orphans(self):
        turns = [
            {"role": "assistant", "content": "leading orphan", "ts": 1700000000},
            {"role": "user", "content": "orphan user", "ts": 1700000001},
            {"role": "user", "content": "q1", "ts": 1700000002, "extra": "drop"},
            {"role": "assistant", "content": "a1", "ts": 1700000005, "extra": "drop"},
            {"role": "user", "content": "q2"},
            {"role": "assistant", "content": "a2", "ts": float("nan")},
            {"role": "user", "content": "trailing orphan"},
        ]
        formatted = format_history_pairs(turns)
        self.assertEqual(
            formatted,
            [
                {"role": "user", "content": "q1"},
                {
                    "role": "assistant",
                    "content": "a1",
                    "completed_at": "2023-11-14T22:13:25Z",
                },
                {"role": "user", "content": "q2"},
                {"role": "assistant", "content": "a2"},
            ],
        )

    def test_usage_recorded_raw_on_completed_and_failed_capped_at_500(self):
        usage_key = prefix(POD, TENANT, agent="bob", resource="headless.usage")
        for i in range(USAGE_MAX_ENTRIES + 5):
            self.redis.lpush(usage_key, json.dumps({"seq": i}))

        self.client.exec_sandbox.return_value = _json_result(
            "ok",
            usage={"input_tokens": 11, "cached_input_tokens": 3, "output_tokens": 7},
            model="claude-sonnet-4-5",
            run_id="run-ok",
        )
        sid_ok = self.queue("Message", {"text": "first"})
        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        self.client.exec_sandbox.return_value = _json_result(
            "",
            status="failed",
            exit_code=1,
            usage={"vendor_prompt_tokens": 99},
            usage_is_incomplete=True,
            error={"code": "vendor_error", "message": "rate limit"},
            run_id="run-fail",
        )
        sid_fail = self.queue("Message", {"text": "second"})
        deliver_openshell(
            self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
        )

        entries = list(self.redis.lists[usage_key])
        self.assertEqual(len(entries), USAGE_MAX_ENTRIES)
        # Newest first (LPUSH + LTRIM 0..499), ISO-8601 UTC ts matching #56.
        newest_two = [json.loads(raw) for raw in entries[:2]]
        self.assertEqual(newest_two[0]["run_id"], "run-fail")
        self.assertEqual(newest_two[0]["stream_id"], sid_fail)
        self.assertEqual(newest_two[0]["agent"], "bob")
        self.assertEqual(newest_two[0]["status"], "failed")
        self.assertTrue(newest_two[0]["usage_is_incomplete"])
        self.assertEqual(newest_two[0]["usage"], {"vendor_prompt_tokens": 99})
        self.assertRegex(newest_two[0]["ts"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")

        self.assertEqual(newest_two[1]["run_id"], "run-ok")
        self.assertEqual(newest_two[1]["stream_id"], sid_ok)
        self.assertEqual(
            newest_two[1]["usage"],
            {"input_tokens": 11, "cached_input_tokens": 3, "output_tokens": 7},
        )
        self.assertRegex(newest_two[1]["ts"], r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")

    def test_failed_and_cancelled_outcomes_reply_without_leaking_partial_cancelled_text(
        self,
    ):
        self.redis.set(incarnation_key(POD, TENANT, "bob"), "inc-1")
        bad_results = [
            # Failed run
            _json_result(
                "",
                status="failed",
                exit_code=1,
                error={"code": "auth_failed", "message": "expired token"},
                usage={"input_tokens": 2},
            ),
            # Cancelled run carrying partial draft
            _json_result("partial secret draft", status="cancelled", exit_code=130),
            # Malformed stdout (must NOT echo raw stdout!)
            ExecResult(0, "raw non-json stdout", ""),
            # Contradictory completion carrying an error field
            _json_result(
                "claimed ok",
                status="completed",
                exit_code=0,
                error={"code": "contradiction", "message": "failed"},
                usage={"input_tokens": 3},
            ),
            # Missing required typed fields (run_id / duration_ms)
            ExecResult(0, json.dumps({"status": "completed", "response": "ok"}), ""),
            # Mismatched provider
            _json_result("wrong vendor", provider="codex", exit_code=0),
            # Non-zero exit even if stdout claims completed
            _json_result("nonzero completed", status="completed", exit_code=1),
        ]
        sids = []
        for idx, res in enumerate(bad_results):
            self.client.exec_sandbox.return_value = res
            sid = self.queue("Message", {"text": f"try {idx}"})
            sids.append(sid)
            deliver_openshell(
                self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
            )
            self.assertFalse(
                was_delivered(
                    self.redis,
                    pod=POD,
                    tenant=TENANT,
                    agent="bob",
                    stream_id=sid,
                    source="alice",
                )
            )

        # Only core.channels dead-letter failure notices reach egress — never
        # model output, partial cancelled drafts, or raw malformed stdout.
        egress = []
        while True:
            raw = self.redis.lpop(prefix(POD, TENANT, "bob", "egress"))
            if raw is None:
                break
            egress.append(parse(raw))
        self.assertEqual(len(egress), len(bad_results))
        for notice in egress:
            text = notice["payload"]["text"]
            self.assertTrue(text.startswith("Delivery to bob failed"), text)
            for forbidden in (
                "partial secret draft",
                "raw non-json stdout",
                "claimed ok",
                "wrong vendor",
                "nonzero completed",
            ):
                self.assertNotIn(forbidden, text)
        dead = self.redis.lists[prefix(POD, TENANT, "bob", "dead")]
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], sids)
        # Raw usage from failed + contradictory runs is still preserved.
        usage_rows = [
            json.loads(raw)
            for raw in self.redis.lrange(
                prefix(POD, TENANT, agent="bob", resource="headless.usage"), 0, -1
            )
        ]
        self.assertEqual(len(usage_rows), 2)
        self.assertEqual(usage_rows[0]["usage"], {"input_tokens": 3})
        self.assertEqual(usage_rows[1]["usage"], {"input_tokens": 2})

    @patch("modules.openshell.port.deliver_openshell")
    @patch("modules.openshell.port.delivery_lock")
    @patch("modules.openshell.port.redis.Redis.from_url")
    def test_main_contract(self, from_url, lock, deliver):
        from modules.openshell.port import main

        from_url.return_value = self.redis
        lock.return_value.__enter__.return_value = True
        with patch.dict(
            os.environ,
            {"POD": POD, "TENANT": TENANT, "REDIS_URL": "redis://example"},
        ):
            main(["bob"])
        from_url.assert_called_once_with("redis://example")
        lock.assert_called_once_with(self.redis, pod=POD, tenant=TENANT, agent="bob")
        deliver.assert_called_once_with(self.redis, pod=POD, tenant=TENANT, agent="bob")

    def test_git_identity_seed_failure_omits_override_and_recovers(self):
        # Turn 1: seed fails with nonzero exit -> GIT_CONFIG_SYSTEM omitted so /etc/gitconfig is not masked.
        self.client.exec_sandbox.side_effect = [
            ExecResult(1, "", "read-only filesystem"),
            _json_result("turn1 ok"),
            # Turn 2: seed raises OpenShellUnavailable -> GIT_CONFIG_SYSTEM omitted.
            OpenShellUnavailable("transient seed rpc error"),
            _json_result("turn2 ok"),
            # Turn 3: seed succeeds -> GIT_CONFIG_SYSTEM restored.
            ExecResult(0, "", ""),
            _json_result("turn3 ok"),
        ]
        for msg in ("one", "two", "three"):
            self.queue("Message", {"text": msg})
            deliver_openshell(
                self.redis, pod=POD, tenant=TENANT, agent="bob", client=self.client
            )

        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 6)
        self.assertNotIn("GIT_CONFIG_SYSTEM", calls[1].kwargs["env"])
        self.assertNotIn("GIT_CONFIG_SYSTEM", calls[3].kwargs["env"])
        self.assertEqual(
            calls[5].kwargs["env"]["GIT_CONFIG_SYSTEM"],
            "/sandbox/.h-mesh/git/bob.gitconfig",
        )


class OpenShellChatMemoryTests(unittest.TestCase):
    def setUp(self):
        redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
        self.r = redis.Redis.from_url(redis_url)
        try:
            self.r.ping()
        except Exception:
            self.skipTest("Redis server not available at REDIS_URL")
        self.tenant = f"os-mem-{uuid4().hex[:12]}"
        self.r.hset(prefix(POD, self.tenant, resource="registry"), "alice", "tmux")
        self.r.hset(prefix(POD, self.tenant, resource="registry"), "bob", "openshell")
        self.r.set(incarnation_key(POD, self.tenant, "bob"), "inc-mem")
        self.client = MagicMock()
        self.client.get_sandbox.return_value = SimpleNamespace(id="sbx-mem")
        self.addCleanup(self._cleanup_redis)

    def _cleanup_redis(self):
        keys = self.r.keys(prefix(POD, self.tenant) + ":*")
        if keys:
            self.r.delete(*keys)

    def _queue(self, kind="Message", payload=None):
        stream_id = send(
            self.r,
            pod=POD,
            tenant=self.tenant,
            source="alice",
            destination="bob",
            kind=kind,
            payload=payload if payload is not None else {"text": "hello"},
        )
        raw = self.r.lpop(prefix(POD, self.tenant, "alice", "egress"))
        self.r.rpush(prefix(POD, self.tenant, "bob", "ingress"), raw)
        return stream_id

    def test_context_round_trip_pipes_json_history_and_commits_completed_turns(self):
        for ctx in ("42", "c" * 62):
            self.client.exec_sandbox.reset_mock()
            self.client.exec_sandbox.side_effect = [
                ExecResult(0, "", ""),
                _json_result("first answer"),
                ExecResult(0, "", ""),
                _json_result("second answer"),
            ]
            self._queue("Message", {"text": "turn one", "context": ctx})
            deliver_openshell(
                self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )
            self._queue("Message", {"text": "turn two", "context": ctx})
            deliver_openshell(
                self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )

            _, first_call, _, second_call = self.client.exec_sandbox.call_args_list
            self.assertEqual(
                first_call.args[1],
                ["h-agent", "run", "claude", "--input-format", "json", "--json", "-"],
            )
            first_req = json.loads(first_call.kwargs["stdin"].decode("utf-8"))
            self.assertEqual(
                first_req,
                {"prompt": "[message from alice] turn one", "history": []},
            )

            second_req = json.loads(second_call.kwargs["stdin"].decode("utf-8"))
            self.assertEqual(second_req["prompt"], "[message from alice] turn two")
            self.assertEqual(len(second_req["history"]), 2)
            # Stored history carries raw text (sender prefix stays in current prompt only,
            # matching modules/headless/port.py).
            self.assertEqual(
                second_req["history"][0],
                {"role": "user", "content": "turn one"},
            )
            self.assertEqual(second_req["history"][1]["role"], "assistant")
            self.assertEqual(second_req["history"][1]["content"], "first answer")
            self.assertRegex(
                second_req["history"][1]["completed_at"],
                r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$",
            )
            self.assertNotIn("ts", second_req["history"][1])

            memory = ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)
            turns = memory.read_turns(ctx)
            self.assertEqual(len(turns), 4)
            self.assertEqual(turns[0]["content"], "turn one")
            self.assertEqual(turns[1]["content"], "first answer")
            self.assertEqual(turns[2]["content"], "turn two")
            self.assertEqual(turns[3]["content"], "second answer")

    def test_message_without_context_uses_plain_stdin_and_touches_no_memory(self):
        self.client.exec_sandbox.return_value = _json_result("plain reply")
        self._queue("Message", {"text": "stateless"})
        deliver_openshell(
            self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        call = self.client.exec_sandbox.call_args
        self.assertEqual(call.args[1], ["h-agent", "run", "claude", "--json", "-"])
        self.assertEqual(call.kwargs["stdin"], b"[message from alice] stateless")
        memory = ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)
        self.assertEqual(memory.list_chat_ids(), [])

    def test_failed_and_cancelled_runs_do_not_commit_to_chat_memory(self):
        self.client.exec_sandbox.side_effect = [
            ExecResult(0, "", ""),
            _json_result(
                "bad",
                status="failed",
                exit_code=1,
                usage={"input_tokens": 5},
                error={"code": "err", "message": "fail"},
            ),
            ExecResult(0, "", ""),
            _json_result("partial", status="cancelled", exit_code=130),
            ExecResult(0, "", ""),
            ExecResult(0, "not valid json", ""),
            ExecResult(0, "", ""),
            _json_result(
                "contradictory",
                status="completed",
                exit_code=0,
                error={"code": "err", "message": "contradiction"},
                usage={"input_tokens": 8},
            ),
        ]
        for text in ("one", "two", "three", "four"):
            self._queue("Message", {"text": text, "context": "ctx-fail"})
            deliver_openshell(
                self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )

        memory = ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)
        self.assertEqual(memory.read_turns("ctx-fail"), [])
        self.assertEqual(memory.list_chat_ids(), [])
        egress = []
        while True:
            raw = self.r.lpop(prefix(POD, self.tenant, "bob", "egress"))
            if raw is None:
                break
            egress.append(parse(raw))
        self.assertEqual(len(egress), 4)
        for notice in egress:
            text = notice["payload"]["text"]
            self.assertTrue(text.startswith("Delivery to bob failed"), text)
            for forbidden in ("partial", "not valid json", "contradictory"):
                self.assertNotIn(forbidden, text)
        usage_entries = [
            json.loads(raw)
            for raw in self.r.lrange(
                prefix(POD, self.tenant, agent="bob", resource="headless.usage"), 0, -1
            )
        ]
        self.assertEqual(len(usage_entries), 2)
        self.assertEqual(usage_entries[0]["usage"], {"input_tokens": 8})
        self.assertEqual(usage_entries[1]["usage"], {"input_tokens": 5})

    def test_list_contexts_returns_live_chat_memory_contexts(self):
        memory = ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)
        memory.commit_exchange(
            "alpha", "hi", "hello", stream_id="s1", ttl_seconds=86400
        )
        memory.commit_exchange(
            "42", "num", "ok", stream_id="s2", ttl_seconds=86400
        )

        stream_id = self._queue("ListContexts", {})
        deliver_openshell(
            self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        self.assertTrue(
            was_delivered(
                self.r,
                pod=POD,
                tenant=self.tenant,
                agent="bob",
                stream_id=stream_id,
                source="alice",
            )
        )
        raw = self.r.lpop(prefix(POD, self.tenant, "bob", "egress"))
        reply = parse(raw)
        self.assertEqual(reply["correlation_id"], stream_id)
        self.assertEqual(reply["in_reply_to"], stream_id)
        self.assertEqual(sorted(reply["payload"]["contexts"]), ["42", "alpha"])
        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()


if __name__ == "__main__":
    unittest.main()
