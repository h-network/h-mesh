import base64
import json
import os
import tempfile
import sys
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import redis
from openshell import ExecChunk, ExecResult

H_APP = Path(__file__).resolve().parents[2] / "h-app"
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
from lib.run_control import cancel_key
from modules.openshell.client import OpenShellUnavailable
from modules.openshell.naming import sandbox_name, short_name, workspace_name
from modules.openshell import port as port_module
from modules.openshell.port import (
    QUEUE_MAX_BYTES,
    STDERR_KEEP_BYTES,
    SUPPORTED_CLIS,
    USAGE_MAX_ENTRIES,
    QUEUE_MAX_ITEMS,
    _BoundedItems,
    _consume_stream,
    _UnresolvedRun,
    _deliver_text,
    _exec_headless,
    build_h_agent_run_command,
    deliver_openshell,
)

POD = "testpod"
TENANT = "testtenant"


_OMIT = object()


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
    deltas: tuple[str, ...] = (),
    terminal_type: str | None = None,
    declared_status: object = ...,
) -> ExecResult:
    """What `h-agent run --stream` prints: run.started, deltas, one terminal event.

    `terminal_type` / `declared_status` build contradictory terminals: the declared
    status defaults to `status`, is omitted when it is `_OMIT` and is null when None.
    """
    lines = [{"run_id": run_id, "provider": provider, "sequence": 1, "type": "run.started"}]
    for text in deltas:
        lines.append({
            "run_id": run_id, "provider": provider, "sequence": len(lines) + 1,
            "type": "assistant.delta", "text": text,
        })
    terminal: dict[str, object] = {
        "run_id": run_id,
        "provider": provider,
        "sequence": len(lines) + 1,
        "type": terminal_type or f"run.{status}",
        "duration_ms": duration_ms,
        "response": response,
    }
    if declared_status is ...:
        terminal["status"] = status
    elif declared_status is not _OMIT:
        terminal["status"] = declared_status
    if usage is not None:
        terminal["usage"] = usage
    if usage_is_incomplete is not None:
        terminal["usage_is_incomplete"] = usage_is_incomplete
    if error is not None:
        terminal["error"] = error
    if model is not None:
        terminal["model"] = model
    lines.append(terminal)
    stdout = "".join(json.dumps(line) + "\n" for line in lines)
    return ExecResult(exit_code, stdout, stderr)


class OfficeContextRoutingTests(unittest.TestCase):
    """The OpenShell port's choice of context, prompt tag and reply, with no Redis and no sandbox."""

    SID = "d" * 32

    def deliver_text(self, payload, *, source="alice", stream_id=SID, is_message=True):
        captured = {}
        envelope = {"l2": {"source": source}, "payload": payload, "stream_id": stream_id, "correlation_id": "c" * 32}
        result = SimpleNamespace(ok=True, status="completed", response="done")

        def run_turn(*args, **kwargs):
            captured["stdin"], captured["kwargs"] = args[8], kwargs
            return result

        with patch.object(port_module, "_run_turn", side_effect=run_turn), \
                patch.object(port_module, "_finish_delivery", side_effect=lambda *a, **kw: captured.update(finish=kw)), \
                patch.object(port_module, "ChatMemory", return_value=MagicMock(read_turns=MagicMock(return_value=[]))), \
                patch.object(port_module, "recall_for_turn", return_value=(None, "")), \
                patch.object(port_module, "build_json_stdin", side_effect=lambda prompt, history: json.dumps({"prompt": prompt, "history": history})), \
                patch.object(port_module, "log_record"):
            port_module._deliver_text(
                MagicMock(), "pod", "tenant", "bob", envelope, MagicMock(), "sbx", {"cli": "claude"}, is_message=is_message,
            )
        return captured

    def test_a_message_that_names_no_context_runs_in_the_office_context_with_the_minimal_tag(self):
        turn = self.deliver_text({"text": "hi"})
        self.assertEqual(turn["kwargs"]["context"], "office")
        self.assertEqual(turn["kwargs"]["input_format"], "json")
        self.assertEqual(json.loads(turn["stdin"])["prompt"], "[from alice] hi")
        self.assertEqual(turn["finish"]["context"], "office")

    def test_an_explicit_context_is_never_replaced(self):
        for context in ("ctx-a", "42"):
            self.assertEqual(self.deliver_text({"text": "hi", "context": context})["kwargs"]["context"], context)

    def test_without_a_usable_stream_id_a_contextless_message_stays_plain_text(self):
        for bad in (None, "", "a.b", "UPPER", 5):
            turn = self.deliver_text({"text": "hi"}, stream_id=bad)
            self.assertIsNone(turn["kwargs"]["context"], bad)
            self.assertEqual(turn["stdin"], "[from alice] hi")

    def test_a_command_is_never_given_a_context_or_a_tag(self):
        turn = self.deliver_text({"text": "git status"}, is_message=False)
        self.assertEqual((turn["kwargs"]["context"], turn["stdin"]), (None, "git status"))

    def test_the_reply_goes_to_the_sender_but_never_to_the_watchdog(self):
        envelope = {"stream_id": self.SID, "l2": {"source": "alice"}}
        with patch.object(port_module, "record_delivered"), patch.object(port_module, "send") as send:
            port_module._reply(MagicMock(), "pod", "tenant", "bob", "alice", envelope, "answer")
            send.assert_called_once()
            self.assertEqual((send.call_args.kwargs["destination"], send.call_args.kwargs["in_reply_to"]), ("alice", self.SID))
        with patch.object(port_module, "record_delivered"), patch.object(port_module, "send") as send, \
                patch.object(port_module, "log_record") as log:
            port_module._reply(MagicMock(), "pod", "tenant", "bob", "watchdog", envelope, "answer")
            send.assert_not_called()
            self.assertIn("watchdog_alert_handled", [c.args[1] for c in log.call_args_list])


class _FakeStream:
    """An ExecStream double: replays an ExecResult's stdout as chunks, then the result."""

    def __init__(self, result: ExecResult, *, before_result=None):
        self.result = result
        self.before_result = before_result
        self.cancelled = threading.Event()

    def __iter__(self):
        for line in self.result.stdout.splitlines(keepends=True):
            yield ExecChunk(stream="stdout", data=line.encode())
        if self.result.stderr:
            yield ExecChunk(stream="stderr", data=self.result.stderr.encode())
        if self.before_result is not None:
            self.before_result(self)
        yield self.result

    def cancel(self):
        self.cancelled.set()


def _wire_stream(client) -> None:
    """Route `exec_sandbox_stream` through `exec_sandbox`'s mock so one ordered call list
    (git seed, credential write, run, wipe) and one side_effect script drive both."""
    client.streams = []

    def stream(sandbox_id, command, **kwargs):
        result = client.exec_sandbox(sandbox_id, command, **kwargs)
        fake = _FakeStream(result)
        client.streams.append(fake)
        return fake

    client.exec_sandbox_stream.side_effect = stream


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
        self.redis = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
        try:
            self.redis.ping()
        except Exception:
            self.skipTest("real Redis server not available at REDIS_URL")
        self.tenant = f"os-port-{uuid4().hex[:12]}"
        self.addCleanup(self._cleanup_redis)
        registry = prefix(POD, self.tenant, resource="registry")
        self.redis.hset(registry, "alice", "tmux")
        self.redis.hset(registry, "bob", "openshell")
        self.client = MagicMock()
        self.client.get_sandbox.return_value = SimpleNamespace(id="sbx-1")
        self.client.exec_sandbox.return_value = _json_result("reply")
        _wire_stream(self.client)

    def _cleanup_redis(self):
        keys = self.redis.keys(prefix(POD, self.tenant) + ":*")
        if keys:
            self.redis.delete(*keys)
        self.redis.close()

    def queue(self, kind="Message", payload=None):
        stream_id = send(
            self.redis,
            pod=POD,
            tenant=self.tenant,
            source="alice",
            destination="bob",
            kind=kind,
            payload=payload if payload is not None else {"text": "hello"},
        )
        raw = self.redis.lpop(prefix(POD, self.tenant, "alice", "egress"))
        self.redis.rpush(prefix(POD, self.tenant, "bob", "ingress"), raw)
        return stream_id

    def test_headless_commands_and_names(self):
        for cli in sorted(SUPPORTED_CLIS):
            cmd = build_h_agent_run_command(cli)
            self.assertEqual(cmd, ["h-agent", "run", cli, "--stream", "-"])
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
                "--stream",
                "-",
            ],
        )
        self.assertEqual(
            build_h_agent_run_command("claude", stream=False),
            ["h-agent", "run", "claude", "--json", "-"],
        )
        with self.assertRaises(ValueError):
            build_h_agent_run_command("unknown-cli")
        self.assertEqual(short_name("short"), "short")
        self.assertLessEqual(len(sandbox_name("a" * 63)), 19)
        self.assertEqual(workspace_name("pod", "tenant"), "pod-tenant")

    def test_message_executes_and_replies(self):
        stream_id = self.queue()
        flow = parse(self.redis.lindex(prefix(POD, self.tenant, "bob", "ingress"), 0))["correlation_id"]
        deliver_openshell(
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            calls[0].args[1][-2:],
            ["/sandbox/.h-mesh/git", "/sandbox/.h-mesh/git/bob.gitconfig"],
        )
        self.assertEqual(
            calls[1].args,
            ("sbx-1", ["h-agent", "run", "claude", "--input-format", "json", "--stream", "-"]),
        )
        self.assertEqual(
            json.loads(calls[1].kwargs["stdin"]), {"prompt": "[from alice] hello", "history": []}
        )
        self.assertEqual(
            calls[1].kwargs["env"],
            {
                "AGENT_NAME": "bob",
                "GIT_CONFIG_SYSTEM": "/sandbox/.h-mesh/git/bob.gitconfig",
            },
        )
        raw = self.redis.lpop(prefix(POD, self.tenant, "bob", "egress"))
        reply = parse(raw)
        self.assertEqual(reply["payload"], {"text": "reply"})
        # The reply continues the delivered flow, so it keeps that flow's correlation_id (here the
        # delivered envelope's own, which differs from its stream_id) rather than restarting at stream_id.
        self.assertEqual(reply["correlation_id"], flow)
        # Openshell replies are generated mechanically in the same call that
        # received the envelope, so correlation is automatic and exact --
        # no --reply-to, no agent cooperation, unlike tmux.
        self.assertEqual(reply["in_reply_to"], stream_id)

    def test_reply_correlation_records_delivery_for_validation(self):
        self.redis.set(incarnation_key(POD, self.tenant, "bob"), "test-incarnation")
        stream_id = self.queue()
        self.assertFalse(
            was_delivered(
                self.redis,
                pod=POD,
                tenant=self.tenant,
                agent="bob",
                stream_id=stream_id,
                source="alice",
            )
        )
        deliver_openshell(
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )
        self.assertTrue(
            was_delivered(
                self.redis,
                pod=POD,
                tenant=self.tenant,
                agent="bob",
                stream_id=stream_id,
                source="alice",
            )
        )
        self.assertFalse(
            was_delivered(
                self.redis,
                pod=POD,
                tenant=self.tenant,
                agent="bob",
                stream_id=stream_id,
                source="mallory",
            )
        )

    def test_command_has_no_message_prefix(self):
        self.queue("Command", {"text": "git status"})
        deliver_openshell(
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )
        self.assertEqual(
            self.client.exec_sandbox.call_args.kwargs["stdin"], b"git status"
        )

    def test_remote_outcome_failure_is_unresolved_not_dead(self):
        stream_id = self.queue("Command", {"text": "may have executed"})
        self.client.exec_sandbox.side_effect = OpenShellUnavailable("response lost")

        deliver_openshell(
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        unresolved = self.redis.lrange(prefix(POD, self.tenant, resource="unresolved"), 0, -1)
        self.assertEqual(
            [parse(json.loads(record)["envelope"])["stream_id"] for record in unresolved],
            [stream_id],
        )
        self.assertEqual(self.redis.lrange(prefix(POD, self.tenant, "bob", "dead"), 0, -1), [])

    def test_sandbox_lookup_failure_is_proven_dead_before_submission(self):
        stream_id = self.queue("Command", {"text": "never submitted"})
        self.client.get_sandbox.side_effect = OpenShellUnavailable("lookup failed")

        deliver_openshell(
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        dead = self.redis.lrange(prefix(POD, self.tenant, "bob", "dead"), 0, -1)
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], [stream_id])
        self.assertEqual(
            self.redis.lrange(prefix(POD, self.tenant, resource="unresolved"), 0, -1), []
        )
        self.client.exec_sandbox.assert_not_called()

    def test_unsupported_cli_is_proven_dead_before_submission(self):
        stream_id = self.queue("Command", {"text": "never submitted"})
        self.redis.set(
            prefix(POD, self.tenant, agent="bob", resource="launch"), "unsupported"
        )

        deliver_openshell(
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        dead = self.redis.lrange(prefix(POD, self.tenant, "bob", "dead"), 0, -1)
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], [stream_id])
        self.assertEqual(
            self.redis.lrange(prefix(POD, self.tenant, resource="unresolved"), 0, -1), []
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
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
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
        raw = self.redis.lpop(prefix(POD, self.tenant, "bob", "egress"))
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
        self.assertEqual(calls[2].args[1], ["h-agent", "run", "codex", "--stream", "-"])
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
        self.assertTrue(res.ok)
        self.assertEqual(res.response, "grok ok")
        calls = self.client.exec_sandbox.call_args_list
        self.assertEqual(len(calls), 4)
        self.assertEqual(calls[0].args[1][-1], "/sandbox/.h-mesh/git/bob.gitconfig")
        self.assertEqual(calls[1].args[1][-1], "/sandbox/.grok/auth.json")
        self.assertEqual(base64.b64decode(calls[1].kwargs["stdin"]), b'{"api_key":"g"}')
        self.assertEqual(calls[2].args[1], ["h-agent", "run", "grok", "--stream", "-"])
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
        self.assertEqual(calls[1].args, ("sbx-1", ["h-agent", "run", "claude", "--stream", "-"]))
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
        self.redis.set(prefix(POD, self.tenant, agent="bob", resource="launch"), "claude")
        self.redis.set(
            prefix(POD, self.tenant, agent="bob", resource="model"), "claude-sonnet-4-5"
        )
        self.redis.set(prefix(POD, self.tenant, agent="bob", resource="effort"), "high")
        self.redis.set(
            prefix(POD, self.tenant, agent="bob", resource="skip-permissions"), "0"
        )
        self.redis.set(prefix(POD, self.tenant, agent="bob", resource="claude-tools"), "")

        self.queue()
        deliver_openshell(
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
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
                    "--input-format",
                    "json",
                    "--model",
                    "claude-sonnet-4-5",
                    "--effort",
                    "high",
                    "--stream",
                    "-",
                ],
            ),
        )
        self.assertEqual(
            json.loads(calls[1].kwargs["stdin"]), {"prompt": "[from alice] hello", "history": []}
        )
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
        self.redis.set(prefix(POD, self.tenant, agent="bob", resource="launch"), "claude")
        self.redis.set(
            prefix(POD, self.tenant, agent="bob", resource="provider"), "local-gpu"
        )
        self.redis.set(
            prefix(POD, self.tenant, agent="bob", resource="model"), "should-be-omitted"
        )
        self.redis.set(prefix(POD, self.tenant, agent="bob", resource="effort"), "medium")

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
                self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )

        call = self.client.exec_sandbox.call_args
        self.assertEqual(
            call.args[1],
            ["h-agent", "run", "claude", "--input-format", "json", "--effort", "medium", "--stream", "-"],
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
                "CLAUDE_CONFIG_DIR": "/sandbox/.claude",
            },
        )
        self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", call.kwargs["env"])

    def test_missing_provider_url_dead_letters_pre_exec(self):
        self.redis.set(
            prefix(POD, self.tenant, agent="bob", resource="provider"), "missing-gpu"
        )
        stream_id = self.queue()
        with patch.dict(os.environ, {"PROVIDER_MISSING_GPU_URL": ""}, clear=False):
            deliver_openshell(
                self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )
        dead = self.redis.lrange(prefix(POD, self.tenant, "bob", "dead"), 0, -1)
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], [stream_id])
        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()

    def test_provider_add_and_rm_are_live_without_a_restart(self):
        from lib import provider_config
        self.redis.set(prefix(POD, self.tenant, agent="bob", resource="provider"), "late-gpu")
        with patch.dict(os.environ, {"PROVIDER_LATE_GPU_URL": "http://stale:8000"}):
            provider_config.add_provider(self.tenant, "late-gpu", "http://fresh:9000/", "new-model", token="t2")
            self.queue()
            deliver_openshell(self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client)
            env = self.client.exec_sandbox.call_args.kwargs["env"]
            self.assertEqual(env["AGENT_PROVIDER_URL"], "http://fresh:9000")
            self.assertEqual(env["AGENT_PROVIDER_MODEL"], "new-model")
            self.assertEqual(env["AGENT_PROVIDER_TOKEN"], "t2")
            provider_config.remove_provider(self.tenant, "late-gpu")
            self.client.exec_sandbox.reset_mock()
            stream_id = self.queue()
            deliver_openshell(self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client)
        self.client.exec_sandbox.assert_not_called()
        dead = self.redis.lrange(prefix(POD, self.tenant, "bob", "dead"), 0, -1)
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
                self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )
        dead = self.redis.lrange(prefix(POD, self.tenant, "bob", "dead"), 0, -1)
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
                    self.tenant,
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
        usage_key = prefix(POD, self.tenant, agent="bob", resource="headless.usage")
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
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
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
            self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        entries = self.redis.lrange(usage_key, 0, -1)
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
        self.redis.set(incarnation_key(POD, self.tenant, "bob"), "inc-1")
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
                self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )
            self.assertFalse(
                was_delivered(
                    self.redis,
                    pod=POD,
                    tenant=self.tenant,
                    agent="bob",
                    stream_id=sid,
                    source="alice",
                )
            )

        # Only core.channels dead-letter failure notices reach egress — never
        # model output, partial cancelled drafts, or raw malformed stdout.
        egress = []
        while True:
            raw = self.redis.lpop(prefix(POD, self.tenant, "bob", "egress"))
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
        dead = self.redis.lrange(prefix(POD, self.tenant, "bob", "dead"), 0, -1)
        self.assertEqual([parse(raw)["stream_id"] for raw in dead], sids)
        # Raw usage from failed + contradictory runs is still preserved.
        usage_rows = [
            json.loads(raw)
            for raw in self.redis.lrange(
                prefix(POD, self.tenant, agent="bob", resource="headless.usage"), 0, -1
            )
        ]
        self.assertEqual(len(usage_rows), 2)
        self.assertEqual(usage_rows[0]["usage"], {"input_tokens": 3})
        self.assertEqual(usage_rows[1]["usage"], {"input_tokens": 2})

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
                self.redis, pod=POD, tenant=self.tenant, agent="bob", client=self.client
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
        _wire_stream(self.client)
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
                ["h-agent", "run", "claude", "--input-format", "json", "--stream", "-"],
            )
            first_req = json.loads(first_call.kwargs["stdin"].decode("utf-8"))
            self.assertEqual(
                first_req,
                {"prompt": "[from alice] turn one", "history": []},
            )

            second_req = json.loads(second_call.kwargs["stdin"].decode("utf-8"))
            self.assertEqual(second_req["prompt"], "[from alice] turn two")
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

    def test_message_without_context_runs_in_the_office_context(self):
        self.client.exec_sandbox.return_value = _json_result("plain reply")
        self._queue("Message", {"text": "stateless"})
        deliver_openshell(
            self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        call = self.client.exec_sandbox.call_args
        self.assertEqual(
            call.args[1], ["h-agent", "run", "claude", "--input-format", "json", "--stream", "-"]
        )
        self.assertEqual(
            json.loads(call.kwargs["stdin"]), {"prompt": "[from alice] stateless", "history": []}
        )
        memory = ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)
        self.assertEqual(memory.list_chat_ids(), ["office"])
        self.assertEqual(
            [t["content"] for t in memory.read_turns("office")], ["stateless", "plain reply"]
        )

    def test_office_context_rolls_and_stays_apart_from_an_explicit_context(self):
        self.client.exec_sandbox.side_effect = [
            ExecResult(0, "", ""), _json_result("r1"),
            ExecResult(0, "", ""), _json_result("r2"),
            ExecResult(0, "", ""), _json_result("r3"),
        ]
        for text, context in (("one", None), ("mine", "ctx-a"), ("two", None)):
            payload = {"text": text} if context is None else {"text": text, "context": context}
            self._queue("Message", payload)
            deliver_openshell(
                self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
            )

        runs = [c for c in self.client.exec_sandbox.call_args_list if c.args[1][:2] == ["h-agent", "run"]]
        self.assertEqual(len(runs), 3)
        self.assertEqual(json.loads(runs[1].kwargs["stdin"]), {"prompt": "[from alice] mine", "history": []})
        history = json.loads(runs[2].kwargs["stdin"])["history"]
        self.assertEqual([m["content"] for m in history], ["one", "r1"])
        memory = ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)
        self.assertEqual(memory.list_chat_ids(), ["ctx-a", "office"])

    def test_a_watchdog_alert_runs_a_turn_and_is_never_answered(self):
        from core.envelope import build, encode

        self.client.exec_sandbox.return_value = _json_result("handled")
        envelope = build("Message", "watchdog", "bob", {"text": "[alert from watchdog] look"}, pod=POD, tenant=self.tenant)
        self.r.rpush(prefix(POD, self.tenant, "bob", "ingress"), encode(envelope))
        deliver_openshell(
            self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client
        )

        call = self.client.exec_sandbox.call_args
        self.assertEqual(
            json.loads(call.kwargs["stdin"])["prompt"], "[from watchdog] [alert from watchdog] look"
        )
        self.assertEqual(self.r.llen(prefix(POD, self.tenant, "bob", "egress")), 0)
        self.assertEqual(self.r.llen(prefix(POD, self.tenant, "bob", "dead")), 0)
        memory = ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)
        self.assertEqual([t["content"] for t in memory.read_turns("office")], ["[alert from watchdog] look", "handled"])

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


def _line(**fields) -> bytes:
    return (json.dumps({"run_id": "run-1", "provider": "claude", **fields}) + "\n").encode()


class _ScriptedStream:
    """A stream double that yields `items` (callables are invoked lazily) and records cancel()."""

    def __init__(self, items):
        self.items = items
        self.cancelled = threading.Event()

    def __iter__(self):
        for item in self.items:
            yield item() if callable(item) else item

    def cancel(self):
        self.cancelled.set()


class OpenShellConsumeStreamTests(unittest.TestCase):
    """`_consume_stream` in isolation (no Redis): bounded memory, backpressure, no stranded reader."""

    def reader_threads(self):
        return [t for t in threading.enumerate() if t.name == "openshell-exec-reader" and t.is_alive()]

    def assert_no_reader_left(self):
        deadline = time.monotonic() + 3
        while self.reader_threads() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(self.reader_threads(), [])

    def test_stderr_is_drained_but_only_a_bounded_part_is_kept(self):
        chunk = ExecChunk(stream="stderr", data=b"e" * 65536)
        drained = []
        items = [ExecChunk(stream="stdout", data=_line(sequence=1, type="run.started"))]
        items += [lambda: drained.append(1) or chunk for _ in range(200)]  # 12.5 MiB of stderr
        items.append(ExecResult(1, "", ""))
        result = _consume_stream(_ScriptedStream(items), "claude", None, None)
        self.assertEqual(len(drained), 200)  # every chunk was consumed
        self.assertEqual(result.error["code"], "incomplete_stream")
        self.assertEqual(len(result.stderr), STDERR_KEEP_BYTES)

    def test_stderr_from_the_final_result_is_bounded_too(self):
        items = [ExecResult(1, "", "x" * (10 * STDERR_KEEP_BYTES))]
        result = _consume_stream(_ScriptedStream(items), "claude", None, None)
        self.assertEqual(len(result.stderr), STDERR_KEEP_BYTES)

    def test_a_slow_consumer_stalls_the_reader_at_the_byte_bound(self):
        produced = []
        chunk = ExecChunk(stream="stderr", data=b"e" * 65536)
        total = 400  # 25 MiB if nothing pushed back
        items = [ExecChunk(stream="stdout", data=_line(sequence=1, type="run.started"))]
        items += [lambda: produced.append(1) or chunk for _ in range(total)]
        items.append(ExecChunk(stream="stdout", data=_line(
            sequence=2, type="run.completed", status="completed", response="ok", duration_ms=1)))
        items.append(ExecResult(0, "", ""))
        seen_at_release = []
        release = threading.Event()

        def slow(event):  # the consumer is stuck in its first event handler
            release.wait(10)

        def let_go():
            seen_at_release.append(len(produced))
            release.set()

        timer = threading.Timer(0.6, let_go)
        timer.start()
        result = _consume_stream(_ScriptedStream(items), "claude", slow, None)
        timer.join()

        self.assertTrue(result.ok)
        self.assertEqual(len(produced), total)  # nothing was lost once the consumer caught up
        # While stuck the reader got at most the buffer's worth (plus the item in flight) ahead.
        self.assertLessEqual(seen_at_release[0], QUEUE_MAX_BYTES // 65536 + 2)
        self.assertGreaterEqual(seen_at_release[0], 1)

    def test_empty_chunk_bursts_are_dropped_before_the_buffer(self):
        empty = [ExecChunk(stream="stderr", data=b""), ExecChunk(stream="stdout", data=b"")]
        items = empty * 50000  # 100k zero-byte events: no byte bound would ever see them
        items.append(ExecChunk(stream="stdout", data=_line(
            sequence=1, type="run.completed", status="completed", response="ok", duration_ms=1)))
        items.append(ExecResult(0, "", ""))
        puts = []
        real_put = _BoundedItems.put

        def counting(self_, kind, value=None):
            puts.append(kind)
            return real_put(self_, kind, value)

        with patch.object(_BoundedItems, "put", counting):
            result = _consume_stream(_ScriptedStream(items), "claude", None, None)
        self.assertTrue(result.ok)
        self.assertEqual(result.stderr, "")
        self.assertEqual(puts, ["item", "item", "end"])  # the terminal line, the exit result, the end

    def test_the_buffer_bounds_the_item_count_as_well_as_the_bytes(self):
        buffer = _BoundedItems(QUEUE_MAX_BYTES, max_items=4)
        landed = []

        def producer():
            for number in range(10):
                if not buffer.put("item", None):  # zero-byte items: only the item bound can stop these
                    return
                landed.append(number)

        thread = threading.Thread(target=producer, daemon=True)
        thread.start()
        time.sleep(0.4)
        self.assertEqual(len(landed), 4)  # the 5th put is blocked
        for expected in range(10):
            buffer.get(2)
            deadline = time.monotonic() + 2
            while len(landed) < min(10, expected + 5) and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertLessEqual(len(landed) - (expected + 1), 4)
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(QUEUE_MAX_ITEMS, 1024)

    def test_closing_the_buffer_releases_a_producer_blocked_on_the_item_bound(self):
        buffer = _BoundedItems(QUEUE_MAX_BYTES, max_items=2)
        outcomes = []
        thread = threading.Thread(
            target=lambda: outcomes.extend(buffer.put("item", None) for _ in range(5)), daemon=True
        )
        thread.start()
        time.sleep(0.3)
        buffer.close()
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(outcomes[:2], [True, True])
        self.assertFalse(any(outcomes[2:]))

    def test_cancel_with_a_full_buffer_never_strands_the_reader_thread(self):
        chunk = ExecChunk(stream="stderr", data=b"e" * 65536)

        class Endless(_ScriptedStream):
            def __iter__(self):  # ignores cancel(): a gateway that keeps sending
                yield ExecChunk(stream="stdout", data=_line(sequence=1, type="run.started"))
                while True:
                    yield chunk

        stream = Endless([])
        with patch.object(port_module, "CANCEL_GRACE_SECONDS", 0.3):
            began = time.monotonic()
            result = _consume_stream(stream, "claude", None, lambda run_id: True)
        self.assertLess(time.monotonic() - began, 5)
        self.assertEqual(result.status, "cancelled")
        self.assertTrue(stream.cancelled.is_set())
        self.assert_no_reader_left()

    def test_an_error_raised_by_the_event_consumer_still_releases_the_reader(self):
        chunk = ExecChunk(stream="stderr", data=b"e" * 65536)

        class Endless(_ScriptedStream):
            def __iter__(self):
                yield ExecChunk(stream="stdout", data=_line(sequence=1, type="run.started"))
                while True:
                    yield chunk

        stream = Endless([])
        with patch.object(port_module, "StreamAccumulator") as acc:
            acc.return_value.feed.side_effect = RuntimeError("bug in the accumulator")
            acc.return_value.run_id = None
            with self.assertRaises(RuntimeError):
                _consume_stream(stream, "claude", None, None)
        self.assertTrue(stream.cancelled.is_set())
        self.assert_no_reader_left()

    def test_a_failure_after_a_terminal_line_keeps_its_reported_usage(self):
        usage = {"input_tokens": 7, "output_tokens": 2}

        def boom():
            raise OpenShellUnavailable("connection reset")

        for tail in ([boom], []):  # an RPC error, and a stream that just stops with no exit record
            with self.subTest(tail="error" if tail else "no exit"):
                items = [
                    ExecChunk(stream="stdout", data=_line(sequence=1, type="run.started")),
                    ExecChunk(stream="stdout", data=_line(
                        sequence=2, type="run.completed", status="completed", response="done",
                        duration_ms=5, usage=usage)),
                    *tail,
                ]
                with self.assertRaises(_UnresolvedRun) as caught:
                    _consume_stream(_ScriptedStream(items), "claude", None, None)
                partial = caught.exception.result
                self.assertEqual((partial.status, partial.usage, partial.duration_ms), ("failed", usage, 5))
                self.assertEqual(partial.error["code"], "gateway_unavailable")
                self.assertFalse(partial.ok)
                self.assertIsNone(partial.response)


class _HangingStream:
    """A stream that emits its lines, then blocks like a long run until cancel() is called."""

    def __init__(self, result: ExecResult):
        self.result = result
        self.started = threading.Event()
        self.cancelled = threading.Event()

    def __iter__(self):
        for line in self.result.stdout.splitlines(keepends=True)[:-1]:  # everything but the terminal
            yield ExecChunk(stream="stdout", data=line.encode())
        self.started.set()
        if not self.cancelled.wait(30):
            raise OpenShellUnavailable("test stream was never cancelled")
        raise OpenShellUnavailable("exec_sandbox_stream failed: CANCELLED")  # what a cancelled RPC surfaces as

    def cancel(self):
        self.cancelled.set()


class OpenShellStreamTests(unittest.TestCase):
    """`--stream` parity with the headless port: live events, presence, cancel, final validation."""

    def setUp(self):
        redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
        self.r = redis.Redis.from_url(redis_url)
        try:
            self.r.ping()
        except Exception:
            self.skipTest("Redis server not available at REDIS_URL")
        self.tenant = f"os-stream-{uuid4().hex[:12]}"
        self.r.hset(prefix(POD, self.tenant, resource="registry"), "alice", "tmux")
        self.r.hset(prefix(POD, self.tenant, resource="registry"), "bob", "openshell")
        self.r.set(incarnation_key(POD, self.tenant, "bob"), "inc-stream")
        self.client = MagicMock()
        self.client.get_sandbox.return_value = SimpleNamespace(id="sbx-s")
        self.client.exec_sandbox.return_value = ExecResult(0, "", "")
        _wire_stream(self.client)
        self.addCleanup(self._cleanup_redis)

    def _cleanup_redis(self):
        keys = self.r.keys(prefix(POD, self.tenant) + ":*")
        if keys:
            self.r.delete(*keys)

    def queue(self, payload=None, kind="Message"):
        stream_id = send(
            self.r, pod=POD, tenant=self.tenant, source="alice", destination="bob",
            kind=kind, payload=payload if payload is not None else {"text": "hello"},
        )
        raw = self.r.lpop(prefix(POD, self.tenant, "alice", "egress"))
        self.r.rpush(prefix(POD, self.tenant, "bob", "ingress"), raw)
        return stream_id

    def deliver(self):
        deliver_openshell(self.r, pod=POD, tenant=self.tenant, agent="bob", client=self.client)

    def run_events(self):
        key = prefix(POD, self.tenant, agent="bob", resource="runs.stream")
        return [json.loads(f[b"event"]) for _id, f in self.r.xrange(key)]

    def office_events(self):
        key = prefix(POD, self.tenant, resource="events")
        return [json.loads(f[b"data"]) for _id, f in self.r.xrange(key)]

    def presence(self):
        raw = self.r.hgetall(prefix(POD, self.tenant, agent="bob", resource="presence"))
        return {k.decode(): v.decode() for k, v in raw.items()}

    def memory(self):
        return ChatMemory(self.r, POD, self.tenant, "bob", ttl_seconds_max=86400)

    def egress(self):
        out = []
        while True:
            raw = self.r.lpop(prefix(POD, self.tenant, "bob", "egress"))
            if raw is None:
                return out
            out.append(parse(raw))

    def dead(self):
        return self.r.llen(prefix(POD, self.tenant, "bob", "dead"))

    def use_stream(self, make):
        """Replace the run's stream with `make(result)`; the exec call is still recorded."""
        def stream(sandbox_id, command, **kwargs):
            fake = make(self.client.exec_sandbox(sandbox_id, command, **kwargs))
            self.client.streams.append(fake)
            return fake
        self.client.exec_sandbox_stream.side_effect = stream

    def test_live_events_reach_both_streams_and_presence_brackets_the_run(self):
        seen = []
        self.client.exec_sandbox.return_value = _json_result(
            "final", deltas=("dra", "ft"), usage={"input_tokens": 3, "output_tokens": 2}
        )
        self.use_stream(lambda result: _FakeStream(result, before_result=lambda _s: seen.append(self.presence())))
        stream_id = self.queue({"text": "go", "context": "ctx-a"})
        self.deliver()

        self.assertEqual(seen[0]["state"], "working")
        after = self.presence()
        self.assertEqual(after["state"], "idle")
        self.assertTrue(after["since"].endswith("Z") and after["last_activity"].endswith("Z"))
        events = self.run_events()
        self.assertEqual(
            [e["type"] for e in events],
            ["run.started", "assistant.delta", "assistant.delta", "run.completed"],
        )
        self.assertEqual([e["sequence"] for e in events], [1, 2, 3, 4])
        for event in events:
            self.assertEqual(
                (event["agent"], event["stream_id"], event["context"], event["run_id"]),
                ("bob", stream_id, "ctx-a", "run-1"),
            )
            self.assertTrue(event["ts"].endswith("Z"))
        self.assertEqual(events[-1]["usage"], {"input_tokens": 3, "output_tokens": 2})
        self.assertNotIn("final", json.dumps(events))  # the response never rides the live stream
        office = self.office_events()
        self.assertEqual([e["event"] for e in office], ["presence", *(["run"] * 4), "presence"])
        self.assertEqual((office[0]["state"], office[-1]["state"]), ("working", "idle"))
        self.assertEqual([e["type"] for e in office[1:-1]], [e["type"] for e in events])
        self.assertEqual([m["payload"] for m in self.egress()], [{"text": "final"}])
        self.assertEqual([t["content"] for t in self.memory().read_turns("ctx-a")], ["go", "final"])

    def test_a_failed_run_publishes_run_failed_keeps_usage_and_commits_nothing(self):
        self.client.exec_sandbox.return_value = _json_result(
            "", status="failed", exit_code=1, usage={"input_tokens": 5},
            error={"code": "vendor_error", "message": "boom"},
        )
        self.queue({"text": "go", "context": "ctx-a"})
        self.deliver()

        events = self.run_events()
        self.assertEqual([e["type"] for e in events], ["run.started", "run.failed"])
        self.assertEqual(events[-1]["error"]["code"], "vendor_error")
        self.assertEqual(events[-1]["usage"], {"input_tokens": 5})
        self.assertEqual(self.presence()["state"], "idle")
        self.assertEqual((self.dead(), self.memory().read_turns("ctx-a")), (1, []))
        usage = [json.loads(x) for x in self.r.lrange(prefix(POD, self.tenant, agent="bob", resource="headless.usage"), 0, -1)]
        self.assertEqual([u["usage"] for u in usage], [{"input_tokens": 5}])

    def test_contradictory_or_missing_terminal_status_is_rejected_never_completed(self):
        cases = {
            "completed claiming cancelled": dict(terminal_type="run.completed", declared_status="cancelled"),
            "null status": dict(declared_status=None),
            "missing status": dict(declared_status=_OMIT),
        }
        for label, kwargs in cases.items():
            with self.subTest(label):
                self.r.delete(prefix(POD, self.tenant, agent="bob", resource="runs.stream"))
                self.client.exec_sandbox.return_value = _json_result(
                    "claimed ok", usage={"input_tokens": 4}, **kwargs
                )
                dead_before = self.dead()
                self.queue({"text": "go", "context": "ctx-a"})
                self.deliver()
                events = self.run_events()
                self.assertEqual(events[-1]["type"], "run.failed")
                self.assertEqual(events[-1]["error"]["code"], "invalid_result")
                self.assertEqual(events[-1]["usage"], {"input_tokens": 4})
                self.assertNotIn("run.completed", [e["type"] for e in events])
                self.assertEqual(self.dead(), dead_before + 1)
                self.assertEqual(self.memory().read_turns("ctx-a"), [])
                for notice in self.egress():
                    self.assertNotIn("claimed ok", notice["payload"]["text"])

    def test_a_stream_without_a_terminal_event_is_failed_not_completed(self):
        self.client.exec_sandbox.return_value = ExecResult(0, "not a stream event\n", "")
        self.queue({"text": "go", "context": "ctx-a"})
        self.deliver()
        last = self.run_events()[-1]
        self.assertEqual((last["type"], last["error"]["code"]), ("run.failed", "incomplete_stream"))
        self.assertEqual((self.dead(), self.memory().read_turns("ctx-a")), (1, []))

    def test_cancelling_by_stream_id_cancels_the_rpc_and_commits_nothing(self):
        hanging = []

        def make(result):
            hanging.append(_HangingStream(result))
            return hanging[0]

        self.client.exec_sandbox.return_value = _json_result("partial", deltas=("par",))
        self.use_stream(make)
        stream_id = self.queue({"text": "slow", "context": "ctx-a"})
        thread = threading.Thread(target=self.deliver, daemon=True)
        thread.start()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and not (hanging and hanging[0].started.is_set()):
            time.sleep(0.02)
        self.assertTrue(hanging and hanging[0].started.is_set(), "the stream never started")
        self.assertEqual(self.presence()["state"], "working")
        self.r.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)
        thread.join(20)

        self.assertFalse(thread.is_alive())
        self.assertTrue(hanging[0].cancelled.is_set())
        events = self.run_events()
        self.assertEqual(events[-1]["type"], "run.cancelled")
        self.assertNotIn("run.completed", [e["type"] for e in events])
        self.assertEqual(self.memory().read_turns("ctx-a"), [])
        self.assertEqual(self.dead(), 1)
        notices = self.egress()
        self.assertEqual(len(notices), 1)
        self.assertIn("cancelled", notices[0]["payload"]["text"])
        self.assertNotIn("partial", notices[0]["payload"]["text"])
        self.assertEqual(self.presence()["state"], "idle")

    def test_a_cancel_marker_set_before_exec_runs_nothing(self):
        stream_id = self.queue({"text": "never", "context": "ctx-a"})
        self.r.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)
        self.deliver()
        self.client.exec_sandbox_stream.assert_not_called()
        self.client.exec_sandbox.assert_not_called()
        self.assertEqual([e["type"] for e in self.run_events()], ["run.cancelled"])
        self.assertEqual((self.dead(), self.memory().read_turns("ctx-a")), (1, []))
        self.assertNotEqual(self.presence().get("state"), "working")

    def test_a_cancel_arriving_after_a_completed_stream_still_wins_before_any_commit(self):
        stream_id = self.queue({"text": "race", "context": "ctx-a"})
        marker = cancel_key(POD, self.tenant, "bob", stream_id)
        self.client.exec_sandbox.return_value = _json_result("answer", usage={"input_tokens": 9})
        self.use_stream(lambda result: _FakeStream(result, before_result=lambda _s: self.r.set(marker, "1", ex=60)))
        self.deliver()

        events = self.run_events()
        self.assertEqual(events[-1]["type"], "run.cancelled")
        self.assertEqual(events[-1]["usage"], {"input_tokens": 9})  # accounting survives the cancel
        self.assertNotIn("run.completed", [e["type"] for e in events])
        self.assertEqual((self.dead(), self.memory().read_turns("ctx-a")), (1, []))
        for notice in self.egress():
            self.assertNotIn("answer", notice["payload"]["text"])

    def test_a_lone_surrogate_dead_letters_before_anything_executes(self):
        for payload in ({"text": "bad \ud800 text"}, {"text": "bad \ud800 text", "context": "ctx-a"}):
            with self.subTest(payload=payload):
                dead_before = self.dead()
                self.queue(payload)
                self.deliver()
                self.assertEqual(self.dead(), dead_before + 1)
        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()
        self.client.exec_sandbox_stream.assert_not_called()
        self.assertEqual(self.run_events(), [])
        self.assertNotEqual(self.presence().get("state"), "working")

    def test_a_transport_failure_mid_run_publishes_run_failed_and_stays_unresolved(self):
        class Broken:
            def __iter__(self_inner):
                yield ExecChunk(stream="stdout", data=b'{"run_id":"run-1","provider":"claude","sequence":1,"type":"run.started"}\n')
                raise OpenShellUnavailable("connection reset")

            def cancel(self_inner):
                pass

        self.use_stream(lambda result: Broken())
        stream_id = self.queue({"text": "may have run"})
        self.deliver()

        events = self.run_events()
        self.assertEqual([e["type"] for e in events], ["run.started", "run.failed"])
        self.assertEqual(events[-1]["error"]["code"], "gateway_unavailable")
        self.assertEqual(self.presence()["state"], "idle")
        unresolved = self.r.lrange(prefix(POD, self.tenant, resource="unresolved"), 0, -1)
        self.assertEqual([parse(json.loads(x)["envelope"])["stream_id"] for x in unresolved], [stream_id])
        self.assertEqual(self.dead(), 0)

    def test_an_rpc_failure_after_a_terminal_line_keeps_the_reported_usage_and_stays_unresolved(self):
        usage = {"input_tokens": 7, "output_tokens": 2}

        class DiesAfterTerminal:
            def __iter__(self_inner):
                yield ExecChunk(stream="stdout", data=_line(sequence=1, type="run.started"))
                yield ExecChunk(stream="stdout", data=_line(
                    sequence=2, type="run.completed", status="completed", response="done",
                    duration_ms=5, usage=usage))
                raise OpenShellUnavailable("connection reset after the terminal line")

            def cancel(self_inner):
                pass

        self.use_stream(lambda result: DiesAfterTerminal())
        stream_id = self.queue({"text": "go", "context": "ctx-a"})
        self.deliver()

        events = self.run_events()
        self.assertEqual([e["type"] for e in events], ["run.started", "run.failed"])
        self.assertEqual(events[-1]["usage"], usage)
        self.assertEqual(events[-1]["error"]["code"], "gateway_unavailable")
        rows = [json.loads(x) for x in self.r.lrange(prefix(POD, self.tenant, agent="bob", resource="headless.usage"), 0, -1)]
        self.assertEqual([(row["usage"], row["status"], row["stream_id"]) for row in rows], [(usage, "failed", stream_id)])
        unresolved = self.r.lrange(prefix(POD, self.tenant, resource="unresolved"), 0, -1)
        self.assertEqual([parse(json.loads(x)["envelope"])["stream_id"] for x in unresolved], [stream_id])
        self.assertEqual((self.dead(), self.memory().read_turns("ctx-a"), self.egress()), (0, [], []))
        self.assertEqual(self.presence()["state"], "idle")

    def test_a_pre_cancelled_attachment_never_reaches_the_sandbox(self):
        stream_id = self.queue(
            {
                "filename": "note.txt", "mime_type": "text/plain",
                "content_base64": base64.b64encode(b"hello").decode(),
            },
            kind="Attachment",
        )
        self.r.set(cancel_key(POD, self.tenant, "bob", stream_id), "1", ex=60)
        self.deliver()

        self.client.get_sandbox.assert_not_called()
        self.client.exec_sandbox.assert_not_called()  # the attachment write is an exec
        self.client.exec_sandbox_stream.assert_not_called()
        self.assertEqual([e["type"] for e in self.run_events()], ["run.cancelled"])
        self.assertEqual(self.dead(), 1)
        self.assertNotEqual(self.presence().get("state"), "working")

    def test_a_cancel_arriving_during_git_setup_stops_the_run_before_the_rpc(self):
        stream_id = self.queue({"text": "slow start", "context": "ctx-a"})
        marker = cancel_key(POD, self.tenant, "bob", stream_id)

        def seed(*args, **kwargs):  # the marker lands while the sandbox is being prepared
            self.r.set(marker, "1", ex=60)
            return ExecResult(0, "", "")

        self.client.exec_sandbox.side_effect = seed
        self.deliver()

        self.assertEqual(self.client.exec_sandbox.call_count, 1)  # the git seed, nothing else
        self.client.exec_sandbox_stream.assert_not_called()
        self.assertEqual([e["type"] for e in self.run_events()], ["run.cancelled"])
        self.assertEqual((self.dead(), self.memory().read_turns("ctx-a")), (1, []))
        self.assertNotEqual(self.presence().get("state"), "working")

    def test_presence_and_event_write_failures_never_fail_the_delivery(self):
        from modules.openshell import port

        class Brokenredis:
            def hset(self, *a, **k):
                raise redis.exceptions.ConnectionError("down")

            def pipeline(self, *a, **k):
                raise redis.exceptions.ConnectionError("down")

        port._set_presence(Brokenredis(), POD, self.tenant, "bob", "working")
        events = port._RunEvents(Brokenredis(), POD, self.tenant, "bob", stream_id="s", correlation_id="c", context=None)
        events.publish({"run_id": "r", "provider": "claude", "sequence": 1, "type": "run.started"})
        events.finish(port.HeadlessResult(returncode=1, status="failed", error={"code": "x"}))
        real_hset, real_pipeline = self.r.hset, self.r.pipeline

        def hset(key, *args, **kwargs):
            if str(key).endswith(":presence"):
                raise redis.exceptions.ConnectionError("down")
            return real_hset(key, *args, **kwargs)

        def pipeline(transaction=True, *args, **kwargs):
            if not transaction:  # the live-event publisher; usage and custody use transactions
                raise redis.exceptions.ConnectionError("down")
            return real_pipeline(transaction, *args, **kwargs)

        self.client.exec_sandbox.return_value = _json_result("reply")
        self.r.hset, self.r.pipeline = hset, pipeline
        try:
            self.queue()
            self.deliver()
        finally:
            del self.r.hset, self.r.pipeline
        self.assertEqual([m["payload"] for m in self.egress()], [{"text": "reply"}])
        self.assertEqual(self.dead(), 0)


if __name__ == "__main__":
    unittest.main()
