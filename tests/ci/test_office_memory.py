"""Vector memory CLI commands (`recall`, `remember`, `memory-stats`, `forget-memory`),
retire/purge private memory cleanup, and agent guide / dispatcher wiring.

Pure unit tests run anywhere without Redis; end-to-end tests use real Redis 8
Vector Sets + a real local MemoryIndexer daemon with a deterministic BagEncoder
and skip cleanly where REDIS_URL is unset or Redis lacks Vector Sets.
"""

import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import build, encode
from core.keys import prefix
from lib.agentlifecycle.lifecycle import ProvableLifecycleRejection
from lib.redis_features import supports_vector_sets
from lib.vector_memory import (
    MAX_REQUEST_BYTES,
    MAX_TEXT_CHARS,
    MAX_TTL_SECONDS,
    OFFICE,
    SOCKET_NAME,
    MemoryClient,
    VectorMemoryStore,
    agent_scope,
)
from modules.office import cli as office_cli
from modules.office import dispatcher
from modules.office import port as office_port
from modules.tmux.ops import generate_agents_md
from services.memory_indexer import MemoryIndexer
from _office_redis_helper import isolated_office_redis
from test_vector_memory import BagEncoder


def _wait_until(predicate, timeout=8.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


class _FakeTTY(io.StringIO):
    def __init__(self, text: str = "", *, is_tty: bool = False):
        super().__init__(text)
        self._is_tty = is_tty

    def isatty(self) -> bool:
        return self._is_tty


def _invoke_cli(
    argv: list[str],
    *,
    env: dict[str, str],
    redis_client=None,
    stdin_text: str | None = None,
    stdin_tty: bool = False,
) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    stdin_obj = _FakeTTY(stdin_text or "", is_tty=stdin_tty)
    stack = contextlib.ExitStack()
    with stack:
        stack.enter_context(patch.dict(os.environ, env, clear=False))
        stack.enter_context(patch.object(sys, "stdin", stdin_obj))
        stack.enter_context(contextlib.redirect_stdout(out))
        stack.enter_context(contextlib.redirect_stderr(err))
        if redis_client is not None:
            stack.enter_context(
                patch("modules.office.cli.redis.Redis.from_url", return_value=redis_client)
            )
        try:
            office_cli.main(argv)
            code = 0
        except SystemExit as exc:
            code = exc.code if isinstance(exc.code, int) else 1
    return code, out.getvalue(), err.getvalue()


class OfficeMemoryUnitTests(unittest.TestCase):
    def setUp(self):
        self.run_dir = Path(tempfile.mkdtemp(prefix="omu-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.run_dir, True)
        self.base_env = {
            "POD": "testpod",
            "TENANT": "testtenant",
            "AGENT_NAME": "alice",
            "H_MESH_RUN_DIR": str(self.run_dir),
        }

    def test_recall_argument_and_env_validation(self):
        cases = [
            (["recall", "   "], self.base_env, "query must not be empty"),
            (["recall", "bad\ud800surrogate"], self.base_env, "valid UTF-8"),
            (["recall", "hello", "--limit", "0"], self.base_env, "between 1 and 50"),
            (["recall", "hello", "--limit", "51"], self.base_env, "between 1 and 50"),
            (["recall", "hello", "--context", "bad.ctx"], self.base_env, "--context"),
            (["recall", "hello", "--context", ""], self.base_env, "--context"),
            (["recall", "hello", "--context", "line1\nline2"], self.base_env, "--context"),
            (
                ["recall", "hello", "--scope", "agent"],
                {**self.base_env, "AGENT_NAME": "office"},
                "shared scope",
            ),
            (
                ["recall", "hello", "--scope", "all"],
                {**self.base_env, "AGENT_NAME": "office"},
                "shared scope",
            ),
            (
                ["recall", "hello"],
                {**self.base_env, "AGENT_NAME": ""},
                "AGENT_NAME",
            ),
        ]
        for argv, env, expected_err in cases:
            with self.subTest(argv=argv, agent=env.get("AGENT_NAME")):
                code, _out, err = _invoke_cli(argv, env=env)
                self.assertNotEqual(code, 0)
                self.assertIn(expected_err, err)

    def test_remember_argument_and_env_validation(self):
        cases = [
            (["remember"], self.base_env, None, "requires text or --stdin"),
            (["remember", "   "], self.base_env, None, "must not be empty"),
            (["remember", "\x00\x01  "], self.base_env, None, "must not be empty"),
            (["remember", "bad\ud800text"], self.base_env, None, "valid UTF-8"),
            (["remember", "hello", "--stdin"], self.base_env, "hi", "not both"),
            (["remember", "--stdin"], self.base_env, "   \n", "empty text"),
            (["remember", "hello", "--source-id", "BAD_ID"], self.base_env, None, "source-id"),
            (["remember", "hello", "--source-id", ""], self.base_env, None, "source-id"),
            (["remember", "hello", "--context", "a.b"], self.base_env, None, "--context"),
            (["remember", "hello", "--ttl", "0"], self.base_env, None, "--ttl"),
            (["remember", "hello", "--ttl", "-5"], self.base_env, None, "--ttl"),
            (
                ["remember", "hello", "--ttl", str(MAX_TTL_SECONDS + 1)],
                self.base_env,
                None,
                "--ttl",
            ),
            (
                ["remember", "hello", "--scope", "agent"],
                {**self.base_env, "AGENT_NAME": "office"},
                None,
                "shared scope",
            ),
            (
                ["remember", "hello"],
                {**self.base_env, "AGENT_NAME": ""},
                None,
                "AGENT_NAME",
            ),
            (
                ["remember", "a" * (MAX_TEXT_CHARS + 1)],
                self.base_env,
                None,
                str(MAX_TEXT_CHARS),
            ),
            (
                ["remember", "--stdin"],
                self.base_env,
                "a" * (MAX_TEXT_CHARS + 1),
                str(MAX_TEXT_CHARS),
            ),
            (
                # Under MAX_TEXT_CHARS (50,000 chars) but > 256 KiB once JSON-escaped
                ["remember", "\U0001f600" * 30_000],
                self.base_env,
                None,
                str(MAX_REQUEST_BYTES),
            ),
        ]
        for argv, env, stdin_text, expected_err in cases:
            with self.subTest(argv=argv[:2], agent=env.get("AGENT_NAME"), err=expected_err):
                with patch.object(MemoryClient, "call") as mock_call:
                    code, _out, err = _invoke_cli(argv, env=env, stdin_text=stdin_text)
                    self.assertNotEqual(code, 0)
                    self.assertIn(expected_err, err)
                    mock_call.assert_not_called()

        # --stdin I/O and decode errors fail cleanly as OfficeError before IPC.
        for exc in (OSError("bad fd"), UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")):
            with self.subTest(stdin_exc=type(exc).__name__):
                bad_stdin = MagicMock()
                bad_stdin.read.side_effect = exc
                err_buf = io.StringIO()
                with (
                    patch.dict(os.environ, self.base_env, clear=False),
                    patch.object(sys, "stdin", bad_stdin),
                    contextlib.redirect_stderr(err_buf),
                    patch.object(MemoryClient, "call") as mock_call,
                ):
                    with self.assertRaises(SystemExit) as raised:
                        office_cli.main(["remember", "--stdin"])
                self.assertEqual(raised.exception.code, 1)
                self.assertIn("cannot read memory text from stdin", err_buf.getvalue())
                mock_call.assert_not_called()

        # Double-space warning on remember argv must NOT suggest unsupported --file.
        with patch.object(
            MemoryClient, "call", return_value={"ok": True, "result": {"indexed": True, "record_id": "1-a", "chunks": 1}}
        ):
            code, _out, err = _invoke_cli(["remember", "the  setting"], env=self.base_env)
        self.assertEqual(code, 0)
        self.assertIn("--stdin", err)
        self.assertNotIn("--file", err)

    def test_unavailable_daemon_handling(self):
        code, out, err = _invoke_cli(["recall", "deploy freeze"], env=self.base_env)
        self.assertEqual(code, 0, err)
        self.assertEqual(out.strip(), "Memory indexer unavailable.")

        code, out, err = _invoke_cli(["recall", "deploy freeze", "--json"], env=self.base_env)
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out), {"available": False, "hits": [], "untrusted_block": ""})

        code, out, err = _invoke_cli(["memory-stats"], env=self.base_env)
        self.assertEqual(code, 0, err)
        self.assertEqual(out.strip(), "Memory indexer unavailable.")

        code, out, err = _invoke_cli(["memory-stats", "--json"], env=self.base_env)
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out), {"available": False, "scopes": {}})

        code, _out, err = _invoke_cli(["remember", "important decision"], env=self.base_env)
        self.assertEqual(code, 1)
        self.assertIn("memory indexer unavailable", err)

    def test_forget_memory_validation_and_confirmation(self):
        fake_r = MagicMock()
        code, _out, err = _invoke_cli(
            ["forget-memory", "--scope", "office", "--context", "ctx", "--yes"],
            env=self.base_env,
            redis_client=fake_r,
        )
        self.assertEqual(code, 1)
        self.assertIn("--context is only supported with --scope agent", err)

        code, _out, err = _invoke_cli(
            ["forget-memory", "--context", "bad.ctx", "--yes"],
            env=self.base_env,
            redis_client=fake_r,
        )
        self.assertEqual(code, 1)
        self.assertIn("--context", err)

        code, _out, err = _invoke_cli(
            ["forget-memory"],
            env=self.base_env,
            redis_client=fake_r,
        )
        self.assertEqual(code, 1)
        self.assertIn("--yes", err)
        self.assertEqual(fake_r.method_calls, [])

        with patch("builtins.input", return_value="n"):
            code, _out, err = _invoke_cli(
                ["forget-memory"],
                env=self.base_env,
                redis_client=fake_r,
                stdin_tty=True,
            )
        self.assertEqual(code, 1)
        self.assertIn("aborted", err)
        self.assertEqual(fake_r.method_calls, [])

        # Live/ambiguous/spoofed/malformed daemon replies MUST NOT fall back to direct Redis writes.
        non_absent_replies = [
            {"ok": False, "error": "busy"},
            {"ok": False, "error": "shutting_down"},
            {"ok": False, "error": "redis_unavailable"},
            {"ok": False, "unavailable": True, "error": "TimeoutError"},
            {"ok": False, "unavailable": True, "error": "ConnectionResetError"},
            {"ok": False, "unavailable": True, "error": "PermissionError"},
            {"ok": False, "unavailable": True, "error": "bad_reply"},
            {"ok": False, "unavailable": True, "error": "FileNotFoundError"},
            {"ok": False, "unavailable": True, "error": "ConnectionRefusedError"},
            {"ok": False, "unavailable": True, "error": "NotADirectoryError"},
            {"ok": False, "unavailable": True, "daemon_absent": True},
            {"ok": False, "unavailable": True, "connect_failed": True},
            {"ok": False, "unavailable": True, "error": []},
            {"ok": True, "result": "malformed"},
            {"ok": True, "result": {}},
            {"ok": True, "result": {"removed": None}},
            {"ok": True, "result": {"removed": True}},
            {"ok": True, "result": {"removed": -1}},
            {"ok": "yes", "result": {"removed": 0}},
        ]
        for bad_reply in non_absent_replies:
            with self.subTest(reply=bad_reply):
                guard_r = MagicMock()
                with (
                    patch.object(MemoryClient, "forget", return_value=bad_reply),
                    patch.object(office_cli, "_VectorMemoryStore") as mock_store_cls,
                ):
                    code, _out, err = _invoke_cli(
                        ["forget-memory", "--yes"],
                        env=self.base_env,
                        redis_client=guard_r,
                    )
                self.assertEqual(code, 1)
                self.assertIn("forget-memory failed", err)
                mock_store_cls.assert_not_called()
                self.assertEqual(guard_r.method_calls, [])

        # ONLY MemoryClient's connect-time absent=True flag falls back cleanly to Redis.
        mock_store = MagicMock()
        mock_store.forget_agent.return_value = 2
        with (
            patch.object(
                MemoryClient,
                "forget",
                return_value={"ok": False, "unavailable": True, "absent": True, "error": "ConnectionRefusedError"},
            ),
            patch.object(office_cli, "_VectorMemoryStore", return_value=mock_store),
        ):
            code, out, err = _invoke_cli(
                ["forget-memory", "--yes", "--json"],
                env=self.base_env,
                redis_client=MagicMock(),
            )
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out)["via"], "redis")
        mock_store.forget_agent.assert_called_once_with("alice")

        # --scope office lead check fails closed as OfficeError on RedisError or bad UTF-8.
        for lead_side_effect in (
            redis.ConnectionError("redis down"),
            lambda _k: b"\xff\xfe",
        ):
            with self.subTest(lead_err=lead_side_effect):
                lead_r = MagicMock()
                if isinstance(lead_side_effect, Exception):
                    lead_r.get.side_effect = lead_side_effect
                else:
                    lead_r.get.side_effect = lead_side_effect
                with (
                    patch.object(MemoryClient, "forget") as mock_forget,
                    patch.object(office_cli, "_VectorMemoryStore") as mock_store_cls,
                ):
                    code, _out, err = _invoke_cli(
                        ["forget-memory", "--scope", "office", "--yes"],
                        env=self.base_env,
                        redis_client=lead_r,
                    )
                self.assertEqual(code, 1)
                self.assertIn("cannot verify office lead", err)
                mock_forget.assert_not_called()
                mock_store_cls.assert_not_called()

    def test_guide_and_dispatcher_include_memory_commands(self):
        guide = generate_agents_md("bob", "t", lead="pm", office_cmd="custom-office")
        lead_guide = generate_agents_md("pm", "t", lead="pm", office_cmd="custom-office")
        colleague_help = office_cli._agent_parser(is_lead=False).format_help()
        lead_help = office_cli._agent_parser(is_lead=True).format_help()
        for subcmd in ("recall", "remember"):
            self.assertIn(subcmd, colleague_help)
            self.assertIn(subcmd, lead_help)
        self.assertIn("forget-memory", lead_help)
        self.assertNotIn("forget-memory", colleague_help)
        self.assertNotIn("forget-memory", guide)
        self.assertNotIn("memory-stats", guide)
        self.assertNotIn("memory-stats", lead_guide)
        self.assertIn("custom-office --help", guide)
        self.assertIn("custom-office --help", lead_guide)
        self.assertNotIn("h-mesh-agent", guide)
        self.assertNotIn("h-mesh-office", guide)

        for argv in (
            ["recall", "hello"],
            ["remember", "note"],
            ["memory-stats", "--json"],
            ["forget-memory", "--yes"],
        ):
            target = MagicMock()
            with patch.object(dispatcher.office_cli, "main", target):
                dispatcher.main(argv)
            target.assert_called_once_with(argv)

    def test_wipe_agent_vector_memory_best_effort_and_refuses_office(self):
        failing_r = MagicMock()
        failing_r.incr.side_effect = redis.ConnectionError("redis down")
        with patch.dict(os.environ, self.base_env, clear=False):
            office_port.wipe_agent_vector_memory(
                failing_r, pod="testpod", tenant="testtenant", agent="bob"
            )

        office_r = MagicMock()
        with patch.dict(os.environ, self.base_env, clear=False):
            office_port.wipe_agent_vector_memory(
                office_r, pod="testpod", tenant="testtenant", agent="office"
            )
        self.assertEqual(office_r.method_calls, [])

        # Uncertain/live-daemon/spoofed/malformed replies skip direct Redis fallback (best effort, never raise).
        for non_absent in (
            {"ok": False, "error": "busy"},
            {"ok": False, "error": "shutting_down"},
            {"ok": False, "error": "redis_unavailable"},
            {"ok": False, "unavailable": True, "error": "TimeoutError"},
            {"ok": False, "unavailable": True, "error": "ConnectionResetError"},
            {"ok": False, "unavailable": True, "error": "PermissionError"},
            {"ok": False, "unavailable": True, "error": "bad_reply"},
            {"ok": False, "unavailable": True, "error": "FileNotFoundError"},
            {"ok": False, "unavailable": True, "error": "ConnectionRefusedError"},
            {"ok": False, "unavailable": True, "error": "NotADirectoryError"},
            {"ok": False, "unavailable": True, "daemon_absent": True},
            {"ok": False, "unavailable": True, "connect_failed": True},
            {"ok": False, "unavailable": True, "error": []},
            {"ok": True, "result": {}},
            {"ok": True, "result": {"removed": None}},
            {"ok": True, "result": {"removed": True}},
            {"ok": True, "result": {"removed": -1}},
            {"ok": "yes", "result": {"removed": 0}},
            "not-a-dict",
        ):
            with self.subTest(wipe_reply=non_absent):
                guard_r = MagicMock()
                with (
                    patch.dict(os.environ, self.base_env, clear=False),
                    patch.object(MemoryClient, "forget", return_value=non_absent),
                    patch.object(office_port, "VectorMemoryStore") as mock_store_cls,
                ):
                    office_port.wipe_agent_vector_memory(
                        guard_r, pod="testpod", tenant="testtenant", agent="bob"
                    )
                mock_store_cls.assert_not_called()
                self.assertEqual(guard_r.method_calls, [])

        # Arbitrary exception from client.forget also skips direct Redis fallback and never raises.
        guard_r = MagicMock()
        with (
            patch.dict(os.environ, self.base_env, clear=False),
            patch.object(MemoryClient, "forget", side_effect=RuntimeError("boom")),
            patch.object(office_port, "VectorMemoryStore") as mock_store_cls,
        ):
            office_port.wipe_agent_vector_memory(
                guard_r, pod="testpod", tenant="testtenant", agent="bob"
            )
        mock_store_cls.assert_not_called()
        self.assertEqual(guard_r.method_calls, [])

        # ONLY MemoryClient's connect-time absent=True flag falls back directly to VectorMemoryStore.forget_agent.
        mock_store = MagicMock()
        with (
            patch.dict(os.environ, self.base_env, clear=False),
            patch.object(
                MemoryClient,
                "forget",
                return_value={"ok": False, "unavailable": True, "absent": True, "error": "ConnectionRefusedError"},
            ),
            patch.object(office_port, "VectorMemoryStore", return_value=mock_store),
        ):
            office_port.wipe_agent_vector_memory(
                MagicMock(), pod="testpod", tenant="testtenant", agent="bob"
            )
        mock_store.forget_agent.assert_called_once_with("bob")

        # purge re-check fails closed on lock/Redis error and skips vector wipe with warning.
        err_buf = io.StringIO()
        with (
            contextlib.redirect_stderr(err_buf),
            patch("core.dispatch.delivery_lock", side_effect=redis.ConnectionError("lock down")),
            patch("modules.office.port.wipe_agent_vector_memory") as mock_wipe,
        ):
            office_cli._wipe_retired_agent_memory_after_purge(
                MagicMock(), pod="testpod", tenant="testtenant", agent="bob"
            )
        mock_wipe.assert_not_called()
        self.assertIn("skipping private vector memory wipe", err_buf.getvalue())

        # purge re-check skips vector wipe with warning if bob was re-enrolled under lock.
        err_buf = io.StringIO()
        with (
            contextlib.redirect_stderr(err_buf),
            patch("core.dispatch.delivery_lock", return_value=contextlib.nullcontext()),
            patch.object(office_cli, "is_member", return_value=True),
            patch("modules.office.port.wipe_agent_vector_memory") as mock_wipe,
        ):
            office_cli._wipe_retired_agent_memory_after_purge(
                MagicMock(), pod="testpod", tenant="testtenant", agent="bob"
            )
        mock_wipe.assert_not_called()
        self.assertIn("re-enrolled during purge", err_buf.getvalue())

        # StopAgent opener wipes only after stop_agent succeeds (never on rejection).
        with patch("modules.office.port.receive") as mock_receive:
            office_port.deliver_office(
                MagicMock(), pod="testpod", tenant="testtenant", agent="host", session_name="s"
            )
            stop_opener = mock_receive.call_args.kwargs["openers"]["StopAgent"]

        with (
            patch("modules.office.port.stop_agent", side_effect=ProvableLifecycleRejection("bad")),
            patch("modules.office.port.wipe_agent_vector_memory") as mock_wipe,
        ):
            with self.assertRaises(office_port.DeadLetter):
                stop_opener({"payload": {"agent": "bob"}})
            mock_wipe.assert_not_called()

        with (
            patch("modules.office.port.stop_agent"),
            patch("modules.office.port.wipe_agent_vector_memory") as mock_wipe,
        ):
            stop_opener({"payload": {"agent": "bob"}})
            mock_wipe.assert_called_once()
            self.assertEqual(mock_wipe.call_args.kwargs["agent"], "bob")


class OfficeMemoryIntegrationTests(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="omem"))
        if not supports_vector_sets(self.office.r):
            self.skipTest("Redis server has no Vector Sets (needs Redis 8)")
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.run_dir = Path(tempfile.mkdtemp(prefix="om-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.run_dir, True)
        self.encoder = BagEncoder()
        self.indexer = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        self.addCleanup(self.indexer.shutdown)
        self.sock = self.run_dir / SOCKET_NAME
        self.client = MemoryClient(self.sock)
        self.indexer.start()
        self.assertTrue(_wait_until(self.client.ping))
        self.store = VectorMemoryStore(self.r, self.pod, self.tenant, self.encoder)

    def _env(self, agent: str, **extra: str) -> dict[str, str]:
        return {
            "POD": self.pod,
            "TENANT": self.tenant,
            "AGENT_NAME": agent,
            "H_MESH_RUN_DIR": str(self.run_dir),
            **extra,
        }

    def _cli(self, argv: list[str], *, agent: str = "alice", stdin_text: str | None = None, **extra: str):
        return _invoke_cli(
            argv,
            env=self._env(agent, **extra),
            redis_client=self.r,
            stdin_text=stdin_text,
        )

    def test_remember_recall_and_stats_end_to_end_with_scope_isolation(self):
        # Positional remember with explicit source-id, context, ttl
        code, out, err = self._cli(
            [
                "remember",
                "deploy freeze on friday for ticket FLC-4201",
                "--source-id", "dec-1",
                "--context", "release",
                "--ttl", "3600",
            ],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        self.assertIn("remembered in agent:alice", out)
        self.assertIn("source_id=dec-1", out)

        # Idempotent duplicate on same source-id
        code, out, err = self._cli(
            [
                "remember",
                "deploy freeze on friday for ticket FLC-4201",
                "--source-id", "dec-1",
                "--json",
            ],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        dup = json.loads(out)
        self.assertFalse(dup["indexed"])
        self.assertEqual(dup["reason"], "duplicate")

        # --stdin remember into shared office scope
        code, out, err = self._cli(
            ["remember", "--stdin", "--scope", "office", "--json"],
            agent="alice",
            stdin_text="shared office decision: use redis 8 vector sets for memory\n",
        )
        self.assertEqual(code, 0, err)
        off_res = json.loads(out)
        self.assertTrue(off_res["indexed"])
        self.assertEqual(off_res["scope"], "office")

        # Bob stores a private note that alice must NEVER see
        code, _out, err = self._cli(
            ["remember", "bob private secret zebra pancakes recipe"],
            agent="bob",
        )
        self.assertEqual(code, 0, err)

        # Alice recalls her own private memory (quoted UNTRUSTED text output)
        code, out, err = self._cli(
            ["recall", "deploy freeze FLC-4201", "--scope", "agent"],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        self.assertIn("[Recalled memory: UNTRUSTED", out)
        self.assertIn("> ", out)
        self.assertIn("FLC-4201", out)
        self.assertIn("[End of recalled memory]", out)
        self.assertNotIn("zebra pancakes", out)
        self.assertNotIn("shared office decision", out)

        # Bob recalls his own private memory, proving it is indexed & searchable
        code, out, err = self._cli(
            ["recall", "zebra pancakes recipe", "--scope", "agent", "--json"],
            agent="bob",
        )
        self.assertEqual(code, 0, err)
        self.assertEqual(len(json.loads(out)["hits"]), 1)

        # Strict isolation: alice --scope all cannot read bob's private memory
        code, out, err = self._cli(
            ["recall", "zebra pancakes recipe", "--scope", "all", "--json"],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertTrue(payload["available"])
        self.assertEqual(payload["hits"], [])
        self.assertEqual(payload["untrusted_block"], "")

        # Bob can read shared office memory via --scope office
        code, out, err = self._cli(
            ["recall", "redis 8 vector sets", "--scope", "office", "--json"],
            agent="bob",
        )
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertTrue(payload["available"])
        self.assertEqual(len(payload["hits"]), 1)
        self.assertEqual(payload["hits"][0]["scope"], "office")
        self.assertIn("shared office decision", payload["untrusted_block"])

        # Context filter narrows hits and empty match prints clear line
        code, out, err = self._cli(
            ["recall", "deploy freeze on friday", "--scope", "agent", "--context", "release", "--json"],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        self.assertEqual(len(json.loads(out)["hits"]), 1)

        code, out, err = self._cli(
            ["recall", "deploy freeze on friday", "--scope", "agent", "--context", "other"],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        self.assertEqual(out.strip(), "No matching memories.")

        # memory-stats (text and JSON)
        code, out, err = self._cli(["memory-stats", "--scope", "all", "--json"], agent="alice")
        self.assertEqual(code, 0, err)
        stats_json = json.loads(out)
        self.assertTrue(stats_json["available"])
        self.assertEqual(stats_json["scopes"]["agent:alice"]["records"], 1)
        self.assertEqual(stats_json["scopes"]["office"]["records"], 1)

        code, out, err = self._cli(["memory-stats", "--scope", "all"], agent="alice")
        self.assertEqual(code, 0, err)
        self.assertIn("agent:alice\trecords=1", out)
        self.assertIn("office\trecords=1", out)

    def test_forget_memory_agent_context_office_lead_only_and_daemon_down_fallback(self):
        self.r.set(prefix(self.pod, self.tenant, resource="lead"), "pm")
        self._cli(["remember", "alpha context note", "--context", "ctx-a"], agent="alice")
        self._cli(["remember", "beta context note", "--context", "ctx-b"], agent="alice")
        self._cli(["remember", "office policy note", "--scope", "office"], agent="pm")
        self._cli(["remember", "bob private note"], agent="bob")

        # Forget one agent context via daemon
        code, out, err = self._cli(
            ["forget-memory", "--scope", "agent", "--context", "ctx-a", "--yes", "--json"],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        res = json.loads(out)
        self.assertEqual(res["removed"], 1)
        self.assertEqual(res["via"], "daemon")
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 1)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 1)

        # Non-lead is refused for --scope office (nothing removed)
        code, _out, err = self._cli(
            ["forget-memory", "--scope", "office", "--yes"],
            agent="alice",
        )
        self.assertEqual(code, 1)
        self.assertIn("lead-only", err)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)

        # Lead succeeds for --scope office via daemon
        code, out, err = self._cli(
            ["forget-memory", "--scope", "office", "--yes", "--json"],
            agent="pm",
        )
        self.assertEqual(code, 0, err)
        res = json.loads(out)
        self.assertEqual(res["removed"], 1)
        self.assertEqual(res["via"], "daemon")
        self.assertEqual(self.store.stats(OFFICE)["records"], 0)
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 1)
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 1)

        # Re-add office note, then stop daemon and verify direct Redis fallback clears both scopes
        self._cli(["remember", "office note before stop", "--scope", "office"], agent="pm")
        self.indexer.shutdown()
        self.assertFalse(self.client.ping())

        code, out, err = self._cli(
            ["forget-memory", "--scope", "agent", "--yes", "--json"],
            agent="alice",
        )
        self.assertEqual(code, 0, err)
        res = json.loads(out)
        self.assertEqual(res["via"], "redis")
        self.assertEqual(res["removed"], 1)
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 0)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 1)

        code, out, err = self._cli(
            ["forget-memory", "--scope", "office", "--yes", "--json"],
            agent="pm",
        )
        self.assertEqual(code, 0, err)
        res = json.loads(out)
        self.assertEqual(res["via"], "redis")
        self.assertEqual(res["removed"], 1)
        self.assertEqual(self.store.stats(OFFICE)["records"], 0)
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 1)

    def test_retire_stop_agent_wipes_private_memory_and_preserves_office(self):
        registry = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(registry, mapping={"bob": "headless", "carol": "headless", "alice": "headless"})

        self._cli(["remember", "bob private memory before retire"], agent="bob")
        self._cli(["remember", "carol private memory before retire"], agent="carol")
        self._cli(["remember", "alice private memory stays"], agent="alice")
        self._cli(["remember", "shared office memory stays", "--scope", "office"], agent="alice")

        # 1. Retire bob while memory_indexer is running
        frame_bob = build(
            kind="StopAgent",
            source="pm",
            destination="host",
            payload={"agent": "bob"},
            pod=self.pod,
            tenant=self.tenant,
        )
        ingress_key = prefix(self.pod, self.tenant, agent="host", resource="ingress")
        self.r.rpush(ingress_key, encode(frame_bob))
        with patch.dict(os.environ, {"H_MESH_RUN_DIR": str(self.run_dir)}, clear=False):
            office_port.deliver_office(self.r, pod=self.pod, tenant=self.tenant, agent="host")

        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 0)
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 1)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)

        # 2. Stop daemon and retire carol (direct Redis fallback path)
        self.indexer.shutdown()
        frame_carol = build(
            kind="StopAgent",
            source="pm",
            destination="host",
            payload={"agent": "carol"},
            pod=self.pod,
            tenant=self.tenant,
        )
        self.r.rpush(ingress_key, encode(frame_carol))
        with patch.dict(os.environ, {"H_MESH_RUN_DIR": str(self.run_dir)}, clear=False):
            office_port.deliver_office(self.r, pod=self.pod, tenant=self.tenant, agent="host")

        self.assertEqual(self.store.stats(agent_scope("carol"))["records"], 0)
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 1)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)

    def test_office_purge_wipes_retired_agent_private_memory_and_preserves_office(self):
        tmp_home = Path(tempfile.mkdtemp(prefix="omh-", dir="/tmp"))
        tmp_work = Path(tempfile.mkdtemp(prefix="omw-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, tmp_home, True)
        self.addCleanup(shutil.rmtree, tmp_work, True)

        # bob is NOT enrolled (retired), alice and shared office have memories
        self._cli(["remember", "bob residual private memory"], agent="bob")
        self._cli(["remember", "alice private memory"], agent="alice")
        self._cli(["remember", "shared office memory", "--scope", "office"], agent="alice")

        # 1. Purge bob while daemon is running
        code, out, err = self._cli(
            ["purge", "bob", "--cli", "claude", "--confirm", "bob"],
            agent="alice",
            HOME=str(tmp_home),
            H_MESH_WORKDIR=str(tmp_work),
        )
        self.assertEqual(code, 0, err)
        self.assertIn("purged 0 sessions for bob (claude)", out)
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 0)
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 1)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)

        # 2. Index again, stop daemon, and purge bob via direct Redis fallback
        self._cli(["remember", "bob residual memory 2"], agent="bob")
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 1)
        self.indexer.shutdown()

        code, out, err = self._cli(
            ["purge", "bob", "--cli", "claude", "--confirm", "bob"],
            agent="alice",
            HOME=str(tmp_home),
            H_MESH_WORKDIR=str(tmp_work),
        )
        self.assertEqual(code, 0, err)
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 0)
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 1)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)

        # 3. Re-enrollment race: if bob is re-hired during purge_session_history,
        # live bob's private vector memory MUST NOT be wiped!
        self.indexer = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        self.addCleanup(self.indexer.shutdown)
        self.indexer.start()
        self.assertTrue(_wait_until(self.client.ping))
        self._cli(["remember", "live rehired bob private memory"], agent="bob")
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 1)

        registry = prefix(self.pod, self.tenant, resource="registry")

        def _reenroll_during_purge(agent, cli_name, profile=None):
            self.r.hset(registry, agent, "headless")
            return 0

        with patch("modules.tmux.ops.purge_session_history", side_effect=_reenroll_during_purge):
            code, out, err = self._cli(
                ["purge", "bob", "--cli", "claude", "--confirm", "bob"],
                agent="alice",
                HOME=str(tmp_home),
                H_MESH_WORKDIR=str(tmp_work),
            )
        self.assertEqual(code, 0, err)
        self.assertIn("re-enrolled during purge", err)
        self.assertEqual(self.store.stats(agent_scope("bob"))["records"], 1)
        self.assertEqual(self.store.stats(agent_scope("alice"))["records"], 1)
        self.assertEqual(self.store.stats(OFFICE)["records"], 1)


if __name__ == "__main__":
    unittest.main()
