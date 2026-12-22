"""Tests for interactive tmux context monitor (`h-agent session info`),
symlink-safe transcript extraction, opt-in clean rollover, reconciler
`tmux.fresh-session` handling, Watchdog isolation, and REST API `context` field.
"""

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import parse as parse_envelope
from core.keys import prefix
from lib.board_interaction import serialize_ticket
from lib.redis_features import supports_vector_sets
from lib.vector_memory import SOCKET_NAME, MemoryClient
from modules.api.server import ApiSettings, create_app
from modules.tmux import context_monitor as cm
from modules.tmux.reconciler import TmuxReconciler
from modules.watchdog.service import Watchdog
from services.memory_indexer import MemoryIndexer
from _office_redis_helper import isolated_office_redis
from test_api import request as api_request
from test_vector_memory import BagEncoder


def _wait_until(predicate, timeout=8.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def _http_get(app, path: str, token: str):
    return api_request(app, "GET", path, token=token)


class ContextMonitorUnitTests(unittest.TestCase):
    def test_probe_session_context_parsing_and_error_handling(self):
        valid_claude = {
            "session_id": "abc123def456",
            "context_tokens": 42000,
            "estimated": False,
            "observed_at": "2026-12-22T18:00:00Z",
        }
        proc = subprocess.CompletedProcess(["h-agent"], 0, stdout=json.dumps(valid_claude), stderr="")
        with patch("modules.tmux.context_monitor.subprocess.run", return_value=proc) as mock_run:
            res = cm.probe_session_context("claude", "/work/alice", account="work", pid=1234)
        self.assertEqual(res, valid_claude)
        argv = mock_run.call_args.args[0]
        self.assertEqual(
            argv,
            ["h-agent", "session", "info", "claude", "--cwd", "/work/alice", "--account", "work", "--pid", "1234", "--json"],
        )

        # Valid agy response with step_index
        valid_agy = {
            "session_id": "agy-sess-1",
            "context_tokens": 18500,
            "estimated": True,
            "observed_at": "2026-12-22T18:01:00Z",
            "step_index": 7,
        }
        proc_agy = subprocess.CompletedProcess(["h-agent"], 0, stdout=json.dumps(valid_agy), stderr="")
        with patch("modules.tmux.context_monitor.subprocess.run", return_value=proc_agy):
            res_agy = cm.probe_session_context("agy", "/work/alice")
        self.assertEqual(res_agy, valid_agy)

        # Unsupported CLI or bad args return None without invoking subprocess
        with patch("modules.tmux.context_monitor.subprocess.run") as mock_run:
            self.assertIsNone(cm.probe_session_context("bash", "/work/alice"))
            self.assertIsNone(cm.probe_session_context("claude", "/work/alice", account="--flag"))
            self.assertIsNone(cm.probe_session_context("claude", "/work/alice", pid=True))
            self.assertIsNone(cm.probe_session_context("claude", "/work/alice", pid=0))
            mock_run.assert_not_called()

        # Non-zero exit (old h-agent), timeout, OSError -> None
        with patch(
            "modules.tmux.context_monitor.subprocess.run",
            return_value=subprocess.CompletedProcess(["h-agent"], 2, stdout="", stderr="unknown command"),
        ):
            self.assertIsNone(cm.probe_session_context("claude", "/work/alice"))

        with patch(
            "modules.tmux.context_monitor.subprocess.run",
            side_effect=subprocess.TimeoutExpired(["h-agent"], 5.0),
        ):
            self.assertIsNone(cm.probe_session_context("claude", "/work/alice"))

        with patch("modules.tmux.context_monitor.subprocess.run", side_effect=FileNotFoundError("no h-agent")):
            self.assertIsNone(cm.probe_session_context("claude", "/work/alice"))

        # Malformed JSON and rejected payloads -> None
        bad_outputs = [
            "{not json",
            "[]",
            json.dumps({**valid_claude, "reason": "not_found"}),
            json.dumps({**valid_claude, "reason": "ambiguous"}),
            json.dumps({**valid_claude, "reason": "unavailable"}),
            json.dumps({**valid_claude, "context_tokens": None}),
            json.dumps({**valid_claude, "context_tokens": 0}),
            json.dumps({**valid_claude, "context_tokens": True}),
            json.dumps({**valid_claude, "estimated": "false"}),
            json.dumps({**valid_claude, "session_id": ""}),
            json.dumps({**valid_claude, "step_index": -1}),
            json.dumps({**valid_claude, "step_index": False}),
        ]
        for raw in bad_outputs:
            with self.subTest(raw=raw):
                p = subprocess.CompletedProcess(["h-agent"], 0, stdout=raw, stderr="")
                with patch("modules.tmux.context_monitor.subprocess.run", return_value=p):
                    self.assertIsNone(cm.probe_session_context("claude", "/work/alice"))

    def test_transcript_extraction_claude_codex_agy_grok_and_symlink_safety(self):
        tmp = Path(tempfile.mkdtemp(prefix="cm-ext-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, tmp, True)
        cwd = "/work/alice"

        # 1. Claude transcript (filters sidechain, synthetic, API error, pure tool_result/tool_use)
        claude_dir = tmp / ".claude" / "projects" / cwd.replace("/", "-")
        claude_dir.mkdir(parents=True)
        claude_file = claude_dir / "sess1234567890ab.jsonl"
        claude_rows = [
            {"type": "user", "timestamp": "2026-12-22T18:00:00Z", "message": {"content": "Check deploy window FLC-101"}},
            {"type": "assistant", "timestamp": "2026-12-22T18:00:02Z", "message": {"content": [{"type": "tool_use", "name": "Bash"}]}},
            {"type": "user", "timestamp": "2026-12-22T18:00:03Z", "message": {"content": [{"type": "tool_result", "content": "ok"}]}},
            {"type": "assistant", "timestamp": "2026-12-22T18:00:04Z", "isSidechain": True, "message": {"content": "ignore sidechain"}},
            {"type": "assistant", "timestamp": "2026-12-22T18:00:05Z", "isApiErrorMessage": True, "message": {"content": "ignore api error"}},
            {"type": "assistant", "timestamp": "2026-12-22T18:00:05Z", "message": {"model": "<synthetic>", "content": "ignore synthetic"}},
            {"type": "assistant", "timestamp": "2026-12-22T18:00:06Z", "message": {"content": [{"type": "text", "text": "Deploy freeze starts Friday for FLC-101."}]}},
        ]
        claude_file.write_text("\n".join(json.dumps(r) for r in claude_rows) + "\n", encoding="utf-8")
        with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(tmp / "xdg")}, clear=False):
            exchanges = cm.extract_session_exchanges("claude", cwd, "sess1234567890ab", home_dir=tmp)
        self.assertEqual(len(exchanges), 1)
        self.assertEqual(exchanges[0]["source_id"], "tmux-sess12345678-0")
        self.assertIn("Check deploy window FLC-101", exchanges[0]["text"])
        self.assertIn("Deploy freeze starts Friday for FLC-101.", exchanges[0]["text"])
        self.assertNotIn("ignore sidechain", exchanges[0]["text"])
        self.assertNotIn("ignore api error", exchanges[0]["text"])
        self.assertNotIn("ignore synthetic", exchanges[0]["text"])

        # 2. Codex transcript (skips initial # AGENTS.md bootstrap prompt)
        codex_dir = tmp / ".codex" / "sessions" / "2026" / "12" / "22"
        codex_dir.mkdir(parents=True)
        codex_file = codex_dir / "rollout-2026-12-22T18-00-00-codexsess9999.jsonl"
        codex_rows = [
            {"type": "session_meta", "payload": {"cwd": cwd}},
            {"type": "response_item", "timestamp": "2026-12-22T18:00:00Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "# AGENTS.md instructions for /work/alice"}]}},
            {"type": "response_item", "timestamp": "2026-12-22T18:00:01Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Summarize Redis 8 migration"}]}},
            {"type": "response_item", "timestamp": "2026-12-22T18:00:05Z", "payload": {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Vector sets enabled on Redis 8.2."}]}},
        ]
        codex_file.write_text("\n".join(json.dumps(r) for r in codex_rows) + "\n", encoding="utf-8")
        with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(tmp / "xdg")}, clear=False):
            cx = cm.extract_session_exchanges("codex", cwd, "codexsess9999", home_dir=tmp)
            cx_wrong_cwd = cm.extract_session_exchanges("codex", "/work/other", "codexsess9999", home_dir=tmp)
        self.assertEqual(len(cx), 1)
        self.assertIn("Summarize Redis 8 migration", cx[0]["text"])
        self.assertIn("Vector sets enabled on Redis 8.2.", cx[0]["text"])
        self.assertNotIn("# AGENTS.md", cx[0]["text"])
        self.assertEqual(cx_wrong_cwd, [])

        # 3. agy transcript
        agy_log = tmp / ".gemini" / "antigravity-cli" / "brain" / "agysess0001" / ".system_generated" / "logs" / "transcript.jsonl"
        agy_log.parent.mkdir(parents=True)
        agy_rows = [
            {"type": "USER_INPUT", "timestamp": "2026-12-22T18:00:00Z", "userInput": {"userResponse": "Inspect BGP peering"}},
            {"type": "PLANNER_RESPONSE", "timestamp": "2026-12-22T18:00:04Z", "plannerResponse": {"response": "BGP session 65001 is established."}},
        ]
        agy_log.write_text("\n".join(json.dumps(r) for r in agy_rows) + "\n", encoding="utf-8")
        ag = cm.extract_session_exchanges("agy", cwd, "agysess0001", home_dir=tmp)
        self.assertEqual(len(ag), 1)
        self.assertIn("Inspect BGP peering", ag[0]["text"])
        self.assertIn("BGP session 65001 is established.", ag[0]["text"])

        # 4. Grok returns []
        self.assertEqual(cm.extract_session_exchanges("grok", cwd, "groksess1", home_dir=tmp), [])

        # 5. Symlink & traversal & FIFO rejection
        secret = tmp / "secret.jsonl"
        secret.write_text(claude_file.read_text(encoding="utf-8"), encoding="utf-8")
        link_file = claude_dir / "symtest12345.jsonl"
        link_file.symlink_to(secret)
        fifo_file = claude_dir / "fifotest1234.jsonl"
        os.mkfifo(fifo_file)
        with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(tmp / "xdg")}, clear=False):
            self.assertEqual(cm.extract_session_exchanges("claude", cwd, "symtest12345", home_dir=tmp), [])
            self.assertEqual(cm.extract_session_exchanges("claude", cwd, "fifotest1234", home_dir=tmp), [])
            self.assertEqual(cm.extract_session_exchanges("claude", cwd, "../secret", home_dir=tmp), [])

    def test_rollover_watermark_eligibility(self):
        now = datetime(2026, 12, 22, 18, 10, 0, tzinfo=timezone.utc)
        fresh_idle = now - timedelta(seconds=20)
        long_idle = now - timedelta(seconds=180)

        # parse_rollover_tokens
        for raw in (None, "", "0", "999", "-100", "abc"):
            self.assertIsNone(cm.parse_rollover_tokens(raw), raw)
        self.assertEqual(cm.parse_rollover_tokens("100000"), 100000)

        # Disabled when unset or < 1000
        self.assertIsNone(cm.evaluate_rollover(
            context_tokens=200000, rollover_tokens=None, presence_state="idle",
            presence_since=long_idle, ingress_depth=0, paused=False, has_doing_ticket=False, now=now,
        ))
        self.assertIsNone(cm.evaluate_rollover(
            context_tokens=200000, rollover_tokens=500, presence_state="idle",
            presence_since=long_idle, ingress_depth=0, paused=False, has_doing_ticket=False, now=now,
        ))

        # Never eligible while working, unknown, paused, or ingress non-empty
        for kwargs in (
            {"presence_state": "working"},
            {"presence_state": "unknown"},
            {"paused": True},
            {"ingress_depth": 1},
        ):
            params = {
                "context_tokens": 120000, "rollover_tokens": 100000, "presence_state": "idle",
                "presence_since": long_idle, "ingress_depth": 0, "paused": False,
                "has_doing_ticket": False, "now": now, **kwargs,
            }
            self.assertIsNone(cm.evaluate_rollover(**params), kwargs)

        # Below soft watermark (75k)
        self.assertIsNone(cm.evaluate_rollover(
            context_tokens=74999, rollover_tokens=100000, presence_state="idle",
            presence_since=long_idle, ingress_depth=0, paused=False, has_doing_ticket=False, now=now,
        ))

        # Soft watermark: clean post-done boundary (no doing ticket) triggers immediately
        self.assertEqual(cm.evaluate_rollover(
            context_tokens=75000, rollover_tokens=100000, presence_state="idle",
            presence_since=fresh_idle, ingress_depth=0, paused=False, has_doing_ticket=False, now=now,
        ), "soft")

        # Soft watermark with open doing ticket waits for soft_idle_seconds
        self.assertIsNone(cm.evaluate_rollover(
            context_tokens=80000, rollover_tokens=100000, presence_state="idle",
            presence_since=fresh_idle, ingress_depth=0, paused=False, has_doing_ticket=True, now=now,
            soft_idle_seconds=120,
        ))
        self.assertEqual(cm.evaluate_rollover(
            context_tokens=80000, rollover_tokens=100000, presence_state="idle",
            presence_since=long_idle, ingress_depth=0, paused=False, has_doing_ticket=True, now=now,
            soft_idle_seconds=120,
        ), "soft")

        # Hard watermark triggers immediately when idle even with open doing ticket and short idle
        self.assertEqual(cm.evaluate_rollover(
            context_tokens=100000, rollover_tokens=100000, presence_state="idle",
            presence_since=fresh_idle, ingress_depth=0, paused=False, has_doing_ticket=True, now=now,
        ), "hard")

    def test_watchdog_poll_context_isolates_errors(self):
        broken_monitor = MagicMock()
        broken_monitor.tick.side_effect = RuntimeError("probe exploded")
        wd = Watchdog(object(), pod="p", tenant="t", session_name="s", context_monitor=broken_monitor)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            res = wd.poll_context()
        self.assertEqual(res, {})
        record = json.loads(buf.getvalue().strip())
        self.assertEqual(record["job"], "context_monitor")
        self.assertEqual(record["reason"], "external-error")


class ContextMonitorIntegrationTests(unittest.TestCase):
    def setUp(self):
        if not os.environ.get("REDIS_URL"):
            self.skipTest("REDIS_URL not set")
        self.office = self.enterContext(isolated_office_redis(tenant_prefix="cm"))
        if not supports_vector_sets(self.office.r):
            self.skipTest("Redis server has no Vector Sets (needs Redis 8)")
        self.r, self.pod, self.tenant = self.office.r, self.office.pod, self.office.tenant
        self.run_dir = Path(tempfile.mkdtemp(prefix="cm-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.run_dir, True)
        self.home_dir = Path(tempfile.mkdtemp(prefix="cmh-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.home_dir, True)
        self.work_dir = Path(tempfile.mkdtemp(prefix="cmw-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.work_dir, True)
        self.encoder = BagEncoder()
        self.indexer = MemoryIndexer(self.r, self.pod, self.tenant, self.run_dir, encoder=self.encoder)
        self.addCleanup(self.indexer.shutdown)
        self.client = MemoryClient(self.run_dir / SOCKET_NAME)
        self.indexer.start()
        self.assertTrue(_wait_until(self.client.ping))

    def test_redis_context_snapshot_dedup_and_api_endpoints(self):
        registry = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(registry, mapping={"alice": "tmux", "bob": "tmux", "carol": "headless"})
        self.r.set(prefix(self.pod, self.tenant, "alice", "launch"), "agy")
        self.r.set(prefix(self.pod, self.tenant, "bob", "launch"), "claude")
        self.r.set(prefix(self.pod, self.tenant, "carol", "launch"), "claude")

        reading1 = {
            "session_id": "agy-s1",
            "context_tokens": 24000,
            "estimated": True,
            "observed_at": "2026-12-22T18:05:00Z",
            "step_index": 3,
        }
        self.assertTrue(cm.write_agent_context(self.r, self.pod, self.tenant, "alice", reading1))
        # Unchanged poll is deduplicated (returns False)
        self.assertFalse(cm.write_agent_context(self.r, self.pod, self.tenant, "alice", reading1))
        # Changed step_index writes a new snapshot
        reading2 = {**reading1, "context_tokens": 31000, "step_index": 4}
        self.assertTrue(cm.write_agent_context(self.r, self.pod, self.tenant, "alice", reading2))

        # Malformed bytes in bob's context key degrade safely to None (no 500)
        self.r.set(prefix(self.pod, self.tenant, "bob", "context"), b"\xff\xfe{bad")

        token = "test-api-token-123456"
        app = create_app(
            settings=ApiSettings(pod=self.pod, tenant=self.tenant, api_token=token),
            redis_client=self.r,
        )
        status, body = _http_get(app, "/agents", token)
        self.assertEqual(status, 200)
        details = {item["agent"]: item for item in body["agent_details"]}
        self.assertEqual(details["alice"]["context"], reading2)
        self.assertIsNone(details["bob"]["context"])
        self.assertIsNone(details["carol"]["context"])

        st_a, detail_a = _http_get(app, "/agents/alice", token)
        self.assertEqual(st_a, 200)
        self.assertEqual(detail_a["context"], reading2)

        st_b, detail_b = _http_get(app, "/agents/bob", token)
        self.assertEqual(st_b, 200)
        self.assertIsNone(detail_b["context"])

        st_c, detail_c = _http_get(app, "/agents/carol", token)
        self.assertEqual(st_c, 200)
        self.assertIsNone(detail_c["context"])

    def test_full_rollover_sequence_and_abort_guards(self):
        registry = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(registry, mapping={"alice": "tmux", "grokker": "tmux"})
        self.r.set(prefix(self.pod, self.tenant, "alice", "launch"), "claude")
        self.r.set(prefix(self.pod, self.tenant, "grokker", "launch"), "grok")
        self.r.hset(prefix(self.pod, self.tenant, "alice", "presence"), mapping={"state": "idle", "since": "2026-12-22T18:00:00Z"})
        self.r.hset(prefix(self.pod, self.tenant, "grokker", "presence"), mapping={"state": "idle", "since": "2026-12-22T18:00:00Z"})

        # Open doing ticket for alice with 4 notes (handoff must keep the 3 newest)
        ticket = {
            "v": 1,
            "id": "abcdef0123456789abcdef0123456789",
            "title": "Migrate vector memory",
            "description": "Rollout plan",
            "created_by": "pm",
            "status": "doing",
            "created_ts": "2026-12-22T17:00:00Z",
            "started_ts": "2026-12-22T17:05:00Z",
            "notes": [
                {"ts": f"2026-12-22T17:1{idx}:00Z", "by": "alice", "text": f"note-{idx} progress"}
                for idx in range(1, 5)
            ],
        }
        self.r.rpush(prefix(self.pod, self.tenant, "alice", "tasks.doing"), serialize_ticket(ticket))

        cwd = str(self.work_dir / "alice")
        Path(cwd).mkdir(parents=True)
        claude_dir = self.home_dir / ".claude" / "projects" / cwd.replace("/", "-")
        claude_dir.mkdir(parents=True)
        session_id = "rollover0011223344"
        transcript = claude_dir / f"{session_id}.jsonl"
        rows = [
            {"type": "user", "timestamp": "2026-12-22T18:00:01Z", "message": {"content": "Investigate BGP route leak ticket FLC-9001"}},
            {"type": "assistant", "timestamp": "2026-12-22T18:00:05Z", "message": {"content": [{"type": "text", "text": "Confirmed prefix filter fix for FLC-9001 on edge router."}]}},
        ]
        transcript.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

        reading = {
            "session_id": session_id,
            "context_tokens": 110000,
            "estimated": False,
            "observed_at": "2026-12-22T18:05:00Z",
        }

        # 1. Grok (empty transcript) aborts cleanly without respawning
        with patch("modules.tmux.ops.run_tmux") as mock_tmux:
            res_grok = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="grokker",
                session_name="s", reading=reading, cli="grok", cwd=str(self.work_dir / "grokker"),
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertEqual(res_grok, {"rolled": False, "reason": "empty_transcript"})
        mock_tmux.assert_not_called()
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "grokker", cm.FRESH_SESSION_RESOURCE)))

        # 2. Unavailable memory_indexer aborts cleanly without respawning
        empty_run_dir = Path(tempfile.mkdtemp(prefix="cm-empty-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, empty_run_dir, True)
        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg")}, clear=False),
            patch("modules.tmux.ops.run_tmux") as mock_tmux,
        ):
            res_down = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="s", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=empty_run_dir,
            )
        self.assertFalse(res_down["rolled"])
        self.assertEqual(res_down["reason"], "index_failed")
        mock_tmux.assert_not_called()
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))

        # 3. Full rollover with real MemoryIndexer + Redis 8.2
        respawn_calls: list[tuple] = []

        def _fake_tmux(*args, **kwargs):
            respawn_calls.append((args, kwargs))
            return 0, "", ""

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg")}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_fake_tmux),
        ):
            res_ok = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertTrue(res_ok["rolled"], res_ok)
        self.assertEqual(res_ok["exchanges"], 1)
        self.assertTrue(res_ok["handoff_sent"])

        # Indexed into real Redis 8.2 vector memory under agent:alice
        hits = self.client.recall("BGP route leak FLC-9001", scopes=[{"scope": "agent", "agent": "alice"}])
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["source"], "tmux-rollover")
        self.assertEqual(hits[0]["session_id"], session_id)
        self.assertIn("FLC-9001", hits[0]["text"])

        # Markers set
        self.assertEqual(
            self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)).decode(),
            session_id,
        )
        self.assertEqual(
            self.r.get(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE)).decode(),
            session_id,
        )

        # Respawn invoked with -k and resume=False (no --continue)
        self.assertEqual(len(respawn_calls), 1)
        tmux_args = list(respawn_calls[0][0])
        self.assertEqual(tmux_args[:6], ["respawn-pane", "-k", "-t", "office-sess:alice", "-c", cwd])
        self.assertNotIn("--continue", tmux_args)
        self.assertIn("claude", tmux_args)

        # Handoff queued on alice's ingress with doing ticket, 3 newest notes, and recall hint
        raw_ingress = self.r.lrange(prefix(self.pod, self.tenant, "alice", "ingress"), 0, -1)
        self.assertEqual(len(raw_ingress), 1)
        env = parse_envelope(raw_ingress[0].decode("utf-8"))
        text = env["payload"]["text"]
        self.assertIn("Migrate vector memory", text)
        self.assertIn(ticket["id"][:8], text)
        self.assertNotIn("note-1 progress", text)
        self.assertIn("note-2 progress", text)
        self.assertIn("note-3 progress", text)
        self.assertIn("note-4 progress", text)
        self.assertIn('recall "<query>"', text)

        # 4. Duplicate rollover of the same session_id is blocked
        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg")}, clear=False),
            patch("modules.tmux.ops.run_tmux") as mock_tmux,
        ):
            res_dup = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertEqual(res_dup, {"rolled": False, "reason": "already_rolled"})
        mock_tmux.assert_not_called()

    def test_reconciler_honors_fresh_session_marker_and_clears_on_rotation(self):
        registry = prefix(self.pod, self.tenant, resource="registry")
        self.r.hset(registry, "alice", "tmux")
        self.r.set(prefix(self.pod, self.tenant, "alice", "launch"), "claude")
        self.r.set(prefix(self.pod, self.tenant, "alice", "resume"), "1")
        self.r.set(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE), "old-sess-1")

        reconciler = TmuxReconciler(self.pod, self.tenant, os.environ["REDIS_URL"], session_name="test-sess")
        created_resumes: list[bool | None] = []

        def _capture_create(r, agent_name, **kwargs):
            created_resumes.append(kwargs.get("resume"))
            return True

        with (
            patch.object(reconciler, "get_windows", side_effect=[{"__init__"}, {"__init__"}, {"__init__", "alice"}, {"__init__", "alice"}]),
            patch.object(reconciler, "ensure_server_and_session"),
            patch.object(reconciler, "create_window", side_effect=_capture_create),
            patch.object(reconciler, "_migrate_guides"),
            patch.object(reconciler, "_sync_run_windows"),
            patch.object(reconciler, "kill_window", return_value=True),
        ):
            reconciler.reconcile_once(self.r)

        # Fresh session marker overrides resume=1 -> resume=False
        self.assertEqual(created_resumes, [False])

        # Observing the SAME rolled-over session_id keeps the marker intact
        self.assertFalse(cm.clear_fresh_session_if_rotated(self.r, self.pod, self.tenant, "alice", "old-sess-1"))
        self.assertIsNotNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))

        # Observing a NEW session_id clears the marker
        self.assertTrue(cm.clear_fresh_session_if_rotated(self.r, self.pod, self.tenant, "alice", "new-sess-2"))
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))


if __name__ == "__main__":
    unittest.main()
