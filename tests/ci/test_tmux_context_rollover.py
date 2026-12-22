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
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import build as build_envelope, encode as encode_envelope, parse as parse_envelope
from core.keys import delivery_lock_key, incarnation_key, prefix
from lib.agentlifecycle.lifecycle import stop_agent
from lib.board_interaction import serialize_ticket
from lib.redis_features import supports_vector_sets
from lib.vector_memory import SOCKET_NAME, MemoryClient
from modules.api.server import ApiSettings, create_app
from modules.office import port as office_port
from modules.tmux import context_monitor as cm
from modules.tmux.reconciler import TmuxReconciler
from modules.watchdog.activity import ActivityTailer
from modules.watchdog.service import Watchdog
from services.memory_indexer import MemoryIndexer
from _office_redis_helper import isolated_office_redis
from test_api import request as api_request
from test_vector_memory import BagEncoder
import redis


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
            json.dumps({**valid_claude, "reason": []}),
            json.dumps({**valid_claude, "reason": 123}),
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
        cwd = "/work/alice_v2.0"

        # 1. Claude transcript (non-alnum slugging, cwd & sessionId check, filters sidechain/synthetic/errors)
        claude_slug = "-work-alice-v2-0"
        claude_dir = tmp / ".claude" / "projects" / claude_slug
        claude_dir.mkdir(parents=True)
        claude_file = claude_dir / "sess1234567890ab.jsonl"
        claude_rows = [
            {"type": "user", "cwd": cwd, "sessionId": "sess1234567890ab", "timestamp": "2026-12-22T18:00:00Z", "message": {"content": "Check deploy window FLC-101"}},
            {"type": "assistant", "cwd": cwd, "sessionId": "sess1234567890ab", "timestamp": "2026-12-22T18:00:02Z", "message": {"content": [{"type": "tool_use", "name": "Bash"}]}},
            {"type": "user", "cwd": cwd, "sessionId": "sess1234567890ab", "timestamp": "2026-12-22T18:00:03Z", "message": {"content": [{"type": "tool_result", "content": "ok"}]}},
            {"type": "assistant", "cwd": cwd, "sessionId": "sess1234567890ab", "timestamp": "2026-12-22T18:00:04Z", "isSidechain": True, "message": {"content": "ignore sidechain"}},
            {"type": "assistant", "cwd": cwd, "sessionId": "sess1234567890ab", "timestamp": "2026-12-22T18:00:05Z", "isApiErrorMessage": True, "message": {"content": "ignore api error"}},
            {"type": "assistant", "cwd": cwd, "sessionId": "sess1234567890ab", "timestamp": "2026-12-22T18:00:05Z", "message": {"model": "<synthetic>", "content": "ignore synthetic"}},
            {"type": "assistant", "cwd": cwd, "sessionId": "sess1234567890ab", "timestamp": "2026-12-22T18:00:06Z", "message": {"content": [{"type": "text", "text": "Deploy freeze starts Friday for FLC-101."}]}},
        ]
        claude_file.write_text("\n".join(json.dumps(r) for r in claude_rows) + "\n", encoding="utf-8")
        with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(tmp / "xdg")}, clear=False):
            exchanges = cm.extract_session_exchanges("claude", cwd, "sess1234567890ab", home_dir=tmp)
            # Non-absolute cwd and unsafe profile rejected
            self.assertEqual(cm.extract_session_exchanges("claude", "relative/path", "sess1234567890ab", home_dir=tmp), [])
            self.assertEqual(cm.extract_session_exchanges("claude", cwd, "sess1234567890ab", profile="../evil", home_dir=tmp), [])
            # Wrong sessionId inside file rejected
            wrong_sid = claude_dir / "wrongsid0001.jsonl"
            wrong_sid.write_text(claude_file.read_text(encoding="utf-8"), encoding="utf-8")
            self.assertEqual(cm.extract_session_exchanges("claude", cwd, "wrongsid0001", home_dir=tmp), [])
        self.assertEqual(len(exchanges), 1)
        self.assertRegex(exchanges[0]["source_id"], r"^tx-[0-9a-f]{24}$")
        self.assertIn("Check deploy window FLC-101", exchanges[0]["text"])
        self.assertIn("Deploy freeze starts Friday for FLC-101.", exchanges[0]["text"])
        self.assertNotIn("ignore sidechain", exchanges[0]["text"])
        self.assertNotIn("ignore api error", exchanges[0]["text"])
        self.assertNotIn("ignore synthetic", exchanges[0]["text"])

        # Claude >200-char slug prefix handling (matches slug[:200] + "*") & ambiguity rejection
        long_cwd = "/" + "/".join(["segment1234567890"] * 14)
        long_prefix = cm._CLAUDE_SLUG_RE.sub("-", long_cwd)[:200]
        long_dir1 = tmp / ".claude" / "projects" / f"{long_prefix}hash1"
        long_dir1.mkdir(parents=True)
        long_rows = [
            {"type": "user", "cwd": long_cwd, "sessionId": "longsess001", "timestamp": "2026-12-22T18:00:00Z", "message": {"content": "Long path prompt"}},
            {"type": "assistant", "cwd": long_cwd, "sessionId": "longsess001", "timestamp": "2026-12-22T18:00:01Z", "message": {"content": [{"type": "text", "text": "Long path reply"}]}},
        ]
        (long_dir1 / "longsess001.jsonl").write_text("\n".join(json.dumps(r) for r in long_rows) + "\n", encoding="utf-8")
        # Split cwd/sessionId across two unrelated rows (never paired on the same row) -> []
        split_file = claude_dir / "splitsess0001.jsonl"
        split_rows = [
            {"type": "user", "cwd": cwd, "timestamp": "2026-12-22T18:00:00Z", "message": {"content": "Only cwd here"}},
            {"type": "assistant", "sessionId": "splitsess0001", "timestamp": "2026-12-22T18:00:01Z", "message": {"content": "Only sessionId here"}},
        ]
        split_file.write_text("\n".join(json.dumps(r) for r in split_rows) + "\n", encoding="utf-8")
        with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(tmp / "xdg")}, clear=False):
            self.assertEqual(len(cm.extract_session_exchanges("claude", long_cwd, "longsess001", home_dir=tmp)), 1)
            self.assertEqual(cm.extract_session_exchanges("claude", cwd, "splitsess0001", home_dir=tmp), [])
            # Adding a second matching >200-char prefix dir makes it ambiguous -> []
            (tmp / ".claude" / "projects" / f"{long_prefix}hash2").mkdir(parents=True)
            self.assertEqual(cm.extract_session_exchanges("claude", long_cwd, "longsess001", home_dir=tmp), [])

        # Collision-free (same 12-char session prefix -> distinct source_id) & tail-invariant across 8 MiB tail shift
        same_prefix_file = claude_dir / "sess1234567890cd.jsonl"
        same_prefix_rows = [{**r, "sessionId": "sess1234567890cd"} for r in claude_rows]
        same_prefix_file.write_text("\n".join(json.dumps(r) for r in same_prefix_rows) + "\n", encoding="utf-8")
        tail_file = claude_dir / "tailshift0001.jsonl"
        tail_rows = [
            {"type": "user", "cwd": cwd, "sessionId": "tailshift0001", "timestamp": "2026-12-22T18:00:00Z", "message": {"content": "Identical prompt"}},
            {"type": "assistant", "cwd": cwd, "sessionId": "tailshift0001", "timestamp": "2026-12-22T18:00:01Z", "message": {"content": "Identical reply"}},
            {"type": "user", "cwd": cwd, "sessionId": "tailshift0001", "timestamp": "2026-12-22T18:00:02Z", "message": {"content": "Identical prompt"}},
            {"type": "assistant", "cwd": cwd, "sessionId": "tailshift0001", "timestamp": "2026-12-22T18:00:03Z", "message": {"content": "Identical reply"}},
            {"type": "user", "cwd": cwd, "sessionId": "tailshift0001", "timestamp": "2026-12-22T18:00:04Z", "message": {"content": "Identical prompt"}},
            {"type": "assistant", "cwd": cwd, "sessionId": "tailshift0001", "timestamp": "2026-12-22T18:00:05Z", "message": {"content": "Identical reply"}},
        ]
        tail_bytes = ("\n".join(json.dumps(r) for r in tail_rows) + "\n").encode("utf-8")
        tail_file.write_bytes(tail_bytes)
        first_pair_bytes = ("\n".join(json.dumps(r) for r in tail_rows[:2]) + "\n").encode("utf-8")
        # Tail window drops the first identical exchange while retaining the 2nd & 3rd intact.
        tail_window = len(tail_bytes) - len(first_pair_bytes) + 10
        with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(tmp / "xdg")}, clear=False):
            other_ex = cm.extract_session_exchanges("claude", cwd, "sess1234567890cd", home_dir=tmp)
            full_ex = cm.extract_session_exchanges("claude", cwd, "tailshift0001", home_dir=tmp)
            shifted_ex = cm.extract_session_exchanges("claude", cwd, "tailshift0001", home_dir=tmp, max_bytes=tail_window)
        self.assertNotEqual(exchanges[0]["source_id"], other_ex[0]["source_id"])
        self.assertEqual(len(full_ex), 3)
        self.assertEqual(len({e["source_id"] for e in full_ex}), 3)
        self.assertEqual(len(shifted_ex), 2)
        self.assertEqual(full_ex[1]["source_id"], shifted_ex[0]["source_id"])
        self.assertEqual(full_ex[2]["source_id"], shifted_ex[1]["source_id"])

        # 2. Codex transcript (verifies first-line session_meta even when tail-truncated, rejects wrong source/ambiguous)
        codex_dir = tmp / ".codex" / "sessions" / "2026" / "12" / "22"
        codex_dir.mkdir(parents=True)
        codex_file = codex_dir / "rollout-2026-12-22T18-00-00-codexsess9999.jsonl"
        codex_rows = [
            {"type": "session_meta", "payload": {"id": "codexsess9999", "cwd": cwd, "source": "cli"}},
            {"type": "response_item", "timestamp": "2026-12-22T18:00:00Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "# AGENTS.md instructions for /work/alice"}]}},
            {"type": "response_item", "timestamp": "2026-12-22T18:00:00Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Padding turn " + ("x" * 600)}]}},
            {"type": "response_item", "timestamp": "2026-12-22T18:00:01Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Summarize Redis 8 migration"}]}},
            {"type": "response_item", "timestamp": "2026-12-22T18:00:05Z", "payload": {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Vector sets enabled on Redis 8.2."}]}},
        ]
        codex_file.write_text("\n".join(json.dumps(r) for r in codex_rows) + "\n", encoding="utf-8")
        with patch.dict(os.environ, {"XDG_CONFIG_HOME": str(tmp / "xdg")}, clear=False):
            cx = cm.extract_session_exchanges("codex", cwd, "codexsess9999", home_dir=tmp)
            # Even when file > max_bytes, header is still verified from offset 0 before tail-seeking!
            cx_tail = cm.extract_session_exchanges("codex", cwd, "codexsess9999", home_dir=tmp, max_bytes=500)
            cx_wrong_cwd = cm.extract_session_exchanges("codex", "/work/other", "codexsess9999", home_dir=tmp)
            # Non-cli source rejected
            non_cli_file = codex_dir / "rollout-2026-12-22T18-00-00-codexnoncli.jsonl"
            non_cli_rows = [{"type": "session_meta", "payload": {"id": "codexnoncli", "cwd": cwd, "source": "exec"}}, *codex_rows[3:]]
            non_cli_file.write_text("\n".join(json.dumps(r) for r in non_cli_rows) + "\n", encoding="utf-8")
            self.assertEqual(cm.extract_session_exchanges("codex", cwd, "codexnoncli", home_dir=tmp), [])
            # Ambiguous second rollout file for same session_id rejected
            dup_dir = tmp / ".codex" / "sessions" / "2026" / "12" / "23"
            dup_dir.mkdir(parents=True)
            (dup_dir / "rollout-2026-12-23T18-00-00-codexsess9999.jsonl").write_text(codex_file.read_text(encoding="utf-8"), encoding="utf-8")
            self.assertEqual(cm.extract_session_exchanges("codex", cwd, "codexsess9999", home_dir=tmp), [])
        self.assertEqual(len(cx), 1)
        self.assertIn("Summarize Redis 8 migration", cx[0]["text"])
        self.assertIn("Vector sets enabled on Redis 8.2.", cx[0]["text"])
        self.assertNotIn("# AGENTS.md", cx[0]["text"])
        self.assertEqual(len(cx_tail), 1)
        self.assertIn("Vector sets enabled on Redis 8.2.", cx_tail[0]["text"])
        self.assertEqual(cx_wrong_cwd, [])

        # 3. agy transcript (reads created_at timestamps)
        agy_log = tmp / ".gemini" / "antigravity-cli" / "brain" / "agysess0001" / ".system_generated" / "logs" / "transcript.jsonl"
        agy_log.parent.mkdir(parents=True)
        agy_rows = [
            {"type": "USER_INPUT", "created_at": "2026-12-22T18:00:00Z", "userInput": {"userResponse": "Inspect BGP peering"}},
            {"type": "PLANNER_RESPONSE", "created_at": "2026-12-22T18:00:04Z", "plannerResponse": {"response": "BGP session 65001 is established."}},
        ]
        agy_log.write_text("\n".join(json.dumps(r) for r in agy_rows) + "\n", encoding="utf-8")
        ag = cm.extract_session_exchanges("agy", cwd, "agysess0001", home_dir=tmp)
        self.assertEqual(len(ag), 1)
        self.assertEqual(ag[0]["ts"], "2026-12-22T18:00:04Z")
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

        # Non-blocking background pass: at most one thread runs at a time and stop_context_monitor joins cleanly.
        entered = threading.Event()
        release = threading.Event()
        calls: list[int] = []

        class BlockingMonitor:
            def tick(self, *, now=None):
                calls.append(1)
                entered.set()
                release.wait(timeout=5.0)
                return {}

        wd_async = Watchdog(object(), pod="p", tenant="t", session_name="s", context_monitor=BlockingMonitor())
        self.assertTrue(wd_async.trigger_context_poll())
        self.assertTrue(entered.wait(timeout=2.0))
        self.assertFalse(wd_async.trigger_context_poll())  # skipped while previous pass runs
        release.set()
        wd_async.stop_context_monitor(timeout=2.0)
        self.assertEqual(len(calls), 1)
        self.assertFalse(wd_async.trigger_context_poll())  # stopped

        # Strict index-confirmation guard rejects contradictory/retryable/malformed replies.
        for bad_reply in (
            {"ok": True, "result": {"indexed": True, "retryable": True}},
            {"ok": True, "result": {"indexed": True, "retryable": "yes"}},
            {"ok": True, "result": {"indexed": True, "retryable": 1}},
            {"ok": True, "result": {"indexed": True, "reason": "interrupted"}},
            {"ok": True, "result": {"indexed": False, "reason": "duplicate", "retryable": True}},
            {"ok": True, "result": {"indexed": False, "reason": "duplicate", "retryable": "1"}},
            {"ok": True, "result": {"indexed": "yes"}},
            {"ok": True, "result": {"indexed": None, "reason": "duplicate"}},
            {"ok": "yes", "result": {"indexed": True}},
            {"ok": True, "result": "bad"},
        ):
            with self.subTest(index_reply=bad_reply):
                fake_client = MagicMock()
                fake_client.call.return_value = bad_reply
                ok, _detail = cm._index_exchanges(
                    fake_client,
                    agent="alice",
                    session_id="s1",
                    cli="claude",
                    exchanges=[{"source_id": "tx-0123456789abcdef01234567", "text": "hi", "pairs": [], "ts": "2026-12-22T18:00:00Z"}],
                )
                self.assertFalse(ok)
        # Valid reply with retryable=False succeeds cleanly
        ok_client = MagicMock()
        ok_client.call.return_value = {"ok": True, "result": {"indexed": True, "retryable": False}}
        ok_res, _ = cm._index_exchanges(
            ok_client,
            agent="alice",
            session_id="s1",
            cli="claude",
            exchanges=[{"source_id": "tx-0123456789abcdef01234567", "text": "hi", "pairs": [], "ts": "2026-12-22T18:00:00Z"}],
        )
        self.assertTrue(ok_res)

        # Ambiguous tmux panes return None, exact ={session_name}: is targeted, and other sessions are ignored.
        with patch(
            "modules.tmux.ops.run_tmux",
            return_value=(
                0,
                "s\talice\t%1\t100\ns\talice\t%2\t200\ns\tbob\t%3\t300\ns-extra\tbob\t%4\t400\ns-extra\tcarol\t%5\t500\n",
                "",
            ),
        ) as mock_tmux:
            self.assertIsNone(cm.resolve_unique_agent_pane("s", "alice"))
            self.assertEqual(cm.resolve_unique_agent_pane("s", "bob"), ("%3", 300))
            self.assertIsNone(cm.resolve_unique_agent_pane("s", "carol"))
            args = mock_tmux.call_args[0]
            self.assertEqual(args[:4], ("list-panes", "-s", "-t", "=s:"))
            self.assertIn("#{session_name}", args[5])

        # ActivityTailer uses the same upstream Claude slug ([^A-Za-z0-9] -> -) for paths like /work/team_x,
        # and guards against slug collisions (/work/team_x/alice vs /work/team-x/alice) on explicit record cwd!
        tmp_act = Path(tempfile.mkdtemp(prefix="cm-act-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, tmp_act, True)
        act_claude_dir = tmp_act / ".claude" / "projects" / "-work-team-x-alice"
        act_claude_dir.mkdir(parents=True)
        act_transcript = act_claude_dir / "sess-act-1.jsonl"
        act_records = [
            {
                "type": "assistant",
                "cwd": "/work/team_x/alice",
                "timestamp": "2026-12-22T18:00:01Z",
                "message": {
                    "id": "msg-match",
                    "model": "claude-sonnet-4-5",
                    "content": [{"type": "text", "text": "matched workspace"}],
                    "usage": {"input_tokens": 100, "output_tokens": 20},
                },
            },
            {
                "type": "assistant",
                "cwd": "/work/team-x/alice",
                "timestamp": "2026-12-22T18:00:02Z",
                "message": {
                    "id": "msg-conflict",
                    "model": "claude-sonnet-4-5",
                    "content": [{"type": "text", "text": "conflicting same-slug workspace"}],
                    "usage": {"input_tokens": 999, "output_tokens": 88},
                },
            },
            {
                "type": "user",
                "timestamp": "2026-12-22T18:00:03Z",
                "message": {"content": "no cwd field still supported"},
            },
        ]
        act_transcript.write_text("".join(json.dumps(rec) + "\n" for rec in act_records), encoding="utf-8")
        act_r = MagicMock()
        act_r.get.side_effect = lambda k: b"claude" if k.endswith(":launch") else None
        tailer = ActivityTailer(act_r, pod="p", tenant="t", home_root=tmp_act)
        emitted_activity: list[tuple[str, str, str, str | None]] = []
        emitted_usage: list[tuple[str, str, dict]] = []
        tailer._append = lambda agent, ts, kind, tool: emitted_activity.append((agent, ts, kind, tool))
        tailer._emit_usage = lambda agent, ts, usage: emitted_usage.append((agent, ts, usage))
        with patch.dict(
            os.environ,
            {"H_MESH_WORKDIR": "/work/team_x", "XDG_CONFIG_HOME": str(tmp_act / "xdg")},
            clear=False,
        ):
            found_candidates = tailer._candidates("alice")
            tailer._tail("alice", act_transcript, "claude")
        self.assertEqual(found_candidates, [(act_transcript, "claude")])
        self.assertEqual([ts for _, ts, _, _ in emitted_activity], ["2026-12-22T18:00:01Z", "2026-12-22T18:00:03Z"])
        self.assertEqual(len(emitted_usage), 1)
        self.assertEqual(emitted_usage[0][1], "2026-12-22T18:00:01Z")
        self.assertEqual(emitted_usage[0][2]["input"], 100)
        # Offset advanced through the entire file (including the skipped conflicting-cwd line)
        saved_state = json.loads(act_r.set.call_args[0][1])
        self.assertEqual(saved_state["offsets"][str(act_transcript)], act_transcript.stat().st_size)

        # ContextMonitor.tick() and poll_agent() skip missing/ambiguous panes WITHOUT probing.
        fake_r = MagicMock()
        fake_r.hkeys.return_value = [b"alice", b"missing"]
        fake_r.hget.return_value = b"tmux"
        mon_unit = cm.ContextMonitor(fake_r, pod="p", tenant="t", session_name="s")
        with (
            patch("modules.tmux.ops.run_tmux", return_value=(0, "s\talice\t%1\t100\ns\talice\t%2\t200\n", "")),
            patch("modules.tmux.context_monitor.probe_session_context") as mock_probe,
        ):
            self.assertEqual(mon_unit.tick(), {})
            self.assertIsNone(mon_unit.poll_agent("alice"))
            self.assertIsNone(mon_unit.poll_agent("alice", pane_id="%1", pid=None))
            mock_probe.assert_not_called()

        # _index_exchanges honors stop_event immediately before calling memory_indexer.
        stopped_ev = threading.Event()
        stopped_ev.set()
        fake_idx_client = MagicMock()
        ok_stop, reason_stop = cm._index_exchanges(
            fake_idx_client,
            agent="alice",
            session_id="s1",
            cli="claude",
            exchanges=[{"source_id": "tx-0123456789abcdef01234567", "text": "hi", "pairs": [], "ts": "2026-12-22T18:00:00Z"}],
            stop_event=stopped_ev,
        )
        self.assertFalse(ok_stop)
        self.assertEqual(reason_stop, "stopping")
        fake_idx_client.call.assert_not_called()

        # _read_incarnation must NOT conflate RedisError with absent incarnation (None).
        err_r = MagicMock()
        err_r.get.side_effect = redis.ConnectionError("redis down")
        with self.assertRaises(redis.ConnectionError):
            cm._read_incarnation(err_r, "p", "t", "alice")

        err_r_roll = MagicMock()
        err_r_roll.get.side_effect = [None, redis.ConnectionError("redis down")]
        res_inc_err = cm.perform_rollover(
            err_r_roll,
            pod="p",
            tenant="t",
            agent="alice",
            session_name="s",
            reading={"session_id": "s1", "context_tokens": 90000, "estimated": False, "observed_at": "2026-12-22T18:00:00Z"},
            cli="claude",
            cwd="/tmp/alice",
        )
        self.assertEqual(res_inc_err, {"rolled": False, "reason": "redis_error"})

        # TmuxReconciler.has_fresh_session_marker fails closed (True -> resume=False) on RedisError.
        rec = TmuxReconciler("p", "t", "redis://unused", session_name="s")
        failing_r = MagicMock()
        failing_r.get.side_effect = redis.ConnectionError("redis down")
        self.assertTrue(rec.has_fresh_session_marker(failing_r, "alice"))

        # Corrupt board JSON, lone surrogates, and oversized OFFICE_TOOLS still produce bounded valid UTF-8 handoffs.
        corrupt_r = MagicMock()
        corrupt_r.lindex.return_value = b"{corrupt json"
        handoff = cm._build_handoff_message(corrupt_r, pod="p", tenant="t", agent="alice", session_id="s123456789012")
        self.assertIn("session rollover", handoff)
        self.assertIn('recall "<query>"', handoff)
        self.assertLessEqual(len(handoff), cm.MAX_HANDOFF_CHARS)

        surrogate_r = MagicMock()
        surrogate_r.lindex.return_value = json.dumps({
            "v": 1, "id": "abc12345", "title": "Bad \\ud800", "status": "doing",
        }).replace("\\\\ud800", "\\ud800").encode("utf-8")
        handoff_surr = cm._build_handoff_message(
            surrogate_r, pod="p", tenant="t", agent="alice", session_id="s123456789012",
            office_cmd="x" * 5000,
        )
        handoff_surr.encode("utf-8")  # must never raise UnicodeEncodeError
        self.assertLessEqual(len(handoff_surr), cm.MAX_HANDOFF_CHARS)
        self.assertNotIn("\ud800", handoff_surr)

        # Watchdog._agents isolates corrupt UTF-8 sibling keys & tracks presence freshness for rollover gate.
        iso_r = MagicMock()
        iso_r.hkeys.return_value = [b"\xff\xfe-bad", b"alice", b"bob"]
        iso_r.hget.side_effect = lambda _k, name: {"alice": b"tmux", "bob": b"\xff\xfe"}.get(name)
        wd_iso = Watchdog(iso_r, pod="p", tenant="t", session_name="s")
        self.assertEqual(wd_iso._agents(), ["alice"])
        self.assertFalse(wd_iso.is_presence_fresh(monotonic_now=100.0))
        wd_iso.record_presence_observed(monotonic_now=100.0)
        self.assertTrue(wd_iso.is_presence_fresh(monotonic_now=105.0))
        self.assertFalse(wd_iso.is_presence_fresh(monotonic_now=125.0))

        res_stale = cm.perform_rollover(
            MagicMock(),
            pod="p",
            tenant="t",
            agent="alice",
            session_name="s",
            reading={"session_id": "s1", "context_tokens": 90000, "estimated": False, "observed_at": "2026-12-22T18:00:00Z"},
            cli="claude",
            cwd="/tmp/alice",
            presence_fresh=lambda: False,
        )
        self.assertEqual(res_stale, {"rolled": False, "reason": "stale_presence"})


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

        # Malformed bytes and corrupt JSON (unhashable reason: []) degrade safely to None (no 500)
        self.r.set(prefix(self.pod, self.tenant, "bob", "context"), json.dumps({"reason": [], "context_tokens": 100}))
        self.assertIsNone(cm.read_agent_context(self.r, self.pod, self.tenant, "bob"))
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
        claude_dir = self.home_dir / ".claude" / "projects" / cm._CLAUDE_SLUG_RE.sub("-", cwd)
        claude_dir.mkdir(parents=True)
        session_id = "rollover0011223344"
        transcript = claude_dir / f"{session_id}.jsonl"
        rows = [
            {"type": "user", "cwd": cwd, "sessionId": session_id, "timestamp": "2026-12-22T18:00:01Z", "message": {"content": "Investigate BGP route leak ticket FLC-9001"}},
            {"type": "assistant", "cwd": cwd, "sessionId": session_id, "timestamp": "2026-12-22T18:00:05Z", "message": {"content": [{"type": "text", "text": "Confirmed prefix filter fix for FLC-9001 on edge router."}]}},
        ]
        transcript.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

        reading = {
            "session_id": session_id,
            "context_tokens": 110000,
            "estimated": False,
            "observed_at": "2026-12-22T18:05:00Z",
        }

        # 1. Grok (empty transcript) aborts cleanly without respawning
        def _grok_tmux(*args, **kwargs):
            if args and args[0] == "list-panes":
                return 0, "s\tgrokker\t%9\t5555\n", ""
            raise AssertionError(f"unexpected tmux call: {args}")

        with patch("modules.tmux.ops.run_tmux", side_effect=_grok_tmux):
            res_grok = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="grokker",
                session_name="s", reading=reading, cli="grok", cwd=str(self.work_dir / "grokker"),
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertEqual(res_grok, {"rolled": False, "reason": "empty_transcript"})
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "grokker", cm.FRESH_SESSION_RESOURCE)))

        # 2. Unavailable memory_indexer aborts cleanly without respawning
        empty_run_dir = Path(tempfile.mkdtemp(prefix="cm-empty-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, empty_run_dir, True)
        respawn_seen: list[tuple] = []

        def _alice_list_only(*args, **kwargs):
            if args and args[0] == "list-panes":
                return 0, "s\talice\t%7\t4321\n", ""
            respawn_seen.append(args)
            return 0, "", ""

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg")}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_alice_list_only),
        ):
            res_down = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="s", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=empty_run_dir,
            )
        self.assertFalse(res_down["rolled"])
        self.assertEqual(res_down["reason"], "index_failed")
        self.assertEqual(respawn_seen, [])
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))

        # 2b. Pane PID changing during indexing/re-probe aborts cleanly without markers or respawning
        pid_seq = iter(["office-sess\talice\t%7\t4321\n", "office-sess\talice\t%7\t9999\n"])

        def _changing_pid_tmux(*args, **kwargs):
            if args and args[0] == "list-panes":
                return 0, next(pid_seq), ""
            respawn_seen.append(args)
            return 0, "", ""

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_changing_pid_tmux),
            patch("modules.tmux.context_monitor.probe_session_context", return_value=reading),
        ):
            res_changed = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertEqual(res_changed, {"rolled": False, "reason": "pane_changed"})
        self.assertEqual(respawn_seen, [])
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE)))

        # 2c. Re-probe by PID detecting changed observed_at/session_id/step_index aborts without respawning
        def _same_pane_tmux(*args, **kwargs):
            if args and args[0] == "list-panes":
                return 0, "office-sess\talice\t%7\t4321\n", ""
            respawn_seen.append(args)
            return 0, "", ""

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_same_pane_tmux),
            patch(
                "modules.tmux.context_monitor.probe_session_context",
                return_value={**reading, "observed_at": "2026-12-22T18:05:10Z"},
            ) as mock_reprobe,
        ):
            res_sess_changed = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertEqual(res_sess_changed, {"rolled": False, "reason": "session_changed"})
        self.assertEqual(mock_reprobe.call_args.kwargs.get("pid"), 4321)
        self.assertEqual(respawn_seen, [])
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))

        # 2d. stop_event tripped right before respawn aborts cleanly without markers or respawn
        stop_ev = threading.Event()

        def _trip_stop_on_reprobe(*args, **kwargs):
            stop_ev.set()
            return reading

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_same_pane_tmux),
            patch("modules.tmux.context_monitor.probe_session_context", side_effect=_trip_stop_on_reprobe),
        ):
            res_stopping = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir, stop_event=stop_ev,
            )
        self.assertEqual(res_stopping, {"rolled": False, "reason": "stopping"})
        self.assertEqual(respawn_seen, [])
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))

        # 2e. Pre-respawn OSError unwinds ONLY owned markers (never leaves stale markers behind)
        def _oserror_respawn(*args, **kwargs):
            if args and args[0] == "list-panes":
                return 0, "office-sess\talice\t%7\t4321\n", ""
            raise OSError("tmux binary missing")

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_oserror_respawn),
            patch("modules.tmux.context_monitor.probe_session_context", return_value=reading),
        ):
            res_err = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertEqual(res_err["rolled"], False)
        self.assertEqual(res_err["reason"], "respawn_failed")
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE)))

        # 2f. Atomic marker-publish EVAL applying on Redis then raising (reply dropped) unwinds owned markers cleanly
        class _DropReplyEvalRedis:
            def __init__(self, real_r):
                self._real = real_r

            def __getattr__(self, name):
                return getattr(self._real, name)

            def eval(self, script, numkeys, *args, **kwargs):
                res = self._real.eval(script, numkeys, *args, **kwargs)
                if script == cm._PUBLISH_ROLLOVER_MARKERS_LUA:
                    raise redis.ConnectionError("reply dropped after EVAL")
                return res

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_same_pane_tmux),
            patch("modules.tmux.context_monitor.probe_session_context", return_value=reading),
        ):
            res_eval_err = cm.perform_rollover(
                _DropReplyEvalRedis(self.r), pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertEqual(res_eval_err["rolled"], False)
        self.assertEqual(res_eval_err["reason"], "marker_publish_failed")
        self.assertEqual(respawn_seen, [])
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE)))

        # 2g. Setting stop_event INSIDE atomic marker publication unwinds owned markers without respawning
        stop_during_pub = threading.Event()

        class _StopDuringPublishRedis:
            def __init__(self, real_r):
                self._real = real_r

            def __getattr__(self, name):
                return getattr(self._real, name)

            def eval(self, script, numkeys, *args, **kwargs):
                res = self._real.eval(script, numkeys, *args, **kwargs)
                if script == cm._PUBLISH_ROLLOVER_MARKERS_LUA:
                    stop_during_pub.set()
                return res

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_same_pane_tmux),
            patch("modules.tmux.context_monitor.probe_session_context", return_value=reading),
        ):
            res_stop_pub = cm.perform_rollover(
                _StopDuringPublishRedis(self.r), pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir, stop_event=stop_during_pub,
            )
        self.assertEqual(res_stop_pub, {"rolled": False, "reason": "stopping"})
        self.assertEqual(respawn_seen, [])
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE)))

        # 2h. Mutations happening DURING the re-probe hook (paused, ingress, working, pane_pid, retirement)
        # all abort cleanly without publishing markers or respawning!
        def _run_mid_reprobe_mutation(mutate_fn, expected_reason, *, pane_override=None):
            pane_state = ["office-sess\talice\t%7\t4321\n"]

            def _tmux_mut(*args, **kwargs):
                if args and args[0] == "list-panes":
                    return 0, pane_state[0], ""
                respawn_seen.append(args)
                return 0, "", ""

            def _reprobe_mut(*args, **kwargs):
                mutate_fn(pane_state)
                return reading

            with (
                patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
                patch("modules.tmux.ops.run_tmux", side_effect=_tmux_mut),
                patch("modules.tmux.context_monitor.probe_session_context", side_effect=_reprobe_mut),
            ):
                res_m = cm.perform_rollover(
                    self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                    session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                    home_dir=self.home_dir, run_dir=self.run_dir,
                )
            self.assertEqual(res_m, {"rolled": False, "reason": expected_reason})
            self.assertEqual(respawn_seen, [])
            self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))
            self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE)))

        # (i) Paused during re-probe
        _run_mid_reprobe_mutation(
            lambda _ps: self.r.set(prefix(self.pod, self.tenant, "alice", "paused"), "1"),
            "paused",
        )
        self.r.delete(prefix(self.pod, self.tenant, "alice", "paused"))
        # (ii) Ingress queued during re-probe
        _run_mid_reprobe_mutation(
            lambda _ps: self.r.rpush(prefix(self.pod, self.tenant, "alice", "ingress"), "msg"),
            "ingress_non_empty",
        )
        self.r.delete(prefix(self.pod, self.tenant, "alice", "ingress"))
        # (iii) Presence flips to working during re-probe
        _run_mid_reprobe_mutation(
            lambda _ps: self.r.hset(prefix(self.pod, self.tenant, "alice", "presence"), "state", "working"),
            "not_idle",
        )
        self.r.hset(prefix(self.pod, self.tenant, "alice", "presence"), "state", "idle")
        # (iv) Pane PID replaced during re-probe
        _run_mid_reprobe_mutation(
            lambda ps: ps.__setitem__(0, "office-sess\talice\t%7\t8888\n"),
            "pane_changed",
        )
        # (v) Retired (removed from registry + delivery lock deleted) during re-probe
        _run_mid_reprobe_mutation(
            lambda _ps: (
                self.r.hdel(registry, "alice"),
                self.r.delete(delivery_lock_key(self.pod, self.tenant, "alice")),
            ),
            "not_enrolled",
        )
        self.r.hset(registry, "alice", "tmux")

        # 2i. Server-side expected_incarnation fence in MemoryIndexer rejects stale/retired writes under lock
        self.r.set(incarnation_key(self.pod, self.tenant, "alice"), "inc-live")
        stale_reply = self.client.call(
            "index",
            scope="agent",
            agent="alice",
            source_id="tx-fenced000000000000000001",
            text="Stale post-retire exchange should never land",
            pairs=[{"role": "user", "content": "Stale post-retire exchange"}],
            ts="2026-12-22T18:05:00Z",
            session_id=session_id,
            source="tmux-rollover",
            cli="claude",
            expected_incarnation="inc-old",
        )
        self.assertEqual(
            stale_reply,
            {"ok": True, "result": {"indexed": False, "reason": "incarnation_changed", "retryable": False}},
        )
        self.r.delete(incarnation_key(self.pod, self.tenant, "alice"))

        # 3. Full rollover with real MemoryIndexer + Redis 8.2 (targets exact pane_id %7)
        respawn_calls: list[tuple] = []

        def _fake_tmux(*args, **kwargs):
            if args and args[0] == "list-panes":
                return 0, "office-sess\talice\t%7\t4321\n", ""
            respawn_calls.append((args, kwargs))
            return 0, "", ""

        with (
            patch.dict(os.environ, {"XDG_CONFIG_HOME": str(self.home_dir / "xdg"), "H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", side_effect=_fake_tmux),
            patch("modules.tmux.context_monitor.probe_session_context", return_value=reading) as mock_reprobe_ok,
        ):
            res_ok = cm.perform_rollover(
                self.r, pod=self.pod, tenant=self.tenant, agent="alice",
                session_name="office-sess", reading=reading, cli="claude", cwd=cwd,
                home_dir=self.home_dir, run_dir=self.run_dir,
            )
        self.assertTrue(res_ok["rolled"], res_ok)
        self.assertEqual(mock_reprobe_ok.call_args.kwargs.get("pid"), 4321)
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

        # Respawn invoked with -k targeting exact pane_id %7 and resume=False (no --continue)
        self.assertEqual(len(respawn_calls), 1)
        tmux_args = list(respawn_calls[0][0])
        self.assertEqual(tmux_args[:6], ["respawn-pane", "-k", "-t", "%7", "-c", cwd])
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

        # Direct ContextMonitor.tick() & poll_agent():
        # 1. Corrupt UTF-8 sibling key in registry must NOT block healthy sibling alice
        self.r.hset(registry, b"\xff\xfe-bad", b"tmux")
        self.r.set(incarnation_key(self.pod, self.tenant, "alice"), "inc-1")
        valid_reading = {
            "session_id": "tick-sess-1",
            "context_tokens": 15000,
            "estimated": False,
            "observed_at": "2026-12-22T18:10:00Z",
        }
        monitor = cm.ContextMonitor(
            self.r, pod=self.pod, tenant=self.tenant, session_name="test-sess",
            home_dir=self.home_dir, run_dir=self.run_dir,
        )
        with (
            patch.dict(os.environ, {"H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", return_value=(0, "test-sess\talice\t%5\t7777\n", "")),
            patch("modules.tmux.context_monitor.probe_session_context", return_value=valid_reading),
        ):
            tick_out = monitor.tick()
        self.assertEqual(tick_out, {"alice": valid_reading})
        self.assertEqual(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"), valid_reading)
        self.assertGreater(self.r.ttl(prefix(self.pod, self.tenant, "alice", cm.CONTEXT_RESOURCE)), 0)

        # 1b. Atomic Lua write clears rotated fresh-session marker when enrollment+incarnation match
        self.r.set(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE), "rolled-prev")
        self.assertTrue(
            cm.write_agent_context_fenced(
                self.r, self.pod, self.tenant, "alice", valid_reading, expected_incarnation="inc-1",
            )
        )
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))

        # 1c. Canonical dedup: stored snapshots with malformed extra key (reason: []) or float
        # numbers (context_tokens=15000.0, step_index=1.0) are overwritten & repaired immediately!
        corrupt_with_matching_fields = {**valid_reading, "updated_at": "2026-12-22T18:10:00Z", "reason": []}
        self.r.set(
            prefix(self.pod, self.tenant, "alice", cm.CONTEXT_RESOURCE),
            json.dumps(corrupt_with_matching_fields, separators=(",", ":")),
        )
        self.assertIsNone(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"))
        self.assertTrue(
            cm.write_agent_context_fenced(
                self.r, self.pod, self.tenant, "alice", valid_reading, expected_incarnation="inc-1",
            )
        )
        self.assertEqual(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"), valid_reading)

        # Float context_tokens=15000.0 must be overwritten (not merely EXPIRE'd by Lua numeric equality)
        float_tokens_record = {**valid_reading, "context_tokens": 15000.0, "updated_at": "2026-12-22T18:10:00Z"}
        self.r.set(
            prefix(self.pod, self.tenant, "alice", cm.CONTEXT_RESOURCE),
            json.dumps(float_tokens_record, separators=(",", ":")),
        )
        self.assertIsNone(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"))
        self.assertTrue(
            cm.write_agent_context_fenced(
                self.r, self.pod, self.tenant, "alice", valid_reading, expected_incarnation="inc-1",
            )
        )
        self.assertEqual(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"), valid_reading)

        # Float step_index=1.0 must be overwritten cleanly too
        step_reading = {**valid_reading, "step_index": 1}
        float_step_record = {**step_reading, "step_index": 1.0, "updated_at": "2026-12-22T18:10:00Z"}
        self.r.set(
            prefix(self.pod, self.tenant, "alice", cm.CONTEXT_RESOURCE),
            json.dumps(float_step_record, separators=(",", ":")),
        )
        self.assertIsNone(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"))
        self.assertTrue(
            cm.write_agent_context_fenced(
                self.r, self.pod, self.tenant, "alice", step_reading, expected_incarnation="inc-1",
            )
        )
        self.assertEqual(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"), step_reading)
        # Restore valid_reading for subsequent assertion
        self.assertTrue(
            cm.write_agent_context_fenced(
                self.r, self.pod, self.tenant, "alice", valid_reading, expected_incarnation="inc-1",
            )
        )

        # 2. Stale-poll fencing: incarnation change during probe atomically rejects write & preserves fresh-session
        self.r.set(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE), "rolled-old")

        def _rotate_incarnation_mid_probe(*args, **kwargs):
            self.r.set(incarnation_key(self.pod, self.tenant, "alice"), "inc-2")
            return {**valid_reading, "session_id": "stale-sess-9", "context_tokens": 99999}

        with (
            patch.dict(os.environ, {"H_MESH_WORKDIR": str(self.work_dir)}, clear=False),
            patch("modules.tmux.ops.run_tmux", return_value=(0, "test-sess\talice\t%5\t7777\n", "")),
            patch("modules.tmux.context_monitor.probe_session_context", side_effect=_rotate_incarnation_mid_probe),
        ):
            self.assertIsNone(monitor.poll_agent("alice", pane_id="%5", pid=7777))
        # Stale reading not written and fresh-session marker not cleared!
        self.assertEqual(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"), valid_reading)
        self.assertEqual(
            self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)).decode(),
            "rolled-old",
        )

        # 3. StopAgent retirement atomically deletes context, tmux.fresh-session, and tmux.rolled-session
        # inside stop_agent's Lua script EVEN IF kill_window raises on an already-missing pane!
        self.r.set(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE), "rolled-old")
        stop_frame = build_envelope(
            kind="StopAgent", source="pm", destination="host",
            payload={"agent": "alice"}, pod=self.pod, tenant=self.tenant,
        )
        with self.assertRaises(Exception):
            stop_agent(
                self.r,
                pod=self.pod,
                tenant=self.tenant,
                envelope=stop_frame,
                kill_window=lambda _target: (_ for _ in ()).throw(RuntimeError("pane already gone")),
            )
        self.assertIsNone(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"))
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.FRESH_SESSION_RESOURCE)))
        self.assertIsNone(self.r.get(prefix(self.pod, self.tenant, "alice", cm.ROLLED_SESSION_RESOURCE)))
        self.assertFalse(
            cm.write_agent_context_fenced(
                self.r, self.pod, self.tenant, "alice", valid_reading, expected_incarnation=None,
            )
        )
        self.assertIsNone(cm.read_agent_context(self.r, self.pod, self.tenant, "alice"))


if __name__ == "__main__":
    unittest.main()
