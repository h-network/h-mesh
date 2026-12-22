import contextlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib.paths import get_agent_workdir
from modules.watchdog.activity import ActivityTailer


POD = "acme"


def _real_redis() -> redis.Redis:
    url = os.environ.get("REDIS_URL")
    if not url:
        raise unittest.SkipTest("REDIS_URL not set")
    client = redis.Redis.from_url(url, decode_responses=True)
    try:
        client.ping()
    except redis.RedisError as exc:
        raise unittest.SkipTest(f"Redis not reachable: {exc}") from exc
    return client


def _wd(agent: str) -> str:
    return get_agent_workdir(agent)


def _claude_slug(agent: str) -> str:
    return re.sub(r"[^A-Za-z0-9]", "-", _wd(agent))


def _write_lines(path: Path, records: list) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(record) + "\n" for record in records))


def _history_path(tmp_path: Path) -> Path:
    return tmp_path / ".gemini" / "antigravity-cli" / "history.jsonl"


def _ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).replace(tzinfo=timezone.utc).timestamp() * 1000)


class ActivityTailerTests(unittest.TestCase):
    def setUp(self):
        self.r = _real_redis()
        self.tenant = f"hq-{uuid.uuid4().hex[:8]}"
        self.tmp_path = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp_path, ignore_errors=True)
        self._register("sme-2")

    def tearDown(self):
        keys = list(self.r.scan_iter(f"pod:{POD}:tenant:{self.tenant}:*"))
        if keys:
            self.r.delete(*keys)
        self.r.close()

    def _register(self, *agents: str) -> None:
        reg = prefix(POD, self.tenant, resource="registry")
        self.r.delete(reg)
        self.r.hset(reg, mapping={agent: "tmux" for agent in agents})

    def _events(self, agent: str = "sme-2") -> list[dict]:
        key = prefix(POD, self.tenant, agent, "activity")
        return [json.loads(fields["event"]) for _, fields in self.r.xrange(key, min="-", max="+")]

    def _all_stream_text(self, *_agents: str) -> str:
        out = []
        for key in sorted(self.r.scan_iter(f"pod:{POD}:tenant:{self.tenant}:*")):
            if self.r.type(key) in ("stream", b"stream"):
                out.extend(self.r.xrange(key, min="-", max="+"))
        return json.dumps(out)

    def test_claude_tailer_reads_only_new_bytes_and_never_emits_content(self):
        session = self.tmp_path / ".claude" / "projects" / _claude_slug("sme-2") / "one.jsonl"
        _write_lines(
            session,
            [
                {"type": "user", "timestamp": "2026-08-09T10:00:00Z", "message": "private prompt"},
                {
                    "type": "assistant",
                    "timestamp": "2026-08-09T10:00:01Z",
                    "message": {
                        "content": [
                            {"type": "text", "text": "private response"},
                            {
                                "type": "tool_use",
                                "name": "Bash",
                                "input": {"command": "cat /workdir/sme-2/secrets.env"},
                            },
                        ]
                    },
                },
                {
                    "type": "user",
                    "message": {"content": [{"type": "tool_result", "content": "private tool output"}]},
                },
            ],
        )
        tailer = ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path)

        tailer.poll()
        self.assertEqual(self._events(), [
            {"v": 1, "agent": "sme-2", "ts": "2026-08-09T10:00:00Z", "kind": "input"},
            {"v": 1, "agent": "sme-2", "ts": "2026-08-09T10:00:01Z", "kind": "output"},
            {"v": 1, "agent": "sme-2", "ts": "2026-08-09T10:00:01Z", "kind": "tool", "tool": "Bash"},
        ])
        serialized = self._all_stream_text("sme-2")
        for secret in ("private prompt", "private response", "private tool output", "cat ", "secrets.env", "/workdir"):
            self.assertNotIn(secret, serialized)

        offset_key = prefix(POD, self.tenant, "sme-2", "activity.offset")
        self.assertEqual(
            json.loads(self.r.get(offset_key))["offsets"][str(session)], session.stat().st_size
        )
        tailer.poll()
        self.assertEqual(len(self._events()), 3)

        with session.open("a") as output:
            output.write('{"type":"assistant","message":{"content":[{"type":"tool_use",')
        tailer.poll()
        self.assertEqual(len(self._events()), 3)

        with session.open("a") as output:
            output.write('"name":"Read","input":{"file_path":"/private"}}]}}\n')
        tailer.poll()
        self.assertEqual(self._events()[-1]["kind"], "tool")
        self.assertEqual(self._events()[-1]["tool"], "Read")
        self.assertNotIn("/private", self._all_stream_text("sme-2"))

    def test_newest_session_starts_at_zero_instead_of_reusing_old_offset(self):
        directory = self.tmp_path / ".claude" / "projects" / _claude_slug("sme-2")
        old = directory / "old.jsonl"
        new = directory / "new.jsonl"
        _write_lines(old, [{"type": "user", "timestamp": "old"}])
        old.touch()
        tailer = ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path)
        tailer.poll()

        _write_lines(new, [{"type": "assistant", "timestamp": "new", "message": {"content": "answer"}}])
        new.touch()
        tailer.poll()

        self.assertEqual([event["kind"] for event in self._events()], ["input", "output"])
        state = json.loads(self.r.get(prefix(POD, self.tenant, "sme-2", "activity.offset")))
        self.assertEqual(state, {
            "offsets": {
                str(old): old.stat().st_size,
                str(new): new.stat().st_size,
            }
        })

    def test_switching_back_to_prior_session_resumes_its_saved_offset(self):
        directory = self.tmp_path / ".claude" / "projects" / _claude_slug("sme-2")
        old = directory / "old.jsonl"
        new = directory / "new.jsonl"
        _write_lines(old, [{"type": "user", "timestamp": "old-first"}])
        tailer = ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path)
        tailer.poll()

        _write_lines(new, [{"type": "assistant", "timestamp": "new", "message": {"content": "answer"}}])
        tailer.poll()

        with old.open("a") as output:
            output.write(json.dumps({"type": "user", "timestamp": "old-second"}) + "\n")
        old.touch()
        tailer.poll()

        self.assertEqual([event["ts"] for event in self._events()], ["old-first", "new", "old-second"])

    def test_activity_offset_migrates_original_single_path_shape(self):
        session = self.tmp_path / ".claude" / "projects" / _claude_slug("sme-2") / "one.jsonl"
        first = json.dumps({"type": "user", "timestamp": "already-read"}) + "\n"
        second = json.dumps({"type": "user", "timestamp": "new"}) + "\n"
        session.parent.mkdir(parents=True, exist_ok=True)
        session.write_text(first + second)
        self.r.set(
            prefix(POD, self.tenant, "sme-2", "activity.offset"),
            json.dumps({"path": str(session), "offset": len(first.encode())}),
        )

        ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()

        self.assertEqual([event["ts"] for event in self._events()], ["new"])
        state = json.loads(self.r.get(prefix(POD, self.tenant, "sme-2", "activity.offset")))
        self.assertEqual(state, {"offsets": {str(session): session.stat().st_size}})

    def test_codex_profile_session_reduces_messages_and_tool_calls(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "profile"), "work")
        session = self.tmp_path / ".codex-work" / "sessions" / "2026" / "08" / "rollout-one.jsonl"
        _write_lines(
            session,
            [
                {"type": "session_meta", "payload": {"cwd": _wd("sme-2")}},
                {"type": "event_msg", "timestamp": "one", "payload": {"type": "user_message", "message": "secret"}},
                {"type": "event_msg", "timestamp": "two", "payload": {"type": "agent_message", "message": "secret"}},
                {
                    "type": "response_item",
                    "timestamp": "three",
                    "payload": {"type": "function_call", "name": "exec_command", "arguments": "private args"},
                },
            ],
        )

        ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()

        self.assertEqual([event["kind"] for event in self._events()], ["input", "output", "tool"])
        self.assertEqual(self._events()[-1]["tool"], "exec_command")
        self.assertNotIn("secret", self._all_stream_text("sme-2"))
        self.assertNotIn("private args", self._all_stream_text("sme-2"))

    def test_codex_shared_account_attributes_each_session_by_workspace(self):
        self._register("frontend", "backend")
        shared = self.tmp_path / ".codex" / "sessions" / "2026" / "08"
        _write_lines(
            shared / "rollout-frontend.jsonl",
            [
                {"type": "session_meta", "payload": {"cwd": _wd("frontend")}},
                {"type": "event_msg", "timestamp": "front", "payload": {"type": "user_message"}},
            ],
        )
        _write_lines(
            shared / "rollout-backend.jsonl",
            [
                {"type": "session_meta", "payload": {"cwd": _wd("backend")}},
                {"type": "event_msg", "timestamp": "back", "payload": {"type": "agent_message"}},
            ],
        )
        self.r.set(prefix(POD, self.tenant, "frontend", "launch"), "codex")
        self.r.set(prefix(POD, self.tenant, "backend", "launch"), "codex")

        ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()

        self.assertEqual(self._events("frontend"), [
            {"v": 1, "agent": "frontend", "ts": "front", "kind": "input"}
        ])
        self.assertEqual(self._events("backend"), [
            {"v": 1, "agent": "backend", "ts": "back", "kind": "output"}
        ])

    def test_codex_and_agy_attribution_survive_a_relocated_non_workdir_root(self):
        with tempfile.TemporaryDirectory() as relocated_root:
            with patch.dict(os.environ, {"H_MESH_WORKDIR": relocated_root}, clear=False):
                self.assertFalse(
                    get_agent_workdir("codex-agent").startswith("/workdir"),
                    "test setup itself is broken -- H_MESH_WORKDIR override did not take",
                )

                self._register("codex-agent", "agy-agent")
                self.r.set(prefix(POD, self.tenant, "codex-agent", "launch"), "codex")
                self.r.set(prefix(POD, self.tenant, "agy-agent", "launch"), "agy")

                codex_session = self.tmp_path / ".codex" / "sessions" / "2026" / "08" / "rollout-one.jsonl"
                _write_lines(codex_session, [
                    {"type": "session_meta", "payload": {"cwd": _wd("codex-agent")}},
                    {"type": "event_msg", "timestamp": "one", "payload": {"type": "user_message"}},
                ])
                _write_lines(
                    _history_path(self.tmp_path),
                    [{"display": "hi", "timestamp": _ms("2026-08-09T10:00:00"), "workspace": _wd("agy-agent")}],
                )

                ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()
                self.assertEqual(self._events("codex-agent"), [
                    {"v": 1, "agent": "codex-agent", "ts": "one", "kind": "input"}
                ])
                self.assertEqual(self._events("agy-agent"), [
                    {"v": 1, "agent": "agy-agent", "ts": "2026-08-09T10:00:00.000Z", "kind": "input"}
                ])

    def test_agy_agent_has_empty_stream_even_when_an_old_claude_session_exists(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "launch"), "agy")
        stale = self.tmp_path / ".claude" / "projects" / _claude_slug("sme-2") / "stale.jsonl"
        _write_lines(stale, [{"type": "user", "message": "must not appear"}])
        ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()
        self.assertEqual(self._events(), [])
        self.assertIsNone(self.r.get(prefix(POD, self.tenant, "sme-2", "activity.offset")))

    def test_agy_reads_history_jsonl_filtered_by_workspace(self):
        self._register("frontend", "backend")
        self.r.set(prefix(POD, self.tenant, "frontend", "launch"), "agy")
        self.r.set(prefix(POD, self.tenant, "backend", "launch"), "agy")
        _write_lines(
            _history_path(self.tmp_path),
            [
                {"display": "hi", "timestamp": _ms("2026-08-09T10:00:00"), "workspace": _wd("frontend"), "conversationId": "a"},
                {"display": "hi", "timestamp": _ms("2026-08-09T10:00:01"), "workspace": _wd("backend"), "conversationId": "b"},
                {"display": "/model", "timestamp": _ms("2026-08-09T10:00:02"), "workspace": _wd("frontend"), "type": "slash_command"},
                {"display": "not ours", "timestamp": _ms("2026-08-09T10:00:03"), "workspace": _wd("someone-else")},
            ],
        )

        ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()

        self.assertEqual(self._events("frontend"), [
            {"v": 1, "agent": "frontend", "ts": "2026-08-09T10:00:00.000Z", "kind": "input"},
            {"v": 1, "agent": "frontend", "ts": "2026-08-09T10:00:02.000Z", "kind": "input"},
        ])
        self.assertEqual(self._events("backend"), [
            {"v": 1, "agent": "backend", "ts": "2026-08-09T10:00:01.000Z", "kind": "input"}
        ])
        combined = self._all_stream_text("frontend", "backend")
        self.assertNotIn("hi", combined)
        self.assertNotIn("not ours", combined)

    def test_agy_emits_no_usage_records(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "launch"), "agy")
        _write_lines(
            _history_path(self.tmp_path),
            [{"display": "hi", "timestamp": _ms("2026-08-09T10:00:00"), "workspace": _wd("sme-2")}],
        )
        ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()
        self.assertEqual(self.r.xlen(prefix(POD, self.tenant, resource="usage")), 0)

    def test_usage_emit_failure_is_logged_not_swallowed(self):
        """A rejected eval() (preflight or otherwise) used to vanish with a
        bare `except: return` -- a systemic problem (e.g. something writing
        the wrong type to one of the usage keys) could silently stop all
        usage tracking for an agent forever, with nothing to find it by.
        Must be observable."""
        session = self.tmp_path / ".claude" / "projects" / _claude_slug("sme-2") / "one.jsonl"
        _write_lines(session, [
            {
                "type": "assistant",
                "timestamp": "2026-08-09T10:00:01Z",
                "message": {
                    "id": "req-1",
                    "model": "claude-x",
                    "content": [{"type": "text", "text": "hi"}],
                    "usage": {"input_tokens": 10, "output_tokens": 5},
                },
            },
        ])

        buf = io.StringIO()
        with (
            patch.object(self.r, "eval", side_effect=Exception("simulated: wrong type for attributed_key")),
            contextlib.redirect_stdout(buf),
        ):
            ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()

        lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        failures = [line for line in lines if line.get("event") == "usage_emit_failed"]
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["destination"], "sme-2")
        self.assertIn("wrong type for attributed_key", failures[0]["reason"])
        self.assertEqual([event["kind"] for event in self._events()], ["output"])

    def test_agy_shared_file_keeps_independent_offsets_per_agent(self):
        self._register("frontend", "backend")
        self.r.set(prefix(POD, self.tenant, "frontend", "launch"), "agy")
        self.r.set(prefix(POD, self.tenant, "backend", "launch"), "agy")
        history = _history_path(self.tmp_path)
        _write_lines(
            history,
            [{"display": "hi", "timestamp": _ms("2026-08-09T10:00:00"), "workspace": _wd("frontend")}],
        )
        tailer = ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path)
        tailer.poll()

        with history.open("a") as output:
            output.write(json.dumps({"display": "hi again", "timestamp": _ms("2026-08-09T10:00:05"), "workspace": _wd("backend")}) + "\n")
        tailer.poll()

        self.assertEqual(len(self._events("frontend")), 1)
        self.assertEqual(len(self._events("backend")), 1)
        frontend_offset = json.loads(self.r.get(prefix(POD, self.tenant, "frontend", "activity.offset")))["offsets"][str(history)]
        backend_offset = json.loads(self.r.get(prefix(POD, self.tenant, "backend", "activity.offset")))["offsets"][str(history)]
        self.assertEqual(frontend_offset, history.stat().st_size)
        self.assertEqual(backend_offset, history.stat().st_size)

    def test_agy_ignores_a_line_with_no_matching_workspace(self):
        self.r.set(prefix(POD, self.tenant, "sme-2", "launch"), "agy")
        _write_lines(
            _history_path(self.tmp_path),
            [
                {"display": "welcome", "timestamp": _ms("2026-08-09T10:00:00")},
                {"display": "hi", "timestamp": _ms("2026-08-09T10:00:01"), "workspace": _wd("sme-2")},
            ],
        )
        ActivityTailer(self.r, pod=POD, tenant=self.tenant, home_root=self.tmp_path).poll()
        self.assertEqual(self._events(), [
            {"v": 1, "agent": "sme-2", "ts": "2026-08-09T10:00:01.000Z", "kind": "input"}
        ])


if __name__ == "__main__":
    unittest.main()
