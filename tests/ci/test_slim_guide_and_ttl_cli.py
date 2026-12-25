"""Isolated unit tests for PoC Part 2:
- `[board]` `add` / `done` notices explicitly carry `ttl=2, hops=0` (never inheriting `H_MESH_TURN_TTL`)
- `send` / `broadcast` `--ttl` validation & `H_MESH_TURN_TTL` / `H_MESH_TURN_HOPS` /
  `H_MESH_TURN_CORRELATION_ID` inheritance (colleague & interoffice inherit; direct non-interoffice
  `api` keeps fresh `DEFAULT_TTL` while inheriting `correlation_id`)
- Slim `AGENTS.md` byte budgets (`< 1,600` B colleague / `< 1,800` B lead) & invariants across
  `tmux` / `headless` / `openshell` x colleague / lead.
"""

from __future__ import annotations

import os
import sys
import unittest
from collections import defaultdict, deque
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
H_APP = REPO_ROOT / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.envelope import DEFAULT_TTL, parse
from core.keys import interoffice_participants_key, prefix
from modules.office import cli as office_cli
from modules.tmux.ops import generate_agents_md

POD = "p"
TENANT = "t"
CORR = "a1b2c3d4e5f60718293a4b5c6d7e8f90"


def _k(agent: str | None = None, resource: str | None = None) -> str:
    return prefix(POD, TENANT, agent=agent, resource=resource)


class _FakeRedis:
    """In-memory Redis double (zero live Redis)."""

    def __init__(self) -> None:
        self.kv: dict[str, bytes] = {}
        self.hashes: dict[str, dict[bytes, bytes]] = defaultdict(dict)
        self.lists: dict[str, deque[bytes]] = defaultdict(deque)

    @staticmethod
    def _b(v) -> bytes:
        return v if isinstance(v, bytes) else str(v).encode("utf-8")

    def get(self, key: str):
        return self.kv.get(key)

    def set(self, key: str, value, nx: bool = False, ex=None, px=None):
        if nx and key in self.kv:
            return False
        self.kv[key] = self._b(value)
        return True

    def hset(self, key: str, field=None, value=None, mapping=None) -> int:
        h = self.hashes[key]
        if mapping:
            for fk, fv in mapping.items():
                h[self._b(fk)] = self._b(fv)
            return len(mapping)
        h[self._b(field)] = self._b(value)
        return 1

    def hget(self, key: str, field):
        return self.hashes.get(key, {}).get(self._b(field))

    def hgetall(self, key: str):
        return dict(self.hashes.get(key, {}))

    def hkeys(self, key: str):
        return list(self.hashes.get(key, {}).keys())

    def hexists(self, key: str, field) -> bool:
        return self._b(field) in self.hashes.get(key, {})

    def hdel(self, key: str, *fields) -> int:
        h = self.hashes.get(key)
        if not h:
            return 0
        removed = 0
        for f in fields:
            if h.pop(self._b(f), None) is not None:
                removed += 1
        return removed

    def rpush(self, key: str, *values) -> int:
        for v in values:
            self.lists[key].append(self._b(v))
        return len(self.lists[key])

    def lrange(self, key: str, start: int, end: int):
        items = list(self.lists.get(key, ()))
        if end == -1:
            return items[start:]
        return items[start : end + 1]


def _seed_registry(r: _FakeRedis, mapping: dict[str, str]) -> None:
    r.hset(_k(resource="registry"), mapping=mapping)


def _sent(r: _FakeRedis, sender: str) -> list[dict]:
    return [parse(raw) for raw in r.lrange(_k(sender, "egress"), 0, -1)]


class TestCliTtlAndTurnInheritance(unittest.TestCase):
    def test_board_add_and_done_notices_always_use_ttl2_hops0_even_under_turn_ttl1(self) -> None:
        r = _FakeRedis()
        _seed_registry(r, {"pm": "headless", "worker": "headless"})

        turn_env = {
            "H_MESH_TURN_TTL": "1",
            "H_MESH_TURN_HOPS": "15",
            "H_MESH_TURN_CORRELATION_ID": CORR,
        }
        with patch.dict(os.environ, turn_env, clear=False):
            office_cli._announce_assignment(
                r, pod=POD, tenant=TENANT, source="pm", target="worker",
                ticket_id=CORR, title="Test ttl2",
            )
            ok = office_cli._send_board_notice(
                r, pod=POD, tenant=TENANT, source="worker", destination="pm",
                text='[board] worker finished ticket a1b2c3d4 "Test ttl2" (completed). Notice only, no reply needed.',
            )
            self.assertTrue(ok)

        (add_notice,) = _sent(r, "pm")
        self.assertEqual(add_notice["ttl"], 2)
        self.assertEqual(add_notice["hops"], 0)
        self.assertNotEqual(add_notice["correlation_id"], CORR)

        (done_notice,) = _sent(r, "worker")
        self.assertEqual(done_notice["ttl"], 2)
        self.assertEqual(done_notice["hops"], 0)
        self.assertNotEqual(done_notice["correlation_id"], CORR)

    def test_send_inherits_turn_ttl_for_colleagues_and_interoffice_but_keeps_fresh_ttl_for_direct_api(self) -> None:
        r = _FakeRedis()
        _seed_registry(r, {
            "coder": "headless",
            "reviewer": "headless",
            "api": "api",
            "telegram": "api",
            "relay": "api",
        })
        r.hset(interoffice_participants_key(POD, TENANT), "relay", "1")

        turn_env = {
            "H_MESH_TURN_TTL": "1",
            "H_MESH_TURN_HOPS": "15",
            "H_MESH_TURN_CORRELATION_ID": CORR,
        }
        with (
            patch.dict(os.environ, turn_env, clear=False),
            patch.object(office_cli, "_context", return_value=(r, POD, TENANT, "coder")),
        ):
            office_cli._send_command(["-a", "reviewer", "to peer"])
            office_cli._send_command(["-a", "api", "to human"])
            office_cli._send_command(["-a", "telegram", "to telegram"])
            office_cli._send_command(["-a", "relay", "to relay"])

        env_peer, env_api, env_tg, env_relay = _sent(r, "coder")

        # Colleague inherits H_MESH_TURN_TTL=1 (switch decrements 1->0 and drops runaway cycles)
        self.assertEqual(env_peer["ttl"], 1)
        self.assertEqual(env_peer["hops"], 15)
        self.assertEqual(env_peer["correlation_id"], CORR)

        # Direct non-interoffice api clients get fresh DEFAULT_TTL + hops=0, preserving correlation_id
        for human_env in (env_api, env_tg):
            self.assertEqual(human_env["ttl"], DEFAULT_TTL)
            self.assertEqual(human_env["hops"], 0)
            self.assertEqual(human_env["correlation_id"], CORR)

        # Inter-office participant (relay) is NOT a direct human api client -> inherits turn TTL/hops
        self.assertEqual(env_relay["ttl"], 1)
        self.assertEqual(env_relay["hops"], 15)
        self.assertEqual(env_relay["correlation_id"], CORR)

    def test_malformed_turn_env_values_fall_back_safely_to_defaults(self) -> None:
        r = _FakeRedis()
        _seed_registry(r, {"coder": "headless", "reviewer": "headless"})

        for bad_ttl, bad_hops, bad_corr in (
            ("0", "-1", "short"),
            ("1000", "1000", "Z" * 32),
            ("abc", "xyz", ""),
        ):
            r.lists.clear()
            bad_env = {
                "H_MESH_TURN_TTL": bad_ttl,
                "H_MESH_TURN_HOPS": bad_hops,
                "H_MESH_TURN_CORRELATION_ID": bad_corr,
            }
            with (
                patch.dict(os.environ, bad_env, clear=False),
                patch.object(office_cli, "_context", return_value=(r, POD, TENANT, "coder")),
            ):
                office_cli._send_command(["-a", "reviewer", "hi"])
            (env,) = _sent(r, "coder")
            self.assertEqual(env["ttl"], DEFAULT_TTL, bad_env)
            self.assertEqual(env["hops"], 0, bad_env)
            self.assertEqual(len(env["correlation_id"]), 32)
            self.assertNotEqual(env["correlation_id"], bad_corr)

    def test_explicit_ttl_flag_on_send_and_broadcast_and_fail_closed_validation(self) -> None:
        r = _FakeRedis()
        _seed_registry(r, {"lead": "headless", "coder": "tmux", "worker": "headless", "api": "api"})

        turn_env = {
            "H_MESH_TURN_TTL": "5",
            "H_MESH_TURN_HOPS": "11",
            "H_MESH_TURN_CORRELATION_ID": CORR,
        }
        with (
            patch.dict(os.environ, turn_env, clear=False),
            patch.object(office_cli, "_context", return_value=(r, POD, TENANT, "lead")),
        ):
            office_cli._send_command(["-a", "worker", "--ttl", "2", "one-way notice"])
            office_cli._send_command(["-a", "api", "--ttl", "999", "explicit high ttl"])
            office_cli._broadcast_command(["--include-headless", "inherited broadcast"])
            office_cli._broadcast_command(["--include-headless", "--ttl", "2", "explicit broadcast"])

        envs = _sent(r, "lead")
        self.assertEqual(len(envs), 6)
        self.assertEqual((envs[0]["ttl"], envs[0]["hops"], envs[0]["correlation_id"]), (2, 0, CORR))
        self.assertEqual((envs[1]["ttl"], envs[1]["hops"], envs[1]["correlation_id"]), (999, 0, CORR))
        # Broadcast without --ttl inherits H_MESH_TURN_TTL=5, H_MESH_TURN_HOPS=11
        for env in envs[2:4]:
            self.assertEqual((env["ttl"], env["hops"], env["correlation_id"]), (5, 11, CORR))
        # Broadcast with --ttl 2 uses explicit ttl=2, hops=0
        for env in envs[4:6]:
            self.assertEqual((env["ttl"], env["hops"], env["correlation_id"]), (2, 0, CORR))

        # Invalid --ttl values fail closed (exit 2)
        for bad in ("0", "-1", "1000", "abc", "1.5"):
            with self.assertRaises(SystemExit) as ctx:
                office_cli._send_command(["-a", "worker", "--ttl", bad, "hi"])
            self.assertEqual(ctx.exception.code, 2, f"send --ttl {bad!r}")
            with self.assertRaises(SystemExit) as ctx_b:
                office_cli._broadcast_command(["--ttl", bad, "hi"])
            self.assertEqual(ctx_b.exception.code, 2, f"broadcast --ttl {bad!r}")

        # Cross-office send rejects --ttl fail-closed
        with patch.object(office_cli, "_context", return_value=(r, POD, TENANT, "lead")):
            with self.assertRaises(office_cli.OfficeError):
                office_cli._send_command(["--office", "remote", "-a", "bob", "--ttl", "2", "hi"])
            with self.assertRaises(office_cli.OfficeError):
                office_cli._send_command(["-a", "remote/bob", "--ttl", "2", "hi"])


class TestSlimAgentsMdBudgetsAndInvariants(unittest.TestCase):
    def test_slim_agents_md_budgets_and_invariants_across_modes_and_roles(self) -> None:
        for port_type in ("tmux", "headless", "openshell"):
            for role, agent, lead, limit in (
                ("colleague", "coder", "architect", 1600),
                ("lead", "architect", "architect", 1800),
            ):
                guide = generate_agents_md(agent, "office", lead=lead, port_type=port_type)
                size = len(guide.encode("utf-8"))
                self.assertLess(size, limit, f"{port_type}/{role}: {size} >= {limit}")
                self.assertLessEqual(len(guide.splitlines()), 26, f"{port_type}/{role} too many lines")
                self.assertIn(f"You are **{agent}**, an agent in this office.", guide)
                self.assertIn("`[from <name>] …`", guide)
                self.assertIn("`[from <office>/<agent>] …`", guide)
                self.assertIn("`api`", guide)
                self.assertIn("`--stdin`/`--file`", guide)
                self.assertIn("`h-mesh-agent --help`", guide)
                self.assertIn("116771890+h-network@users.noreply.github.com", guide)
                self.assertNotIn("h-mesh-office", guide)

                if role == "lead":
                    self.assertIn("You are the lead of this office.", guide)
                    self.assertIn("`h-mesh-agent status`", guide)
                else:
                    self.assertIn("architect is the lead of this office.", guide)
                    self.assertNotIn("`h-mesh-agent status`", guide)

                if port_type in ("headless", "openshell"):
                    self.assertIn("auto-deliver stdout back", guide)
                    self.assertIn("Peer replies and `[board]` notices do **not** send stdout back", guide)
                    self.assertIn('rolling `"office"` context', guide)
                    self.assertNotIn("Terminal output never reaches senders", guide)
                else:
                    self.assertIn("Terminal output never reaches senders", guide)
                    self.assertIn('"hi"', guide)
                    self.assertNotIn("Do NOT also run", guide)

    def test_module_readmes_document_ttl2_inheritance_and_slim_guide(self) -> None:
        office_doc = (REPO_ROOT / "h-app" / "modules" / "office" / "README.md").read_text(encoding="utf-8")
        self.assertIn("--ttl", office_doc)
        self.assertIn("H_MESH_TURN_TTL", office_doc)
        self.assertIn("ttl=2", office_doc)

        tmux_doc = (REPO_ROOT / "h-app" / "modules" / "tmux" / "README.md").read_text(encoding="utf-8")
        self.assertIn("1,600", tmux_doc)
        self.assertIn("1,800", tmux_doc)
        self.assertIn("terminal output never reaches senders", tmux_doc)


if __name__ == "__main__":
    unittest.main()
