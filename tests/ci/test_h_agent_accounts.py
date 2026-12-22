"""Sprint 2A: h-agent named private accounts, list_cli_accounts, conflict-free
AGENT_ACCOUNT env resolution, Codex device-auth login.sh fallback, and
Dockerfile H_AGENT_INSTALL_UI=0."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
H_APP = REPO_ROOT / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from lib.profile_env import (
    claude_state_path,
    cli_config_dir,
    is_valid_account_name,
    list_cli_accounts,
    private_account_dir,
    private_default_dir,
    resolve_claude_profile_env,
)
from modules.headless import port as headless_port
from modules.openshell import port as openshell_port
from modules.tmux import ops as tmux_ops


class _MiniRedis:
    def get(self, _key: str):
        return None


def _make_private(base: Path, cli: str, account: str = "default") -> Path:
    base.mkdir(parents=True, exist_ok=True)
    base.chmod(0o755)
    h_agent_dir = base / "h-agent"
    h_agent_dir.mkdir(exist_ok=True)
    h_agent_dir.chmod(0o700)
    accounts_dir = h_agent_dir / "accounts"
    accounts_dir.mkdir(exist_ok=True)
    accounts_dir.chmod(0o700)
    cli_dir = accounts_dir / cli
    cli_dir.mkdir(exist_ok=True)
    cli_dir.chmod(0o700)
    d = cli_dir / account
    d.mkdir(exist_ok=True)
    d.chmod(0o700)
    return d


def test_private_account_dir_and_config_resolution_for_named_accounts(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    xdg = tmp_path / "xdg"

    priv_default = _make_private(home / ".config", "claude", "default")
    priv_work = _make_private(home / ".config", "claude", "work")
    priv_codex_team = _make_private(home / ".config", "codex", "team.prod")
    priv_grok_u = _make_private(home / ".config", "grok", "_acct-1")

    assert private_default_dir("claude", home_dir=home) == priv_default
    assert private_account_dir("claude", None, home_dir=home) == priv_default
    assert private_account_dir("claude", "", home_dir=home) == priv_default
    assert private_account_dir("claude", "default", home_dir=home) == priv_default
    assert private_account_dir("claude", "work", home_dir=home) == priv_work
    assert private_account_dir("codex", "team.prod", home_dir=home) == priv_codex_team
    assert private_account_dir("grok", "_acct-1", home_dir=home) == priv_grok_u
    assert private_account_dir("claude", "absent", home_dir=home) is None

    # cli_config_dir & claude_state_path prefer validated private named accounts, else legacy ~/.<cli>-<profile>
    assert cli_config_dir("claude", "work", home_dir=home) == priv_work
    assert claude_state_path("work", home_dir=home) == priv_work / ".claude.json"
    assert cli_config_dir("codex", "team.prod", home_dir=home) == priv_codex_team
    assert cli_config_dir("grok", "_acct-1", home_dir=home) == priv_grok_u
    assert cli_config_dir("claude", "legacyonly", home_dir=home) == home / ".claude-legacyonly"
    assert claude_state_path("legacyonly", home_dir=home) == home / ".claude-legacyonly" / ".claude.json"

    # XDG_CONFIG_HOME override works for named accounts
    priv_xdg_work = _make_private(xdg, "claude", "work")
    assert private_account_dir("claude", "work", home_dir=home, environ={"XDG_CONFIG_HOME": str(xdg)}) == priv_xdg_work
    assert cli_config_dir("claude", "work", home_dir=home, environ={"XDG_CONFIG_HOME": str(xdg)}) == priv_xdg_work
    assert claude_state_path("work", home_dir=home, environ={"XDG_CONFIG_HOME": str(xdg)}) == priv_xdg_work / ".claude.json"

    # Invalid account names are rejected cleanly
    for bad_name in ("", "-leading-dash", ".hidden", "a..b", "..", "a/b", "a b", "a" * 256):
        assert not is_valid_account_name(bad_name)
        if bad_name:
            assert private_account_dir("claude", bad_name, home_dir=home) is None

    # Bad permissions (0755 on named account dir) -> rejected, falls back to legacy
    priv_work.chmod(0o755)
    assert private_account_dir("claude", "work", home_dir=home) is None
    assert cli_config_dir("claude", "work", home_dir=home) == home / ".claude-work"
    priv_work.chmod(0o700)
    assert private_account_dir("claude", "work", home_dir=home) == priv_work

    # Symlinked named account dir -> rejected, falls back to legacy
    outside = tmp_path / "outside"
    outside.mkdir()
    outside.chmod(0o700)
    (home / ".config" / "h-agent" / "accounts" / "claude" / "symlinked").symlink_to(outside)
    assert private_account_dir("claude", "symlinked", home_dir=home) is None
    assert cli_config_dir("claude", "symlinked", home_dir=home) == home / ".claude-symlinked"

    # Wrong owner UID -> rejected, falls back to legacy
    real_euid = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: real_euid + 1)
    assert private_account_dir("claude", "work", home_dir=home) is None
    assert cli_config_dir("claude", "work", home_dir=home) == home / ".claude-work"
    monkeypatch.setattr(os, "geteuid", lambda: real_euid)

    with pytest.raises(ValueError, match="unsupported cli"):
        private_account_dir("agy", "work", home_dir=home)


def test_list_cli_accounts_combines_private_and_legacy_safely(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    outside.chmod(0o700)

    # agy always returns ["default"] only
    assert list_cli_accounts("agy", home_dir=home) == ["default"]
    with pytest.raises(ValueError, match="unsupported cli"):
        list_cli_accounts("vim", home_dir=home)

    # Empty home returns ["default"]
    assert list_cli_accounts("claude", home_dir=home) == ["default"]

    # Populate private 0700 accounts + invalid/unsafe entries under accounts/claude/
    _make_private(home / ".config", "claude", "default")
    _make_private(home / ".config", "claude", "zeta")
    priv_shared = _make_private(home / ".config", "claude", "shared")
    # Unreadable credential inside private account must never be touched by list_cli_accounts
    cred = priv_shared / ".h-agent-token"
    cred.write_text("secret", encoding="utf-8")
    cred.chmod(0o000)

    bad_mode = _make_private(home / ".config", "claude", "worldreadable")
    bad_mode.chmod(0o755)
    claude_root = home / ".config" / "h-agent" / "accounts" / "claude"
    (claude_root / "symacct").symlink_to(outside)
    (claude_root / "notadir").write_text("file", encoding="utf-8")
    (claude_root / "a..b").mkdir(mode=0o700)
    (claude_root / "-dash").mkdir(mode=0o700)
    (claude_root / ".dot").mkdir(mode=0o700)

    # Populate legacy ~/.claude-<name> dirs + unsafe/duplicate entries
    (home / ".claude-alpha").mkdir()
    (home / ".claude-shared").mkdir()  # overlaps with private "shared" -> deduplicated
    (home / ".claude-default").mkdir()  # excluded from named list ("default" stays first once)
    (home / ".claude-legacysym").symlink_to(outside)
    (home / ".claude-legacyfile").write_text("file", encoding="utf-8")
    (home / ".claude-bad..name").mkdir()
    (home / ".claude--leading").mkdir()

    try:
        assert list_cli_accounts("claude", home_dir=home) == ["default", "alpha", "shared", "zeta"]
    finally:
        cred.chmod(0o600)

    # Works for codex and grok as well, honoring XDG_CONFIG_HOME
    xdg = tmp_path / "custom-xdg"
    _make_private(xdg, "codex", "corp")
    (home / ".codex-personal").mkdir()
    assert list_cli_accounts("codex", home_dir=home, environ={"XDG_CONFIG_HOME": str(xdg)}) == [
        "default",
        "corp",
        "personal",
    ]
    _make_private(xdg, "grok", "g1")
    (home / ".grok-g2").mkdir()
    assert list_cli_accounts("grok", home_dir=home, environ={"XDG_CONFIG_HOME": str(xdg)}) == [
        "default",
        "g1",
        "g2",
    ]


def test_resolve_claude_profile_env_conflict_free_matrix(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    priv_claude = _make_private(home / ".config", "claude", "work")
    priv_codex = _make_private(home / ".config", "codex", "work")
    priv_grok = _make_private(home / ".config", "grok", "work")
    clean_env = {"HOME": str(home)}

    # 1. Default profile omits AGENT_ACCOUNT & config dirs; emits token only for claude / cli=None
    for prof in (None, "", "default"):
        assert resolve_claude_profile_env(prof, home_dir=str(home), cli="claude", environ=clean_env) == {}
        assert resolve_claude_profile_env(
            prof, home_dir=str(home), cli="claude", environ={**clean_env, "CLAUDE_OAUTH_TOKEN_DEFAULT": "tok-def"}
        ) == {"CLAUDE_CODE_OAUTH_TOKEN": "tok-def"}
        for non_claude in ("codex", "grok", "agy"):
            assert resolve_claude_profile_env(
                prof, home_dir=str(home), cli=non_claude, environ={**clean_env, "CLAUDE_OAUTH_TOKEN_DEFAULT": "tok-def"}
            ) == {}

    # 2. Named private account without local provider & without explicit OAuth token -> AGENT_ACCOUNT ONLY
    for cli in ("claude", "codex", "grok"):
        res = resolve_claude_profile_env("work", home_dir=str(home), cli=cli, has_local_provider=False, environ=clean_env)
        assert res == {"AGENT_ACCOUNT": "work"}
        for conflicting in ("CLAUDE_CONFIG_DIR", "CODEX_HOME", "GROK_HOME", "CLAUDE_CODE_OAUTH_TOKEN"):
            assert conflicting not in res

    # agy always returns {} (native default only, even for a named profile)
    assert resolve_claude_profile_env("work", home_dir=str(home), cli="agy", environ=clean_env) == {}
    assert resolve_claude_profile_env(
        "work", home_dir=str(home), cli="agy", environ={**clean_env, "CLAUDE_OAUTH_TOKEN_WORK": "sk-explicit-work"}
    ) == {}

    # 3. Named private account WITH local provider -> omits AGENT_ACCOUNT, emits ONLY the hired CLI's dir
    res_prov = resolve_claude_profile_env(
        "work", home_dir=str(home), cli="claude", has_local_provider=True, environ=clean_env
    )
    assert res_prov == {"CLAUDE_CONFIG_DIR": str(priv_claude)}

    res_codex_prov = resolve_claude_profile_env(
        "work",
        home_dir=str(home),
        cli="codex",
        has_local_provider=True,
        environ={**clean_env, "CLAUDE_OAUTH_TOKEN_WORK": "sk-explicit-work"},
    )
    assert res_codex_prov == {"CODEX_HOME": str(priv_codex)}

    res_grok_prov = resolve_claude_profile_env(
        "work",
        home_dir=str(home),
        cli="grok",
        has_local_provider=True,
        environ={**clean_env, "CLAUDE_OAUTH_TOKEN_WORK": "sk-explicit-work"},
    )
    assert res_grok_prov == {"GROK_HOME": str(priv_grok)}

    # 4. Named private account WITH explicit CLAUDE_OAUTH_TOKEN_WORK -> omits AGENT_ACCOUNT for claude ONLY
    res_tok = resolve_claude_profile_env(
        "work",
        home_dir=str(home),
        cli="claude",
        has_local_provider=False,
        environ={**clean_env, "CLAUDE_OAUTH_TOKEN_WORK": "sk-explicit-work"},
    )
    assert res_tok == {
        "CLAUDE_CONFIG_DIR": str(priv_claude),
        "CLAUDE_CODE_OAUTH_TOKEN": "sk-explicit-work",
    }
    # Claude token override must NOT suppress codex/grok private AGENT_ACCOUNT or inject CLAUDE_CODE_OAUTH_TOKEN
    assert resolve_claude_profile_env(
        "work",
        home_dir=str(home),
        cli="codex",
        has_local_provider=False,
        environ={**clean_env, "CLAUDE_OAUTH_TOKEN_WORK": "sk-explicit-work"},
    ) == {"AGENT_ACCOUNT": "work"}

    # 5. Legacy named profile (no private dir) -> scoped strictly to the hired CLI
    assert resolve_claude_profile_env(
        "legacy", home_dir=str(home), cli="claude", has_local_provider=False, environ=clean_env
    ) == {"CLAUDE_CONFIG_DIR": str(home / ".claude-legacy")}
    assert resolve_claude_profile_env(
        "legacy",
        home_dir=str(home),
        cli="codex",
        has_local_provider=False,
        environ={**clean_env, "CLAUDE_OAUTH_TOKEN_LEGACY": "sk-legacy"},
    ) == {"CODEX_HOME": str(home / ".codex-legacy")}
    assert resolve_claude_profile_env(
        "legacy",
        home_dir=str(home),
        cli="grok",
        has_local_provider=False,
        environ={**clean_env, "CLAUDE_OAUTH_TOKEN_LEGACY": "sk-legacy"},
    ) == {"GROK_HOME": str(home / ".grok-legacy")}

    # 6. Backward-compatible call with cli=None preserves CLAUDE_CONFIG_DIR + CODEX_HOME
    res_compat = resolve_claude_profile_env("legacy", home_dir=str(home), environ=clean_env)
    assert res_compat == {
        "CLAUDE_CONFIG_DIR": str(home / ".claude-legacy"),
        "CODEX_HOME": str(home / ".codex-legacy"),
    }


def test_window_env_headless_and_openshell_wire_agent_account_and_scrub_ambient(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from modules.openshell.client import ExecChunk, ExecResult

    home = tmp_path / "home"
    home.mkdir()
    priv_claude = _make_private(home / ".config", "claude", "work")
    priv_codex = _make_private(home / ".config", "codex", "work")
    _make_private(home / ".config", "grok", "work")

    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("H_MESH_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_WORK", raising=False)
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_DEFAULT", raising=False)
    monkeypatch.delenv("CODEX_AUTH_JSON_WORK", raising=False)
    monkeypatch.delenv("GROK_AUTH_JSON_WORK", raising=False)

    # Literal expected scrubbed keys per CLI (independent of agent_account_conflict_vars)
    expected_conflicts = {
        "claude": (
            "CLAUDE_CONFIG_DIR",
            "CODEX_HOME",
            "GROK_HOME",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "AGENT_PROVIDER_URL",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_USE_FOUNDRY",
        ),
        "codex": (
            "CLAUDE_CONFIG_DIR",
            "CODEX_HOME",
            "GROK_HOME",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "AGENT_PROVIDER_URL",
            "OPENAI_API_KEY",
            "OPENAI_BASE_URL",
            "CODEX_API_KEY",
        ),
        "grok": (
            "CLAUDE_CONFIG_DIR",
            "CODEX_HOME",
            "GROK_HOME",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "AGENT_PROVIDER_URL",
            "XAI_API_KEY",
            "XAI_BASE_URL",
            "GROK_API_KEY",
            "GROK_AUTH_PATH",
            "GROK_AUTH_PROVIDER_COMMAND",
            "GROK_MODELS_BASE_URL",
            "GROK_MODELS_LIST_URL",
        ),
    }

    def _u_pairs(argv: list[str]) -> list[list[str]]:
        return [argv[i : i + 2] for i in range(len(argv) - 1)]

    # 0. Unconditional `env -u`: even when reconciler os.environ is CLEAN (none of the
    # conflict vars or AGENT_ACCOUNT exist in os.environ), window_env STILL emits `-u`
    # so a pre-existing tmux server/session cannot leak stale values into new panes.
    all_conflict_vars = {v for group in expected_conflicts.values() for v in group}
    for var in (*all_conflict_vars, "AGENT_ACCOUNT"):
        monkeypatch.delenv(var, raising=False)

    argv_clean_def = tmux_ops.window_env("bob", cli="claude", profile="default", tenant="t", cwd=str(tmp_path / "w"))
    assert ["-u", "AGENT_ACCOUNT"] in _u_pairs(argv_clean_def)

    for cli, conflicts in expected_conflicts.items():
        argv_clean_priv = tmux_ops.window_env("bob", cli=cli, profile="work", tenant="t", cwd=str(tmp_path / "w"))
        assert "AGENT_ACCOUNT=work" in argv_clean_priv
        assert f"XDG_CONFIG_HOME={home / '.config'}" in argv_clean_priv
        pairs = _u_pairs(argv_clean_priv)
        for var in conflicts:
            assert ["-u", var] in pairs, f"missing unconditional -u {var} for {cli}"

    # 1. Poison ALL conflict vars + stale AGENT_ACCOUNT in os.environ and test all 3 CLIs
    # across both tmux window_env and headless _build_env.
    monkeypatch.setenv("AGENT_ACCOUNT", "stale-ambient")
    for var in all_conflict_vars:
        monkeypatch.setenv(var, f"ambient-{var}")

    for cli, conflicts in expected_conflicts.items():
        argv_priv = tmux_ops.window_env("bob", cli=cli, profile="work", tenant="t", cwd=str(tmp_path / "w"))
        assert "AGENT_ACCOUNT=work" in argv_priv
        assert f"XDG_CONFIG_HOME={home / '.config'}" in argv_priv
        pairs = _u_pairs(argv_priv)
        for var in conflicts:
            assert ["-u", var] in pairs, f"missing -u {var} for {cli}"
            assert not any(a.startswith(f"{var}=") for a in argv_priv)

        hl_priv = headless_port._build_env(_MiniRedis(), "p", "t", "bob", "work", None, cli=cli)
        assert hl_priv["AGENT_ACCOUNT"] == "work"
        assert hl_priv["XDG_CONFIG_HOME"] == str(home / ".config")
        for var in conflicts:
            assert var not in hl_priv, f"headless leaked {var} for {cli}"

    # 2. Invalid ambient XDG_CONFIG_HOME (relative or traversal) -> local ports explicitly
    # export validated `$HOME/.config` alongside AGENT_ACCOUNT so h-agent never sees bad XDG.
    for bad_xdg in ("relative/xdg", f"{tmp_path}/a/../b"):
        monkeypatch.setenv("XDG_CONFIG_HOME", bad_xdg)
        argv_xdg = tmux_ops.window_env("bob", cli="claude", profile="work", tenant="t", cwd=str(tmp_path / "w"))
        assert "AGENT_ACCOUNT=work" in argv_xdg
        assert f"XDG_CONFIG_HOME={home / '.config'}" in argv_xdg
        hl_xdg = headless_port._build_env(_MiniRedis(), "p", "t", "bob", "work", None, cli="claude")
        assert hl_xdg["AGENT_ACCOUNT"] == "work"
        assert hl_xdg["XDG_CONFIG_HOME"] == str(home / ".config")

    # Valid custom XDG_CONFIG_HOME -> exported explicitly alongside AGENT_ACCOUNT
    custom_xdg = tmp_path / "valid-xdg"
    _make_private(custom_xdg, "claude", "work")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(custom_xdg))
    argv_cxdg = tmux_ops.window_env("bob", cli="claude", profile="work", tenant="t", cwd=str(tmp_path / "w"))
    assert "AGENT_ACCOUNT=work" in argv_cxdg
    assert f"XDG_CONFIG_HOME={custom_xdg}" in argv_cxdg
    hl_cxdg = headless_port._build_env(_MiniRedis(), "p", "t", "bob", "work", None, cli="claude")
    assert hl_cxdg["AGENT_ACCOUNT"] == "work"
    assert hl_cxdg["XDG_CONFIG_HOME"] == str(custom_xdg)
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)

    # tmux window_env with default profile or local provider -> scrubs stray ambient AGENT_ACCOUNT
    argv_def = tmux_ops.window_env("bob", cli="claude", profile="default", tenant="t", cwd=str(tmp_path / "w"))
    assert not any(a.startswith("AGENT_ACCOUNT=") for a in argv_def)
    assert ["-u", "AGENT_ACCOUNT"] in _u_pairs(argv_def)

    argv_prov = tmux_ops.window_env(
        "bob",
        cli="claude",
        profile="work",
        provider={"url": "http://127.0.0.1:8000", "model": "m"},
        tenant="t",
        cwd=str(tmp_path / "w"),
    )
    assert not any(a.startswith("AGENT_ACCOUNT=") for a in argv_prov)
    assert ["-u", "AGENT_ACCOUNT"] in _u_pairs(argv_prov)
    assert f"CLAUDE_CONFIG_DIR={priv_claude}" in argv_prov

    # headless _build_env with local provider -> strips ambient AGENT_ACCOUNT, sets CODEX_HOME to private dir
    hl_prov = headless_port._build_env(
        _MiniRedis(), "p", "t", "bob", "work", {"url": "http://127.0.0.1:8000", "model": "m"}, cli="codex"
    )
    assert "AGENT_ACCOUNT" not in hl_prov
    assert hl_prov["CODEX_HOME"] == str(priv_codex)

    # headless _build_env with default profile -> strips ambient AGENT_ACCOUNT
    hl_def = headless_port._build_env(_MiniRedis(), "p", "t", "bob", None, None, cli="claude")
    assert "AGENT_ACCOUNT" not in hl_def

    # 2b. Outside AGENT_ACCOUNT mode (default and legacy profiles): unrelated CLIs' ambient
    # config dirs and CLAUDE_CODE_OAUTH_TOKEN are scrubbed in headless._build_env AND
    # unconditionally `-u`-unset in tmux.window_env (even when absent from reconciler os.environ).
    unrelated_matrix = {
        "claude": ("CODEX_HOME", "GROK_HOME"),
        "codex": ("CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN", "GROK_HOME"),
        "grok": ("CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN", "CODEX_HOME"),
        "agy": ("CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN", "CODEX_HOME", "GROK_HOME"),
    }
    for prof in (None, "default", "legacy"):
        # Clean reconciler os.environ -> window_env STILL emits unconditional `-u` pairs
        for var in (
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "CODEX_HOME",
            "GROK_HOME",
            "AGENT_ACCOUNT",
            "CLAUDE_OAUTH_TOKEN_DEFAULT",
            "CLAUDE_OAUTH_TOKEN_LEGACY",
            "CLAUDE_OAUTH_TOKEN_WORK",
            "CLAUDE_OAUTH_TOKEN_OTHER",
        ):
            monkeypatch.delenv(var, raising=False)
        for cli, expected_scrubs in unrelated_matrix.items():
            argv_uncond = tmux_ops.window_env("bob", cli=cli, profile=prof, tenant="t", cwd=str(tmp_path / "w"))
            pairs = _u_pairs(argv_uncond)
            assert ["-u", "AGENT_ACCOUNT"] in pairs
            for var in expected_scrubs:
                assert ["-u", var] in pairs, f"missing unconditional -u {var} for {cli}/{prof}"
            if cli in ("codex", "grok", "agy"):
                assert ["-u", "CLAUDE_OAUTH_TOKEN_DEFAULT"] in pairs
                if prof == "legacy":
                    assert ["-u", "CLAUDE_OAUTH_TOKEN_LEGACY"] in pairs

        # Poisoned ambient os.environ -> headless strips unrelated vars and tmux emits `-u`
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", "/ambient/claude")
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "ambient-claude-tok")
        monkeypatch.setenv("CODEX_HOME", "/ambient/codex")
        monkeypatch.setenv("GROK_HOME", "/ambient/grok")
        monkeypatch.setenv("AGENT_ACCOUNT", "ambient-acct")
        monkeypatch.setenv("CLAUDE_OAUTH_TOKEN_DEFAULT", "tok-def-secret")
        monkeypatch.setenv("CLAUDE_OAUTH_TOKEN_LEGACY", "tok-leg-secret")
        monkeypatch.setenv("CLAUDE_OAUTH_TOKEN_OTHER", "tok-other-secret")
        monkeypatch.setenv("CLAUDE_OAUTH_TOKEN_TEAM.A", "tok-punct-secret")
        for cli, expected_scrubs in unrelated_matrix.items():
            hl_env = headless_port._build_env(_MiniRedis(), "p", "t", "bob", prof, None, cli=cli)
            assert "AGENT_ACCOUNT" not in hl_env
            for var in expected_scrubs:
                assert var not in hl_env, f"headless leaked {var} into {cli}/{prof}"
            argv_poison = tmux_ops.window_env("bob", cli=cli, profile=prof, tenant="t", cwd=str(tmp_path / "w"))
            pairs = _u_pairs(argv_poison)
            for var in expected_scrubs:
                assert ["-u", var] in pairs, f"tmux missing -u {var} for {cli}/{prof}"
                assert not any(a.startswith(f"{var}=") for a in argv_poison)
            if cli in ("codex", "grok", "agy"):
                for tok_var in (
                    "CLAUDE_OAUTH_TOKEN_DEFAULT",
                    "CLAUDE_OAUTH_TOKEN_LEGACY",
                    "CLAUDE_OAUTH_TOKEN_OTHER",
                    "CLAUDE_OAUTH_TOKEN_TEAM.A",
                ):
                    assert tok_var not in hl_env, f"headless leaked {tok_var} into {cli}/{prof}"
                for tok_var in (
                    "CLAUDE_OAUTH_TOKEN_DEFAULT",
                    "CLAUDE_OAUTH_TOKEN_LEGACY",
                    "CLAUDE_OAUTH_TOKEN_OTHER",
                ):
                    assert ["-u", tok_var] in pairs, f"tmux missing -u {tok_var} for {cli}/{prof}"
        if prof == "legacy":
            # Same-CLI config dir is still emitted (not unset) for legacy profiles
            assert headless_port._build_env(_MiniRedis(), "p", "t", "bob", "legacy", None, cli="claude")["CLAUDE_CONFIG_DIR"] == str(home / ".claude-legacy")
            assert headless_port._build_env(_MiniRedis(), "p", "t", "bob", "legacy", None, cli="codex")["CODEX_HOME"] == str(home / ".codex-legacy")
            assert headless_port._build_env(_MiniRedis(), "p", "t", "bob", "legacy", None, cli="grok")["GROK_HOME"] == str(home / ".grok-legacy")

    # Non-Claude CLIs in AGENT_ACCOUNT mode ALSO scrub CLAUDE_OAUTH_TOKEN_* daemon inputs
    monkeypatch.setenv("CLAUDE_OAUTH_TOKEN_DEFAULT", "tok-def-secret")
    monkeypatch.setenv("CLAUDE_OAUTH_TOKEN_WORK", "tok-work-secret")
    for non_claude in ("codex", "grok"):
        hl_aa = headless_port._build_env(_MiniRedis(), "p", "t", "bob", "work", None, cli=non_claude)
        assert hl_aa["AGENT_ACCOUNT"] == "work"
        assert "CLAUDE_OAUTH_TOKEN_DEFAULT" not in hl_aa
        assert "CLAUDE_OAUTH_TOKEN_WORK" not in hl_aa
        argv_aa = tmux_ops.window_env("bob", cli=non_claude, profile="work", tenant="t", cwd=str(tmp_path / "w"))
        pairs_aa = _u_pairs(argv_aa)
        assert ["-u", "CLAUDE_OAUTH_TOKEN_DEFAULT"] in pairs_aa
        assert ["-u", "CLAUDE_OAUTH_TOKEN_WORK"] in pairs_aa
    for tok_var in (
        "CLAUDE_OAUTH_TOKEN_DEFAULT",
        "CLAUDE_OAUTH_TOKEN_LEGACY",
        "CLAUDE_OAUTH_TOKEN_WORK",
        "CLAUDE_OAUTH_TOKEN_OTHER",
        "CLAUDE_OAUTH_TOKEN_TEAM.A",
    ):
        monkeypatch.delenv(tok_var, raising=False)

    # 2c. Execution-boundary prefix scrub in tmux.window_env:
    # Even when CLAUDE_OAUTH_TOKEN_OTHER (or punctuated CLAUDE_OAUTH_TOKEN_TEAM.A) is
    # ABSENT from the reconciler's os.environ and present ONLY in the spawned child's
    # inherited env (stale tmux server/session), executing window_env + cmd strips ALL
    # CLAUDE_OAUTH_TOKEN_* while preserving exact argv, exit code, and same-CLI overrides.
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_OTHER", raising=False)
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_EXTRA_99", raising=False)
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_TEAM.A", raising=False)
    probe_code = (
        "import json, os, sys; "
        "print(json.dumps({"
        "'argv': sys.argv[1:], "
        "'leaked': sorted(k for k in os.environ if k.startswith('CLAUDE_OAUTH_TOKEN_')), "
        "'AGENT_ACCOUNT': os.environ.get('AGENT_ACCOUNT'), "
        "'XDG_CONFIG_HOME': os.environ.get('XDG_CONFIG_HOME'), "
        "'CODEX_HOME': os.environ.get('CODEX_HOME'), "
        "'GROK_HOME': os.environ.get('GROK_HOME'), "
        "'AGENT_NAME': os.environ.get('AGENT_NAME')"
        "})); "
        "sys.exit(7)"
    )
    stale_tmux_env = {
        **os.environ,
        "CLAUDE_OAUTH_TOKEN_OTHER": "stale-tmux-server-secret",
        "CLAUDE_OAUTH_TOKEN_EXTRA_99": "stale-tmux-extra-secret",
        "CLAUDE_OAUTH_TOKEN_TEAM.A": "stale-tmux-punct-secret",
    }
    for cli in ("codex", "grok", "agy"):
        for prof in ("work", "legacy"):
            argv_exec = tmux_ops.window_env("bob", cli=cli, profile=prof, tenant="t", cwd=str(tmp_path / "w"))
            proc = subprocess.run(
                argv_exec + [sys.executable, "-c", probe_code, "--flag", "arg with spaces"],
                env=stale_tmux_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert proc.returncode == 7, f"{cli}/{prof} exit={proc.returncode} stderr={proc.stderr}"
            data = json.loads(proc.stdout)
            assert data["argv"] == ["--flag", "arg with spaces"]
            assert data["leaked"] == [], f"{cli}/{prof} leaked {data['leaked']}"
            assert data["AGENT_NAME"] == "bob"
            if prof == "work" and cli in ("codex", "grok"):
                assert data["AGENT_ACCOUNT"] == "work"
                assert data["XDG_CONFIG_HOME"] == str(home / ".config")
            elif prof == "legacy" and cli == "codex":
                assert data["AGENT_ACCOUNT"] is None
                assert data["CODEX_HOME"] == str(home / ".codex-legacy")
            elif prof == "legacy" and cli == "grok":
                assert data["AGENT_ACCOUNT"] is None
                assert data["GROK_HOME"] == str(home / ".grok-legacy")
            elif cli == "agy":
                assert data["AGENT_ACCOUNT"] is None
                assert data["CODEX_HOME"] is None
                assert data["GROK_HOME"] is None

    # 3. openshell _build_exec_env & actual _exec_headless:
    # Named unstaged private account -> AGENT_ACCOUNT=work, no host config paths
    os_priv = openshell_port._build_exec_env(
        agent="bob", cli="claude", profile="work", provider_env=None, skip_permissions=None, claude_tools=None
    )
    assert os_priv == {"AGENT_NAME": "bob", "AGENT_ACCOUNT": "work"}

    # Local provider -> omits AGENT_ACCOUNT & vendor creds
    os_prov = openshell_port._build_exec_env(
        agent="bob",
        cli="claude",
        profile="work",
        provider_env={"AGENT_PROVIDER_URL": "http://127.0.0.1:8000"},
        skip_permissions=None,
        claude_tools=None,
    )
    assert "AGENT_ACCOUNT" not in os_prov
    assert os_prov["CLAUDE_CONFIG_DIR"] == "/sandbox/.claude"
    assert str(priv_claude) not in os_prov.values()

    # Staged CODEX_AUTH_JSON_WORK and GROK_AUTH_JSON_WORK on actual _exec_headless:
    # sets CODEX_HOME=/sandbox/.codex and GROK_HOME=/sandbox/.grok without AGENT_ACCOUNT
    class _FakeStream:
        def __init__(self, provider_name: str):
            payload = (
                f'{{"run_id":"r1","provider":"{provider_name}","sequence":1,"type":"run.started"}}\n'
                f'{{"run_id":"r1","provider":"{provider_name}","sequence":2,"type":"run.completed",'
                f'"status":"completed","duration_ms":5,"response":"ok"}}\n'
            ).encode("utf-8")
            self._items = [
                ExecChunk("stdout", payload),
                ExecResult(0, "", ""),
            ]

        def __iter__(self):
            return iter(self._items)

        def cancel(self):
            pass

    class _FakeOpenShellClient:
        def __init__(self, provider_name: str):
            self.provider_name = provider_name
            self.exec_calls = []
            self.stream_calls = []

        def get_sandbox(self, name: str):
            return SimpleNamespace(id="sbx-1", name=name)

        def exec_sandbox(self, sandbox_id, command, stdin=None, env=None, timeout_seconds=None):
            self.exec_calls.append((sandbox_id, command, stdin, env))
            return ExecResult(0, "", "")

        def exec_sandbox_stream(self, sandbox_id, command, stdin=None, env=None, timeout_seconds=None):
            self.stream_calls.append((sandbox_id, command, stdin, env))
            return _FakeStream(self.provider_name)

    monkeypatch.setenv("CODEX_AUTH_JSON_WORK", '{"tokens":{"access_token":"x"}}')
    codex_client = _FakeOpenShellClient("codex")
    res_codex = openshell_port._exec_headless(codex_client, "bob", "codex", "hi", profile="work", agent="bob")
    assert res_codex.ok
    assert len(codex_client.stream_calls) == 1
    codex_exec_env = codex_client.stream_calls[0][3]
    assert codex_exec_env["CODEX_HOME"] == "/sandbox/.codex"
    assert "AGENT_ACCOUNT" not in codex_exec_env
    assert any(cmd[-1] == "/sandbox/.codex/auth.json" for _, cmd, _, _ in codex_client.exec_calls)

    monkeypatch.setenv("GROK_AUTH_JSON_WORK", '{"api_key":"g"}')
    grok_client = _FakeOpenShellClient("grok")
    res_grok = openshell_port._exec_headless(grok_client, "bob", "grok", "hi", profile="work", agent="bob")
    assert res_grok.ok
    assert len(grok_client.stream_calls) == 1
    grok_exec_env = grok_client.stream_calls[0][3]
    assert grok_exec_env["GROK_HOME"] == "/sandbox/.grok"
    assert "AGENT_ACCOUNT" not in grok_exec_env
    assert any(cmd[-1] == "/sandbox/.grok/auth.json" for _, cmd, _, _ in grok_client.exec_calls)


def test_dockerfile_sets_h_agent_install_ui_zero_and_docs_match():
    dockerfile = (REPO_ROOT / "container" / "Dockerfile").read_text(encoding="utf-8")
    assert 'H_AGENT_VERSION="$H_AGENT_VERSION" H_AGENT_INSTALL_UI=0 bash /tmp/h-agent-install.sh' in dockerfile

    docs = (REPO_ROOT / "docs" / "container.md").read_text(encoding="utf-8")
    assert "H_AGENT_INSTALL_UI=0" in docs
    assert "--device-auth" in docs
    assert "named account" in docs.lower()

    os_readme = (REPO_ROOT / "h-app" / "modules" / "openshell" / "README.md").read_text(encoding="utf-8")
    assert "CODEX_HOME=/sandbox/.codex" in os_readme
    assert "GROK_HOME=/sandbox/.grok" in os_readme
    assert "AGENT_ACCOUNT" in os_readme
    assert "inside the sandbox" in os_readme


def test_bootstrap_login_sh_prefers_h_agent_account_login_with_legacy_fallback(tmp_path):
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    log_file = tmp_path / "docker.log"

    # Fake h-agent modeling real upstream main: `account login --help` exits 2,
    # while `account --help` exits 0 and lists `h-agent account login <cli> <name>`.
    fake_h_agent = fake_bin / "h-agent"
    fake_h_agent.write_text(
        "#!/usr/bin/env bash\n"
        'if [ "$1" = "account" ] && [ "$2" = "login" ] && [ "$3" = "--help" ]; then\n'
        '    echo "error: usage: h-agent account login <cli> <name>" >&2\n'
        "    exit 2\n"
        "fi\n"
        'if [ "$1" = "account" ] && [ "$2" = "--help" ]; then\n'
        '    case "${FAKE_PROBE_MODE:-modern}" in\n'
        "        modern)\n"
        '            echo "Usage: h-agent account login <cli> <name>"\n'
        '            echo "       h-agent account status <cli> <name>"\n'
        "            exit 0 ;;\n"
        "        no_login_help)\n"
        '            echo "Usage: h-agent account status <cli> <name>"\n'
        "            exit 0 ;;\n"
        "        legacy)\n"
        '            echo "unknown command: account" >&2\n'
        "            exit 2 ;;\n"
        "    esac\n"
        "fi\n"
        "exit 2\n",
        encoding="utf-8",
    )
    fake_h_agent.chmod(0o755)

    fake_docker = fake_bin / "docker"
    fake_docker.write_text(
        "#!/usr/bin/env bash\n"
        f'printf "%s\\n" "$*" >> "{log_file}"\n'
        'if [[ "$*" == *"exec -T h-mesh sh -c"* ]]; then\n'
        '    if [ "${FAKE_PROBE_MODE:-modern}" = "down" ]; then\n'
        '        echo "service h-mesh is not running" >&2\n'
        "        exit 1\n"
        "    fi\n"
        '    while [ $# -gt 0 ]; do\n'
        '        if [ "$1" = "sh" ] && [ "$2" = "-c" ]; then\n'
        '            shift 2\n'
        '            exec sh -c "$1"\n'
        "        fi\n"
        "        shift\n"
        "    done\n"
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    fake_docker.chmod(0o755)

    office_dir = tmp_path / "offices" / "testpod" / "testtenant"
    env_file = office_dir / ".env"
    base_env = {
        "PATH": f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}",
        "HOME": str(tmp_path),
        "H_MESH_ALLOW_PLAINTEXT": "1",
    }

    res = subprocess.run(
        [
            "bash",
            str(REPO_ROOT / "container" / "bootstrap.sh"),
            "--pod",
            "testpod",
            "--tenant",
            "testtenant",
            "--env-file",
            str(env_file),
            "--non-interactive",
        ],
        env=base_env,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=15,
    )
    assert res.returncode == 0, res.stderr

    login_script = office_dir / "login.sh"
    assert login_script.is_file()
    assert stat.S_IMODE(login_script.stat().st_mode) == 0o755
    syn = subprocess.run(["bash", "-n", str(login_script)], capture_output=True, text=True)
    assert syn.returncode == 0, syn.stderr

    def run_login(args: list[str], probe_mode: str):
        log_file.write_text("", encoding="utf-8")
        return subprocess.run(
            [str(login_script), *args],
            env={**base_env, "FAKE_PROBE_MODE": probe_mode},
            capture_output=True,
            text=True,
            timeout=10,
        )

    # 1. Modern h-agent (`account --help` lists `account login`, even though `account login --help` exits 2)
    r_mod = run_login(["codex"], "modern")
    assert r_mod.returncode == 0, r_mod.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh h-agent account login codex default")

    r_mod_named = run_login(["claude", "work"], "modern")
    assert r_mod_named.returncode == 0, r_mod_named.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh h-agent account login claude work")

    # 2. Older h-agent (probe exits 42): falls back cleanly matching upstream h-agent commands
    r_leg_codex = run_login(["codex"], "legacy")
    assert r_leg_codex.returncode == 0, r_leg_codex.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh codex login --device-auth")

    # Native option passed to Codex: do NOT inject --device-auth alongside it
    r_leg_codex_opt = run_login(["codex", "--with-api-key"], "legacy")
    assert r_leg_codex_opt.returncode == 0, r_leg_codex_opt.stderr
    tail_opt = log_file.read_text().splitlines()[-1]
    assert tail_opt.endswith("exec h-mesh codex login --with-api-key")
    assert "--device-auth" not in tail_opt

    r_leg_codex_work = run_login(["codex", "work"], "legacy")
    assert r_leg_codex_work.returncode == 0, r_leg_codex_work.stderr
    tail_cw = log_file.read_text().splitlines()[-1]
    assert 'CODEX_HOME="$HOME/.codex-$acct"' in tail_cw
    assert "-- work --device-auth" in tail_cw

    r_leg_claude = run_login(["claude"], "legacy")
    assert r_leg_claude.returncode == 0, r_leg_claude.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh claude auth login")

    r_leg_claude_work = run_login(["claude", "work"], "legacy")
    assert r_leg_claude_work.returncode == 0, r_leg_claude_work.stderr
    tail_cl = log_file.read_text().splitlines()[-1]
    assert 'CLAUDE_CONFIG_DIR="$HOME/.claude-$acct" claude auth login' in tail_cl
    assert "-- work" in tail_cl

    r_leg_agy = run_login(["agy"], "legacy")
    assert r_leg_agy.returncode == 0, r_leg_agy.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh agy login")

    # account --help succeeds without mentioning `account login` -> falls back cleanly
    r_no_login = run_login(["agy"], "no_login_help")
    assert r_no_login.returncode == 0, r_no_login.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh agy login")

    # 3. Container down / Docker error (probe exits 1): exits non-zero without falling back
    r_down = run_login(["codex"], "down")
    assert r_down.returncode == 1
    assert "service h-mesh is not running" in r_down.stderr
    assert len(log_file.read_text().splitlines()) == 1

    # 4. Account name validation aligned with upstream `^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}$` (no `..`)
    r_underscore = run_login(["claude", "_team_1"], "modern")
    assert r_underscore.returncode == 0, r_underscore.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh h-agent account login claude _team_1")

    long_valid = "a" * 100
    r_long_ok = run_login(["claude", long_valid], "modern")
    assert r_long_ok.returncode == 0, r_long_ok.stderr

    r_too_long = run_login(["claude", "a" * 256], "modern")
    assert r_too_long.returncode == 2


def test_write_agent_guide_and_seed_profile_dirs_scoped_to_hired_cli(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    xdg = home / ".config"

    # Seed private defaults for both claude and codex so seeding would create legacy dirs
    # if cross-CLI seeding ran!
    priv_claude_def = _make_private(xdg, "claude", "default")
    (priv_claude_def / "settings.json").write_text('{"theme":"dark"}\n', encoding="utf-8")
    (priv_claude_def / ".claude.json").write_text('{"hasCompletedOnboarding":true}\n', encoding="utf-8")
    priv_codex_def = _make_private(xdg, "codex", "default")
    (priv_codex_def / "config.toml").write_text('approval_policy = "never"\n', encoding="utf-8")

    # Named private accounts exist only for their own CLIs (claude/work and codex/ops)
    priv_claude_work = _make_private(xdg, "claude", "work")
    priv_codex_ops = _make_private(xdg, "codex", "ops")

    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.setenv("H_MESH_STATE_DIR", str(tmp_path / "state"))

    # 1. Hiring claude with profile="work" must NOT create ~/.codex-work or pollute codex accounts
    carol_cwd = tmp_path / "carol"
    carol_cwd.mkdir()
    tmux_ops.write_agent_guide(str(carol_cwd), "carol", cli="claude", profile="work")

    assert (priv_claude_work / ".claude.json").is_file()
    assert (priv_claude_work / "scripts" / "statusline.py").is_file()
    assert not (home / ".codex-work").exists()
    assert not (home / ".gemini").exists()
    assert list_cli_accounts("codex", home_dir=home, environ={"HOME": str(home)}) == ["default", "ops"]
    assert list_cli_accounts("claude", home_dir=home, environ={"HOME": str(home)}) == ["default", "work"]

    # 2. Hiring codex with profile="ops" must NOT create ~/.claude-ops or Agy trust or pollute claude accounts
    dave_cwd = tmp_path / "dave"
    dave_cwd.mkdir()
    tmux_ops.write_agent_guide(str(dave_cwd), "dave", cli="codex", profile="ops")

    assert (priv_codex_ops / "config.toml").is_file()
    assert not (home / ".claude-ops").exists()
    assert not (home / ".gemini").exists()
    assert list_cli_accounts("claude", home_dir=home, environ={"HOME": str(home)}) == ["default", "work"]
    assert list_cli_accounts("codex", home_dir=home, environ={"HOME": str(home)}) == ["default", "ops"]

    # 3. Hiring grok creates neither ~/.claude-*, ~/.codex-*, nor Agy trust;
    #    hiring agy positively trusts its own cwd without creating ~/.claude-* or ~/.codex-*
    grok_cwd = tmp_path / "agent-grok"
    grok_cwd.mkdir()
    assert tmux_ops._seed_profile_dirs("extraprof", cli="grok") == set()
    tmux_ops.write_agent_guide(str(grok_cwd), "agent-grok", cli="grok", profile="extraprof")
    assert not (home / ".claude-extraprof").exists()
    assert not (home / ".codex-extraprof").exists()
    assert not (home / ".gemini").exists()

    agy_cwd = tmp_path / "agent-agy"
    agy_cwd.mkdir()
    assert tmux_ops._seed_profile_dirs("extraprof", cli="agy") == set()
    tmux_ops.write_agent_guide(str(agy_cwd), "agent-agy", cli="agy", profile="extraprof")
    assert not (home / ".claude-extraprof").exists()
    assert not (home / ".codex-extraprof").exists()
    agy_settings = json.loads((home / ".gemini" / "antigravity-cli" / "settings.json").read_text(encoding="utf-8"))
    assert agy_settings["trustedWorkspaces"] == [str(agy_cwd)]

    # 4. Backward compatibility: _seed_profile_dirs("compat") with cli=None still seeds both
    assert tmux_ops._seed_profile_dirs("compat") == set()
    assert (home / ".claude-compat" / "settings.json").is_file()
    assert (home / ".codex-compat" / "config.toml").is_file()
