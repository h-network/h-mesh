"""Sprint 2A: h-agent named private accounts, list_cli_accounts, conflict-free
AGENT_ACCOUNT env resolution, Codex device-auth login.sh fallback, and
Dockerfile H_AGENT_INSTALL_UI=0."""

from __future__ import annotations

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

    # 1. Default profile omits AGENT_ACCOUNT & config dirs; emits token only when DEFAULT token set
    for prof in (None, "", "default"):
        assert resolve_claude_profile_env(prof, home_dir=str(home), cli="claude", environ=clean_env) == {}
        assert resolve_claude_profile_env(
            prof, home_dir=str(home), cli="claude", environ={**clean_env, "CLAUDE_OAUTH_TOKEN_DEFAULT": "tok-def"}
        ) == {"CLAUDE_CODE_OAUTH_TOKEN": "tok-def"}

    # 2. Named private account without local provider & without explicit OAuth token -> AGENT_ACCOUNT ONLY
    for cli in ("claude", "codex", "grok"):
        res = resolve_claude_profile_env("work", home_dir=str(home), cli=cli, has_local_provider=False, environ=clean_env)
        assert res == {"AGENT_ACCOUNT": "work"}
        for conflicting in ("CLAUDE_CONFIG_DIR", "CODEX_HOME", "GROK_HOME", "CLAUDE_CODE_OAUTH_TOKEN"):
            assert conflicting not in res

    # 3. Named private account WITH local provider -> omits AGENT_ACCOUNT, sets resolved private dir(s)
    res_prov = resolve_claude_profile_env(
        "work", home_dir=str(home), cli="claude", has_local_provider=True, environ=clean_env
    )
    assert "AGENT_ACCOUNT" not in res_prov
    assert res_prov["CLAUDE_CONFIG_DIR"] == str(priv_claude)
    assert res_prov["CODEX_HOME"] == str(priv_codex)

    res_grok_prov = resolve_claude_profile_env(
        "work", home_dir=str(home), cli="grok", has_local_provider=True, environ=clean_env
    )
    assert "AGENT_ACCOUNT" not in res_grok_prov
    assert res_grok_prov["GROK_HOME"] == str(priv_grok)

    # 4. Named private account WITH explicit CLAUDE_OAUTH_TOKEN_WORK -> omits AGENT_ACCOUNT
    res_tok = resolve_claude_profile_env(
        "work",
        home_dir=str(home),
        cli="claude",
        has_local_provider=False,
        environ={**clean_env, "CLAUDE_OAUTH_TOKEN_WORK": "sk-explicit-work"},
    )
    assert "AGENT_ACCOUNT" not in res_tok
    assert res_tok["CLAUDE_CONFIG_DIR"] == str(priv_claude)
    assert res_tok["CLAUDE_CODE_OAUTH_TOKEN"] == "sk-explicit-work"

    # 5. Legacy named profile (no private dir) -> omits AGENT_ACCOUNT, points to ~/.<cli>-<profile>
    res_legacy = resolve_claude_profile_env(
        "legacy", home_dir=str(home), cli="claude", has_local_provider=False, environ=clean_env
    )
    assert res_legacy == {
        "CLAUDE_CONFIG_DIR": str(home / ".claude-legacy"),
        "CODEX_HOME": str(home / ".codex-legacy"),
    }

    # 6. Backward-compatible call with cli=None omits AGENT_ACCOUNT
    res_compat = resolve_claude_profile_env("legacy", home_dir=str(home), environ=clean_env)
    assert res_compat == {
        "CLAUDE_CONFIG_DIR": str(home / ".claude-legacy"),
        "CODEX_HOME": str(home / ".codex-legacy"),
    }


def test_window_env_headless_and_openshell_wire_agent_account_and_scrub_ambient(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    priv_claude = _make_private(home / ".config", "claude", "work")
    priv_codex = _make_private(home / ".config", "codex", "work")

    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("H_MESH_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_WORK", raising=False)
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_DEFAULT", raising=False)

    # Ambient conflicts that must NEVER poison child envs
    monkeypatch.setenv("AGENT_ACCOUNT", "stale-ambient")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", "/ambient/claude")
    monkeypatch.setenv("CODEX_HOME", "/ambient/codex")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "ambient-tok")
    monkeypatch.setenv("AGENT_PROVIDER_URL", "http://ambient-provider:9999")

    # 1. tmux window_env: named private account -> AGENT_ACCOUNT=work + scrubs conflicting ambient vars
    argv_priv = tmux_ops.window_env("bob", cli="claude", profile="work", tenant="t", cwd=str(tmp_path / "w"))
    assert "AGENT_ACCOUNT=work" in argv_priv
    assert not any(
        a.startswith(("CLAUDE_CONFIG_DIR=", "CODEX_HOME=", "CLAUDE_CODE_OAUTH_TOKEN=", "AGENT_PROVIDER_URL="))
        for a in argv_priv
    )
    for var in ("CLAUDE_CONFIG_DIR", "CODEX_HOME", "CLAUDE_CODE_OAUTH_TOKEN", "AGENT_PROVIDER_URL"):
        assert ["-u", var] in [argv_priv[i : i + 2] for i in range(len(argv_priv) - 1)]

    # tmux window_env with default profile or local provider -> scrubs stray ambient AGENT_ACCOUNT
    argv_def = tmux_ops.window_env("bob", cli="claude", profile="default", tenant="t", cwd=str(tmp_path / "w"))
    assert not any(a.startswith("AGENT_ACCOUNT=") for a in argv_def)
    assert ["-u", "AGENT_ACCOUNT"] in [argv_def[i : i + 2] for i in range(len(argv_def) - 1)]

    argv_prov = tmux_ops.window_env(
        "bob",
        cli="claude",
        profile="work",
        provider={"url": "http://127.0.0.1:8000", "model": "m"},
        tenant="t",
        cwd=str(tmp_path / "w"),
    )
    assert not any(a.startswith("AGENT_ACCOUNT=") for a in argv_prov)
    assert ["-u", "AGENT_ACCOUNT"] in [argv_prov[i : i + 2] for i in range(len(argv_prov) - 1)]
    assert f"CLAUDE_CONFIG_DIR={priv_claude}" in argv_prov

    # 2. headless _build_env: named private account -> AGENT_ACCOUNT=work + strips ambient conflicts
    hl_priv = headless_port._build_env(_MiniRedis(), "p", "t", "bob", "work", None, cli="codex")
    assert hl_priv["AGENT_ACCOUNT"] == "work"
    for conflict in (
        "CLAUDE_CONFIG_DIR", "CODEX_HOME", "GROK_HOME", "CLAUDE_CODE_OAUTH_TOKEN", "AGENT_PROVIDER_URL",
    ):
        assert conflict not in hl_priv

    # headless _build_env with local provider -> strips ambient AGENT_ACCOUNT, sets CODEX_HOME to private dir
    hl_prov = headless_port._build_env(
        _MiniRedis(), "p", "t", "bob", "work", {"url": "http://127.0.0.1:8000", "model": "m"}, cli="codex"
    )
    assert "AGENT_ACCOUNT" not in hl_prov
    assert hl_prov["CODEX_HOME"] == str(priv_codex)

    # headless _build_env with default profile -> strips ambient AGENT_ACCOUNT
    hl_def = headless_port._build_env(_MiniRedis(), "p", "t", "bob", None, None, cli="claude")
    assert "AGENT_ACCOUNT" not in hl_def

    # 3. openshell _build_exec_env: named private account -> AGENT_ACCOUNT=work, no host config paths
    os_priv = openshell_port._build_exec_env(
        agent="bob", cli="claude", profile="work", provider_env=None, skip_permissions=None, claude_tools=None
    )
    assert os_priv == {"AGENT_NAME": "bob", "AGENT_ACCOUNT": "work"}

    # openshell with local provider -> omits AGENT_ACCOUNT (and never inherits ambient AGENT_ACCOUNT)
    os_prov = openshell_port._build_exec_env(
        agent="bob",
        cli="claude",
        profile="work",
        provider_env={"AGENT_PROVIDER_URL": "http://127.0.0.1:8000"},
        skip_permissions=None,
        claude_tools=None,
    )
    assert "AGENT_ACCOUNT" not in os_prov
    assert "CLAUDE_CONFIG_DIR" not in os_prov

    # openshell with staged codex credential env -> omits AGENT_ACCOUNT so staged auth.json is used
    monkeypatch.setenv("CODEX_AUTH_JSON_WORK", '{"tokens":{}}')
    os_staged = openshell_port._build_exec_env(
        agent="bob", cli="codex", profile="work", provider_env=None, skip_permissions=None, claude_tools=None
    )
    assert "AGENT_ACCOUNT" not in os_staged


def test_dockerfile_sets_h_agent_install_ui_zero_and_docs_match():
    dockerfile = (REPO_ROOT / "container" / "Dockerfile").read_text(encoding="utf-8")
    assert 'H_AGENT_VERSION="$H_AGENT_VERSION" H_AGENT_INSTALL_UI=0 bash /tmp/h-agent-install.sh' in dockerfile

    docs = (REPO_ROOT / "docs" / "container.md").read_text(encoding="utf-8")
    assert "H_AGENT_INSTALL_UI=0" in docs
    assert "--device-auth" in docs
    assert "named account" in docs.lower()


def test_bootstrap_login_sh_prefers_h_agent_account_login_with_legacy_fallback(tmp_path):
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    log_file = tmp_path / "docker.log"

    fake_docker = fake_bin / "docker"
    fake_docker.write_text(
        "#!/usr/bin/env bash\n"
        f'printf "%s\\n" "$*" >> "{log_file}"\n'
        'if [[ "$*" == *"h-agent account login --help"* ]]; then\n'
        '    case "${FAKE_PROBE_MODE:-modern}" in\n'
        '        modern) exit 0 ;;\n'
        '        legacy) exit 42 ;;\n'
        '        down)   echo "service h-mesh is not running" >&2; exit 1 ;;\n'
        "    esac\n"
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

    # 1. Modern h-agent: prefers `h-agent account login <cli> <account>`
    r_mod = run_login(["codex"], "modern")
    assert r_mod.returncode == 0, r_mod.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh h-agent account login codex default")

    r_mod_named = run_login(["claude", "work"], "modern")
    assert r_mod_named.returncode == 0, r_mod_named.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh h-agent account login claude work")

    # 2. Older h-agent (probe exits 42): falls back cleanly (with --device-auth for Codex)
    r_leg_codex = run_login(["codex"], "legacy")
    assert r_leg_codex.returncode == 0, r_leg_codex.stderr
    assert log_file.read_text().splitlines()[-1].endswith("exec h-mesh codex login --device-auth")

    r_leg_codex_flag = run_login(["codex", "--device-auth"], "legacy")
    assert r_leg_codex_flag.returncode == 0, r_leg_codex_flag.stderr
    tail = log_file.read_text().splitlines()[-1]
    assert tail.endswith("exec h-mesh codex login --device-auth")
    assert tail.count("--device-auth") == 1

    r_leg_codex_work = run_login(["codex", "work"], "legacy")
    assert r_leg_codex_work.returncode == 0, r_leg_codex_work.stderr
    tail_cw = log_file.read_text().splitlines()[-1]
    assert 'CODEX_HOME="$HOME/.codex-$acct"' in tail_cw
    assert "-- work --device-auth" in tail_cw

    r_leg_claude_work = run_login(["claude", "work"], "legacy")
    assert r_leg_claude_work.returncode == 0, r_leg_claude_work.stderr
    tail_cl = log_file.read_text().splitlines()[-1]
    assert 'CLAUDE_CONFIG_DIR="$HOME/.claude-$acct"' in tail_cl
    assert "-- work" in tail_cl

    # 3. Container down / Docker error (probe exits 1): exits non-zero without falling back
    r_down = run_login(["codex"], "down")
    assert r_down.returncode == 1
    assert "service h-mesh is not running" in r_down.stderr
    assert len(log_file.read_text().splitlines()) == 1
