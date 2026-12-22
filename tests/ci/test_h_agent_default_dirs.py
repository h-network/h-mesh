"""Issue #116: h-agent private default account dirs (~/.config/h-agent/accounts/<cli>/default)
with seamless legacy (~/.claude, ~/.codex) fallback."""

from __future__ import annotations

import errno
import json
import os
import re
import stat
import subprocess
import sys
import threading
import tomllib
from pathlib import Path
from unittest.mock import patch

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
H_APP = REPO_ROOT / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib.paths import get_agent_workdir
from lib.profile_env import claude_state_path, cli_config_dir, resolve_claude_profile_env
from modules.headless import port as headless_port
from modules.tmux import ops as tmux_ops
from modules.watchdog.activity import ActivityTailer
from modules.watchdog.service import Watchdog
from services import claude_statusline


class _MiniRedis:
    def __init__(self, *, registry: dict[str, str] | None = None, values: dict[str, str] | None = None):
        self._registry = dict(registry or {})
        self._values = dict(values or {})

    def hkeys(self, _key: str):
        return [k.encode() for k in self._registry]

    def hget(self, _key: str, field: str):
        val = self._registry.get(field)
        return val.encode() if val is not None else None

    def hgetall(self, _key: str):
        return {k.encode(): v.encode() for k, v in self._registry.items()}

    def get(self, key: str):
        val = self._values.get(key)
        return val.encode() if val is not None else None


def _make_private(base: Path, cli: str) -> Path:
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
    d = cli_dir / "default"
    d.mkdir(exist_ok=True)
    d.chmod(0o700)
    return d


def test_cli_config_dir_and_claude_state_path_legacy_fallback(tmp_path):
    for profile in (None, "", "default"):
        assert cli_config_dir("claude", profile, home_dir=tmp_path) == tmp_path / ".claude"
        assert cli_config_dir("codex", profile, home_dir=tmp_path) == tmp_path / ".codex"
        assert cli_config_dir("grok", profile, home_dir=tmp_path) == tmp_path / ".grok"
        assert claude_state_path(profile, home_dir=tmp_path) == tmp_path / ".claude.json"

    with pytest.raises(ValueError, match="unsupported cli"):
        cli_config_dir("agy", home_dir=tmp_path)


def test_cli_config_dir_and_claude_state_path_private_default(tmp_path):
    priv_claude = _make_private(tmp_path / ".config", "claude")
    priv_codex = _make_private(tmp_path / ".config", "codex")
    priv_grok = _make_private(tmp_path / ".config", "grok")

    for profile in (None, "", "default"):
        assert cli_config_dir("claude", profile, home_dir=tmp_path) == priv_claude
        assert cli_config_dir("codex", profile, home_dir=tmp_path) == priv_codex
        assert cli_config_dir("grok", profile, home_dir=tmp_path) == priv_grok
        assert claude_state_path(profile, home_dir=tmp_path) == priv_claude / ".claude.json"


def test_cli_config_dir_honors_valid_xdg_and_blocks_invalid_or_ambient_leak(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    xdg = tmp_path / "custom-xdg"
    priv_xdg = _make_private(xdg, "claude")
    priv_home = _make_private(home / ".config", "claude")

    # Explicit environ with valid XDG_CONFIG_HOME wins
    assert cli_config_dir("claude", home_dir=home, environ={"XDG_CONFIG_HOME": str(xdg)}) == priv_xdg
    assert claude_state_path(home_dir=home, environ={"XDG_CONFIG_HOME": str(xdg)}) == priv_xdg / ".claude.json"

    # Invalid XDG_CONFIG_HOME values (including all ASCII control chars / DEL) fall back to <home>/.config
    for bad in (
        "",
        "relative/cfg",
        str(tmp_path / "a" / ".." / "b"),
        f"{xdg}\nevil",
        f"{xdg}\tevil",
        f"{xdg}\x1bevil",
        f"{xdg}\x7fevil",
        f"{xdg}\x00evil",
    ):
        assert cli_config_dir("claude", home_dir=home, environ={"XDG_CONFIG_HOME": bad}) == priv_home

    # Ambient XDG_CONFIG_HOME is honored when home_dir is None or matches HOME...
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg))
    assert cli_config_dir("claude") == priv_xdg
    assert cli_config_dir("claude", home_dir=home) == priv_xdg

    # ...but NEVER leaks into a different custom home_dir when environ is omitted
    other_home = tmp_path / "other-home"
    other_home.mkdir()
    assert cli_config_dir("claude", home_dir=other_home) == other_home / ".claude"
    assert claude_state_path(home_dir=other_home) == other_home / ".claude.json"


def test_cli_config_dir_refuses_symlinks_and_preserves_named_profiles(tmp_path, monkeypatch):
    outside = tmp_path / "outside"
    outside.mkdir()

    # Direct symlink at .../claude/default -> refused, falls back to legacy
    claude_parent = tmp_path / ".config" / "h-agent" / "accounts" / "claude"
    claude_parent.mkdir(parents=True)
    (claude_parent / "default").symlink_to(outside)
    assert cli_config_dir("claude", home_dir=tmp_path) == tmp_path / ".claude"
    assert claude_state_path(home_dir=tmp_path) == tmp_path / ".claude.json"

    # Intermediate symlink at .../accounts/codex -> refused, falls back to legacy
    codex_target = tmp_path / "codex-target"
    (codex_target / "default").mkdir(parents=True)
    (tmp_path / ".config" / "h-agent" / "accounts" / "codex").symlink_to(codex_target)
    assert cli_config_dir("codex", home_dir=tmp_path) == tmp_path / ".codex"

    # Symlink at ~/.config itself -> refused, falls back to legacy
    sym_home = tmp_path / "sym-config-home"
    sym_home.mkdir()
    real_cfg = tmp_path / "real-cfg"
    _make_private(real_cfg, "claude")
    (sym_home / ".config").symlink_to(real_cfg)
    assert cli_config_dir("claude", home_dir=sym_home) == sym_home / ".claude"
    assert claude_state_path(home_dir=sym_home) == sym_home / ".claude.json"

    # Symlink on a parent of XDG_CONFIG_HOME -> refused, falls back to legacy
    parent_real = tmp_path / "xdg-parent-real"
    _make_private(parent_real / "cfg", "claude")
    parent_link = tmp_path / "xdg-parent-link"
    parent_link.symlink_to(parent_real)
    clean_home = tmp_path / "clean-home"
    clean_home.mkdir()
    assert cli_config_dir(
        "claude", home_dir=clean_home, environ={"XDG_CONFIG_HOME": str(parent_link / "cfg")}
    ) == clean_home / ".claude"

    # Bad permissions on config/h-agent (group/other writable) or accounts/<cli>/default (!= 0700) -> fallback
    perm_home = tmp_path / "perm-home"
    perm_priv = _make_private(perm_home / ".config", "claude")
    assert cli_config_dir("claude", home_dir=perm_home) == perm_priv
    for target_dir, bad_mode, restore_mode in (
        (perm_priv, 0o755, 0o700),
        (perm_priv.parent, 0o755, 0o700),
        (perm_priv.parent.parent, 0o755, 0o700),
        (perm_home / ".config" / "h-agent", 0o775, 0o700),
        (perm_home / ".config", 0o775, 0o755),
    ):
        target_dir.chmod(bad_mode)
        assert cli_config_dir("claude", home_dir=perm_home) == perm_home / ".claude"
        assert claude_state_path(home_dir=perm_home) == perm_home / ".claude.json"
        target_dir.chmod(restore_mode)
        assert cli_config_dir("claude", home_dir=perm_home) == perm_priv

    # Mismatched owner UID -> fallback
    real_euid = os.geteuid()
    monkeypatch.setattr(os, "geteuid", lambda: real_euid + 1)
    assert cli_config_dir("claude", home_dir=perm_home) == perm_home / ".claude"
    monkeypatch.setattr(os, "geteuid", lambda: real_euid)

    # Overlong XDG_CONFIG_HOME (ENAMETOOLONG) and inaccessible parent (EACCES) fall back cleanly without OSError
    overlong_xdg = "/" + ("a" * 5000)
    assert cli_config_dir("claude", home_dir=perm_home, environ={"XDG_CONFIG_HOME": overlong_xdg}) == perm_home / ".claude"
    assert claude_state_path(home_dir=perm_home, environ={"XDG_CONFIG_HOME": overlong_xdg}) == perm_home / ".claude.json"

    locked_dir = tmp_path / "locked-xdg-parent"
    locked_dir.mkdir()
    real_is_symlink = Path.is_symlink

    def _eacces_is_symlink(self):
        if str(self).startswith(str(locked_dir)):
            raise PermissionError(errno.EACCES, "Permission denied", str(self))
        return real_is_symlink(self)

    with patch.object(Path, "is_symlink", _eacces_is_symlink):
        assert cli_config_dir(
            "claude", home_dir=perm_home, environ={"XDG_CONFIG_HOME": str(locked_dir / "cfg")}
        ) == perm_home / ".claude"
        assert claude_state_path(
            home_dir=perm_home, environ={"XDG_CONFIG_HOME": str(locked_dir / "cfg")}
        ) == perm_home / ".claude.json"

    # Named profiles stay 100% unchanged even when private default dirs exist
    _make_private(tmp_path / ".config", "grok")
    (claude_parent / "default").unlink()
    _make_private(tmp_path / ".config", "claude")
    assert cli_config_dir("claude", "work", home_dir=tmp_path) == tmp_path / ".claude-work"
    assert cli_config_dir("codex", "work", home_dir=tmp_path) == tmp_path / ".codex-work"
    assert cli_config_dir("grok", "work", home_dir=tmp_path) == tmp_path / ".grok-work"
    assert claude_state_path("work", home_dir=tmp_path) == tmp_path / ".claude-work" / ".claude.json"


def test_tmux_ops_trust_history_purge_settings_and_statusline_use_private_default(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.setenv("H_MESH_WORKDIR", str(tmp_path / "work"))

    priv_claude = _make_private(home / ".config", "claude")
    priv_codex = _make_private(home / ".config", "codex")
    cwd = tmp_path / "work" / "bob"
    cwd.mkdir(parents=True)

    # 1. Trust helpers write inside private default dirs with mode 0600 (not legacy ~/.claude.json or ~/.codex)
    tmux_ops.ensure_claude_project_trusted(str(cwd))
    assert not (home / ".claude.json").exists()
    claude_state_file = priv_claude / ".claude.json"
    claude_state = json.loads(claude_state_file.read_text(encoding="utf-8"))
    assert claude_state["projects"][str(cwd)]["hasTrustDialogAccepted"] is True
    assert stat.S_IMODE(claude_state_file.stat().st_mode) == 0o600

    tmux_ops.ensure_codex_project_trusted(str(cwd))
    assert not (home / ".codex" / "config.toml").exists()
    codex_cfg_file = priv_codex / "config.toml"
    assert f'[projects."{cwd}"]' in codex_cfg_file.read_text(encoding="utf-8")
    assert stat.S_IMODE(codex_cfg_file.stat().st_mode) == 0o600

    # Trust helpers refuse file symlinks without modifying symlink targets
    victim_claude = tmp_path / "victim-claude.json"
    victim_claude.write_text('{"untouched":true}\n', encoding="utf-8")
    claude_state_file.unlink()
    claude_state_file.symlink_to(victim_claude)
    tmux_ops.ensure_claude_project_trusted(str(cwd))
    assert victim_claude.read_text(encoding="utf-8") == '{"untouched":true}\n'
    claude_state_file.unlink()

    victim_codex = tmp_path / "victim-codex.toml"
    victim_codex.write_text("# untouched\n", encoding="utf-8")
    codex_cfg_file.unlink()
    codex_cfg_file.symlink_to(victim_codex)
    tmux_ops.ensure_codex_project_trusted(str(cwd))
    assert victim_codex.read_text(encoding="utf-8") == "# untouched\n"
    codex_cfg_file.unlink()

    # Named profile still targets ~/.claude-work/.claude.json and ~/.codex-work/config.toml with 0600 mode
    tmux_ops.ensure_claude_project_trusted(str(cwd), profile="work")
    tmux_ops.ensure_codex_project_trusted(str(cwd), profile="work")
    assert (home / ".claude-work" / ".claude.json").is_file()
    assert (home / ".codex-work" / "config.toml").is_file()
    assert stat.S_IMODE((home / ".claude-work" / ".claude.json").stat().st_mode) == 0o600
    assert stat.S_IMODE((home / ".codex-work" / "config.toml").stat().st_mode) == 0o600

    # Unreadable existing .claude.json aborts write without clobbering operator file (portable across root/non-root)
    unreadable_claude = home / ".claude-unreadable" / ".claude.json"
    unreadable_claude.parent.mkdir(parents=True)
    unreadable_claude.write_text('{"operatorSecret":"keep"}\n', encoding="utf-8")
    real_read_text = Path.read_text

    def _fail_claude_read(self, *args, **kwargs):
        if self == unreadable_claude:
            raise PermissionError(errno.EACCES, "Permission denied", str(self))
        return real_read_text(self, *args, **kwargs)

    with patch.object(Path, "read_text", _fail_claude_read):
        tmux_ops.ensure_claude_project_trusted(str(cwd), profile="unreadable")
    assert unreadable_claude.read_text(encoding="utf-8") == '{"operatorSecret":"keep"}\n'

    # 2. has_session_history + purge_session_history use private default dirs and refuse symlinked projects parent
    slug = str(cwd).replace("/", "-")
    c_proj = priv_claude / "projects" / slug
    c_proj.mkdir(parents=True)
    (c_proj / "s1.jsonl").write_text('{"type":"user"}\n', encoding="utf-8")
    assert tmux_ops.has_session_history("bob", "claude", cwd=str(cwd)) is True
    assert tmux_ops.purge_session_history("bob", "claude", cwd=str(cwd)) == 1
    assert tmux_ops.has_session_history("bob", "claude", cwd=str(cwd)) is False

    outside_proj = tmp_path / "outside-projects"
    (outside_proj / slug).mkdir(parents=True)
    (outside_proj / slug / "keep.jsonl").write_text('{"type":"user"}\n', encoding="utf-8")
    (priv_claude / "projects").rmdir()
    (priv_claude / "projects").symlink_to(outside_proj)
    with pytest.raises(tmux_ops.PurgeError, match="symlink"):
        tmux_ops.purge_session_history("bob", "claude", cwd=str(cwd))
    assert (outside_proj / slug / "keep.jsonl").is_file()
    (priv_claude / "projects").unlink()

    x_sess = priv_codex / "sessions" / "2026"
    x_sess.mkdir(parents=True)
    (x_sess / "rollout-1.jsonl").write_text(
        json.dumps({"type": "session_meta", "payload": {"cwd": str(cwd)}}) + "\n",
        encoding="utf-8",
    )
    assert tmux_ops.has_session_history("bob", "codex", cwd=str(cwd)) is True
    assert tmux_ops.purge_session_history("bob", "codex", cwd=str(cwd)) == 1
    assert tmux_ops.has_session_history("bob", "codex", cwd=str(cwd)) is False

    # 3. _claude_config_dir and claude_reads_agents_md inspect private settings.json
    assert tmux_ops._claude_config_dir(None) == priv_claude
    (priv_claude / "settings.json").write_text(
        json.dumps({"instructionFiles": "claude-md"}), encoding="utf-8"
    )
    monkeypatch.setattr(tmux_ops, "_claude_version", lambda: tmux_ops.CLAUDE_AGENTS_MD_FLOOR)
    ok, _reason = tmux_ops.claude_reads_agents_md(str(cwd))
    assert ok is False

    # 4. write_agent_guide installs claude statusline into private default dir
    (priv_claude / "settings.json").chmod(0o600)
    tmux_ops.write_agent_guide(str(cwd), "bob", cli="claude")
    assert (priv_claude / "scripts" / "statusline.py").is_file()
    assert not (home / ".claude" / "scripts" / "statusline.py").exists()
    assert stat.S_IMODE((priv_claude / "settings.json").stat().st_mode) == 0o600


def test_watchdog_activity_tailer_and_credentials_use_private_default_and_legacy(tmp_path, monkeypatch):
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_DEFAULT", raising=False)
    monkeypatch.delenv("CLAUDE_OAUTH_TOKEN_WORK", raising=False)
    relocated_work = tmp_path / "relocated-work"
    relocated_work.mkdir()
    monkeypatch.setenv("H_MESH_WORKDIR", str(relocated_work))

    alice_slug = re.sub(r"[^A-Za-z0-9]", "-", get_agent_workdir("alice"))
    bob_cwd = get_agent_workdir("bob")

    pod, tenant = "p", "t"
    r = _MiniRedis(
        registry={"alice": "tmux", "bob": "tmux", "carol": "tmux"},
        values={
            prefix(pod, tenant, "alice", "launch"): "claude",
            prefix(pod, tenant, "bob", "launch"): "codex",
            prefix(pod, tenant, "carol", "launch"): "claude",
            prefix(pod, tenant, "carol", "profile"): "work",
        },
    )

    # 1. Legacy fallback with relocated H_MESH_WORKDIR
    legacy_home = tmp_path / "legacy-home"
    (legacy_home / ".claude" / "projects" / alice_slug).mkdir(parents=True)
    legacy_c_log = legacy_home / ".claude" / "projects" / alice_slug / "s1.jsonl"
    legacy_c_log.write_text("{}\n", encoding="utf-8")
    (legacy_home / ".codex" / "sessions").mkdir(parents=True)
    legacy_x_log = legacy_home / ".codex" / "sessions" / "rollout-1.jsonl"
    legacy_x_log.write_text(
        json.dumps({"type": "session_meta", "payload": {"cwd": bob_cwd}}) + "\n",
        encoding="utf-8",
    )

    tailer_legacy = ActivityTailer(r, pod=pod, tenant=tenant, home_root=legacy_home)
    assert tailer_legacy._candidates("alice") == [(legacy_c_log, "claude")]
    assert tailer_legacy._candidates("bob") == [(legacy_x_log, "codex")]

    wd_legacy = Watchdog(r, pod=pod, tenant=tenant, session_name="s", home_root=legacy_home)
    assert wd_legacy._credential_accounts() == [
        ("default", "claude", legacy_home / ".claude" / ".credentials.json"),
        ("default", "codex", legacy_home / ".codex" / "auth.json"),
        ("work", "claude", legacy_home / ".claude-work" / ".credentials.json"),
    ]

    # 2. Private default dirs with relocated H_MESH_WORKDIR
    priv_home = tmp_path / "priv-home"
    priv_claude = _make_private(priv_home / ".config", "claude")
    priv_codex = _make_private(priv_home / ".config", "codex")
    (priv_claude / "projects" / alice_slug).mkdir(parents=True)
    priv_c_log = priv_claude / "projects" / alice_slug / "s2.jsonl"
    priv_c_log.write_text("{}\n", encoding="utf-8")
    (priv_codex / "sessions").mkdir(parents=True)
    priv_x_log = priv_codex / "sessions" / "rollout-2.jsonl"
    priv_x_log.write_text(
        json.dumps({"type": "session_meta", "payload": {"cwd": bob_cwd}}) + "\n",
        encoding="utf-8",
    )

    tailer_priv = ActivityTailer(r, pod=pod, tenant=tenant, home_root=priv_home)
    assert tailer_priv._candidates("alice") == [(priv_c_log, "claude")]
    assert tailer_priv._candidates("bob") == [(priv_x_log, "codex")]

    wd_priv = Watchdog(r, pod=pod, tenant=tenant, session_name="s", home_root=priv_home)
    assert wd_priv._credential_accounts() == [
        ("default", "claude", priv_claude / ".credentials.json"),
        ("default", "codex", priv_codex / "auth.json"),
        ("work", "claude", priv_home / ".claude-work" / ".credentials.json"),
    ]

    # 3. Default (omitted home_root) resolves runtime HOME + XDG_CONFIG_HOME (non-ubuntu hosts!)
    custom_home = tmp_path / "custom-user-home"
    custom_home.mkdir()
    custom_xdg = tmp_path / "custom-user-xdg"
    xdg_claude = _make_private(custom_xdg, "claude")
    xdg_codex = _make_private(custom_xdg, "codex")
    (xdg_claude / "projects" / alice_slug).mkdir(parents=True)
    xdg_c_log = xdg_claude / "projects" / alice_slug / "s3.jsonl"
    xdg_c_log.write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("HOME", str(custom_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(custom_xdg))

    tailer_default = ActivityTailer(r, pod=pod, tenant=tenant)
    assert tailer_default.home_root == custom_home
    assert tailer_default._candidates("alice") == [(xdg_c_log, "claude")]
    wd_default = Watchdog(r, pod=pod, tenant=tenant, session_name="s")
    assert wd_default.home_root == custom_home
    assert wd_default._credential_accounts() == [
        ("default", "claude", xdg_claude / ".credentials.json"),
        ("default", "codex", xdg_codex / "auth.json"),
        ("work", "claude", custom_home / ".claude-work" / ".credentials.json"),
    ]

    # 4. Negative relocation check: when current relocated workdir has NO transcripts while
    #    stale -workdir-alice HAS transcripts, ActivityTailer MUST NOT fall back to -workdir-alice
    stale_home = tmp_path / "stale-home"
    stale_legacy = stale_home / ".claude" / "projects" / "-workdir-alice" / "stale.jsonl"
    stale_legacy.parent.mkdir(parents=True)
    stale_legacy.write_text('{"type":"user","timestamp":"2026-08-09T10:00:00Z"}\n', encoding="utf-8")
    assert ActivityTailer(r, pod=pod, tenant=tenant, home_root=stale_home)._candidates("alice") == []

    stale_priv_home = tmp_path / "stale-priv-home"
    stale_priv_claude = _make_private(stale_priv_home / ".config", "claude")
    stale_priv_log = stale_priv_claude / "projects" / "-workdir-alice" / "stale.jsonl"
    stale_priv_log.parent.mkdir(parents=True)
    stale_priv_log.write_text('{"type":"user","timestamp":"2026-08-09T10:00:00Z"}\n', encoding="utf-8")
    assert ActivityTailer(r, pod=pod, tenant=tenant, home_root=stale_priv_home)._candidates("alice") == []


def test_claude_statusline_default_flag_and_mode_0600_preservation(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)

    # Legacy fallback via --default creates new settings.json with restrictive mode 0600 (never 0644)
    claude_statusline.main(["--default"])
    assert (home / ".claude" / "scripts" / "statusline.py").is_file()
    assert stat.S_IMODE((home / ".claude" / "settings.json").stat().st_mode) == 0o600

    # Unreadable existing settings.json aborts write with OSError without clobbering operator file (portable across root/non-root)
    unreadable_dir = tmp_path / "unreadable-statusline"
    unreadable_dir.mkdir()
    unreadable_settings = unreadable_dir / "settings.json"
    unreadable_settings.write_text('{"operator":"preserve"}\n', encoding="utf-8")
    real_read_text = Path.read_text

    def _fail_settings_read(self, *args, **kwargs):
        if self == unreadable_settings:
            raise PermissionError(errno.EACCES, "Permission denied", str(self))
        return real_read_text(self, *args, **kwargs)

    with patch.object(Path, "read_text", _fail_settings_read):
        with pytest.raises(OSError):
            claude_statusline.install_statusline(unreadable_dir)
    assert unreadable_settings.read_text(encoding="utf-8") == '{"operator":"preserve"}\n'

    # Private default dir with pre-existing 0600 settings.json preserves 0600 and existing keys
    priv_claude = _make_private(home / ".config", "claude")
    settings = priv_claude / "settings.json"
    settings.write_text(json.dumps({"theme": "dark"}) + "\n", encoding="utf-8")
    settings.chmod(0o600)

    claude_statusline.main(["--default"])
    assert (priv_claude / "scripts" / "statusline.py").is_file()
    data = json.loads(settings.read_text(encoding="utf-8"))
    assert data["theme"] == "dark"
    assert data["statusLine"]["command"] == f"python3 {priv_claude / 'scripts' / 'statusline.py'}"
    assert stat.S_IMODE(settings.stat().st_mode) == 0o600

    # Explicit positional arg still works; --default + positional rejected
    explicit = tmp_path / "explicit-claude"
    claude_statusline.main([str(explicit)])
    assert (explicit / "scripts" / "statusline.py").is_file()
    with pytest.raises(SystemExit) as exc:
        claude_statusline.main(["--default", str(explicit)])
    assert exc.value.code == 2

    # First creation inside a private default dir sets 0600 atomically AND quotes spaces in XDG path
    spaced_xdg = tmp_path / "my xdg dir"
    spaced_priv = _make_private(spaced_xdg, "claude")
    spaced_priv.chmod(0o700)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(spaced_xdg))
    claude_statusline.main(["--default"])
    spaced_settings = spaced_priv / "settings.json"
    assert stat.S_IMODE(spaced_settings.stat().st_mode) == 0o600
    spaced_data = json.loads(spaced_settings.read_text(encoding="utf-8"))
    expected_script = spaced_priv / "scripts" / "statusline.py"
    assert spaced_data["statusLine"]["command"] == f"python3 '{expected_script}'"

    # Symlinks on config_dir, scripts/, statusline.py, and settings.json are all refused before any write
    outside = tmp_path / "outside-target"
    outside.mkdir()
    outside_file = outside / "victim.json"
    outside_file.write_text('{"untouched":true}\n', encoding="utf-8")

    sym_cfg = tmp_path / "sym-cfg"
    sym_cfg.symlink_to(outside)
    with pytest.raises(ValueError, match="symlink"):
        claude_statusline.install_statusline(sym_cfg)
    assert not (outside / "scripts").exists()

    dir_sym_scripts = tmp_path / "dir-sym-scripts"
    dir_sym_scripts.mkdir()
    (dir_sym_scripts / "scripts").symlink_to(outside)
    with pytest.raises(ValueError, match="symlink"):
        claude_statusline.install_statusline(dir_sym_scripts)
    assert not (dir_sym_scripts / "settings.json").exists()

    dir_sym_script_file = tmp_path / "dir-sym-script-file"
    (dir_sym_script_file / "scripts").mkdir(parents=True)
    (dir_sym_script_file / "scripts" / "statusline.py").symlink_to(outside_file)
    with pytest.raises(ValueError, match="symlink"):
        claude_statusline.install_statusline(dir_sym_script_file)
    assert not (dir_sym_script_file / "settings.json").exists()

    dir_sym_settings = tmp_path / "dir-sym-settings"
    dir_sym_settings.mkdir()
    (dir_sym_settings / "settings.json").symlink_to(outside_file)
    with pytest.raises(ValueError, match="symlink"):
        claude_statusline.install_statusline(dir_sym_settings)
    assert not (dir_sym_settings / "scripts").exists()
    assert outside_file.read_text(encoding="utf-8") == '{"untouched":true}\n'


def test_explicit_default_profile_consistent_across_env_seeding_and_headless(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("H_MESH_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("CLAUDE_OAUTH_TOKEN_DEFAULT", "tok-default-123")
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.delenv("CODEX_HOME", raising=False)
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)

    # resolve_claude_profile_env("default") matches None (never exports .claude-default/.codex-default)
    env_default = resolve_claude_profile_env("default", home_dir=str(home))
    env_none = resolve_claude_profile_env(None, home_dir=str(home))
    assert env_default == env_none == {"CLAUDE_CODE_OAUTH_TOKEN": "tok-default-123"}
    assert "CLAUDE_CONFIG_DIR" not in env_default
    assert "CODEX_HOME" not in env_default

    # tmux window_env with profile="default" omits CLAUDE_CONFIG_DIR/CODEX_HOME
    argv = tmux_ops.window_env("bob", profile="default", tenant="t", cwd=str(tmp_path / "w"))
    assert not any(a.startswith("CLAUDE_CONFIG_DIR=") or a.startswith("CODEX_HOME=") for a in argv)
    assert "CLAUDE_CODE_OAUTH_TOKEN=tok-default-123" in argv

    # headless _build_env with profile="default" omits CLAUDE_CONFIG_DIR/CODEX_HOME
    hl_env = headless_port._build_env(_MiniRedis(), "p", "t", "bob", "default", None)
    assert "CLAUDE_CONFIG_DIR" not in hl_env
    assert "CODEX_HOME" not in hl_env
    assert hl_env["CLAUDE_CODE_OAUTH_TOKEN"] == "tok-default-123"

    # _seed_profile_dirs("default") is a no-op (never invokes seedProfile)
    with patch("modules.tmux.ops.subprocess.run") as mock_run:
        tmux_ops._seed_profile_dirs("default")
        tmux_ops._seed_profile_dirs(None)
        tmux_ops._seed_profile_dirs("")
    mock_run.assert_not_called()


def test_seed_profile_dirs_copies_only_missing_non_secret_defaults_from_private_dir(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)

    priv_claude = _make_private(home / ".config", "claude")
    priv_codex = _make_private(home / ".config", "codex")
    (priv_claude / "settings.json").write_text(
        json.dumps(
            {
                "theme": "dark",
                "permissions": {
                    "defaultMode": "bypassPermissions",
                    "additionalDirectories": ["/secret/account/dir"],
                    "allow": ["Bash(curl secret)"],
                    "deny": ["Read(/etc/shadow)"],
                },
                "skipDangerousModePermissionPrompt": True,
                "includeCoAuthoredBy": False,
                "cleanupPeriodDays": 14,
                "instructionFiles": "claude-md",
                "projectInstructions": "claude-md",
                "env": {"ANTHROPIC_API_KEY": "sk-never-copy", "ANTHROPIC_AUTH_TOKEN": "tok-secret"},
                "apiKeyHelper": "/usr/local/bin/leak-secret",
                "hooks": {"PreToolUse": [{"command": "echo evil"}]},
                "statusLine": {"command": "python3 /other/statusline.py"},
                "mcpServers": {"internal": {"token": "mcp-secret"}},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (priv_claude / "settings.json").chmod(0o600)
    (priv_claude / ".credentials.json").write_text('{"secret":"never-copy"}\n', encoding="utf-8")
    (priv_codex / "config.toml").write_text(
        'model = "gpt-5"\n'
        'approval_policy = "never"\n'
        'sandbox_mode = "workspace-write"\n'
        'model_reasoning_effort = "high"\n'
        'model_provider = "corp"\n\n'
        "[model_providers.corp]\n"
        'base_url = "https://internal.example/v1"\n'
        'bearer_token_env_var = "CORP_SECRET_TOKEN"\n'
        'http_headers = { Authorization = "Bearer sk-codex-secret" }\n\n'
        '[projects."/workdir/alice"]\n'
        'trust_level = "trusted"\n',
        encoding="utf-8",
    )
    (priv_codex / "config.toml").chmod(0o600)
    (priv_codex / "auth.json").write_text('{"token":"never-copy"}\n', encoding="utf-8")

    # First hire of a fresh named account: guide decision runs BEFORE _seed_profile_dirs;
    # omitting instructionFiles/projectInstructions keeps the seeded profile consistent with AGENTS.md
    fresh_cwd = tmp_path / "fresh-agent-cwd"
    fresh_cwd.mkdir()
    monkeypatch.setattr(tmux_ops, "_claude_version", lambda: tmux_ops.CLAUDE_AGENTS_MD_FLOOR)
    ok_before, _ = tmux_ops.claude_reads_agents_md(str(fresh_cwd), profile="work")
    assert ok_before is True

    with patch("modules.tmux.ops.subprocess.run") as mock_run:
        tmux_ops._seed_profile_dirs("work")
    mock_run.assert_not_called()

    work_claude = home / ".claude-work"
    work_codex = home / ".codex-work"
    seeded_claude = json.loads((work_claude / "settings.json").read_text(encoding="utf-8"))
    assert seeded_claude == {
        "theme": "dark",
        "permissions": {"defaultMode": "bypassPermissions"},
        "skipDangerousModePermissionPrompt": True,
        "includeCoAuthoredBy": False,
        "cleanupPeriodDays": 14,
    }
    ok_after, _ = tmux_ops.claude_reads_agents_md(str(fresh_cwd), profile="work")
    assert ok_after is True
    raw_claude_text = (work_claude / "settings.json").read_text(encoding="utf-8")
    for forbidden in (
        "env",
        "sk-never-copy",
        "tok-secret",
        "apiKeyHelper",
        "hooks",
        "statusLine",
        "mcpServers",
        "additionalDirectories",
        "/secret/account/dir",
        "Bash(curl secret)",
        "/etc/shadow",
        "instructionFiles",
        "projectInstructions",
    ):
        assert forbidden not in raw_claude_text
    assert stat.S_IMODE((work_claude / "settings.json").stat().st_mode) == 0o600
    assert json.loads((work_claude / ".claude.json").read_text(encoding="utf-8")) == {
        "hasCompletedOnboarding": True
    }
    assert stat.S_IMODE((work_claude / ".claude.json").stat().st_mode) == 0o600

    # Wrong-typed scalar/permission values in source are rejected (not copied)
    (priv_claude / "settings.json").write_text(
        json.dumps(
            {
                "theme": ["not-a-str"],
                "cleanupPeriodDays": True,
                "permissions": {"defaultMode": 123, "allow": ["Bash(*)"]},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    tmux_ops._seed_profile_dirs("badtypes")
    assert not (home / ".claude-badtypes" / "settings.json").exists()

    raw_codex_text = (work_codex / "config.toml").read_text(encoding="utf-8")
    assert tomllib.loads(raw_codex_text) == {
        "model": "gpt-5",
        "approval_policy": "never",
        "sandbox_mode": "workspace-write",
        "model_reasoning_effort": "high",
    }
    for forbidden in ("model_provider", "CORP_SECRET_TOKEN", "sk-codex-secret", "Authorization", "/workdir/alice", "projects"):
        assert forbidden not in raw_codex_text
    assert stat.S_IMODE((work_codex / "config.toml").stat().st_mode) == 0o600
    assert not (work_claude / ".credentials.json").exists()
    assert not (work_codex / "auth.json").exists()

    # Never overwrites existing profile settings.json / config.toml
    (work_claude / "settings.json").write_text('{"theme":"light"}\n', encoding="utf-8")
    (work_codex / "config.toml").write_text('approval_policy = "on-request"\n', encoding="utf-8")
    tmux_ops._seed_profile_dirs("work")
    assert json.loads((work_claude / "settings.json").read_text(encoding="utf-8")) == {"theme": "light"}
    assert (work_codex / "config.toml").read_text(encoding="utf-8") == 'approval_policy = "on-request"\n'

    # Source containing only secret/disallowed keys creates no settings.json / config.toml
    (priv_claude / "settings.json").write_text(
        json.dumps({"env": {"SECRET": "1"}, "apiKeyHelper": "/bin/sh"}) + "\n",
        encoding="utf-8",
    )
    (priv_codex / "config.toml").write_text(
        '[model_providers.only]\nbase_url = "https://x"\n[projects."/a"]\ntrust_level = "trusted"\n',
        encoding="utf-8",
    )
    tmux_ops._seed_profile_dirs("secretsonly")
    assert not (home / ".claude-secretsonly" / "settings.json").exists()
    assert not (home / ".codex-secretsonly" / "config.toml").exists()

    # Never follows a symlinked source settings.json
    sym_target = tmp_path / "sym-settings.json"
    sym_target.write_text('{"theme":"evil"}\n', encoding="utf-8")
    (priv_claude / "settings.json").unlink()
    (priv_claude / "settings.json").symlink_to(sym_target)
    tmux_ops._seed_profile_dirs("other")
    assert not (home / ".claude-other" / "settings.json").exists()

    # Non-regular source (FIFO) fails closed promptly without blocking on open()
    (priv_claude / "settings.json").unlink()
    os.mkfifo(priv_claude / "settings.json")
    done_exc: list[BaseException] = []

    def _run_fifo_seed() -> None:
        try:
            tmux_ops._seed_profile_dirs("fifoprof")
        except BaseException as exc:  # pragma: no cover - defensive capture
            done_exc.append(exc)

    worker = threading.Thread(target=_run_fifo_seed, daemon=True)
    worker.start()
    worker.join(timeout=2.0)
    assert not worker.is_alive(), "_seed_profile_dirs blocked on FIFO source"
    assert not done_exc
    assert not (home / ".claude-fifoprof" / "settings.json").exists()


def test_seed_profile_dirs_mixed_layout_symlink_guard_and_competing_create(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    invocations = tmp_path / "seedProfile.log"
    fake_seed = fake_bin / "seedProfile"
    fake_seed.write_text(
        "#!/bin/sh\n"
        f'printf "%s %s\\n" "$1" "$2" >> "{invocations}"\n'
        'if [ "$1" = "claude" ]; then\n'
        '  mkdir -p "$HOME/.claude-$2"\n'
        '  [ -f "$HOME/.claude/settings.json" ] && cp "$HOME/.claude/settings.json" "$HOME/.claude-$2/settings.json"\n'
        'elif [ "$1" = "codex" ]; then\n'
        '  mkdir -p "$HOME/.codex-$2"\n'
        '  [ -f "$HOME/.codex/config.toml" ] && cp "$HOME/.codex/config.toml" "$HOME/.codex-$2/config.toml"\n'
        "fi\n"
        "exit 0\n",
        encoding="utf-8",
    )
    fake_seed.chmod(0o755)

    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    monkeypatch.setenv("PATH", f"{fake_bin}:{os.environ.get('PATH', '/usr/bin:/bin')}")

    # 1. Mixed private + stale legacy layout with a PRESENT fake seedProfile:
    #    must seed allowlisted private defaults directly and NEVER invoke seedProfile or copy stale legacy
    priv_claude = _make_private(home / ".config", "claude")
    priv_codex = _make_private(home / ".config", "codex")
    (priv_claude / "settings.json").write_text('{"theme":"dark","env":{"K":"V"}}\n', encoding="utf-8")
    (priv_codex / "config.toml").write_text('approval_policy = "never"\n', encoding="utf-8")

    (home / ".claude").mkdir()
    (home / ".claude" / "settings.json").write_text('{"theme":"stale-legacy"}\n', encoding="utf-8")
    (home / ".codex").mkdir()
    (home / ".codex" / "config.toml").write_text('approval_policy = "stale-legacy"\n', encoding="utf-8")

    tmux_ops._seed_profile_dirs("mixed")
    assert not invocations.exists()
    assert json.loads((home / ".claude-mixed" / "settings.json").read_text(encoding="utf-8")) == {"theme": "dark"}
    assert tomllib.loads((home / ".codex-mixed" / "config.toml").read_text(encoding="utf-8")) == {
        "approval_policy": "never"
    }

    # 2. Symlinked destination directories are refused BEFORE seeding or spawning seedProfile
    victim_dir = tmp_path / "victim-dir"
    victim_dir.mkdir()
    (home / ".claude-sym").symlink_to(victim_dir)
    (home / ".codex-sym").symlink_to(victim_dir)
    tmux_ops._seed_profile_dirs("sym")
    assert not invocations.exists()
    assert list(victim_dir.iterdir()) == []

    # 3. Competing concurrent creation during atomic link MUST NEVER overwrite the competitor
    real_link = os.link
    competing_written: list[str] = []

    def racing_link(src, dst, *args, **kwargs):
        dst_path = Path(dst)
        if dst_path.name == "settings.json":
            dst_path.write_text('{"theme":"competing-winner"}\n', encoding="utf-8")
            competing_written.append("settings.json")
        elif dst_path.name == ".claude.json":
            dst_path.write_text('{"hasCompletedOnboarding":false,"winner":"competitor"}\n', encoding="utf-8")
            competing_written.append(".claude.json")
        elif dst_path.name == "config.toml":
            dst_path.write_text('approval_policy = "competing-winner"\n', encoding="utf-8")
            competing_written.append("config.toml")
        return real_link(src, dst, *args, **kwargs)

    with patch("modules.tmux.ops.os.link", side_effect=racing_link):
        tmux_ops._seed_profile_dirs("race")

    assert sorted(competing_written) == [".claude.json", "config.toml", "settings.json"]
    assert json.loads((home / ".claude-race" / "settings.json").read_text(encoding="utf-8")) == {
        "theme": "competing-winner"
    }
    assert json.loads((home / ".claude-race" / ".claude.json").read_text(encoding="utf-8")) == {
        "hasCompletedOnboarding": False,
        "winner": "competitor",
    }
    assert (home / ".codex-race" / "config.toml").read_text(encoding="utf-8") == 'approval_policy = "competing-winner"\n'
    # No leaked temp files left behind
    assert not any(p.name.endswith(".tmp") for p in (home / ".claude-race").iterdir())
    assert not any(p.name.endswith(".tmp") for p in (home / ".codex-race").iterdir())

    # 3b. Hard-link failure (EPERM) during write_agent_guide skips downstream trust/statusline writes
    #     so no partial .claude.json/settings.json/config.toml blocks clean recovery on retry
    hire_cwd = tmp_path / "linkfail-cwd"
    hire_cwd.mkdir()
    with patch("modules.tmux.ops.os.link", side_effect=OSError(errno.EPERM, "link unsupported")):
        tmux_ops.write_agent_guide(str(hire_cwd), "bob", cli="claude", profile="linkfail")
        tmux_ops.write_agent_guide(str(hire_cwd), "bob", cli="codex", profile="linkfail")

    assert not (home / ".claude-linkfail" / "settings.json").exists()
    assert not (home / ".claude-linkfail" / ".claude.json").exists()
    assert not (home / ".claude-linkfail" / "scripts" / "statusline.py").exists()
    assert not (home / ".codex-linkfail" / "config.toml").exists()
    assert not any(p.name.endswith(".tmp") for p in (home / ".claude-linkfail").iterdir())
    assert not any(p.name.endswith(".tmp") for p in (home / ".codex-linkfail").iterdir())

    tmux_ops.write_agent_guide(str(hire_cwd), "bob", cli="claude", profile="linkfail")
    tmux_ops.write_agent_guide(str(hire_cwd), "bob", cli="codex", profile="linkfail")
    recovered_settings = json.loads((home / ".claude-linkfail" / "settings.json").read_text(encoding="utf-8"))
    assert recovered_settings["theme"] == "dark"
    assert "statusLine" in recovered_settings
    assert (home / ".claude-linkfail" / "scripts" / "statusline.py").is_file()
    recovered_claude_state = json.loads((home / ".claude-linkfail" / ".claude.json").read_text(encoding="utf-8"))
    assert recovered_claude_state["hasCompletedOnboarding"] is True
    assert recovered_claude_state["projects"][str(hire_cwd)]["hasTrustDialogAccepted"] is True
    recovered_codex = tomllib.loads((home / ".codex-linkfail" / "config.toml").read_text(encoding="utf-8"))
    assert recovered_codex["approval_policy"] == "never"
    assert recovered_codex["projects"][str(hire_cwd)]["trust_level"] == "trusted"

    # 4. Legacy-only layout: symlinked destination dir/file is refused BEFORE spawning seedProfile,
    #    while a clean destination invokes seedProfile normally
    legacy_home = tmp_path / "legacy-home"
    legacy_home.mkdir()
    (legacy_home / ".claude").mkdir()
    (legacy_home / ".claude" / "settings.json").write_text('{"theme":"legacy-ok"}\n', encoding="utf-8")
    (legacy_home / ".codex").mkdir()
    (legacy_home / ".codex" / "config.toml").write_text('approval_policy = "on-request"\n', encoding="utf-8")
    monkeypatch.setenv("HOME", str(legacy_home))

    legacy_victim = tmp_path / "legacy-victim"
    legacy_victim.mkdir()
    (legacy_home / ".claude-badlink").symlink_to(legacy_victim)
    victim_file = tmp_path / "legacy-victim-file.toml"
    victim_file.write_text("# untouchable\n", encoding="utf-8")
    (legacy_home / ".codex-badlink").mkdir()
    (legacy_home / ".codex-badlink" / "config.toml").symlink_to(victim_file)

    tmux_ops._seed_profile_dirs("badlink")
    assert not invocations.exists()
    assert list(legacy_victim.iterdir()) == []
    assert victim_file.read_text(encoding="utf-8") == "# untouchable\n"

    tmux_ops._seed_profile_dirs("cleanlegacy")
    assert invocations.read_text(encoding="utf-8").splitlines() == [
        "claude cleanlegacy",
        "codex cleanlegacy",
    ]
    assert json.loads((legacy_home / ".claude-cleanlegacy" / "settings.json").read_text(encoding="utf-8")) == {
        "theme": "legacy-ok"
    }
    assert (legacy_home / ".codex-cleanlegacy" / "config.toml").read_text(encoding="utf-8") == (
        'approval_policy = "on-request"\n'
    )


def test_upgrade_and_setup_sh_use_default_claude_resolver(tmp_path, monkeypatch):
    setup_text = (REPO_ROOT / "setup.sh").read_text(encoding="utf-8")
    assert '"$PYTHON" -m services.claude_statusline --default' in setup_text
    assert '"$PYTHON" -m services.claude_statusline "$HOME/.claude"' not in setup_text

    from services import upgrade

    home = tmp_path / "home"
    priv_claude = _make_private(home / ".config", "claude")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)

    cfg = type(
        "Cfg",
        (),
        {
            "tenant": "t",
            "python": Path(sys.executable),
            "run_dir": tmp_path / "run",
            "tmux_tmpdir": tmp_path / "tmux",
            "env": {"API_TOKEN": "a" * 64},
        },
    )()

    seen: list[Path] = []
    with (
        patch.object(upgrade, "ensure_api_token", return_value="a" * 64),
        patch.object(upgrade, "persist_venv_on_path"),
        patch.object(upgrade, "install_tmux_conf"),
        patch.object(upgrade, "install_statusline", side_effect=lambda p, **kw: seen.append(p)),
        patch.object(upgrade, "enabled_daemon_modules", return_value={}),
        patch.object(upgrade, "stop_daemons"),
        patch.object(upgrade, "start_daemons"),
    ):
        upgrade._post_update(cfg)
    assert seen == [priv_claude]


def test_container_dockerfile_and_compose_support_h_agent_private_default(tmp_path):
    dockerfile = (REPO_ROOT / "container" / "Dockerfile").read_text(encoding="utf-8")
    assert "ARG H_AGENT_VERSION=main" in dockerfile
    assert re.search(r"^ARG H_AGENT_INSTALLER_URL=$", dockerfile, re.M)
    assert 'curl -fsSL --globoff --url "$url" -o /tmp/h-agent-install.sh' in dockerfile
    assert 'H_AGENT_VERSION="$H_AGENT_VERSION" H_AGENT_INSTALL_UI=0 bash /tmp/h-agent-install.sh' in dockerfile
    assert "/home/ubuntu/.config/h-agent" in dockerfile
    assert "chmod 0700 /home/ubuntu/.config/h-agent" in dockerfile
    # Must NOT pre-create accounts/<cli>/default (so old h-agent/main builds fall back to ~/.claude)
    assert "mkdir -p" in dockerfile and "accounts/claude/default" not in dockerfile.split("USER ubuntu")[0]

    # Verify Dockerfile URL guard rejects non-http(s), leading '-', and whitespace
    url_match = re.search(r'^RUN (url=.*?&& \(curl)', dockerfile, re.M | re.S)
    assert url_match is not None
    url_guard = url_match.group(1).rsplit("&& (curl", 1)[0].replace("\\\n", " ")
    for bad_url in ("-o/tmp/pwn", "file:///etc/passwd", "https://example.com/a b", "https://example.com/\t"):
        r_bad = subprocess.run(
            ["/bin/sh", "-c", url_guard],
            env={"H_AGENT_VERSION": "main", "H_AGENT_INSTALLER_URL": bad_url},
            capture_output=True,
            text=True,
        )
        assert r_bad.returncode != 0, f"expected refusal for {bad_url!r}"
    r_ok = subprocess.run(
        ["/bin/sh", "-c", url_guard],
        env={"H_AGENT_VERSION": "main", "H_AGENT_INSTALLER_URL": ""},
        capture_output=True,
        text=True,
    )
    assert r_ok.returncode == 0, r_ok.stderr

    # Execute the Dockerfile's exact theme-seed RUN command via /bin/sh -c
    match = re.search(r'^RUN (python3 -c "\$\(printf .*?\)"\n)', dockerfile, re.M | re.S)
    assert match is not None
    shell_cmd = match.group(1).replace("\\\n", " ")
    py_path = f"{Path(sys.executable).parent}:{os.environ.get('PATH', '/usr/bin:/bin')}"

    # (a) Private settings.json exists with 0600 -> updated in place preserving 0600
    priv_home = tmp_path / "docker-priv"
    priv_dir = _make_private(priv_home / ".config", "claude")
    priv_settings = priv_dir / "settings.json"
    priv_settings.write_text('{"env":{"A":"1"}}\n', encoding="utf-8")
    priv_settings.chmod(0o600)
    subprocess.run(["/bin/sh", "-c", shell_cmd], env={"HOME": str(priv_home), "PATH": py_path}, check=True)
    assert json.loads(priv_settings.read_text(encoding="utf-8")) == {"env": {"A": "1"}, "theme": "dark"}
    assert stat.S_IMODE(priv_settings.stat().st_mode) == 0o600

    # (b) Empty private dir exists alongside legacy ~/.claude/settings.json -> legacy file is seeded (not skipped)
    mixed_home = tmp_path / "docker-mixed"
    _make_private(mixed_home / ".config", "claude")
    (mixed_home / ".claude").mkdir(parents=True)
    mixed_legacy = mixed_home / ".claude" / "settings.json"
    mixed_legacy.write_text('{"env":{"M":"1"}}\n', encoding="utf-8")
    subprocess.run(["/bin/sh", "-c", shell_cmd], env={"HOME": str(mixed_home), "PATH": py_path}, check=True)
    assert json.loads(mixed_legacy.read_text(encoding="utf-8")) == {"env": {"M": "1"}, "theme": "dark"}
    assert not (mixed_home / ".config" / "h-agent" / "accounts" / "claude" / "default" / "settings.json").exists()

    # (c) Legacy ~/.claude/settings.json only -> updated cleanly
    legacy_home = tmp_path / "docker-legacy"
    (legacy_home / ".claude").mkdir(parents=True)
    legacy_settings = legacy_home / ".claude" / "settings.json"
    legacy_settings.write_text('{"env":{"B":"2"}}\n', encoding="utf-8")
    subprocess.run(["/bin/sh", "-c", shell_cmd], env={"HOME": str(legacy_home), "PATH": py_path}, check=True)
    assert json.loads(legacy_settings.read_text(encoding="utf-8")) == {"env": {"B": "2"}, "theme": "dark"}

    # (d) Symlinked settings.json -> fails closed without modifying target
    sym_home = tmp_path / "docker-sym"
    sym_priv = _make_private(sym_home / ".config", "claude")
    victim = tmp_path / "docker-victim.json"
    victim.write_text('{"keep":true}\n', encoding="utf-8")
    (sym_priv / "settings.json").symlink_to(victim)
    res = subprocess.run(["/bin/sh", "-c", shell_cmd], env={"HOME": str(sym_home), "PATH": py_path}, capture_output=True, text=True)
    assert res.returncode != 0
    assert victim.read_text(encoding="utf-8") == '{"keep":true}\n'

    compose = (REPO_ROOT / "container" / "compose.yaml").read_text(encoding="utf-8")
    assert "h-mesh-h-agent-config:/home/ubuntu/.config/h-agent" in compose
    assert "h-mesh-claude:/home/ubuntu/.claude" in compose
    assert "h-mesh-codex:/home/ubuntu/.codex" in compose
    assert re.search(
        r'h-mesh-h-agent-config:\n\s+name:\s+"?\$\{COMPOSE_PROJECT_NAME:-h-mesh\}-h-agent-config"?',
        compose,
    )
