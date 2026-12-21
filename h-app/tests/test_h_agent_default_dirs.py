"""Issue #116: h-agent private default account dirs (~/.config/h-agent/accounts/<cli>/default)
with seamless legacy (~/.claude, ~/.codex) fallback."""

from __future__ import annotations

import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

H_APP = Path(__file__).resolve().parents[1]
REPO_ROOT = H_APP.parent
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib.profile_env import claude_state_path, cli_config_dir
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
    d = base / "h-agent" / "accounts" / cli / "default"
    d.mkdir(parents=True, exist_ok=True)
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

    # Invalid XDG_CONFIG_HOME values fall back to <home>/.config
    for bad in ("", "relative/cfg", str(tmp_path / "a" / ".." / "b"), f"{xdg}\nevil"):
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


def test_cli_config_dir_refuses_symlinks_and_preserves_named_profiles(tmp_path):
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

    # 1. Trust helpers write inside private default dirs (not legacy ~/.claude.json or ~/.codex)
    tmux_ops.ensure_claude_project_trusted(str(cwd))
    assert not (home / ".claude.json").exists()
    claude_state = json.loads((priv_claude / ".claude.json").read_text(encoding="utf-8"))
    assert claude_state["projects"][str(cwd)]["hasTrustDialogAccepted"] is True

    tmux_ops.ensure_codex_project_trusted(str(cwd))
    assert not (home / ".codex" / "config.toml").exists()
    assert f'[projects."{cwd}"]' in (priv_codex / "config.toml").read_text(encoding="utf-8")

    # Named profile still targets ~/.claude-work/.claude.json and ~/.codex-work/config.toml
    tmux_ops.ensure_claude_project_trusted(str(cwd), profile="work")
    tmux_ops.ensure_codex_project_trusted(str(cwd), profile="work")
    assert (home / ".claude-work" / ".claude.json").is_file()
    assert (home / ".codex-work" / "config.toml").is_file()

    # 2. has_session_history + purge_session_history use private default dirs
    slug = str(cwd).replace("/", "-")
    c_proj = priv_claude / "projects" / slug
    c_proj.mkdir(parents=True)
    (c_proj / "s1.jsonl").write_text('{"type":"user"}\n', encoding="utf-8")
    assert tmux_ops.has_session_history("bob", "claude", cwd=str(cwd)) is True
    assert tmux_ops.purge_session_history("bob", "claude", cwd=str(cwd)) == 1
    assert tmux_ops.has_session_history("bob", "claude", cwd=str(cwd)) is False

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

    # 1. Legacy fallback when private default dirs do not exist
    legacy_home = tmp_path / "legacy-home"
    (legacy_home / ".claude" / "projects" / "-workdir-alice").mkdir(parents=True)
    legacy_c_log = legacy_home / ".claude" / "projects" / "-workdir-alice" / "s1.jsonl"
    legacy_c_log.write_text("{}\n", encoding="utf-8")
    (legacy_home / ".codex" / "sessions").mkdir(parents=True)
    legacy_x_log = legacy_home / ".codex" / "sessions" / "rollout-1.jsonl"
    legacy_x_log.write_text(
        json.dumps({"type": "session_meta", "payload": {"cwd": "/workdir/bob"}}) + "\n",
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

    # 2. Private default dirs when present
    priv_home = tmp_path / "priv-home"
    priv_claude = _make_private(priv_home / ".config", "claude")
    priv_codex = _make_private(priv_home / ".config", "codex")
    (priv_claude / "projects" / "-workdir-alice").mkdir(parents=True)
    priv_c_log = priv_claude / "projects" / "-workdir-alice" / "s2.jsonl"
    priv_c_log.write_text("{}\n", encoding="utf-8")
    (priv_codex / "sessions").mkdir(parents=True)
    priv_x_log = priv_codex / "sessions" / "rollout-2.jsonl"
    priv_x_log.write_text(
        json.dumps({"type": "session_meta", "payload": {"cwd": "/workdir/bob"}}) + "\n",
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


def test_claude_statusline_default_flag_and_mode_0600_preservation(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)

    # Legacy fallback via --default
    claude_statusline.main(["--default"])
    assert (home / ".claude" / "scripts" / "statusline.py").is_file()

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
    assert 'H_AGENT_VERSION="$H_AGENT_VERSION" bash /tmp/h-agent-install.sh' in dockerfile
    assert "/home/ubuntu/.config/h-agent" in dockerfile
    assert "chmod 0700 /home/ubuntu/.config/h-agent" in dockerfile
    # Must NOT pre-create accounts/<cli>/default (so old h-agent/main builds fall back to ~/.claude)
    assert "mkdir -p" in dockerfile and "accounts/claude/default" not in dockerfile.split("USER ubuntu")[0]

    # Execute the Dockerfile's theme-seed Python snippet against both private (0600) and legacy layouts
    match = re.search(r'RUN python3 -c "\\\n(.*?)"\n', dockerfile, re.S)
    assert match is not None
    snippet = match.group(1).replace("\\\n", "")

    priv_home = tmp_path / "docker-priv"
    priv_dir = _make_private(priv_home / ".config", "claude")
    priv_settings = priv_dir / "settings.json"
    priv_settings.write_text('{"env":{"A":"1"}}\n', encoding="utf-8")
    priv_settings.chmod(0o600)
    subprocess.run([sys.executable, "-c", snippet], env={"HOME": str(priv_home)}, check=True)
    assert json.loads(priv_settings.read_text(encoding="utf-8")) == {"env": {"A": "1"}, "theme": "dark"}
    assert stat.S_IMODE(priv_settings.stat().st_mode) == 0o600

    legacy_home = tmp_path / "docker-legacy"
    (legacy_home / ".claude").mkdir(parents=True)
    legacy_settings = legacy_home / ".claude" / "settings.json"
    legacy_settings.write_text('{"env":{"B":"2"}}\n', encoding="utf-8")
    subprocess.run([sys.executable, "-c", snippet], env={"HOME": str(legacy_home)}, check=True)
    assert json.loads(legacy_settings.read_text(encoding="utf-8")) == {"env": {"B": "2"}, "theme": "dark"}

    compose = (REPO_ROOT / "container" / "compose.yaml").read_text(encoding="utf-8")
    assert "h-mesh-h-agent-config:/home/ubuntu/.config/h-agent" in compose
    assert "h-mesh-claude:/home/ubuntu/.claude" in compose
    assert "h-mesh-codex:/home/ubuntu/.codex" in compose
    assert re.search(
        r'h-mesh-h-agent-config:\n\s+name:\s+"?\$\{COMPOSE_PROJECT_NAME:-h-mesh\}-h-agent-config"?',
        compose,
    )
