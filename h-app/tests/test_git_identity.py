"""Tests for safe non-GitHub fallback Git identity across agent paths (#73)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from lib.git_identity import (
    AGENT_GIT_EMAIL_DOMAIN,
    configure_repo_git_identity_if_unset,
    default_agent_git_identity,
    ensure_agent_git_system_config,
    git_identity_env,
    render_agent_git_system_config,
    sandbox_git_config_path,
)
from modules.headless.port import _build_env as headless_build_env
from modules.office import cli as office_cli
from modules.openshell.port import _build_exec_env as openshell_build_exec_env
from modules.tmux.ops import generate_agents_md, window_env

POD = "testpod"
TENANT = "git-tenant"


def _clean_git_env(home: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(home / ".config"),
    }
    if extra:
        env.update(extra)
    return env


def _init_and_commit(repo: Path, env: dict[str, str], filename: str = "a.txt") -> tuple[str, str, str, str]:
    if not (repo / ".git").exists():
        subprocess.run(["git", "init", str(repo)], env=env, check=True, capture_output=True, text=True)
    (repo / filename).write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", filename], env=env, check=True, capture_output=True, text=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", f"commit {filename}"],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    fmt = subprocess.run(
        ["git", "-C", str(repo), "log", "-1", "--format=%an%n%ae%n%cn%n%ce"],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    an, ae, cn, ce = fmt.stdout.splitlines()
    return an, ae, cn, ce


def _create_origin_repo(origin: Path, home: Path) -> None:
    env = _clean_git_env(
        home,
        {
            "GIT_AUTHOR_NAME": "Seed",
            "GIT_AUTHOR_EMAIL": "seed@h-mesh.h-network.nl",
            "GIT_COMMITTER_NAME": "Seed",
            "GIT_COMMITTER_EMAIL": "seed@h-mesh.h-network.nl",
        },
    )
    origin.mkdir(parents=True, exist_ok=True)
    _init_and_commit(origin, env, "README.md")


class _MiniRedis:
    def __init__(self, registry: dict[str, str] | None = None):
        self.registry = dict(registry or {})
        self.values: dict[str, str] = {}

    def get(self, key: str):
        return self.values.get(key)

    def hkeys(self, _key: str):
        return list(self.registry.keys())

    def hget(self, _key: str, field: str):
        return self.registry.get(field)

    def hgetall(self, _key: str):
        return dict(self.registry)


def test_default_agent_git_identity_validates_and_uses_h_mesh_domain():
    assert AGENT_GIT_EMAIL_DOMAIN == "h-mesh.h-network.nl"
    assert default_agent_git_identity("worker") == ("worker", "worker@h-mesh.h-network.nl")
    assert default_agent_git_identity("mesh-office-2") == ("mesh-office-2", "mesh-office-2@h-mesh.h-network.nl")
    assert sandbox_git_config_path("bob") == "/sandbox/.h-mesh/git/bob.gitconfig"

    for bad in (
        "",
        "   ",
        "bad name",
        "bad\nname",
        'bad"quote',
        "bob@github.com",
        "../escape",
        "a/b",
        "UPPER",
        "all",
        "42",
    ):
        with pytest.raises(ValueError):
            default_agent_git_identity(bad)


def test_clean_home_git_init_and_commit_uses_agent_fallback_identity(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    env = _clean_git_env(home)
    env.update(git_identity_env(TENANT, "worker", base_env=env))
    cfg_path = Path(env["GIT_CONFIG_SYSTEM"])
    assert cfg_path == state / TENANT / "git" / "worker.gitconfig"
    assert cfg_path.is_file()

    an, ae, cn, ce = _init_and_commit(tmp_path / "repo", env)
    assert (an, ae, cn, ce) == ("worker", "worker@h-mesh.h-network.nl", "worker", "worker@h-mesh.h-network.nl")
    assert "@users.noreply.github.com" not in ae


def test_human_global_gitconfig_overrides_agent_fallback(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "human-home"
    home.mkdir()
    (home / ".gitconfig").write_text("[user]\n\tname = Human Dev\n\temail = human@example.org\n", encoding="utf-8")
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    env = _clean_git_env(home)
    env.update(git_identity_env(TENANT, "worker", base_env=env))
    an, ae, cn, ce = _init_and_commit(tmp_path / "repo", env)
    assert (an, ae, cn, ce) == ("Human Dev", "human@example.org", "Human Dev", "human@example.org")


def test_repo_local_gitconfig_overrides_agent_fallback(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    repo = tmp_path / "repo"
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    env = _clean_git_env(home)
    env.update(git_identity_env(TENANT, "worker", base_env=env))
    subprocess.run(["git", "init", str(repo)], env=env, check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Repo Specific"], env=env, check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "repo@h-mesh.local"], env=env, check=True)

    an, ae, cn, ce = _init_and_commit(repo, env)
    assert (an, ae, cn, ce) == ("Repo Specific", "repo@h-mesh.local", "Repo Specific", "repo@h-mesh.local")


def test_git_author_and_committer_env_vars_override_agent_fallback(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    env = _clean_git_env(
        home,
        {
            "GIT_AUTHOR_NAME": "Env Author",
            "GIT_AUTHOR_EMAIL": "env-author@example.net",
            "GIT_COMMITTER_NAME": "Env Committer",
            "GIT_COMMITTER_EMAIL": "env-committer@example.net",
        },
    )
    env.update(git_identity_env(TENANT, "worker", base_env=env))

    an, ae, cn, ce = _init_and_commit(tmp_path / "repo", env)
    assert (an, ae, cn, ce) == (
        "Env Author",
        "env-author@example.net",
        "Env Committer",
        "env-committer@example.net",
    )


def test_existing_git_config_system_is_included_and_overrides_fallback(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    sys_dir = tmp_path / "sys config dir"
    sys_dir.mkdir()
    custom_sys = sys_dir / "custom.gitconfig"
    custom_sys.write_text("[user]\n\tname = System User\n\temail = sys@example.com\n", encoding="utf-8")
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    env = _clean_git_env(home, {"GIT_CONFIG_SYSTEM": str(custom_sys)})
    env.update(git_identity_env(TENANT, "worker", base_env=env))
    an, ae, cn, ce = _init_and_commit(tmp_path / "repo", env)
    assert (an, ae, cn, ce) == ("System User", "sys@example.com", "System User", "sys@example.com")

    # Empty GIT_CONFIG_SYSTEM="" omits [include] and uses fallback cleanly.
    empty_env = _clean_git_env(home, {"GIT_CONFIG_SYSTEM": ""})
    empty_env.update(git_identity_env(TENANT, "solo", base_env=empty_env))
    solo_text = Path(empty_env["GIT_CONFIG_SYSTEM"]).read_text(encoding="utf-8")
    assert "[include]" not in solo_text
    an2, ae2, _, _ = _init_and_commit(tmp_path / "repo2", empty_env)
    assert (an2, ae2) == ("solo", "solo@h-mesh.h-network.nl")


def test_reentry_and_cross_agent_nesting_prevent_self_include_loop(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    custom_sys = tmp_path / "outer.gitconfig"
    custom_sys.write_text("[core]\n\tautocrlf = false\n", encoding="utf-8")
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    # First call wraps custom_sys.
    env1 = _clean_git_env(home, {"GIT_CONFIG_SYSTEM": str(custom_sys)})
    env1.update(git_identity_env(TENANT, "bob", base_env=env1))
    bob_cfg = Path(env1["GIT_CONFIG_SYSTEM"])

    # Re-entry with bob's own GIT_CONFIG_SYSTEM keeps custom_sys and does not self-include.
    env2 = dict(env1)
    env2.update(git_identity_env(TENANT, "bob", base_env=env2))
    text = bob_cfg.read_text(encoding="utf-8")
    assert str(bob_cfg) not in text
    assert str(custom_sys) in text
    proc = subprocess.run(
        ["git", "config", "--list"],
        env=env2,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr

    # Fresh self-path before file exists falls back to /etc/gitconfig (no self-include).
    fresh_path = state / TENANT / "git" / "fresh.gitconfig"
    written = ensure_agent_git_system_config(TENANT, "fresh", base_system_config=str(fresh_path))
    fresh_text = written.read_text(encoding="utf-8")
    assert str(fresh_path) not in fresh_text
    assert "path = /etc/gitconfig" in fresh_text

    # Cross-agent nesting: bob's GIT_CONFIG_SYSTEM in base_env must NOT override carol.
    env3 = _clean_git_env(home, {"GIT_CONFIG_SYSTEM": str(bob_cfg)})
    env3.update(git_identity_env(TENANT, "carol", base_env=env3))
    an, ae, _, _ = _init_and_commit(tmp_path / "repo-carol", env3)
    assert (an, ae) == ("carol", "carol@h-mesh.h-network.nl")


def test_git_config_nosystem_opt_out_is_respected(monkeypatch, tmp_path):
    state = tmp_path / "state"
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    for truthy in ("1", "true", "TRUE", "yes", "on", " yes "):
        assert git_identity_env(TENANT, "bob", base_env={"GIT_CONFIG_NOSYSTEM": truthy}) == {}
    assert not (state / TENANT / "git" / "bob.gitconfig").exists()

    for falsy in ("0", "false", "no", ""):
        res = git_identity_env(TENANT, "bob", base_env={"GIT_CONFIG_NOSYSTEM": falsy})
        assert res == {"GIT_CONFIG_SYSTEM": str(state / TENANT / "git" / "bob.gitconfig")}


def test_ensure_agent_git_system_config_rejects_symlinks_and_bad_paths(monkeypatch, tmp_path):
    state = tmp_path / "state"
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))

    with pytest.raises(ValueError):
        ensure_agent_git_system_config(TENANT, "bob", base_system_config="/tmp/bad\n[user]\nname=evil")

    git_dir = state / TENANT / "git"
    git_dir.mkdir(parents=True)
    target = tmp_path / "outside.gitconfig"
    target.write_text("", encoding="utf-8")
    (git_dir / "bob.gitconfig").symlink_to(target)
    with pytest.raises(ValueError, match="symlink"):
        ensure_agent_git_system_config(TENANT, "bob")


def test_window_env_injects_git_config_system_and_respects_nosystem(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("GIT_CONFIG_NOSYSTEM", raising=False)
    monkeypatch.delenv("GIT_CONFIG_SYSTEM", raising=False)

    env_list = window_env("worker", tenant=TENANT, cwd=str(tmp_path / "work"))
    expected = state / TENANT / "git" / "worker.gitconfig"
    assert f"GIT_CONFIG_SYSTEM={expected}" in env_list

    git_env = _clean_git_env(home, {"GIT_CONFIG_SYSTEM": str(expected)})
    an, ae, _, _ = _init_and_commit(tmp_path / "tmux-repo", git_env)
    assert (an, ae) == ("worker", "worker@h-mesh.h-network.nl")

    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    env_opt_out = window_env("worker", tenant=TENANT, cwd=str(tmp_path / "work"))
    assert not any(item.startswith("GIT_CONFIG_SYSTEM=") for item in env_opt_out)


def test_headless_build_env_injects_git_config_system_without_mutating_os_environ(monkeypatch, tmp_path):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("GIT_CONFIG_NOSYSTEM", raising=False)
    monkeypatch.delenv("GIT_CONFIG_SYSTEM", raising=False)

    r = _MiniRedis()
    built = headless_build_env(r, POD, TENANT, "bob", None, None)
    expected = state / TENANT / "git" / "bob.gitconfig"
    assert built["GIT_CONFIG_SYSTEM"] == str(expected)
    assert "GIT_CONFIG_SYSTEM" not in os.environ

    git_env = _clean_git_env(home, {"GIT_CONFIG_SYSTEM": built["GIT_CONFIG_SYSTEM"]})
    an, ae, _, _ = _init_and_commit(tmp_path / "headless-repo", git_env)
    assert (an, ae) == ("bob", "bob@h-mesh.h-network.nl")

    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "true")
    built_opt_out = headless_build_env(r, POD, TENANT, "bob", None, None)
    assert "GIT_CONFIG_SYSTEM" not in built_opt_out


def test_openshell_rendered_git_config_respects_real_git_precedence(tmp_path):
    exec_env_unseeded = openshell_build_exec_env(
        agent="bob",
        cli="claude",
        profile=None,
        provider_env=None,
        skip_permissions=None,
        claude_tools=None,
    )
    assert "GIT_CONFIG_SYSTEM" not in exec_env_unseeded

    exec_env = openshell_build_exec_env(
        agent="bob",
        cli="claude",
        profile=None,
        provider_env=None,
        skip_permissions=None,
        claude_tools=None,
        git_config_system=sandbox_git_config_path("bob"),
    )
    assert exec_env["GIT_CONFIG_SYSTEM"] == "/sandbox/.h-mesh/git/bob.gitconfig"

    # Simulate the rendered config written inside the sandbox and verify real git precedence.
    sbx_cfg = tmp_path / "bob.gitconfig"
    sbx_cfg.write_text(render_agent_git_system_config("bob"), encoding="utf-8")
    home = tmp_path / "sandbox-home"
    home.mkdir()

    # 1. Clean sandbox home -> bob@h-mesh.h-network.nl
    env = _clean_git_env(home, {"GIT_CONFIG_SYSTEM": str(sbx_cfg)})
    repo1 = tmp_path / "repo1"
    an, ae, _, _ = _init_and_commit(repo1, env)
    assert (an, ae) == ("bob", "bob@h-mesh.h-network.nl")

    # 2. Explicit repo .git/config wins
    subprocess.run(["git", "-C", str(repo1), "config", "user.name", "Local Override"], env=env, check=True)
    subprocess.run(["git", "-C", str(repo1), "config", "user.email", "local@example.org"], env=env, check=True)
    an2, ae2, _, _ = _init_and_commit(repo1, env, "b.txt")
    assert (an2, ae2) == ("Local Override", "local@example.org")

    # 3. Explicit GIT_AUTHOR_* wins
    env_override = dict(env)
    env_override.update(
        {
            "GIT_AUTHOR_NAME": "Explicit Author",
            "GIT_AUTHOR_EMAIL": "explicit@example.org",
            "GIT_COMMITTER_NAME": "Explicit Author",
            "GIT_COMMITTER_EMAIL": "explicit@example.org",
        }
    )
    an3, ae3, _, _ = _init_and_commit(tmp_path / "repo2", env_override)
    assert (an3, ae3) == ("Explicit Author", "explicit@example.org")


def test_clone_to_all_seeds_repo_local_identity_on_clean_home_and_preserves_human_gitconfig(monkeypatch, tmp_path):
    state = tmp_path / "state"
    origin = tmp_path / "origin" / "demo"
    seed_home = tmp_path / "seed-home"
    seed_home.mkdir()
    _create_origin_repo(origin, seed_home)

    # Case 1: Clean HOME, even when caller (e.g. lead agent in tmux) carries a managed GIT_CONFIG_SYSTEM.
    clean_home = tmp_path / "clean-home"
    clean_home.mkdir()
    workdir_clean = tmp_path / "work-clean"
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))
    monkeypatch.setenv("HOME", str(clean_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(clean_home / ".config"))
    for var in ("GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL", "GIT_CONFIG_NOSYSTEM"):
        monkeypatch.delenv(var, raising=False)
    lead_cfg = ensure_agent_git_system_config(TENANT, "architect", base_system_config="")
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", str(lead_cfg))
    monkeypatch.setattr(office_cli, "get_workdir_root", lambda: str(workdir_clean))

    r = _MiniRedis(registry={"alice": "tmux", "bob": "tmux"})
    with patch("modules.office.cli._context", return_value=(r, POD, TENANT, "architect")):
        office_cli.main(["clone-to-all", str(origin)])

    # Commits outside window_env (clean env, no GIT_CONFIG_SYSTEM) use each agent's repo-local identity.
    for agent in ("alice", "bob"):
        target = workdir_clean / agent / "demo"
        an, ae, _, _ = _init_and_commit(target, _clean_git_env(clean_home), f"{agent}.txt")
        assert (an, ae) == (agent, f"{agent}@h-mesh.h-network.nl")

    # Case 2: Explicit human ~/.gitconfig is preserved (no repo-local user.* written).
    human_home = tmp_path / "human-home"
    human_home.mkdir()
    (human_home / ".gitconfig").write_text("[user]\n\tname = Jane Human\n\temail = jane@example.com\n", encoding="utf-8")
    workdir_human = tmp_path / "work-human"
    monkeypatch.setenv("HOME", str(human_home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(human_home / ".config"))
    monkeypatch.setattr(office_cli, "get_workdir_root", lambda: str(workdir_human))

    with patch("modules.office.cli._context", return_value=(r, POD, TENANT, "architect")):
        office_cli.main(["clone-to-all", str(origin)])

    alice_repo = workdir_human / "alice" / "demo"
    local_email = subprocess.run(
        ["git", "-C", str(alice_repo), "config", "--local", "--get", "user.email"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert local_email.returncode != 0
    an_h, ae_h, _, _ = _init_and_commit(alice_repo, _clean_git_env(human_home), "human.txt")
    assert (an_h, ae_h) == ("Jane Human", "jane@example.com")

    # Direct helper check: explicit GIT_AUTHOR_EMAIL prevents writing repo-local user.email.
    extra_repo = tmp_path / "extra-repo"
    subprocess.run(["git", "init", str(extra_repo)], env=_clean_git_env(clean_home), check=True, capture_output=True)
    wrote = configure_repo_git_identity_if_unset(
        extra_repo,
        "alice",
        base_env=_clean_git_env(
            clean_home,
            {"GIT_AUTHOR_NAME": "Env Name", "GIT_AUTHOR_EMAIL": "env@example.org"},
        ),
    )
    assert wrote is False


def test_generated_agents_md_warns_against_github_noreply_invention():
    expected = (
        "- Never invent a `@users.noreply.github.com` git email "
        "(GitHub maps it to unrelated real accounts); "
        "use the configured workspace identity or a `<name>@h-mesh.h-network.nl` address."
    )
    for agent, lead in (("worker", None), ("worker", "architect"), ("architect", "architect")):
        guide = generate_agents_md(agent, TENANT, lead=lead)
        assert expected in guide


def test_configure_repo_git_identity_raises_on_git_read_or_write_errors(monkeypatch, tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    home = tmp_path / "clean-home"
    home.mkdir()
    clean_env = _clean_git_env(home)

    # 1. git config --get returning exit 128 (e.g. dubious ownership) raises RuntimeError.
    def fake_read_error(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 128, stdout="", stderr="fatal: detected dubious ownership")

    with patch("lib.git_identity.subprocess.run", side_effect=fake_read_error):
        with pytest.raises(RuntimeError, match="dubious ownership"):
            configure_repo_git_identity_if_unset(repo, "alice", base_env=clean_env)

    # 2. git config --get returning exit 1 (unset) followed by failed --local write raises RuntimeError.
    def fake_write_error(cmd, **kwargs):
        if "--get" in cmd:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="")
        return subprocess.CompletedProcess(cmd, 255, stdout="", stderr="error: could not lock config file")

    with patch("lib.git_identity.subprocess.run", side_effect=fake_write_error):
        with pytest.raises(RuntimeError, match="could not lock config file"):
            configure_repo_git_identity_if_unset(repo, "alice", base_env=clean_env)


def test_git_clone_configures_identity_before_ownership_handoff_and_preserves_handoff_on_error(
    monkeypatch, tmp_path
):
    # 1. Root-style ordering: git clone -> remote set-url -> configure identity -> ensure_workdir_ownership.
    target = tmp_path / "alice" / "demo"
    events: list[str] = []

    def fake_run_ok(cmd, **kwargs):
        if cmd[:2] == ["git", "clone"]:
            events.append("git-clone")
            target.mkdir(parents=True, exist_ok=True)
        elif "set-url" in cmd:
            events.append("remote-set-url")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    def fake_configure_ok(repo_path, agent, **kwargs):
        assert Path(repo_path) == target
        assert agent == "alice"
        events.append("configure-identity")
        return True

    def fake_chown(path):
        assert Path(path) == target
        events.append("chown")
        return True

    monkeypatch.setattr(office_cli.subprocess, "run", fake_run_ok)
    monkeypatch.setattr(office_cli, "configure_repo_git_identity_if_unset", fake_configure_ok)
    monkeypatch.setattr(office_cli, "ensure_workdir_ownership", fake_chown)

    ok, detail = office_cli._git_clone(
        "https://example.com/demo.git", target, "https://example.com/demo.git", agent="alice"
    )
    assert (ok, detail) == (True, "")
    assert events == ["git-clone", "remote-set-url", "configure-identity", "chown"]

    # 2. If git config fails, _git_clone surfaces failure AND still restores ownership in finally.
    events.clear()
    target_err = tmp_path / "bob" / "demo"

    def fake_run_err(cmd, **kwargs):
        if cmd[:2] == ["git", "clone"]:
            events.append("git-clone")
            target_err.mkdir(parents=True, exist_ok=True)
        elif "set-url" in cmd:
            events.append("remote-set-url")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    def fake_configure_fail(repo_path, agent, **kwargs):
        events.append("configure-identity")
        raise RuntimeError("git config --local user.name failed (exit 128): permission denied")

    def fake_chown_err(path):
        assert Path(path) == target_err
        events.append("chown")
        return True

    monkeypatch.setattr(office_cli.subprocess, "run", fake_run_err)
    monkeypatch.setattr(office_cli, "configure_repo_git_identity_if_unset", fake_configure_fail)
    monkeypatch.setattr(office_cli, "ensure_workdir_ownership", fake_chown_err)

    ok2, detail2 = office_cli._git_clone(
        "https://example.com/demo.git", target_err, "https://example.com/demo.git", agent="bob"
    )
    assert ok2 is False
    assert "permission denied" in detail2
    assert events == ["git-clone", "remote-set-url", "configure-identity", "chown"]

    # 3. clone-to-all surfaces git config failure as OfficeError (never reports cloned).
    workdir = tmp_path / "work"
    monkeypatch.setattr(office_cli, "get_workdir_root", lambda: str(workdir))
    r = _MiniRedis(registry={"bob": "tmux"})

    def fake_run_cli(cmd, **kwargs):
        if cmd[:2] == ["git", "clone"]:
            Path(cmd[-1]).mkdir(parents=True, exist_ok=True)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(office_cli.subprocess, "run", fake_run_cli)
    monkeypatch.setattr(office_cli, "ensure_workdir_ownership", lambda p: True)
    with patch("modules.office.cli._context", return_value=(r, POD, TENANT, "architect")):
        with pytest.raises(office_cli.OfficeError, match="1 clone operation"):
            office_cli._clone_to_all_command(["https://example.com/demo.git"])
    assert not (workdir / "bob" / "demo").exists()


def test_failed_fallback_strips_inherited_managed_git_config_in_tmux_and_headless(
    monkeypatch, tmp_path
):
    state = tmp_path / "state"
    home = tmp_path / "clean-home"
    home.mkdir()
    monkeypatch.setenv("H_MESH_STATE_DIR", str(state))
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("GIT_CONFIG_NOSYSTEM", raising=False)

    # Case A: lead managed config wrapping default /etc/gitconfig -> failed child must NOT inherit lead config.
    lead_default_cfg = ensure_agent_git_system_config(TENANT, "architect")
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", str(lead_default_cfg))

    r = _MiniRedis()
    with (
        patch("modules.tmux.ops.git_identity_env", side_effect=PermissionError("read-only state")),
        patch("modules.headless.port.git_identity_env", side_effect=PermissionError("read-only state")),
    ):
        tmux_env_argv = window_env("worker", tenant=TENANT, cwd=str(tmp_path / "work"))
        hl_env = headless_build_env(r, POD, TENANT, "worker", None, None)

    assert tmux_env_argv[:3] == ["env", "-u", "GIT_CONFIG_SYSTEM"]
    assert not any(item.startswith("GIT_CONFIG_SYSTEM=") for item in tmux_env_argv)
    # Executing the constructed env argv under lead's GIT_CONFIG_SYSTEM unsets it cleanly.
    probe = subprocess.run(
        tmux_env_argv + [sys.executable, "-c", "import os; print('GIT_CONFIG_SYSTEM' in os.environ)"],
        env={**os.environ, "GIT_CONFIG_SYSTEM": str(lead_default_cfg)},
        capture_output=True,
        text=True,
        check=True,
    )
    assert probe.stdout.strip() == "False"
    assert "GIT_CONFIG_SYSTEM" not in hl_env

    # Case B: lead managed config wrapping a custom non-managed base -> failed child preserves the custom base!
    custom_base = tmp_path / "org-base.gitconfig"
    custom_base.write_text("[user]\n\tname = Org Base\n\temail = org@example.com\n", encoding="utf-8")
    lead_custom_cfg = ensure_agent_git_system_config(
        TENANT, "architect", base_system_config=str(custom_base)
    )
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", str(lead_custom_cfg))

    with (
        patch("modules.tmux.ops.git_identity_env", side_effect=PermissionError("read-only state")),
        patch("modules.headless.port.git_identity_env", side_effect=PermissionError("read-only state")),
    ):
        tmux_env_argv_b = window_env("worker", tenant=TENANT, cwd=str(tmp_path / "work"))
        hl_env_b = headless_build_env(r, POD, TENANT, "worker", None, None)

    assert f"GIT_CONFIG_SYSTEM={custom_base}" in tmux_env_argv_b
    assert "-u" not in tmux_env_argv_b
    assert hl_env_b["GIT_CONFIG_SYSTEM"] == str(custom_base)

    # Real git commit with restored headless env uses Org Base, never architect@h-mesh.h-network.nl.
    an, ae, _, _ = _init_and_commit(
        tmp_path / "repo-org",
        _clean_git_env(home, {"GIT_CONFIG_SYSTEM": hl_env_b["GIT_CONFIG_SYSTEM"]}),
    )
    assert (an, ae) == ("Org Base", "org@example.com")


def test_relative_state_dir_returns_absolute_git_config_system_for_child_cwds(monkeypatch, tmp_path):
    start_dir = tmp_path / "start"
    start_dir.mkdir()
    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    home = tmp_path / "clean-home"
    home.mkdir()

    monkeypatch.chdir(start_dir)
    monkeypatch.setenv("H_MESH_STATE_DIR", "rel-state")

    res = git_identity_env(TENANT, "worker", base_env=_clean_git_env(home))
    cfg_path = Path(res["GIT_CONFIG_SYSTEM"])
    assert cfg_path.is_absolute()
    assert cfg_path == (start_dir / "rel-state" / TENANT / "git" / "worker.gitconfig").resolve()

    # Running git from a completely different cwd still resolves GIT_CONFIG_SYSTEM.
    monkeypatch.chdir(other_cwd)
    repo = other_cwd / "repo"
    an, ae, _, _ = _init_and_commit(repo, _clean_git_env(home, res))
    assert (an, ae) == ("worker", "worker@h-mesh.h-network.nl")


