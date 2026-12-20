"""#67: container name, h-agent capability probe, docker compose hint."""

import os
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest
import redis

REPO_ROOT = Path(__file__).resolve().parents[2]
SETUP_SH = REPO_ROOT / "setup.sh"
BOOTSTRAP = REPO_ROOT / "container" / "bootstrap.sh"
COMPOSE = REPO_ROOT / "container" / "compose.yaml"

OLD_HELP = "usage: h-agent [claude|agy|codex] [args...]\n"
NEW_HELP = "usage: h-agent [claude|agy|codex|grok] [args...]\n       h-agent run <cli> [--json] -\n"


def test_compose_names_the_container_per_office_and_keeps_project_service_and_volume():
    text = COMPOSE.read_text()
    assert "container_name: ${H_MESH_CONTAINER_NAME:-h-mesh-${POD:-default}-${TENANT:-default}}" in text
    assert re.search(r"^services:\n  h-mesh:\n", text, re.M)            # service name unchanged
    assert "h-mesh-state:/home/ubuntu/.h-mesh" in text                  # volume unchanged
    assert "name:" not in text.split("services:")[0]                    # no project name pinned in the file


def _interpolate(template: str, env: dict) -> str:
    """Compose's ${VAR:-default} interpolation, enough for this one line."""
    def one(match):
        name, default = match.group(1), match.group(2)
        return env.get(name) or _interpolate(default, env)
    pattern = re.compile(r"\$\{([A-Z_]+):-((?:[^${}]|\$\{[^{}]*\})*)\}")
    while pattern.search(template):
        template = pattern.sub(one, template, count=1)
    return template


@pytest.mark.parametrize("env,expected", [
    ({"POD": "lab", "TENANT": "ops"}, "h-mesh-lab-ops"),
    ({}, "h-mesh-default-default"),
    ({"POD": "lab", "TENANT": "ops", "H_MESH_CONTAINER_NAME": "mine"}, "mine"),
])
def test_container_name_expression_resolves_per_office(env, expected):
    line = next(l for l in COMPOSE.read_text().splitlines() if l.strip().startswith("container_name:"))
    assert _interpolate(line.split(":", 1)[1].strip(), env) == expected


def test_bootstrap_says_how_to_install_docker_compose_v2(tmp_path):
    docker = tmp_path / "docker"
    docker.write_text('#!/usr/bin/env bash\n[ "$1" = compose ] && exit 1\nexit 0\n')
    docker.chmod(0o755)
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}")
    proc = subprocess.run(["bash", str(BOOTSTRAP), "--pod", "p", "--tenant", "t", "--non-interactive"],
                          env=env, capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL)
    assert proc.returncode == 1
    assert "'docker compose' is required" in proc.stderr
    assert "docker-compose-plugin" in proc.stderr and "docker-compose-v2" in proc.stderr
    assert len([l for l in proc.stderr.splitlines() if "docker-compose-plugin" in l]) == 1   # one line


# ── setup.sh h-agent capability probe ───────────────────────────────────────

def _office(tmp_path, *, preinstalled_help=None, installer_help=NEW_HELP, installer_exit=0, places=True):
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    try:
        redis.Redis.from_url(redis_url).ping()
    except Exception:
        pytest.skip("Redis server not available at REDIS_URL")
    home = tmp_path / "home"
    home.mkdir()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for command in ("bash", "cat", "chmod", "curl", "dirname", "mkdir", "mktemp", "redis-server", "rm", "tr"):
        executable = shutil.which(command)
        assert executable, command
        (bin_dir / command).symlink_to(executable)
    (bin_dir / "python3").symlink_to(sys.executable)
    cli = bin_dir / "redis-cli"
    cli.write_text(f"#!{sys.executable}\nimport os, redis\nredis.Redis.from_url(os.environ['REDIS_URL']).ping()\n")
    cli.chmod(0o755)
    if preinstalled_help is not None:
        stale = bin_dir / "h-agent"
        stale.write_text(f"#!/bin/bash\ncat <<'EOF'\n{preinstalled_help}EOF\n")
        stale.chmod(0o755)
    counter = tmp_path / "installer-ran"
    placed = (
        'mkdir -p "$HOME/.local/bin"\n'
        f"cat > \"$HOME/.local/bin/h-agent\" <<'EOS'\n#!/bin/bash\ncat <<'EOF'\n{installer_help}EOF\nEOS\n"
        'chmod +x "$HOME/.local/bin/h-agent"\n'
    ) if places else ""
    installer = tmp_path / "install.sh"
    installer.write_text(f'#!/usr/bin/env bash\necho x >> "{counter}"\n{placed}exit {installer_exit}\n')
    installer.chmod(0o755)
    env = {
        "HOME": str(home), "PATH": str(bin_dir), "LANG": "C.UTF-8", "PREFIX": str(home / ".local"),
        "H_MESH_STATE_DIR": str(tmp_path / "state"), "TMUX_TMPDIR": str(tmp_path / "tmux"),
        "H_MESH_RUN_DIR": str(tmp_path / "run"),
        "PYTHONPATH": str(REPO_ROOT / "h-app"), "H_AGENT_INSTALL_URL": f"file://{installer}",
        "REDIS_URL": redis_url, "API_BIND": "127.0.0.1", "API_PORT": "0",
    }
    return env, counter, redis_url


def _setup(env):
    pod, tenant = f"p-{os.urandom(4).hex()}", f"t-{os.urandom(4).hex()}"
    try:
        return subprocess.run(
            [str(SETUP_SH), "--pod", pod, "--tenant", tenant, "--non-interactive",
             "--skip-install", "--no-daemons", "--venv", sys.prefix],
            env=env, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
    finally:
        try:
            r = redis.Redis.from_url(env["REDIS_URL"])
            keys = r.keys(f"pod:{pod}:tenant:{tenant}:*") or []
            if keys:
                r.delete(*keys)
        except Exception:
            pass


def test_a_capable_h_agent_is_left_alone(tmp_path):
    env, counter, _ = _office(tmp_path, preinstalled_help=NEW_HELP)
    res = _setup(env)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "✓ h-agent present" in res.stdout
    assert not counter.exists(), "the installer must not run for an h-agent that already has run and grok"
    assert "warning: h-agent" not in res.stderr


def test_a_stale_h_agent_triggers_the_installer_upgrade(tmp_path):
    env, counter, _ = _office(tmp_path, preinstalled_help=OLD_HELP)
    res = _setup(env)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "h-agent present but lacks: run, grok" in res.stdout
    assert "upgrading h-agent" in res.stdout and "✓ h-agent upgraded" in res.stdout
    assert counter.read_text().count("x") == 1
    assert "warning: h-agent" not in res.stderr


def test_only_grok_missing_is_named_precisely(tmp_path):
    env, counter, _ = _office(tmp_path, preinstalled_help="usage: h-agent run <cli>\n")
    res = _setup(env)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "h-agent present but lacks: grok" in res.stdout


def test_a_nonzero_installer_exit_after_placing_h_agent_is_a_warning_not_a_clean_success(tmp_path):
    env, counter, _ = _office(tmp_path, installer_exit=3)
    res = _setup(env)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "warning: h-agent installer exited 3 after placing h-agent -- one or more vendor CLIs may have failed to install" in res.stderr
    assert "✓ h-agent installed" not in res.stdout


def test_an_h_agent_that_still_lacks_run_or_grok_after_install_warns_without_failing(tmp_path):
    env, counter, _ = _office(tmp_path, preinstalled_help=OLD_HELP, installer_help=OLD_HELP)
    res = _setup(env)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "warning: h-agent is on PATH but still lacks: run, grok" in res.stderr


def test_a_missing_h_agent_that_cannot_be_installed_is_still_fatal(tmp_path):
    env, counter, _ = _office(tmp_path, installer_exit=1, places=False)
    res = _setup(env)
    assert res.returncode != 0
    assert "h-agent installer failed twice" in res.stderr


def test_prose_mentioning_run_is_not_the_run_subcommand(tmp_path):
    prose = "usage: h-agent [claude|agy|codex|grok]\n  AGENT_MODEL  the model for this run\n"
    env, counter, _ = _office(tmp_path, preinstalled_help=prose)
    res = _setup(env)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "h-agent present but lacks: run" in res.stdout
    assert counter.read_text().count("x") == 1                 # so the installer was tried


def test_a_failing_help_proves_nothing_even_if_it_prints_the_right_words(tmp_path):
    env, counter, _ = _office(tmp_path)
    broken = Path(env["PATH"]) / "h-agent"
    broken.write_text(f"#!/bin/bash\ncat <<'EOF'\n{NEW_HELP}EOF\nexit 4\n")
    broken.chmod(0o755)
    res = _setup(env)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "h-agent present but lacks: run, grok (h-agent --help exited 4)" in res.stdout
    assert counter.exists()
