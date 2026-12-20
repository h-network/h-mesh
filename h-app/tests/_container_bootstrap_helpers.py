"""Shared fake-docker helpers for container bootstrap and TLS staging tests."""

import os
import stat
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = REPO_ROOT / "container" / "bootstrap.sh"


def _fake_docker(bin_dir: Path, log_path: Path) -> None:
    docker = bin_dir / "docker"
    docker.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "$@" >> "{log_path}"\n'
        "exit 0\n"
    )
    docker.chmod(docker.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)


_SCRUBBED_BOOTSTRAP_ENV_VARS = (
    "H_MESH_TENANT_ENV_FILE",
    "POD",
    "TENANT",
    "AGENTS",
    "DEFAULT_CLI",
    "DEFAULT_PORT",
    "OPENSHELL_GATEWAY_ENDPOINT",
    "OPENSHELL_SANDBOX_IMAGE",
    "OPENSHELL_GATEWAY_BEARER_TOKEN",
    "H_MESH_OFFICE_NETWORK",
    "H_MESH_OFFICE_ALIAS",
    "OFFICE_NETWORK",
    "H_MESH_BIND_PORTS",
    "API_PORT",
    "SESSION_PORT",
    "ACCOUNTS",
    "DEFAULT_ACCOUNT",
    "AGENT_PROVIDERS",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "API_TOKEN",
    "API_TLS_CERT",
    "API_TLS_KEY",
    "SESSION_TLS_CERT",
    "SESSION_TLS_KEY",
    "H_MESH_ALLOW_PLAINTEXT",
    "H_MESH_CA_CERT",
    "H_MESH_TLS_DIR",
)


def _env_with_fake_docker(bin_dir: Path) -> dict:
    env = dict(os.environ)
    env["PATH"] = f"{bin_dir}:{env['PATH']}"
    for key in _SCRUBBED_BOOTSTRAP_ENV_VARS:
        env.pop(key, None)
    for key in list(env):
        if key.startswith(("CLAUDE_OAUTH_TOKEN_", "TELEGRAM_", "PROVIDER_")):
            del env[key]
    return env
