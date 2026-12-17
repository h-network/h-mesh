"""Safe fallback Git identity for h-mesh agents.

Agents running in fresh containers without a configured Git identity have been
observed inventing ``<agent>@users.noreply.github.com`` so ``git commit`` will
succeed, which GitHub then attributes to unrelated real GitHub user accounts.

This module supplies a lowest-precedence fallback identity with ``user.name``
set to ``<agent>`` and ``user.email`` pinned to h-network's immutable
numeric-ID GitHub noreply address
(``116771890+h-network@users.noreply.github.com``), preventing accidental
attribution to unrelated GitHub accounts while passing GitHub private-email
push checks (``GH007``):

* For local agent processes (tmux panes, headless ``h-agent run``), we write an
  atomic per-agent gitconfig under ``state_dir() / <tenant> / "git" /
  <agent>.gitconfig`` and point ``GIT_CONFIG_SYSTEM`` at it. Because ``[user]``
  appears BEFORE ``[include] path = <base_system_config or /etc/gitconfig>``,
  Git's native precedence is preserved:

      base system config (/etc/gitconfig or caller GIT_CONFIG_SYSTEM)
        < global (~/.gitconfig)
        < repo-local (.git/config)
        < CLI (-c) / env (GIT_AUTHOR_*, GIT_COMMITTER_*)

  Every explicit human, system, or repository identity wins automatically,
  while an unconfigured workspace commits cleanly as ``<agent>`` /
  ``116771890+h-network@users.noreply.github.com``.
* For OpenShell sandboxes, ``render_agent_git_system_config`` and
  ``sandbox_git_config_path`` produce the exact same fallback config inside the
  sandbox at ``/sandbox/.h-mesh/git/<agent>.gitconfig``.
* For ``office clone-to-all``, ``configure_repo_git_identity_if_unset`` writes
  repo-local ``user.name`` / ``user.email`` only when no explicit human or
  environment identity is configured (stripping any h-mesh-managed
  ``GIT_CONFIG_SYSTEM`` before checking so a lead agent's own fallback never
  masks a missing human identity).
"""

from __future__ import annotations

import base64
import os
import re
import subprocess
import tempfile
from pathlib import Path
from typing import Mapping

from core.config import state_dir
from core.keys import validate_segment

AGENT_GIT_EMAIL = "116771890+h-network@users.noreply.github.com"
DEFAULT_SYSTEM_GIT_CONFIG = "/etc/gitconfig"
SANDBOX_GIT_CONFIG_DIR = "/sandbox/.h-mesh/git"

_MANAGED_MARKER = "# h-mesh-git-identity: managed"
_SAFE_UNQUOTED_VALUE = re.compile(r"^[A-Za-z0-9._/+:@=-]+$")
_GIT_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})


def _validate_name(kind: str, value: str) -> str:
    try:
        return validate_segment(value)
    except KeyError:
        raise ValueError(f"invalid {kind} name for git identity: {value!r}") from None


def default_agent_git_identity(agent: str) -> tuple[str, str]:
    """Validate ``agent`` and return ``(agent, AGENT_GIT_EMAIL)``."""
    valid_agent = _validate_name("agent", agent)
    return valid_agent, AGENT_GIT_EMAIL


def sandbox_git_config_path(agent: str) -> str:
    """Return the in-sandbox fallback gitconfig path for an OpenShell agent."""
    valid_agent, _ = default_agent_git_identity(agent)
    return f"{SANDBOX_GIT_CONFIG_DIR}/{valid_agent}.gitconfig"


def sandbox_git_identity_seed_command(agent: str) -> tuple[list[str], bytes]:
    """Return ``(argv, stdin_bytes)`` that ensures the sandbox fallback gitconfig is readable.

    If ``/sandbox/.h-mesh/git/<agent>.gitconfig`` already exists and is a
    readable regular file, exits 0 without rewriting; otherwise writes it
    atomically with mode ``0644``.
    """
    path = sandbox_git_config_path(agent)
    directory = path.rsplit("/", 1)[0]
    content = render_agent_git_system_config(agent)
    encoded = base64.b64encode(content.encode("utf-8"))
    script = (
        '(test -f "$2" && test -r "$2") || '
        '(mkdir -p "$1" && base64 -d > "$2.tmp" && chmod 644 "$2.tmp" && mv -f "$2.tmp" "$2")'
    )
    return ["/bin/sh", "-c", script, "sh", directory, path], encoded


def _format_git_config_path(path: str) -> str:
    if "\n" in path or "\r" in path or "\0" in path:
        raise ValueError(f"invalid base_system_config path: {path!r}")
    if _SAFE_UNQUOTED_VALUE.fullmatch(path):
        return path
    escaped = path.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _unquote_git_config_value(raw: str) -> str:
    value = raw.strip()
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        inner = value[1:-1]
        out: list[str] = []
        i = 0
        while i < len(inner):
            ch = inner[i]
            if ch == "\\" and i + 1 < len(inner):
                out.append(inner[i + 1])
                i += 2
            else:
                out.append(ch)
                i += 1
        return "".join(out)
    return value


def _read_managed_include_target(path: Path) -> tuple[bool, str | None]:
    """If ``path`` is an h-mesh-managed gitconfig, return ``(True, include_path)``.

    ``include_path`` is ``""`` when the managed file deliberately omits
    ``[include]`` (caller had ``GIT_CONFIG_SYSTEM=""``), or the unquoted
    included path string. Returns ``(False, None)`` if ``path`` does not exist,
    cannot be read, or does not start with the managed marker.
    """
    try:
        if not path.is_file():
            return False, None
        text = path.read_text(encoding="utf-8")
    except OSError:
        return False, None
    lines = text.splitlines()
    if not lines or lines[0].strip() != _MANAGED_MARKER:
        return False, None
    in_include = False
    for line in lines[1:]:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped.startswith(";"):
            continue
        if stripped.startswith("[") and stripped.endswith("]"):
            in_include = stripped.lower() == "[include]"
            continue
        if in_include and "=" in stripped:
            key, _, val = stripped.partition("=")
            if key.strip().lower() == "path":
                return True, _unquote_git_config_value(val)
    return True, ""


def _same_path(a: str | Path, b: str | Path) -> bool:
    try:
        return os.path.realpath(str(a)) == os.path.realpath(str(b))
    except OSError:
        return str(a) == str(b)


def _unwrap_base_system_config(
    base_system_config: str | None,
    *,
    target_path: Path | None = None,
) -> str:
    """Resolve the underlying non-managed system gitconfig path to include.

    - ``None`` -> ``/etc/gitconfig``.
    - ``""`` -> ``""`` (omit ``[include]``, matching Git's empty ``GIT_CONFIG_SYSTEM``).
    - Points to ``target_path`` or any h-mesh-managed gitconfig -> unwrap to its
      included non-managed target (or ``/etc/gitconfig`` if it does not exist
      yet or would loop), preventing self-include loops and cross-agent bleed.
    """
    if base_system_config is None:
        return DEFAULT_SYSTEM_GIT_CONFIG
    if "\n" in base_system_config or "\r" in base_system_config or "\0" in base_system_config:
        raise ValueError(f"invalid base_system_config path: {base_system_config!r}")
    if base_system_config == "":
        return ""

    current = os.path.abspath(os.path.expanduser(base_system_config))
    seen: set[str] = set()
    for _ in range(4):
        if current == "":
            return ""
        current = os.path.abspath(os.path.expanduser(current))
        real = os.path.realpath(current)
        if real in seen:
            return DEFAULT_SYSTEM_GIT_CONFIG
        seen.add(real)

        is_target = target_path is not None and _same_path(current, target_path)
        managed, inner = _read_managed_include_target(Path(current))
        if managed:
            if inner is None:
                return DEFAULT_SYSTEM_GIT_CONFIG
            if inner == "":
                return ""
            if target_path is not None and _same_path(inner, target_path):
                return DEFAULT_SYSTEM_GIT_CONFIG
            current = inner
            continue
        if is_target:
            return DEFAULT_SYSTEM_GIT_CONFIG
        return current
    return DEFAULT_SYSTEM_GIT_CONFIG


def render_agent_git_system_config(
    agent: str,
    *,
    base_system_config: str | None = DEFAULT_SYSTEM_GIT_CONFIG,
) -> str:
    """Render the fallback system gitconfig text for ``agent``."""
    name, email = default_agent_git_identity(agent)
    lines = [
        _MANAGED_MARKER,
        "[user]",
        f"\tname = {name}",
        f"\temail = {email}",
    ]
    include_target = DEFAULT_SYSTEM_GIT_CONFIG if base_system_config is None else base_system_config
    if include_target:
        lines.extend(
            [
                "[include]",
                f"\tpath = {_format_git_config_path(include_target)}",
            ]
        )
    return "\n".join(lines) + "\n"


def ensure_agent_git_system_config(
    tenant: str,
    agent: str,
    *,
    base_system_config: str | None = None,
) -> Path:
    """Atomically write ``state_dir() / tenant / "git" / f"{agent}.gitconfig"``."""
    valid_tenant = _validate_name("tenant", tenant)
    valid_agent, _ = default_agent_git_identity(agent)

    root = state_dir()
    tenant_dir = root / valid_tenant
    git_dir = tenant_dir / "git"
    config_path = git_dir / f"{valid_agent}.gitconfig"

    for candidate in (tenant_dir, git_dir, config_path):
        if candidate.is_symlink():
            raise ValueError(f"refusing to write git config through symlink: {candidate}")

    resolved_include = _unwrap_base_system_config(
        base_system_config,
        target_path=config_path,
    )
    content = render_agent_git_system_config(
        valid_agent,
        base_system_config=resolved_include,
    )

    git_dir.mkdir(parents=True, exist_ok=True)
    if git_dir.is_symlink() or config_path.is_symlink():
        raise ValueError(f"refusing to write git config through symlink: {config_path}")

    resolved_root = root.resolve()
    resolved_dir = git_dir.resolve()
    try:
        resolved_dir.relative_to(resolved_root)
    except ValueError:
        raise ValueError(f"git config directory escapes state_dir: {git_dir}") from None

    resolved_config = resolved_dir / f"{valid_agent}.gitconfig"
    if resolved_config.is_file():
        try:
            if resolved_config.read_text(encoding="utf-8") == content:
                return resolved_config
        except OSError:
            pass

    fd, tmp_name = tempfile.mkstemp(
        dir=str(resolved_dir),
        prefix=f".{valid_agent}.gitconfig.",
        suffix=".tmp",
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, resolved_config)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return resolved_config


def _is_git_env_true(value: str | None) -> bool:
    return value is not None and value.strip().lower() in _GIT_TRUE_VALUES


def git_identity_env(
    tenant: str,
    agent: str,
    *,
    base_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Return ``{"GIT_CONFIG_SYSTEM": ...}`` or ``{}`` when ``GIT_CONFIG_NOSYSTEM`` is truthy."""
    env = os.environ if base_env is None else base_env
    if _is_git_env_true(env.get("GIT_CONFIG_NOSYSTEM")):
        return {}
    base_system = env["GIT_CONFIG_SYSTEM"] if "GIT_CONFIG_SYSTEM" in env else None
    path = ensure_agent_git_system_config(
        tenant,
        agent,
        base_system_config=base_system,
    )
    return {"GIT_CONFIG_SYSTEM": str(path)}


def _is_managed_path_shape(path: Path) -> bool:
    """Return True if ``path`` sits at ``state_dir()/<tenant>/git/<agent>.gitconfig``."""
    try:
        rel = path.resolve(strict=False).relative_to(state_dir().resolve(strict=False))
    except (OSError, ValueError):
        return False
    parts = rel.parts
    if len(parts) != 3 or parts[1] != "git" or not parts[2].endswith(".gitconfig"):
        return False
    try:
        validate_segment(parts[0])
        validate_segment(parts[2][: -len(".gitconfig")])
    except KeyError:
        return False
    return True


def restore_unmanaged_git_config_system(
    base_env: Mapping[str, str] | None = None,
) -> tuple[bool, str | None]:
    """Strip an inherited h-mesh-managed ``GIT_CONFIG_SYSTEM`` without losing its base.

    Returns ``(changed, value)``:
    * ``(False, None)`` -- ``GIT_CONFIG_SYSTEM`` is absent, empty, or points to
      a non-managed file; caller should leave it untouched.
    * ``(True, None)`` -- ``GIT_CONFIG_SYSTEM`` pointed to a managed file whose
      underlying base is ``/etc/gitconfig``; caller should unset it.
    * ``(True, path_or_empty)`` -- ``GIT_CONFIG_SYSTEM`` pointed to a managed
      file wrapping an explicit caller ``GIT_CONFIG_SYSTEM`` (custom path or
      ``""``); caller should set ``GIT_CONFIG_SYSTEM`` to that value.
    """
    env = os.environ if base_env is None else base_env
    if "GIT_CONFIG_SYSTEM" not in env:
        return False, None
    raw = env["GIT_CONFIG_SYSTEM"]
    if not raw:
        return False, None
    candidate = Path(raw)
    managed, inner = _read_managed_include_target(candidate)
    if not managed:
        if _is_managed_path_shape(candidate):
            return True, None
        return False, None
    unwrapped = _unwrap_base_system_config(inner)
    if unwrapped == DEFAULT_SYSTEM_GIT_CONFIG:
        return True, None
    return True, unwrapped


def _clean_env_for_identity_check(base_env: Mapping[str, str] | None) -> dict[str, str]:
    env = dict(os.environ if base_env is None else base_env)
    changed, restored = restore_unmanaged_git_config_system(env)
    if changed:
        if restored is None:
            env.pop("GIT_CONFIG_SYSTEM", None)
        else:
            env["GIT_CONFIG_SYSTEM"] = restored
    return env


def _git_config_get(repo_path: Path, key: str, *, env: Mapping[str, str]) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo_path), "config", "--get", key],
        capture_output=True,
        text=True,
        env=dict(env),
        check=False,
    )
    if proc.returncode == 0:
        return proc.stdout.strip()
    if proc.returncode == 1:
        return ""
    detail = proc.stderr.strip() or proc.stdout.strip() or "unknown git config error"
    raise RuntimeError(f"git config --get {key} failed (exit {proc.returncode}): {detail}")


def configure_repo_git_identity_if_unset(
    repo_path: Path,
    agent: str,
    *,
    base_env: Mapping[str, str] | None = None,
) -> bool:
    """Seed repo-local ``user.name`` / ``user.email`` if no explicit identity exists.

    Checks explicit env vars (``GIT_AUTHOR_*`` / ``GIT_COMMITTER_*``) and Git
    config (system/global/local) with any h-mesh-managed ``GIT_CONFIG_SYSTEM``
    stripped so an outer agent's fallback never masks a missing human identity.
    Raises ``RuntimeError`` if reading or writing Git config fails (only Git
    exit code 1 is treated as an unset key). Returns ``True`` if at least one
    repo-local key was written.
    """
    name, email = default_agent_git_identity(agent)
    check_env = _clean_env_for_identity_check(base_env)

    has_name = bool(
        (check_env.get("GIT_AUTHOR_NAME") or "").strip()
        or (check_env.get("GIT_COMMITTER_NAME") or "").strip()
        or _git_config_get(repo_path, "user.name", env=check_env)
    )
    has_email = bool(
        (check_env.get("GIT_AUTHOR_EMAIL") or "").strip()
        or (check_env.get("GIT_COMMITTER_EMAIL") or "").strip()
        or _git_config_get(repo_path, "user.email", env=check_env)
    )

    wrote = False
    for key, value, already_set in (
        ("user.name", name, has_name),
        ("user.email", email, has_email),
    ):
        if already_set:
            continue
        proc = subprocess.run(
            ["git", "-C", str(repo_path), "config", "--local", key, value],
            capture_output=True,
            text=True,
            env=check_env,
            check=False,
        )
        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or "unknown git config error"
            raise RuntimeError(
                f"git config --local {key} failed (exit {proc.returncode}): {detail}"
            )
        wrote = True
    return wrote
