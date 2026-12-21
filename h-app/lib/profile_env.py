"""Account profile -> Claude/Codex/Grok config-dir and credential env resolution.

A hired tmux agent's window environment (``modules/tmux/ops.py::window_env``)
and a one-shot headless port invocation (``modules/headless/port.py``) both need the
same mapping from an account profile to ``CLAUDE_CONFIG_DIR``/``CODEX_HOME``
and a profile-scoped OAuth token. Callers that inspect or seed on-disk CLI
config/state/history also share :func:`cli_config_dir` and
:func:`claude_state_path` so both legacy ``~/.<cli>`` layouts and ``h-agent``'s
private default layout (``${XDG_CONFIG_HOME:-~/.config}/h-agent/accounts/<cli>/default``)
resolve identically everywhere.
"""

from collections.abc import Mapping
import os
from pathlib import Path

_SUPPORTED_CLIS = frozenset({"claude", "codex", "grok"})


def _valid_xdg_config_home(raw: str | None) -> Path | None:
    if not isinstance(raw, str) or not raw:
        return None
    if any(ch in raw for ch in ("\x00", "\n", "\r")):
        return None
    if not os.path.isabs(raw):
        return None
    candidate = Path(raw)
    if ".." in candidate.parts:
        return None
    return candidate


def _resolve_home_and_xdg(
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> tuple[Path, Path]:
    env = os.environ if environ is None else environ
    if home_dir is None:
        home = Path(env.get("HOME") or os.path.expanduser("~"))
        honor_xdg = True
    else:
        home = Path(home_dir)
        if environ is not None:
            honor_xdg = True
        else:
            actual_home = os.environ.get("HOME")
            honor_xdg = bool(
                actual_home
                and os.path.normpath(str(home)) == os.path.normpath(actual_home)
            )
    xdg_base = _valid_xdg_config_home(env.get("XDG_CONFIG_HOME")) if honor_xdg else None
    if xdg_base is None:
        xdg_base = home / ".config"
    return home, xdg_base


def _is_real_private_dir(xdg_base: Path, cli: str) -> Path | None:
    """Return ``<xdg_base>/h-agent/accounts/<cli>/default`` if it exists as a
    real directory (with no symlink along the ``h-agent/accounts/<cli>/default``
    suffix), else ``None``."""
    cur = xdg_base
    for part in ("h-agent", "accounts", cli, "default"):
        cur = cur / part
        if cur.is_symlink() or not cur.is_dir():
            return None
    return cur


def cli_config_dir(
    cli: str,
    profile: str | None = None,
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve the on-disk config directory for ``cli`` and ``profile``.

    Named profiles (any non-empty ``profile`` other than ``"default"``) always
    resolve to ``<home>/.<cli>-<profile>``.

    The default account (``None``, ``""``, or ``"default"``) prefers ``h-agent``'s
    private default directory ``<xdg_base>/h-agent/accounts/<cli>/default`` when
    it exists as a real non-symlink directory, and otherwise falls back to the
    legacy ``<home>/.<cli>`` directory.
    """
    if cli not in _SUPPORTED_CLIS:
        raise ValueError(f"unsupported cli: {cli!r}")
    home, xdg_base = _resolve_home_and_xdg(home_dir=home_dir, environ=environ)
    if profile and profile != "default":
        return home / f".{cli}-{profile}"
    private_dir = _is_real_private_dir(xdg_base, cli)
    if private_dir is not None:
        return private_dir
    return home / f".{cli}"


def claude_state_path(
    profile: str | None = None,
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve Claude's onboarding/trust state file (``.claude.json``).

    Named profiles and ``h-agent``'s private default account store state inside
    their own ``CLAUDE_CONFIG_DIR`` at ``<config_dir>/.claude.json``. Legacy
    default accounts store it directly in ``<home>/.claude.json``.
    """
    home, xdg_base = _resolve_home_and_xdg(home_dir=home_dir, environ=environ)
    if profile and profile != "default":
        return home / f".claude-{profile}" / ".claude.json"
    private_dir = _is_real_private_dir(xdg_base, "claude")
    if private_dir is not None:
        return private_dir / ".claude.json"
    return home / ".claude.json"


def resolve_claude_profile_env(
    profile: str | None, *, home_dir: str | None = None
) -> dict[str, str]:
    """Resolve the env vars an account profile contributes for claude/codex.

    ``CLAUDE_CONFIG_DIR``/``CODEX_HOME`` only appear when a profile is named:
    an unprofiled/default agent reads ``~/.claude``/``~/.codex`` (or h-agent's
    private default account dir) directly, so no override belongs in its env.

    ``CLAUDE_CODE_OAUTH_TOKEN`` is looked up under
    ``CLAUDE_OAUTH_TOKEN_<PROFILE-OR-DEFAULT>`` in this process's own
    environment regardless of whether a profile was named -- an unprofiled
    caller still resolves against ``CLAUDE_OAUTH_TOKEN_DEFAULT``, the token
    for the "default" account every hire without an explicit ``--profile``
    already uses implicitly.

    Absent is not empty: a missing token means the key is omitted from the
    returned dict entirely, never set to ``""`` -- an empty string would look
    to the CLI/SDK like a credential that fails, not like no credential.
    """
    home_dir = home_dir or os.environ.get("HOME", os.path.expanduser("~"))
    env: dict[str, str] = {}
    if profile:
        env["CLAUDE_CONFIG_DIR"] = f"{home_dir}/.claude-{profile}"
        env["CODEX_HOME"] = f"{home_dir}/.codex-{profile}"
    token = os.environ.get(
        f"CLAUDE_OAUTH_TOKEN_{(profile or 'default').upper().replace('-', '_')}"
    )
    if token:
        env["CLAUDE_CODE_OAUTH_TOKEN"] = token
    return env
