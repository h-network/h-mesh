"""Account profile -> Claude/Codex/Grok config-dir, discovery, and credential env resolution.

A hired tmux agent's window environment (``modules/tmux/ops.py::window_env``),
a one-shot headless port invocation (``modules/headless/port.py``), and an
OpenShell sandbox execution (``modules/openshell/port.py``) share this mapping
from an account profile to ``AGENT_ACCOUNT`` (for validated ``h-agent`` named
private accounts without conflicting env vars) or ``CLAUDE_CONFIG_DIR`` /
``CODEX_HOME`` / ``GROK_HOME`` plus an optional profile-scoped OAuth token.

Callers that inspect, list, or seed on-disk CLI config/state/history also share
:func:`private_account_dir`, :func:`cli_config_dir`, :func:`claude_state_path`,
and :func:`list_cli_accounts` so both legacy ``~/.<cli>`` / ``~/.<cli>-<name>``
layouts and ``h-agent``'s private account layout
(``${XDG_CONFIG_HOME:-~/.config}/h-agent/accounts/<cli>/<account>``) resolve
identically everywhere.
"""

from collections.abc import Mapping
import os
from pathlib import Path
import re
import stat

_SUPPORTED_CLIS = frozenset({"claude", "codex", "grok"})
# Matches upstream h-agent's h_agent_account.py account name contract.
_ACCOUNT_NAME_RE = re.compile(r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}$")
# Matches upstream h-agent's per-CLI conflict sets (h-app/h-agent:724-733,772-779)
# plus cross-CLI config/token/provider scrubs that must never coexist with AGENT_ACCOUNT.
_COMMON_AGENT_ACCOUNT_CONFLICT_VARS: tuple[str, ...] = (
    "CLAUDE_CONFIG_DIR",
    "CODEX_HOME",
    "GROK_HOME",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "AGENT_PROVIDER_URL",
)
_AGENT_ACCOUNT_CONFLICT_VARS: dict[str, tuple[str, ...]] = {
    "claude": (
        *_COMMON_AGENT_ACCOUNT_CONFLICT_VARS,
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_BASE_URL",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
        "CLAUDE_CODE_USE_FOUNDRY",
    ),
    "codex": (
        *_COMMON_AGENT_ACCOUNT_CONFLICT_VARS,
        "OPENAI_API_KEY",
        "OPENAI_BASE_URL",
        "CODEX_API_KEY",
    ),
    "grok": (
        *_COMMON_AGENT_ACCOUNT_CONFLICT_VARS,
        "XAI_API_KEY",
        "XAI_BASE_URL",
        "GROK_API_KEY",
        "GROK_AUTH_PATH",
        "GROK_AUTH_PROVIDER_COMMAND",
        "GROK_MODELS_BASE_URL",
        "GROK_MODELS_LIST_URL",
    ),
}


_UNRELATED_CLI_ENV_VARS: dict[str, tuple[str, ...]] = {
    "claude": ("CODEX_HOME", "GROK_HOME"),
    "codex": ("CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN", "GROK_HOME"),
    "grok": ("CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN", "CODEX_HOME"),
    "agy": ("CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN", "CODEX_HOME", "GROK_HOME"),
}
_SAFE_ENV_VAR_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def is_default_profile(profile: str | None) -> bool:
    """Return True when ``profile`` selects the default account (None, '', or 'default')."""
    return not profile or profile == "default"


def is_valid_account_name(name: object) -> bool:
    """Return True iff ``name`` is a valid h-agent account identifier (no '..')."""
    return isinstance(name, str) and bool(_ACCOUNT_NAME_RE.fullmatch(name)) and ".." not in name


def _valid_xdg_config_home(raw: str | None) -> Path | None:
    if not isinstance(raw, str) or not raw:
        return None
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw):
        return None
    if not os.path.isabs(raw):
        return None
    candidate = Path(raw)
    if ".." in candidate.parts:
        return None
    return candidate


def has_symlink_component(path: Path) -> bool:
    """Return True if ``path`` or any of its existing parent components is a symlink
    or cannot be safely inspected (e.g. EACCES or ENAMETOOLONG)."""
    cur = Path(path.anchor) if path.anchor else Path(".")
    for part in path.parts:
        if part == path.anchor:
            continue
        cur = cur / part
        try:
            if cur.is_symlink():
                return True
        except OSError:
            return True
    return False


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


def effective_xdg_config_home(
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Return the validated effective XDG config root (``XDG_CONFIG_HOME`` if valid, else ``<home>/.config``)."""
    _home, xdg_base = _resolve_home_and_xdg(home_dir=home_dir, environ=environ)
    return xdg_base


def agent_account_conflict_vars(cli: str | None) -> tuple[str, ...]:
    """Return env vars upstream ``h-agent`` rejects alongside a named ``AGENT_ACCOUNT``."""
    if cli in _AGENT_ACCOUNT_CONFLICT_VARS:
        return _AGENT_ACCOUNT_CONFLICT_VARS[cli]
    seen: list[str] = []
    for group in _AGENT_ACCOUNT_CONFLICT_VARS.values():
        for var in group:
            if var not in seen:
                seen.append(var)
    return tuple(seen)


def unrelated_cli_env_vars(cli: str | None) -> tuple[str, ...]:
    """Return other CLIs' config-dir and token env vars to scrub when launching ``cli``.

    Returns ``()`` when ``cli is None`` (or unrecognized) to preserve backward
    compatibility for CLI-agnostic callers.
    """
    if cli in _UNRELATED_CLI_ENV_VARS:
        return _UNRELATED_CLI_ENV_VARS[cli]
    return ()


def claude_oauth_token_vars_to_scrub(
    cli: str | None,
    profile: str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> tuple[str, ...]:
    """Return ``CLAUDE_OAUTH_TOKEN_*`` daemon input vars to scrub for non-Claude CLIs.

    For ``cli`` in ``("codex", "grok", "agy")``: always includes
    ``CLAUDE_OAUTH_TOKEN_DEFAULT``, plus ``CLAUDE_OAUTH_TOKEN_<PROFILE>`` when
    a named profile yields a valid env identifier, plus any ``CLAUDE_OAUTH_TOKEN_*``
    keys currently present in ``environ``. Returns ``()`` for ``claude`` and ``None``.
    """
    if cli not in ("codex", "grok", "agy"):
        return ()
    env_src = os.environ if environ is None else environ
    result: list[str] = ["CLAUDE_OAUTH_TOKEN_DEFAULT"]
    if not is_default_profile(profile) and is_valid_account_name(profile):
        cand = f"CLAUDE_OAUTH_TOKEN_{profile.upper().replace('-', '_')}"
        if _SAFE_ENV_VAR_RE.fullmatch(cand) and cand not in result:
            result.append(cand)
    for key in sorted(env_src):
        if key.startswith("CLAUDE_OAUTH_TOKEN_") and _SAFE_ENV_VAR_RE.fullmatch(key) and key not in result:
            result.append(key)
    return tuple(result)


def _validate_private_cli_root(xdg_base: Path, cli: str) -> Path | None:
    """Validate ``<xdg_base>/h-agent/accounts/<cli>`` security invariants and return it."""
    if cli not in _SUPPORTED_CLIS:
        return None
    h_agent_dir = xdg_base / "h-agent"
    accounts_dir = h_agent_dir / "accounts"
    cli_dir = accounts_dir / cli
    if has_symlink_component(cli_dir):
        return None
    euid = os.geteuid()
    for directory in (xdg_base, h_agent_dir):
        try:
            st = os.lstat(directory)
        except OSError:
            return None
        if not stat.S_ISDIR(st.st_mode):
            return None
        if st.st_uid != euid or (stat.S_IMODE(st.st_mode) & 0o022) != 0:
            return None
    for directory in (accounts_dir, cli_dir):
        try:
            st = os.lstat(directory)
        except OSError:
            return None
        if not stat.S_ISDIR(st.st_mode):
            return None
        if st.st_uid != euid or stat.S_IMODE(st.st_mode) != 0o700:
            return None
    return cli_dir


def _is_real_private_dir(xdg_base: Path, cli: str, account: str = "default") -> Path | None:
    """Return ``<xdg_base>/h-agent/accounts/<cli>/<account>`` only when it exists
    as a real directory matching upstream h-agent's security invariants:

    - ``account`` matches ``^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}$`` without ``..``;
    - no symlink at ``xdg_base``, any of its parents (including ``~/.config``),
      or any component under it;
    - ``xdg_base`` and ``<xdg_base>/h-agent`` are real directories owned by
      ``os.geteuid()`` and not group/other-writable (``st_mode & 0o022 == 0``);
    - ``accounts``, ``accounts/<cli>``, and ``accounts/<cli>/<account>`` are real
      directories owned by ``os.geteuid()`` with exact mode ``0o700``.
    """
    if not is_valid_account_name(account):
        return None
    cli_dir = _validate_private_cli_root(xdg_base, cli)
    if cli_dir is None:
        return None
    target = cli_dir / account
    try:
        st = os.lstat(target)
    except OSError:
        return None
    if not stat.S_ISDIR(st.st_mode):
        return None
    if st.st_uid != os.geteuid() or stat.S_IMODE(st.st_mode) != 0o700:
        return None
    return target


def private_account_dir(
    cli: str,
    account: str | None = None,
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path | None:
    """Return ``h-agent``'s validated private dir for ``(cli, account)`` if active, else ``None``."""
    if cli not in _SUPPORTED_CLIS:
        raise ValueError(f"unsupported cli: {cli!r}")
    acct = "default" if is_default_profile(account) else account
    if not is_valid_account_name(acct):
        return None
    _home, xdg_base = _resolve_home_and_xdg(home_dir=home_dir, environ=environ)
    return _is_real_private_dir(xdg_base, cli, acct)


def private_default_dir(
    cli: str,
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path | None:
    """Return ``h-agent``'s validated private default dir for ``cli`` if active, else ``None``."""
    return private_account_dir(cli, "default", home_dir=home_dir, environ=environ)


def list_cli_accounts(
    cli: str,
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> list[str]:
    """Return sorted, deduplicated account names for ``cli`` with ``"default"`` first.

    Pure, read-only, symlink-safe: never reads credentials or spawns a subprocess.
    - ``agy``: always ``["default"]`` (native default only in ``h-agent``).
    - ``claude`` / ``codex`` / ``grok``: combines validated euid-owned ``0700``
      non-symlink subdirectories under ``<xdg>/h-agent/accounts/<cli>/`` and
      non-symlink legacy ``<home>/.<cli>-<name>`` directories.
    """
    if cli == "agy":
        return ["default"]
    if cli not in _SUPPORTED_CLIS:
        raise ValueError(f"unsupported cli: {cli!r}")

    home, xdg_base = _resolve_home_and_xdg(home_dir=home_dir, environ=environ)
    found: set[str] = set()
    euid = os.geteuid()

    cli_dir = _validate_private_cli_root(xdg_base, cli)
    if cli_dir is not None:
        try:
            with os.scandir(cli_dir) as it:
                for entry in it:
                    name = entry.name
                    if name == "default" or not is_valid_account_name(name):
                        continue
                    try:
                        if entry.is_symlink():
                            continue
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISDIR(st.st_mode) and st.st_uid == euid and stat.S_IMODE(st.st_mode) == 0o700:
                        found.add(name)
        except OSError:
            pass

    legacy_prefix = f".{cli}-"
    if not has_symlink_component(home):
        try:
            with os.scandir(home) as it:
                for entry in it:
                    if not entry.name.startswith(legacy_prefix):
                        continue
                    name = entry.name[len(legacy_prefix):]
                    if name == "default" or not is_valid_account_name(name):
                        continue
                    try:
                        if entry.is_symlink():
                            continue
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if stat.S_ISDIR(st.st_mode):
                        found.add(name)
        except OSError:
            pass

    return ["default", *sorted(found)]


def cli_config_dir(
    cli: str,
    profile: str | None = None,
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve the on-disk config directory for ``cli`` and ``profile``.

    Both the default account (``None``, ``""``, or ``"default"``) and named
    accounts prefer ``h-agent``'s validated private directory
    ``<xdg_base>/h-agent/accounts/<cli>/<account>`` when present and safe,
    falling back seamlessly to legacy ``<home>/.<cli>`` (default) or
    ``<home>/.<cli>-<profile>`` (named).
    """
    if cli not in _SUPPORTED_CLIS:
        raise ValueError(f"unsupported cli: {cli!r}")
    home, xdg_base = _resolve_home_and_xdg(home_dir=home_dir, environ=environ)
    acct = "default" if is_default_profile(profile) else profile
    if is_valid_account_name(acct):
        private_dir = _is_real_private_dir(xdg_base, cli, acct)
        if private_dir is not None:
            return private_dir
    if is_default_profile(profile):
        return home / f".{cli}"
    return home / f".{cli}-{profile}"


def claude_state_path(
    profile: str | None = None,
    *,
    home_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve Claude's onboarding/trust state file (``.claude.json``).

    Named profiles (private or legacy) and ``h-agent``'s private default account
    store state inside their own config directory at ``<config_dir>/.claude.json``.
    Legacy default accounts store it directly in ``<home>/.claude.json``.
    """
    home, xdg_base = _resolve_home_and_xdg(home_dir=home_dir, environ=environ)
    acct = "default" if is_default_profile(profile) else profile
    if is_valid_account_name(acct):
        private_dir = _is_real_private_dir(xdg_base, "claude", acct)
        if private_dir is not None:
            return private_dir / ".claude.json"
    if is_default_profile(profile):
        return home / ".claude.json"
    return home / f".claude-{profile}" / ".claude.json"


def resolve_claude_profile_env(
    profile: str | None,
    *,
    home_dir: str | None = None,
    cli: str | None = None,
    has_local_provider: bool = False,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Resolve the conflict-free env vars an account profile contributes.

    Upstream ``h-agent`` refuses ``AGENT_ACCOUNT=<name>`` if any of
    ``CLAUDE_CONFIG_DIR``/``CODEX_HOME``/``GROK_HOME``, ``CLAUDE_CODE_OAUTH_TOKEN``,
    or ``AGENT_PROVIDER_URL`` is also set.

    - Default account (``None``, ``""``, ``"default"``): omits ``AGENT_ACCOUNT``
      and config-dir overrides, returning ``CLAUDE_CODE_OAUTH_TOKEN`` only when
      ``cli in (None, "claude")`` and ``CLAUDE_OAUTH_TOKEN_DEFAULT`` is non-empty.
    - ``cli == "agy"``: always returns ``{}`` (native default only).
    - Named private account (``cli`` in ``claude|codex|grok``, validated
      :func:`private_account_dir` exists, ``not has_local_provider``, and no
      explicit ``CLAUDE_OAUTH_TOKEN_<PROFILE>`` override for ``claude``): returns
      ``{"AGENT_ACCOUNT": profile}`` ONLY so ``h-agent`` uses its native private
      account directory and ``.h-agent-token``.
    - Otherwise (legacy ``~/.<cli>-<profile>``, ``has_local_provider=True``, or
      explicit ``CLAUDE_OAUTH_TOKEN_<PROFILE>``): omits ``AGENT_ACCOUNT`` and
      scopes config-dir overrides strictly to ``cli`` (``CLAUDE_CONFIG_DIR`` +
      optional ``CLAUDE_CODE_OAUTH_TOKEN`` for ``claude``; ``CODEX_HOME`` only
      for ``codex``; ``GROK_HOME`` only for ``grok``; or backward-compatible
      ``CLAUDE_CONFIG_DIR`` + ``CODEX_HOME`` + optional token when ``cli is None``).
    """
    if cli == "agy":
        return {}

    env_src = os.environ if environ is None else environ
    token_suffix = "DEFAULT" if is_default_profile(profile) else profile.upper().replace("-", "_")
    token = env_src.get(f"CLAUDE_OAUTH_TOKEN_{token_suffix}")

    if is_default_profile(profile):
        if cli in (None, "claude") and token:
            return {"CLAUDE_CODE_OAUTH_TOKEN": token}
        return {}

    claude_token_override = bool(token) if cli in (None, "claude") else False

    if (
        cli in _SUPPORTED_CLIS
        and not has_local_provider
        and not claude_token_override
        and private_account_dir(cli, profile, home_dir=home_dir, environ=environ) is not None
    ):
        return {"AGENT_ACCOUNT": profile}

    if cli == "claude":
        env: dict[str, str] = {
            "CLAUDE_CONFIG_DIR": str(cli_config_dir("claude", profile, home_dir=home_dir, environ=environ)),
        }
        if token:
            env["CLAUDE_CODE_OAUTH_TOKEN"] = token
        return env
    if cli == "codex":
        return {
            "CODEX_HOME": str(cli_config_dir("codex", profile, home_dir=home_dir, environ=environ)),
        }
    if cli == "grok":
        return {
            "GROK_HOME": str(cli_config_dir("grok", profile, home_dir=home_dir, environ=environ)),
        }
    if cli is None:
        env = {
            "CLAUDE_CONFIG_DIR": str(cli_config_dir("claude", profile, home_dir=home_dir, environ=environ)),
            "CODEX_HOME": str(cli_config_dir("codex", profile, home_dir=home_dir, environ=environ)),
        }
        if token:
            env["CLAUDE_CODE_OAUTH_TOKEN"] = token
        return env
    return {}
