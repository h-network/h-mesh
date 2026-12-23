"""Thin isolated daemon launcher for ``h_ui.surfaces.telegram_office`` (``TELEGRAM_MODE=hui``).

Validates daemon identity, a single positive private chat ID, bot token shape,
backend URL/TLS invariants, loopback-only ``http://`` ``TELEGRAM_API_BASE``,
optional voice helper/directory pair, optional ``H_UI_OFFICE_PARTICIPANT``, and
optional ``H_UI_PATH``; constructs a narrow allowlisted child environment
(never leaking ``REDIS_URL``, provider credentials, or unrelated host env);
redirects stdin to ``/dev/null``; and replaces this process via ``os.execve`` so
PID and Linux ``/proc/<pid>/stat`` ``starttime`` remain intact for
``services.daemons`` lifecycle management.
"""

from __future__ import annotations

import ipaddress
import os
import re
import stat
import sys
from collections.abc import Mapping
from pathlib import Path
from urllib.parse import urlsplit

from core.keys import validate_segment
from core.logging import configure_logging
from core.registry import RELAY_PARTICIPANT
from lib.profile_env import has_symlink_component
from services.daemon_identity import require_daemon_identity
from services.telegram_headless import derive_api_url

TARGET_MODULE = "h_ui.surfaces.telegram_office"
_H_UI_EXEC_SNIPPET = (
    "import sys, runpy; "
    "sys.path.insert(0, sys.argv[1]); "
    "mod = sys.argv[2]; "
    "sys.argv = [mod]; "
    "runpy.run_module(mod, run_name='__main__', alter_sys=True)"
)
_POSITIVE_CHAT_ID_RE = re.compile(r"\A[1-9][0-9]{0,19}\Z")
_BOT_TOKEN_RE = re.compile(r"\A[1-9][0-9]{0,19}:[A-Za-z0-9_-]{8,128}\Z")
# Reserved/fixed participants other than "api" (which is explicitly allowed as
# the default H_UI_OFFICE_PARTICIPANT). Core key segments ("pod", "tenant",
# "agent", "all") and all-digit names are also refused by validate_segment().
_FORBIDDEN_OFFICE_PARTICIPANTS = frozenset({"host", RELAY_PARTICIPANT, "switch", "watchdog", "office"})


class HuiLaunchConfigError(ValueError):
    """Fail-closed, secret-free configuration error for ``services.telegram_hui``."""


def _has_control_or_newline(value: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)


def _has_unsafe_chars(value: str) -> bool:
    if any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in value):
        return True
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return True
    return False


def _is_loopback_host(host: str | None) -> bool:
    if not host:
        return False
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def validate_single_positive_chat_id(raw: str | None, *, env_name: str) -> str:
    """Validate one raw positive private chat ID (``^[1-9][0-9]{0,19}$``, no commas/whitespace)."""
    if not isinstance(raw, str) or _has_control_or_newline(raw) or not _POSITIVE_CHAT_ID_RE.fullmatch(raw):
        raise HuiLaunchConfigError(
            f"{env_name} must be a single positive private numeric chat ID "
            "(no commas, multiple IDs, whitespace, 0, or negative IDs)"
        )
    return raw


def validate_bot_token(raw: str | None) -> str:
    """Validate Telegram bot token shape without ever echoing the secret."""
    if not isinstance(raw, str) or _has_control_or_newline(raw):
        raise HuiLaunchConfigError("TELEGRAM_BOT_TOKEN must have valid single-line '<bot_id>:<secret>' shape")
    token = raw.strip(" ")
    if not token or not _BOT_TOKEN_RE.fullmatch(token):
        raise HuiLaunchConfigError("TELEGRAM_BOT_TOKEN must have valid '<bot_id>:<secret>' shape")
    return token


def validate_loopback_telegram_api_base(raw: str | None) -> str | None:
    """Validate optional ``TELEGRAM_API_BASE``; require loopback ``http://`` only."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must be a string URL")
    if _has_control_or_newline(raw) or not raw.isascii():
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must be an ASCII URL without whitespace or control characters")
    trimmed = raw.strip(" ")
    if not trimmed:
        return None
    if any(ch.isspace() for ch in trimmed):
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must not contain whitespace or control characters")
    try:
        parsed = urlsplit(trimmed)
        _ = parsed.port
    except ValueError:
        raise HuiLaunchConfigError("TELEGRAM_API_BASE is not a valid URL") from None
    if parsed.scheme != "http" or not parsed.hostname:
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must be a loopback http:// URL")
    if parsed.username is not None or parsed.password is not None:
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must not embed credentials")
    if parsed.query or parsed.fragment:
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must not include query or fragment")
    if not _is_loopback_host(parsed.hostname):
        raise HuiLaunchConfigError(
            "TELEGRAM_API_BASE must target a loopback host (127.0.0.1, ::1, or localhost)"
        )
    return trimmed.rstrip("/")


def validate_backend_url(url: str) -> tuple[str, bool]:
    """Validate resolved ``BACKEND_URL``; return ``(url, is_https)``.

    Accepts ``https://`` (any host) or loopback ``http://`` (``127.0.0.1``,
    ``::1``, ``localhost``) only.
    """
    if not isinstance(url, str) or _has_control_or_newline(url) or not url.isascii():
        raise HuiLaunchConfigError("BACKEND_URL must be a valid single-line ASCII URL")
    trimmed = url.strip(" ")
    if not trimmed or any(ch.isspace() for ch in trimmed):
        raise HuiLaunchConfigError("BACKEND_URL must be a valid single-line URL")
    try:
        parsed = urlsplit(trimmed)
        _ = parsed.port
    except ValueError:
        raise HuiLaunchConfigError("BACKEND_URL is not a valid URL") from None
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HuiLaunchConfigError("BACKEND_URL must use http:// or https:// with a host")
    if parsed.username is not None or parsed.password is not None:
        raise HuiLaunchConfigError("BACKEND_URL must not embed credentials")
    if parsed.scheme == "http" and not _is_loopback_host(parsed.hostname):
        raise HuiLaunchConfigError(
            "plaintext http:// BACKEND_URL is only permitted on loopback (127.0.0.1, ::1, localhost)"
        )
    return trimmed, parsed.scheme == "https"


def validate_h_ui_path(raw: str | None) -> str | None:
    """Validate optional ``H_UI_PATH``: absolute, non-symlink existing directory
    containing ``h_ui/surfaces/telegram_office/__main__.py``."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise HuiLaunchConfigError("H_UI_PATH must be a string path")
    trimmed = raw.strip()
    if not trimmed:
        return None
    if _has_control_or_newline(trimmed):
        raise HuiLaunchConfigError("H_UI_PATH must not contain control characters")
    if not os.path.isabs(trimmed):
        raise HuiLaunchConfigError("H_UI_PATH must be an absolute path")
    root = Path(trimmed)
    if ".." in root.parts:
        raise HuiLaunchConfigError("H_UI_PATH must not contain '..' segments")
    if has_symlink_component(root):
        raise HuiLaunchConfigError("H_UI_PATH must not be or traverse a symlink")
    try:
        root_st = os.lstat(root)
    except OSError as exc:
        raise HuiLaunchConfigError(f"H_UI_PATH does not exist or is unreadable: {exc.strerror or type(exc).__name__}") from None
    if not stat.S_ISDIR(root_st.st_mode):
        raise HuiLaunchConfigError("H_UI_PATH must be an existing directory")
    main_py = root / "h_ui" / "surfaces" / "telegram_office" / "__main__.py"
    if has_symlink_component(main_py):
        raise HuiLaunchConfigError("H_UI_PATH module tree must not contain symlinks")
    try:
        main_st = os.lstat(main_py)
    except OSError:
        raise HuiLaunchConfigError(
            "H_UI_PATH must contain h_ui/surfaces/telegram_office/__main__.py"
        ) from None
    if not stat.S_ISREG(main_st.st_mode):
        raise HuiLaunchConfigError(
            "H_UI_PATH h_ui/surfaces/telegram_office/__main__.py must be a regular file"
        )
    return str(root)


def validate_ca_file(raw: str | None, *, env_name: str = "API_CA_CERT") -> str | None:
    """Validate optional HTTPS CA bundle path: absolute, non-symlink, existing readable regular file."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise HuiLaunchConfigError(f"{env_name} must be a string path")
    if _has_control_or_newline(raw):
        raise HuiLaunchConfigError(f"{env_name} must be a single line without control characters")
    trimmed = raw.strip(" ")
    if not trimmed:
        return None
    if not os.path.isabs(trimmed):
        raise HuiLaunchConfigError(f"{env_name} must be an absolute path")
    path = Path(trimmed)
    if ".." in path.parts:
        raise HuiLaunchConfigError(f"{env_name} must not contain '..' segments")
    if has_symlink_component(path):
        raise HuiLaunchConfigError(f"{env_name} must not be or traverse a symlink")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    fd = -1
    try:
        fd = os.open(path, flags)
        st = os.fstat(fd)
    except OSError as exc:
        raise HuiLaunchConfigError(
            f"{env_name} must be an existing readable regular file ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
    if not stat.S_ISREG(st.st_mode):
        raise HuiLaunchConfigError(f"{env_name} must be a regular file")
    return str(path)


def validate_voice_env(env: Mapping[str, str]) -> tuple[str | None, str | None]:
    """Validate optional ``TELEGRAM_VOICE_HELPER`` and ``TELEGRAM_VOICE_DIR`` pair.

    Both variables must be set together or both omitted/empty. The helper must
    be an absolute, symlink-free, existing regular executable file; the voice
    directory must be an absolute, symlink-free, existing directory.
    """
    raw_helper = env.get("TELEGRAM_VOICE_HELPER")
    raw_dir = env.get("TELEGRAM_VOICE_DIR")

    if raw_helper is not None and not isinstance(raw_helper, str):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a string path")
    if raw_dir is not None and not isinstance(raw_dir, str):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be a string path")
    if raw_helper is not None and _has_unsafe_chars(raw_helper):
        raise HuiLaunchConfigError(
            "TELEGRAM_VOICE_HELPER must be a single-line UTF-8 path without control characters"
        )
    if raw_dir is not None and _has_unsafe_chars(raw_dir):
        raise HuiLaunchConfigError(
            "TELEGRAM_VOICE_DIR must be a single-line UTF-8 path without control characters"
        )

    helper_set = bool(raw_helper)
    dir_set = bool(raw_dir)
    if not helper_set and not dir_set:
        return None, None
    if helper_set != dir_set:
        raise HuiLaunchConfigError(
            "TELEGRAM_VOICE_HELPER and TELEGRAM_VOICE_DIR must both be set or both be unset"
        )

    assert raw_helper is not None and raw_dir is not None
    if not os.path.isabs(raw_helper):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be an absolute path")
    if raw_helper.endswith("/"):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a regular file")
    if ".." in raw_helper.split("/"):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must not contain '..' segments")
    helper_path = Path(raw_helper)
    if ".." in helper_path.parts:
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must not contain '..' segments")
    if has_symlink_component(helper_path):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must not be or traverse a symlink")
    try:
        helper_st = os.lstat(helper_path)
    except OSError as exc:
        raise HuiLaunchConfigError(
            f"TELEGRAM_VOICE_HELPER does not exist or is unreadable ({exc.strerror or type(exc).__name__})"
        ) from None
    if not stat.S_ISREG(helper_st.st_mode):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a regular file")
    if not (helper_st.st_mode & 0o111) or not os.access(helper_path, os.X_OK):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be an executable file")

    if not os.path.isabs(raw_dir):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be an absolute path")
    if ".." in raw_dir.split("/"):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must not contain '..' segments")
    dir_path = Path(raw_dir)
    if ".." in dir_path.parts:
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must not contain '..' segments")
    if has_symlink_component(dir_path):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must not be or traverse a symlink")
    try:
        dir_st = os.lstat(dir_path)
    except OSError as exc:
        raise HuiLaunchConfigError(
            f"TELEGRAM_VOICE_DIR does not exist or is unreadable ({exc.strerror or type(exc).__name__})"
        ) from None
    if not stat.S_ISDIR(dir_st.st_mode):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be an existing directory")

    return str(helper_path), str(dir_path)


def validate_office_participant(raw: str | None) -> str | None:
    """Validate optional ``H_UI_OFFICE_PARTICIPANT`` as a registry segment name.

    Allows ``api`` or any valid non-reserved registry segment name; refuses
    fixed/reserved participants other than ``api`` (``host``, ``relay``,
    ``switch``, ``watchdog``, ``office``, plus key segments ``pod``, ``tenant``,
    ``agent``, ``all`` and all-digit names). Unset or empty returns ``None``
    so the child defaults to ``api``.
    """
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str) or _has_unsafe_chars(raw):
        raise HuiLaunchConfigError("H_UI_OFFICE_PARTICIPANT must be a valid registry segment name")
    try:
        segment = validate_segment(raw)
    except KeyError:
        raise HuiLaunchConfigError(
            "H_UI_OFFICE_PARTICIPANT must be a valid registry segment name "
            "(lowercase a-z/0-9/hyphen, not all digits, and not reserved)"
        ) from None
    if segment in _FORBIDDEN_OFFICE_PARTICIPANTS:
        raise HuiLaunchConfigError(
            f"H_UI_OFFICE_PARTICIPANT cannot be reserved/fixed participant {segment!r}"
        )
    return segment


def _resolve_state_dir(env: Mapping[str, str]) -> Path:
    configured = (env.get("H_MESH_STATE_DIR") or "").strip()
    if configured:
        return Path(configured).expanduser()
    home = (env.get("HOME") or "").strip()
    if home:
        return Path(home) / ".h-mesh"
    return Path.home() / ".h-mesh"


def build_hui_env(env: Mapping[str, str], *, pod: str, tenant: str) -> dict[str, str]:
    """Build the minimal allowlisted environment for ``h_ui.surfaces.telegram_office``.

    Never copies ``REDIS_URL``, provider credentials, or arbitrary host variables.
    """
    bot_token = validate_bot_token(env.get("TELEGRAM_BOT_TOKEN"))

    raw_allowed_env = env.get("TELEGRAM_ALLOWED_CHAT_IDS")
    raw_chat_env = env.get("TELEGRAM_CHAT_ID")
    if raw_allowed_env is not None and raw_allowed_env != "":
        allowed_id = validate_single_positive_chat_id(raw_allowed_env, env_name="TELEGRAM_ALLOWED_CHAT_IDS")
    else:
        allowed_id = validate_single_positive_chat_id(raw_chat_env, env_name="TELEGRAM_CHAT_ID")

    raw_no_alert = env.get("NO_ALERT_PUSH")
    no_alert_push = isinstance(raw_no_alert, str) and raw_no_alert.strip(" ") == "1"

    raw_api_url = env.get("API_URL")
    raw_legacy_api_url = env.get("H_MESH_API_URL")
    if isinstance(raw_api_url, str) and _has_control_or_newline(raw_api_url):
        raise HuiLaunchConfigError("API_URL must be a valid single-line URL")
    if isinstance(raw_legacy_api_url, str) and _has_control_or_newline(raw_legacy_api_url):
        raise HuiLaunchConfigError("H_MESH_API_URL must be a valid single-line URL")
    backend_url, is_https = validate_backend_url(derive_api_url(env))

    raw_api_token = env.get("API_TOKEN")
    raw_legacy_token = env.get("H_MESH_API_TOKEN")
    if isinstance(raw_api_token, str) and _has_control_or_newline(raw_api_token):
        raise HuiLaunchConfigError("API_TOKEN must be a single line without control characters")
    if isinstance(raw_legacy_token, str) and _has_control_or_newline(raw_legacy_token):
        raise HuiLaunchConfigError("H_MESH_API_TOKEN must be a single line without control characters")
    backend_token = (raw_api_token or "").strip(" ") or (raw_legacy_token or "").strip(" ")
    if not backend_token:
        raise HuiLaunchConfigError("API_TOKEN (or H_MESH_API_TOKEN) is required for telegram_hui")

    ca_file: str | None = None
    if is_https:
        raw_ca = env.get("API_CA_CERT")
        raw_legacy_ca = env.get("H_MESH_CA_CERT")
        if raw_ca is not None and raw_ca != "":
            ca_file = validate_ca_file(raw_ca, env_name="API_CA_CERT")
        elif raw_legacy_ca is not None and raw_legacy_ca != "":
            ca_file = validate_ca_file(raw_legacy_ca, env_name="H_MESH_CA_CERT")

    api_base = validate_loopback_telegram_api_base(env.get("TELEGRAM_API_BASE"))
    voice_helper, voice_dir = validate_voice_env(env)
    office_participant = validate_office_participant(env.get("H_UI_OFFICE_PARTICIPANT"))

    xdg_state_home = _resolve_state_dir(env) / tenant / "h-ui-state"

    child: dict[str, str] = {}
    for passthrough in ("PATH", "HOME", "LANG"):
        val = env.get(passthrough)
        if val is not None and val != "":
            child[passthrough] = val

    child["XDG_STATE_HOME"] = str(xdg_state_home)
    child["BACKEND_URL"] = backend_url
    child["BACKEND_TOKEN"] = backend_token
    child["BACKEND_KIND"] = "mesh"
    if ca_file is not None:
        child["BACKEND_CA_FILE"] = ca_file
    child["TELEGRAM_BOT_TOKEN"] = bot_token
    child["TELEGRAM_ALLOWED_CHAT_IDS"] = allowed_id
    child["H_UI_OFFICE_ALERT_PUSH"] = "0" if no_alert_push else "1"
    if api_base is not None:
        child["TELEGRAM_API_BASE"] = api_base
    if voice_helper is not None and voice_dir is not None:
        child["TELEGRAM_VOICE_HELPER"] = voice_helper
        child["TELEGRAM_VOICE_DIR"] = voice_dir
    if office_participant is not None:
        child["H_UI_OFFICE_PARTICIPANT"] = office_participant
    child["H_UI_SCOPE"] = f"{pod}/{tenant}"
    return child


def build_hui_argv(env: Mapping[str, str], *, python_executable: str | None = None) -> list[str]:
    """Build isolated ``python -I -u ...`` exec argv for ``h_ui.surfaces.telegram_office``."""
    exe = python_executable or sys.executable
    h_ui_path = validate_h_ui_path(env.get("H_UI_PATH"))
    if h_ui_path is not None:
        return [exe, "-I", "-u", "-c", _H_UI_EXEC_SNIPPET, h_ui_path, TARGET_MODULE]
    return [exe, "-I", "-u", "-m", TARGET_MODULE]


def _ensure_state_home(path: Path) -> None:
    if has_symlink_component(path):
        raise HuiLaunchConfigError("XDG_STATE_HOME must not be or traverse a symlink")
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, 0o700)


def _redirect_stdin_to_devnull() -> None:
    devnull_fd = os.open(os.devnull, os.O_RDONLY)
    try:
        if devnull_fd != 0:
            os.dup2(devnull_fd, 0)
    finally:
        if devnull_fd != 0:
            os.close(devnull_fd)


def main() -> None:
    pod, tenant = require_daemon_identity()
    configure_logging()
    try:
        child_env = build_hui_env(os.environ, pod=pod, tenant=tenant)
        argv = build_hui_argv(os.environ)
        _ensure_state_home(Path(child_env["XDG_STATE_HOME"]))
    except HuiLaunchConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(2) from None
    except OSError as exc:
        print(f"error: could not prepare h-ui state directory: {exc.strerror or type(exc).__name__}", file=sys.stderr)
        raise SystemExit(2) from None

    _redirect_stdin_to_devnull()
    os.execve(argv[0], argv, child_env)


if __name__ == "__main__":
    main()
