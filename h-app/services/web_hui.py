"""Isolated supervised daemon launcher for ``h_ui.surfaces.web`` (``WEB_MODE=hui``).

Validates daemon identity, loopback-only ``H_UI_WEB_BIND`` and ``BACKEND_URL``,
``BACKEND_TOKEN``, optional ``H_UI_WEB_OFFICE_LEAD``, and optional ``H_UI_PATH``;
generates a fresh per-launch ``H_UI_WEB_LAUNCH_TOKEN``; builds a strict
allowlisted child environment (never leaking ``REDIS_URL``, provider secrets,
or unrelated host env); spawns ``h_ui.surfaces.web`` via ``python -I -u``;
waits for exact ``READY\\n`` on stdout within a bounded timeout; atomically
publishes the one-time launch link to ``<run_dir>/web-hui.link`` (mode ``0600``,
never logged); forwards ``SIGTERM``/``SIGINT`` cleanly to the child; and removes
its owned link file on shutdown or child exit.
"""

from __future__ import annotations

import errno
import http.client
import ipaddress
import json
import math
import os
import re
import secrets
import select
import signal
import ssl
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit

from core.keys import validate_segment
from core.logging import configure_logging
from lib.tls_context import TlsConfigError, build_context
from services.daemon_identity import require_daemon_identity
from services.tenant_config import tenant_env_path

TARGET_MODULE = "h_ui.surfaces.web"
DEFAULT_WEB_BIND = "127.0.0.1:8787"
LINK_FILENAME = "web-hui.link"
STATUS_FILENAME = "web-hui.status"
LINK_TTL_SECONDS = 120.0
READY_TIMEOUT_SECONDS = 30.0
DEFAULT_BACKEND_WAIT_SECONDS = 30.0
BACKEND_POLL_INTERVAL_SECONDS = 0.25
BACKEND_PROBE_TIMEOUT_SECONDS = 2.0
_MAX_BACKEND_WAIT_SECONDS = 300.0
CHILD_STOP_TIMEOUT_SECONDS = 10.0
STDERR_TAIL_MAX_BYTES = 2048
_MAX_STATUS_BYTES = 2048
_MAX_STATUS_REASON_CHARS = 240
_STATUS_STATES = frozenset({"starting", "ready", "degraded"})
DEFAULT_BACKOFF_SCHEDULE: tuple[float, ...] = (2.0, 4.0, 8.0, 16.0, 30.0)
_BACKOFF_RESET_UPTIME_SECONDS = 30.0
_READY_LINE = b"READY\n"
_MAX_READY_BYTES = 64
_MAX_TENANT_ENV_BYTES = 256 * 1024
_LAUNCH_FRAGMENT_RE = re.compile(r"(#?\blaunch=)[^\s'\"&;#]+")
_BEARER_HEADER_RE = re.compile(r"(?i)(authorization\s*:\s*bearer\s+)\S+")
_H_UI_EXEC_SNIPPET = (
    "import sys, runpy; "
    "sys.path.insert(0, sys.argv[1]); "
    "mod = sys.argv[2]; "
    "sys.argv = [mod]; "
    "runpy.run_module(mod, run_name='__main__', alter_sys=True)"
)

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_PORT_RE = re.compile(r"\A[1-9][0-9]{0,4}\Z")
_OFFICE_LEAD_RE = re.compile(r"\A[a-z0-9][a-z0-9-]{0,62}\Z")
_LAUNCH_TOKEN_RE = re.compile(r"\A[A-Za-z0-9_-]{32,256}\Z")

OPTIONAL_WEB_HUI_ENV_KEYS: tuple[str, ...] = (
    "WEB_MODE",
    "H_UI_WEB_BIND",
    "H_UI_PATH",
    "H_UI_WEB_OFFICE_LEAD",
    "WEB_BACKEND_URL",
    "API_INTERNAL_HTTP_PORT",
)

_O_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_O_DIR_WALK = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0) | _O_CLOEXEC
_O_DIR_OPEN = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0) | _O_CLOEXEC
_O_REG_OPEN = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | _O_CLOEXEC


class WebHuiConfigError(ValueError):
    """Fail-closed, secret-free configuration error for ``services.web_hui``."""


def _close_fd(fd: int) -> None:
    try:
        os.close(fd)
    except OSError:
        pass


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
    return bool(host) and host.lower() in _LOOPBACK_HOSTS


def _parse_port(raw_port: str, *, label: str) -> int:
    if not _PORT_RE.fullmatch(raw_port):
        raise WebHuiConfigError(f"{label} port must be an integer between 1 and 65535")
    port = int(raw_port, 10)
    if not (1 <= port <= 65535):
        raise WebHuiConfigError(f"{label} port must be an integer between 1 and 65535")
    return port


def validate_web_bind(raw: str | None) -> tuple[str, str, int]:
    """Validate ``H_UI_WEB_BIND`` as loopback-only ``<host>:<port>``.

    Accepts ``127.0.0.1:<port>``, ``localhost:<port>``, or ``[::1]:<port>``
    with port ``1-65535``. Empty/unset defaults to ``127.0.0.1:8787``.
    Returns ``(canonical_bind, host, port)``.
    """
    if raw is None or raw == "":
        return DEFAULT_WEB_BIND, "127.0.0.1", 8787
    if not isinstance(raw, str):
        raise WebHuiConfigError("H_UI_WEB_BIND must be a string '<host>:<port>'")
    if (
        not raw.isascii()
        or _has_control_or_newline(raw)
        or any(ch.isspace() for ch in raw)
        or raw != raw.strip()
    ):
        raise WebHuiConfigError("H_UI_WEB_BIND must be an ASCII '<host>:<port>' without whitespace or control chars")
    if any(ch in raw for ch in ("/", "?", "#", "@")):
        raise WebHuiConfigError("H_UI_WEB_BIND must be '<host>:<port>' (no scheme, path, query, fragment, or userinfo)")

    if raw.startswith("["):
        end_bracket = raw.find("]")
        if end_bracket <= 1 or end_bracket + 2 > len(raw) or raw[end_bracket + 1] != ":":
            raise WebHuiConfigError("H_UI_WEB_BIND IPv6 form must be '[::1]:<port>'")
        host = raw[1:end_bracket].lower()
        port_str = raw[end_bracket + 2:]
        if host != "::1":
            raise WebHuiConfigError("H_UI_WEB_BIND must bind a loopback host (127.0.0.1, localhost, or [::1])")
        port = _parse_port(port_str, label="H_UI_WEB_BIND")
        return f"[::1]:{port}", "::1", port

    if raw.count(":") != 1:
        raise WebHuiConfigError("H_UI_WEB_BIND must be '127.0.0.1:<port>', 'localhost:<port>', or '[::1]:<port>'")
    host_raw, port_str = raw.split(":", 1)
    host = host_raw.lower()
    if host not in ("127.0.0.1", "localhost"):
        raise WebHuiConfigError("H_UI_WEB_BIND must bind a loopback host (127.0.0.1, localhost, or [::1])")
    port = _parse_port(port_str, label="H_UI_WEB_BIND")
    return f"{host}:{port}", host, port


def _parse_optional_internal_http_port(env: Mapping[str, str]) -> int | None:
    raw = env.get("API_INTERNAL_HTTP_PORT")
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str):
        raise WebHuiConfigError("API_INTERNAL_HTTP_PORT must be an integer between 1 and 65535")
    port = _parse_port(raw, label="API_INTERNAL_HTTP_PORT")
    raw_api_port = env.get("API_PORT")
    api_port_str = (raw_api_port or "").strip() if isinstance(raw_api_port, str) else ""
    api_port = _parse_port(api_port_str or "8080", label="API_PORT")
    if port == api_port:
        raise WebHuiConfigError(
            f"API_INTERNAL_HTTP_PORT ({port}) must differ from API_PORT ({api_port})"
        )
    return port


def derive_web_backend_url(env: Mapping[str, str]) -> str:
    """Resolve the candidate ``BACKEND_URL`` for ``web_hui``.

    Precedence:
    1. Explicit ``WEB_BACKEND_URL``
    2. Explicit ``H_MESH_API_URL``
    3. ``API_INTERNAL_HTTP_PORT`` -> ``http://127.0.0.1:<port>`` (preferred over TLS ``API_URL``)
    4. Explicit ``API_URL``
    5. ``API_HOST`` / ``API_BIND`` + ``API_PORT`` (with ``https://`` when TLS is configured)
    """
    raw_web_url = env.get("WEB_BACKEND_URL")
    if raw_web_url is not None and not isinstance(raw_web_url, str):
        raise WebHuiConfigError("WEB_BACKEND_URL must be a string URL")
    if isinstance(raw_web_url, str) and raw_web_url != "":
        if _has_control_or_newline(raw_web_url):
            raise WebHuiConfigError("WEB_BACKEND_URL must be a single-line loopback http:// URL")
        if raw_web_url.strip():
            return raw_web_url

    raw_legacy_url = env.get("H_MESH_API_URL")
    if raw_legacy_url is not None and not isinstance(raw_legacy_url, str):
        raise WebHuiConfigError("H_MESH_API_URL must be a string URL")
    if isinstance(raw_legacy_url, str) and raw_legacy_url != "":
        if _has_control_or_newline(raw_legacy_url):
            raise WebHuiConfigError("H_MESH_API_URL must be a single-line loopback http:// URL")
        if raw_legacy_url.strip():
            return raw_legacy_url

    internal_port = _parse_optional_internal_http_port(env)
    if internal_port is not None:
        return f"http://127.0.0.1:{internal_port}"

    raw_api_url = env.get("API_URL")
    if raw_api_url is not None and not isinstance(raw_api_url, str):
        raise WebHuiConfigError("API_URL must be a string URL")
    if isinstance(raw_api_url, str) and raw_api_url != "":
        if _has_control_or_newline(raw_api_url):
            raise WebHuiConfigError("API_URL must be a single-line loopback http:// URL")
        if raw_api_url.strip():
            return raw_api_url

    tls_cert = (env.get("API_TLS_CERT") or "").strip() if isinstance(env.get("API_TLS_CERT"), str) else ""
    tls_key = (env.get("API_TLS_KEY") or "").strip() if isinstance(env.get("API_TLS_KEY"), str) else ""
    scheme = "https" if (tls_cert and tls_key) else "http"

    raw_host = env.get("API_HOST")
    if raw_host is not None and not isinstance(raw_host, str):
        raise WebHuiConfigError("API_HOST must be a string")
    raw_bind = env.get("API_BIND")
    if raw_bind is not None and not isinstance(raw_bind, str):
        raise WebHuiConfigError("API_BIND must be a string")

    chosen = (raw_host or "").strip() or (raw_bind or "").strip()
    if not chosen:
        host = "127.0.0.1"
    else:
        if _has_control_or_newline(chosen) or any(ch.isspace() for ch in chosen):
            raise WebHuiConfigError("API_HOST/API_BIND must not contain whitespace or control chars")
        unwrapped = chosen[1:-1] if (chosen.startswith("[") and chosen.endswith("]")) else chosen
        try:
            addr = ipaddress.ip_address(unwrapped)
        except ValueError:
            host = chosen
        else:
            if addr.is_unspecified:
                host = "[::1]" if addr.version == 6 else "127.0.0.1"
            elif addr.version == 6:
                host = f"[{addr}]"
            else:
                host = str(addr)

    raw_port = env.get("API_PORT")
    if raw_port is not None and not isinstance(raw_port, str):
        raise WebHuiConfigError("API_PORT must be a string port number")
    port_str = (raw_port or "").strip() or "8080"
    port = _parse_port(port_str, label="API_PORT")
    return f"{scheme}://{host}:{port}"


def validate_loopback_backend_url(raw: str) -> str:
    """Validate ``BACKEND_URL`` as literal loopback ``http://`` with explicit port ``1-65535``.

    Accepts only ``http://127.0.0.1:<port>``, ``http://localhost:<port>``, or
    ``http://[::1]:<port>`` (no credentials, query, fragment, or non-root path).
    """
    if not isinstance(raw, str):
        raise WebHuiConfigError("BACKEND_URL must be a string URL")
    if not raw.isascii() or _has_control_or_newline(raw) or any(ch.isspace() for ch in raw):
        raise WebHuiConfigError("BACKEND_URL must be an ASCII loopback http:// URL without whitespace or control chars")
    if not raw:
        raise WebHuiConfigError("BACKEND_URL must be a loopback http:// URL")
    try:
        parsed = urlsplit(raw)
        port = parsed.port
    except ValueError:
        raise WebHuiConfigError("BACKEND_URL is not a valid URL") from None
    if parsed.scheme == "https":
        raise WebHuiConfigError(
            "BACKEND_URL must be a literal loopback http:// URL (h_ui.surfaces.web does not accept https://; "
            "configure API_INTERNAL_HTTP_PORT or WEB_BACKEND_URL=http://127.0.0.1:<port>)"
        )
    if parsed.scheme != "http" or not parsed.hostname:
        raise WebHuiConfigError("BACKEND_URL must be a literal loopback http:// URL")
    if parsed.username is not None or parsed.password is not None:
        raise WebHuiConfigError("BACKEND_URL must not embed credentials")
    if parsed.query or parsed.fragment or "?" in raw or "#" in raw:
        raise WebHuiConfigError("BACKEND_URL must not include query or fragment")
    if parsed.path not in ("", "/"):
        raise WebHuiConfigError("BACKEND_URL must not include a URL path")
    if not _is_loopback_host(parsed.hostname):
        raise WebHuiConfigError("BACKEND_URL must target a loopback host (127.0.0.1, localhost, or ::1)")
    if port is None or not (1 <= port <= 65535):
        raise WebHuiConfigError("BACKEND_URL must specify an explicit port between 1 and 65535")
    # Also ensure raw netloc explicitly encodes the port cleanly (rejecting e.g. `:08080` or trailing `:`).
    netloc = parsed.netloc
    if parsed.hostname == "::1":
        if not netloc.startswith("[::1]:"):
            raise WebHuiConfigError("BACKEND_URL IPv6 form must be 'http://[::1]:<port>'")
        _parse_port(netloc[len("[::1]:"):], label="BACKEND_URL")
        return f"http://[::1]:{port}"
    host_lower = parsed.hostname.lower()
    if ":" not in netloc:
        raise WebHuiConfigError("BACKEND_URL must include an explicit ':port'")
    _parse_port(netloc.rsplit(":", 1)[1], label="BACKEND_URL")
    return f"http://{host_lower}:{port}"


def validate_backend_token(raw: str | None, *, env_name: str = "API_TOKEN") -> str:
    """Validate ``API_TOKEN`` / ``H_MESH_API_TOKEN``: non-empty ASCII, no whitespace/control chars."""
    if not isinstance(raw, str) or not raw:
        raise WebHuiConfigError("API_TOKEN (or H_MESH_API_TOKEN) is required for web_hui")
    if not raw.isascii() or _has_control_or_newline(raw) or any(ch.isspace() for ch in raw):
        raise WebHuiConfigError(
            f"{env_name} must be a non-empty ASCII token without whitespace or control characters"
        )
    return raw


def validate_web_office_lead(raw: str | None) -> str | None:
    """Validate optional ``H_UI_WEB_OFFICE_LEAD`` (``^[a-z0-9][a-z0-9-]{0,62}$``, not all digits)."""
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str):
        raise WebHuiConfigError("H_UI_WEB_OFFICE_LEAD must be a string")
    if not raw.isascii() or _has_control_or_newline(raw) or not _OFFICE_LEAD_RE.fullmatch(raw) or raw.isdigit():
        raise WebHuiConfigError(
            "H_UI_WEB_OFFICE_LEAD must match ^[a-z0-9][a-z0-9-]{0,62}$ and not be all digits"
        )
    return raw


def _open_dir_nofollow_walk(path: Path, *, label: str) -> int:
    """Open an existing directory via component-by-component ``O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC`` walk."""
    raw_str = str(path)
    if ".." in raw_str.split("/") or ".." in path.parts:
        raise WebHuiConfigError(f"{label} must not contain '..' segments")
    if not path.is_absolute():
        raise WebHuiConfigError(f"{label} must be an absolute path")
    parts = path.parts
    cur_fd = -1
    committed = False
    try:
        cur_fd = os.open("/", _O_DIR_WALK)
        if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
            raise WebHuiConfigError(f"{label} root is not a directory")
        for idx, part in enumerate(parts[1:]):
            if part in ("", "."):
                continue
            is_last = idx == len(parts) - 2
            flags = _O_DIR_OPEN if is_last else _O_DIR_WALK
            next_fd = os.open(part, flags, dir_fd=cur_fd)
            _close_fd(cur_fd)
            cur_fd = next_fd
            st = os.fstat(cur_fd)
            if not stat.S_ISDIR(st.st_mode) or st.st_nlink < 1:
                raise WebHuiConfigError(f"{label} must be an existing directory")
        committed = True
        return cur_fd
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise WebHuiConfigError(f"{label} must not be or traverse a symlink") from None
        if exc.errno == errno.ENOTDIR:
            raise WebHuiConfigError(f"{label} must be an existing directory") from None
        raise WebHuiConfigError(
            f"{label} does not exist or is unreadable ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if not committed and cur_fd >= 0:
            _close_fd(cur_fd)


def _check_regular_subpath_nofollow(root_fd: int, rel_parts: Sequence[str], *, label: str) -> None:
    """Verify ``rel_parts`` under ``root_fd`` traverses only real directories and ends in a readable regular file."""
    cur_fd = root_fd
    owned_dir_fd = -1
    leaf_fd = -1
    try:
        for part in rel_parts[:-1]:
            next_fd = os.open(part, _O_DIR_WALK, dir_fd=cur_fd)
            if owned_dir_fd >= 0:
                _close_fd(owned_dir_fd)
            owned_dir_fd = next_fd
            cur_fd = next_fd
            st = os.fstat(cur_fd)
            if not stat.S_ISDIR(st.st_mode) or st.st_nlink < 1:
                raise WebHuiConfigError(f"{label} module tree is invalid")
        leaf_fd = os.open(rel_parts[-1], _O_REG_OPEN, dir_fd=cur_fd)
        leaf_st = os.fstat(leaf_fd)
        if not stat.S_ISREG(leaf_st.st_mode) or leaf_st.st_nlink < 1:
            raise WebHuiConfigError(f"{label} {'/'.join(rel_parts)} must be a regular file")
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise WebHuiConfigError(f"{label} module tree must not contain symlinks") from None
        if exc.errno in (errno.ENOTDIR, errno.EISDIR):
            raise WebHuiConfigError(f"{label} must contain {'/'.join(rel_parts)}") from None
        raise WebHuiConfigError(f"{label} must contain readable {'/'.join(rel_parts)}") from None
    finally:
        if leaf_fd >= 0:
            _close_fd(leaf_fd)
        if owned_dir_fd >= 0:
            _close_fd(owned_dir_fd)


def validate_h_ui_path(raw: str | None, *, require_web_module: bool = True) -> str | None:
    """Validate optional ``H_UI_PATH``: printable, absolute, symlink-free directory
    containing ``h_ui/surfaces/web/__main__.py`` (when ``require_web_module=True``)."""
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str):
        raise WebHuiConfigError("H_UI_PATH must be a string path")
    if _has_unsafe_chars(raw) or not raw.isprintable():
        raise WebHuiConfigError("H_UI_PATH must be a printable single-line UTF-8 path without control chars")
    if raw != raw.strip():
        raise WebHuiConfigError("H_UI_PATH must not have leading or trailing whitespace")
    if not os.path.isabs(raw):
        raise WebHuiConfigError("H_UI_PATH must be an absolute path")
    if ".." in raw.split("/"):
        raise WebHuiConfigError("H_UI_PATH must not contain '..' segments")
    root = Path(raw)
    if ".." in root.parts:
        raise WebHuiConfigError("H_UI_PATH must not contain '..' segments")

    root_fd = _open_dir_nofollow_walk(root, label="H_UI_PATH")
    try:
        if require_web_module:
            _check_regular_subpath_nofollow(
                root_fd, ("h_ui", "surfaces", "web", "__main__.py"), label="H_UI_PATH"
            )
        else:
            # Accept either web or telegram_office entrypoint when preserving across setup.sh rewrites.
            try:
                _check_regular_subpath_nofollow(
                    root_fd, ("h_ui", "surfaces", "web", "__main__.py"), label="H_UI_PATH"
                )
            except WebHuiConfigError:
                _check_regular_subpath_nofollow(
                    root_fd, ("h_ui", "surfaces", "telegram_office", "__main__.py"), label="H_UI_PATH"
                )
    finally:
        _close_fd(root_fd)
    return str(root)


def generate_launch_token() -> str:
    """Return a fresh URL-safe one-time launch token (256 bits of entropy)."""
    return secrets.token_urlsafe(32)


def validate_launch_token(raw: str) -> str:
    if not isinstance(raw, str) or not _LAUNCH_TOKEN_RE.fullmatch(raw):
        raise WebHuiConfigError("H_UI_WEB_LAUNCH_TOKEN has invalid format")
    return raw


def build_launch_link(canonical_bind: str, launch_token: str) -> str:
    """Build the one-time browser launch link ``http://<bind>/#launch=<token>``."""
    bind, _host, _port = validate_web_bind(canonical_bind)
    token = validate_launch_token(launch_token)
    return f"http://{bind}/#launch={token}"


def validate_launch_link(raw: str) -> tuple[str, str, str]:
    """Validate a launch link read from ``web-hui.link``.

    Returns ``(link, canonical_bind, launch_token)``.
    """
    if not isinstance(raw, str) or not raw.isascii() or _has_control_or_newline(raw):
        raise WebHuiConfigError("launch link file contains invalid characters")
    if raw != raw.strip():
        raise WebHuiConfigError("launch link file contains unexpected whitespace")
    prefix_str = "http://"
    marker = "/#launch="
    if not raw.startswith(prefix_str) or marker not in raw:
        raise WebHuiConfigError("launch link file has unexpected format")
    rest = raw[len(prefix_str):]
    bind_part, sep, token_part = rest.partition(marker)
    if not sep or "/" in bind_part or "#" in token_part:
        raise WebHuiConfigError("launch link file has unexpected format")
    canonical_bind, _host, _port = validate_web_bind(bind_part)
    token = validate_launch_token(token_part)
    return f"http://{canonical_bind}/#launch={token}", canonical_bind, token


def _resolve_path_env(raw: str | None, *, label: str) -> Path | None:
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str):
        raise WebHuiConfigError(f"{label} must be a string path")
    if _has_unsafe_chars(raw) or not raw.isprintable():
        raise WebHuiConfigError(f"{label} must be a printable single-line UTF-8 path without control chars")
    trimmed = raw.strip()
    if not trimmed:
        return None
    if ".." in trimmed.split("/"):
        raise WebHuiConfigError(f"{label} must not contain '..' segments")
    try:
        expanded = Path(trimmed).expanduser()
    except (RuntimeError, OSError, ValueError):
        raise WebHuiConfigError(f"{label} could not be resolved") from None
    if ".." in expanded.parts:
        raise WebHuiConfigError(f"{label} must not contain '..' segments")
    if not expanded.is_absolute():
        expanded = Path.cwd() / expanded
    return expanded


def _resolve_state_dir(env: Mapping[str, str]) -> Path:
    configured = _resolve_path_env(env.get("H_MESH_STATE_DIR"), label="H_MESH_STATE_DIR")
    if configured is not None:
        return configured
    home = _resolve_path_env(env.get("HOME"), label="HOME")
    if home is not None:
        return home / ".h-mesh"
    try:
        return Path.home() / ".h-mesh"
    except (RuntimeError, OSError, ValueError):
        raise WebHuiConfigError("H_MESH_STATE_DIR could not be resolved") from None


def resolve_run_dir(env: Mapping[str, str], tenant: str) -> Path:
    """Resolve ``<run_dir>`` matching ``services.daemons`` (``$H_MESH_RUN_DIR`` or ``~/.h-mesh/run/<tenant>``)."""
    try:
        valid_tenant = validate_segment(tenant)
    except KeyError:
        raise WebHuiConfigError("invalid tenant name") from None
    configured = _resolve_path_env(env.get("H_MESH_RUN_DIR"), label="H_MESH_RUN_DIR")
    if configured is not None:
        return configured
    home = _resolve_path_env(env.get("HOME"), label="HOME")
    if home is not None:
        return home / ".h-mesh" / "run" / valid_tenant
    try:
        return Path.home() / ".h-mesh" / "run" / valid_tenant
    except (RuntimeError, OSError, ValueError):
        raise WebHuiConfigError("H_MESH_RUN_DIR could not be resolved") from None


def ensure_private_dir_nofollow(path: Path, *, label: str) -> int:
    """Create/open ``path`` as a symlink-free, caller-owned ``0700`` directory and return its dir fd."""
    if not path.is_absolute():
        raise WebHuiConfigError(f"{label} must be an absolute path")
    if ".." in str(path).split("/") or ".." in path.parts:
        raise WebHuiConfigError(f"{label} must not contain '..' segments")
    parts = path.parts
    if len(parts) < 2:
        raise WebHuiConfigError(f"{label} cannot be the filesystem root")
    euid = os.geteuid()
    cur_fd = -1
    committed = False
    try:
        cur_fd = os.open("/", _O_DIR_WALK)
        if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
            raise WebHuiConfigError(f"{label} root is not a directory")
        for idx, part in enumerate(parts[1:]):
            if part in ("", "."):
                continue
            is_last = idx == len(parts) - 2
            flags = _O_DIR_OPEN if is_last else _O_DIR_WALK
            try:
                next_fd = os.open(part, flags, dir_fd=cur_fd)
            except FileNotFoundError:
                try:
                    os.mkdir(part, 0o700, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                next_fd = os.open(part, flags, dir_fd=cur_fd)
            _close_fd(cur_fd)
            cur_fd = next_fd
            st = os.fstat(cur_fd)
            if not stat.S_ISDIR(st.st_mode) or st.st_nlink < 1:
                raise WebHuiConfigError(f"{label} component is not a directory")
        final_st = os.fstat(cur_fd)
        if final_st.st_uid != euid:
            raise WebHuiConfigError(f"{label} must be owned by the current user")
        os.fchmod(cur_fd, 0o700)
        committed = True
        return cur_fd
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise WebHuiConfigError(f"{label} must not be or traverse a symlink") from None
        raise WebHuiConfigError(
            f"could not prepare {label} ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if not committed and cur_fd >= 0:
            _close_fd(cur_fd)


def write_link_file_atomic(run_dir: Path, link: str) -> tuple[Path, tuple[int, int]]:
    """Atomically write ``<run_dir>/web-hui.link`` (mode ``0600``) via dir_fd + ``O_NOFOLLOW``.

    Returns ``(link_path, (st_dev, st_ino))`` for ownership-checked cleanup.
    """
    canonical_link, _bind, _token = validate_launch_link(link)
    dir_fd = ensure_private_dir_nofollow(run_dir, label="H_MESH_RUN_DIR")
    tmp_name = f".{LINK_FILENAME}.{os.getpid()}.{secrets.token_hex(8)}.tmp"
    file_fd = -1
    created_tmp = False
    try:
        try:
            existing_st = os.lstat(LINK_FILENAME, dir_fd=dir_fd)
        except FileNotFoundError:
            existing_st = None
        if existing_st is not None and stat.S_ISDIR(existing_st.st_mode):
            raise WebHuiConfigError(f"{LINK_FILENAME} target is a directory")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0) | _O_CLOEXEC
        file_fd = os.open(tmp_name, flags, 0o600, dir_fd=dir_fd)
        created_tmp = True
        os.fchmod(file_fd, 0o600)
        payload = f"{canonical_link}\n".encode("ascii")
        view = memoryview(payload)
        written = 0
        while written < len(payload):
            n = os.write(file_fd, view[written:])
            if n <= 0:
                raise OSError("short write")
            written += n
        os.fsync(file_fd)
        st = os.fstat(file_fd)
        _close_fd(file_fd)
        file_fd = -1
        os.replace(tmp_name, LINK_FILENAME, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        created_tmp = False
        return run_dir / LINK_FILENAME, (st.st_dev, st.st_ino)
    except OSError as exc:
        raise WebHuiConfigError(
            f"could not publish {LINK_FILENAME} ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if file_fd >= 0:
            _close_fd(file_fd)
        if created_tmp:
            try:
                os.unlink(tmp_name, dir_fd=dir_fd)
            except OSError:
                pass
        _close_fd(dir_fd)


def remove_owned_link_file(run_dir: Path, expected_id: tuple[int, int] | None) -> None:
    """Remove ``<run_dir>/web-hui.link`` only if it still matches ``expected_id``."""
    if expected_id is None:
        return
    try:
        dir_fd = _open_dir_nofollow_walk(run_dir, label="H_MESH_RUN_DIR")
    except WebHuiConfigError:
        return
    try:
        try:
            st = os.lstat(LINK_FILENAME, dir_fd=dir_fd)
        except FileNotFoundError:
            return
        if stat.S_ISREG(st.st_mode) and (st.st_dev, st.st_ino) == expected_id:
            try:
                os.unlink(LINK_FILENAME, dir_fd=dir_fd)
            except FileNotFoundError:
                pass
    except OSError:
        pass
    finally:
        _close_fd(dir_fd)


def build_web_hui_env(
    env: Mapping[str, str],
    *,
    pod: str,
    tenant: str,
    launch_token: str | None = None,
) -> dict[str, str]:
    """Build the strict allowlisted child environment for ``h_ui.surfaces.web``.

    Never copies ``REDIS_URL``, provider secrets, Telegram tokens, or arbitrary
    host environment variables.
    """
    try:
        validate_segment(pod)
        valid_tenant = validate_segment(tenant)
    except KeyError:
        raise WebHuiConfigError("invalid POD or TENANT name") from None

    canonical_bind, _host, web_port = validate_web_bind(env.get("H_UI_WEB_BIND"))
    backend_url = validate_loopback_backend_url(derive_web_backend_url(env))
    backend_port = urlsplit(backend_url).port
    if backend_port == web_port:
        raise WebHuiConfigError(
            f"H_UI_WEB_BIND port ({web_port}) must differ from BACKEND_URL port ({backend_port})"
        )

    raw_api_token = env.get("API_TOKEN")
    raw_legacy_token = env.get("H_MESH_API_TOKEN")
    if raw_api_token is not None and raw_api_token != "":
        backend_token = validate_backend_token(raw_api_token, env_name="API_TOKEN")
    else:
        backend_token = validate_backend_token(raw_legacy_token, env_name="H_MESH_API_TOKEN")

    office_lead = validate_web_office_lead(env.get("H_UI_WEB_OFFICE_LEAD"))
    token = generate_launch_token() if launch_token is None else validate_launch_token(launch_token)
    xdg_state_home = _resolve_state_dir(env) / valid_tenant / "h-ui-web-state"

    child: dict[str, str] = {}
    for passthrough in ("PATH", "HOME", "LANG"):
        val = env.get(passthrough)
        if isinstance(val, str) and val != "":
            child[passthrough] = val

    child["H_UI_WEB_BIND"] = canonical_bind
    child["BACKEND_URL"] = backend_url
    child["BACKEND_TOKEN"] = backend_token
    child["H_UI_WEB_LAUNCH_TOKEN"] = token
    child["XDG_STATE_HOME"] = str(xdg_state_home)
    if office_lead is not None:
        child["H_UI_WEB_OFFICE_LEAD"] = office_lead
    return child


def build_web_hui_argv(env: Mapping[str, str], *, python_executable: str | None = None) -> list[str]:
    """Build isolated ``python -I -u ...`` argv for ``h_ui.surfaces.web``."""
    exe = python_executable or sys.executable
    h_ui_path = validate_h_ui_path(env.get("H_UI_PATH"), require_web_module=True)
    if h_ui_path is not None:
        return [exe, "-I", "-u", "-c", _H_UI_EXEC_SNIPPET, h_ui_path, TARGET_MODULE]
    return [exe, "-I", "-u", "-m", TARGET_MODULE]


def _terminate_child(proc: subprocess.Popen[bytes], *, timeout: float = CHILD_STOP_TIMEOUT_SECONDS) -> None:
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
    except ProcessLookupError:
        return
    except OSError:
        pass
    try:
        proc.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        proc.kill()
    except ProcessLookupError:
        return
    except OSError:
        pass
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        pass


def _wait_for_ready_line(
    proc: subprocess.Popen[bytes],
    *,
    timeout: float,
    stop_flag: list[bool],
) -> tuple[bool, bool]:
    """Wait for exact ``READY\\n`` as the first stdout line within ``timeout`` seconds.

    Returns ``(ready, timed_out)``.
    """
    if proc.stdout is None:
        return False, False
    fd = proc.stdout.fileno()
    buf = bytearray()
    deadline = time.monotonic() + timeout
    while True:
        if stop_flag[0]:
            return False, False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, True
        try:
            readable, _, _ = select.select([fd], [], [], min(0.2, remaining))
        except InterruptedError:
            continue
        if not readable:
            if proc.poll() is not None:
                # Drain any final buffered bytes before declaring early exit.
                try:
                    chunk = os.read(fd, _MAX_READY_BYTES - len(buf) + 1)
                except OSError:
                    chunk = b""
                if chunk:
                    buf.extend(chunk)
                else:
                    return False, False
            else:
                continue
        else:
            try:
                chunk = os.read(fd, 1)
            except InterruptedError:
                continue
            except OSError:
                return False, False
            if not chunk:
                return False, False
            buf.extend(chunk)
        if b"\n" in buf:
            first_line = bytes(buf[: buf.index(b"\n") + 1])
            return first_line == _READY_LINE, False
        if len(buf) >= _MAX_READY_BYTES:
            return False, False


def _drain_stdout_nonblocking(fd: int) -> bool:
    """Read and discard any post-READY stdout bytes; return False on EOF."""
    try:
        chunk = os.read(fd, 4096)
    except InterruptedError:
        return True
    except OSError:
        return False
    return bool(chunk)


def parse_backend_wait_seconds(raw: str | None) -> float:
    """Validate optional ``H_UI_BACKEND_WAIT_SECONDS`` (finite float ``0..300``; default 30)."""
    if raw is None or raw == "":
        return DEFAULT_BACKEND_WAIT_SECONDS
    if not isinstance(raw, str):
        raise WebHuiConfigError("H_UI_BACKEND_WAIT_SECONDS must be a number between 0 and 300")
    if not raw.isascii() or _has_control_or_newline(raw) or raw != raw.strip():
        raise WebHuiConfigError("H_UI_BACKEND_WAIT_SECONDS must be an ASCII number without whitespace or control chars")
    try:
        value = float(raw)
    except ValueError:
        raise WebHuiConfigError("H_UI_BACKEND_WAIT_SECONDS must be a number between 0 and 300") from None
    if not math.isfinite(value) or value < 0.0 or value > _MAX_BACKEND_WAIT_SECONDS:
        raise WebHuiConfigError("H_UI_BACKEND_WAIT_SECONDS must be between 0 and 300")
    return value


def _sleep_interruptible(seconds: float, stop_flag: Sequence[bool] | None) -> bool:
    """Sleep up to ``seconds`` in short slices; return True if interrupted by ``stop_flag``."""
    deadline = time.monotonic() + max(0.0, seconds)
    while True:
        if stop_flag and stop_flag[0]:
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return False
        time.sleep(min(0.05, remaining))


def wait_for_backend_ready(
    backend_url: str,
    *,
    timeout: float = DEFAULT_BACKEND_WAIT_SECONDS,
    poll_interval: float = BACKEND_POLL_INTERVAL_SECONDS,
    attempt_timeout: float = BACKEND_PROBE_TIMEOUT_SECONDS,
    ca_file: str | None = None,
    stop_flag: Sequence[bool] | None = None,
) -> tuple[bool, str]:
    """Poll ``<backend_url>/health`` without sending credentials until HTTP 200 or 401.

    Uses ``http.client`` directly (no proxy env vars, no redirect following, no
    ``Authorization`` header). On real ``h-mesh`` API servers with ``API_TOKEN``,
    unauthenticated ``GET /health`` returns ``401`` as soon as FastAPI/uvicorn is
    listening; open/stub backends return ``200``. Both prove the HTTP door is up.
    Returns ``(True, "")`` when ready, ``(False, "stopped")`` if interrupted by
    ``stop_flag``, or ``(False, reason)`` on timeout.
    """
    if timeout <= 0.0:
        return True, ""
    parsed = urlsplit(backend_url)
    scheme = parsed.scheme.lower()
    host = parsed.hostname or ""
    if scheme not in ("http", "https") or not host:
        return False, "backend URL is invalid"
    port = parsed.port or (443 if scheme == "https" else 80)
    host_display = f"[{host}]" if ":" in host else host
    safe_url = f"{scheme}://{host_display}:{port}"

    ssl_ctx: ssl.SSLContext | None = None
    if scheme == "https":
        try:
            ssl_ctx = build_context(ca_file)
        except (TlsConfigError, OSError, ssl.SSLError) as exc:
            return False, f"backend TLS context invalid ({type(exc).__name__})"

    deadline = time.monotonic() + timeout
    last_error = "no response"
    while True:
        if stop_flag and stop_flag[0]:
            return False, "stopped"
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            return False, f"backend not ready at {safe_url} within {timeout:g}s ({last_error})"
        req_timeout = min(attempt_timeout, max(0.05, remaining))
        conn: http.client.HTTPConnection | None = None
        try:
            if scheme == "https":
                conn = http.client.HTTPSConnection(host, port, timeout=req_timeout, context=ssl_ctx)
            else:
                conn = http.client.HTTPConnection(host, port, timeout=req_timeout)
            conn.request("GET", "/health", headers={"Connection": "close"})
            resp = conn.getresponse()
            status_code = resp.status
            try:
                resp.read(256)
            except Exception:
                pass
            if status_code in (200, 401):
                return True, ""
            last_error = f"HTTP {status_code}"
        except (OSError, http.client.HTTPException, ssl.SSLError, TimeoutError) as exc:
            if isinstance(exc, OSError) and exc.strerror:
                last_error = exc.strerror
            else:
                last_error = type(exc).__name__
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

        remaining_after = deadline - time.monotonic()
        if remaining_after <= 0.0:
            return False, f"backend not ready at {safe_url} within {timeout:g}s ({last_error})"
        if _sleep_interruptible(min(poll_interval, remaining_after), stop_flag):
            return False, "stopped"


def scrub_secrets(text: str, secrets_to_redact: Sequence[str] = ()) -> str:
    """Redact configured secrets, ``launch=`` tokens, and Bearer headers from log text."""
    result = text
    for secret in secrets_to_redact:
        if not isinstance(secret, str) or not secret:
            continue
        result = result.replace(secret, "[REDACTED]")
        encoded = quote(secret, safe="")
        if encoded and encoded != secret:
            result = result.replace(encoded, "[REDACTED]")
    result = _LAUNCH_FRAGMENT_RE.sub(r"\1[REDACTED]", result)
    result = _BEARER_HEADER_RE.sub(r"\1[REDACTED]", result)
    return result


def _sanitize_status_reason(
    text: str, secrets_to_redact: Sequence[str] = (), *, max_chars: int = _MAX_STATUS_REASON_CHARS
) -> str:
    """Return a single-line, printable, secret-free status reason capped at ``max_chars``."""
    scrubbed = scrub_secrets(text, secrets_to_redact)
    lines = [line.strip() for line in scrubbed.replace("\r", "\n").split("\n") if line.strip()]
    joined = " | ".join(lines)
    cleaned_chars = []
    for ch in joined:
        code = ord(ch)
        if code < 0x20 or (0x7F <= code <= 0x9F) or (0xD800 <= code <= 0xDFFF):
            continue
        if ch.isprintable():
            cleaned_chars.append(ch)
    compact = " ".join("".join(cleaned_chars).split())
    if len(compact) > max_chars:
        compact = compact[: max_chars - 3].rstrip() + "..."
    return compact


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def write_status_file_atomic(
    run_dir: Path,
    *,
    state: str,
    reason: str = "",
    secrets_to_redact: Sequence[str] = (),
) -> Path:
    """Atomically write secret-free ``<run_dir>/web-hui.status`` (mode ``0600``, ``O_NOFOLLOW``)."""
    if state not in _STATUS_STATES:
        raise WebHuiConfigError(f"invalid web_hui status state: {state!r}")
    clean_reason = _sanitize_status_reason(reason, secrets_to_redact)
    body = (
        json.dumps(
            {"state": state, "reason": clean_reason, "updated_at": _utc_now_iso()},
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")
    if len(body) > _MAX_STATUS_BYTES:
        body = (
            json.dumps(
                {"state": state, "reason": clean_reason[:120], "updated_at": _utc_now_iso()},
                separators=(",", ":"),
            )
            + "\n"
        ).encode("utf-8")
    dir_fd = ensure_private_dir_nofollow(run_dir, label="H_MESH_RUN_DIR")
    tmp_name = f".{STATUS_FILENAME}.{os.getpid()}.{secrets.token_hex(8)}.tmp"
    file_fd = -1
    created_tmp = False
    try:
        try:
            existing_st = os.lstat(STATUS_FILENAME, dir_fd=dir_fd)
        except FileNotFoundError:
            existing_st = None
        if existing_st is not None and stat.S_ISDIR(existing_st.st_mode):
            raise WebHuiConfigError(f"{STATUS_FILENAME} target is a directory")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0) | _O_CLOEXEC
        file_fd = os.open(tmp_name, flags, 0o600, dir_fd=dir_fd)
        created_tmp = True
        os.fchmod(file_fd, 0o600)
        view = memoryview(body)
        written = 0
        while written < len(body):
            n = os.write(file_fd, view[written:])
            if n <= 0:
                raise OSError("short write")
            written += n
        os.fsync(file_fd)
        _close_fd(file_fd)
        file_fd = -1
        os.replace(tmp_name, STATUS_FILENAME, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        created_tmp = False
        return run_dir / STATUS_FILENAME
    except OSError as exc:
        raise WebHuiConfigError(
            f"could not publish {STATUS_FILENAME} ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if file_fd >= 0:
            _close_fd(file_fd)
        if created_tmp:
            try:
                os.unlink(tmp_name, dir_fd=dir_fd)
            except OSError:
                pass
        _close_fd(dir_fd)


def remove_status_file_safe(run_dir: Path) -> None:
    """Safely remove caller-owned regular ``<run_dir>/web-hui.status`` via dir_fd."""
    try:
        dir_fd = _open_dir_nofollow_walk(run_dir, label="H_MESH_RUN_DIR")
    except WebHuiConfigError:
        return
    try:
        st = os.lstat(STATUS_FILENAME, dir_fd=dir_fd)
        if stat.S_ISREG(st.st_mode) and st.st_uid == os.geteuid():
            os.unlink(STATUS_FILENAME, dir_fd=dir_fd)
    except OSError:
        pass
    finally:
        _close_fd(dir_fd)


class _StderrTailBuffer:
    """Daemon thread draining child stderr continuously into a bounded rolling tail."""

    def __init__(self, stream: object, *, max_bytes: int = STDERR_TAIL_MAX_BYTES) -> None:
        self._stream = stream
        self._max_bytes = max_bytes
        self._raw_cap = max_bytes + 1024
        self._lock = threading.Lock()
        self._buf = bytearray()
        self._thread = threading.Thread(target=self._run, name="web-hui-stderr-drain", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        fd = -1
        try:
            fd = self._stream.fileno()
        except Exception:
            return
        while True:
            try:
                chunk = os.read(fd, 4096)
            except InterruptedError:
                continue
            except OSError:
                break
            if not chunk:
                break
            with self._lock:
                self._buf.extend(chunk)
                if len(self._buf) > self._raw_cap:
                    del self._buf[: len(self._buf) - self._raw_cap]

    def join(self, timeout: float = 1.0) -> None:
        self._thread.join(timeout=timeout)

    def tail_text(self, secrets_to_redact: Sequence[str] = ()) -> str:
        with self._lock:
            raw = bytes(self._buf)
        decoded = raw.decode("utf-8", errors="replace")
        # Scrub before trimming to max_bytes so a secret straddling the tail boundary is fully redacted.
        scrubbed = scrub_secrets(decoded, secrets_to_redact)
        if len(scrubbed) > self._max_bytes:
            scrubbed = scrubbed[-self._max_bytes:]
        # Keep printable lines plus newlines/tabs for stderr logging.
        safe_chars = []
        for ch in scrubbed:
            code = ord(ch)
            if ch in ("\n", "\t") or (code >= 0x20 and not (0x7F <= code <= 0x9F) and not (0xD800 <= code <= 0xDFFF)):
                safe_chars.append(ch)
        return "".join(safe_chars).strip()


def _safe_write_status(
    run_dir: Path,
    *,
    state: str,
    reason: str = "",
    secrets_to_redact: Sequence[str] = (),
) -> None:
    try:
        write_status_file_atomic(run_dir, state=state, reason=reason, secrets_to_redact=secrets_to_redact)
    except WebHuiConfigError:
        pass


def _run_one_attempt(
    child_env: dict[str, str],
    launch_argv: list[str],
    run_dir: Path,
    *,
    backend_wait_timeout: float,
    ready_timeout: float,
    stop_timeout: float,
    link_ttl: float,
    stop_flag: list[bool],
) -> tuple[int, bool, float, str]:
    """Run one backend-wait + spawn + supervise cycle.

    Returns ``(returncode, reached_ready, uptime_seconds, reason)``.
    ``returncode == 0`` indicates clean shutdown via ``stop_flag``.
    """
    secrets_to_redact = (child_env["BACKEND_TOKEN"], child_env["H_UI_WEB_LAUNCH_TOKEN"])
    if backend_wait_timeout > 0.0:
        _safe_write_status(run_dir, state="starting", reason="waiting for backend")
        ok, wait_reason = wait_for_backend_ready(
            child_env["BACKEND_URL"],
            timeout=backend_wait_timeout,
            stop_flag=stop_flag,
        )
        if not ok:
            if stop_flag[0]:
                return 0, False, 0.0, ""
            print(f"error: {wait_reason}", file=sys.stderr)
            _safe_write_status(
                run_dir, state="degraded", reason=wait_reason, secrets_to_redact=secrets_to_redact
            )
            return 1, False, 0.0, wait_reason

    if stop_flag[0]:
        return 0, False, 0.0, ""

    _safe_write_status(run_dir, state="starting", reason="launching web surface")
    proc: subprocess.Popen[bytes] | None = None
    stderr_buf: _StderrTailBuffer | None = None
    link_id: tuple[int, int] | None = None
    ready_at: float | None = None
    try:
        proc = subprocess.Popen(
            launch_argv,
            env=child_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            close_fds=True,
        )
        stderr_buf = _StderrTailBuffer(proc.stderr)
        ready, timed_out = _wait_for_ready_line(proc, timeout=ready_timeout, stop_flag=stop_flag)
        if not ready:
            if not timed_out and proc.poll() is None and not stop_flag[0]:
                try:
                    proc.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    pass
            early_rc = proc.poll()
            if early_rc is None:
                _terminate_child(proc, timeout=stop_timeout)
            stderr_buf.join(timeout=1.0)
            if stop_flag[0]:
                return 0, False, 0.0, ""
            final_rc = early_rc if early_rc is not None else (proc.returncode if proc.returncode is not None else 1)
            tail = stderr_buf.tail_text(secrets_to_redact)
            if early_rc is not None:
                headline = f"h_ui.surfaces.web exited with code {final_rc} before emitting READY"
            else:
                headline = f"h_ui.surfaces.web failed to emit READY within startup window (rc={final_rc})"
            if tail:
                print(f"error: {headline}:\n{tail}", file=sys.stderr)
                status_reason = f"{headline}: {tail}"
            else:
                print(f"error: {headline}", file=sys.stderr)
                status_reason = headline
            _safe_write_status(
                run_dir, state="degraded", reason=status_reason, secrets_to_redact=secrets_to_redact
            )
            exit_rc = early_rc if (early_rc is not None and early_rc > 0) else 1
            return exit_rc, False, 0.0, status_reason

        if stop_flag[0]:
            _terminate_child(proc, timeout=stop_timeout)
            return 0, False, 0.0, ""
        immediate_rc = proc.poll()
        if immediate_rc is not None:
            stderr_buf.join(timeout=1.0)
            tail = stderr_buf.tail_text(secrets_to_redact)
            headline = f"h_ui.surfaces.web exited immediately after emitting READY (code {immediate_rc})"
            if tail:
                print(f"error: {headline}:\n{tail}", file=sys.stderr)
                status_reason = f"{headline}: {tail}"
            else:
                print(f"error: {headline}", file=sys.stderr)
                status_reason = headline
            _safe_write_status(
                run_dir, state="degraded", reason=status_reason, secrets_to_redact=secrets_to_redact
            )
            return (immediate_rc if immediate_rc != 0 else 1), True, 0.0, status_reason

        link = build_launch_link(child_env["H_UI_WEB_BIND"], child_env["H_UI_WEB_LAUNCH_TOKEN"])
        _link_path, link_id = write_link_file_atomic(run_dir, link)
        ready_at = time.monotonic()
        link_deadline = ready_at + link_ttl
        _safe_write_status(run_dir, state="ready", reason="")

        # Keep draining child stdout (discarded, never logged) while waiting for exit or signal.
        # Automatically remove the one-time link file once its 120 s launch window elapses;
        # the running web_hui gateway continues serving open browser sessions indefinitely.
        stdout_open = proc.stdout is not None
        stdout_fd = proc.stdout.fileno() if proc.stdout is not None else -1
        while True:
            if link_id is not None and time.monotonic() >= link_deadline:
                remove_owned_link_file(run_dir, link_id)
                link_id = None
            if stop_flag[0]:
                remove_owned_link_file(run_dir, link_id)
                link_id = None
                _terminate_child(proc, timeout=stop_timeout)
                return 0, True, time.monotonic() - ready_at, ""
            rc = proc.poll()
            if rc is not None:
                stderr_buf.join(timeout=1.0)
                tail = stderr_buf.tail_text(secrets_to_redact)
                headline = f"h_ui.surfaces.web exited with code {rc}"
                if tail:
                    print(f"error: {headline}:\n{tail}", file=sys.stderr)
                    status_reason = f"{headline}: {tail}"
                else:
                    print(f"error: {headline}", file=sys.stderr)
                    status_reason = headline
                _safe_write_status(
                    run_dir, state="degraded", reason=status_reason, secrets_to_redact=secrets_to_redact
                )
                return (rc if rc > 0 else 1), True, time.monotonic() - ready_at, status_reason
            if stdout_open and stdout_fd >= 0:
                try:
                    readable, _, _ = select.select([stdout_fd], [], [], 0.2)
                except InterruptedError:
                    continue
                except (OSError, ValueError):
                    stdout_open = False
                    continue
                if readable and not _drain_stdout_nonblocking(stdout_fd):
                    stdout_open = False
            else:
                time.sleep(0.1)
    finally:
        remove_owned_link_file(run_dir, link_id)
        if proc is not None:
            if proc.poll() is None:
                _terminate_child(proc, timeout=stop_timeout)
            if proc.stdout is not None:
                try:
                    proc.stdout.close()
                except OSError:
                    pass
            if stderr_buf is not None:
                stderr_buf.join(timeout=1.0)
            if proc.stderr is not None:
                try:
                    proc.stderr.close()
                except OSError:
                    pass


def run_supervisor(
    env: Mapping[str, str],
    *,
    pod: str,
    tenant: str,
    python_executable: str | None = None,
    backend_wait_timeout: float | None = None,
    ready_timeout: float = READY_TIMEOUT_SECONDS,
    stop_timeout: float = CHILD_STOP_TIMEOUT_SECONDS,
    link_ttl: float = LINK_TTL_SECONDS,
    max_attempts: int | None = None,
    backoff_schedule: Sequence[float] = DEFAULT_BACKOFF_SCHEDULE,
    install_signals: bool = True,
) -> int:
    """Validate config, wait for backend HTTP readiness, spawn ``h_ui.surfaces.web``,
    publish ``web-hui.link`` on ``READY\\n``, and supervise the child.

    Transient failures (backend unreachable or child exit != 2) record ``degraded``
    status in ``web-hui.status`` and retry with bounded backoff until ``SIGTERM``/
    ``SIGINT`` (or ``max_attempts`` when set). Child exit ``2`` (permanent bad
    config/auth/discovery) records ``degraded`` status and stops retrying immediately.
    """
    wait_seconds = (
        parse_backend_wait_seconds(env.get("H_UI_BACKEND_WAIT_SECONDS"))
        if backend_wait_timeout is None
        else backend_wait_timeout
    )
    # Validate all static inputs once up front before touching directories or signals.
    initial_child_env = build_web_hui_env(env, pod=pod, tenant=tenant)
    launch_argv = build_web_hui_argv(env, python_executable=python_executable)
    state_home = Path(initial_child_env["XDG_STATE_HOME"])
    run_dir = resolve_run_dir(env, tenant)

    state_fd = ensure_private_dir_nofollow(state_home, label="XDG_STATE_HOME")
    _close_fd(state_fd)
    run_fd = ensure_private_dir_nofollow(run_dir, label="H_MESH_RUN_DIR")
    _close_fd(run_fd)

    stop_flag = [False]
    prev_sigterm = None
    prev_sigint = None

    def _on_signal(_signum: int, _frame: object) -> None:
        stop_flag[0] = True

    if install_signals:
        prev_sigterm = signal.signal(signal.SIGTERM, _on_signal)
        prev_sigint = signal.signal(signal.SIGINT, _on_signal)

    schedule = tuple(backoff_schedule) if backoff_schedule else DEFAULT_BACKOFF_SCHEDULE
    attempt = 0
    backoff_idx = 0
    try:
        while True:
            attempt += 1
            child_env = (
                initial_child_env
                if attempt == 1
                else {**initial_child_env, "H_UI_WEB_LAUNCH_TOKEN": generate_launch_token()}
            )
            rc, reached_ready, uptime, _reason = _run_one_attempt(
                child_env,
                launch_argv,
                run_dir,
                backend_wait_timeout=wait_seconds,
                ready_timeout=ready_timeout,
                stop_timeout=stop_timeout,
                link_ttl=link_ttl,
                stop_flag=stop_flag,
            )
            if stop_flag[0] or rc == 0:
                remove_status_file_safe(run_dir)
                return 0
            # Exit code 2 indicates permanent configuration/auth/discovery failure: never loop.
            if rc == 2:
                return 2
            if max_attempts is not None and attempt >= max_attempts:
                return rc
            if reached_ready and uptime >= _BACKOFF_RESET_UPTIME_SECONDS:
                backoff_idx = 0
            delay = schedule[min(backoff_idx, len(schedule) - 1)]
            backoff_idx += 1
            print(
                f"warning: web_hui transient failure (rc={rc}); retrying in {delay:g}s",
                file=sys.stderr,
            )
            if _sleep_interruptible(delay, stop_flag):
                remove_status_file_safe(run_dir)
                return 0
    finally:
        if install_signals:
            if prev_sigterm is not None:
                signal.signal(signal.SIGTERM, prev_sigterm)
            if prev_sigint is not None:
                signal.signal(signal.SIGINT, prev_sigint)


def _open_regular_nofollow_walk(path: Path) -> int:
    """Open ``path`` as a regular file via component-by-component no-follow walk."""
    raw_str = str(path)
    if ".." in raw_str.split("/") or ".." in path.parts:
        raise WebHuiConfigError("unsafe '..' component in tenant env path")
    parts = path.parts
    if not parts:
        raise WebHuiConfigError("empty tenant env path")
    cur_fd = -1
    leaf_fd = -1
    try:
        if path.is_absolute():
            if len(parts) < 2:
                raise WebHuiConfigError("tenant env path is not a regular file")
            cur_fd = os.open("/", _O_DIR_WALK)
            parent_parts = parts[1:-1]
            leaf = parts[-1]
        else:
            cur_fd = os.open(".", _O_DIR_WALK)
            parent_parts = parts[:-1]
            leaf = parts[-1]
        if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
            raise WebHuiConfigError("tenant env walk root is not a directory")
        for part in parent_parts:
            if part in ("", "."):
                continue
            try:
                next_fd = os.open(part, _O_DIR_WALK, dir_fd=cur_fd)
            except FileNotFoundError:
                raise
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise WebHuiConfigError("symlinked or non-directory ancestor in tenant env path") from None
                raise
            _close_fd(cur_fd)
            cur_fd = next_fd
            if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
                raise WebHuiConfigError("non-directory ancestor in tenant env path")
        try:
            leaf_fd = os.open(leaf, _O_REG_OPEN, dir_fd=cur_fd)
        except FileNotFoundError:
            raise
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise WebHuiConfigError("symlinked tenant env file") from None
            if exc.errno == errno.EISDIR:
                raise WebHuiConfigError("non-regular tenant env file") from None
            raise
        if not stat.S_ISREG(os.fstat(leaf_fd).st_mode):
            raise WebHuiConfigError("non-regular tenant env file")
        result_fd = leaf_fd
        leaf_fd = -1
        return result_fd
    finally:
        if leaf_fd >= 0:
            _close_fd(leaf_fd)
        if cur_fd >= 0:
            _close_fd(cur_fd)


def _read_persisted_tenant_env_safe(tenant: str) -> tuple[dict[str, str], list[str]]:
    try:
        valid_tenant = validate_segment(tenant)
    except KeyError:
        raise WebHuiConfigError("invalid tenant name") from None
    try:
        path = tenant_env_path(valid_tenant)
    except (RuntimeError, OSError, ValueError):
        return {}, [
            "warning: could not resolve persisted tenant env path while preserving optional web_hui settings"
        ]
    fd = -1
    try:
        fd = _open_regular_nofollow_walk(path)
        chunks: list[bytes] = []
        total = 0
        while total <= _MAX_TENANT_ENV_BYTES:
            chunk = os.read(fd, 8192)
            if not chunk:
                break
            total += len(chunk)
            if total > _MAX_TENANT_ENV_BYTES:
                return {}, ["warning: ignoring oversized tenant env file while preserving optional web_hui settings"]
            chunks.append(chunk)
        text = b"".join(chunks).decode("utf-8")
    except FileNotFoundError:
        return {}, []
    except WebHuiConfigError as exc:
        return {}, [f"warning: ignoring {exc} while preserving optional web_hui settings"]
    except (OSError, UnicodeDecodeError) as exc:
        return {}, [
            f"warning: could not read persisted tenant env while preserving optional web_hui settings "
            f"({type(exc).__name__})"
        ]
    finally:
        if fd >= 0:
            _close_fd(fd)

    values: dict[str, str] = {}
    for raw_line in text.splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#") or "=" not in raw_line:
            continue
        raw_key, _, raw_value = raw_line.partition("=")
        values[raw_key.strip()] = raw_value
    return values, []


def filter_optional_web_env(
    env: Mapping[str, str],
    *,
    persisted: Mapping[str, str] | None = None,
    telegram_hui_active: bool | None = None,
) -> tuple[dict[str, str], list[str]]:
    """Resolve and validate optional ``WEB_MODE`` / ``H_UI_WEB_*`` / ``H_UI_PATH`` keys
    for preservation across a ``setup.sh`` tenant-env rewrite.

    When ``WEB_MODE=off`` is set, clears persisted ``WEB_MODE``, ``H_UI_WEB_BIND``,
    ``H_UI_WEB_OFFICE_LEAD``, and ``WEB_BACKEND_URL``; leaves ``H_UI_PATH`` untouched
    only when ``TELEGRAM_MODE=hui`` is active (``telegram_hui_active=True``) and
    clears ``H_UI_PATH`` when neither ``WEB_MODE=hui`` nor ``TELEGRAM_MODE=hui`` is active.
    """
    persisted_map = persisted or {}
    kept: dict[str, str] = {}
    warnings: list[str] = []

    def _pick(key: str) -> str | None:
        raw_ambient = env.get(key)
        if raw_ambient is not None and raw_ambient != "":
            return raw_ambient
        raw_persisted = persisted_map.get(key)
        if raw_persisted is not None and raw_persisted != "":
            return raw_persisted
        return None

    raw_mode = _pick("WEB_MODE")
    web_enabled = False
    web_explicit_off = False
    if raw_mode is not None:
        if not isinstance(raw_mode, str) or _has_control_or_newline(raw_mode):
            warnings.append("warning: dropping invalid WEB_MODE (must be 'hui' or 'off')")
        else:
            norm = raw_mode.strip().lower()
            if norm == "hui":
                kept["WEB_MODE"] = "hui"
                web_enabled = True
            elif norm == "off":
                # Explicit off disables WEB_MODE and clears web-specific persisted keys.
                web_explicit_off = True
            else:
                warnings.append("warning: dropping invalid WEB_MODE (must be 'hui' or 'off')")

    if telegram_hui_active is None:
        raw_tg_mode = _pick("TELEGRAM_MODE")
        tg_active = isinstance(raw_tg_mode, str) and raw_tg_mode.strip().lower() == "hui"
    else:
        tg_active = bool(telegram_hui_active)

    if not (web_explicit_off and not tg_active):
        raw_h_ui_path = _pick("H_UI_PATH")
        if raw_h_ui_path is not None:
            try:
                valid_path = validate_h_ui_path(raw_h_ui_path, require_web_module=web_enabled)
            except WebHuiConfigError as exc:
                warnings.append(f"warning: dropping invalid H_UI_PATH: {exc}")
            else:
                if valid_path is not None:
                    kept["H_UI_PATH"] = valid_path

    if web_enabled:
        raw_bind = _pick("H_UI_WEB_BIND")
        if raw_bind is not None:
            try:
                canonical_bind, _h, _p = validate_web_bind(raw_bind)
            except WebHuiConfigError as exc:
                warnings.append(f"warning: dropping invalid H_UI_WEB_BIND: {exc}")
            else:
                kept["H_UI_WEB_BIND"] = canonical_bind

        raw_lead = _pick("H_UI_WEB_OFFICE_LEAD")
        if raw_lead is not None:
            try:
                valid_lead = validate_web_office_lead(raw_lead)
            except WebHuiConfigError as exc:
                warnings.append(f"warning: dropping invalid H_UI_WEB_OFFICE_LEAD: {exc}")
            else:
                if valid_lead is not None:
                    kept["H_UI_WEB_OFFICE_LEAD"] = valid_lead

        raw_web_backend = _pick("WEB_BACKEND_URL")
        if raw_web_backend is not None:
            try:
                valid_backend = validate_loopback_backend_url(raw_web_backend)
                bind_check = kept.get("H_UI_WEB_BIND")
                _, _, web_port = validate_web_bind(bind_check)
                if urlsplit(valid_backend).port == web_port:
                    raise WebHuiConfigError(
                        f"WEB_BACKEND_URL port ({web_port}) must differ from H_UI_WEB_BIND port ({web_port})"
                    )
            except WebHuiConfigError as exc:
                warnings.append(f"warning: dropping invalid WEB_BACKEND_URL: {exc}")
            else:
                kept["WEB_BACKEND_URL"] = valid_backend

    raw_internal_port = _pick("API_INTERNAL_HTTP_PORT")
    if raw_internal_port is not None:
        try:
            internal_port = _parse_optional_internal_http_port({
                "API_INTERNAL_HTTP_PORT": raw_internal_port,
                "API_PORT": _pick("API_PORT") or "8080",
            })
            if internal_port is not None and "H_UI_WEB_BIND" in kept:
                _, _, web_port = validate_web_bind(kept["H_UI_WEB_BIND"])
                if internal_port == web_port:
                    raise WebHuiConfigError(
                        f"API_INTERNAL_HTTP_PORT ({internal_port}) must differ from H_UI_WEB_BIND port ({web_port})"
                    )
        except WebHuiConfigError as exc:
            warnings.append(f"warning: dropping invalid API_INTERNAL_HTTP_PORT: {exc}")
        else:
            if internal_port is not None:
                kept["API_INTERNAL_HTTP_PORT"] = str(internal_port)

    return kept, warnings


def filter_optional_web_env_for_tenant(
    tenant: str,
    *,
    environ: Mapping[str, str] | None = None,
    telegram_hui_active: bool | None = None,
) -> tuple[dict[str, str], list[str]]:
    source = os.environ if environ is None else environ
    persisted, read_warnings = _read_persisted_tenant_env_safe(tenant)
    kept, val_warnings = filter_optional_web_env(
        source, persisted=persisted, telegram_hui_active=telegram_hui_active
    )
    return kept, read_warnings + val_warnings


def main(argv: Sequence[str] | None = None) -> None:
    args = [] if argv is None else list(argv)
    if args:
        if (
            len(args) in (3, 4)
            and args[0] == "--filter-optional-env"
            and args[1] == "--tenant"
            and (len(args) == 3 or args[3] in ("--telegram-hui", "--no-telegram-hui"))
        ):
            tg_flag: bool | None = None
            if len(args) == 4:
                tg_flag = args[3] == "--telegram-hui"
            try:
                kept, warnings = filter_optional_web_env_for_tenant(
                    args[2], environ=os.environ, telegram_hui_active=tg_flag
                )
            except WebHuiConfigError as exc:
                print(f"error: {exc}", file=sys.stderr)
                raise SystemExit(2) from None
            for warning in warnings:
                print(warning, file=sys.stderr)
            for key in OPTIONAL_WEB_HUI_ENV_KEYS:
                if key in kept:
                    print(f"{key}={kept[key]}")
            return
        print(
            "error: usage: python -m services.web_hui "
            "[--filter-optional-env --tenant <tenant> [--telegram-hui|--no-telegram-hui]]",
            file=sys.stderr,
        )
        raise SystemExit(2)

    pod, tenant = require_daemon_identity()
    configure_logging()
    try:
        rc = run_supervisor(os.environ, pod=pod, tenant=tenant)
    except WebHuiConfigError as exc:
        try:
            run_dir = resolve_run_dir(os.environ, tenant)
            _safe_write_status(run_dir, state="degraded", reason=str(exc))
        except WebHuiConfigError:
            pass
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(2) from None
    except OSError as exc:
        reason = f"could not start h_ui.surfaces.web ({exc.strerror or type(exc).__name__})"
        try:
            run_dir = resolve_run_dir(os.environ, tenant)
            _safe_write_status(run_dir, state="degraded", reason=reason)
        except WebHuiConfigError:
            pass
        print(f"error: {reason}", file=sys.stderr)
        raise SystemExit(2) from None
    if rc != 0:
        raise SystemExit(rc)


if __name__ == "__main__":
    main(sys.argv[1:])
