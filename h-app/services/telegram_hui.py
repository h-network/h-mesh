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

import errno
import os
import re
import signal
import stat
import sys
import weakref
from collections.abc import Mapping, Sequence
from pathlib import Path
from urllib.parse import urlsplit

from core.keys import validate_segment
from core.logging import configure_logging
from core.registry import RELAY_PARTICIPANT
from lib.profile_env import has_symlink_component
from services.daemon_identity import require_daemon_identity
from services.telegram_headless import derive_api_url
from services.tenant_config import tenant_env_path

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
OPTIONAL_HUI_ENV_KEYS: tuple[str, ...] = (
    "TELEGRAM_VOICE_HELPER",
    "TELEGRAM_VOICE_DIR",
    "H_UI_OFFICE_PARTICIPANT",
    "NO_ALERT_PUSH",
    "TELEGRAM_API_BASE",
)
_MAX_TENANT_ENV_BYTES = 256 * 1024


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


_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _is_loopback_host(host: str | None) -> bool:
    return bool(host) and host.lower() in _LOOPBACK_HOSTS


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
        port = parsed.port
    except ValueError:
        raise HuiLaunchConfigError("TELEGRAM_API_BASE is not a valid URL") from None
    if port is not None and not (1 <= port <= 65535):
        raise HuiLaunchConfigError("TELEGRAM_API_BASE port must be between 1 and 65535")
    if parsed.scheme != "http" or not parsed.hostname:
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must be a loopback http:// URL")
    if parsed.username is not None or parsed.password is not None:
        raise HuiLaunchConfigError("TELEGRAM_API_BASE must not embed credentials")
    if parsed.query or parsed.fragment or "?" in trimmed or "#" in trimmed:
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
        port = parsed.port
    except ValueError:
        raise HuiLaunchConfigError("BACKEND_URL is not a valid URL") from None
    if port is not None and not (1 <= port <= 65535):
        raise HuiLaunchConfigError("BACKEND_URL port must be between 1 and 65535")
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HuiLaunchConfigError("BACKEND_URL must use http:// or https:// with a host")
    if parsed.username is not None or parsed.password is not None:
        raise HuiLaunchConfigError("BACKEND_URL must not embed credentials")
    if parsed.query or parsed.fragment or "?" in trimmed or "#" in trimmed:
        raise HuiLaunchConfigError("BACKEND_URL must not include query or fragment")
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


def validate_backend_token(raw: str | None, *, env_name: str = "API_TOKEN") -> str:
    """Validate ``API_TOKEN`` / ``H_MESH_API_TOKEN``: non-empty printable ASCII without whitespace."""
    if not isinstance(raw, str) or not raw:
        raise HuiLaunchConfigError("API_TOKEN (or H_MESH_API_TOKEN) is required for telegram_hui")
    if not raw.isascii() or _has_control_or_newline(raw) or any(ch.isspace() for ch in raw):
        raise HuiLaunchConfigError(
            f"{env_name} must be a non-empty ASCII token without whitespace or control characters"
        )
    return raw


_O_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_O_DIR_WALK = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0) | _O_CLOEXEC
_O_DIR_OPEN = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0) | _O_CLOEXEC
_O_REG_OPEN = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | _O_CLOEXEC


def _close_fd(fd: int) -> None:
    try:
        os.close(fd)
    except OSError:
        pass


def _close_fds(fds: tuple[int, ...]) -> None:
    for fd in fds:
        _close_fd(fd)


class _FdOwner:
    """Plain object owning held descriptors so ``weakref.finalize`` can watch it."""


class _VoicePathIdentities:
    """Validated voice helper/dir paths together with held ``O_CLOEXEC`` pins.

    Keeping non-inheritable descriptors open on every walked ancestor and on
    both targets prevents ext4 inode reuse between initial validation and the
    final pre-``execve`` check: while the descriptors stay open, unlinking and
    recreating any ancestor or target cannot reuse its freed ``(st_dev, st_ino)``,
    and ``fstat(fd).st_nlink < 1`` catches unlinked pins directly.
    """

    def __init__(
        self,
        *,
        helper_path: str,
        helper_ancestors: tuple[tuple[int, int], ...],
        helper_id: tuple[int, int],
        dir_path: str,
        dir_ancestors: tuple[tuple[int, int], ...],
        dir_id: tuple[int, int],
        held_fds: tuple[int, ...],
    ) -> None:
        self.helper_path = helper_path
        self.helper_ancestors = helper_ancestors
        self.helper_id = helper_id
        self.dir_path = dir_path
        self.dir_ancestors = dir_ancestors
        self.dir_id = dir_id
        self._held_fds: tuple[int, ...] = held_fds
        self._owner = _FdOwner()
        self._release = weakref.finalize(self._owner, _close_fds, held_fds)

    @property
    def held_fds(self) -> tuple[int, ...]:
        return self._held_fds

    def close(self) -> None:
        self._held_fds = ()
        self._release()

    def __enter__(self) -> "_VoicePathIdentities":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()


def _walk_parent_dir_nofollow(
    parent_parts: tuple[str, ...], *, env_name: str, keep_fds: bool = False
) -> tuple[int, tuple[tuple[int, int], ...], list[int]]:
    """Open ``/`` and walk ``parent_parts`` with ``O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC``.

    Returns ``(parent_fd, ancestor_ids, held_fds)``. When ``keep_fds`` is True,
    ``held_fds`` owns every opened ancestor descriptor (including ``parent_fd``);
    when False, ``held_fds`` is empty and the caller owns closing ``parent_fd``.
    """
    cur_fd = -1
    held: list[int] = []
    ancestors: list[tuple[int, int]] = []
    committed = False
    try:
        cur_fd = os.open("/", _O_DIR_WALK)
        if keep_fds:
            held.append(cur_fd)
        root_st = os.fstat(cur_fd)
        if not stat.S_ISDIR(root_st.st_mode) or root_st.st_nlink < 1:
            raise HuiLaunchConfigError(f"{env_name} root directory is invalid")
        ancestors.append((root_st.st_dev, root_st.st_ino))
        for part in parent_parts:
            next_fd = os.open(part, _O_DIR_WALK, dir_fd=cur_fd)
            if keep_fds:
                held.append(next_fd)
            else:
                _close_fd(cur_fd)
            cur_fd = next_fd
            st = os.fstat(cur_fd)
            if not stat.S_ISDIR(st.st_mode) or st.st_nlink < 1:
                raise HuiLaunchConfigError(f"{env_name} parent component is not a valid directory")
            ancestors.append((st.st_dev, st.st_ino))
        committed = True
        return cur_fd, tuple(ancestors), held
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise HuiLaunchConfigError(f"{env_name} must not be or traverse a symlink") from None
        raise HuiLaunchConfigError(
            f"{env_name} does not exist or is unreadable ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if not committed:
            if keep_fds:
                _close_fds(tuple(held))
                held.clear()
            elif cur_fd >= 0:
                _close_fd(cur_fd)


def _inspect_voice_helper(
    raw_helper: str, *, keep_fds: bool = False
) -> tuple[str, tuple[tuple[int, int], ...], tuple[int, int], tuple[int, ...]]:
    if not os.path.isabs(raw_helper):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be an absolute path")
    if raw_helper.endswith("/"):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a readable regular file")
    if ".." in raw_helper.split("/"):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must not contain '..' segments")
    helper_path = Path(raw_helper)
    if ".." in helper_path.parts or len(helper_path.parts) < 2:
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a readable regular file")
    parent_fd, ancestors, held = _walk_parent_dir_nofollow(
        helper_path.parts[1:-1], env_name="TELEGRAM_VOICE_HELPER", keep_fds=keep_fds
    )
    leaf_fd = -1
    committed = False
    try:
        leaf_fd = os.open(helper_path.parts[-1], _O_REG_OPEN, dir_fd=parent_fd)
        leaf_st = os.fstat(leaf_fd)
        if not stat.S_ISREG(leaf_st.st_mode) or not (leaf_st.st_mode & 0o444) or leaf_st.st_nlink < 1:
            raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a readable regular file")
        if keep_fds:
            held.append(leaf_fd)
            leaf_fd = -1
            committed = True
            return str(helper_path), ancestors, (leaf_st.st_dev, leaf_st.st_ino), tuple(held)
        committed = True
        return str(helper_path), ancestors, (leaf_st.st_dev, leaf_st.st_ino), ()
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must not be or traverse a symlink") from None
        if exc.errno == errno.EISDIR:
            raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a readable regular file") from None
        raise HuiLaunchConfigError(
            f"TELEGRAM_VOICE_HELPER must be an existing readable regular file ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if leaf_fd >= 0:
            _close_fd(leaf_fd)
        if keep_fds:
            if not committed:
                _close_fds(tuple(held))
                held.clear()
        else:
            _close_fd(parent_fd)


def _inspect_voice_dir(
    raw_dir: str, *, keep_fds: bool = False
) -> tuple[str, tuple[tuple[int, int], ...], tuple[int, int], tuple[int, ...]]:
    if not os.path.isabs(raw_dir):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be an absolute path")
    if ".." in raw_dir.split("/"):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must not contain '..' segments")
    dir_path = Path(raw_dir)
    if ".." in dir_path.parts:
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must not contain '..' segments")
    parts = dir_path.parts
    parent_fd = -1
    held: list[int] = []
    leaf_fd = -1
    committed = False
    try:
        if len(parts) <= 1:
            ancestors: tuple[tuple[int, int], ...] = ()
            leaf_fd = os.open("/", _O_DIR_OPEN)
        else:
            parent_fd, ancestors, held = _walk_parent_dir_nofollow(
                parts[1:-1], env_name="TELEGRAM_VOICE_DIR", keep_fds=keep_fds
            )
            leaf_fd = os.open(parts[-1], _O_DIR_OPEN, dir_fd=parent_fd)
        leaf_st = os.fstat(leaf_fd)
        if not stat.S_ISDIR(leaf_st.st_mode) or leaf_st.st_nlink < 1:
            raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be a readable, searchable directory")
        # Proves search (+x) permission on the pinned directory descriptor itself.
        os.stat(".", dir_fd=leaf_fd)
        if not (leaf_st.st_mode & 0o444) or not (leaf_st.st_mode & 0o111):
            raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be a readable, searchable directory")
        if keep_fds:
            held.append(leaf_fd)
            leaf_fd = -1
            committed = True
            return str(dir_path), ancestors, (leaf_st.st_dev, leaf_st.st_ino), tuple(held)
        committed = True
        return str(dir_path), ancestors, (leaf_st.st_dev, leaf_st.st_ino), ()
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must not be or traverse a symlink") from None
        if exc.errno == errno.ENOTDIR:
            raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be a readable, searchable directory") from None
        raise HuiLaunchConfigError(
            f"TELEGRAM_VOICE_DIR must be an existing readable, searchable directory ({exc.strerror or type(exc).__name__})"
        ) from None
    finally:
        if leaf_fd >= 0:
            _close_fd(leaf_fd)
        if keep_fds:
            if not committed:
                _close_fds(tuple(held))
                held.clear()
        elif parent_fd >= 0:
            _close_fd(parent_fd)


def inspect_voice_env(env: Mapping[str, str]) -> _VoicePathIdentities | None:
    """Validate optional ``TELEGRAM_VOICE_HELPER`` and ``TELEGRAM_VOICE_DIR`` pair
    using no-follow descriptors and hold ``O_CLOEXEC`` pins on all ancestors and
    both targets until ``close()`` or ``os.execve()``.

    Both variables must be set together or both omitted/empty. The helper must
    be a printable, absolute, symlink-free, readable regular file (no ``+x``
    required: ``h-ui`` runs it via ``python -I -B -S <helper>``); the voice
    directory must be a printable, absolute, symlink-free, readable, searchable
    existing directory.
    """
    raw_helper = env.get("TELEGRAM_VOICE_HELPER")
    raw_dir = env.get("TELEGRAM_VOICE_DIR")

    if raw_helper is not None and not isinstance(raw_helper, str):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must be a string path")
    if raw_dir is not None and not isinstance(raw_dir, str):
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must be a string path")
    if raw_helper is not None and (_has_unsafe_chars(raw_helper) or not raw_helper.isprintable()):
        raise HuiLaunchConfigError(
            "TELEGRAM_VOICE_HELPER must be a single-line printable UTF-8 path without control characters"
        )
    if raw_dir is not None and (_has_unsafe_chars(raw_dir) or not raw_dir.isprintable()):
        raise HuiLaunchConfigError(
            "TELEGRAM_VOICE_DIR must be a single-line printable UTF-8 path without control characters"
        )

    helper_set = bool(raw_helper)
    dir_set = bool(raw_dir)
    if not helper_set and not dir_set:
        return None
    if helper_set != dir_set:
        raise HuiLaunchConfigError(
            "TELEGRAM_VOICE_HELPER and TELEGRAM_VOICE_DIR must both be set or both be unset"
        )

    assert raw_helper is not None and raw_dir is not None
    if raw_helper != raw_helper.strip():
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER must not have leading or trailing whitespace")
    if raw_dir != raw_dir.strip():
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR must not have leading or trailing whitespace")
    helper_path, helper_ancestors, helper_id, helper_fds = _inspect_voice_helper(raw_helper, keep_fds=True)
    try:
        dir_path, dir_ancestors, dir_id, dir_fds = _inspect_voice_dir(raw_dir, keep_fds=True)
    except BaseException:
        _close_fds(helper_fds)
        raise
    return _VoicePathIdentities(
        helper_path=helper_path,
        helper_ancestors=helper_ancestors,
        helper_id=helper_id,
        dir_path=dir_path,
        dir_ancestors=dir_ancestors,
        dir_id=dir_id,
        held_fds=helper_fds + dir_fds,
    )


def verify_voice_identities(expected: _VoicePathIdentities) -> None:
    """Re-verify held ``O_CLOEXEC`` pins (``st_nlink >= 1``) and current
    no-follow path walks immediately before ``os.execve``."""
    if not expected.held_fds:
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER or TELEGRAM_VOICE_DIR pin is closed before launch")
    for fd in expected.held_fds:
        try:
            if os.fstat(fd).st_nlink < 1:
                raise HuiLaunchConfigError(
                    "TELEGRAM_VOICE_HELPER, TELEGRAM_VOICE_DIR, or an ancestor changed before launch"
                )
        except OSError:
            raise HuiLaunchConfigError(
                "TELEGRAM_VOICE_HELPER or TELEGRAM_VOICE_DIR pin is invalid before launch"
            ) from None
    _hp, helper_ancestors, helper_id, _ = _inspect_voice_helper(expected.helper_path, keep_fds=False)
    if helper_ancestors != expected.helper_ancestors or helper_id != expected.helper_id:
        raise HuiLaunchConfigError("TELEGRAM_VOICE_HELPER or its parent directory changed before launch")
    _dp, dir_ancestors, dir_id, _ = _inspect_voice_dir(expected.dir_path, keep_fds=False)
    if dir_ancestors != expected.dir_ancestors or dir_id != expected.dir_id:
        raise HuiLaunchConfigError("TELEGRAM_VOICE_DIR or its parent directory changed before launch")


def validate_voice_env(env: Mapping[str, str]) -> tuple[str | None, str | None]:
    """Validate optional ``TELEGRAM_VOICE_HELPER`` and ``TELEGRAM_VOICE_DIR`` pair."""
    identities = inspect_voice_env(env)
    if identities is None:
        return None, None
    try:
        return identities.helper_path, identities.dir_path
    finally:
        identities.close()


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


def normalize_no_alert_push(raw: str | None) -> str | None:
    """Validate and normalize optional ``NO_ALERT_PUSH`` (ASCII-space-trimmed ``'0'`` or ``'1'``)."""
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str) or _has_control_or_newline(raw):
        raise HuiLaunchConfigError("NO_ALERT_PUSH must be '0' or '1'")
    trimmed = raw.strip(" ")
    if trimmed not in ("0", "1"):
        raise HuiLaunchConfigError("NO_ALERT_PUSH must be '0' or '1'")
    return trimmed


validate_no_alert_push = normalize_no_alert_push


def _open_regular_nofollow_walk(path: Path) -> int:
    """Open ``path`` as a regular file via a component-by-component no-follow
    directory walk (supporting both absolute and relative paths).

    Raises ``FileNotFoundError`` if absent, ``HuiLaunchConfigError`` on unsafe
    paths (``..``, symlinks, non-regular targets), or ``OSError`` on I/O errors.
    """
    raw_str = str(path)
    if ".." in raw_str.split("/") or ".." in path.parts:
        raise HuiLaunchConfigError("unsafe '..' component in tenant env path")
    parts = path.parts
    if not parts:
        raise HuiLaunchConfigError("empty tenant env path")
    cur_fd = -1
    leaf_fd = -1
    try:
        if path.is_absolute():
            if len(parts) < 2:
                raise HuiLaunchConfigError("tenant env path is not a regular file")
            cur_fd = os.open("/", _O_DIR_WALK)
            parent_parts = parts[1:-1]
            leaf = parts[-1]
        else:
            cur_fd = os.open(".", _O_DIR_WALK)
            parent_parts = parts[:-1]
            leaf = parts[-1]
        if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
            raise HuiLaunchConfigError("tenant env walk root is not a directory")
        for part in parent_parts:
            if part in ("", "."):
                continue
            try:
                next_fd = os.open(part, _O_DIR_WALK, dir_fd=cur_fd)
            except FileNotFoundError:
                raise
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise HuiLaunchConfigError("symlinked or non-directory ancestor in tenant env path") from None
                raise
            _close_fd(cur_fd)
            cur_fd = next_fd
            if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
                raise HuiLaunchConfigError("non-directory ancestor in tenant env path")
        try:
            leaf_fd = os.open(leaf, _O_REG_OPEN, dir_fd=cur_fd)
        except FileNotFoundError:
            raise
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise HuiLaunchConfigError("symlinked tenant env file") from None
            if exc.errno == errno.EISDIR:
                raise HuiLaunchConfigError("non-regular tenant env file") from None
            raise
        if not stat.S_ISREG(os.fstat(leaf_fd).st_mode):
            raise HuiLaunchConfigError("non-regular tenant env file")
        result_fd = leaf_fd
        leaf_fd = -1
        return result_fd
    finally:
        if leaf_fd >= 0:
            _close_fd(leaf_fd)
        if cur_fd >= 0:
            _close_fd(cur_fd)


def _read_persisted_tenant_env_safe(tenant: str) -> tuple[dict[str, str], list[str]]:
    """Read persisted ``<state_dir>/<tenant>/env`` via a component-by-component
    no-follow walk, preserving raw values (without stripping) for strict validation."""
    try:
        valid_tenant = validate_segment(tenant)
    except KeyError:
        raise HuiLaunchConfigError("invalid tenant name") from None
    try:
        path = tenant_env_path(valid_tenant)
    except (RuntimeError, OSError, ValueError):
        return {}, [
            "warning: could not resolve persisted tenant env path while preserving optional hui settings"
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
                return {}, ["warning: ignoring oversized tenant env file while preserving optional hui settings"]
            chunks.append(chunk)
        text = b"".join(chunks).decode("utf-8")
    except FileNotFoundError:
        return {}, []
    except HuiLaunchConfigError as exc:
        return {}, [f"warning: ignoring {exc} while preserving optional hui settings"]
    except (OSError, UnicodeDecodeError) as exc:
        return {}, [
            f"warning: could not read persisted tenant env while preserving optional hui settings "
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


def filter_optional_hui_env(
    env: Mapping[str, str], *, persisted: Mapping[str, str] | None = None
) -> tuple[dict[str, str], list[str]]:
    """Resolve and validate the optional ``TELEGRAM_MODE=hui`` env keys for
    preservation across a ``setup.sh`` tenant-env rewrite.

    Precedence matches ``setup.sh``'s ``ENV_TENANT_GET``: a non-empty ambient
    value in ``env`` overrides ``persisted``; otherwise ``persisted`` is used.
    Every present key is validated with the exact ``services.telegram_hui``
    rules; invalid values (and any half-configured or invalid voice pair) are
    dropped with a secret-free warning rather than persisted.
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

    raw_helper = _pick("TELEGRAM_VOICE_HELPER")
    raw_dir = _pick("TELEGRAM_VOICE_DIR")
    if raw_helper is not None or raw_dir is not None:
        voice_input: dict[str, str] = {}
        if raw_helper is not None:
            voice_input["TELEGRAM_VOICE_HELPER"] = raw_helper
        if raw_dir is not None:
            voice_input["TELEGRAM_VOICE_DIR"] = raw_dir
        try:
            helper_path, dir_path = validate_voice_env(voice_input)
        except HuiLaunchConfigError as exc:
            warnings.append(
                f"warning: dropping invalid voice config (TELEGRAM_VOICE_HELPER/TELEGRAM_VOICE_DIR): {exc}"
            )
        else:
            if helper_path is not None and dir_path is not None:
                kept["TELEGRAM_VOICE_HELPER"] = helper_path
                kept["TELEGRAM_VOICE_DIR"] = dir_path

    raw_participant = _pick("H_UI_OFFICE_PARTICIPANT")
    if raw_participant is not None:
        try:
            participant = validate_office_participant(raw_participant)
        except HuiLaunchConfigError as exc:
            warnings.append(f"warning: dropping invalid H_UI_OFFICE_PARTICIPANT: {exc}")
        else:
            if participant is not None:
                kept["H_UI_OFFICE_PARTICIPANT"] = participant

    raw_no_alert = _pick("NO_ALERT_PUSH")
    if raw_no_alert is not None:
        try:
            no_alert = validate_no_alert_push(raw_no_alert)
        except HuiLaunchConfigError as exc:
            warnings.append(f"warning: dropping invalid NO_ALERT_PUSH: {exc}")
        else:
            if no_alert is not None:
                kept["NO_ALERT_PUSH"] = no_alert

    raw_api_base = _pick("TELEGRAM_API_BASE")
    if raw_api_base is not None:
        try:
            api_base = validate_loopback_telegram_api_base(raw_api_base)
        except HuiLaunchConfigError as exc:
            warnings.append(f"warning: dropping invalid TELEGRAM_API_BASE: {exc}")
        else:
            if api_base is None:
                warnings.append("warning: dropping invalid TELEGRAM_API_BASE: must not be blank whitespace")
            else:
                kept["TELEGRAM_API_BASE"] = api_base

    return kept, warnings


def filter_optional_hui_env_for_tenant(
    tenant: str, *, environ: Mapping[str, str] | None = None
) -> tuple[dict[str, str], list[str]]:
    """Read ``<state_dir>/<tenant>/env`` safely and filter optional hui keys."""
    source = os.environ if environ is None else environ
    persisted, read_warnings = _read_persisted_tenant_env_safe(tenant)
    kept, val_warnings = filter_optional_hui_env(source, persisted=persisted)
    return kept, read_warnings + val_warnings


def _resolve_state_dir(env: Mapping[str, str]) -> Path:
    raw_configured = env.get("H_MESH_STATE_DIR")
    if raw_configured is not None and not isinstance(raw_configured, str):
        raise HuiLaunchConfigError("H_MESH_STATE_DIR must be a string path")
    if isinstance(raw_configured, str) and _has_unsafe_chars(raw_configured):
        raise HuiLaunchConfigError("H_MESH_STATE_DIR must be a single-line UTF-8 path without control characters")
    configured = (raw_configured or "").strip()
    if configured:
        try:
            return Path(configured).expanduser()
        except (RuntimeError, OSError, ValueError):
            raise HuiLaunchConfigError("H_MESH_STATE_DIR could not be resolved") from None
    home = (env.get("HOME") or "").strip()
    if home:
        return Path(home) / ".h-mesh"
    try:
        return Path.home() / ".h-mesh"
    except (RuntimeError, OSError, ValueError):
        raise HuiLaunchConfigError("H_MESH_STATE_DIR could not be resolved") from None


def _build_hui_env_with_identities(
    env: Mapping[str, str], *, pod: str, tenant: str
) -> tuple[dict[str, str], _VoicePathIdentities | None]:
    """Build the minimal allowlisted environment and capture voice path identities."""
    bot_token = validate_bot_token(env.get("TELEGRAM_BOT_TOKEN"))

    raw_allowed_env = env.get("TELEGRAM_ALLOWED_CHAT_IDS")
    raw_chat_env = env.get("TELEGRAM_CHAT_ID")
    if raw_allowed_env is not None and raw_allowed_env != "":
        allowed_id = validate_single_positive_chat_id(raw_allowed_env, env_name="TELEGRAM_ALLOWED_CHAT_IDS")
    else:
        allowed_id = validate_single_positive_chat_id(raw_chat_env, env_name="TELEGRAM_CHAT_ID")

    try:
        no_alert_push = normalize_no_alert_push(env.get("NO_ALERT_PUSH")) == "1"
    except HuiLaunchConfigError:
        no_alert_push = False

    raw_api_url = env.get("API_URL")
    raw_legacy_api_url = env.get("H_MESH_API_URL")
    if isinstance(raw_api_url, str) and _has_control_or_newline(raw_api_url):
        raise HuiLaunchConfigError("API_URL must be a valid single-line URL")
    if isinstance(raw_legacy_api_url, str) and _has_control_or_newline(raw_legacy_api_url):
        raise HuiLaunchConfigError("H_MESH_API_URL must be a valid single-line URL")

    raw_internal_port = env.get("API_INTERNAL_HTTP_PORT")
    if (
        raw_internal_port is not None
        and raw_internal_port != ""
        and not (isinstance(raw_legacy_api_url, str) and raw_legacy_api_url.strip())
    ):
        from services.web_hui import WebHuiConfigError, _parse_optional_internal_http_port

        try:
            internal_port = _parse_optional_internal_http_port(env)
        except WebHuiConfigError as exc:
            raise HuiLaunchConfigError(str(exc)) from None
        candidate_backend_url = f"http://127.0.0.1:{internal_port}"
    else:
        candidate_backend_url = derive_api_url(env)
    backend_url, is_https = validate_backend_url(candidate_backend_url)

    raw_api_token = env.get("API_TOKEN")
    raw_legacy_token = env.get("H_MESH_API_TOKEN")
    if raw_api_token is not None and raw_api_token != "":
        backend_token = validate_backend_token(raw_api_token, env_name="API_TOKEN")
    else:
        backend_token = validate_backend_token(raw_legacy_token, env_name="H_MESH_API_TOKEN")

    ca_file: str | None = None
    if is_https:
        raw_ca = env.get("API_CA_CERT")
        raw_legacy_ca = env.get("H_MESH_CA_CERT")
        if raw_ca is not None and raw_ca != "":
            ca_file = validate_ca_file(raw_ca, env_name="API_CA_CERT")
        elif raw_legacy_ca is not None and raw_legacy_ca != "":
            ca_file = validate_ca_file(raw_legacy_ca, env_name="H_MESH_CA_CERT")

    api_base = validate_loopback_telegram_api_base(env.get("TELEGRAM_API_BASE"))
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
    if office_participant is not None:
        child["H_UI_OFFICE_PARTICIPANT"] = office_participant
    child["H_UI_SCOPE"] = f"{pod}/{tenant}"

    # Acquire voice FD pins last, after all other inputs have been validated and
    # resolved, and close them immediately on any exception before ownership
    # passes to the caller.
    voice_identities = inspect_voice_env(env)
    try:
        if voice_identities is not None:
            child["TELEGRAM_VOICE_HELPER"] = voice_identities.helper_path
            child["TELEGRAM_VOICE_DIR"] = voice_identities.dir_path
        return child, voice_identities
    except BaseException:
        if voice_identities is not None:
            voice_identities.close()
        raise


def build_hui_env(env: Mapping[str, str], *, pod: str, tenant: str) -> dict[str, str]:
    """Build the minimal allowlisted environment for ``h_ui.surfaces.telegram_office``.

    Never copies ``REDIS_URL``, provider credentials, or arbitrary host variables.
    """
    child, voice_identities = _build_hui_env_with_identities(env, pod=pod, tenant=tenant)
    if voice_identities is not None:
        voice_identities.close()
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


def main(argv: Sequence[str] | None = None) -> None:
    args = [] if argv is None else list(argv)
    if args:
        if len(args) == 3 and args[0] == "--filter-optional-env" and args[1] == "--tenant":
            try:
                kept, warnings = filter_optional_hui_env_for_tenant(args[2], environ=os.environ)
            except HuiLaunchConfigError as exc:
                print(f"error: {exc}", file=sys.stderr)
                raise SystemExit(2) from None
            for warning in warnings:
                print(warning, file=sys.stderr)
            for key in OPTIONAL_HUI_ENV_KEYS:
                if key in kept:
                    print(f"{key}={kept[key]}")
            return
        print(
            "error: usage: python -m services.telegram_hui [--filter-optional-env --tenant <tenant>]",
            file=sys.stderr,
        )
        raise SystemExit(2)

    pod, tenant = require_daemon_identity()
    configure_logging()
    from services.web_hui import WebHuiConfigError, parse_backend_wait_seconds, wait_for_backend_ready

    try:
        backend_wait_seconds = parse_backend_wait_seconds(os.environ.get("H_UI_BACKEND_WAIT_SECONDS"))
    except WebHuiConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(2) from None

    voice_identities: _VoicePathIdentities | None = None
    try:
        child_env, voice_identities = _build_hui_env_with_identities(os.environ, pod=pod, tenant=tenant)
        launch_argv = build_hui_argv(os.environ)

        if backend_wait_seconds > 0.0:
            stop_flag = [False]

            def _on_signal(_signum: int, _frame: object) -> None:
                stop_flag[0] = True

            prev_sigterm = signal.signal(signal.SIGTERM, _on_signal)
            prev_sigint = signal.signal(signal.SIGINT, _on_signal)
            try:
                ok, wait_reason = wait_for_backend_ready(
                    child_env["BACKEND_URL"],
                    timeout=backend_wait_seconds,
                    ca_file=child_env.get("BACKEND_CA_FILE"),
                    stop_flag=stop_flag,
                )
            finally:
                signal.signal(signal.SIGTERM, prev_sigterm)
                signal.signal(signal.SIGINT, prev_sigint)
            if not ok:
                if voice_identities is not None:
                    voice_identities.close()
                    voice_identities = None
                if stop_flag[0]:
                    raise SystemExit(0)
                print(f"error: {wait_reason}", file=sys.stderr)
                raise SystemExit(1)

        _ensure_state_home(Path(child_env["XDG_STATE_HOME"]))
        _redirect_stdin_to_devnull()
        if voice_identities is not None:
            verify_voice_identities(voice_identities)
    except HuiLaunchConfigError as exc:
        if voice_identities is not None:
            voice_identities.close()
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(2) from None
    except OSError as exc:
        if voice_identities is not None:
            voice_identities.close()
        print(f"error: could not prepare h-ui state directory: {exc.strerror or type(exc).__name__}", file=sys.stderr)
        raise SystemExit(2) from None
    except BaseException:
        if voice_identities is not None:
            voice_identities.close()
        raise

    try:
        os.execve(launch_argv[0], launch_argv, child_env)
    finally:
        if voice_identities is not None:
            voice_identities.close()


if __name__ == "__main__":
    main(sys.argv[1:])
