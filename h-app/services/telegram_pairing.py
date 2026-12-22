"""One-link Telegram pairing helper for ``TELEGRAM_MODE=hui``.

Run BEFORE starting ``telegram_hui`` so two pollers never clash on one bot
token. Refuses to run while any live ``telegram_*`` daemon pidfile exists for
the tenant, reads the bot token from hidden prompt (``getpass``) or
``--token-stdin`` (never argv), verifies it with ``getMe``, pairs via one-link
``https://t.me/<username>?start=<nonce>`` (or direct positive ``--chat-id``),
and persists ``TELEGRAM_MODE=hui``, ``TELEGRAM_BOT_TOKEN``,
``TELEGRAM_CHAT_ID``, and ``TELEGRAM_ALLOWED_CHAT_IDS`` into
``<state_dir>/<tenant>/env`` (mode ``0600``).
"""

from __future__ import annotations

import argparse
import fcntl
import getpass
import http.client
import json
import math
import os
import re
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import warnings
from collections.abc import Mapping, Sequence
from pathlib import Path

from core.config import state_dir
from lib.profile_env import has_symlink_component
from services.daemon_identity import identity_arg
from services.daemons import (
    ALL_DAEMON_MODULES,
    _open_owned_pidfd,
    _read_pid,
)
from services.telegram_hui import (
    HuiLaunchConfigError,
    validate_bot_token,
    validate_loopback_telegram_api_base,
    validate_single_positive_chat_id,
)
from services.tenant_config import read_tenant_env, tenant_env_path, write_tenant_env

DEFAULT_TELEGRAM_API_BASE = "https://api.telegram.org"
DEFAULT_PAIR_TIMEOUT_S = 120.0
DEFAULT_POLL_STEP_S = 10
_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{1,64}$")


class PairingError(RuntimeError):
    """Secret-free pairing error."""

    def __init__(self, message: str, *, exit_code: int = 2):
        super().__init__(message)
        self.exit_code = exit_code


def _resolve_run_dir(tenant: str, run_dir_arg: str | None = None, env: Mapping[str, str] | None = None) -> Path:
    if run_dir_arg:
        return Path(run_dir_arg)
    source = os.environ if env is None else env
    configured = (source.get("H_MESH_RUN_DIR") or "").strip()
    if configured:
        return Path(configured)
    # Match services.daemons.resolve_config exactly so H_MESH_STATE_DIR cannot miss a live poller.
    return Path.home() / ".h-mesh" / "run" / tenant


def ensure_no_live_telegram_poller(run_dir: Path, *, tenant: str, env: Mapping[str, str] | None = None) -> None:
    """Refuse pairing if any ``telegram_*`` daemon is live or unverified for this tenant.

    Shares ``services.daemons._open_owned_pidfd`` classification and allows ONLY
    proven ``"stale"`` or ``"mismatch"`` pidfiles, failing closed on ``"owned"``,
    ``"unverified"``, corrupt, or unreadable pidfiles.
    """
    telegram_daemons = sorted(name for name in ALL_DAEMON_MODULES if name.startswith("telegram_"))
    env_dict = dict(env) if env is not None else None
    for name in telegram_daemons:
        pidfile = run_dir / f"{name}.pid"
        read = _read_pid(pidfile)
        if read.unreadable:
            raise PairingError(
                f"cannot read {pidfile}; stop running Telegram daemons for tenant '{tenant}' before pairing",
                exit_code=2,
            )
        if read.corrupt:
            raise PairingError(
                f"corrupt pidfile at {pidfile}; stop running Telegram daemons for tenant '{tenant}' before pairing",
                exit_code=2,
            )
        if read.pid is None:
            continue
        pidfd, status = _open_owned_pidfd(read.pid, name, pidfile, env_dict)
        try:
            if status in ("stale", "mismatch"):
                continue
            raise PairingError(
                f"refusing to pair while '{name}' (pid {read.pid}, status={status}) is running or unverified for tenant '{tenant}'; stop it first",
                exit_code=2,
            )
        finally:
            if pidfd is not None:
                try:
                    os.close(pidfd)
                except OSError:
                    pass


def _resolve_api_base(env: Mapping[str, str]) -> str:
    try:
        override = validate_loopback_telegram_api_base(env.get("TELEGRAM_API_BASE"))
    except HuiLaunchConfigError as exc:
        raise PairingError(str(exc), exit_code=2) from None
    return override or DEFAULT_TELEGRAM_API_BASE


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redirects are not permitted", headers, fp)


def _bot_api_call(
    api_base: str,
    token: str,
    method: str,
    *,
    params: dict[str, object] | None = None,
    timeout_s: float = 15.0,
) -> object:
    """Call a Telegram Bot API method without ever leaking ``token`` in errors."""
    url = f"{api_base}/bot{token}/{method}"
    data: bytes | None = None
    headers = {"Accept": "application/json"}
    if params:
        data = json.dumps(params, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"
    try:
        req = urllib.request.Request(url, data=data, headers=headers, method="POST" if data is not None else "GET")
        handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
        if api_base != DEFAULT_TELEGRAM_API_BASE:
            # Loopback override must never route through ambient HTTP_PROXY/HTTPS_PROXY.
            handlers.append(urllib.request.ProxyHandler({}))
        opener = urllib.request.build_opener(*handlers)
        with opener.open(req, timeout=max(1.0, timeout_s)) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        raise PairingError(
            f"Telegram Bot API {method} failed with HTTP {exc.code}",
            exit_code=1,
        ) from None
    except urllib.error.URLError:
        raise PairingError(
            f"Telegram Bot API {method} request failed (network/transport error)",
            exit_code=2,
        ) from None
    except (http.client.HTTPException, OSError, UnicodeError, ValueError):
        raise PairingError(
            f"Telegram Bot API {method} failed (HTTP/connection error)",
            exit_code=2,
        ) from None

    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError):
        raise PairingError(
            f"Telegram Bot API {method} returned invalid JSON",
            exit_code=2,
        ) from None

    if not isinstance(payload, dict) or payload.get("ok") is not True:
        code = payload.get("error_code") if isinstance(payload, dict) else None
        suffix = f" (error_code={code})" if isinstance(code, int) and not isinstance(code, bool) else ""
        raise PairingError(f"Telegram Bot API {method} returned ok=false{suffix}", exit_code=1)
    return payload.get("result")


def verify_bot_token(api_base: str, token: str, *, timeout_s: float = 15.0) -> str:
    """Verify token via ``getMe`` and return the bot's validated username."""
    result = _bot_api_call(api_base, token, "getMe", timeout_s=timeout_s)
    if not isinstance(result, dict):
        raise PairingError("Telegram Bot API getMe returned unexpected result", exit_code=1)
    username = result.get("username")
    if not isinstance(username, str) or not _USERNAME_RE.fullmatch(username):
        raise PairingError("Telegram Bot API getMe did not return a valid bot username", exit_code=1)
    return username


def _match_start_update(update: object, nonce: str) -> tuple[int, str] | None:
    """Return ``(update_id, chat_id_str)`` only for a private positive chat matching ``/start <nonce>``."""
    if not isinstance(update, dict):
        return None
    update_id = update.get("update_id")
    if not isinstance(update_id, int) or isinstance(update_id, bool) or update_id < 0:
        return None
    msg = update.get("message")
    if not isinstance(msg, dict):
        return None
    chat = msg.get("chat")
    if not isinstance(chat, dict) or chat.get("type") != "private":
        return None
    chat_id = chat.get("id")
    if not isinstance(chat_id, int) or isinstance(chat_id, bool) or chat_id <= 0:
        return None
    chat_id_str = str(chat_id)
    try:
        validate_single_positive_chat_id(chat_id_str, env_name="TELEGRAM_CHAT_ID")
    except HuiLaunchConfigError:
        return None
    text = msg.get("text")
    if not isinstance(text, str) or not text.isascii() or not nonce.isascii():
        return None
    parts = text.strip().split()
    if len(parts) == 2 and parts[0] == "/start" and secrets.compare_digest(parts[1], nonce):
        return update_id, chat_id_str
    return None


def wait_for_pairing(
    api_base: str,
    token: str,
    *,
    nonce: str,
    timeout_s: float = DEFAULT_PAIR_TIMEOUT_S,
    poll_step_s: int = DEFAULT_POLL_STEP_S,
) -> str:
    """Poll ``getUpdates`` until a private positive chat sends ``/start <nonce>``."""
    deadline = time.monotonic() + timeout_s
    offset: int | None = None

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise PairingError(
                f"timed out after {int(timeout_s)}s waiting for private /start <nonce> message",
                exit_code=1,
            )
        step = max(0, min(int(poll_step_s), max(1, int(remaining))))
        params: dict[str, object] = {
            "timeout": step,
            "allowed_updates": ["message"],
        }
        if offset is not None:
            params["offset"] = offset
        t0 = time.monotonic()
        updates = _bot_api_call(api_base, token, "getUpdates", params=params, timeout_s=step + 5.0)
        if not isinstance(updates, list):
            raise PairingError("Telegram Bot API getUpdates returned non-list result", exit_code=2)

        for update in updates:
            matched = _match_start_update(update, nonce)
            if matched is not None:
                matched_uid, chat_id_str = matched
                try:
                    _bot_api_call(
                        api_base,
                        token,
                        "getUpdates",
                        params={"offset": matched_uid + 1, "timeout": 0, "limit": 1},
                        timeout_s=5.0,
                    )
                except PairingError:
                    pass
                return chat_id_str
            if isinstance(update, dict):
                uid = update.get("update_id")
                if isinstance(uid, int) and not isinstance(uid, bool) and uid >= 0:
                    offset = uid + 1 if offset is None else max(offset, uid + 1)

        if not updates and (time.monotonic() - t0) < 0.05:
            left = deadline - time.monotonic()
            if left > 0:
                time.sleep(min(0.05, left))


def persist_hui_telegram_config(tenant: str, *, token: str, chat_id: str) -> Path:
    """Persist ``TELEGRAM_MODE=hui``, token, and paired private chat ID to ``<state_dir>/<tenant>/env`` (0600)."""
    path = tenant_env_path(tenant)
    if has_symlink_component(path) or has_symlink_component(path.with_name("env.lock")):
        raise PairingError("refusing symlinked tenant env path", exit_code=2)
    path.parent.mkdir(parents=True, exist_ok=True)
    with os.fdopen(
        os.open(path.with_name("env.lock"), os.O_RDWR | os.O_CREAT, 0o600),
        "r+",
    ) as lock:
        os.fchmod(lock.fileno(), 0o600)
        fcntl.lockf(lock, fcntl.LOCK_EX)
        values = read_tenant_env(tenant)
        values["TELEGRAM_MODE"] = "hui"
        values["TELEGRAM_BOT_TOKEN"] = token
        values["TELEGRAM_CHAT_ID"] = chat_id
        values["TELEGRAM_ALLOWED_CHAT_IDS"] = chat_id
        values.pop("TELEGRAM_VOICE", None)
        values.pop("TELEGRAM_ALERT_CHAT_IDS", None)
        write_tenant_env(tenant, values)
    return path


def _read_token(*, from_stdin: bool) -> str:
    if from_stdin:
        try:
            raw = sys.stdin.readline().rstrip("\r\n")
        except OSError:
            raise PairingError("failed to read TELEGRAM_BOT_TOKEN from stdin", exit_code=2) from None
    else:
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("error", getpass.GetPassWarning)
                raw = getpass.getpass("Telegram Bot Token: ")
        except (getpass.GetPassWarning, EOFError, OSError):
            raise PairingError(
                "cannot securely prompt for TELEGRAM_BOT_TOKEN without a TTY; use --token-stdin",
                exit_code=2,
            ) from None
    try:
        return validate_bot_token(raw)
    except HuiLaunchConfigError as exc:
        raise PairingError(str(exc), exit_code=2) from None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m services.telegram_pairing",
        description="Pair a Telegram bot for TELEGRAM_MODE=hui via one-link /start or direct private chat ID.",
    )
    parser.add_argument(
        "--tenant",
        type=identity_arg,
        default=os.environ.get("TENANT", "default"),
        help="Tenant name (default: $TENANT or 'default')",
    )
    parser.add_argument(
        "--run-dir",
        default=None,
        help="Daemon run directory to check for live telegram_* pollers (default: $H_MESH_RUN_DIR or ~/.h-mesh/run/<tenant>)",
    )
    parser.add_argument(
        "--token-stdin",
        action="store_true",
        help="Read TELEGRAM_BOT_TOKEN from stdin instead of hidden getpass prompt (never pass tokens on argv)",
    )
    parser.add_argument(
        "--chat-id",
        default=None,
        help="Direct positive numeric private chat ID (skips one-link getUpdates polling)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_PAIR_TIMEOUT_S,
        help=f"Seconds to wait for /start <nonce> in one-link mode (default: {int(DEFAULT_PAIR_TIMEOUT_S)})",
    )
    parser.add_argument(
        "--poll-step",
        type=int,
        default=DEFAULT_POLL_STEP_S,
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args(argv)

    if not math.isfinite(args.timeout) or args.timeout <= 0 or args.timeout > 3600:
        print("error: --timeout must be between 0 and 3600 seconds", file=sys.stderr)
        return 2

    try:
        run_dir = _resolve_run_dir(args.tenant, args.run_dir, os.environ)
        ensure_no_live_telegram_poller(run_dir, tenant=args.tenant, env=os.environ)
        api_base = _resolve_api_base(os.environ)

        direct_chat_id: str | None = None
        if args.chat_id is not None:
            try:
                direct_chat_id = validate_single_positive_chat_id(args.chat_id, env_name="--chat-id")
            except HuiLaunchConfigError as exc:
                raise PairingError(str(exc), exit_code=2) from None

        token = _read_token(from_stdin=args.token_stdin)
        # Re-check live pollers after blocking token input, right before contacting Bot API.
        ensure_no_live_telegram_poller(run_dir, tenant=args.tenant, env=os.environ)
        username = verify_bot_token(api_base, token)

        if direct_chat_id is not None:
            chat_id = direct_chat_id
        else:
            nonce = secrets.token_urlsafe(16)
            print(f"Open this link in Telegram to pair @{username}:", flush=True)
            print(f"  https://t.me/{username}?start={nonce}", flush=True)
            print(f"Or send this message directly to @{username}:", flush=True)
            print(f"  /start {nonce}", flush=True)
            chat_id = wait_for_pairing(
                api_base,
                token,
                nonce=nonce,
                timeout_s=args.timeout,
                poll_step_s=args.poll_step,
            )

        env_path = persist_hui_telegram_config(args.tenant, token=token, chat_id=chat_id)
        print(f"Paired @{username} for tenant '{args.tenant}' (TELEGRAM_MODE=hui, chat_id={chat_id}) -> {env_path}")
        return 0
    except PairingError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return exc.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
