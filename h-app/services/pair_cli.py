"""Host-side ``h-mesh pair`` operator CLI for QR device pairing.

Talks to the running API server's local-only ``0600`` Unix control socket
(``$H_MESH_RUN_DIR/api-pair.sock``) via :class:`lib.device_pairing.PairingControlClient`.

Submodes (mutually exclusive):
  * ``h-mesh pair [--tenant T] [--url https://...] [--json]`` -- issue a 120 s
    one-time pairing invitation, render its QR code via ``qrencode -t ANSIUTF8``
    (payload piped on stdin, never in argv) when available, and print manual
    entry fields.
  * ``h-mesh pair --devices [--tenant T] [--json]`` -- list paired devices.
  * ``h-mesh pair --revoke <device_id> [--tenant T] [--json]`` -- revoke one
    paired device by its 16-lowercase-hex ID.

Never writes pairing codes or secrets to files or logs.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from core.keys import validate_segment
from lib.device_pairing import (
    SOCKET_NAME,
    PairingControlClient,
    PairingControlError,
    build_qr_payload,
    control_socket_path,
    group_code,
    normalize_code,
    validate_origin,
)
from lib.profile_env import has_symlink_component

_DEVICE_ID_RE = re.compile(r"^[0-9a-f]{16}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_QRENCODE_TIMEOUT_S = 5.0


def _has_control(value: str) -> bool:
    return any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in value)


def _valid_utf8(value: str) -> bool:
    try:
        value.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _resolve_socket_path(tenant_arg: str | None, socket_arg: str | None) -> Path:
    """Resolve and symlink-check the local ``api-pair.sock`` path; raises ValueError on invalid input."""
    if tenant_arg is not None and socket_arg is not None:
        raise ValueError("pass either --tenant or --socket, not both")
    if socket_arg is not None:
        if not socket_arg or _has_control(socket_arg) or not _valid_utf8(socket_arg):
            raise ValueError("invalid --socket path")
        path = Path(socket_arg)
    else:
        if tenant_arg is not None:
            if not tenant_arg or _has_control(tenant_arg) or not _valid_utf8(tenant_arg):
                raise ValueError("invalid tenant name")
            try:
                tenant = validate_segment(tenant_arg)
            except KeyError as exc:
                raise ValueError(f"invalid tenant name: {exc}") from None
            path = control_socket_path(tenant)
        else:
            env_tenant = os.environ.get("TENANT")
            run_dir_env = os.environ.get("H_MESH_RUN_DIR")
            if env_tenant:
                if _has_control(env_tenant) or not _valid_utf8(env_tenant):
                    raise ValueError("invalid tenant name")
                try:
                    tenant = validate_segment(env_tenant)
                except KeyError as exc:
                    raise ValueError(f"invalid tenant name: {exc}") from None
                path = control_socket_path(tenant)
            elif run_dir_env:
                if _has_control(run_dir_env) or not _valid_utf8(run_dir_env):
                    raise ValueError("invalid H_MESH_RUN_DIR")
                path = Path(run_dir_env) / SOCKET_NAME
            else:
                raise ValueError("tenant is required (pass --tenant, set $TENANT, or pass --socket)")

    path_str = str(path)
    if not path_str or _has_control(path_str) or not _valid_utf8(path_str) or ".." in path.parts:
        raise ValueError("invalid socket path")

    check_path = path if path.is_absolute() else (Path.cwd() / path)
    try:
        if has_symlink_component(check_path):
            raise ValueError(f"refusing symlinked socket path: {path}")
    except OSError as exc:
        raise ValueError(f"could not inspect socket path ({type(exc).__name__})") from None
    return check_path


def _stdout_is_tty() -> bool:
    isatty = getattr(sys.stdout, "isatty", None)
    if not callable(isatty):
        return False
    try:
        return bool(isatty())
    except Exception:
        return False


def _check_existing_socket(socket_path: Path) -> str | None:
    """Verify `socket_path` exists, is not a symlink, is a Unix socket, and is owned by our UID."""
    try:
        st = os.lstat(socket_path)
    except FileNotFoundError:
        return (
            f"error: could not reach the API pairing socket at {socket_path} (not found) "
            "— is the API running with TLS enabled?"
        )
    except OSError as exc:
        return f"error: could not inspect pairing socket at {socket_path} ({type(exc).__name__})"
    if stat.S_ISLNK(st.st_mode):
        return f"error: refusing symlinked socket path: {socket_path}"
    if not stat.S_ISSOCK(st.st_mode):
        return f"error: pairing socket path is not a Unix socket: {socket_path}"
    if st.st_uid != os.geteuid():
        return f"error: refusing pairing socket owned by another user: {socket_path}"
    return None


def _validate_issue_result(raw: Any) -> dict[str, Any]:
    """Strictly validate the ``issue`` reply shape returned by the control socket."""
    if not isinstance(raw, dict):
        raise ValueError("malformed issue reply")
    url = raw.get("url")
    cert_sha256 = raw.get("cert_sha256")
    code = raw.get("code")
    expires_in = raw.get("expires_in")
    qr_json = raw.get("qr_json")

    if not isinstance(url, str):
        raise ValueError("malformed url in issue reply")
    canonical_url = validate_origin(url)
    if not isinstance(cert_sha256, str) or not _SHA256_RE.fullmatch(cert_sha256):
        raise ValueError("malformed cert_sha256 in issue reply")
    if not isinstance(code, str) or normalize_code(code) != code:
        raise ValueError("malformed code in issue reply")
    if type(expires_in) is not int or expires_in <= 0:
        raise ValueError("malformed expires_in in issue reply")

    expected_grouped = group_code(code)
    grouped_code = raw.get("grouped_code", expected_grouped)
    if not isinstance(grouped_code, str) or grouped_code != expected_grouped:
        raise ValueError("malformed grouped_code in issue reply")

    expected_qr = build_qr_payload(canonical_url, cert_sha256, code)
    if not isinstance(qr_json, str) or qr_json != expected_qr:
        raise ValueError("malformed qr_json in issue reply")

    return {
        "url": canonical_url,
        "cert_sha256": cert_sha256,
        "code": code,
        "grouped_code": grouped_code,
        "expires_in": expires_in,
        "qr_json": qr_json,
    }


def _validate_devices_result(raw: Any) -> list[dict[str, str]]:
    """Strictly validate the ``devices`` reply list returned by the control socket."""
    if not isinstance(raw, list):
        raise ValueError("malformed devices reply")
    devices: list[dict[str, str]] = []
    for entry in raw:
        if not isinstance(entry, dict):
            raise ValueError("malformed device entry")
        device_id = entry.get("device_id")
        name = entry.get("name")
        created_at = entry.get("created_at")
        if (
            not isinstance(device_id, str)
            or not _DEVICE_ID_RE.fullmatch(device_id)
            or not isinstance(name, str)
            or not name
            or _has_control(name)
            or not _valid_utf8(name)
            or not isinstance(created_at, str)
            or _has_control(created_at)
            or not _valid_utf8(created_at)
        ):
            raise ValueError("malformed device entry")
        devices.append({"device_id": device_id, "name": name, "created_at": created_at})
    return devices


def _render_qr_terminal(qr_json: str) -> tuple[str | None, str | None]:
    """Render `qr_json` via ``qrencode -t ANSIUTF8`` on stdin (never in argv).

    Returns ``(rendered_qr, fallback_hint)``. Exactly one is non-None.
    """
    qrencode_bin = shutil.which("qrencode")
    if not qrencode_bin:
        return None, "qrencode not found on PATH; install qrencode for a terminal QR code or enter the fields below manually."
    try:
        proc = subprocess.run(
            [qrencode_bin, "-t", "ANSIUTF8"],
            input=qr_json.encode("utf-8"),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=_QRENCODE_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None, "qrencode failed to render the QR code; enter the fields below manually."
    if proc.returncode != 0 or not proc.stdout:
        return None, "qrencode failed to render the QR code; enter the fields below manually."
    rendered = proc.stdout.decode("utf-8", errors="replace").rstrip("\r\n")
    if not rendered:
        return None, "qrencode returned empty output; enter the fields below manually."
    return rendered, None


def _format_control_error(exc: PairingControlError, socket_path: Path) -> str:
    """Map control-socket errors to fixed static messages (never echoing arbitrary socket text)."""
    code = exc.code if isinstance(exc.code, str) else ""
    if code == "url_required":
        return "error: API binds a wildcard address; pass --url https://<host>[:<port>]"
    if code == "pairing_throttled":
        return "error: pairing is temporarily throttled after too many wrong codes; try again later"
    if code == "pairing_unavailable":
        return "error: pairing is unavailable (ensure API_TLS_CERT/API_TLS_KEY are configured and Redis is reachable)"
    if code == "unavailable":
        return (
            f"error: could not reach or verify the API pairing socket at {socket_path} "
            "— is the API running with TLS enabled?"
        )
    if code == "invalid_request":
        return "error: invalid pairing request"
    if code == "unknown_method":
        return "error: pairing control socket does not support this operation"
    return "error: pairing request failed"


def _format_devices_table(devices: Sequence[dict[str, str]]) -> str:
    if not devices:
        return "No paired devices."
    id_w = max(len("DEVICE_ID"), *(len(d["device_id"]) for d in devices))
    name_w = max(len("NAME"), *(len(d["name"]) for d in devices))
    lines = [f"{'DEVICE_ID':<{id_w}}  {'NAME':<{name_w}}  CREATED_AT"]
    for device in devices:
        lines.append(f"{device['device_id']:<{id_w}}  {device['name']:<{name_w}}  {device['created_at']}")
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="h-mesh pair",
        description="Issue a one-time QR pairing invitation or manage paired devices on this host.",
    )
    target = parser.add_mutually_exclusive_group()
    target.add_argument(
        "--tenant",
        default=None,
        help=(
            "Tenant name used to locate ~/.h-mesh/run/<tenant>/api-pair.sock "
            "(default: $TENANT; mutually exclusive with --socket; "
            "$H_MESH_RUN_DIR takes precedence over the tenant-derived directory even when --tenant is given)."
        ),
    )
    target.add_argument(
        "--socket",
        default=None,
        help="Explicit path to api-pair.sock (mutually exclusive with --tenant; overrides $TENANT and $H_MESH_RUN_DIR).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output structured JSON.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--url",
        default=None,
        help="Public HTTPS origin for the QR code (https://host[:port]; required on wildcard API binds).",
    )
    mode.add_argument(
        "--devices",
        action="store_true",
        help="List currently paired devices.",
    )
    mode.add_argument(
        "--revoke",
        metavar="DEVICE_ID",
        default=None,
        help="Revoke a paired device by its 16-lowercase-hex device_id.",
    )
    return parser


def run(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    # Validate mode-specific arguments BEFORE resolving socket or making IPC calls.
    canonical_url: str | None = None
    if args.url is not None:
        try:
            canonical_url = validate_origin(args.url)
        except ValueError as exc:
            print(f"error: invalid --url: {exc}", file=sys.stderr)
            return 2

    if args.revoke is not None:
        if not isinstance(args.revoke, str) or not _DEVICE_ID_RE.fullmatch(args.revoke):
            print("error: invalid device_id: must be 16 lowercase hex characters", file=sys.stderr)
            return 2

    is_human_issue = (not args.devices) and (args.revoke is None) and (not args.json)
    if is_human_issue and not _stdout_is_tty():
        print(
            "error: refusing to print a pairing QR/code to a non-TTY stdout; "
            "run in an interactive terminal or pass --json explicitly for automation",
            file=sys.stderr,
        )
        return 1

    try:
        socket_path = _resolve_socket_path(args.tenant, args.socket)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    sock_err = _check_existing_socket(socket_path)
    if sock_err is not None:
        print(sock_err, file=sys.stderr)
        return 1

    client = PairingControlClient(socket_path)

    if args.devices:
        try:
            raw_devices = client.devices()
        except PairingControlError as exc:
            print(_format_control_error(exc, socket_path), file=sys.stderr)
            return 1
        try:
            devices = _validate_devices_result(raw_devices)
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps({"devices": devices}, separators=(",", ":")))
        else:
            print(_format_devices_table(devices))
        return 0

    if args.revoke is not None:
        try:
            raw_revoke = client.call("revoke", device_id=args.revoke)
        except PairingControlError as exc:
            print(_format_control_error(exc, socket_path), file=sys.stderr)
            return 1
        if (
            not isinstance(raw_revoke, dict)
            or type(raw_revoke.get("revoked")) is not bool
            or raw_revoke.get("device_id") != args.revoke
        ):
            print("error: malformed revoke reply", file=sys.stderr)
            return 1
        revoked = raw_revoke["revoked"]
        if args.json:
            print(json.dumps({"revoked": revoked, "device_id": args.revoke}, separators=(",", ":")))
        elif revoked:
            print(f"Revoked device {args.revoke}.")
        else:
            print(f"Device {args.revoke} not found.", file=sys.stderr)
        return 0 if revoked else 1

    # Default mode: issue a new pairing invitation.
    try:
        raw_issue = client.issue(url=canonical_url)
    except PairingControlError as exc:
        print(_format_control_error(exc, socket_path), file=sys.stderr)
        return 1
    try:
        issue = _validate_issue_result(raw_issue)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if canonical_url is not None and issue["url"] != canonical_url:
        print("error: pairing reply url did not match requested --url", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(issue, separators=(",", ":")))
        return 0

    print("WARNING: This QR code and pairing code grant device access to this office. Display only in private.")
    rendered_qr, fallback_hint = _render_qr_terminal(issue["qr_json"])
    if rendered_qr is not None:
        print()
        print(rendered_qr)
        print()
    else:
        print(f"Note: {fallback_hint}")
    print(f"URL:     {issue['url']}")
    print(f"SHA-256: {issue['cert_sha256']}")
    print(f"Code:    {issue['grouped_code']}")
    print(f"Expires in {issue['expires_in']}s")
    return 0


def main(argv: Sequence[str] | None = None) -> None:
    rc = run(argv)
    if rc != 0:
        raise SystemExit(rc)


if __name__ == "__main__":
    main()
