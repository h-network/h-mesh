"""Host-side ``h-mesh web`` (``h-mesh-web``) operator CLI for ``WEB_MODE=hui``.

Submodes (mutually exclusive):
  * ``h-mesh web --link [--tenant T] [--json]`` -- safely read the private
    ``0600`` ``<run_dir>/web-hui.link`` file (``O_NOFOLLOW | O_NONBLOCK``,
    UID-checked, regular file) and print the one-time browser launch link.
  * ``h-mesh web --reissue [--tenant T] [--pod P] [--venv V] [--json]`` --
    cleanly restart the running ``web_hui`` daemon via ``services.daemons``,
    wait for a fresh ``web-hui.link`` with a distinct launch token, and print
    it.

Human output refuses non-TTY stdout (parity with ``h-mesh pair``) so launch
tokens cannot accidentally leak into redirected logs; pass ``--json``
explicitly for non-TTY automation.
"""

from __future__ import annotations

import argparse
import errno
import json
import os
import stat
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from core.keys import validate_segment
from services import daemons as daemon_svc
from services.web_hui import (
    LINK_FILENAME,
    LINK_TTL_SECONDS,
    STATUS_FILENAME,
    TARGET_MODULE,
    WebHuiConfigError,
    resolve_run_dir,
    validate_launch_link,
)

_O_CLOEXEC = getattr(os, "O_CLOEXEC", 0)
_O_DIR_WALK = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0) | _O_CLOEXEC
_O_REG_OPEN = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | _O_CLOEXEC
_MAX_LINK_BYTES = 1024
_MAX_STATUS_BYTES = 2048
_VALID_STATUS_STATES = frozenset({"starting", "ready", "degraded"})
_MAX_FUTURE_MTIME_SKEW_SECONDS = 5.0
REISSUE_WAIT_SECONDS = 30.0
REISSUE_POLL_SECONDS = 0.1

_PRIVATE_WARNING = (
    "Warning: this one-time launch link grants full operator access to this office — "
    "do not share it or paste it into logs."
)


class WebLinkError(ValueError):
    """Secret-free error reading or reissuing ``web-hui.link``."""


class WebLinkExpiredError(WebLinkError):
    """Raised when ``web-hui.link`` is older than the 120 s launch-token lifetime."""


def _close_fd(fd: int) -> None:
    try:
        os.close(fd)
    except OSError:
        pass


def _stdout_is_tty() -> bool:
    isatty = getattr(sys.stdout, "isatty", None)
    if not callable(isatty):
        return False
    try:
        return bool(isatty())
    except Exception:
        return False


def _has_control(value: str) -> bool:
    return any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in value)


def _valid_utf8(value: str) -> bool:
    try:
        value.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _resolve_target_run_dir(tenant_arg: str | None, environ: Mapping[str, str]) -> tuple[Path, str | None]:
    """Resolve ``(run_dir, tenant_or_none)`` matching ``h-mesh pair`` / ``services.daemons``."""
    tenant: str | None = None
    if tenant_arg is not None:
        if not tenant_arg or _has_control(tenant_arg) or not _valid_utf8(tenant_arg):
            raise WebLinkError("invalid tenant name")
        try:
            tenant = validate_segment(tenant_arg)
        except KeyError as exc:
            raise WebLinkError(f"invalid tenant name: {exc}") from None
    else:
        env_tenant = environ.get("TENANT")
        if env_tenant:
            if _has_control(env_tenant) or not _valid_utf8(env_tenant):
                raise WebLinkError("invalid tenant name")
            try:
                tenant = validate_segment(env_tenant)
            except KeyError as exc:
                raise WebLinkError(f"invalid tenant name: {exc}") from None

    if tenant is not None:
        try:
            return resolve_run_dir(environ, tenant), tenant
        except WebHuiConfigError as exc:
            raise WebLinkError(str(exc)) from None

    run_dir_env = environ.get("H_MESH_RUN_DIR")
    if run_dir_env:
        if _has_control(run_dir_env) or not _valid_utf8(run_dir_env) or ".." in run_dir_env.split("/"):
            raise WebLinkError("invalid H_MESH_RUN_DIR")
        try:
            path = Path(run_dir_env).expanduser()
        except (RuntimeError, OSError, ValueError):
            raise WebLinkError("invalid H_MESH_RUN_DIR") from None
        if ".." in path.parts:
            raise WebLinkError("invalid H_MESH_RUN_DIR")
        if not path.is_absolute():
            path = Path.cwd() / path
        return path, None

    raise WebLinkError("tenant is required (pass --tenant, set $TENANT, or set $H_MESH_RUN_DIR)")


def read_link_file_safe(
    run_dir: Path,
    *,
    max_age_seconds: float | None = LINK_TTL_SECONDS,
) -> tuple[str, str, str]:
    """Read and validate ``<run_dir>/web-hui.link`` safely via no-follow walk.

    Verifies every ancestor is a real directory (no symlinks), the leaf is a
    regular file (not symlink/FIFO/socket/dir), owned by ``os.geteuid()``,
    with mode ``0600`` (no group/other bits), bounded size, fresh within
    ``max_age_seconds`` (default 120 s), and valid
    ``http://<loopback-bind>/#launch=<token>`` format.

    Raises ``FileNotFoundError`` if absent, ``WebLinkExpiredError`` if older
    than ``max_age_seconds``, or ``WebLinkError`` on any unsafe/malformed state.
    """
    if not run_dir.is_absolute():
        raise WebLinkError("run directory must be an absolute path")
    if ".." in str(run_dir).split("/") or ".." in run_dir.parts:
        raise WebLinkError("unsafe '..' component in run directory path")
    parts = run_dir.parts
    euid = os.geteuid()
    cur_fd = -1
    leaf_fd = -1
    try:
        cur_fd = os.open("/", _O_DIR_WALK)
        if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
            raise WebLinkError("run directory root is invalid")
        for part in parts[1:]:
            if part in ("", "."):
                continue
            try:
                next_fd = os.open(part, _O_DIR_WALK, dir_fd=cur_fd)
            except FileNotFoundError:
                raise
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise WebLinkError(f"refusing symlinked path component in {run_dir}") from None
                if exc.errno == errno.ENOTDIR:
                    raise WebLinkError(f"run directory path is not a directory: {run_dir}") from None
                raise WebLinkError(
                    f"could not open run directory ({exc.strerror or type(exc).__name__})"
                ) from None
            _close_fd(cur_fd)
            cur_fd = next_fd
            if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
                raise WebLinkError(f"run directory path is not a directory: {run_dir}")

        dir_st = os.fstat(cur_fd)
        if dir_st.st_uid != euid:
            raise WebLinkError(f"refusing run directory owned by another user: {run_dir}")

        try:
            leaf_fd = os.open(LINK_FILENAME, _O_REG_OPEN, dir_fd=cur_fd)
        except FileNotFoundError:
            raise
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise WebLinkError(f"refusing symlinked link file: {run_dir / LINK_FILENAME}") from None
            if exc.errno == errno.EISDIR:
                raise WebLinkError(f"link file path is not a regular file: {run_dir / LINK_FILENAME}") from None
            raise WebLinkError(
                f"could not read link file ({exc.strerror or type(exc).__name__})"
            ) from None

        st = os.fstat(leaf_fd)
        if not stat.S_ISREG(st.st_mode):
            raise WebLinkError(f"link file path is not a regular file: {run_dir / LINK_FILENAME}")
        if st.st_uid != euid:
            raise WebLinkError(f"refusing link file owned by another user: {run_dir / LINK_FILENAME}")
        if st.st_mode & 0o077:
            raise WebLinkError(
                f"refusing link file with unsafe permissions (expected 0600): {run_dir / LINK_FILENAME}"
            )
        if st.st_size > _MAX_LINK_BYTES:
            raise WebLinkError("link file exceeds maximum allowed size")
        if max_age_seconds is not None:
            age = time.time() - st.st_mtime
            if age < -_MAX_FUTURE_MTIME_SKEW_SECONDS or age >= max_age_seconds:
                raise WebLinkExpiredError(
                    "launch link has expired or has an invalid timestamp (120 s lifetime); "
                    "existing browser sessions remain active — "
                    "run 'h-mesh web --reissue' to restart web_hui with a fresh 120 s link (ends existing sessions)"
                )

        raw_bytes = os.read(leaf_fd, _MAX_LINK_BYTES + 1)
        if len(raw_bytes) > _MAX_LINK_BYTES:
            raise WebLinkError("link file exceeds maximum allowed size")
        try:
            text = raw_bytes.decode("ascii")
        except UnicodeDecodeError:
            raise WebLinkError("link file contains non-ASCII data") from None
        lines = text.splitlines()
        if len(lines) != 1:
            raise WebLinkError("link file must contain a single launch link line")
        try:
            return validate_launch_link(lines[0])
        except WebHuiConfigError as exc:
            raise WebLinkError(str(exc)) from None
    finally:
        if leaf_fd >= 0:
            _close_fd(leaf_fd)
        if cur_fd >= 0:
            _close_fd(cur_fd)


def _check_web_hui_pid_state(run_dir: Path, env: Mapping[str, str] | None = None) -> str:
    """Return ``'running'``, ``'absent'``, ``'stale'``, or ``'unverified'`` for ``web_hui.pid``."""
    pidfile = run_dir / "web_hui.pid"
    pid_read = daemon_svc._read_pid(pidfile)
    if pid_read.pid is None:
        if pid_read.unreadable or pid_read.corrupt:
            return "unverified"
        return "absent"
    pidfd, status = daemon_svc._open_owned_pidfd(
        pid_read.pid, "web_hui", pidfile, dict(env) if env is not None else None
    )
    if pidfd is not None:
        _close_fd(pidfd)
    if status == "owned":
        return "running"
    if status in ("stale", "mismatch"):
        return "stale"
    return "unverified"


def _emit_link(link: str, bind: str, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps({"url": link, "bind": bind, "origin": f"http://{bind}"}, separators=(",", ":")))
        return
    print(_PRIVATE_WARNING)
    print(link)


def read_status_file_safe(run_dir: Path) -> dict[str, str] | None:
    """Safely read secret-free ``<run_dir>/web-hui.status`` via no-follow walk.

    Verifies symlink-free directories, caller-owned regular file with mode 0600,
    bounded size, and valid JSON schema. Returns ``None`` on any absent, unsafe,
    or malformed status file (fail-closed, never raises).
    """
    if not run_dir.is_absolute() or ".." in str(run_dir).split("/") or ".." in run_dir.parts:
        return None
    parts = run_dir.parts
    euid = os.geteuid()
    cur_fd = -1
    leaf_fd = -1
    try:
        cur_fd = os.open("/", _O_DIR_WALK)
        if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
            return None
        for part in parts[1:]:
            if part in ("", "."):
                continue
            next_fd = os.open(part, _O_DIR_WALK, dir_fd=cur_fd)
            _close_fd(cur_fd)
            cur_fd = next_fd
            if not stat.S_ISDIR(os.fstat(cur_fd).st_mode):
                return None
        dir_st = os.fstat(cur_fd)
        if dir_st.st_uid != euid:
            return None
        leaf_fd = os.open(STATUS_FILENAME, _O_REG_OPEN, dir_fd=cur_fd)
        st = os.fstat(leaf_fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != euid or (st.st_mode & 0o077):
            return None
        if st.st_size > _MAX_STATUS_BYTES:
            return None
        raw_bytes = os.read(leaf_fd, _MAX_STATUS_BYTES + 1)
        if len(raw_bytes) > _MAX_STATUS_BYTES:
            return None
        data = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(data, dict):
            return None
        state = data.get("state")
        reason = data.get("reason", "")
        updated_at = data.get("updated_at", "")
        if state not in _VALID_STATUS_STATES or not isinstance(reason, str) or not isinstance(updated_at, str):
            return None
        if _has_control(reason) or not _valid_utf8(reason) or _has_control(updated_at) or not _valid_utf8(updated_at):
            return None
        return {"state": state, "reason": reason[:240], "updated_at": updated_at[:64]}
    except (OSError, ValueError, UnicodeDecodeError):
        return None
    finally:
        if leaf_fd >= 0:
            _close_fd(leaf_fd)
        if cur_fd >= 0:
            _close_fd(cur_fd)


def _unlink_stale_file_safe(run_dir: Path, filename: str) -> None:
    """Safely remove an existing caller-owned regular file under ``run_dir`` via no-follow walk."""
    if not run_dir.is_absolute() or ".." in str(run_dir).split("/") or ".." in run_dir.parts:
        return
    euid = os.geteuid()
    cur_fd = -1
    try:
        cur_fd = os.open("/", _O_DIR_WALK)
        for part in run_dir.parts[1:]:
            if part in ("", "."):
                continue
            next_fd = os.open(part, _O_DIR_WALK, dir_fd=cur_fd)
            _close_fd(cur_fd)
            cur_fd = next_fd
        dir_st = os.fstat(cur_fd)
        if not stat.S_ISDIR(dir_st.st_mode) or dir_st.st_uid != euid:
            return
        st = os.lstat(filename, dir_fd=cur_fd)
        if stat.S_ISREG(st.st_mode) and st.st_uid == euid:
            os.unlink(filename, dir_fd=cur_fd)
    except OSError:
        pass
    finally:
        if cur_fd >= 0:
            _close_fd(cur_fd)


def _unlink_stale_link_safe(run_dir: Path) -> None:
    """Safely remove an existing caller-owned regular ``web-hui.link`` via no-follow walk."""
    _unlink_stale_file_safe(run_dir, LINK_FILENAME)


def _format_degraded_or_starting_status(run_dir: Path, *, pid_state: str) -> str | None:
    status_info = read_status_file_safe(run_dir)
    if status_info is None:
        return None
    state = status_info["state"]
    reason = status_info["reason"]
    if state == "degraded":
        detail = reason or "web_hui degraded"
        return f"error: web surface not running: {detail}"
    if state == "starting" and pid_state == "running":
        detail = reason or "initializing"
        return f"error: web surface not running: starting ({detail})"
    return None


def _handle_link(run_dir: Path, *, as_json: bool) -> int:
    pid_state = _check_web_hui_pid_state(run_dir)
    if pid_state == "stale":
        status_msg = _format_degraded_or_starting_status(run_dir, pid_state=pid_state)
        if status_msg is not None:
            print(status_msg, file=sys.stderr)
        else:
            print(
                "error: web_hui is not running (stale pidfile); "
                "enable WEB_MODE=hui and run 'h-mesh start' or 'h-mesh web --reissue'",
                file=sys.stderr,
            )
        return 1
    if pid_state == "unverified":
        print(
            "error: web_hui pidfile is corrupt or unverified; refusing to trust link file",
            file=sys.stderr,
        )
        return 1
    try:
        link, bind, _token = read_link_file_safe(run_dir)
    except FileNotFoundError:
        status_msg = _format_degraded_or_starting_status(run_dir, pid_state=pid_state)
        if status_msg is not None:
            print(status_msg, file=sys.stderr)
        elif pid_state == "running":
            print(
                f"error: web_hui is running but {run_dir / LINK_FILENAME} is absent "
                "(either still starting or its 120 s one-time launch link has expired; "
                "open browser sessions stay active, or run 'h-mesh web --reissue' to restart "
                "web_hui with a fresh 120 s link, ending existing sessions)",
                file=sys.stderr,
            )
        else:
            print(
                f"error: web_hui is not running or {run_dir / LINK_FILENAME} is absent "
                "(set WEB_MODE=hui and start daemons with 'h-mesh start')",
                file=sys.stderr,
            )
        return 1
    except WebLinkError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    _emit_link(link, bind, as_json=as_json)
    return 0


def _resolve_reissue_runtime(
    *,
    pod_arg: str | None,
    tenant: str,
    venv_arg: str | None,
    environ: Mapping[str, str],
) -> tuple[Path, Path, dict[str, str]]:
    """Resolve ``(python_path, run_dir, daemon_env)`` for restarting ``web_hui``."""
    raw_pod = pod_arg if pod_arg is not None else environ.get("POD", "default")
    if not raw_pod or _has_control(raw_pod) or not _valid_utf8(raw_pod):
        raise WebLinkError("invalid pod name")
    try:
        pod = validate_segment(raw_pod)
    except KeyError as exc:
        raise WebLinkError(f"invalid pod name: {exc}") from None

    run_dir = resolve_run_dir(environ, tenant)
    if venv_arg:
        python = Path(venv_arg) / "bin" / "python"
    elif environ.get("VIRTUAL_ENV"):
        python = Path(environ["VIRTUAL_ENV"]) / "bin" / "python"
    else:
        repo_venv_py = daemon_svc.REPO_ROOT / ".venv" / "bin" / "python"
        python = repo_venv_py if repo_venv_py.exists() else Path(sys.executable)

    existing_pythonpath = environ.get("PYTHONPATH")
    h_app_path = str(daemon_svc.REPO_ROOT / "h-app")
    pythonpath = f"{existing_pythonpath}{os.pathsep}{h_app_path}" if existing_pythonpath else h_app_path

    env = daemon_svc.merged_daemon_env(tenant, base_env=dict(environ))
    env.update({
        "POD": pod,
        "TENANT": tenant,
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": pythonpath,
        "H_MESH_RUN_DIR": str(run_dir),
    })
    return python, run_dir, env


def _handle_reissue(
    *,
    pod_arg: str | None,
    tenant: str | None,
    venv_arg: str | None,
    as_json: bool,
    environ: Mapping[str, str],
    wait_seconds: float = REISSUE_WAIT_SECONDS,
) -> int:
    if tenant is None:
        print(
            "error: --reissue requires a tenant (pass --tenant or set $TENANT)",
            file=sys.stderr,
        )
        return 2

    try:
        python, run_dir, env = _resolve_reissue_runtime(
            pod_arg=pod_arg, tenant=tenant, venv_arg=venv_arg, environ=environ
        )
    except (WebLinkError, WebHuiConfigError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if not python.exists():
        print(f"error: no python executable at {python}", file=sys.stderr)
        return 1

    try:
        web_mode = daemon_svc._normalize_web_mode(env.get("WEB_MODE"))
    except daemon_svc.DaemonError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if web_mode != "hui":
        print(
            "error: WEB_MODE=hui is not enabled for this tenant; refusing to start web_hui",
            file=sys.stderr,
        )
        return 1
    if not (env.get("API_TOKEN") or env.get("H_MESH_API_TOKEN")):
        print(
            "error: API_TOKEN is not configured for this tenant; cannot start web_hui",
            file=sys.stderr,
        )
        return 1

    prior_token: str | None = None
    try:
        _prior_link, _prior_bind, prior_token = read_link_file_safe(run_dir, max_age_seconds=None)
    except (FileNotFoundError, WebLinkError):
        prior_token = None

    def _log(msg: str) -> None:
        if not as_json:
            print(msg, file=sys.stderr)

    err = daemon_svc._stop_one(
        "web_hui", run_dir / "web_hui.pid", log=_log, env=env, quiet_if_absent=True, strict=True
    )
    if err is not None:
        print(f"error: {err}", file=sys.stderr)
        return 1

    # Remove any leftover link/status files while web_hui is stopped so polling waits for the fresh launch.
    _unlink_stale_link_safe(run_dir)
    _unlink_stale_file_safe(run_dir, STATUS_FILENAME)

    try:
        pids = daemon_svc.start_daemons(
            python=python,
            run_dir=run_dir,
            env=env,
            daemon_modules={"web_hui": daemon_svc.OPTIONAL_DAEMON_MODULES["web_hui"]},
            log=_log,
        )
    except daemon_svc.DaemonError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    new_pid = pids.get("web_hui")
    if new_pid is None:
        status_msg = _format_degraded_or_starting_status(run_dir, pid_state="absent")
        if status_msg is not None:
            print(status_msg, file=sys.stderr)
        else:
            print(
                f"error: web_hui failed to start; check {run_dir / 'web_hui.log'}",
                file=sys.stderr,
            )
        return 1
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        try:
            link, bind, token = read_link_file_safe(run_dir)
        except FileNotFoundError:
            pass
        except WebLinkError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        else:
            if prior_token is None or token != prior_token:
                _emit_link(link, bind, as_json=as_json)
                return 0
        if not daemon_svc.pid_alive(new_pid):
            status_msg = _format_degraded_or_starting_status(run_dir, pid_state="absent")
            if status_msg is not None:
                print(status_msg, file=sys.stderr)
            else:
                print(
                    f"error: web_hui exited before publishing a fresh {LINK_FILENAME}; "
                    f"check {run_dir / 'web_hui.log'}",
                    file=sys.stderr,
                )
            return 1
        time.sleep(min(REISSUE_POLL_SECONDS, max(0.0, deadline - time.monotonic())))

    status_msg = _format_degraded_or_starting_status(run_dir, pid_state="running")
    if status_msg is not None:
        print(status_msg, file=sys.stderr)
    else:
        print(
            f"error: timed out waiting for web_hui to publish a fresh {LINK_FILENAME}; "
            f"check {run_dir / 'web_hui.log'}",
            file=sys.stderr,
        )
    return 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="h-mesh web",
        description=f"Print or reissue the one-time browser launch link for {TARGET_MODULE} (WEB_MODE=hui).",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--link",
        action="store_true",
        help=(
            "Read and print the current single-use 120 s launch link from <run_dir>/web-hui.link "
            "(open browser sessions keep running after the link expires)."
        ),
    )
    mode.add_argument(
        "--reissue",
        action="store_true",
        help=(
            "Restart web_hui (SIGTERM + fresh launch, ending existing browser sessions) "
            "and print the newly minted 120 s launch link."
        ),
    )
    parser.add_argument(
        "--tenant",
        default=None,
        help="Tenant name used to locate ~/.h-mesh/run/<tenant>/web-hui.link (default: $TENANT; $H_MESH_RUN_DIR takes precedence).",
    )
    parser.add_argument(
        "--pod",
        default=None,
        help="Pod name used by --reissue (default: $POD or 'default').",
    )
    parser.add_argument(
        "--venv",
        default=None,
        help="Virtual environment directory used by --reissue (default: $VIRTUAL_ENV, ./.venv, or current Python).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output structured JSON (required when stdout is not a TTY).",
    )
    return parser


def run(argv: Sequence[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    env = os.environ if environ is None else environ
    parser = _build_parser()
    try:
        args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    if not args.json and not _stdout_is_tty():
        print(
            "error: refusing to print a web launch link to a non-TTY stdout; "
            "run in an interactive terminal or pass --json explicitly for automation",
            file=sys.stderr,
        )
        return 1

    try:
        run_dir, tenant = _resolve_target_run_dir(args.tenant, env)
    except WebLinkError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    if args.link:
        return _handle_link(run_dir, as_json=args.json)
    return _handle_reissue(
        pod_arg=args.pod,
        tenant=tenant,
        venv_arg=args.venv,
        as_json=args.json,
        environ=env,
    )


def main(argv: Sequence[str] | None = None) -> None:
    raise SystemExit(run(argv))


if __name__ == "__main__":
    main()
