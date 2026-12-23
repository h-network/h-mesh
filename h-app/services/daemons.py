"""Start/stop lifecycle for h-mesh's own background daemons.

The switch, tmux-reconciler, watchdog and inter-office reply relay are always-on -- setup.sh starts
and pidfiles them unconditionally (see its "5. Start required daemons"
step). The REST API, Telegram bot, and session door are optional: they only
start when the wizard's persisted config actually asks for them (see
enabled_daemon_modules). This module is the one place that knows which
daemons exist, where their pidfiles live, how to resolve the config
(pod/tenant/venv/tmux dir/env) they run with, and how to bring them up or
down cleanly -- shared by `h-mesh upgrade` (services.upgrade), `h-mesh
start` (this module's own main()), and `h-mesh stop`, so there is one
daemon-lifecycle implementation and one config-resolution path, not one per
caller.

⚠ Every console script in pyproject.toml's [project.scripts] belongs in
exactly one of three buckets, and it's worth checking a new one against
these before assuming it's covered:
  - a background daemon that belongs here (DAEMON_MODULES or
    OPTIONAL_DAEMON_MODULES) -- switch, tmux_reconciler, watchdog, api,
    telegram_bot, telegram_headless, telegram_hui, web_hui, session,
    openshell_reconciler, memory_indexer (only when its [memory]/Redis 8
    prerequisites hold).
  - a short-lived, per-message process the reconciler spawns on demand, not
    a persistent daemon at all -- modules.tmux.port and
    modules.openshell.port (see modules/office/port.py's own
    subprocess.Popen call). Never belongs here; it isn't missing, it's
    never meant to run unprompted.
  - a CLI a human or another script invokes directly, not something
    setup.sh starts in the background -- h-mesh (the dispatcher),
    h-mesh-agent, h-mesh-pair, h-mesh-web, h-mesh-clone-to-all, h-mesh-upgrade, h-mesh-start.
  - services.web_console (the browser console / Mini App gateway) is a
    real, persistent daemon-shaped process, but it isn't in
    pyproject.toml's scripts at all and has its own separate, documented
    deployment path (a Compose service, see clients/web/README.md) rather
    than setup.sh's bare-host bootstrap -- deliberately not added here; a
    future ticket that actually wires that deployment path would decide
    this, not a silent inclusion alongside the tmux-based daemons above.

This inventory is exactly how the watchdog and session gaps were found
(2026-09 -- neither was in DAEMON_MODULES/OPTIONAL_DAEMON_MODULES, so
setup.sh/h-mesh start/h-mesh upgrade never started them, and
h-mesh-watchdog/h-mesh-session existed as console scripts nothing in the
documented install path ever invoked) -- the same audit is the fastest way
to catch a third instance before a user does.
"""

import argparse
import json
import logging
import os
import re
import select
import signal
import subprocess
import sys
import time
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from services.tenant_config import read_tenant_env
from services.daemon_identity import identity_arg

REPO_ROOT = Path(__file__).resolve().parents[2]
_ASCII_DECIMAL_RE = re.compile(r"^[0-9]+$")
_MAX_PID = 2_147_483_647

# Add here if setup.sh's own daemon-start step ever grows another one.
# ⚠ watchdog needs no credentials -- just POD/TENANT/REDIS_URL, same as
# switch/tmux_reconciler -- and every multi-agent office wants presence
# sampling and stall/silence alerting from the first hire on, not only once
# someone happens to configure Telegram. That's what makes it always-on
# rather than folded into OPTIONAL_DAEMON_MODULES below.
DAEMON_MODULES = {
    "switch": "core.service",
    "tmux_reconciler": "services.tmux_reconciler",
    "watchdog": "services.watchdog",
    # An idle supervisor discovers the first office added after startup;
    # worker connections exist only while that office is recorded in Redis.
    "interoffice_relay": "services.interoffice_relay",
}

# Started only when the wizard's collected config asks for them (see
# enabled_daemon_modules below) -- unlike DAEMON_MODULES, not every install
# wants these running.
# ⚠ session (the WebSocket terminal-streaming door behind the Telegram
# bot's "watch" command, and the web console's terminal view) is NOT
# always-on like watchdog: modules.session.app.SessionSettings.from_env()
# hard-raises RuntimeError without API_TOKEN. setup.sh generates that token
# for Telegram, while an operator can opt into the API alone by setting it
# explicitly. Session remains a Telegram companion, not part of API-only
# startup, and is not folded into DAEMON_MODULES.
OPTIONAL_DAEMON_MODULES = {
    "api": "services.api",
    "telegram_bot": "services.telegram_bot",
    "telegram_headless": "services.telegram_headless",
    "telegram_hui": "services.telegram_hui",
    "web_hui": "services.web_hui",
    "session": "services.session",
    "openshell_reconciler": "services.openshell_reconciler",
    "memory_indexer": "services.memory_indexer",
}

# The full universe of daemons this install could ever have running, past or
# present. stop_daemons() checks against this (not just DAEMON_MODULES) so a
# daemon that was enabled in a previous run and isn't wanted anymore still
# gets stopped, not orphaned.
ALL_DAEMON_MODULES = {**DAEMON_MODULES, **OPTIONAL_DAEMON_MODULES}

# Optional UI surfaces are non-fatal during office startup: if one fails to
# start, log a degraded warning and keep all core office daemons running rather
# than tearing down the office and crash-looping the container.
OPTIONAL_UI_DAEMONS: frozenset[str] = frozenset({
    "web_hui",
    "telegram_hui",
    "telegram_bot",
    "telegram_headless",
})


class DaemonError(RuntimeError):
    """A daemon failed to start cleanly."""


def _normalize_telegram_mode(raw: object) -> str:
    """Normalize TELEGRAM_MODE: '' / 'classic' -> '', 'headless' -> 'headless', 'hui' -> 'hui', 'off' -> 'off'."""
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise DaemonError(f"invalid TELEGRAM_MODE {raw!r}: must be 'classic', 'headless', 'hui', or 'off'")
    mode = raw.strip().lower()
    if mode in ("", "classic"):
        return ""
    if mode in ("headless", "hui", "off"):
        return mode
    raise DaemonError(f"invalid TELEGRAM_MODE {raw!r}: must be 'classic', 'headless', 'hui', or 'off'")


def _normalize_web_mode(raw: object) -> str:
    """Normalize WEB_MODE: '' / None -> '', 'hui' -> 'hui', 'off' -> 'off'."""
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise DaemonError(f"invalid WEB_MODE {raw!r}: must be 'hui' or 'off'")
    mode = raw.strip().lower()
    if mode in ("", "off"):
        return mode
    if mode == "hui":
        return mode
    raise DaemonError(f"invalid WEB_MODE {raw!r}: must be 'hui' or 'off'")


_MEMORY_PYTHON_MODULES = ("numpy", "onnxruntime", "tokenizers")
_memory_skip_noted: set[str] = set()


def memory_indexer_skip_reason(env: Mapping[str, str]) -> str | None:
    """Why the shared memory indexer must not start here, or None if it can.

    All of these must hold: not switched off (``H_MESH_MEMORY_ENABLED=0``), the ``[memory]``
    Python extra importable, the MiniLM model directory valid, and the office Redis offering
    Vector Sets (Redis 8). Cheap checks first; the Redis probe is last and read-only.
    A missing prerequisite is never an error: the office runs exactly as before without memory.
    """
    if str(env.get("H_MESH_MEMORY_ENABLED", "")).strip() == "0":
        return "disabled by H_MESH_MEMORY_ENABLED=0"
    import importlib.util

    missing = [name for name in _MEMORY_PYTHON_MODULES if importlib.util.find_spec(name) is None]
    if missing:
        return f"the [memory] extra is not installed (missing {', '.join(missing)})"
    from lib.redis_features import resolve_memory_model_dir, supports_vector_sets

    if resolve_memory_model_dir(environ=env, verify_checksums=True) is None:
        return "the MiniLM model directory is missing or invalid"
    try:
        import redis

        client = redis.Redis.from_url(
            env.get("REDIS_URL") or "redis://127.0.0.1:6379/0", socket_connect_timeout=2, socket_timeout=2,
        )
        try:
            vector_sets = supports_vector_sets(client)
        finally:
            client.close()
    except Exception:
        return "Redis could not be reached to check for Vector Sets"
    return None if vector_sets else "the Redis server has no Vector Sets (needs Redis 8)"


def _note_memory_indexer_skipped(reason: str) -> None:
    """One info line per reason per process, not one per call."""
    if reason not in _memory_skip_noted:
        _memory_skip_noted.add(reason)
        logging.getLogger("daemons").info("memory indexer not started: %s", reason)


def _openshell_clusters_registered(env: Mapping[str, str]) -> bool:
    """Whether this office has named OpenShell clusters registered in Redis (`POST /clusters`).

    Needs the office identity (POD and TENANT) and a Redis that answers within two seconds; anything less is
    "no", so a start never fails or stalls for want of this optional daemon. The cluster registry is read when the
    daemons start: registering the FIRST cluster of an office that has no `OPENSHELL_GATEWAY_ENDPOINT` takes effect
    at the next `h-mesh start` / upgrade (later ones are picked up by the running reconciler).
    """
    pod, tenant = str(env.get("POD") or "").strip(), str(env.get("TENANT") or "").strip()
    if not pod or not tenant:
        return False
    try:
        import redis

        from lib.openshell_clusters import has_clusters

        client = redis.Redis.from_url(
            env.get("REDIS_URL") or "redis://127.0.0.1:6379/0", socket_connect_timeout=2, socket_timeout=2,
        )
        try:
            return has_clusters(client, pod, tenant)
        finally:
            client.close()
    except Exception:
        return False


def enabled_daemon_modules(env: dict) -> dict[str, str]:
    """The daemons this run should have running: the always-on set, plus the
    optional ones whose required config is actually present in env.

    A non-empty API_TOKEN explicitly enables the REST API independently of
    Telegram. A configured Telegram bot also enables the API it talks to:
    - ``TELEGRAM_MODE`` unset/empty or ``classic`` -> ``telegram_bot`` + ``session``.
    - ``TELEGRAM_MODE=headless`` -> ``telegram_headless`` only (no ``telegram_bot``
      or ``session``).
    - ``TELEGRAM_MODE=hui`` -> ``telegram_hui`` only (no ``telegram_bot``,
      ``telegram_headless``, or ``session``).
    - ``TELEGRAM_MODE=off`` -> disables all Telegram daemons even if credentials
      remain in a lower-precedence config layer.
    - Any unknown non-empty ``TELEGRAM_MODE`` fails closed with ``DaemonError``.
    ``WEB_MODE=hui`` (with ``API_TOKEN`` / ``H_MESH_API_TOKEN``) enables the
    isolated ``web_hui`` launcher (and ``api``); ``WEB_MODE=off`` or unset
    leaves it disabled; any other non-empty ``WEB_MODE`` fails closed with
    ``DaemonError``.
    A non-empty OPENSHELL_GATEWAY_ENDPOINT, or any named cluster registered in Redis, enables
    ``openshell_reconciler``.
    """
    modules = dict(DAEMON_MODULES)
    mode = _normalize_telegram_mode(env.get("TELEGRAM_MODE"))
    web_mode = _normalize_web_mode(env.get("WEB_MODE"))
    telegram_enabled = (
        mode != "off"
        and bool(env.get("TELEGRAM_BOT_TOKEN") and env.get("TELEGRAM_CHAT_ID"))
    )
    web_hui_enabled = (
        web_mode == "hui"
        and bool(env.get("API_TOKEN") or env.get("H_MESH_API_TOKEN"))
    )
    if env.get("API_TOKEN") or telegram_enabled or web_hui_enabled:
        modules["api"] = OPTIONAL_DAEMON_MODULES["api"]
    if telegram_enabled:
        if mode == "headless":
            modules["telegram_headless"] = OPTIONAL_DAEMON_MODULES["telegram_headless"]
        elif mode == "hui":
            modules["telegram_hui"] = OPTIONAL_DAEMON_MODULES["telegram_hui"]
        else:
            modules["telegram_bot"] = OPTIONAL_DAEMON_MODULES["telegram_bot"]
            # session backs the classic bot's "watch" command -- needs API_TOKEN,
            # which is generated when Telegram is configured. An API-only opt-in,
            # headless, or hui Telegram mode does not enable the tmux session door.
            modules["session"] = OPTIONAL_DAEMON_MODULES["session"]
    if web_hui_enabled:
        modules["web_hui"] = OPTIONAL_DAEMON_MODULES["web_hui"]
    if (env.get("OPENSHELL_GATEWAY_ENDPOINT") or "").strip() or _openshell_clusters_registered(env):
        modules["openshell_reconciler"] = OPTIONAL_DAEMON_MODULES["openshell_reconciler"]
    reason = memory_indexer_skip_reason(env)
    if reason is None:
        modules["memory_indexer"] = OPTIONAL_DAEMON_MODULES["memory_indexer"]
    else:
        _note_memory_indexer_skipped(reason)
    return modules

STOP_TIMEOUT_SECONDS = 10
HEALTH_CHECK_SECONDS = 3
HEALTH_POLL_SECONDS = 0.1


def pid_alive(pid: int) -> bool:
    """True if pid refers to a live process.

    ⚠ A zombie still answers `kill(pid, 0)` until its parent reaps it -- a
    daemon this process itself spawned and just sent SIGTERM/SIGKILL to
    would read as "alive" for however long nothing calls wait() on it,
    which is what stop_daemons()'s retry loop was doing: waiting the full
    STOP_TIMEOUT_SECONDS for a process that had already exited. Reap it
    first (non-blocking) if it's ours; a pid we didn't spawn (e.g. a
    previous run's daemon, already reparented to init) raises ECHILD here,
    and falls through to the plain existence check, which is correct for
    that case since init reaps its own children.
    """
    try:
        reaped_pid, _status = os.waitpid(pid, os.WNOHANG)
        if reaped_pid == pid:
            return False
    except ChildProcessError:
        pass
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


@dataclass(frozen=True)
class PidRead:
    """Result of one single read attempt on a pidfile.

    ``pid`` is None for two different facts a caller may need to tell
    apart: no pidfile was found (never existed, or another process
    reaped it -- these two are indistinguishable and mean the same thing
    to every caller: there is no usable pid on disk right now), and a
    pidfile that exists but whose content isn't a parseable pid.
    ``corrupt`` is True only for the second case. Most callers only need
    "is there a usable pid" (``.pid``); _stop_one uses ``.corrupt`` to
    decide whether there is a bad file worth actively removing and
    logging about, versus simply nothing to do.
    """

    pid: int | None
    corrupt: bool = False
    unreadable: bool = False


def _read_pid(pidfile: Path) -> PidRead:
    """A single read attempt, not check-then-read.

    A prior version called ``pidfile.exists()`` before ``read_text()`` --
    a real TOCTOU: a concurrent reaper (another process finishing the
    same pidfile's cleanup) can delete the file in the window between the
    two calls, turning a normal "not running" case into an unhandled
    FileNotFoundError that propagated out of stop_daemons() and aborted a
    teardown part-way through. Reproduced live under concurrent stress,
    not theorised (see the ticket for the traceback). ``read_text()``
    already has to handle "file absent" on its own (it always could,
    race or not), so the separate exists() guard added a TOCTOU window
    without buying any actual guarantee -- deleted rather than repaired.
    This removes the pathname check/use window; it is not a general
    atomic snapshot against concurrent content writes.
    """
    try:
        text = pidfile.read_text(encoding="utf-8")
    except FileNotFoundError:
        return PidRead(pid=None)
    except UnicodeDecodeError:
        return PidRead(pid=None, corrupt=True)
    except OSError:
        return PidRead(pid=None, unreadable=True)
    stripped = text.strip()
    if not stripped or len(stripped) > 10 or not _ASCII_DECIMAL_RE.fullmatch(stripped):
        return PidRead(pid=None, corrupt=True)
    pid = int(stripped, 10)
    if pid < 1 or pid > _MAX_PID:
        return PidRead(pid=None, corrupt=True)
    return PidRead(pid=pid)


def _identity_path(pidfile: Path) -> Path:
    return pidfile.with_suffix(pidfile.suffix + ".identity")


def _has_identity_file(pidfile: Path) -> bool:
    id_path = _identity_path(pidfile)
    try:
        return id_path.exists() or id_path.is_symlink()
    except OSError:
        return True


def _process_start_time(pid: int) -> str | None:
    """Read Linux /proc starttime (field 22), unique for one use of a PID."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        # comm is parenthesized and may itself contain spaces or ')'. Fields
        # after its final ')' begin at field 3; starttime is field 22.
        return stat[stat.rfind(")") + 2:].split()[19]
    except (IndexError, OSError):
        return None


def _legacy_start_time(pid: int, name: str, env: dict | None) -> str | None:
    """Authenticate a pre-identity-file daemon for one safe upgrade.

    A numeric legacy pidfile alone proves nothing. The live process must name
    the expected ``python -m`` module and carry the expected POD/TENANT. If any
    evidence is absent, callers fail closed and do not signal it.
    """
    if env is None:
        return None
    expected_module = ALL_DAEMON_MODULES[name]
    try:
        argv = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        environ = dict(
            item.split(b"=", 1)
            for item in Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
            if b"=" in item
        )
    except OSError:
        return None
    module_matches = any(
        argv[index:index + 2] == [b"-m", expected_module.encode()]
        for index in range(max(0, len(argv) - 1))
    )
    namespace_matches = (
        environ.get(b"POD") == str(env.get("POD", "")).encode()
        and environ.get(b"TENANT") == str(env.get("TENANT", "")).encode()
    )
    return _process_start_time(pid) if module_matches and namespace_matches else None


def _owned_start_time(
    pid: int, name: str, pidfile: Path, env: dict | None,
) -> tuple[str | None, str]:
    """Return (starttime, status), never guessing ownership from PID alone."""
    identity_path = _identity_path(pidfile)
    if not identity_path.exists():
        start_time = _legacy_start_time(pid, name, env)
        return (start_time, "owned" if start_time is not None else "unverified")
    try:
        identity = json.loads(identity_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError, TypeError, RecursionError):
        return None, "unverified"
    expected_module = ALL_DAEMON_MODULES.get(name)
    v = identity.get("v") if isinstance(identity, dict) else None
    id_pid = identity.get("pid") if isinstance(identity, dict) else None
    mod = identity.get("module") if isinstance(identity, dict) else None
    start_time = identity.get("start_time") if isinstance(identity, dict) else None
    if not isinstance(identity, dict) or (
        type(v) is not int
        or v != 1
        or type(id_pid) is not int
        or id_pid != pid
        or identity.get("name") != name
        or not isinstance(mod, str)
        or not mod
        or (expected_module is not None and mod != expected_module)
        or not isinstance(start_time, str)
        or not _ASCII_DECIMAL_RE.fullmatch(start_time)
    ):
        return None, "unverified"
    current_start_time = _process_start_time(pid)
    if current_start_time is None:
        return None, "unverified"
    if current_start_time != identity["start_time"]:
        return None, "mismatch"
    return current_start_time, "owned"


def _open_owned_pidfd(
    pid: int, name: str, pidfile: Path, env: dict | None,
) -> tuple[int | None, str]:
    """Bind ownership evidence to one process lifetime and return its pidfd.

    Opening the pidfd first prevents later signals from following a reused
    numeric PID.  Authentication reads still use ``/proc/<pid>``, so the final
    pidfd liveness check is essential: if the bound process exited and the PID
    was reused during those reads, the old pidfd is readable and the evidence
    is rejected.  Every acquisition/read/parse failure fails closed.
    """
    try:
        pidfd = os.pidfd_open(pid)
    except ProcessLookupError:
        return None, "stale"
    except (AttributeError, OSError, OverflowError, ValueError):
        return None, "unverified"
    try:
        _start_time, status = _owned_start_time(pid, name, pidfile, env)
        if status != "owned":
            os.close(pidfd)
            return None, status
        readable, _, _ = select.select([pidfd], [], [], 0)
        if readable:
            os.close(pidfd)
            return None, "stale"
        return pidfd, "owned"
    except Exception:
        os.close(pidfd)
        return None, "unverified"


def _remove_pidfiles(pidfile: Path) -> None:
    pidfile.unlink(missing_ok=True)
    _identity_path(pidfile).unlink(missing_ok=True)


def _reap_if_child(pid: int) -> None:
    """Reap a stopped daemon when this invocation is still its parent."""
    try:
        os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        pass


def _stop_one(
    name: str,
    pidfile: Path,
    *,
    log: Callable[[str], None],
    env: dict | None = None,
    quiet_if_absent: bool = False,
    strict: bool = False,
) -> str | None:
    """Stop one daemon by pidfile. Returns ``None`` on success, or an error
    reason if the process could not be verified or stopped."""
    pid_read = _read_pid(pidfile)
    if pid_read.pid is None:
        # Decided from pid_read.unreadable/corrupt, not a second pidfile.exists() call
        # -- re-checking existence here would reopen the exact TOCTOU
        # window _read_pid's single read attempt exists to close.
        if pid_read.unreadable:
            reason = f"{name}: pidfile {pidfile} is unreadable; refusing to remove or replace unverified daemon"
            log(f"  • {reason}")
            return reason
        if pid_read.corrupt:
            if strict:
                reason = f"{name}: pidfile {pidfile} is corrupt; refusing to remove or replace unverified daemon"
                log(f"  • {reason}")
                return reason
            log(f"  • {name}: pidfile {pidfile} did not contain a pid, removing")
            _remove_pidfiles(pidfile)
        elif not quiet_if_absent:
            log(f"  • {name}: not running (no pidfile)")
        return None
    pid = pid_read.pid
    pidfd, identity_status = _open_owned_pidfd(pid, name, pidfile, env)
    if identity_status == "stale":
        log(f"  • {name}: pidfile stale (pid {pid} not running), removing")
        _remove_pidfiles(pidfile)
        return None
    if identity_status == "mismatch":
        log(
            f"  • {name}: not running (stale pid {pid} belongs to another process), removing"
        )
        _remove_pidfiles(pidfile)
        return None
    if identity_status != "owned" or pidfd is None:
        reason = f"{name}: cannot verify pid {pid} is this daemon; refusing to signal"
        log(f"  • {reason}")
        return reason
    try:
        log(f"  • {name}: stopping pid {pid}...")
        try:
            signal.pidfd_send_signal(pidfd, signal.SIGTERM)
        except ProcessLookupError:
            _reap_if_child(pid)
            _remove_pidfiles(pidfile)
            return None
        except (AttributeError, OSError):
            reason = f"{name}: cannot safely signal pid {pid}; leaving it running"
            log(f"  • {reason}")
            return reason
        deadline = time.monotonic() + STOP_TIMEOUT_SECONDS
        exited = False
        while time.monotonic() < deadline:
            readable, _, _ = select.select([pidfd], [], [], 0.2)
            if readable:
                exited = True
                break
        if not exited:
            log(f"  • {name}: pid {pid} did not exit after {STOP_TIMEOUT_SECONDS}s, sending SIGKILL")
            try:
                signal.pidfd_send_signal(pidfd, signal.SIGKILL)
            except ProcessLookupError:
                exited = True
            except (AttributeError, OSError):
                reason = f"{name}: cannot safely send SIGKILL to pid {pid}; leaving it running"
                log(f"  • {reason}")
                return reason
            if not exited:
                readable, _, _ = select.select([pidfd], [], [], STOP_TIMEOUT_SECONDS)
                exited = bool(readable)
            if not exited:
                reason = f"{name}: cannot verify pid {pid} exited after SIGKILL"
                log(f"  • {reason}")
                return reason
        _reap_if_child(pid)
        _remove_pidfiles(pidfile)
        return None
    finally:
        os.close(pidfd)


def stop_daemons(
    run_dir: Path,
    *,
    log: Callable[[str], None] = print,
    env: dict | None = None,
    strict: bool = False,
) -> list[str]:
    """Stop every known daemon found via a live pidfile under run_dir.

    Checks ALL_DAEMON_MODULES, not just the always-on set -- an optional
    daemon (api, telegram_bot, telegram_headless) enabled in a previous run
    but not this one still gets stopped here, rather than left running
    unmanaged.

    Idempotent: a daemon that isn't running (no pidfile, or a stale one left
    behind by a crash) is left alone, not an error -- safe to call whether or
    not anything is actually up. Every signal is sent through a pidfd opened
    before authentication, binding evidence and signalling to one process
    lifetime even if its numeric PID is reused. Missing, unreadable, malformed,
    or mismatched identity fails closed: an unproven process is never signalled.

    Returns a list of error reasons for any daemons that could not be verified
    or stopped. When ``strict=True``, raises :class:`DaemonError` if any stop
    was refused or failed.
    """
    failures: list[str] = []
    for name in ALL_DAEMON_MODULES:
        err = _stop_one(name, run_dir / f"{name}.pid", log=log, env=env, strict=strict)
        if err is not None:
            failures.append(err)
    if strict and failures:
        raise DaemonError("failed to stop daemon(s): " + "; ".join(failures))
    return failures


def stop_disabled_daemons(
    run_dir: Path,
    enabled: Mapping[str, str] | Collection[str],
    *,
    log: Callable[[str], None] = print,
    env: dict | None = None,
) -> None:
    """Stop every known daemon NOT in ``enabled`` without touching enabled ones.

    Used by ``setup.sh`` and ``h-mesh start`` so switching modes (e.g. classic
    <-> headless Telegram, or disabling Telegram) cleanly stops the previously
    active optional daemon(s) without restarting unrelated healthy daemons.
    Fails closed with :class:`DaemonError` if any disabled daemon cannot be
    verified or stopped (never signalling an unverified process, and preventing
    a replacement daemon from starting alongside it).
    """
    enabled_names = set(enabled.keys()) if isinstance(enabled, Mapping) else set(enabled)
    failures: list[str] = []
    for name in ALL_DAEMON_MODULES:
        if name in enabled_names:
            continue
        err = _stop_one(
            name, run_dir / f"{name}.pid", log=log, env=env, quiet_if_absent=True, strict=True,
        )
        if err is not None:
            failures.append(err)
    if failures:
        raise DaemonError("failed to stop disabled daemon(s): " + "; ".join(failures))


def _start_one(name: str, module: str, python: Path, run_dir: Path, env: dict) -> int:
    log_path = run_dir / f"{name}.log"
    pid_path = run_dir / f"{name}.pid"
    with open(log_path, "ab") as log_file:
        proc = subprocess.Popen(
            [str(python), "-u", "-m", module],
            stdout=log_file,
            stderr=subprocess.STDOUT,
            env=env,
            cwd=str(REPO_ROOT),
            start_new_session=True,
        )
    start_time = _process_start_time(proc.pid)
    if start_time is None:
        proc.terminate()
        proc.wait(timeout=5)
        raise DaemonError(f"{name} started but its process identity could not be read")
    try:
        pid_path.write_text(f"{proc.pid}\n")
        _identity_path(pid_path).write_text(json.dumps({
            "v": 1,
            "pid": proc.pid,
            "name": name,
            "module": module,
            "start_time": start_time,
        }, separators=(",", ":")) + "\n")
    except Exception:
        # The Popen handle itself proves ownership even when durable identity
        # publication failed. Do not orphan a process no later stop may trust.
        proc.terminate()
        proc.wait(timeout=5)
        _remove_pidfiles(pid_path)
        raise
    return proc.pid


def start_daemons(
    *,
    python: Path,
    run_dir: Path,
    env: dict,
    daemon_modules: dict[str, str] | None = None,
    log: Callable[[str], None] = print,
) -> dict[str, int]:
    """Start every daemon in daemon_modules (default: DAEMON_MODULES, the
    always-on set), write pidfiles, and verify they're alive. Pass
    `enabled_daemon_modules(env)` to also start whichever optional daemons
    that env's config asks for.

    Duplicate-safe: a daemon already alive (a live pidfile under run_dir) is
    left running as-is rather than started a second time -- callers that want
    a guaranteed-fresh process should stop_daemons() first, as `h-mesh
    upgrade` does; a bare `h-mesh start` against an already-running install
    should not spawn a second switch/reconciler pair.

    ⚠ `env` MUST set TMUX_TMPDIR/TMUX_SESSION/TMUX_SOCKET to values scoped to
    this install -- tmux_reconciler acts on whatever tmux server/session
    those name. An env built from a bare `dict(os.environ)` without
    overriding them inherits the caller's own ambient tmux server; if that's
    a real, populated session (e.g. this office's own), reconcile_once() will
    see this daemon's roster (likely empty, for an unseeded test pod/tenant)
    and kill every window it doesn't recognize as real -- including every
    other agent's live pane. Measured, not hypothetical: see test_daemons.py.

    Returns {name: pid}. Raises DaemonError, naming the daemon and its log
    path, if anything died within the health-check window.
    """
    if daemon_modules is None:
        daemon_modules = DAEMON_MODULES
    run_dir.mkdir(parents=True, exist_ok=True)
    pids: dict[str, int] = {}
    started: dict[str, int] = {}

    def rollback() -> None:
        if not started:
            return
        log("  • startup failed; stopping daemons started by this invocation")
        for started_name in started:
            try:
                _stop_one(
                    started_name, run_dir / f"{started_name}.pid", log=log, env=env
                )
            except Exception as exc:
                # Preserve the startup failure that triggered rollback, but
                # keep attempting the rest: one bad cleanup must not orphan
                # every later process this invocation created.
                log(f"  • {started_name}: rollback failed: {exc}")

    try:
        for name, module in daemon_modules.items():
            pidfile = run_dir / f"{name}.pid"
            pid_read = _read_pid(pidfile)
            if pid_read.unreadable:
                raise DaemonError(
                    f"pidfile {pidfile} for {name} is unreadable; "
                    "refusing to start a duplicate daemon"
                )
            if pid_read.corrupt and _has_identity_file(pidfile):
                raise DaemonError(
                    f"pidfile {pidfile} for {name} is corrupt while identity evidence exists; "
                    "refusing to start a duplicate daemon"
                )
            # A bare corrupt pidfile (with no identity evidence) and an absent
            # one are treated alike here (start fresh either way).
            existing_pid = pid_read.pid
            if existing_pid is not None:
                existing_pidfd, identity_status = _open_owned_pidfd(
                    existing_pid, name, pidfile, env
                )
                if identity_status == "owned":
                    assert existing_pidfd is not None
                    os.close(existing_pidfd)
                    log(f"  • {name}: already running (pid: {existing_pid}), skipping")
                    pids[name] = existing_pid
                    continue
                if identity_status == "unverified":
                    raise DaemonError(
                        f"cannot verify pid {existing_pid} from {pidfile} is {name}; "
                        "refusing to signal or replace it"
                    )
                if identity_status == "stale":
                    log(f"  • {name}: pidfile stale (pid {existing_pid} not running)")
                else:
                    log(
                        f"  • {name}: not running "
                        f"(stale pid {existing_pid} belongs to another process)"
                    )
                _remove_pidfiles(pidfile)
            try:
                pid = _start_one(name, module, python, run_dir, env)
            except Exception as exc:
                if name in OPTIONAL_UI_DAEMONS:
                    log(
                        f"  • degraded: optional UI surface {name} failed to start "
                        f"({type(exc).__name__}); keeping office daemons running "
                        f"(check {run_dir / f'{name}.log'})"
                    )
                    continue
                raise
            pids[name] = pid
            started[name] = pid
            log(f"  • {name}: starting (pid: {pid})")

        deadline = time.monotonic() + HEALTH_CHECK_SECONDS
        while True:
            for name, pid in list(started.items()):
                if not pid_alive(pid):
                    if name in OPTIONAL_UI_DAEMONS:
                        started.pop(name, None)
                        pids.pop(name, None)
                        pidfile = run_dir / f"{name}.pid"
                        if _read_pid(pidfile).pid == pid:
                            _remove_pidfiles(pidfile)
                        log(
                            f"  • degraded: optional UI surface {name} failed to start; "
                            f"keeping office daemons running (check {run_dir / f'{name}.log'})"
                        )
                        continue
                    raise DaemonError(
                        f"{name} failed to start. Check {run_dir / f'{name}.log'}"
                    )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(HEALTH_POLL_SECONDS, remaining))
    except Exception:
        rollback()
        raise

    for name, pid in started.items():
        log(f"  • {name}: started (pid: {pid})")
    return pids


# ---------------------------------------------------------------------------
# Shared config resolution -- one place for the pod/tenant/venv/tmux flags and
# their env fallbacks, so `h-mesh start` and `h-mesh upgrade` resolve the same
# way instead of each parsing its own copy.
# ---------------------------------------------------------------------------


@dataclass
class DaemonConfig:
    pod: str
    tenant: str
    redis_url: str
    tmux_session: str
    tmux_tmpdir: Path
    tmux_socket: str | None
    python: Path
    run_dir: Path
    env: dict[str, str]


def _resolve_venv(venv_arg: str | None) -> Path:
    if venv_arg:
        return Path(venv_arg)
    if os.environ.get("VIRTUAL_ENV"):
        return Path(os.environ["VIRTUAL_ENV"])
    return REPO_ROOT / ".venv"


def add_common_args(parser: argparse.ArgumentParser) -> None:
    """Add the pod/tenant/venv/tmux flags `resolve_config` expects, same defaults as setup.sh."""
    parser.add_argument("--pod", type=identity_arg, default=os.environ.get("POD", "default"),
                        help="Pod name (default: $POD or \"default\")")
    parser.add_argument("--tenant", type=identity_arg, default=os.environ.get("TENANT", "default"),
                        help="Tenant name (default: $TENANT or \"default\")")
    parser.add_argument("--redis-url", default=os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"),
                        help="Redis connection URL")
    parser.add_argument("--session", dest="tmux_session", default=os.environ.get("TMUX_SESSION"),
                        help="tmux session name (default: $TMUX_SESSION or tenant name)")
    parser.add_argument("--tmux-tmpdir", default=os.environ.get("TMUX_TMPDIR", str(Path.home() / ".h-mesh" / "tmux")),
                        help="tmux temporary/socket directory")
    parser.add_argument("--tmux-socket", default=os.environ.get("TMUX_SOCKET"),
                        help="Explicit tmux socket path")
    parser.add_argument("--venv", default=None,
                        help="Virtual environment directory the daemons run under "
                             "(default: $VIRTUAL_ENV or ./.venv)")


def merged_daemon_env(tenant: str, base_env: dict | None = None) -> dict:
    """Persisted tenant config layered beneath a live environment.

    Persisted tenant config (PROVIDER_*/CLAUDE_OAUTH_TOKEN_*, from the
    setup.sh wizard) first, so daemons started fresh -- in a shell that
    never ran the wizard itself, or never exported what it just collected --
    still see them; base_env (the live process env, by default) on top, so
    an explicit export still wins over what's on disk.

    The one place this merge happens, so every daemon-starting caller
    (resolve_config() here, and setup.sh's own daemon-start step, which
    can't go through resolve_config() end-to-end because it must keep
    --no-venv's ambient-python mode working, which resolve_config()'s own
    venv resolution doesn't support) gets it consistently. Skipping this
    merge is exactly what left a wizard-collected OAuth token invisible to
    the reconciler hiring the first agent in the same run -- measured live.
    """
    env = dict(read_tenant_env(tenant))
    env.update(base_env if base_env is not None else os.environ)
    return env


def resolve_config(args: argparse.Namespace) -> DaemonConfig:
    tmux_session = args.tmux_session or args.tenant
    run_dir = Path(os.environ.get("H_MESH_RUN_DIR", str(Path.home() / ".h-mesh" / "run" / args.tenant)))
    venv_dir = _resolve_venv(args.venv)
    python = venv_dir / "bin" / "python"
    tmux_tmpdir = Path(args.tmux_tmpdir)

    existing_pythonpath = os.environ.get("PYTHONPATH")
    h_app_path = str(REPO_ROOT / "h-app")
    pythonpath = f"{existing_pythonpath}{os.pathsep}{h_app_path}" if existing_pythonpath else h_app_path

    env = merged_daemon_env(args.tenant)
    env.update({
        "POD": args.pod,
        "TENANT": args.tenant,
        "REDIS_URL": args.redis_url,
        "TMUX_SESSION": tmux_session,
        "TMUX_TMPDIR": str(tmux_tmpdir),
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": pythonpath,
    })
    if args.tmux_socket:
        env["TMUX_SOCKET"] = args.tmux_socket

    return DaemonConfig(
        pod=args.pod,
        tenant=args.tenant,
        redis_url=args.redis_url,
        tmux_session=tmux_session,
        tmux_tmpdir=tmux_tmpdir,
        tmux_socket=args.tmux_socket,
        python=python,
        run_dir=run_dir,
        env=env,
    )


def main(argv: Sequence[str] | None = None) -> None:
    """`h-mesh start` -- start h-mesh's own daemons if they aren't already running."""
    parser = argparse.ArgumentParser(
        prog="h-mesh start",
        description="Start h-mesh's daemons (switch, tmux-reconciler, watchdog, reply relay) if not already running.",
    )
    add_common_args(parser)
    args = parser.parse_args(argv)
    config = resolve_config(args)

    if not config.python.exists():
        print(f"error: no venv python at {config.python} -- run setup.sh first", file=sys.stderr)
        raise SystemExit(1)

    config.tmux_tmpdir.mkdir(parents=True, exist_ok=True)
    config.tmux_tmpdir.chmod(0o700)

    print(f"Starting daemons (logs written to {config.run_dir})...")
    try:
        enabled = enabled_daemon_modules(config.env)
        stop_disabled_daemons(config.run_dir, enabled=enabled, env=config.env)
        start_daemons(
            python=config.python, run_dir=config.run_dir, env=config.env,
            daemon_modules=enabled,
        )
    except DaemonError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

    print()
    print("✓ Daemons are healthy.")


if __name__ == "__main__":
    main()
