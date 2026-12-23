#!/usr/bin/env python3
"""Host-side loopback TCP bridge for containerized ``WEB_MODE=hui`` (``h_ui.surfaces.web``).

``h_ui.surfaces.web`` intentionally binds strictly to loopback inside the
container and requires a loopback peer socket, so Docker port publishing
(``ports: ["127.0.0.1:8787:8787"]``) cannot reach it (Docker routes published
ports to container ``eth0`` from the bridge gateway IP).

This stdlib-only helper runs on the Docker host (no virtualenv or third-party
packages required):
  1. Verifies the target office container is running.
  2. Binds host ``127.0.0.1:<port>`` (or ``[::1]:<port>``) on the exact same
     port configured inside the container (default ``8787``), so the browser
     uses the unmodified ``http://127.0.0.1:<port>/#launch=...`` link with
     matching ``Host`` and ``Origin`` headers.
  3. Fetches (or reissues if ``--reissue`` or expired) the private one-time
     launch link via ``h-mesh web --link/--reissue --json`` inside the
     container and prints it only to an interactive TTY (refusing non-TTY
     stdout unless ``--no-link`` is passed).
  4. Bridges each accepted host loopback TCP connection full-duplex via
     ``docker compose ... exec -T <service> python3 -I -u -c ...`` directly to
     the container's loopback socket (real loopback peer inside the container
     network namespace), with bounded concurrency, half-close/SSE support, and
     clean child reaping on disconnect or ``SIGTERM``/``SIGINT``.
"""

from __future__ import annotations

import argparse
import errno
import json
import os
import re
import selectors
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path

DEFAULT_WEB_BIND = "127.0.0.1:8787"
DEFAULT_MAX_CONNECTIONS = 64
_MAX_ALLOWED_CONNECTIONS = 512
_MAX_ENV_FILE_BYTES = 256 * 1024
_CHUNK_SIZE = 16384
_PROC_STOP_TIMEOUT = 2.0

_PORT_RE = re.compile(r"\A[1-9][0-9]{0,4}\Z")
_TENANT_RE = re.compile(r"\A[a-z0-9][a-z0-9-]{0,62}\Z")
_RESERVED_SEGMENTS = frozenset({"pod", "tenant", "agent", "all"})
_LAUNCH_TOKEN_RE = re.compile(r"\A[A-Za-z0-9_-]{32,256}\Z")
_LAUNCH_SCRUB_RE = re.compile(r"(#?\blaunch=)[^\s'\"&;#]+")

_PRIVATE_WARNING = (
    "Warning: this one-time launch link grants full operator access to this office — "
    "do not share it or paste it into logs."
)

# Runs inside the container via `python3 -I -u -c <_CONTAINER_BRIDGE_SCRIPT> <host> <port>`.
# Uses raw non-blocking FDs (stdin=0, stdout=1) and selectors for zero-buffering
# full-duplex HTTP + SSE forwarding with clean half-close handling.
_CONTAINER_BRIDGE_SCRIPT = r"""
import errno, os, selectors, signal, socket, sys

host = sys.argv[1]
port = int(sys.argv[2], 10)
if host not in ("127.0.0.1", "::1") or not (1 <= port <= 65535):
    sys.exit(2)

stop = False
def _on_sig(_s, _f):
    global stop
    stop = True

signal.signal(signal.SIGTERM, _on_sig)
signal.signal(signal.SIGINT, _on_sig)

try:
    sock = socket.create_connection((host, port), timeout=10.0)
except OSError:
    sys.exit(1)

try:
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
except OSError:
    pass
sock.setblocking(False)
os.set_blocking(0, False)
os.set_blocking(1, False)

sel = selectors.DefaultSelector()
in_eof = False
sock_eof = False
sock_wr_closed = False
to_sock = bytearray()
to_out = bytearray()

def _update_interest():
    for key_fd in (0, 1, sock):
        try:
            sel.unregister(key_fd)
        except (KeyError, ValueError):
            pass
    if not in_eof and len(to_sock) < 65536:
        sel.register(0, selectors.EVENT_READ, "in")
    sock_events = 0
    if not sock_eof and len(to_out) < 65536:
        sock_events |= selectors.EVENT_READ
    if to_sock and not sock_wr_closed:
        sock_events |= selectors.EVENT_WRITE
    if sock_events:
        sel.register(sock, sock_events, "sock")
    if to_out:
        sel.register(1, selectors.EVENT_WRITE, "out")

try:
    while not stop:
        if in_eof and not to_sock and not sock_wr_closed:
            try:
                sock.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            sock_wr_closed = True
        if sock_eof and not to_out:
            break
        _update_interest()
        if not sel.get_map():
            break
        try:
            events = sel.select(timeout=0.2)
        except InterruptedError:
            continue
        for key, mask in events:
            tag = key.data
            if tag == "in" and (mask & selectors.EVENT_READ):
                try:
                    data = os.read(0, 16384)
                except BlockingIOError:
                    continue
                except OSError:
                    data = b""
                if not data:
                    in_eof = True
                else:
                    to_sock.extend(data)
            elif tag == "sock":
                if mask & selectors.EVENT_READ:
                    try:
                        data = sock.recv(16384)
                    except BlockingIOError:
                        data = None
                    except OSError:
                        data = b""
                    if data == b"":
                        sock_eof = True
                    elif data:
                        to_out.extend(data)
                if (mask & selectors.EVENT_WRITE) and to_sock:
                    try:
                        n = sock.send(to_sock)
                    except BlockingIOError:
                        n = 0
                    except OSError:
                        stop = True
                        break
                    if n > 0:
                        del to_sock[:n]
            elif tag == "out" and (mask & selectors.EVENT_WRITE) and to_out:
                try:
                    n = os.write(1, to_out)
                except BlockingIOError:
                    n = 0
                except OSError:
                    stop = True
                    break
                if n > 0:
                    del to_out[:n]
finally:
    try:
        sel.close()
    except Exception:
        pass
    try:
        sock.close()
    except OSError:
        pass
""".strip()


class BridgeError(ValueError):
    """Secret-free validation or runtime error for the container web bridge."""


def _has_control_or_whitespace(value: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F or ch.isspace() for ch in value)


def _parse_port(raw_port: str, *, label: str) -> int:
    if not isinstance(raw_port, str) or not _PORT_RE.fullmatch(raw_port):
        raise BridgeError(f"{label} port must be an integer between 1 and 65535")
    port = int(raw_port, 10)
    if not (1 <= port <= 65535):
        raise BridgeError(f"{label} port must be an integer between 1 and 65535")
    return port


def validate_loopback_bind(raw: str | None) -> tuple[str, str, int]:
    """Validate ``H_UI_WEB_BIND`` as loopback-only ``<host>:<port>``.

    Accepts ``127.0.0.1:<port>``, ``localhost:<port>``, or ``[::1]:<port>``
    with port ``1-65535``. Empty/unset defaults to ``127.0.0.1:8787``.
    Returns ``(canonical_bind, connect_host, port)``.
    """
    if raw is None or raw == "":
        return DEFAULT_WEB_BIND, "127.0.0.1", 8787
    if not isinstance(raw, str):
        raise BridgeError("H_UI_WEB_BIND must be a string '<host>:<port>'")
    if not raw.isascii() or _has_control_or_whitespace(raw):
        raise BridgeError("H_UI_WEB_BIND must be ASCII '<host>:<port>' without whitespace or control chars")
    if any(ch in raw for ch in ("/", "?", "#", "@")):
        raise BridgeError("H_UI_WEB_BIND must be '<host>:<port>' without scheme, path, query, fragment, or userinfo")

    if raw.startswith("["):
        end_bracket = raw.find("]")
        if end_bracket <= 1 or end_bracket + 2 > len(raw) or raw[end_bracket + 1] != ":":
            raise BridgeError("H_UI_WEB_BIND IPv6 form must be '[::1]:<port>'")
        host = raw[1:end_bracket].lower()
        port_str = raw[end_bracket + 2:]
        if host != "::1":
            raise BridgeError("H_UI_WEB_BIND must bind a loopback host (127.0.0.1, localhost, or [::1])")
        port = _parse_port(port_str, label="H_UI_WEB_BIND")
        return f"[::1]:{port}", "::1", port

    if raw.count(":") != 1:
        raise BridgeError("H_UI_WEB_BIND must be '127.0.0.1:<port>', 'localhost:<port>', or '[::1]:<port>'")
    host_raw, port_str = raw.split(":", 1)
    host = host_raw.lower()
    if host not in ("127.0.0.1", "localhost"):
        raise BridgeError("H_UI_WEB_BIND must bind a loopback host (127.0.0.1, localhost, or [::1])")
    port = _parse_port(port_str, label="H_UI_WEB_BIND")
    return f"{host}:{port}", "127.0.0.1", port


def validate_tenant(raw: str) -> str:
    if (
        not isinstance(raw, str)
        or not raw.isascii()
        or not _TENANT_RE.fullmatch(raw)
        or raw.isdigit()
        or raw in _RESERVED_SEGMENTS
    ):
        raise BridgeError(f"invalid tenant name: {raw!r}")
    return raw


def validate_docker_arg(raw: str, *, label: str) -> str:
    if not isinstance(raw, str) or not raw or not raw.isascii() or _has_control_or_whitespace(raw):
        raise BridgeError(f"invalid {label}")
    if raw.startswith("-"):
        raise BridgeError(f"{label} must not start with '-'")
    return raw


def validate_launch_link(raw: str) -> tuple[str, str, int, str]:
    """Validate ``http://<loopback-bind>/#launch=<token>`` -> ``(url, canonical_bind, port, token)``."""
    if not isinstance(raw, str) or not raw.isascii() or _has_control_or_whitespace(raw):
        raise BridgeError("launch link contains invalid characters")
    prefix = "http://"
    marker = "/#launch="
    if not raw.startswith(prefix) or marker not in raw:
        raise BridgeError("launch link has unexpected format")
    rest = raw[len(prefix):]
    bind_part, sep, token_part = rest.partition(marker)
    if not sep or "/" in bind_part or "#" in token_part:
        raise BridgeError("launch link has unexpected format")
    canonical_bind, _connect_host, port = validate_loopback_bind(bind_part)
    if not _LAUNCH_TOKEN_RE.fullmatch(token_part):
        raise BridgeError("launch link token has unexpected format")
    return f"http://{canonical_bind}/#launch={token_part}", canonical_bind, port, token_part


def read_env_file_key(env_file: Path, key: str) -> str | None:
    """Safely read one ``KEY=VALUE`` entry from a regular env file without shell evaluation."""
    fd = -1
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(str(env_file), flags)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > _MAX_ENV_FILE_BYTES:
            return None
        chunks: list[bytes] = []
        total = 0
        while total <= _MAX_ENV_FILE_BYTES:
            chunk = os.read(fd, 8192)
            if not chunk:
                break
            total += len(chunk)
            if total > _MAX_ENV_FILE_BYTES:
                return None
            chunks.append(chunk)
        text = b"".join(chunks).decode("utf-8", errors="replace")
    except OSError:
        return None
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
    found: str | None = None
    for line in text.splitlines():
        if not line.strip() or line.lstrip().startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        if k.strip() == key:
            found = v
    return found


def _stdout_is_tty() -> bool:
    isatty = getattr(sys.stdout, "isatty", None)
    if not callable(isatty):
        return False
    try:
        return bool(isatty())
    except Exception:
        return False


def build_compose_base(
    *,
    docker_cmd: str,
    project_name: str,
    compose_file: Path,
    env_file: Path,
) -> list[str]:
    return [
        docker_cmd,
        "compose",
        "-p",
        validate_docker_arg(project_name, label="project name"),
        "-f",
        str(compose_file),
        "--env-file",
        str(env_file),
    ]


def verify_container_running(compose_base: Sequence[str], service: str) -> None:
    try:
        res = subprocess.run(
            [*compose_base, "ps", "-q", "--status", "running", service],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise BridgeError(f"could not query container state ({type(exc).__name__})") from None
    if res.returncode != 0 or not res.stdout.strip():
        raise BridgeError(
            f"office container service '{service}' is not running; start the office first before running --web"
        )


def validate_file_arg(raw: str, *, label: str) -> Path:
    if not isinstance(raw, str) or not raw or any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in raw):
        raise BridgeError(f"invalid {label} path")
    try:
        raw.encode("utf-8")
    except UnicodeEncodeError:
        raise BridgeError(f"invalid {label} path") from None
    path = Path(raw)
    if not path.is_absolute():
        path = Path.cwd() / path
    if str(path).startswith("-"):
        raise BridgeError(f"{label} path must not start with '-'")
    return path


def resolve_container_web_bind(
    *,
    explicit_bind: str | None,
    env_file: Path,
    exec_prefix: Sequence[str],
    tenant: str,
) -> tuple[str, str, int]:
    if explicit_bind is not None and explicit_bind != "":
        return validate_loopback_bind(explicit_bind)

    # Check live container environment (and persisted tenant state env) first.
    probe_snippet = (
        "import os, sys; from pathlib import Path; "
        "v = os.environ.get('H_UI_WEB_BIND', '').strip(); "
        "p = Path(os.environ.get('H_MESH_STATE_DIR') or (Path.home() / '.h-mesh')) / sys.argv[1] / 'env'; "
        "lines = p.read_text(encoding='utf-8', errors='replace').splitlines() if (not v and p.is_file() and not p.is_symlink()) else []; "
        "vals = [ln.split('=', 1)[1].strip() for ln in lines if ln.strip() and not ln.lstrip().startswith('#') and '=' in ln and ln.split('=', 1)[0].strip() == 'H_UI_WEB_BIND']; "
        "print(v or (vals[-1] if vals else ''))"
    )
    try:
        res = subprocess.run(
            [*exec_prefix, "python3", "-I", "-c", probe_snippet, tenant],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        res = None
    if res is not None and res.returncode == 0:
        live_val = res.stdout.strip()
        if live_val:
            return validate_loopback_bind(live_val)

    file_val = read_env_file_key(env_file, "H_UI_WEB_BIND")
    if file_val:
        return validate_loopback_bind(file_val)

    return validate_loopback_bind(None)


def fetch_launch_link(
    exec_prefix: Sequence[str],
    *,
    tenant: str,
    expected_bind: str,
    reissue: bool = False,
) -> tuple[str, str]:
    """Fetch (or reissue) the container's one-time launch link via ``h-mesh web ... --json``."""
    expected_canonical, _expected_host, _expected_port = validate_loopback_bind(expected_bind)

    def _run_web_cli(mode_flag: str) -> subprocess.CompletedProcess[str]:
        try:
            return subprocess.run(
                [*exec_prefix, "h-mesh", "web", mode_flag, "--tenant", tenant, "--json"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=45.0,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise BridgeError(f"could not fetch web launch link ({type(exc).__name__})") from None

    mode = "--reissue" if reissue else "--link"
    res = _run_web_cli(mode)
    if res.returncode != 0 and not reissue and "expired" in (res.stderr or "").lower():
        res = _run_web_cli("--reissue")

    if res.returncode != 0:
        err_lines = [line.strip() for line in (res.stderr or "").splitlines() if line.strip()]
        raw_detail = err_lines[-1][:240] if err_lines else f"h-mesh web exited with code {res.returncode}"
        detail = _LAUNCH_SCRUB_RE.sub(r"\1[REDACTED]", raw_detail)
        raise BridgeError(detail)

    try:
        data = json.loads(res.stdout)
    except ValueError:
        raise BridgeError("h-mesh web returned invalid JSON") from None
    if not isinstance(data, dict) or not isinstance(data.get("url"), str):
        raise BridgeError("h-mesh web returned an unexpected response")

    url, canonical_bind, _link_port, _token = validate_launch_link(data["url"])
    if canonical_bind != expected_canonical:
        raise BridgeError(
            f"container web launch link targets {canonical_bind}, "
            f"but host bridge is bound to {expected_canonical}"
        )
    return url, canonical_bind


def _stop_proc(proc: subprocess.Popen[bytes], *, timeout: float = _PROC_STOP_TIMEOUT) -> None:
    if proc.poll() is not None:
        return
    try:
        proc.terminate()
    except OSError:
        return
    try:
        proc.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        proc.kill()
    except OSError:
        return
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        pass


class LoopbackExecBridge:
    """Host loopback TCP server bridging connections into a container's loopback via ``exec``."""

    def __init__(
        self,
        *,
        exec_prefix: Sequence[str],
        bind_host: str,
        bind_port: int,
        target_host: str,
        target_port: int,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
        on_ready: Callable[[int], None] | None = None,
    ) -> None:
        if not (1 <= max_connections <= _MAX_ALLOWED_CONNECTIONS):
            raise BridgeError(f"max-connections must be between 1 and {_MAX_ALLOWED_CONNECTIONS}")
        self._exec_prefix = list(exec_prefix)
        self._bind_host = bind_host
        self._bind_port = bind_port
        self._target_host = target_host
        self._target_port = target_port
        self._max_connections = max_connections
        self._on_ready = on_ready

        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._active_procs: set[subprocess.Popen[bytes]] = set()
        self._active_socks: set[socket.socket] = set()
        self._active_threads: set[threading.Thread] = set()
        self._server_sock: socket.socket | None = None
        self.bound_port: int | None = None
        self.rejected_over_cap = 0

    def bind(self) -> int:
        family = socket.AF_INET6 if ":" in self._bind_host else socket.AF_INET
        srv = socket.socket(family, socket.SOCK_STREAM)
        try:
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if family == socket.AF_INET6 and hasattr(socket, "IPV6_V6ONLY"):
                try:
                    srv.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
                except OSError:
                    pass
            srv.bind((self._bind_host, self._bind_port))
            srv.listen(min(128, max(16, self._max_connections)))
            srv.setblocking(False)
            self._server_sock = srv
            self.bound_port = srv.getsockname()[1]
            return self.bound_port
        except OSError as exc:
            srv.close()
            if exc.errno == errno.EADDRINUSE:
                raise BridgeError(
                    f"host loopback port {self._bind_host}:{self._bind_port} is already in use"
                ) from None
            raise BridgeError(
                f"could not bind host loopback {self._bind_host}:{self._bind_port} "
                f"({exc.strerror or type(exc).__name__})"
            ) from None

    def request_stop(self) -> None:
        self._stop_event.set()

    def _bridge_connection(self, client_sock: socket.socket) -> None:
        proc: subprocess.Popen[bytes] | None = None
        sel: selectors.DefaultSelector | None = None
        try:
            try:
                client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            client_sock.setblocking(False)

            proc = subprocess.Popen(
                [
                    *self._exec_prefix,
                    "python3",
                    "-I",
                    "-u",
                    "-c",
                    _CONTAINER_BRIDGE_SCRIPT,
                    self._target_host,
                    str(self._target_port),
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
            with self._lock:
                self._active_procs.add(proc)

            assert proc.stdin is not None and proc.stdout is not None
            in_fd = proc.stdin.fileno()
            out_fd = proc.stdout.fileno()
            os.set_blocking(in_fd, False)
            os.set_blocking(out_fd, False)

            sel = selectors.DefaultSelector()
            client_eof = False
            proc_eof = False
            proc_in_closed = False
            to_proc = bytearray()
            to_client = bytearray()

            def _update_interest() -> None:
                assert sel is not None
                for obj in (client_sock, in_fd, out_fd):
                    try:
                        sel.unregister(obj)
                    except (KeyError, ValueError):
                        pass
                sock_events = 0
                if not client_eof and len(to_proc) < 65536:
                    sock_events |= selectors.EVENT_READ
                if to_client:
                    sock_events |= selectors.EVENT_WRITE
                if sock_events:
                    sel.register(client_sock, sock_events, "client")
                if to_proc and not proc_in_closed:
                    sel.register(in_fd, selectors.EVENT_WRITE, "proc_in")
                if not proc_eof and len(to_client) < 65536:
                    sel.register(out_fd, selectors.EVENT_READ, "proc_out")

            while not self._stop_event.is_set():
                if client_eof and not to_proc and not proc_in_closed:
                    try:
                        proc.stdin.close()
                    except OSError:
                        pass
                    proc_in_closed = True
                if proc_eof and not to_client:
                    try:
                        client_sock.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                    break
                _update_interest()
                if not sel.get_map():
                    break
                try:
                    events = sel.select(timeout=0.1)
                except InterruptedError:
                    continue
                for key, mask in events:
                    tag = key.data
                    if tag == "client":
                        if mask & selectors.EVENT_READ:
                            try:
                                data = client_sock.recv(_CHUNK_SIZE)
                            except BlockingIOError:
                                data = None
                            except OSError:
                                data = b""
                            if data == b"":
                                client_eof = True
                            elif data:
                                to_proc.extend(data)
                        if (mask & selectors.EVENT_WRITE) and to_client:
                            try:
                                n = client_sock.send(to_client)
                            except BlockingIOError:
                                n = 0
                            except OSError:
                                # Client disconnected (e.g. closed SSE tab): abort child immediately.
                                return
                            if n > 0:
                                del to_client[:n]
                    elif tag == "proc_in" and (mask & selectors.EVENT_WRITE) and to_proc:
                        try:
                            n = os.write(in_fd, to_proc)
                        except BlockingIOError:
                            n = 0
                        except OSError:
                            try:
                                proc.stdin.close()
                            except OSError:
                                pass
                            proc_in_closed = True
                            to_proc.clear()
                            continue
                        if n > 0:
                            del to_proc[:n]
                    elif tag == "proc_out" and (mask & selectors.EVENT_READ):
                        try:
                            data = os.read(out_fd, _CHUNK_SIZE)
                        except BlockingIOError:
                            continue
                        except OSError:
                            data = b""
                        if not data:
                            proc_eof = True
                        else:
                            to_client.extend(data)
        except OSError:
            pass
        finally:
            if sel is not None:
                try:
                    sel.close()
                except Exception:
                    pass
            with self._lock:
                self._active_socks.discard(client_sock)
                if proc is not None:
                    self._active_procs.discard(proc)
            try:
                client_sock.close()
            except OSError:
                pass
            if proc is not None:
                if proc.stdin is not None:
                    try:
                        proc.stdin.close()
                    except OSError:
                        pass
                if proc.stdout is not None:
                    try:
                        proc.stdout.close()
                    except OSError:
                        pass
                _stop_proc(proc)
            with self._lock:
                self._active_threads.discard(threading.current_thread())

    def serve_forever(self, *, install_signals: bool = True) -> int:
        if self._server_sock is None:
            self.bind()
        assert self._server_sock is not None and self.bound_port is not None

        prev_sigterm = None
        prev_sigint = None

        def _on_signal(_signum: int, _frame: object) -> None:
            self._stop_event.set()

        if install_signals:
            prev_sigterm = signal.signal(signal.SIGTERM, _on_signal)
            prev_sigint = signal.signal(signal.SIGINT, _on_signal)

        sel = selectors.DefaultSelector()
        sel.register(self._server_sock, selectors.EVENT_READ)
        if self._on_ready is not None:
            self._on_ready(self.bound_port)

        try:
            while not self._stop_event.is_set():
                try:
                    ready = sel.select(timeout=0.1)
                except InterruptedError:
                    continue
                if not ready:
                    continue
                while not self._stop_event.is_set():
                    try:
                        client_sock, _addr = self._server_sock.accept()
                    except BlockingIOError:
                        break
                    except OSError:
                        break
                    with self._lock:
                        if len(self._active_socks) >= self._max_connections:
                            self.rejected_over_cap += 1
                            over_cap = True
                        else:
                            self._active_socks.add(client_sock)
                            over_cap = False
                    if over_cap:
                        try:
                            client_sock.close()
                        except OSError:
                            pass
                        print(
                            f"warning: web bridge connection cap ({self._max_connections}) reached; refusing connection",
                            file=sys.stderr,
                        )
                        continue
                    t = threading.Thread(
                        target=self._bridge_connection,
                        args=(client_sock,),
                        name="container-web-bridge-conn",
                        daemon=True,
                    )
                    with self._lock:
                        self._active_threads.add(t)
                    t.start()
        finally:
            self._stop_event.set()
            try:
                sel.close()
            except Exception:
                pass
            if self._server_sock is not None:
                try:
                    self._server_sock.close()
                except OSError:
                    pass
                self._server_sock = None
            with self._lock:
                procs = list(self._active_procs)
                socks = list(self._active_socks)
                threads = list(self._active_threads)
            for sock in socks:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    sock.close()
                except OSError:
                    pass
            for proc in procs:
                _stop_proc(proc)
            for t in threads:
                t.join(timeout=2.0)
            if install_signals:
                if prev_sigterm is not None:
                    signal.signal(signal.SIGTERM, prev_sigterm)
                if prev_sigint is not None:
                    signal.signal(signal.SIGINT, prev_sigint)
        return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="container_web_bridge.py",
        description="Bridge host loopback TCP to a containerized h-mesh WEB_MODE=hui gateway.",
    )
    parser.add_argument("--project-name", required=True, help="Docker Compose project name (e.g. h-mesh-default-default)")
    parser.add_argument("--compose-file", required=True, help="Path to container/compose.yaml")
    parser.add_argument("--env-file", required=True, help="Path to office .env file")
    parser.add_argument("--tenant", required=True, help="Office tenant name")
    parser.add_argument("--service", default="h-mesh", help="Docker Compose service name (default: h-mesh)")
    parser.add_argument(
        "--bind",
        default=None,
        help="Explicit loopback bind '<host>:<port>' (default: auto-detected H_UI_WEB_BIND or 127.0.0.1:8787)",
    )
    parser.add_argument(
        "--reissue",
        action="store_true",
        help="Restart web_hui inside the container to mint a fresh 120 s launch link (ends existing browser sessions)",
    )
    parser.add_argument(
        "--no-link",
        action="store_true",
        help="Start the loopback bridge without fetching or printing the one-time launch link (allowed non-TTY)",
    )
    parser.add_argument(
        "--max-connections",
        type=int,
        default=DEFAULT_MAX_CONNECTIONS,
        help=f"Maximum concurrent bridged TCP connections (default: {DEFAULT_MAX_CONNECTIONS})",
    )
    parser.add_argument(
        "--docker-cmd",
        default="docker",
        help="Docker executable name/path (default: docker)",
    )
    return parser


def run(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    if not args.no_link and not _stdout_is_tty():
        print(
            "error: refusing to print a web launch link to a non-TTY stdout; "
            "run in an interactive terminal or pass --no-link to start the bridge without printing the link",
            file=sys.stderr,
        )
        return 1

    try:
        tenant = validate_tenant(args.tenant)
        service = validate_docker_arg(args.service, label="service")
        compose_file = validate_file_arg(args.compose_file, label="compose-file")
        env_file = validate_file_arg(args.env_file, label="env-file")
        compose_base = build_compose_base(
            docker_cmd=args.docker_cmd,
            project_name=args.project_name,
            compose_file=compose_file,
            env_file=env_file,
        )
        exec_prefix = [*compose_base, "exec", "-T", service]

        verify_container_running(compose_base, service)
        canonical_bind, connect_host, port = resolve_container_web_bind(
            explicit_bind=args.bind,
            env_file=env_file,
            exec_prefix=exec_prefix,
            tenant=tenant,
        )

        bridge = LoopbackExecBridge(
            exec_prefix=exec_prefix,
            bind_host=connect_host,
            bind_port=port,
            target_host=connect_host,
            target_port=port,
            max_connections=args.max_connections,
        )
        # Bind host loopback listener BEFORE fetching/reissuing the one-time link so a
        # host port conflict never rotates or wastes an active launch token.
        bridge.bind()
    except BridgeError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if not args.no_link:
        try:
            url, _bind = fetch_launch_link(
                exec_prefix,
                tenant=tenant,
                expected_bind=canonical_bind,
                reissue=args.reissue,
            )
        except BridgeError as exc:
            bridge.request_stop()
            if bridge._server_sock is not None:
                try:
                    bridge._server_sock.close()
                except OSError:
                    pass
                bridge._server_sock = None
            print(f"error: {exc}", file=sys.stderr)
            return 1
        print(_PRIVATE_WARNING)
        print(url)
        sys.stdout.flush()

    print(
        f"Web bridge active on http://{canonical_bind} -> container {service} ({connect_host}:{port}). "
        "Keep this terminal open while using the browser; press Ctrl-C to stop.",
        file=sys.stderr,
    )
    return bridge.serve_forever(install_signals=True)


def main(argv: Sequence[str] | None = None) -> None:
    raise SystemExit(run(argv))


if __name__ == "__main__":
    main()
