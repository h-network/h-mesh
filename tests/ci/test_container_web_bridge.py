"""Unit & real-TCP tests for ``h-app/tools/container_web_bridge.py`` and ``container/bootstrap.sh --web``."""

from __future__ import annotations

import http.client
import http.server
import io
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
TOOLS_DIR = REPO_ROOT / "h-app" / "tools"
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import container_web_bridge as bridge_mod


def _make_fake_docker_script(
    root: Path,
    *,
    pid_log: Path,
    running: bool = True,
    live_bind: str = "",
    link_url: str = "",
    link_expired_first: bool = False,
    reissue_url: str = "",
    reissue_marker: Path | None = None,
) -> Path:
    script = root / "fake-docker"
    script.write_text(
        f"""#!{sys.executable}
import json, os, subprocess, sys
from pathlib import Path

args = sys.argv[1:]
pid_log = Path({str(pid_log)!r})

if "ps" in args and "--status" in args:
    if {running!r}:
        print("deadbeef1234")
        sys.exit(0)
    sys.exit(0)

if "exec" in args:
    idx = args.index("exec")
    # Skip -T and service name
    rem = args[idx + 1:]
    if rem and rem[0] == "-T":
        rem = rem[1:]
    if rem:
        rem = rem[1:]  # service name
    if rem[:2] == ["h-mesh", "web"]:
        mode = rem[2] if len(rem) > 2 else ""
        if mode == "--link":
            if {link_expired_first!r}:
                sys.stderr.write("error: launch link has expired (120 s lifetime)\\n")
                sys.exit(1)
            print(json.dumps({{"url": {link_url!r}, "bind": {live_bind!r}, "origin": "http://" + {live_bind!r}}}))
            sys.exit(0)
        if mode == "--reissue":
            marker = {str(reissue_marker) if reissue_marker is not None else None!r}
            if marker:
                Path(marker).write_text("reissued\\n", encoding="utf-8")
            url = {reissue_url or link_url!r}
            print(json.dumps({{"url": url, "bind": {live_bind!r}, "origin": "http://" + {live_bind!r}}}))
            sys.exit(0)
    if rem and rem[0] == "python3":
        if len(rem) >= 4 and "H_UI_WEB_BIND" in rem[3]:
            print({live_bind!r})
            sys.exit(0)
        # Execute the real container bridge snippet locally and record our PID.
        with open(pid_log, "a", encoding="utf-8") as fh:
            fh.write(f"{{os.getpid()}}\\n")
        os.execv(sys.executable, [sys.executable, *rem[1:]])

sys.stderr.write(f"unexpected fake-docker args: {{args!r}}\\n")
sys.exit(2)
""",
        encoding="utf-8",
    )
    os.chmod(script, 0o755)
    return script


def _pid_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class ContainerWebBridgeTests(unittest.TestCase):
    def test_validation_and_env_file_parsing(self):
        self.assertEqual(bridge_mod.validate_loopback_bind(None), ("127.0.0.1:8787", "127.0.0.1", 8787))
        self.assertEqual(bridge_mod.validate_loopback_bind(""), ("127.0.0.1:8787", "127.0.0.1", 8787))
        self.assertEqual(bridge_mod.validate_loopback_bind("127.0.0.1:9001"), ("127.0.0.1:9001", "127.0.0.1", 9001))
        self.assertEqual(bridge_mod.validate_loopback_bind("LOCALHOST:8788"), ("localhost:8788", "127.0.0.1", 8788))
        self.assertEqual(bridge_mod.validate_loopback_bind("[::1]:8789"), ("[::1]:8789", "::1", 8789))

        for bad_bind in (
            "0.0.0.0:8787",
            "127.0.0.2:8787",
            "[::]:8787",
            "example.com:8787",
            "127.0.0.1:0",
            "127.0.0.1:65536",
            "127.0.0.1:08787",
            "http://127.0.0.1:8787",
            "127.0.0.1:8787/path",
            " 127.0.0.1:8787",
            "127.0.0.1:8787\n",
        ):
            with self.assertRaises(bridge_mod.BridgeError, msg=bad_bind):
                bridge_mod.validate_loopback_bind(bad_bind)

        self.assertEqual(bridge_mod.validate_tenant("ops-1"), "ops-1")
        for bad_tenant in ("", "Bad", "1234", "all", "pod", "../evil"):
            with self.assertRaises(bridge_mod.BridgeError, msg=bad_tenant):
                bridge_mod.validate_tenant(bad_tenant)

        self.assertEqual(bridge_mod.validate_docker_arg("h-mesh-lab-ops", label="project"), "h-mesh-lab-ops")
        for bad_arg in ("", "-bad", "a b", "a\nb"):
            with self.assertRaises(bridge_mod.BridgeError, msg=bad_arg):
                bridge_mod.validate_docker_arg(bad_arg, label="project")

        valid_tok = "A" * 43
        self.assertEqual(
            bridge_mod.validate_launch_link(f"http://127.0.0.1:8787/#launch={valid_tok}"),
            (f"http://127.0.0.1:8787/#launch={valid_tok}", "127.0.0.1:8787", 8787, valid_tok),
        )
        for bad_link in (
            f"https://127.0.0.1:8787/#launch={valid_tok}",
            f"http://0.0.0.0:8787/#launch={valid_tok}",
            "http://127.0.0.1:8787/#launch=short",
            f"http://127.0.0.1:8787/#launch={valid_tok}\n",
        ):
            with self.assertRaises(bridge_mod.BridgeError, msg=bad_link):
                bridge_mod.validate_launch_link(bad_link)

        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            env_file = tmp / ".env"
            env_file.write_text("# comment\nH_UI_WEB_BIND=127.0.0.1:8799\n", encoding="utf-8")
            self.assertEqual(bridge_mod.read_env_file_key(env_file, "H_UI_WEB_BIND"), "127.0.0.1:8799")
            sym = tmp / "sym.env"
            sym.symlink_to(env_file)
            self.assertIsNone(bridge_mod.read_env_file_key(sym, "H_UI_WEB_BIND"))
            fifo = tmp / "fifo.env"
            os.mkfifo(fifo, 0o600)
            self.assertIsNone(bridge_mod.read_env_file_key(fifo, "H_UI_WEB_BIND"))

    def test_full_duplex_http_sse_half_close_cap_and_clean_reaping(self):
        sse_stop = threading.Event()

        class _BackendHandler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                if self.path == "/echo":
                    body = json.dumps({
                        "host": self.headers.get("Host"),
                        "peer": self.client_address[0],
                    }).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path == "/sse":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    for idx in range(3):
                        chunk = f"data: event-{idx}\n\n".encode("utf-8")
                        self.wfile.write(chunk)
                        self.wfile.flush()
                        time.sleep(0.03)
                    # Hold the SSE stream open until client disconnects or test ends.
                    while not sse_stop.is_set():
                        try:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                        except OSError:
                            break
                        time.sleep(0.05)
                    return
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_POST(self):
                if self.path == "/halfclose":
                    length = int(self.headers.get("Content-Length", "0"))
                    data = self.rfile.read(length)
                    reply = b"ECHO:" + data
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(reply)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(reply)
                    return
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, _fmt, *_args):
                pass

        backend = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _BackendHandler)
        backend_port = backend.server_address[1]
        backend_thread = threading.Thread(target=backend.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        backend_thread.start()

        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            pid_log = tmp / "bridge-pids.txt"
            fake_docker = _make_fake_docker_script(tmp, pid_log=pid_log)
            compose_file = tmp / "compose.yaml"
            compose_file.write_text("services: {}\n", encoding="utf-8")
            env_file = tmp / ".env"
            env_file.write_text(f"H_UI_WEB_BIND=127.0.0.1:{backend_port}\n", encoding="utf-8")
            exec_prefix = [
                str(fake_docker),
                "compose",
                "-p",
                "h-mesh-lab-ops",
                "-f",
                str(compose_file),
                "--env-file",
                str(env_file),
                "exec",
                "-T",
                "h-mesh",
            ]

            bridge = bridge_mod.LoopbackExecBridge(
                exec_prefix=exec_prefix,
                bind_host="127.0.0.1",
                bind_port=0,
                target_host="127.0.0.1",
                target_port=backend_port,
                max_connections=2,
            )
            host_port = bridge.bind()
            bridge_thread = threading.Thread(
                target=bridge.serve_forever, kwargs={"install_signals": False}, daemon=True
            )
            bridge_thread.start()

            try:
                # 1. Ordinary HTTP GET preserves Host header and connects to container loopback peer.
                conn = http.client.HTTPConnection("127.0.0.1", host_port, timeout=5.0)
                conn.request("GET", "/echo", headers={"Host": f"127.0.0.1:{host_port}"})
                resp = conn.getresponse()
                payload = json.loads(resp.read().decode("utf-8"))
                conn.close()
                self.assertEqual(resp.status, 200)
                self.assertEqual(payload, {"host": f"127.0.0.1:{host_port}", "peer": "127.0.0.1"})

                # 2. Half-close POST: client sends body and calls shutdown(SHUT_WR) BEFORE reading response.
                with socket.create_connection(("127.0.0.1", host_port), timeout=5.0) as raw_sock:
                    req = (
                        f"POST /halfclose HTTP/1.1\r\n"
                        f"Host: 127.0.0.1:{host_port}\r\n"
                        f"Content-Length: 11\r\n"
                        f"Connection: close\r\n\r\n"
                        f"hello-world"
                    ).encode("ascii")
                    raw_sock.sendall(req)
                    raw_sock.shutdown(socket.SHUT_WR)
                    chunks = []
                    while True:
                        part = raw_sock.recv(4096)
                        if not part:
                            break
                        chunks.append(part)
                raw_reply = b"".join(chunks)
                self.assertIn(b"200 OK", raw_reply)
                self.assertTrue(raw_reply.endswith(b"ECHO:hello-world"))

                # 3. Streaming SSE + concurrent cap (max_connections=2).
                sse_socks: list[socket.socket] = []
                try:
                    for _ in range(2):
                        s = socket.create_connection(("127.0.0.1", host_port), timeout=5.0)
                        s.settimeout(5.0)
                        s.sendall(
                            f"GET /sse HTTP/1.1\r\nHost: 127.0.0.1:{host_port}\r\n\r\n".encode("ascii")
                        )
                        buf = b""
                        while b"data: event-2\n\n" not in buf:
                            part = s.recv(4096)
                            if not part:
                                break
                            buf += part
                        self.assertIn(b"data: event-0\n\n", buf)
                        self.assertIn(b"data: event-2\n\n", buf)
                        sse_socks.append(s)

                    # 3rd simultaneous connection exceeds max_connections=2 and is closed immediately.
                    err_buf = io.StringIO()
                    with redirect_stderr(err_buf):
                        with socket.create_connection(("127.0.0.1", host_port), timeout=2.0) as over_sock:
                            over_sock.settimeout(2.0)
                            try:
                                over_sock.sendall(b"GET /echo HTTP/1.1\r\nHost: localhost\r\n\r\n")
                                data = over_sock.recv(1024)
                            except OSError:
                                data = b""
                    self.assertEqual(data, b"")
                    self.assertGreaterEqual(bridge.rejected_over_cap, 1)

                    # Closing one SSE client causes its bridge child to exit & be reaped promptly.
                    sse_socks.pop().close()
                    deadline = time.monotonic() + 3.0
                    while time.monotonic() < deadline and len(bridge._active_procs) > 1:
                        time.sleep(0.05)
                    self.assertLessEqual(len(bridge._active_procs), 1)
                finally:
                    for s in sse_socks:
                        try:
                            s.close()
                        except OSError:
                            pass
            finally:
                sse_stop.set()
                bridge.request_stop()
                bridge_thread.join(timeout=5.0)
                backend.shutdown()
                backend.server_close()

            # Verify every single spawned bridge child was reaped (zero leaked processes).
            pids = [int(line) for line in pid_log.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertGreaterEqual(len(pids), 4)
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and any(_pid_exists(p) for p in pids):
                time.sleep(0.05)
            for p in pids:
                self.assertFalse(_pid_exists(p), f"leaked bridge child pid {p}")

    def test_cli_non_tty_refusal_auto_reissue_docs_and_bootstrap_flags(self):
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            pid_log = tmp / "pids.txt"
            reissue_marker = tmp / "reissued.txt"
            compose_file = tmp / "compose.yaml"
            compose_file.write_text("services: {}\n", encoding="utf-8")

            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                probe.bind(("127.0.0.1", 0))
                free_port = probe.getsockname()[1]

            bind_str = f"127.0.0.1:{free_port}"
            tok = "B" * 43
            reissue_url = f"http://{bind_str}/#launch={tok}"
            env_file = tmp / ".env"
            env_file.write_text(f"H_UI_WEB_BIND={bind_str}\n", encoding="utf-8")

            fake_docker = _make_fake_docker_script(
                tmp,
                pid_log=pid_log,
                running=True,
                live_bind=bind_str,
                link_expired_first=True,
                reissue_url=reissue_url,
                reissue_marker=reissue_marker,
            )

            base_argv = [
                "--project-name", "h-mesh-lab-ops",
                "--compose-file", str(compose_file),
                "--env-file", str(env_file),
                "--tenant", "ops",
                "--docker-cmd", str(fake_docker),
            ]

            # 1. Non-TTY stdout without --no-link refuses BEFORE invoking docker or printing tokens.
            out, err = io.StringIO(), io.StringIO()
            with patch.object(bridge_mod, "_stdout_is_tty", return_value=False):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = bridge_mod.run(base_argv)
            self.assertEqual(rc, 1)
            self.assertEqual(out.getvalue(), "")
            self.assertIn("non-TTY", err.getvalue())
            self.assertFalse(reissue_marker.exists())

            # 2. Container not running fails closed cleanly.
            stopped_dir = tmp / "stopped"
            stopped_dir.mkdir()
            stopped_docker = _make_fake_docker_script(stopped_dir, pid_log=pid_log, running=False)
            out_stop, err_stop = io.StringIO(), io.StringIO()
            with patch.object(bridge_mod, "_stdout_is_tty", return_value=True):
                with redirect_stdout(out_stop), redirect_stderr(err_stop):
                    rc_stop = bridge_mod.run([
                        "--project-name", "h-mesh-lab-ops",
                        "--compose-file", str(compose_file),
                        "--env-file", str(env_file),
                        "--tenant", "ops",
                        "--docker-cmd", str(stopped_docker),
                    ])
            self.assertEqual(rc_stop, 1)
            self.assertIn("not running", err_stop.getvalue())

            # 3. TTY run: auto-reissues on expired link, prints warning + unmodified launch link, stops cleanly.
            def _stop_immediately(self_bridge, *, install_signals=True):
                self_bridge.request_stop()
                if self_bridge._server_sock is not None:
                    self_bridge._server_sock.close()
                    self_bridge._server_sock = None
                return 0

            out_tty, err_tty = io.StringIO(), io.StringIO()
            with (
                patch.object(bridge_mod, "_stdout_is_tty", return_value=True),
                patch.object(bridge_mod.LoopbackExecBridge, "serve_forever", _stop_immediately),
            ):
                with redirect_stdout(out_tty), redirect_stderr(err_tty):
                    rc_tty = bridge_mod.run(base_argv)
            self.assertEqual(rc_tty, 0, err_tty.getvalue())
            self.assertTrue(reissue_marker.exists())
            self.assertIn("Warning:", out_tty.getvalue())
            self.assertIn(reissue_url, out_tty.getvalue())
            self.assertNotIn(tok, err_tty.getvalue())

            # 3b. Same-port link on a different loopback host (e.g. [::1]:<port> or localhost:<port>
            #     when host bridge is bound to 127.0.0.1:<port>) fails closed without printing token.
            for bad_host_bind in (f"[::1]:{free_port}", f"localhost:{free_port}"):
                mismatch_dir = tmp / f"mismatch-{bad_host_bind.replace(':', '_').replace('[', '').replace(']', '')}"
                mismatch_dir.mkdir()
                mismatch_tok = "C" * 43
                mismatch_docker = _make_fake_docker_script(
                    mismatch_dir,
                    pid_log=pid_log,
                    running=True,
                    live_bind=bind_str,
                    link_url=f"http://{bad_host_bind}/#launch={mismatch_tok}",
                )
                out_m, err_m = io.StringIO(), io.StringIO()
                with (
                    patch.object(bridge_mod, "_stdout_is_tty", return_value=True),
                    patch.object(bridge_mod.LoopbackExecBridge, "serve_forever", _stop_immediately),
                ):
                    with redirect_stdout(out_m), redirect_stderr(err_m):
                        rc_m = bridge_mod.run([
                            "--project-name", "h-mesh-lab-ops",
                            "--compose-file", str(compose_file),
                            "--env-file", str(env_file),
                            "--tenant", "ops",
                            "--docker-cmd", str(mismatch_docker),
                        ])
                self.assertEqual(rc_m, 1, bad_host_bind)
                self.assertEqual(out_m.getvalue(), "")
                self.assertNotIn(mismatch_tok, err_m.getvalue())
                self.assertIn("bound to", err_m.getvalue())

        # 4. docs/container.md must NOT contain broken Docker port publishing for 8787 and must document --web.
        container_md = (REPO_ROOT / "docs" / "container.md").read_text(encoding="utf-8")
        self.assertNotIn("127.0.0.1:8787:8787", container_md)
        self.assertIn("./container/bootstrap.sh --web", container_md)

        # 5. container/bootstrap.sh syntax + flag parsing guards.
        bootstrap = REPO_ROOT / "container" / "bootstrap.sh"
        syntax = subprocess.run(["bash", "-n", str(bootstrap)], capture_output=True, text=True, timeout=10)
        self.assertEqual(syntax.returncode, 0, syntax.stderr)

        help_res = subprocess.run(["bash", str(bootstrap), "--help"], capture_output=True, text=True, timeout=10)
        self.assertEqual(help_res.returncode, 0, help_res.stderr)
        self.assertIn("--web", help_res.stdout)
        self.assertIn("--reissue", help_res.stdout)
        self.assertIn("--no-link", help_res.stdout)

        for bad_flags, needle in (
            (["--attach", "--web"], "cannot be combined"),
            (["--reissue"], "require --web"),
            (["--no-link"], "require --web"),
        ):
            res = subprocess.run(["bash", str(bootstrap), *bad_flags], capture_output=True, text=True, timeout=10)
            self.assertEqual(res.returncode, 2, (bad_flags, res.stderr))
            self.assertIn(needle, res.stderr)


if __name__ == "__main__":
    unittest.main()
