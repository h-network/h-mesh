"""Tests for the host-side `h-mesh pair` CLI (`services/pair_cli.py`) and Dockerfile `qrencode`."""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import shutil
import socket
import stat
import struct
import sys
import tempfile
import threading
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
H_APP = REPO_ROOT / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from lib.device_pairing import (  # noqa: E402
    CODE_TTL_SECONDS,
    PairedDevice,
    PairingControlClient,
    PairingControlError,
    PairingControlServer,
    PairingManager,
    SOCKET_NAME,
    build_qr_payload,
    group_code,
    unique_name,
)
from modules.office import dispatcher  # noqa: E402
from services import pair_cli  # noqa: E402

_CERT_SHA = "a" * 64


class _InMemoryDeviceStore:
    """Minimal in-memory DeviceStore double for local Unix-socket PairingControlServer tests."""

    def __init__(self) -> None:
        self._devices: dict[str, PairedDevice] = {}
        self._seq = 0

    def add(self, name: str) -> tuple[PairedDevice, str]:
        self._seq += 1
        final = unique_name(name, [d.name for d in self._devices.values()])
        dev_id = f"{self._seq:016x}"
        device = PairedDevice(dev_id, final, f"2026-12-23T00:00:0{self._seq}.000Z")
        self._devices[dev_id] = device
        return device, f"tok-secret-{self._seq}"

    def list_devices(self) -> list[PairedDevice]:
        return sorted(self._devices.values(), key=lambda d: (d.created_at, d.device_id))

    def revoke(self, device_id: object) -> bool:
        if not isinstance(device_id, str):
            return False
        return self._devices.pop(device_id, None) is not None


class _TTYStringIO(io.StringIO):
    def isatty(self) -> bool:
        return True


def _run_cli(argv: list[str], *, tty: bool = True) -> tuple[int, str, str]:
    out = _TTYStringIO() if tty else io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = pair_cli.run(argv)
    return rc, out.getvalue(), err.getvalue()


class PairCliTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="paircli-", dir="/tmp"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def _start_server(
        self,
        *,
        cert_sha256: str | None = _CERT_SHA,
        default_url: str | None = None,
        sock_name: str = SOCKET_NAME,
    ) -> tuple[PairingControlServer, PairingManager, _InMemoryDeviceStore, Path]:
        store = _InMemoryDeviceStore()
        manager = PairingManager(store, cert_sha256=cert_sha256)  # type: ignore[arg-type]
        sock = self.tmp / sock_name
        server = PairingControlServer(manager, sock, default_url=default_url)
        server.start()
        self.addCleanup(server.shutdown)
        return server, manager, store, sock

    def _make_fake_qrencode(self, bin_dir: Path, *, rc: int = 0, stdout_text: str = "██ QR-OK ██\n") -> tuple[Path, Path]:
        bin_dir.mkdir(parents=True, exist_ok=True)
        argv_log = self.tmp / "qrencode.argv"
        stdin_log = self.tmp / "qrencode.stdin"
        script = bin_dir / "qrencode"
        script.write_text(
            f"#!{sys.executable}\n"
            "import json, sys\n"
            f"open({str(argv_log)!r}, 'w', encoding='utf-8').write(json.dumps(sys.argv[1:]))\n"
            f"open({str(stdin_log)!r}, 'wb').write(sys.stdin.buffer.read())\n"
            f"sys.stdout.write({stdout_text!r})\n"
            f"raise SystemExit({rc})\n",
            encoding="utf-8",
        )
        script.chmod(stat.S_IRWXU)
        return argv_log, stdin_log

    def test_issue_renders_qr_via_stdin_never_argv_and_supports_fallback_and_json(self) -> None:
        _server, _manager, _store, sock = self._start_server(default_url="https://127.0.0.1:8443")
        fake_bin = self.tmp / "bin"
        argv_log, stdin_log = self._make_fake_qrencode(fake_bin)

        # 1. Human mode with fake qrencode: exact QR v1 JSON piped on stdin, never in argv.
        with patch.dict(os.environ, {"PATH": str(fake_bin)}, clear=False):
            rc, out, err = _run_cli(["--socket", str(sock), "--url", "https://Office.Example.com:8443"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(err, "")
        recorded_argv = json.loads(argv_log.read_text(encoding="utf-8"))
        recorded_stdin = stdin_log.read_text(encoding="utf-8")
        self.assertEqual(recorded_argv, ["-t", "ANSIUTF8"])

        qr_obj = json.loads(recorded_stdin)
        self.assertEqual(list(qr_obj.keys()), ["v", "url", "cert_sha256", "code"])
        self.assertEqual(qr_obj["v"], 1)
        self.assertEqual(qr_obj["url"], "https://office.example.com:8443")
        self.assertEqual(qr_obj["cert_sha256"], _CERT_SHA)
        self.assertEqual(recorded_stdin, build_qr_payload(qr_obj["url"], _CERT_SHA, qr_obj["code"]))
        # Secret code must NEVER appear in argv.
        self.assertNotIn(qr_obj["code"], " ".join(recorded_argv))

        self.assertIn("WARNING:", out)
        self.assertIn("private", out.lower())
        self.assertIn("██ QR-OK ██", out)
        self.assertIn("URL:     https://office.example.com:8443", out)
        self.assertIn(f"SHA-256: {_CERT_SHA}", out)
        self.assertIn(f"Code:    {group_code(qr_obj['code'])}", out)
        self.assertIn(f"Expires in {CODE_TTL_SECONDS}s", out)

        # 2. Missing qrencode falls back gracefully while printing all manual fields.
        with patch("services.pair_cli.shutil.which", return_value=None):
            rc2, out2, err2 = _run_cli(["--socket", str(sock)])
        self.assertEqual(rc2, 0, err2)
        self.assertIn("qrencode not found", out2)
        self.assertIn("URL:     https://127.0.0.1:8443", out2)
        self.assertIn(f"SHA-256: {_CERT_SHA}", out2)
        self.assertRegex(out2, r"Code:\s+[A-Z2-9]{5}-[A-Z2-9]{5}")
        self.assertIn(f"Expires in {CODE_TTL_SECONDS}s", out2)

        # 3. Failing qrencode exits 0 with graceful fallback hint + manual fields.
        fail_bin = self.tmp / "fail-bin"
        self._make_fake_qrencode(fail_bin, rc=1, stdout_text="")
        with patch.dict(os.environ, {"PATH": str(fail_bin)}, clear=False):
            rc3, out3, err3 = _run_cli(["--socket", str(sock)])
        self.assertEqual(rc3, 0, err3)
        self.assertIn("qrencode failed", out3)
        self.assertIn("URL:     https://127.0.0.1:8443", out3)

        # 4. Non-TTY human issue refuses BEFORE IPC and leaves an existing invitation intact.
        existing_inv = _manager.issue("https://127.0.0.1:8443")
        with patch("services.pair_cli.PairingControlClient") as mock_client:
            rc_notty, out_notty, err_notty = _run_cli(
                ["--socket", str(sock), "--url", "https://office.example.com:8443"], tty=False,
            )
        self.assertEqual(rc_notty, 1)
        self.assertEqual(out_notty, "")
        self.assertIn("non-tty", err_notty.lower())
        mock_client.assert_not_called()
        # Existing invitation is still live and claimable (not replaced or invalidated).
        claimed_existing = _manager.claim(existing_inv["code"], "Existing Phone")
        self.assertEqual(claimed_existing["name"], "Existing Phone")

        # 5. --json mode works cleanly on non-TTY stdout and never runs qrencode.
        with patch("services.pair_cli.subprocess.run") as mock_sub:
            rc4, out4, err4 = _run_cli(
                ["--socket", str(sock), "--url", "https://office.example.com:8443", "--json"], tty=False,
            )
        self.assertEqual(rc4, 0, err4)
        self.assertEqual(err4, "")
        mock_sub.assert_not_called()
        parsed = json.loads(out4)
        self.assertEqual(parsed["url"], "https://office.example.com:8443")
        self.assertEqual(parsed["cert_sha256"], _CERT_SHA)
        self.assertEqual(parsed["grouped_code"], group_code(parsed["code"]))
        self.assertEqual(parsed["expires_in"], CODE_TTL_SECONDS)
        self.assertEqual(parsed["qr_json"], build_qr_payload(parsed["url"], _CERT_SHA, parsed["code"]))

    def test_devices_and_revoke_over_real_control_socket(self) -> None:
        _server, manager, _store, sock = self._start_server(default_url="https://127.0.0.1:8443")

        # Empty devices list (human + JSON)
        rc, out, err = _run_cli(["--socket", str(sock), "--devices"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(out.strip(), "No paired devices.")

        rc_j, out_j, _ = _run_cli(["--socket", str(sock), "--devices", "--json"])
        self.assertEqual(rc_j, 0)
        self.assertEqual(json.loads(out_j), {"devices": []})

        # Pair a real device via PairingManager.claim
        inv = manager.issue("https://127.0.0.1:8443")
        claimed = manager.claim(inv["code"], "Alice's iPhone")
        dev_id = claimed["device_id"]

        # Populated devices table (never shows token)
        rc2, out2, err2 = _run_cli(["--socket", str(sock), "--devices"])
        self.assertEqual(rc2, 0, err2)
        self.assertIn("DEVICE_ID", out2)
        self.assertIn("NAME", out2)
        self.assertIn("CREATED_AT", out2)
        self.assertIn(dev_id, out2)
        self.assertIn("Alice's iPhone", out2)
        self.assertNotIn(claimed["token"], out2)

        rc2_j, out2_j, _ = _run_cli(["--socket", str(sock), "--devices", "--json"])
        self.assertEqual(rc2_j, 0)
        listed = json.loads(out2_j)["devices"]
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["device_id"], dev_id)
        self.assertEqual(listed[0]["name"], "Alice's iPhone")

        # Valid revoke succeeds
        rc3, out3, err3 = _run_cli(["--socket", str(sock), "--revoke", dev_id])
        self.assertEqual(rc3, 0, err3)
        self.assertIn(f"Revoked device {dev_id}.", out3)

        # Revoking again (not found) exits non-zero (human + JSON)
        rc4, out4, err4 = _run_cli(["--socket", str(sock), "--revoke", dev_id])
        self.assertEqual(rc4, 1)
        self.assertEqual(out4, "")
        self.assertIn("not found", err4.lower())

        rc4_j, out4_j, err4_j = _run_cli(["--socket", str(sock), "--revoke", dev_id, "--json"])
        self.assertEqual(rc4_j, 1)
        self.assertEqual(err4_j, "")
        self.assertEqual(json.loads(out4_j), {"revoked": False, "device_id": dev_id})

        # Invalid device_id rejected BEFORE IPC (exit 2)
        for bad_id in ("", "not-hex", "0123456789ABCDEF", "0123456789abcde", "0123456789abcdef0", "0123456789abcdef\n"):
            with self.subTest(bad_id=bad_id), patch("services.pair_cli.PairingControlClient") as mock_client:
                rc_bad, out_bad, err_bad = _run_cli(["--socket", str(sock), "--revoke", bad_id])
                self.assertEqual(rc_bad, 2)
                self.assertEqual(out_bad, "")
                self.assertIn("16 lowercase hex", err_bad)
                mock_client.assert_not_called()

    def test_validation_mutual_exclusion_tenant_resolution_and_control_errors(self) -> None:
        # 1. Mutually exclusive flags exit 2
        for combo in (
            ["--devices", "--revoke", "0123456789abcdef"],
            ["--url", "https://office.example.com", "--devices"],
            ["--url", "https://office.example.com", "--revoke", "0123456789abcdef"],
        ):
            with self.subTest(combo=combo):
                rc, _out, err = _run_cli(combo)
                self.assertEqual(rc, 2)
                self.assertIn("not allowed with argument", err)

        # 2. Missing tenant / socket exits 2 before IPC
        with patch.dict(os.environ, {}, clear=True):
            rc, _out, err = _run_cli([])
        self.assertEqual(rc, 2)
        self.assertIn("tenant is required", err)

        # 3. Invalid --url, invalid --tenant, and symlinked --socket exit 2 before IPC
        for bad_url in ("http://office.example.com", "https://office.example.com/path", "https://0.0.0.0:8443"):
            with self.subTest(bad_url=bad_url), patch("services.pair_cli.PairingControlClient") as mock_client:
                rc, _out, err = _run_cli(["--tenant", "acme", "--url", bad_url])
                self.assertEqual(rc, 2)
                self.assertIn("invalid --url", err)
                mock_client.assert_not_called()

        with patch("services.pair_cli.PairingControlClient") as mock_client:
            rc, _out, err = _run_cli(["--tenant", "../escape"])
            self.assertEqual(rc, 2)
            self.assertIn("invalid tenant", err)
            rc_empty, _out_e, err_e = _run_cli(["--tenant", ""])
            self.assertEqual(rc_empty, 2)
            self.assertIn("invalid tenant", err_e)
            rc_both, _out_b, err_b = _run_cli(["--tenant", "acme", "--socket", str(self.tmp / "s.sock")])
            self.assertEqual(rc_both, 2)
            self.assertIn("not allowed with argument", err_b)
            mock_client.assert_not_called()

        real_target = self.tmp / "real.sock"
        sym_sock = self.tmp / "sym.sock"
        sym_sock.symlink_to(real_target)
        not_a_sock = self.tmp / "regular.file"
        not_a_sock.write_text("not a socket", encoding="utf-8")
        with patch("services.pair_cli.PairingControlClient") as mock_client:
            rc, _out, err = _run_cli(["--socket", str(sym_sock)])
            self.assertEqual(rc, 2)
            self.assertIn("symlink", err.lower())
            rc_reg, _out_r, err_r = _run_cli(["--socket", str(not_a_sock)])
            self.assertEqual(rc_reg, 1)
            self.assertIn("not a unix socket", err_r.lower())
            mock_client.assert_not_called()

        # 4. Control socket errors: url_required, pairing_throttled, pairing_unavailable, socket absent
        _server_w, manager_w, _store_w, sock_w = self._start_server(default_url=None, sock_name="wild.sock")
        rc_u, _out_u, err_u = _run_cli(["--socket", str(sock_w)])
        self.assertEqual(rc_u, 1)
        self.assertIn("--url", err_u)

        # Trigger throttle (5 wrong codes)
        for _ in range(5):
            try:
                manager_w.claim("ABCD2345EF", "Phone")
            except Exception:
                pass
        rc_t, _out_t, err_t = _run_cli(["--socket", str(sock_w), "--url", "https://office.example.com:8443"])
        self.assertEqual(rc_t, 1)
        self.assertIn("throttled", err_t.lower())

        # Pairing disabled (no cert) -> pairing_unavailable
        _server_off, _mgr_off, _store_off, sock_off = self._start_server(cert_sha256=None, sock_name="off.sock")
        rc_off, _out_off, err_off = _run_cli(["--socket", str(sock_off), "--url", "https://office.example.com:8443"])
        self.assertEqual(rc_off, 1)
        self.assertIn("unavailable", err_off.lower())

        # Absent socket -> exit 1 with clean error before connecting
        with patch("services.pair_cli.PairingControlClient") as mock_client:
            rc_abs, _out_abs, err_abs = _run_cli(["--socket", str(self.tmp / "missing.sock")])
        self.assertEqual(rc_abs, 1)
        self.assertIn("could not reach", err_abs.lower())
        mock_client.assert_not_called()

        # 4b. Connected peer UID mismatch refuses BEFORE sending any command bytes
        def _start_sink_socket(path: Path) -> tuple[socket.socket, list[bytes], threading.Event]:
            srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            srv.bind(str(path))
            srv.listen(4)
            srv.settimeout(2.0)
            self.addCleanup(srv.close)
            received: list[bytes] = []
            done = threading.Event()

            def _accept_once() -> None:
                try:
                    conn, _ = srv.accept()
                    with conn:
                        conn.settimeout(1.0)
                        data = conn.recv(4096)
                        if data:
                            received.append(data)
                except OSError:
                    pass
                finally:
                    done.set()

            t = threading.Thread(target=_accept_once, daemon=True)
            t.start()
            return srv, received, done

        uid_sock = self.tmp / "wrong-uid.sock"
        _srv_uid, uid_rx, uid_done = _start_sink_socket(uid_sock)
        real_getsockopt = socket.socket.getsockopt

        def _wrong_peercred(self_sock, level, optname, buflen=0):
            if hasattr(socket, "SO_PEERCRED") and level == socket.SOL_SOCKET and optname == socket.SO_PEERCRED:
                return struct.pack("3i", os.getpid(), os.geteuid() + 1, os.getegid())
            return real_getsockopt(self_sock, level, optname, buflen)

        with patch.object(socket.socket, "getsockopt", _wrong_peercred):
            with self.assertRaises(PairingControlError) as raised_uid:
                PairingControlClient(uid_sock).issue("https://office.example.com:8443")
        uid_done.wait(timeout=2.0)
        self.assertEqual(raised_uid.exception.code, "unavailable")
        self.assertIn("peer uid", raised_uid.exception.message.lower())
        self.assertEqual(uid_rx, [])

        # 4c. Socket replaced across connect refuses BEFORE sending any command bytes
        swap_sock = self.tmp / "swap.sock"
        alt_sock = self.tmp / "alt.sock"
        _srv_swap, swap_rx, swap_done = _start_sink_socket(swap_sock)
        _srv_alt = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        _srv_alt.bind(str(alt_sock))
        _srv_alt.listen(1)
        self.addCleanup(_srv_alt.close)
        real_connect = socket.socket.connect

        def _connect_then_replace(self_sock, address):
            real_connect(self_sock, address)
            if str(address) == str(swap_sock):
                os.replace(alt_sock, swap_sock)

        with patch.object(socket.socket, "connect", _connect_then_replace):
            with self.assertRaises(PairingControlError) as raised_swap:
                PairingControlClient(swap_sock).issue("https://office.example.com:8443")
        swap_done.wait(timeout=2.0)
        self.assertEqual(raised_swap.exception.code, "unavailable")
        self.assertIn("changed", raised_swap.exception.message.lower())
        self.assertEqual(swap_rx, [])

        # 4d. Strict reply validation: non-bool ok, mismatched/missing revoke device_id,
        # mismatched issue url, and non-echoing control error messages
        def _start_canned_reply_socket(path: Path, reply_obj: dict) -> None:
            srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            srv.bind(str(path))
            srv.listen(4)
            srv.settimeout(2.0)
            self.addCleanup(srv.close)

            def _serve_one() -> None:
                try:
                    conn, _ = srv.accept()
                    with conn:
                        conn.settimeout(1.0)
                        conn.recv(4096)
                        conn.sendall(json.dumps(reply_obj, separators=(",", ":")).encode("utf-8") + b"\n")
                except OSError:
                    pass

            threading.Thread(target=_serve_one, daemon=True).start()

        # Non-bool ok ("false") must be rejected by PairingControlClient
        nonbool_sock = self.tmp / "nonbool-ok.sock"
        _start_canned_reply_socket(nonbool_sock, {"ok": "false", "result": []})
        with self.assertRaises(PairingControlError) as raised_nb:
            PairingControlClient(nonbool_sock).devices()
        self.assertEqual(raised_nb.exception.code, "unavailable")

        # Unknown error code/message must NOT echo raw socket strings to stderr
        leak_sock = self.tmp / "leak-err.sock"
        _start_canned_reply_socket(
            leak_sock,
            {"ok": False, "error": "secret_code_xyz", "message": "tok-secret-99999"},
        )
        rc_leak, out_leak, err_leak = _run_cli(["--socket", str(leak_sock), "--devices"])
        self.assertEqual(rc_leak, 1)
        self.assertEqual(out_leak, "")
        self.assertNotIn("secret_code_xyz", err_leak)
        self.assertNotIn("tok-secret-99999", err_leak)
        self.assertIn("pairing request failed", err_leak)

        # Revoke reply missing or mismatching requested device_id -> fail closed
        bad_rev_sock1 = self.tmp / "bad-rev1.sock"
        _start_canned_reply_socket(bad_rev_sock1, {"ok": True, "result": {"revoked": True}})
        rc_br1, _o1, err_br1 = _run_cli(["--socket", str(bad_rev_sock1), "--revoke", "0123456789abcdef"])
        self.assertEqual(rc_br1, 1)
        self.assertIn("malformed revoke reply", err_br1)

        bad_rev_sock2 = self.tmp / "bad-rev2.sock"
        _start_canned_reply_socket(
            bad_rev_sock2,
            {"ok": True, "result": {"revoked": True, "device_id": "fedcba9876543210"}},
        )
        rc_br2, _o2, err_br2 = _run_cli(["--socket", str(bad_rev_sock2), "--revoke", "0123456789abcdef"])
        self.assertEqual(rc_br2, 1)
        self.assertIn("malformed revoke reply", err_br2)

        # Issue reply whose URL differs from requested --url -> fail closed
        wrong_url_sock = self.tmp / "wrong-url.sock"
        wrong_code = "ABCD2345EF"
        wrong_url = "https://other.example.com:8443"
        _start_canned_reply_socket(
            wrong_url_sock,
            {
                "ok": True,
                "result": {
                    "url": wrong_url,
                    "cert_sha256": _CERT_SHA,
                    "code": wrong_code,
                    "grouped_code": group_code(wrong_code),
                    "expires_in": CODE_TTL_SECONDS,
                    "qr_json": build_qr_payload(wrong_url, _CERT_SHA, wrong_code),
                },
            },
        )
        rc_wu, out_wu, err_wu = _run_cli(
            ["--socket", str(wrong_url_sock), "--url", "https://office.example.com:8443", "--json"],
            tty=False,
        )
        self.assertEqual(rc_wu, 1)
        self.assertEqual(out_wu, "")
        self.assertIn("did not match requested --url", err_wu)

        # 5. Tenant + H_MESH_RUN_DIR resolution reaches api-pair.sock cleanly
        run_dir = self.tmp / "run"
        run_dir.mkdir()
        _srv_r, _mgr_r, _st_r, _sock_r = self._start_server(
            default_url="https://127.0.0.1:8443",
            sock_name=str(Path("run") / SOCKET_NAME),
        )
        with patch.dict(os.environ, {"H_MESH_RUN_DIR": str(run_dir), "TENANT": "acme"}, clear=False):
            rc_env, out_env, err_env = _run_cli(["--devices"])
        self.assertEqual(rc_env, 0, err_env)
        self.assertEqual(out_env.strip(), "No paired devices.")

    def test_dispatcher_routing_packaging_and_dockerfile_qrencode(self) -> None:
        # 1. h-mesh pair dispatches to services.pair_cli:main with original remaining argv
        captured: list[list[str]] = []
        with patch.object(pair_cli, "main", side_effect=lambda argv: captured.append(list(argv))):
            dispatcher.main(["pair", "--tenant", "acme", "--url", "https://office.example.com:8443", "--json"])
        self.assertEqual(captured, [["--tenant", "acme", "--url", "https://office.example.com:8443", "--json"]])

        # Unified help advertises pair
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            dispatcher.main([])
        self.assertIn("pair", out.getvalue())

        # 2. pyproject.toml registers h-mesh-pair console script
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        self.assertEqual(pyproject["project"]["scripts"]["h-mesh-pair"], "services.pair_cli:main")

        # 3. container/Dockerfile installs qrencode in apt-get install --no-install-recommends
        dockerfile = (REPO_ROOT / "container" / "Dockerfile").read_text(encoding="utf-8")
        apt_block = re.search(r"apt-get install -y --no-install-recommends(.*?)&& rm -rf", dockerfile, re.S)
        self.assertIsNotNone(apt_block)
        self.assertIn("qrencode", apt_block.group(1).split())

        # 4. CI workflow verifies services.pair_cli import and h-mesh-pair console script
        ci_yml = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
        self.assertIn("import services.pair_cli", ci_yml)
        self.assertIn('"h-mesh-pair"', ci_yml)


if __name__ == "__main__":
    unittest.main()
