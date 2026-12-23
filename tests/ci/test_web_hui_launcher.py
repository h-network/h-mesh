"""Unit & subprocess tests for ``services.web_hui``, ``services.web_cli``, and ``WEB_MODE=hui``."""

from __future__ import annotations

import asyncio
import io
import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
H_APP = REPO_ROOT / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.office import cli as office_cli
from modules.office import dispatcher
from services import api as api_svc
from services import daemons as daemon_svc
from services import telegram_hui, web_cli, web_hui


def _make_fake_hui_checkout(root: Path, *, script_body: str | None = None) -> Path:
    checkout = root / "fake-h-ui"
    web_dir = checkout / "h_ui" / "surfaces" / "web"
    web_dir.mkdir(parents=True, exist_ok=True)
    (checkout / "h_ui" / "__init__.py").write_text("", encoding="utf-8")
    (checkout / "h_ui" / "surfaces" / "__init__.py").write_text("", encoding="utf-8")
    (web_dir / "__init__.py").write_text("", encoding="utf-8")
    default_body = (
        "import json, os, signal, sys, time\n"
        "dump_path = os.environ.get('XDG_STATE_HOME') + '/env_dump.json'\n"
        "with open(dump_path, 'w', encoding='utf-8') as fh:\n"
        "    json.dump(dict(os.environ), fh)\n"
        "stop = False\n"
        "def _on_term(_s, _f):\n"
        "    global stop\n"
        "    stop = True\n"
        "signal.signal(signal.SIGTERM, _on_term)\n"
        "signal.signal(signal.SIGINT, _on_term)\n"
        "sys.stdout.write('READY\\n')\n"
        "sys.stdout.flush()\n"
        "while not stop:\n"
        "    time.sleep(0.05)\n"
    )
    (web_dir / "__main__.py").write_text(
        default_body if script_body is None else script_body,
        encoding="utf-8",
    )
    return checkout


class WebHuiValidationAndEnvTests(unittest.TestCase):
    def test_validate_web_bind_accepts_loopback_only_and_rejects_bad_values(self):
        self.assertEqual(web_hui.validate_web_bind(None), ("127.0.0.1:8787", "127.0.0.1", 8787))
        self.assertEqual(web_hui.validate_web_bind(""), ("127.0.0.1:8787", "127.0.0.1", 8787))
        self.assertEqual(web_hui.validate_web_bind("127.0.0.1:9001"), ("127.0.0.1:9001", "127.0.0.1", 9001))
        self.assertEqual(web_hui.validate_web_bind("LOCALHOST:8788"), ("localhost:8788", "localhost", 8788))
        self.assertEqual(web_hui.validate_web_bind("[::1]:8789"), ("[::1]:8789", "::1", 8789))

        for bad in (
            "0.0.0.0:8787",
            "127.0.0.2:8787",
            "[::]:8787",
            "example.com:8787",
            "127.0.0.1:0",
            "127.0.0.1:65536",
            "127.0.0.1:08787",
            "127.0.0.1",
            "http://127.0.0.1:8787",
            " 127.0.0.1:8787",
            "127.0.0.1:8787 ",
            "127.0.0.1:8787/path",
            "127.0.0.1:8787\n",
            "::1:8787",
        ):
            with self.assertRaises(web_hui.WebHuiConfigError, msg=bad):
                web_hui.validate_web_bind(bad)

    def test_validate_loopback_backend_url_and_derivation(self):
        self.assertEqual(web_hui.validate_loopback_backend_url("http://127.0.0.1:8080"), "http://127.0.0.1:8080")
        self.assertEqual(web_hui.validate_loopback_backend_url("http://localhost:8081/"), "http://localhost:8081")
        self.assertEqual(web_hui.validate_loopback_backend_url("http://[::1]:8082"), "http://[::1]:8082")

        self.assertEqual(web_hui.derive_web_backend_url({}), "http://127.0.0.1:8080")
        self.assertEqual(
            web_hui.derive_web_backend_url({"API_HOST": "localhost", "API_PORT": "9090"}),
            "http://localhost:9090",
        )
        self.assertEqual(
            web_hui.derive_web_backend_url({"API_BIND": "0.0.0.0", "API_PORT": "8085"}),
            "http://127.0.0.1:8085",
        )
        self.assertEqual(
            web_hui.derive_web_backend_url({"API_BIND": "::", "API_PORT": "8086"}),
            "http://[::1]:8086",
        )
        self.assertEqual(
            web_hui.derive_web_backend_url({"API_URL": "http://127.0.0.1:8123", "H_MESH_API_URL": "http://localhost:9999"}),
            "http://localhost:9999",
        )
        # WEB_BACKEND_URL wins over H_MESH_API_URL and API_INTERNAL_HTTP_PORT;
        # API_INTERNAL_HTTP_PORT wins over TLS API_URL.
        self.assertEqual(
            web_hui.derive_web_backend_url({
                "WEB_BACKEND_URL": "http://127.0.0.1:8200",
                "H_MESH_API_URL": "http://localhost:9999",
                "API_INTERNAL_HTTP_PORT": "8082",
                "API_URL": "https://127.0.0.1:8080",
            }),
            "http://127.0.0.1:8200",
        )
        self.assertEqual(
            web_hui.derive_web_backend_url({
                "API_INTERNAL_HTTP_PORT": "8082",
                "API_URL": "https://127.0.0.1:8080",
                "API_TLS_CERT": "/etc/tls/cert.pem",
                "API_TLS_KEY": "/etc/tls/key.pem",
            }),
            "http://127.0.0.1:8082",
        )
        # Explicit https:// without API_INTERNAL_HTTP_PORT / WEB_BACKEND_URL fails closed with clear hint.
        with self.assertRaises(web_hui.WebHuiConfigError) as https_ctx:
            web_hui.validate_loopback_backend_url("https://127.0.0.1:8080")
        self.assertIn("API_INTERNAL_HTTP_PORT", str(https_ctx.exception))
        self.assertIn("WEB_BACKEND_URL", str(https_ctx.exception))

        for bad in (
            "https://127.0.0.1:8080",
            "http://127.0.0.2:8080",
            "http://10.0.0.1:8080",
            "http://127.0.0.1:0",
            "http://127.0.0.1:65536",
            "http://127.0.0.1",
            "http://user:pass@127.0.0.1:8080",
            "http://127.0.0.1:8080?x=1",
            "http://127.0.0.1:8080#frag",
            "http://127.0.0.1:8080/api",
            "http://127.0.0.1:8080\n",
            " http://127.0.0.1:8080",
        ):
            with self.assertRaises(web_hui.WebHuiConfigError, msg=bad):
                web_hui.validate_loopback_backend_url(bad)

    def test_validate_web_office_lead_and_h_ui_path(self):
        self.assertIsNone(web_hui.validate_web_office_lead(None))
        self.assertIsNone(web_hui.validate_web_office_lead(""))
        self.assertEqual(web_hui.validate_web_office_lead("pm"), "pm")
        self.assertEqual(web_hui.validate_web_office_lead("lead-1"), "lead-1")
        for bad_lead in ("12345", "PM", "-pm", "pm ", " pm", "a" * 64, "lead_1", "pm\n"):
            with self.assertRaises(web_hui.WebHuiConfigError, msg=bad_lead):
                web_hui.validate_web_office_lead(bad_lead)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            checkout = _make_fake_hui_checkout(root)
            self.assertEqual(web_hui.validate_h_ui_path(str(checkout)), str(checkout))
            argv = web_hui.build_web_hui_argv({"H_UI_PATH": str(checkout)}, python_executable="/py")
            self.assertEqual(argv[:4], ["/py", "-I", "-u", "-c"])
            self.assertEqual(argv[5:], [str(checkout), "h_ui.surfaces.web"])

            default_argv = web_hui.build_web_hui_argv({}, python_executable="/py")
            self.assertEqual(default_argv, ["/py", "-I", "-u", "-m", "h_ui.surfaces.web"])

            # Symlinked checkout and relative / traversal / padded paths are refused.
            sym = root / "sym-h-ui"
            sym.symlink_to(checkout)
            for bad_path in (
                str(sym),
                "relative/path",
                f"{checkout}/../fake-h-ui",
                f" {checkout}",
                f"{checkout} ",
                f"{checkout}\n",
                str(root / "nonexistent"),
            ):
                with self.assertRaises(web_hui.WebHuiConfigError, msg=bad_path):
                    web_hui.validate_h_ui_path(bad_path)

            # Missing __main__.py is refused.
            empty_dir = root / "empty"
            empty_dir.mkdir()
            with self.assertRaises(web_hui.WebHuiConfigError):
                web_hui.validate_h_ui_path(str(empty_dir))

    def test_build_web_hui_env_strict_allowlist_and_secret_stripping(self):
        with tempfile.TemporaryDirectory() as tmp:
            host_env = {
                "PATH": "/usr/bin:/bin",
                "HOME": tmp,
                "LANG": "C.UTF-8",
                "H_MESH_STATE_DIR": f"{tmp}/state",
                "API_TOKEN": "tok-super-secret-1234",
                "API_PORT": "8090",
                "H_UI_WEB_BIND": "[::1]:8790",
                "H_UI_WEB_OFFICE_LEAD": "pm",
                "REDIS_URL": "redis://:redis-secret@127.0.0.1:6379/0",
                "PROVIDER_LOCAL_TOKEN": "prov-secret",
                "CLAUDE_OAUTH_TOKEN_DEFAULT": "oauth-secret",
                "TELEGRAM_BOT_TOKEN": "12345:tg-secret",
                "UNRELATED_HOST_VAR": "should-not-leak",
            }
            env1 = web_hui.build_web_hui_env(host_env, pod="lab", tenant="ops")
            env2 = web_hui.build_web_hui_env(host_env, pod="lab", tenant="ops")

            self.assertEqual(
                set(env1.keys()),
                {
                    "PATH",
                    "HOME",
                    "LANG",
                    "H_UI_WEB_BIND",
                    "BACKEND_URL",
                    "BACKEND_TOKEN",
                    "H_UI_WEB_LAUNCH_TOKEN",
                    "XDG_STATE_HOME",
                    "H_UI_WEB_OFFICE_LEAD",
                },
            )
            self.assertEqual(env1["H_UI_WEB_BIND"], "[::1]:8790")
            self.assertEqual(env1["BACKEND_URL"], "http://127.0.0.1:8090")
            self.assertEqual(env1["BACKEND_TOKEN"], "tok-super-secret-1234")
            self.assertEqual(env1["XDG_STATE_HOME"], f"{tmp}/state/ops/h-ui-web-state")
            self.assertEqual(env1["H_UI_WEB_OFFICE_LEAD"], "pm")
            self.assertNotEqual(env1["H_UI_WEB_LAUNCH_TOKEN"], env2["H_UI_WEB_LAUNCH_TOKEN"])
            for secret_key in (
                "REDIS_URL",
                "PROVIDER_LOCAL_TOKEN",
                "CLAUDE_OAUTH_TOKEN_DEFAULT",
                "TELEGRAM_BOT_TOKEN",
                "UNRELATED_HOST_VAR",
                "API_TOKEN",
            ):
                self.assertNotIn(secret_key, env1)

            # Omitting H_UI_WEB_OFFICE_LEAD omits it from child env.
            host_env_no_lead = dict(host_env)
            host_env_no_lead.pop("H_UI_WEB_OFFICE_LEAD")
            env3 = web_hui.build_web_hui_env(host_env_no_lead, pod="lab", tenant="ops")
            self.assertNotIn("H_UI_WEB_OFFICE_LEAD", env3)

            # Invalid token never echoes the secret in error text.
            bad_token_env = dict(host_env, API_TOKEN="bad secret with spaces")
            with self.assertRaises(web_hui.WebHuiConfigError) as ctx:
                web_hui.build_web_hui_env(bad_token_env, pod="lab", tenant="ops")
            self.assertNotIn("bad secret", str(ctx.exception))

            # H_UI_WEB_BIND port colliding with BACKEND_URL port fails closed.
            collide_env = dict(host_env, H_UI_WEB_BIND="127.0.0.1:8090", API_PORT="8090")
            with self.assertRaises(web_hui.WebHuiConfigError) as collide_ctx:
                web_hui.build_web_hui_env(collide_env, pod="lab", tenant="ops")
            self.assertIn("must differ", str(collide_ctx.exception))

            # Both web_hui and telegram_hui prefer API_INTERNAL_HTTP_PORT over TLS API_URL (no BACKEND_CA_FILE).
            tls_plus_internal = {
                "PATH": "/usr/bin:/bin",
                "HOME": tmp,
                "H_MESH_STATE_DIR": f"{tmp}/state",
                "API_TOKEN": "tok-super-secret-1234",
                "API_URL": "https://127.0.0.1:8080",
                "API_PORT": "8080",
                "API_INTERNAL_HTTP_PORT": "8082",
                "API_CA_CERT": f"{tmp}/nonexistent-ca.pem",
                "TELEGRAM_BOT_TOKEN": "123456:abcdef1234567890",
                "TELEGRAM_CHAT_ID": "987654321",
            }
            web_env_int = web_hui.build_web_hui_env(tls_plus_internal, pod="lab", tenant="ops")
            self.assertEqual(web_env_int["BACKEND_URL"], "http://127.0.0.1:8082")
            tg_env_int = telegram_hui.build_hui_env(tls_plus_internal, pod="lab", tenant="ops")
            self.assertEqual(tg_env_int["BACKEND_URL"], "http://127.0.0.1:8082")
            self.assertNotIn("BACKEND_CA_FILE", tg_env_int)


class WebHuiSupervisorLifecycleTests(unittest.TestCase):
    def _spawn_supervisor(self, tmp: Path, checkout: Path, *, extra_env: dict[str, str] | None = None) -> subprocess.Popen[str]:
        run_dir = tmp / "run"
        state_dir = tmp / "state"
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(tmp),
            "PYTHONPATH": str(H_APP),
            "POD": "lab",
            "TENANT": "ops",
            "H_MESH_RUN_DIR": str(run_dir),
            "H_MESH_STATE_DIR": str(state_dir),
            "API_TOKEN": "operator-secret-token",
            "API_PORT": "8080",
            "H_UI_WEB_BIND": "127.0.0.1:8787",
            "H_UI_PATH": str(checkout),
            "REDIS_URL": "redis://:never-leak@127.0.0.1:6379/0",
        }
        if extra_env:
            env.update(extra_env)
        return subprocess.Popen(
            [sys.executable, "-u", "-m", "services.web_hui"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def test_ready_handshake_publishes_0600_link_and_sigterm_cleans_up(self):
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            checkout = _make_fake_hui_checkout(tmp)
            proc = self._spawn_supervisor(tmp, checkout)
            link_path = tmp / "run" / web_hui.LINK_FILENAME
            try:
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline and not link_path.exists():
                    if proc.poll() is not None:
                        out, err = proc.communicate(timeout=2)
                        self.fail(f"supervisor exited early ({proc.returncode}): {out} {err}")
                    time.sleep(0.05)
                self.assertTrue(link_path.exists(), "web-hui.link was not published after READY")

                st = os.lstat(link_path)
                self.assertTrue(stat.S_ISREG(st.st_mode))
                self.assertEqual(stat.S_IMODE(st.st_mode), 0o600)
                self.assertEqual(stat.S_IMODE(os.lstat(tmp / "run").st_mode), 0o700)
                self.assertEqual(stat.S_IMODE(os.lstat(tmp / "state" / "ops" / "h-ui-web-state").st_mode), 0o700)

                link, bind, token = web_cli.read_link_file_safe(tmp / "run")
                self.assertEqual(bind, "127.0.0.1:8787")
                self.assertEqual(link, f"http://127.0.0.1:8787/#launch={token}")

                # Verify child received allowlisted env matching the published launch token.
                child_env = json.loads((tmp / "state" / "ops" / "h-ui-web-state" / "env_dump.json").read_text())
                self.assertEqual(child_env["H_UI_WEB_LAUNCH_TOKEN"], token)
                self.assertEqual(child_env["BACKEND_URL"], "http://127.0.0.1:8080")
                self.assertEqual(child_env["BACKEND_TOKEN"], "operator-secret-token")
                self.assertNotIn("REDIS_URL", child_env)

                proc.send_signal(signal.SIGTERM)
                out, err = proc.communicate(timeout=10)
                self.assertEqual(proc.returncode, 0, err)
                self.assertFalse(link_path.exists(), "web-hui.link should be removed on SIGTERM")
                self.assertNotIn(token, out + err)
                self.assertNotIn("operator-secret-token", out + err)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)

    def test_non_ready_output_and_timeout_fail_closed_without_publishing_link(self):
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            bad_checkout = _make_fake_hui_checkout(
                tmp,
                script_body="import sys; sys.stdout.write('NOT_READY\\n'); sys.stdout.flush()\n",
            )
            proc = self._spawn_supervisor(tmp, bad_checkout)
            out, err = proc.communicate(timeout=10)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("READY", err)
            self.assertFalse((tmp / "run" / web_hui.LINK_FILENAME).exists())

        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            silent_checkout = _make_fake_hui_checkout(
                tmp,
                script_body="import time; time.sleep(30)\n",
            )
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": str(tmp),
                "H_MESH_RUN_DIR": str(tmp / "run"),
                "H_MESH_STATE_DIR": str(tmp / "state"),
                "API_TOKEN": "operator-secret-token",
                "H_UI_PATH": str(silent_checkout),
            }
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                rc = web_hui.run_supervisor(
                    env, pod="lab", tenant="ops", ready_timeout=0.3, stop_timeout=2.0, install_signals=False
                )
            self.assertEqual(rc, 1)
            self.assertIn("READY", stderr.getvalue())
            self.assertFalse((tmp / "run" / web_hui.LINK_FILENAME).exists())

    def test_child_crash_after_ready_removes_link_and_respects_inode_ownership(self):
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            crash_checkout = _make_fake_hui_checkout(
                tmp,
                script_body=(
                    "import sys, time\n"
                    "sys.stdout.write('READY\\n'); sys.stdout.flush()\n"
                    "time.sleep(0.2)\n"
                    "sys.exit(7)\n"
                ),
            )
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": str(tmp),
                "H_MESH_RUN_DIR": str(tmp / "run"),
                "H_MESH_STATE_DIR": str(tmp / "state"),
                "API_TOKEN": "operator-secret-token",
                "H_UI_PATH": str(crash_checkout),
            }
            rc = web_hui.run_supervisor(env, pod="lab", tenant="ops", ready_timeout=5.0, install_signals=False)
            self.assertEqual(rc, 7)
            self.assertFalse((tmp / "run" / web_hui.LINK_FILENAME).exists())

            # Ownership check: remove_owned_link_file leaves a replaced link file untouched.
            tok_a = web_hui.generate_launch_token()
            tok_b = web_hui.generate_launch_token()
            _, id_a = web_hui.write_link_file_atomic(tmp / "run", f"http://127.0.0.1:8787/#launch={tok_a}")
            link_path, _id_b = web_hui.write_link_file_atomic(tmp / "run", f"http://127.0.0.1:8787/#launch={tok_b}")
            web_hui.remove_owned_link_file(tmp / "run", id_a)
            self.assertTrue(link_path.exists())
            self.assertEqual(web_cli.read_link_file_safe(tmp / "run")[2], tok_b)

            # Child exit code 2 (bad config/auth) and 1 (fatal) propagate cleanly without respawning.
            for expected_rc in (2, 1):
                exit_checkout = _make_fake_hui_checkout(
                    tmp / f"exit-{expected_rc}",
                    script_body=f"import sys\nsys.stdout.write('READY\\n'); sys.stdout.flush()\nsys.exit({expected_rc})\n",
                )
                rc_exit = web_hui.run_supervisor(
                    dict(env, H_UI_PATH=str(exit_checkout)),
                    pod="lab",
                    tenant="ops",
                    ready_timeout=5.0,
                    install_signals=False,
                )
                self.assertEqual(rc_exit, expected_rc)

            # 120 s link TTL auto-removal: link disappears after link_ttl while gateway keeps running.
            ttl_checkout = _make_fake_hui_checkout(
                tmp / "ttl",
                script_body=(
                    "import sys, time\n"
                    "sys.stdout.write('READY\\n'); sys.stdout.flush()\n"
                    "time.sleep(0.5)\n"
                    "sys.exit(3)\n"
                ),
            )
            ttl_run = tmp / "ttl-run"
            rc_ttl = web_hui.run_supervisor(
                dict(env, H_MESH_RUN_DIR=str(ttl_run), H_UI_PATH=str(ttl_checkout)),
                pod="lab",
                tenant="ops",
                ready_timeout=5.0,
                link_ttl=0.15,
                install_signals=False,
            )
            self.assertEqual(rc_ttl, 3)
            self.assertFalse((ttl_run / web_hui.LINK_FILENAME).exists())


class WebCliAndDaemonWiringTests(unittest.TestCase):
    def test_link_tty_refusal_json_output_and_security_checks(self):
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            run_dir = tmp / "run"
            tok = web_hui.generate_launch_token()
            expected_link = f"http://127.0.0.1:8787/#launch={tok}"
            link_path, _ = web_hui.write_link_file_atomic(run_dir, expected_link)
            env = {"H_MESH_RUN_DIR": str(run_dir), "TENANT": "ops"}

            # Non-TTY human mode refuses before printing link.
            out, err = io.StringIO(), io.StringIO()
            with patch("services.web_cli._stdout_is_tty", return_value=False):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = web_cli.run(["--link"], environ=env)
            self.assertEqual(rc, 1)
            self.assertEqual(out.getvalue(), "")
            self.assertNotIn(tok, err.getvalue())
            self.assertIn("non-TTY", err.getvalue())

            # TTY human mode prints warning + link.
            out, err = io.StringIO(), io.StringIO()
            with patch("services.web_cli._stdout_is_tty", return_value=True):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = web_cli.run(["--link"], environ=env)
            self.assertEqual(rc, 0)
            self.assertIn("Warning:", out.getvalue())
            self.assertIn(expected_link, out.getvalue())

            # --json works non-TTY.
            out, err = io.StringIO(), io.StringIO()
            with patch("services.web_cli._stdout_is_tty", return_value=False):
                with redirect_stdout(out), redirect_stderr(err):
                    rc = web_cli.run(["--link", "--json"], environ=env)
            self.assertEqual(rc, 0)
            payload = json.loads(out.getvalue())
            self.assertEqual(payload, {"url": expected_link, "bind": "127.0.0.1:8787", "origin": "http://127.0.0.1:8787"})

            # Loose permissions (0644) refused.
            os.chmod(link_path, 0o644)
            with self.assertRaises(web_cli.WebLinkError):
                web_cli.read_link_file_safe(run_dir)
            os.chmod(link_path, 0o600)

            # Wrong UID refused.
            real_fstat = os.fstat
            def _wrong_uid_fstat(fd):
                st = real_fstat(fd)
                if stat.S_ISREG(st.st_mode):
                    return os.stat_result((st.st_mode, st.st_ino, st.st_dev, st.st_nlink, st.st_uid + 1, st.st_gid, st.st_size, st.st_atime, st.st_mtime, st.st_ctime))
                return st
            with patch("services.web_cli.os.fstat", side_effect=_wrong_uid_fstat):
                with self.assertRaises(web_cli.WebLinkError):
                    web_cli.read_link_file_safe(run_dir)

            # Symlinked link file refused.
            target_file = tmp / "other.link"
            target_file.write_text(f"{expected_link}\n", encoding="utf-8")
            os.chmod(target_file, 0o600)
            link_path.unlink()
            link_path.symlink_to(target_file)
            with self.assertRaises(web_cli.WebLinkError):
                web_cli.read_link_file_safe(run_dir)

            # Symlinked run_dir ancestor refused.
            sym_run = tmp / "sym-run"
            sym_run.symlink_to(run_dir)
            with self.assertRaises(web_cli.WebLinkError):
                web_cli.read_link_file_safe(sym_run)

            # FIFO link file refused without blocking.
            link_path.unlink()
            os.mkfifo(link_path, 0o600)
            with self.assertRaises(web_cli.WebLinkError):
                web_cli.read_link_file_safe(run_dir)
            link_path.unlink()

            # Unexpandable ~user in H_MESH_RUN_DIR exits 2 cleanly (no traceback).
            err = io.StringIO()
            with redirect_stderr(err):
                rc_bad = web_cli.run(["--link", "--json"], environ={"H_MESH_RUN_DIR": "~no-such-user-hmesh/run"})
            self.assertEqual(rc_bad, 2)
            self.assertIn("invalid H_MESH_RUN_DIR", err.getvalue())

            # Expired link (>120 s mtime) and future-dated link (>5 s future mtime) are refused cleanly.
            fresh_path, _ = web_hui.write_link_file_atomic(run_dir, expected_link)
            stale_ts = time.time() - (web_hui.LINK_TTL_SECONDS + 5.0)
            os.utime(fresh_path, (stale_ts, stale_ts))
            out_exp, err_exp = io.StringIO(), io.StringIO()
            with redirect_stdout(out_exp), redirect_stderr(err_exp):
                rc_exp = web_cli.run(["--link", "--json"], environ=env)
            self.assertEqual(rc_exp, 1)
            self.assertEqual(out_exp.getvalue(), "")
            self.assertIn("expired", err_exp.getvalue().lower())
            self.assertNotIn(tok, err_exp.getvalue())

            future_ts = time.time() + 60.0
            os.utime(fresh_path, (future_ts, future_ts))
            out_fut, err_fut = io.StringIO(), io.StringIO()
            with redirect_stdout(out_fut), redirect_stderr(err_fut):
                rc_fut = web_cli.run(["--link", "--json"], environ=env)
            self.assertEqual(rc_fut, 1)
            self.assertEqual(out_fut.getvalue(), "")
            self.assertIn("invalid timestamp", err_fut.getvalue().lower())
            self.assertNotIn(tok, err_fut.getvalue())

    def test_reissue_refuses_non_tty_human_and_rotates_token_in_json_mode(self):
        with tempfile.TemporaryDirectory() as tmp_str:
            tmp = Path(tmp_str)
            checkout = _make_fake_hui_checkout(tmp)
            run_dir = tmp / "run"
            state_dir = tmp / "state"
            base_env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "HOME": str(tmp),
                "PYTHONPATH": str(H_APP),
                "POD": "lab",
                "TENANT": "ops",
                "H_MESH_RUN_DIR": str(run_dir),
                "H_MESH_STATE_DIR": str(state_dir),
                "WEB_MODE": "hui",
                "API_TOKEN": "reissue-secret-token",
                "H_UI_WEB_BIND": "127.0.0.1:8787",
                "H_UI_PATH": str(checkout),
            }
            venv_dir = tmp / "fake-venv"
            (venv_dir / "bin").mkdir(parents=True)
            (venv_dir / "bin" / "python").symlink_to(sys.executable)

            try:
                # Non-TTY human --reissue fails closed BEFORE touching daemons.
                out, err = io.StringIO(), io.StringIO()
                with patch("services.web_cli._stdout_is_tty", return_value=False):
                    with redirect_stdout(out), redirect_stderr(err):
                        rc = web_cli.run(["--reissue", "--tenant", "ops", "--venv", str(venv_dir)], environ=base_env)
                self.assertEqual(rc, 1)
                self.assertFalse((run_dir / "web_hui.pid").exists())

                # First --reissue --json starts web_hui and returns a fresh link.
                out1, err1 = io.StringIO(), io.StringIO()
                with patch("services.web_cli._stdout_is_tty", return_value=False):
                    with redirect_stdout(out1), redirect_stderr(err1):
                        rc1 = web_cli.run(
                            ["--reissue", "--tenant", "ops", "--pod", "lab", "--venv", str(venv_dir), "--json"],
                            environ=base_env,
                        )
                self.assertEqual(rc1, 0, err1.getvalue())
                data1 = json.loads(out1.getvalue())
                self.assertTrue(data1["url"].startswith("http://127.0.0.1:8787/#launch="))

                # Second --reissue --json stops old web_hui, starts a fresh one, and returns a DISTINCT token.
                out2, err2 = io.StringIO(), io.StringIO()
                with patch("services.web_cli._stdout_is_tty", return_value=False):
                    with redirect_stdout(out2), redirect_stderr(err2):
                        rc2 = web_cli.run(
                            ["--reissue", "--tenant", "ops", "--pod", "lab", "--venv", str(venv_dir), "--json"],
                            environ=base_env,
                        )
                self.assertEqual(rc2, 0, err2.getvalue())
                data2 = json.loads(out2.getvalue())
                self.assertNotEqual(data1["url"], data2["url"])
            finally:
                daemon_svc._stop_one("web_hui", run_dir / "web_hui.pid", log=lambda _m: None, env=base_env, quiet_if_absent=True)

    def test_daemons_web_mode_selection_filter_and_operator_only_gating(self):
        self.assertEqual(daemon_svc.OPTIONAL_DAEMON_MODULES["web_hui"], "services.web_hui")

        with patch("services.daemons.memory_indexer_skip_reason", return_value="skip"):
            mods_enabled = daemon_svc.enabled_daemon_modules({"WEB_MODE": "hui", "API_TOKEN": "tok"})
            self.assertEqual(mods_enabled["web_hui"], "services.web_hui")
            self.assertEqual(mods_enabled["api"], "services.api")

            mods_no_tok = daemon_svc.enabled_daemon_modules({"WEB_MODE": "hui"})
            self.assertNotIn("web_hui", mods_no_tok)

            mods_off = daemon_svc.enabled_daemon_modules({"WEB_MODE": "off", "API_TOKEN": "tok"})
            self.assertNotIn("web_hui", mods_off)

            mods_unset = daemon_svc.enabled_daemon_modules({"API_TOKEN": "tok"})
            self.assertNotIn("web_hui", mods_unset)

            with self.assertRaises(daemon_svc.DaemonError):
                daemon_svc.enabled_daemon_modules({"WEB_MODE": "bogus", "API_TOKEN": "tok"})

        # Optional env filter for setup.sh preservation.
        with tempfile.TemporaryDirectory() as tmp_str:
            checkout = _make_fake_hui_checkout(Path(tmp_str))
            kept, warnings = web_hui.filter_optional_web_env(
                {"WEB_MODE": "hui", "H_UI_WEB_BIND": "localhost:8799", "H_UI_PATH": str(checkout), "H_UI_WEB_OFFICE_LEAD": "pm"},
                persisted={},
            )
            self.assertEqual(warnings, [])
            self.assertEqual(
                kept,
                {
                    "WEB_MODE": "hui",
                    "H_UI_WEB_BIND": "localhost:8799",
                    "H_UI_PATH": str(checkout),
                    "H_UI_WEB_OFFICE_LEAD": "pm",
                },
            )
            kept_off, warnings_off = web_hui.filter_optional_web_env(
                {"WEB_MODE": "off"},
                persisted={"WEB_MODE": "hui", "H_UI_WEB_BIND": "127.0.0.1:8787"},
            )
            self.assertEqual(warnings_off, [])
            self.assertNotIn("WEB_MODE", kept_off)

        # Operator-only gating: h-mesh-agent web exits 2 for both colleague and lead.
        for is_lead in (False, True):
            err = io.StringIO()
            with patch.object(office_cli, "_caller_is_lead", return_value=is_lead):
                with redirect_stderr(err):
                    with self.assertRaises(SystemExit) as ctx:
                        office_cli.agent_main(["web", "--link"])
            self.assertEqual(ctx.exception.code, 2)
            self.assertIn("operator-only command", err.getvalue())
            self.assertIn("h-mesh web", err.getvalue())

        # Packaging, dispatcher, and CI workflow wiring.
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        self.assertEqual(pyproject["project"]["scripts"]["h-mesh-web"], "services.web_cli:main")
        self.assertIn("web", dispatcher._SERVICE_ROUTES)
        ci_yml = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
        self.assertIn("import services.web_cli", ci_yml)
        self.assertIn("import services.web_hui", ci_yml)
        self.assertIn('"h-mesh-web"', ci_yml)

    def test_api_internal_http_port_validation_loopback_bind_and_pair_refusal(self):
        # 1. Port validation and collision checks.
        self.assertIsNone(api_svc.validate_internal_http_port(None, api_port=8080))
        self.assertIsNone(api_svc.validate_internal_http_port("", api_port=8080))
        self.assertEqual(api_svc.validate_internal_http_port("8082", api_port=8080, web_bind_port=8787), 8082)
        for bad in ("0", "65536", "08082", "-1", "abc", "8082 ", "8080"):
            with self.assertRaises(ValueError, msg=bad):
                api_svc.validate_internal_http_port(bad, api_port=8080, web_bind_port=8787)
        with self.assertRaises(ValueError):
            api_svc.validate_internal_http_port("8787", api_port=8080, web_bind_port=8787)

        # 2. _InternalHttpApp refuses /api/v1/pair with 503 pairing_unavailable and forwards other routes.
        forwarded_scopes: list[dict] = []

        async def _inner_app(scope, receive, send):
            forwarded_scopes.append(dict(scope))
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok", "more_body": False})

        wrapped = api_svc._InternalHttpApp(_inner_app)

        async def _call(path: str, raw_path: bytes | None = None, root_path: str = "", scheme: str = "http"):
            events: list[dict] = []

            async def _receive():
                return {"type": "http.request", "body": b"", "more_body": False}

            async def _send(msg):
                events.append(msg)

            scope = {"type": "http", "method": "POST", "path": path, "scheme": scheme}
            if raw_path is not None:
                scope["raw_path"] = raw_path
            if root_path:
                scope["root_path"] = root_path
            await wrapped(scope, _receive, _send)
            return events

        for blocked_path in ("/api/v1/pair", "/api/v1/pair/", "/api/v1/pair/extra", "//api/v1/pair", "/API/V1/PAIR"):
            events = asyncio.run(_call(blocked_path))
            self.assertEqual(events[0]["status"], 503, blocked_path)
            self.assertEqual(json.loads(events[1]["body"].decode()), {"detail": "pairing_unavailable"})

        # Starlette strips root_path before route matching; _InternalHttpApp must block it too.
        root_events = asyncio.run(_call("/proxy/api/v1/pair", root_path="/proxy", scheme="https"))
        self.assertEqual(root_events[0]["status"], 503)
        self.assertEqual(json.loads(root_events[1]["body"].decode()), {"detail": "pairing_unavailable"})
        self.assertEqual(forwarded_scopes, [])

        # Non-pair routes pass through with scheme pinned to plain http (never https).
        ok_events = asyncio.run(_call("/agents", scheme="https"))
        self.assertEqual(ok_events[0]["status"], 200)
        self.assertEqual([s["path"] for s in forwarded_scopes], ["/agents"])
        self.assertEqual(forwarded_scopes[0]["scheme"], "http")

        # 3. services.api.main binds internal listener strictly to 127.0.0.1 (no TLS, lifespan="off")
        #    and coordinates dual shutdown via _serve_dual.
        configs: list[tuple] = []

        class _FakeConfig:
            def __init__(self, app, **kwargs):
                self.app = app
                self.kwargs = kwargs
                configs.append((app, kwargs))

        class _FakeServer:
            def __init__(self, cfg):
                self.cfg = cfg
                self.should_exit = False
                self.install_signal_handlers = lambda: None
                self.served = False

            async def serve(self):
                self.served = True
                while not self.should_exit:
                    await asyncio.sleep(0.01)

        fake_settings = type(
            "FakeSettings",
            (),
            {
                "api_bind": "0.0.0.0",
                "api_port": 8080,
                "api_tls_cert": None,
                "api_tls_key": None,
                "tenant": "ops",
                "validate": lambda self: None,
            },
        )()
        fake_app = type("FakeApp", (), {"state": type("S", (), {"pairing": type("P", (), {"enabled": False})()})()})()

        servers_created: list[_FakeServer] = []

        def _make_server(cfg):
            srv = _FakeServer(cfg)
            servers_created.append(srv)
            return srv

        real_serve_dual = api_svc._serve_dual

        async def _fake_serve_dual(primary, internal):
            # Trigger coordinated stop from primary finishing.
            primary.should_exit = True
            await real_serve_dual(primary, internal)

        with (
            patch.dict(os.environ, {"API_INTERNAL_HTTP_PORT": "8082", "H_UI_WEB_BIND": "127.0.0.1:8787"}, clear=False),
            patch("services.api.configure_logging"),
            patch("services.api.ApiSettings.from_env", return_value=fake_settings),
            patch("services.api.create_app", return_value=fake_app),
            patch("services.api.uvicorn.Config", side_effect=_FakeConfig),
            patch("services.api.uvicorn.Server", side_effect=_make_server),
            patch("services.api._serve_dual", side_effect=_fake_serve_dual),
        ):
            out = io.StringIO()
            with redirect_stdout(out):
                api_svc.main()

        self.assertEqual(len(configs), 2)
        self.assertEqual(configs[0][1]["host"], "0.0.0.0")
        self.assertEqual(configs[0][1]["port"], 8080)
        self.assertIsInstance(configs[1][0], api_svc._InternalHttpApp)
        self.assertEqual(configs[1][1]["host"], "127.0.0.1")
        self.assertEqual(configs[1][1]["port"], 8082)
        self.assertEqual(configs[1][1]["lifespan"], "off")
        self.assertIs(configs[1][1]["proxy_headers"], False)
        self.assertNotIn("ssl_certfile", configs[1][1])
        self.assertTrue(servers_created[0].served and servers_created[1].served)
        self.assertTrue(servers_created[1].should_exit)


if __name__ == "__main__":
    unittest.main()
