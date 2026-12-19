"""Unit and subprocess smoke tests for services.telegram_headless."""
from __future__ import annotations

import http.server
import json
import os
import signal
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from services.telegram_headless import build_headless_env, derive_api_url, main as launcher_main

REPO_ROOT = Path(__file__).resolve().parents[2]


class _FakeTelegramServer:
    """Minimal loopback Telegram Bot API server answering getUpdates."""

    def __init__(self) -> None:
        self.poll_event = threading.Event()
        self.request_paths: list[str] = []
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0") or "0")
                if length:
                    self.rfile.read(length)
                parent.request_paths.append(self.path)
                parent.poll_event.set()
                payload = json.dumps({"ok": True, "result": []}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format, *args):
                return

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._httpd.server_address[1]
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5)


class TestTelegramHeadlessLauncher(unittest.TestCase):
    def test_derive_api_url_precedence_and_bind_variants(self) -> None:
        self.assertEqual(
            derive_api_url({"API_URL": "https://explicit.example:9443", "H_MESH_API_URL": "http://legacy:8080"}),
            "https://explicit.example:9443",
        )
        self.assertEqual(
            derive_api_url({"H_MESH_API_URL": "https://legacy.example:8443"}),
            "https://legacy.example:8443",
        )
        self.assertEqual(derive_api_url({}), "http://127.0.0.1:8080")
        self.assertEqual(derive_api_url({"API_BIND": "0.0.0.0", "API_PORT": "9090"}), "http://127.0.0.1:9090")
        self.assertEqual(derive_api_url({"API_BIND": "::", "API_PORT": "8081"}), "http://[::1]:8081")
        self.assertEqual(derive_api_url({"API_BIND": "[::]", "API_PORT": "8081"}), "http://[::1]:8081")
        self.assertEqual(derive_api_url({"API_BIND": "::1", "API_PORT": "8082"}), "http://[::1]:8082")
        self.assertEqual(derive_api_url({"API_BIND": "fd00::5", "API_PORT": "8083"}), "http://[fd00::5]:8083")
        self.assertEqual(derive_api_url({"API_BIND": "[fd00::5]", "API_PORT": "8083"}), "http://[fd00::5]:8083")
        self.assertEqual(
            derive_api_url({
                "API_BIND": "0.0.0.0",
                "API_PORT": "8443",
                "API_TLS_CERT": "/etc/h-mesh/cert.pem",
                "API_TLS_KEY": "/etc/h-mesh/key.pem",
            }),
            "https://127.0.0.1:8443",
        )
        self.assertEqual(
            derive_api_url({
                "API_BIND": "127.0.0.1",
                "API_PORT": "8443",
                "API_TLS_CERT": "/etc/h-mesh/cert.pem",
            }),
            "http://127.0.0.1:8443",
        )

    def test_build_headless_env_fallbacks_and_overrides(self) -> None:
        env = build_headless_env({
            "API_BIND": "0.0.0.0",
            "API_PORT": "18080",
            "H_MESH_API_TOKEN": "fallback-api-token",
            "TELEGRAM_BOT_TOKEN": "bot-tok",
            "TELEGRAM_CHAT_ID": "123456789",
            "API_CA_CERT": "/tmp/ca.pem",
        })
        self.assertEqual(env["API_URL"], "http://127.0.0.1:18080")
        self.assertEqual(env["API_TOKEN"], "fallback-api-token")
        self.assertEqual(env["TELEGRAM_ALLOWED_CHAT_IDS"], "123456789")
        self.assertEqual(env["API_CA_CERT"], "/tmp/ca.pem")

        explicit = build_headless_env({
            "API_TOKEN": "primary-token",
            "H_MESH_API_TOKEN": "fallback-token",
            "TELEGRAM_CHAT_ID": "111",
            "TELEGRAM_ALLOWED_CHAT_IDS": "222,333",
        })
        self.assertEqual(explicit["API_TOKEN"], "primary-token")
        self.assertEqual(explicit["TELEGRAM_ALLOWED_CHAT_IDS"], "222,333")

    def test_main_delegates_without_secrets_on_argv(self) -> None:
        captured_argv: list[list[str] | None] = []
        captured_env: dict[str, str] = {}

        def _fake_headless_main(argv=None):
            captured_argv.append(argv)
            for key in ("API_URL", "API_TOKEN", "TELEGRAM_ALLOWED_CHAT_IDS"):
                captured_env[key] = os.environ.get(key, "")
            return 0

        base_env = {
            "POD": "testpod",
            "TENANT": "testtenant",
            "API_BIND": "0.0.0.0",
            "API_PORT": "18081",
            "H_MESH_API_TOKEN": "secret-api-tok",
            "TELEGRAM_BOT_TOKEN": "secret-tg-tok",
            "TELEGRAM_CHAT_ID": "424242",
        }
        with patch.dict(os.environ, base_env, clear=True):
            with patch("services.telegram_headless.headless_main", side_effect=_fake_headless_main):
                launcher_main()

        self.assertEqual(captured_argv, [[]])
        self.assertEqual(captured_env["API_URL"], "http://127.0.0.1:18081")
        self.assertEqual(captured_env["API_TOKEN"], "secret-api-tok")
        self.assertEqual(captured_env["TELEGRAM_ALLOWED_CHAT_IDS"], "424242")

    def test_main_rejects_missing_identity_and_missing_config(self) -> None:
        base_env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(REPO_ROOT / "h-app"),
        }
        res_no_id = subprocess.run(
            [sys.executable, "-m", "services.telegram_headless"],
            env=base_env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertNotEqual(res_no_id.returncode, 0)
        self.assertIn("POD and TENANT", res_no_id.stderr)
        self.assertNotIn("Traceback", res_no_id.stderr)

        res_no_cfg = subprocess.run(
            [sys.executable, "-m", "services.telegram_headless"],
            env={
                **base_env,
                "POD": "p",
                "TENANT": "t",
                "TELEGRAM_BOT_TOKEN": "secret-should-not-leak",
                "API_TOKEN": "api-secret-should-not-leak",
            },
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(res_no_cfg.returncode, 2)
        self.assertIn("TELEGRAM_ALLOWED_CHAT_IDS", res_no_cfg.stderr)
        self.assertNotIn("Traceback", res_no_cfg.stderr)
        self.assertNotIn("secret-should-not-leak", res_no_cfg.stderr)
        self.assertNotIn("api-secret-should-not-leak", res_no_cfg.stderr)

    def test_subprocess_smoke_starts_and_stops_cleanly_against_loopback_mocks(self) -> None:
        tg_server = _FakeTelegramServer()
        tg_server.start()
        proc = None
        try:
            env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(REPO_ROOT / "h-app"),
                "POD": "smokepod",
                "TENANT": "smoketenant",
                "API_BIND": "0.0.0.0",
                "API_PORT": "18999",
                "API_TOKEN": "smoke-api-token",
                "TELEGRAM_BOT_TOKEN": "smoke-bot-token",
                "TELEGRAM_CHAT_ID": "987654321",
                "TELEGRAM_API_BASE": tg_server.base_url,
                "TELEGRAM_POLL_TIMEOUT_S": "1",
            }
            proc = subprocess.Popen(
                [sys.executable, "-u", "-m", "services.telegram_headless"],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertTrue(tg_server.poll_event.wait(timeout=10.0), "launcher never polled getUpdates")
            self.assertIsNone(proc.poll(), "launcher exited prematurely while polling")
            self.assertTrue(any(p.endswith("/getUpdates") for p in tg_server.request_paths))

            proc.send_signal(signal.SIGTERM)
            stdout, stderr = proc.communicate(timeout=10)
            self.assertEqual(proc.returncode, 0, f"unexpected exit {proc.returncode}: {stdout}\n{stderr}")
            self.assertNotIn("Traceback", stderr)
            self.assertNotIn("smoke-bot-token", stdout + stderr)
            self.assertNotIn("smoke-api-token", stdout + stderr)
        finally:
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            tg_server.close()


if __name__ == "__main__":
    unittest.main()
