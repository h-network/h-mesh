"""Redis-free unit and loopback-server tests for TELEGRAM_MODE=hui launcher & one-link pairing."""

from __future__ import annotations

import getpass
import http.client
import io
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
import warnings
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
REPO_ROOT = H_APP.parent
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from services import telegram_hui, telegram_pairing
from services.daemons import (
    ALL_DAEMON_MODULES,
    DAEMON_MODULES,
    OPTIONAL_DAEMON_MODULES,
    DaemonError,
    _identity_path,
    _process_start_time,
    enabled_daemon_modules,
    pid_alive,
    stop_disabled_daemons,
)
from services.tenant_config import read_tenant_env, write_tenant_env


def _make_fake_hui_root(base: Path, body: str = "pass\n") -> Path:
    root = base / "h-ui-src"
    pkg = root / "h_ui" / "surfaces" / "telegram_office"
    pkg.mkdir(parents=True)
    (root / "h_ui" / "__init__.py").write_text("", encoding="utf-8")
    (root / "h_ui" / "surfaces" / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "__init__.py").write_text("", encoding="utf-8")
    (pkg / "__main__.py").write_text(body, encoding="utf-8")
    return root


def _spawn_registered_dummy(run_dir: Path, name: str) -> subprocess.Popen:
    run_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    start_time = _process_start_time(proc.pid)
    assert start_time is not None
    pidfile = run_dir / f"{name}.pid"
    pidfile.write_text(f"{proc.pid}\n", encoding="utf-8")
    _identity_path(pidfile).write_text(
        json.dumps(
            {
                "v": 1,
                "pid": proc.pid,
                "name": name,
                "module": ALL_DAEMON_MODULES[name],
                "start_time": start_time,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    return proc


class _FakeTelegramApi:
    """In-process loopback fake Telegram Bot API for pairing tests."""

    def __init__(self, *, token: str, username: str = "mesh_test_bot", mode: str = "one_link", fail_status: int = 0):
        self.token = token
        self.username = username
        self.mode = mode
        self.fail_status = fail_status
        self.nonce: str | None = None
        self.get_me_calls = 0
        self.get_updates_calls: list[dict] = []
        self.ack_offsets: list[int] = []
        self._lock = threading.Lock()
        self._poll_num = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def _respond(self, code: int, body: dict):
                raw = json.dumps(body).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _handle(self):
                length = int(self.headers.get("Content-Length", "0") or "0")
                raw_body = self.rfile.read(length) if length else b""
                params = json.loads(raw_body.decode("utf-8")) if raw_body else {}
                prefix_path = f"/bot{outer.token}/"
                if not self.path.startswith(prefix_path):
                    self._respond(401, {"ok": False, "error_code": 401})
                    return
                if outer.fail_status:
                    self._respond(outer.fail_status, {"ok": False, "error_code": outer.fail_status})
                    return
                method = self.path[len(prefix_path):].split("?", 1)[0]
                if method == "getMe":
                    with outer._lock:
                        outer.get_me_calls += 1
                    self._respond(
                        200,
                        {"ok": True, "result": {"id": 123456, "is_bot": True, "username": outer.username}},
                    )
                    return
                if method == "getUpdates":
                    with outer._lock:
                        outer.get_updates_calls.append(dict(params))
                        outer._poll_num += 1
                        poll_num = outer._poll_num
                        nonce = outer.nonce
                        if params.get("timeout") == 0 and "offset" in params:
                            outer.ack_offsets.append(int(params["offset"]))
                            self._respond(200, {"ok": True, "result": []})
                            return
                    if outer.mode == "one_link":
                        if poll_num == 1:
                            # Noise: group with right nonce, supergroup, private wrong nonce, non-positive id
                            self._respond(
                                200,
                                {
                                    "ok": True,
                                    "result": [
                                        {
                                            "update_id": 100,
                                            "message": {
                                                "chat": {"id": -100999, "type": "group"},
                                                "text": f"/start {nonce}",
                                            },
                                        },
                                        {
                                            "update_id": 101,
                                            "message": {
                                                "chat": {"id": -100888, "type": "supergroup"},
                                                "text": f"/start {nonce}",
                                            },
                                        },
                                        {
                                            "update_id": 102,
                                            "message": {
                                                "chat": {"id": 111, "type": "private"},
                                                "text": "/start wrong-nonce",
                                            },
                                        },
                                        {
                                            "update_id": 103,
                                            "message": {
                                                "chat": {"id": 222, "type": "private"},
                                                "text": "/start café",
                                            },
                                        },
                                        {
                                            "update_id": 104,
                                            "message": {
                                                "chat": {"id": 223, "type": "private"},
                                                "text": "/start \ud800",
                                            },
                                        },
                                        {
                                            "update_id": -5,
                                            "message": {
                                                "chat": {"id": 333, "type": "private"},
                                                "text": f"/start {nonce}",
                                            },
                                        },
                                        {
                                            "update_id": 105,
                                            "message": {
                                                "chat": {"id": 0, "type": "private"},
                                                "text": f"/start {nonce}",
                                            },
                                        },
                                    ],
                                },
                            )
                            return
                        if poll_num == 2:
                            # Match at 106 followed by normal user message at 107 (must ack 107, NOT 108!)
                            self._respond(
                                200,
                                {
                                    "ok": True,
                                    "result": [
                                        {
                                            "update_id": 106,
                                            "message": {
                                                "chat": {"id": 777888, "type": "private"},
                                                "text": f"/start {nonce}",
                                            },
                                        },
                                        {
                                            "update_id": 107,
                                            "message": {
                                                "chat": {"id": 777888, "type": "private"},
                                                "text": "hello after pairing",
                                            },
                                        },
                                    ],
                                },
                            )
                            return
                    self._respond(200, {"ok": True, "result": []})
                    return
                self._respond(404, {"ok": False, "error_code": 404})

            def do_GET(self):
                self._handle()

            def do_POST(self):
                self._handle()

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *_exc):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


class TelegramHuiLauncherTests(unittest.TestCase):
    def test_daemons_hui_mode_enablement_and_switching(self):
        self.assertEqual(OPTIONAL_DAEMON_MODULES["telegram_hui"], "services.telegram_hui")
        base = {"TELEGRAM_BOT_TOKEN": "123456:TEST_TOKEN_VAL", "TELEGRAM_CHAT_ID": "777888"}

        for raw_mode in ("hui", "  HUI  "):
            modules = enabled_daemon_modules({**base, "TELEGRAM_MODE": raw_mode})
            self.assertEqual(set(modules), set(DAEMON_MODULES) | {"api", "telegram_hui"})
            self.assertNotIn("telegram_bot", modules)
            self.assertNotIn("telegram_headless", modules)
            self.assertNotIn("session", modules)

        # Classic, headless, off remain intact; unknown still fails closed
        classic = enabled_daemon_modules({**base, "TELEGRAM_MODE": "classic"})
        self.assertEqual(set(classic), set(DAEMON_MODULES) | {"api", "telegram_bot", "session"})
        headless = enabled_daemon_modules({**base, "TELEGRAM_MODE": "headless"})
        self.assertEqual(set(headless), set(DAEMON_MODULES) | {"api", "telegram_headless"})
        off = enabled_daemon_modules({**base, "TELEGRAM_MODE": "off"})
        self.assertEqual(set(off), set(DAEMON_MODULES))
        with self.assertRaisesRegex(DaemonError, "invalid TELEGRAM_MODE"):
            enabled_daemon_modules({**base, "TELEGRAM_MODE": "bogus"})

        # Mode switch via stop_disabled_daemons cleanly stops opposing telegram_* daemons
        with tempfile.TemporaryDirectory() as td:
            run_dir = Path(td) / "run"
            hui_proc = _spawn_registered_dummy(run_dir, "telegram_hui")
            try:
                stop_disabled_daemons(run_dir, classic, log=lambda _m: None)
                hui_proc.wait(timeout=5)
                self.assertFalse(pid_alive(hui_proc.pid))
                self.assertFalse((run_dir / "telegram_hui.pid").exists())
            finally:
                if hui_proc.poll() is None:
                    hui_proc.kill()
                    hui_proc.wait(timeout=5)

            bot_proc = _spawn_registered_dummy(run_dir, "telegram_bot")
            hl_proc = _spawn_registered_dummy(run_dir, "telegram_headless")
            try:
                stop_disabled_daemons(run_dir, enabled_daemon_modules({**base, "TELEGRAM_MODE": "hui"}), log=lambda _m: None)
                bot_proc.wait(timeout=5)
                hl_proc.wait(timeout=5)
                self.assertFalse(pid_alive(bot_proc.pid))
                self.assertFalse(pid_alive(hl_proc.pid))
                self.assertFalse((run_dir / "telegram_bot.pid").exists())
                self.assertFalse((run_dir / "telegram_headless.pid").exists())
            finally:
                for proc in (bot_proc, hl_proc):
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=5)

    def test_build_hui_env_allowlisting_tls_and_alert_push(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            state_root = base / "state"
            ca_path = base / "mesh-ca.pem"
            ca_path.write_text("-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n", encoding="utf-8")
            voice_helper = base / "voice_helper.py"
            voice_helper.write_text("print('voice')\n", encoding="utf-8")
            os.chmod(voice_helper, 0o644)
            voice_dir = base / "voice-dir"
            voice_dir.mkdir(mode=0o755)

            source = {
                "PATH": "/usr/bin:/bin",
                "HOME": td,
                "LANG": "C.UTF-8",
                "H_MESH_STATE_DIR": str(state_root),
                "API_URL": "https://mesh.example.com:8443",
                "API_CA_CERT": str(ca_path),
                "API_TOKEN": "tok-api-secret-999",
                "TELEGRAM_BOT_TOKEN": "123456:BOT_SECRET_XYZ",
                "TELEGRAM_CHAT_ID": "1001",
                "TELEGRAM_ALERT_CHAT_IDS": "9999",  # Must NEVER be forwarded
                "TELEGRAM_API_BASE": "http://127.0.0.1:9999/",
                # Sensitive host vars that MUST NOT leak into child env
                "REDIS_URL": "redis://:redispass@127.0.0.1:6379/0",
                "CLAUDE_OAUTH_TOKEN_DEFAULT": "sk-ant-secret",
                "PROVIDER_LOCAL_TOKEN": "prov-secret",
                "OPENAI_API_KEY": "sk-openai-secret",
                "PYTHONPATH": "/evil/path",
                "POD": "acme",
                "TENANT": "hq",
                "UNRELATED_SECRET": "must-not-leak",
            }
            child = telegram_hui.build_hui_env(source, pod="acme", tenant="hq")
            self.assertEqual(
                child,
                {
                    "PATH": "/usr/bin:/bin",
                    "HOME": td,
                    "LANG": "C.UTF-8",
                    "XDG_STATE_HOME": str(state_root / "hq" / "h-ui-state"),
                    "BACKEND_URL": "https://mesh.example.com:8443",
                    "BACKEND_TOKEN": "tok-api-secret-999",
                    "BACKEND_KIND": "mesh",
                    "BACKEND_CA_FILE": str(ca_path),
                    "TELEGRAM_BOT_TOKEN": "123456:BOT_SECRET_XYZ",
                    "TELEGRAM_ALLOWED_CHAT_IDS": "1001",
                    "H_UI_OFFICE_ALERT_PUSH": "1",
                    "TELEGRAM_API_BASE": "http://127.0.0.1:9999",
                    "H_UI_SCOPE": "acme/hq",
                },
            )
            for forbidden in (
                "REDIS_URL",
                "CLAUDE_OAUTH_TOKEN_DEFAULT",
                "PROVIDER_LOCAL_TOKEN",
                "OPENAI_API_KEY",
                "PYTHONPATH",
                "POD",
                "TENANT",
                "UNRELATED_SECRET",
                "TELEGRAM_ALERT_CHAT_IDS",
                "TELEGRAM_VOICE_HELPER",
                "TELEGRAM_VOICE_DIR",
                "H_UI_OFFICE_PARTICIPANT",
            ):
                self.assertNotIn(forbidden, child)

            # TELEGRAM_ALLOWED_CHAT_IDS overrides TELEGRAM_CHAT_ID when set to one valid positive ID
            override_chat = telegram_hui.build_hui_env(
                {**source, "TELEGRAM_ALLOWED_CHAT_IDS": "2002"}, pod="acme", tenant="hq"
            )
            self.assertEqual(override_chat["TELEGRAM_ALLOWED_CHAT_IDS"], "2002")
            # Empty TELEGRAM_ALLOWED_CHAT_IDS falls back to TELEGRAM_CHAT_ID
            fallback_chat = telegram_hui.build_hui_env(
                {**source, "TELEGRAM_ALLOWED_CHAT_IDS": ""}, pod="acme", tenant="hq"
            )
            self.assertEqual(fallback_chat["TELEGRAM_ALLOWED_CHAT_IDS"], "1001")

            # HTTPS without API_CA_CERT uses system CA trust store (omits BACKEND_CA_FILE)
            no_ca_source = {k: v for k, v in source.items() if k != "API_CA_CERT"}
            no_ca_child = telegram_hui.build_hui_env(no_ca_source, pod="acme", tenant="hq")
            self.assertEqual(no_ca_child["BACKEND_URL"], "https://mesh.example.com:8443")
            self.assertNotIn("BACKEND_CA_FILE", no_ca_child)

            # Invalid API_CA_CERT paths (relative, missing, directory, symlink, unreadable) fail closed
            sym_ca = base / "sym-ca.pem"
            sym_ca.symlink_to(ca_path)
            for bad_ca in ("relative/ca.pem", str(base / "missing.pem"), td, str(sym_ca)):
                with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject CA {bad_ca!r}"):
                    telegram_hui.build_hui_env({**source, "API_CA_CERT": bad_ca}, pod="acme", tenant="hq")
            with patch.object(telegram_hui.os, "open", side_effect=PermissionError("EACCES")):
                with self.assertRaises(telegram_hui.HuiLaunchConfigError):
                    telegram_hui.build_hui_env(source, pod="acme", tenant="hq")

            # NO_ALERT_PUSH uses ONE shared ASCII-space normalizer in launcher and setup:
            # "1" / " 1 " -> H_UI_OFFICE_ALERT_PUSH="0"; "0" / " 0 " / invalid -> "1"
            for push_off_val in ("1", " 1 ", " 1", "1 "):
                no_alerts = telegram_hui.build_hui_env(
                    {**source, "NO_ALERT_PUSH": push_off_val}, pod="acme", tenant="hq"
                )
                self.assertEqual(no_alerts["H_UI_OFFICE_ALERT_PUSH"], "0")
                self.assertNotIn("TELEGRAM_ALERT_CHAT_IDS", no_alerts)
            for push_on_val in ("", "0", " 0 ", "false", "1\n", "\t1"):
                on_alerts = telegram_hui.build_hui_env(
                    {**source, "NO_ALERT_PUSH": push_on_val}, pod="acme", tenant="hq"
                )
                self.assertEqual(on_alerts["H_UI_OFFICE_ALERT_PUSH"], "1")
                self.assertNotIn("TELEGRAM_ALERT_CHAT_IDS", on_alerts)

            # Loopback http:// (127.0.0.1, ::1, localhost only; ports 1-65535) works WITHOUT BACKEND_CA_FILE;
            # non-loopback, other 127/8 hosts (e.g. 127.0.0.2), and port 0 fail closed
            for loopback_url in (
                "http://127.0.0.1:8080",
                "http://[::1]:8080",
                "http://localhost:8080",
                "http://127.0.0.1:1",
                "http://127.0.0.1:65535",
            ):
                env_lb = telegram_hui.build_hui_env({**source, "API_URL": loopback_url}, pod="acme", tenant="hq")
                self.assertEqual(env_lb["BACKEND_URL"], loopback_url)
                self.assertNotIn("BACKEND_CA_FILE", env_lb)

            for bad_backend in (
                "http://10.0.0.5:8080",
                "http://127.0.0.2:8080",
                "http://127.0.0.1:0",
                "http://localhost:0",
                "http://[::1]:0",
                "https://mesh.example.com:0",
                "http://127.0.0.1:8080?a=1",
                "http://127.0.0.1:8080#frag",
                "http://127.0.0.1:8080?",
                "http://127.0.0.1:8080#",
                "https://mesh.example.com:8443?q=1",
                "https://mesh.example.com:8443#sec",
            ):
                with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject BACKEND_URL {bad_backend!r}"):
                    telegram_hui.build_hui_env({**source, "API_URL": bad_backend}, pod="acme", tenant="hq")

            # BACKEND_TOKEN (API_TOKEN / H_MESH_API_TOKEN): ASCII, no whitespace or control chars
            for bad_api_tok in ("   ", " tok", "tok ", "tok space", "tok\ttab", "tok\n", "tok\x7f", "tok-café", "tok\ud800"):
                with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject API_TOKEN {bad_api_tok!r}"):
                    telegram_hui.build_hui_env(
                        {**source, "API_TOKEN": bad_api_tok, "H_MESH_API_TOKEN": "fallback-ok"},
                        pod="acme",
                        tenant="hq",
                    )
                with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject H_MESH_API_TOKEN {bad_api_tok!r}"):
                    telegram_hui.build_hui_env(
                        {**source, "API_TOKEN": "", "H_MESH_API_TOKEN": bad_api_tok},
                        pod="acme",
                        tenant="hq",
                    )

            # Voice: valid non-executable 0644 .py helper + readable/searchable dir passes through;
            # empty pair omitted; half-configured or invalid fails closed
            voice_ok = telegram_hui.build_hui_env(
                {**source, "TELEGRAM_VOICE_HELPER": str(voice_helper), "TELEGRAM_VOICE_DIR": str(voice_dir)},
                pod="acme",
                tenant="hq",
            )
            self.assertEqual(voice_ok["TELEGRAM_VOICE_HELPER"], str(voice_helper))
            self.assertEqual(voice_ok["TELEGRAM_VOICE_DIR"], str(voice_dir))

            voice_empty = telegram_hui.build_hui_env(
                {**source, "TELEGRAM_VOICE_HELPER": "", "TELEGRAM_VOICE_DIR": ""},
                pod="acme",
                tenant="hq",
            )
            self.assertNotIn("TELEGRAM_VOICE_HELPER", voice_empty)
            self.assertNotIn("TELEGRAM_VOICE_DIR", voice_empty)

            # Exactly one set fails closed
            for half_env in (
                {"TELEGRAM_VOICE_HELPER": str(voice_helper)},
                {"TELEGRAM_VOICE_HELPER": str(voice_helper), "TELEGRAM_VOICE_DIR": ""},
                {"TELEGRAM_VOICE_DIR": str(voice_dir)},
                {"TELEGRAM_VOICE_HELPER": "", "TELEGRAM_VOICE_DIR": str(voice_dir)},
            ):
                with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject half voice {half_env!r}"):
                    telegram_hui.build_hui_env({**source, **half_env}, pod="acme", tenant="hq")

            unreadable_helper = base / "unreadable_helper.py"
            unreadable_helper.write_text("print('nope')\n", encoding="utf-8")
            os.chmod(unreadable_helper, 0o000)
            unreadable_dir = base / "unreadable-dir"
            unreadable_dir.mkdir()
            os.chmod(unreadable_dir, 0o111)
            unsearchable_dir = base / "unsearchable-dir"
            unsearchable_dir.mkdir()
            os.chmod(unsearchable_dir, 0o444)
            sym_helper = base / "sym-helper.py"
            sym_helper.symlink_to(voice_helper)
            sym_parent = base / "sym-parent"
            sym_parent.symlink_to(base)
            helper_fifo = base / "voice-fifo"
            os.mkfifo(helper_fifo)
            sym_voice_dir = base / "sym-voice-dir"
            sym_voice_dir.symlink_to(voice_dir)

            try:
                for bad_helper in (
                    "relative/voice_helper.py",
                    str(base / ".." / base.name / "voice_helper.py"),
                    str(base / "missing_helper.py"),
                    str(voice_dir),  # directory, not regular file
                    f"{voice_helper}/",  # trailing slash on regular file
                    str(unreadable_helper),  # 0o000 unreadable
                    str(sym_helper),  # symlink leaf
                    str(sym_parent / "voice_helper.py"),  # symlink parent
                    str(helper_fifo),  # FIFO, not regular file
                    f"{voice_helper}\n",
                    f"{voice_helper}\x85",
                    f"{voice_helper}\u200b",  # non-printable Unicode
                    f"{voice_helper}\u2028",  # non-printable line separator
                    f"{voice_helper}\ud800",
                ):
                    with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject helper {bad_helper!r}"):
                        telegram_hui.build_hui_env(
                            {**source, "TELEGRAM_VOICE_HELPER": bad_helper, "TELEGRAM_VOICE_DIR": str(voice_dir)},
                            pod="acme",
                            tenant="hq",
                        )

                for bad_dir in (
                    "relative/voice-dir",
                    str(base / ".." / base.name / "voice-dir"),
                    str(base / "missing-dir"),
                    str(voice_helper),  # regular file, not directory
                    str(unreadable_dir),  # 0o111 not readable
                    str(unsearchable_dir),  # 0o444 not searchable
                    str(sym_voice_dir),  # symlink leaf
                    str(sym_parent / "voice-dir"),  # symlink parent
                    str(helper_fifo),  # FIFO, not directory
                    f"{voice_dir}\n",
                    f"{voice_dir}\x85",
                    f"{voice_dir}\u200b",
                    f"{voice_dir}\u2028",
                    f"{voice_dir}\ud800",
                ):
                    with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject voice dir {bad_dir!r}"):
                        telegram_hui.build_hui_env(
                            {**source, "TELEGRAM_VOICE_HELPER": str(voice_helper), "TELEGRAM_VOICE_DIR": bad_dir},
                            pod="acme",
                            tenant="hq",
                        )
            finally:
                os.chmod(unreadable_helper, 0o644)
                os.chmod(unreadable_dir, 0o755)
                os.chmod(unsearchable_dir, 0o755)

            # Deterministic TOCTOU replacement checks in main() right before os.execve:
            # 1) helper leaf only, 2) dir leaf only, 3) helper ancestor only (same helper_id, dir outside),
            # 4) dir ancestor only (same dir_id moved into new parent, helper outside),
            # 5) late replacement injected at _redirect_stdin_to_devnull (proving check runs AFTER redirect).
            for swap_kind in ("helper", "dir", "helper_ancestor", "dir_ancestor", "late_after_stdin"):
                toctou_root = base / f"toctou-{swap_kind}"
                helper_box = toctou_root / "helper-parent"
                dir_box = toctou_root / "dir-parent"
                helper_box.mkdir(parents=True)
                dir_box.mkdir(parents=True)
                t_helper = helper_box / "helper.py"
                t_helper.write_text("print('v1')\n", encoding="utf-8")
                os.chmod(t_helper, 0o644)
                t_dir = dir_box / "voice"
                t_dir.mkdir(mode=0o755)
                t_state = toctou_root / "state"
                orig_helper_id = (os.lstat(t_helper).st_dev, os.lstat(t_helper).st_ino)
                orig_dir_id = (os.lstat(t_dir).st_dev, os.lstat(t_dir).st_ino)

                def _perform_swap(
                    kind: str = swap_kind,
                    hbox: Path = helper_box,
                    dbox: Path = dir_box,
                    hp: Path = t_helper,
                    dp: Path = t_dir,
                    root: Path = toctou_root,
                ) -> None:
                    if kind in ("helper", "late_after_stdin"):
                        replacement = hbox / "helper.py.new"
                        replacement.write_text("print('evil')\n", encoding="utf-8")
                        os.chmod(replacement, 0o644)
                        os.replace(replacement, hp)
                    elif kind == "dir":
                        aside = dbox / "voice.old"
                        dp.rename(aside)
                        dp.mkdir(mode=0o755)
                    elif kind == "helper_ancestor":
                        # Replace ONLY helper's parent dir; preserve BOTH helper_id (via hard link)
                        # and dir_box/dir_id (untouched outside helper_box).
                        aside = root / "helper-parent.old"
                        hbox.rename(aside)
                        hbox.mkdir(mode=0o755)
                        os.link(aside / "helper.py", hp)
                        self.assertEqual((os.lstat(hp).st_dev, os.lstat(hp).st_ino), orig_helper_id)
                        self.assertEqual((os.lstat(dp).st_dev, os.lstat(dp).st_ino), orig_dir_id)
                    elif kind == "dir_ancestor":
                        # Replace ONLY voice_dir's parent dir; preserve BOTH dir_id (moving original
                        # dir into the replaced parent) and helper_box/helper_id (untouched outside dir_box).
                        aside = root / "dir-parent.old"
                        dbox.rename(aside)
                        dbox.mkdir(mode=0o755)
                        (aside / "voice").rename(dp)
                        self.assertEqual((os.lstat(dp).st_dev, os.lstat(dp).st_ino), orig_dir_id)
                        self.assertEqual((os.lstat(hp).st_dev, os.lstat(hp).st_ino), orig_helper_id)

                def _swap_at_state_home(_path: Path, kind: str = swap_kind, fn=_perform_swap) -> None:
                    if kind != "late_after_stdin":
                        fn()

                def _swap_at_stdin_redirect(kind: str = swap_kind, fn=_perform_swap) -> None:
                    if kind == "late_after_stdin":
                        fn()

                err_toctou = io.StringIO()
                execve_called = False

                def _fail_if_execve(*_a, **_k):
                    nonlocal execve_called
                    execve_called = True

                toctou_env = {
                    "POD": "acme",
                    "TENANT": "hq",
                    "HOME": str(toctou_root),
                    "H_MESH_STATE_DIR": str(t_state),
                    "API_URL": "http://127.0.0.1:8080",
                    "API_TOKEN": "tok-toctou-123",
                    "TELEGRAM_BOT_TOKEN": "123456:TOCTOU_BOT_SECRET",
                    "TELEGRAM_CHAT_ID": "1001",
                    "TELEGRAM_VOICE_HELPER": str(t_helper),
                    "TELEGRAM_VOICE_DIR": str(t_dir),
                    "H_UI_BACKEND_WAIT_SECONDS": "0",
                }
                fds_before = set(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").is_dir() else None
                with (
                    patch.dict(os.environ, toctou_env, clear=True),
                    patch.object(telegram_hui, "configure_logging"),
                    patch.object(telegram_hui, "_ensure_state_home", side_effect=_swap_at_state_home),
                    patch.object(telegram_hui, "_redirect_stdin_to_devnull", side_effect=_swap_at_stdin_redirect),
                    patch.object(telegram_hui.os, "execve", side_effect=_fail_if_execve),
                    redirect_stderr(err_toctou),
                ):
                    with self.assertRaises(SystemExit) as sysex:
                        telegram_hui.main()
                self.assertEqual(sysex.exception.code, 2, f"TOCTOU swap {swap_kind} must exit 2")
                self.assertFalse(execve_called, f"TOCTOU swap {swap_kind} must never reach execve")
                self.assertIn("changed before launch", err_toctou.getvalue())
                if fds_before is not None:
                    self.assertEqual(set(os.listdir("/proc/self/fd")), fds_before, f"FD leak on {swap_kind}")

            # Unlink + recreate while O_CLOEXEC pins are held: inode cannot be reused, st_nlink drops to 0,
            # verify_voice_identities refuses, and close() releases every held descriptor cleanly.
            pin_root = base / "pin-unlink"
            pin_root.mkdir()
            pin_helper = pin_root / "helper.py"
            pin_helper.write_text("print('pinned')\n", encoding="utf-8")
            os.chmod(pin_helper, 0o644)
            pin_dir = pin_root / "voice"
            pin_dir.mkdir(mode=0o755)
            fds_before_pin = set(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").is_dir() else None
            ident = telegram_hui.inspect_voice_env(
                {"TELEGRAM_VOICE_HELPER": str(pin_helper), "TELEGRAM_VOICE_DIR": str(pin_dir)}
            )
            self.assertIsNotNone(ident)
            assert ident is not None
            saved_fds = ident.held_fds
            self.assertGreaterEqual(len(saved_fds), 4)
            for fd in saved_fds:
                self.assertFalse(os.get_inheritable(fd), "voice pin FD must be O_CLOEXEC (non-inheritable)")
            try:
                os.unlink(pin_helper)
                pin_helper.write_text("print('pinned')\n", encoding="utf-8")
                os.chmod(pin_helper, 0o644)
                recreated_id = (os.lstat(pin_helper).st_dev, os.lstat(pin_helper).st_ino)
                self.assertNotEqual(recreated_id, ident.helper_id, "held pin must prevent inode reuse")
                self.assertTrue(
                    any(os.fstat(fd).st_nlink == 0 for fd in saved_fds),
                    "unlinked target pin must report st_nlink == 0",
                )
                with self.assertRaisesRegex(telegram_hui.HuiLaunchConfigError, "changed before launch"):
                    telegram_hui.verify_voice_identities(ident)
            finally:
                ident.close()
            self.assertEqual(ident.held_fds, ())
            for fd in saved_fds:
                with self.assertRaises(OSError):
                    os.fstat(fd)
            if fds_before_pin is not None:
                self.assertEqual(set(os.listdir("/proc/self/fd")), fds_before_pin)
                # Error path when helper pins succeed and dir validation fails must also leak zero FDs
                # while the live traceback (and its frame locals) is still active.
                try:
                    telegram_hui.inspect_voice_env(
                        {"TELEGRAM_VOICE_HELPER": str(pin_helper), "TELEGRAM_VOICE_DIR": str(pin_root / "missing")}
                    )
                except telegram_hui.HuiLaunchConfigError as exc:
                    self.assertIsNotNone(exc.__traceback__)
                    self.assertEqual(set(os.listdir("/proc/self/fd")), fds_before_pin)
                else:
                    self.fail("expected HuiLaunchConfigError on missing TELEGRAM_VOICE_DIR")

                # Unexpandable H_MESH_STATE_DIR (~nonexistent-user/path) fails closed with static
                # HuiLaunchConfigError BEFORE acquiring pins, leaking zero FDs while the live
                # traceback is still active.
                with patch.object(
                    telegram_hui, "inspect_voice_env", wraps=telegram_hui.inspect_voice_env
                ) as spy_voice:
                    try:
                        telegram_hui._build_hui_env_with_identities(
                            {
                                **source,
                                "H_MESH_STATE_DIR": "~nonexistent-hmesh-user-xyz/state",
                                "TELEGRAM_VOICE_HELPER": str(pin_helper),
                                "TELEGRAM_VOICE_DIR": str(pin_dir),
                            },
                            pod="acme",
                            tenant="hq",
                        )
                    except telegram_hui.HuiLaunchConfigError as exc:
                        self.assertIn("H_MESH_STATE_DIR could not be resolved", str(exc))
                        self.assertIsNotNone(exc.__traceback__)
                        spy_voice.assert_not_called()
                        self.assertEqual(set(os.listdir("/proc/self/fd")), fds_before_pin)
                    else:
                        self.fail("expected HuiLaunchConfigError on unexpandable H_MESH_STATE_DIR")

            # H_UI_OFFICE_PARTICIPANT: omitted when unset/empty; accepts api or valid non-reserved segment;
            # refuses reserved/fixed participants other than api and invalid segment names
            empty_part = telegram_hui.build_hui_env(
                {**source, "H_UI_OFFICE_PARTICIPANT": ""}, pod="acme", tenant="hq"
            )
            self.assertNotIn("H_UI_OFFICE_PARTICIPANT", empty_part)

            for ok_part in ("api", "telegram", "hui-bot-1"):
                part_env = telegram_hui.build_hui_env(
                    {**source, "H_UI_OFFICE_PARTICIPANT": ok_part}, pod="acme", tenant="hq"
                )
                self.assertEqual(part_env["H_UI_OFFICE_PARTICIPANT"], ok_part)

            for bad_part in (
                "host",
                "relay",
                "switch",
                "watchdog",
                "office",
                "pod",
                "tenant",
                "agent",
                "all",
                "123",
                "API",
                " api ",
                "-bad",
                "bad_name",
                "bad name",
                "api\n",
                "a" * 64,
                "bad\x85name",
                "bad\ud800",
            ):
                with self.assertRaises(
                    telegram_hui.HuiLaunchConfigError, msg=f"should reject participant {bad_part!r}"
                ):
                    telegram_hui.build_hui_env(
                        {**source, "H_UI_OFFICE_PARTICIPANT": bad_part}, pod="acme", tenant="hq"
                    )

    def test_positive_chat_id_validation_and_secret_free_refusals(self):
        base = {
            "API_URL": "http://127.0.0.1:8080",
            "API_TOKEN": "SUPER_SECRET_API_TOKEN",
            "TELEGRAM_BOT_TOKEN": "123456:SUPER_SECRET_BOT_TOKEN",
        }
        for bad_chat in (
            "",
            "   ",
            "0",
            "-55",
            "-1001234567890",
            "0123",
            "123,456",
            "123, 456",
            "123,123",
            " 123",
            "123 ",
            " 123 ",
            "123,-456",
            "123,,456",
            "123\n456",
            "123\n",
            "\r123\n",
            "123,\t456",
            "\t123",
            "9" * 21,
            "notanumber",
        ):
            with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject {bad_chat!r}"):
                telegram_hui.build_hui_env({**base, "TELEGRAM_CHAT_ID": bad_chat}, pod="acme", tenant="hq")
            with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject allowed {bad_chat!r}"):
                telegram_hui.build_hui_env({**base, "TELEGRAM_ALLOWED_CHAT_IDS": bad_chat}, pod="acme", tenant="hq")

        # Bot token secret length boundaries: [A-Za-z0-9_-]{8,128}
        for ok_tok in ("123456:12345678", "123456:" + ("a" * 128), "9:Ab_0-Z98"):
            child_tok = telegram_hui.build_hui_env(
                {**base, "TELEGRAM_BOT_TOKEN": ok_tok, "TELEGRAM_CHAT_ID": "123"},
                pod="acme",
                tenant="hq",
            )
            self.assertEqual(child_tok["TELEGRAM_BOT_TOKEN"], ok_tok)
        for bad_tok in (
            "123456:1234567",
            "123456:abcd",
            "123456:" + ("a" * 129),
            "0:12345678",
            "123456:bad$token!",
            "123456:12345678\n",
        ):
            with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject token {bad_tok!r}"):
                telegram_hui.build_hui_env(
                    {**base, "TELEGRAM_BOT_TOKEN": bad_tok, "TELEGRAM_CHAT_ID": "123"},
                    pod="acme",
                    tenant="hq",
                )

        # Non-loopback, https://, & malformed bracketed URLs rejected cleanly (no raw ValueError/traceback)
        for bad_base in (
            "https://127.0.0.1:9000",
            "https://localhost:9000",
            "https://[::1]:9000",
            "https://api.telegram.org",
            "https://evil.example.com",
            "http://10.0.0.1:8080",
            "http://127.0.0.2:9000",
            "http://127.0.0.1:0",
            "http://localhost:0",
            "http://[::1]:0",
            "http://127.0.0.1:65536",
            "https://api.telegram.org.evil.com",
            "http://user:pass@127.0.0.1:8080",
            "file:///etc/passwd",
            "http://[bad/",
            "http://[::1]extra:8080",
            "http://localhost/café",
        ):
            with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject {bad_base!r}"):
                telegram_hui.build_hui_env(
                    {**base, "TELEGRAM_CHAT_ID": "123", "TELEGRAM_API_BASE": bad_base},
                    pod="acme",
                    tenant="hq",
                )

        for bad_api_url in ("http://[bad/", "http://[::1]extra:8080", "http://127.0.0.1:8080\n"):
            with self.assertRaises(telegram_hui.HuiLaunchConfigError, msg=f"should reject API_URL {bad_api_url!r}"):
                telegram_hui.build_hui_env(
                    {**base, "API_URL": bad_api_url, "TELEGRAM_CHAT_ID": "123"},
                    pod="acme",
                    tenant="hq",
                )

        for ok_base in ("http://127.0.0.1:9000", "http://[::1]:9000", "http://localhost:9000"):
            child = telegram_hui.build_hui_env(
                {**base, "TELEGRAM_CHAT_ID": "123", "TELEGRAM_API_BASE": ok_base},
                pod="acme",
                tenant="hq",
            )
            self.assertEqual(child["TELEGRAM_API_BASE"], ok_base)

        # Subprocess exit code 2 and zero secrets leaked on stdout/stderr across contract failures
        for extra_env in (
            {"TELEGRAM_CHAT_ID": "-100123456"},
            {"TELEGRAM_ALLOWED_CHAT_IDS": "1001,2002"},
            {"TELEGRAM_CHAT_ID": "123", "TELEGRAM_API_BASE": "https://127.0.0.1:9000"},
            {"TELEGRAM_CHAT_ID": "123", "TELEGRAM_VOICE_HELPER": "/bin/sh"},
            {"TELEGRAM_CHAT_ID": "123", "H_UI_OFFICE_PARTICIPANT": "host"},
            {"TELEGRAM_CHAT_ID": "123", "TELEGRAM_BOT_TOKEN": "123456:1234567"},
            {"TELEGRAM_CHAT_ID": "123", "API_TOKEN": "BAD SPACE SECRET"},
            {"TELEGRAM_CHAT_ID": "123", "H_MESH_STATE_DIR": "~nonexistent-hmesh-user-xyz/state"},
        ):
            res = subprocess.run(
                [sys.executable, "-m", "services.telegram_hui"],
                env={
                    "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                    "PYTHONPATH": str(H_APP),
                    "POD": "acme",
                    "TENANT": "hq",
                    **base,
                    **extra_env,
                },
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(res.returncode, 2, f"expected exit 2 for {extra_env!r}, stderr={res.stderr!r}")
            combined = res.stdout + "\n" + res.stderr
            self.assertNotIn("Traceback", combined)
            self.assertNotIn("SUPER_SECRET_BOT_TOKEN", combined)
            self.assertNotIn("SUPER_SECRET_API_TOKEN", combined)
            if "TELEGRAM_BOT_TOKEN" in extra_env:
                self.assertNotIn(extra_env["TELEGRAM_BOT_TOKEN"], combined)
            if "API_TOKEN" in extra_env:
                self.assertNotIn(extra_env["API_TOKEN"], combined)

    def test_h_ui_path_validation_and_symlink_refusal(self):
        # Unset -> -I -u -m h_ui.surfaces.telegram_office
        self.assertEqual(
            telegram_hui.build_hui_argv({}, python_executable="/opt/py"),
            ["/opt/py", "-I", "-u", "-m", "h_ui.surfaces.telegram_office"],
        )

        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            valid = _make_fake_hui_root(base)
            argv = telegram_hui.build_hui_argv({"H_UI_PATH": str(valid)}, python_executable="/opt/py")
            self.assertEqual(argv[:4], ["/opt/py", "-I", "-u", "-c"])
            self.assertEqual(argv[5:], [str(valid), "h_ui.surfaces.telegram_office"])

            # Invalid: relative, .., missing, missing __main__.py, symlinks
            for bad in ("relative/h-ui", str(valid / ".." / valid.name), str(base / "missing")):
                with self.assertRaises(telegram_hui.HuiLaunchConfigError):
                    telegram_hui.validate_h_ui_path(bad)

            empty_dir = base / "empty"
            empty_dir.mkdir()
            with self.assertRaises(telegram_hui.HuiLaunchConfigError):
                telegram_hui.validate_h_ui_path(str(empty_dir))

            sym_root = base / "sym-root"
            sym_root.symlink_to(valid)
            with self.assertRaises(telegram_hui.HuiLaunchConfigError):
                telegram_hui.validate_h_ui_path(str(sym_root))

            sym_main_root = _make_fake_hui_root(base / "sym-main-case")
            main_py = sym_main_root / "h_ui" / "surfaces" / "telegram_office" / "__main__.py"
            real_target = base / "real_main.py"
            real_target.write_text("pass\n", encoding="utf-8")
            main_py.unlink()
            main_py.symlink_to(real_target)
            with self.assertRaises(telegram_hui.HuiLaunchConfigError):
                telegram_hui.validate_h_ui_path(str(sym_main_root))

    def test_execve_live_subprocess_preserves_pid_isolates_env_and_redirects_stdin(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            report_path = base / "exec-report.json"
            state_dir = base / "state"
            voice_helper = base / "voice_helper.py"
            voice_helper.write_text("print('voice')\n", encoding="utf-8")
            os.chmod(voice_helper, 0o644)
            voice_dir = base / "voice-dir"
            voice_dir.mkdir(mode=0o755)
            fake_hui = _make_fake_hui_root(
                base,
                body=(
                    "import json, os, sys\n"
                    "from pathlib import Path\n"
                    "devnull_st = os.stat(os.devnull)\n"
                    "stdin_st = os.fstat(0)\n"
                    "report = {\n"
                    "    'pid': os.getpid(),\n"
                    "    'isolated': sys.flags.isolated,\n"
                    "    'argv': list(sys.argv),\n"
                    "    'stdin_is_devnull': (stdin_st.st_dev == devnull_st.st_dev and stdin_st.st_ino == devnull_st.st_ino),\n"
                    "    'stdin_data': sys.stdin.read(),\n"
                    "    'open_fds': sorted(int(x) for x in os.listdir('/proc/self/fd')) if Path('/proc/self/fd').is_dir() else [],\n"
                    "    'env': dict(os.environ),\n"
                    "}\n"
                    f"Path({str(report_path)!r}).write_text(json.dumps(report), encoding='utf-8')\n"
                ),
            )
            proc = subprocess.Popen(
                [sys.executable, "-u", "-m", "services.telegram_hui"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env={
                    "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                    "HOME": str(base),
                    "LANG": "C.UTF-8",
                    "PYTHONPATH": str(H_APP),
                    "H_MESH_STATE_DIR": str(state_dir),
                    "H_UI_PATH": str(fake_hui),
                    "POD": "acme",
                    "TENANT": "office",
                    "API_URL": "http://127.0.0.1:8080",
                    "API_TOKEN": "tok-exec-123",
                    "H_UI_BACKEND_WAIT_SECONDS": "0",
                    "TELEGRAM_BOT_TOKEN": "123456:EXEC_BOT_TOKEN",
                    "TELEGRAM_CHAT_ID": "424242",
                    "TELEGRAM_ALERT_CHAT_IDS": "424242",
                    "TELEGRAM_VOICE_HELPER": str(voice_helper),
                    "TELEGRAM_VOICE_DIR": str(voice_dir),
                    "H_UI_OFFICE_PARTICIPANT": "telegram",
                    "REDIS_URL": "redis://:secret@127.0.0.1:6379/0",
                    "CLAUDE_OAUTH_TOKEN_DEFAULT": "sk-secret-must-not-leak",
                    "PROVIDER_LOCAL_TOKEN": "prov-secret-must-not-leak",
                },
            )
            expected_pid = proc.pid
            _out, err = proc.communicate("must-never-reach-child-stdin\n", timeout=10)
            self.assertEqual(proc.returncode, 0, f"stderr: {err}")

            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertEqual(report["pid"], expected_pid)
            self.assertEqual(report["isolated"], 1)
            self.assertEqual(
                report["argv"],
                [str(fake_hui / "h_ui" / "surfaces" / "telegram_office" / "__main__.py")],
            )
            self.assertTrue(report["stdin_is_devnull"])
            self.assertEqual(report["stdin_data"], "")
            if report["open_fds"]:
                # Only stdio (0,1,2) plus the temporary /proc/self/fd dirfd; zero leaked O_CLOEXEC voice pins
                self.assertLessEqual(len(report["open_fds"]), 4, f"leaked FDs across execve: {report['open_fds']}")
            child_env = report["env"]
            self.assertEqual(child_env["BACKEND_KIND"], "mesh")
            self.assertEqual(child_env["H_UI_SCOPE"], "acme/office")
            self.assertEqual(child_env["TELEGRAM_ALLOWED_CHAT_IDS"], "424242")
            self.assertEqual(child_env["H_UI_OFFICE_ALERT_PUSH"], "1")
            self.assertEqual(child_env["TELEGRAM_VOICE_HELPER"], str(voice_helper))
            self.assertEqual(child_env["TELEGRAM_VOICE_DIR"], str(voice_dir))
            self.assertEqual(child_env["H_UI_OFFICE_PARTICIPANT"], "telegram")
            self.assertNotIn("TELEGRAM_ALERT_CHAT_IDS", child_env)
            self.assertNotIn("REDIS_URL", child_env)
            self.assertNotIn("CLAUDE_OAUTH_TOKEN_DEFAULT", child_env)
            self.assertNotIn("PROVIDER_LOCAL_TOKEN", child_env)
            self.assertNotIn("PYTHONPATH", child_env)
            xdg_state = state_dir / "office" / "h-ui-state"
            self.assertTrue(xdg_state.is_dir())
            self.assertEqual(stat.S_IMODE(xdg_state.stat().st_mode), 0o700)

    def test_telegram_pairing_one_link_flow_ignores_groups_and_wrong_nonces_and_persists_0600(self):
        token = "123456:PAIRING_SECRET_TOKEN"
        with tempfile.TemporaryDirectory() as td, _FakeTelegramApi(token=token, mode="one_link") as fake_api:
            base = Path(td)
            state_root = base / "state"
            run_dir = base / "run"

            with patch.dict(
                os.environ,
                {
                    "H_MESH_STATE_DIR": str(state_root),
                    "TELEGRAM_API_BASE": fake_api.base_url,
                },
                clear=False,
            ):
                # Pre-populate unrelated settings + stale TELEGRAM_VOICE
                write_tenant_env(
                    "office",
                    {
                        "API_TOKEN": "keep-api-token",
                        "AGENTS": "architect",
                        "TELEGRAM_VOICE": "1",
                    },
                )
                fixed_nonce = "TestNonce128BitValue99"
                fake_api.nonce = fixed_nonce

                stdout_buf = io.StringIO()
                stderr_buf = io.StringIO()
                with (
                    patch.object(telegram_pairing.secrets, "token_urlsafe", return_value=fixed_nonce),
                    patch.object(sys, "stdin", io.StringIO(f"{token}\n")),
                    redirect_stdout(stdout_buf),
                    redirect_stderr(stderr_buf),
                ):
                    rc = telegram_pairing.main(
                        [
                            "--tenant",
                            "office",
                            "--run-dir",
                            str(run_dir),
                            "--token-stdin",
                            "--timeout",
                            "10",
                            "--poll-step",
                            "1",
                        ]
                    )

                self.assertEqual(rc, 0, stderr_buf.getvalue())
                out = stdout_buf.getvalue()
                self.assertIn(f"https://t.me/mesh_test_bot?start={fixed_nonce}", out)
                self.assertIn(f"/start {fixed_nonce}", out)
                self.assertNotIn(token, out)
                self.assertNotIn(token, stderr_buf.getvalue())

                # Verify getUpdates progressed past ignored group/non-ASCII/surrogate/negative-uid updates
                # and acknowledged EXACTLY matched_uid + 1 (107), NOT 108 (preserving update 107!)
                self.assertEqual(fake_api.get_me_calls, 1)
                self.assertGreaterEqual(len(fake_api.get_updates_calls), 3)
                self.assertEqual(fake_api.get_updates_calls[1].get("offset"), 106)
                self.assertEqual(fake_api.ack_offsets, [107])

                # Verify 0600 persistence & preserved unrelated keys
                env_path = state_root / "office" / "env"
                self.assertEqual(stat.S_IMODE(env_path.stat().st_mode), 0o600)
                persisted = read_tenant_env("office")
                self.assertEqual(persisted["API_TOKEN"], "keep-api-token")
                self.assertEqual(persisted["AGENTS"], "architect")
                self.assertEqual(persisted["TELEGRAM_MODE"], "hui")
                self.assertEqual(persisted["TELEGRAM_BOT_TOKEN"], token)
                self.assertEqual(persisted["TELEGRAM_CHAT_ID"], "777888")
                self.assertEqual(persisted["TELEGRAM_ALLOWED_CHAT_IDS"], "777888")
                self.assertNotIn("TELEGRAM_VOICE", persisted)

    def test_telegram_pairing_direct_chat_id_refuses_negative_and_live_poller(self):
        token = "123456:DIRECT_SECRET_TOKEN"
        with tempfile.TemporaryDirectory() as td, _FakeTelegramApi(token=token, mode="direct") as fake_api:
            base = Path(td)
            state_root = base / "state"
            run_dir = base / "run"

            with patch.dict(
                os.environ,
                {
                    "H_MESH_STATE_DIR": str(state_root),
                    "TELEGRAM_API_BASE": fake_api.base_url,
                },
                clear=False,
            ):
                # 1. Direct positive --chat-id succeeds without calling getUpdates
                stdout_buf = io.StringIO()
                stderr_buf = io.StringIO()
                with (
                    patch.object(sys, "stdin", io.StringIO(f"{token}\n")),
                    redirect_stdout(stdout_buf),
                    redirect_stderr(stderr_buf),
                ):
                    rc = telegram_pairing.main(
                        ["--tenant", "direct", "--run-dir", str(run_dir), "--token-stdin", "--chat-id", "987654"]
                    )
                self.assertEqual(rc, 0, stderr_buf.getvalue())
                self.assertEqual(fake_api.get_me_calls, 1)
                self.assertEqual(fake_api.get_updates_calls, [])
                persisted = read_tenant_env("direct")
                self.assertEqual(persisted["TELEGRAM_MODE"], "hui")
                self.assertEqual(persisted["TELEGRAM_CHAT_ID"], "987654")
                self.assertEqual(persisted["TELEGRAM_ALLOWED_CHAT_IDS"], "987654")

                # 2. Negative / zero / duplicate CSV / whitespace --chat-id rejected with exit 2
                for bad_id in ("-100555", "0", "123,123", " 123 ", "123\t"):
                    err_buf = io.StringIO()
                    with (
                        patch.object(sys, "stdin", io.StringIO(f"{token}\n")),
                        redirect_stderr(err_buf),
                    ):
                        rc_bad = telegram_pairing.main(
                            ["--tenant", "bad", "--run-dir", str(run_dir), "--token-stdin", "--chat-id", bad_id]
                        )
                    self.assertEqual(rc_bad, 2, f"--chat-id should reject {bad_id!r}")
                    self.assertFalse((state_root / "bad" / "env").exists())

                # 2b. getpass GetPassWarning / EOFError / OSError fail closed with exit 2
                def _warn_getpass(_prompt=""):
                    warnings.warn("Can not control echo on the terminal.", getpass.GetPassWarning)
                    return token

                for getpass_side_effect in (_warn_getpass, EOFError(), OSError("no tty")):
                    err_buf = io.StringIO()
                    with (
                        patch.object(telegram_pairing.getpass, "getpass", side_effect=getpass_side_effect),
                        redirect_stderr(err_buf),
                    ):
                        rc_gp = telegram_pairing.main(
                            ["--tenant", "gpfail", "--run-dir", str(run_dir), "--chat-id", "12345"]
                        )
                    self.assertEqual(rc_gp, 2)
                    self.assertNotIn(token, err_buf.getvalue())
                    self.assertFalse((state_root / "gpfail" / "env").exists())

                # 3. Live telegram_* poller pidfile refuses BEFORE touching Bot API
                calls_before = fake_api.get_me_calls
                live_proc = _spawn_registered_dummy(run_dir, "telegram_hui")
                try:
                    err_buf = io.StringIO()
                    with (
                        patch.object(sys, "stdin", io.StringIO(f"{token}\n")),
                        redirect_stderr(err_buf),
                    ):
                        rc_live = telegram_pairing.main(
                            ["--tenant", "live", "--run-dir", str(run_dir), "--token-stdin", "--chat-id", "12345"]
                        )
                    self.assertEqual(rc_live, 2)
                    self.assertIn("telegram_hui", err_buf.getvalue())
                    self.assertEqual(fake_api.get_me_calls, calls_before)

                    # 3b. Unverified live PID (missing identity file) ALSO fails closed
                    _identity_path(run_dir / "telegram_hui.pid").unlink(missing_ok=True)
                    err_unv = io.StringIO()
                    with (
                        patch.object(sys, "stdin", io.StringIO(f"{token}\n")),
                        redirect_stderr(err_unv),
                    ):
                        rc_unv = telegram_pairing.main(
                            ["--tenant", "unv", "--run-dir", str(run_dir), "--token-stdin", "--chat-id", "12345"]
                        )
                    self.assertEqual(rc_unv, 2)
                    self.assertEqual(fake_api.get_me_calls, calls_before)

                    # 3c. Proven mismatch (different start_time) is allowed to proceed
                    _identity_path(run_dir / "telegram_hui.pid").write_text(
                        json.dumps(
                            {
                                "v": 1,
                                "pid": live_proc.pid,
                                "name": "telegram_hui",
                                "module": ALL_DAEMON_MODULES["telegram_hui"],
                                "start_time": "0",
                            }
                        )
                        + "\n",
                        encoding="utf-8",
                    )
                    out_mis = io.StringIO()
                    with (
                        patch.object(sys, "stdin", io.StringIO(f"{token}\n")),
                        redirect_stdout(out_mis),
                    ):
                        rc_mis = telegram_pairing.main(
                            ["--tenant", "mismatchok", "--run-dir", str(run_dir), "--token-stdin", "--chat-id", "12345"]
                        )
                    self.assertEqual(rc_mis, 0)
                    self.assertEqual(fake_api.get_me_calls, calls_before + 1)
                finally:
                    live_proc.kill()
                    live_proc.wait(timeout=5)
                    (run_dir / "telegram_hui.pid").unlink(missing_ok=True)
                    _identity_path(run_dir / "telegram_hui.pid").unlink(missing_ok=True)

                # 3d. Default run_dir matches daemons.py (~/.h-mesh/run/<tenant>), independent of H_MESH_STATE_DIR
                self.assertEqual(
                    telegram_pairing._resolve_run_dir("office", None, {"H_MESH_STATE_DIR": str(state_root)}),
                    Path.home() / ".h-mesh" / "run" / "office",
                )

                # 3e. Poller started DURING blocking token input is caught before getMe
                calls_mid = fake_api.get_me_calls
                spawned_mid: list[subprocess.Popen] = []

                def _read_token_while_poller_starts(*, from_stdin: bool) -> str:
                    spawned_mid.append(_spawn_registered_dummy(run_dir, "telegram_bot"))
                    return token

                try:
                    err_mid = io.StringIO()
                    with (
                        patch.object(telegram_pairing, "_read_token", side_effect=_read_token_while_poller_starts),
                        redirect_stderr(err_mid),
                    ):
                        rc_mid = telegram_pairing.main(
                            ["--tenant", "midrace", "--run-dir", str(run_dir), "--chat-id", "12345"]
                        )
                    self.assertEqual(rc_mid, 2)
                    self.assertIn("telegram_bot", err_mid.getvalue())
                    self.assertEqual(fake_api.get_me_calls, calls_mid)
                finally:
                    for p in spawned_mid:
                        p.kill()
                        p.wait(timeout=5)
                    (run_dir / "telegram_bot.pid").unlink(missing_ok=True)
                    _identity_path(run_dir / "telegram_bot.pid").unlink(missing_ok=True)

                # 3f. --help advertises python -m services.telegram_pairing (not unregistered h-mesh telegram-pair)
                help_buf = io.StringIO()
                with redirect_stdout(help_buf):
                    with self.assertRaises(SystemExit) as help_exc:
                        telegram_pairing.main(["--help"])
                self.assertEqual(help_exc.exception.code, 0)
                self.assertIn("python -m services.telegram_pairing", help_buf.getvalue())
                self.assertNotIn("h-mesh telegram-pair", help_buf.getvalue())

            # 4. Non-loopback, malformed bracketed, & non-ASCII TELEGRAM_API_BASE refused with exit 2
            for bad_api_base in ("https://evil.example.com", "http://[bad/", "http://localhost/café"):
                with patch.dict(
                    os.environ,
                    {
                        "H_MESH_STATE_DIR": str(state_root),
                        "TELEGRAM_API_BASE": bad_api_base,
                    },
                    clear=False,
                ):
                    err_buf = io.StringIO()
                    with patch.object(sys, "stdin", io.StringIO(f"{token}\n")), redirect_stderr(err_buf):
                        rc_ext = telegram_pairing.main(
                            ["--tenant", "ext", "--run-dir", str(run_dir), "--token-stdin", "--chat-id", "12345"]
                        )
                    self.assertEqual(rc_ext, 2, f"should reject {bad_api_base!r}")
                    self.assertNotIn(token, err_buf.getvalue())

            # 4b. HTTPException (IncompleteRead) & malformed/oversized/deep JSON map to redacted exit 2
            class _FakeResp:
                def __init__(self, body: bytes | None = None, exc: Exception | None = None):
                    self._body = body
                    self._exc = exc
                def __enter__(self):
                    return self
                def __exit__(self, *a):
                    return False
                def read(self):
                    if self._exc is not None:
                        raise self._exc
                    return self._body

            class _FakeOpener:
                def __init__(self, resp):
                    self._resp = resp
                def open(self, *_a, **_k):
                    return self._resp

            for fake_resp in (
                _FakeResp(exc=http.client.IncompleteRead(b"partial")),
                _FakeResp(exc=UnicodeEncodeError("ascii", "café", 3, 4, "ordinal not in range")),
                _FakeResp(body=(b'{"ok":true,"result":' + (b"9" * 4500) + b"}")),
                _FakeResp(body=(b"[" * 10000 + b"]" * 10000)),
            ):
                with patch.object(telegram_pairing.urllib.request, "build_opener", return_value=_FakeOpener(fake_resp)):
                    with self.assertRaises(telegram_pairing.PairingError) as ctx:
                        telegram_pairing._bot_api_call("http://127.0.0.1:9", token, "getMe")
                    self.assertEqual(ctx.exception.exit_code, 2)
                    self.assertNotIn(token, str(ctx.exception))

        # 5. Bot API HTTP 401 failure redacts bot token from stderr
        with tempfile.TemporaryDirectory() as td, _FakeTelegramApi(token=token, fail_status=401) as failing_api:
            with patch.dict(
                os.environ,
                {
                    "H_MESH_STATE_DIR": str(Path(td) / "state"),
                    "TELEGRAM_API_BASE": failing_api.base_url,
                },
                clear=False,
            ):
                err_buf = io.StringIO()
                with patch.object(sys, "stdin", io.StringIO(f"{token}\n")), redirect_stderr(err_buf):
                    rc_401 = telegram_pairing.main(
                        ["--tenant", "authfail", "--run-dir", str(Path(td) / "run"), "--token-stdin", "--chat-id", "12345"]
                    )
                self.assertEqual(rc_401, 1)
                self.assertIn("HTTP 401", err_buf.getvalue())
                self.assertNotIn(token, err_buf.getvalue())

    def test_setup_and_bootstrap_scripts_accept_hui_and_enforce_positive_chat_ids(self):
        # Extract and run normalize_telegram_mode + finalize_telegram from setup.sh
        setup_text = (REPO_ROOT / "setup.sh").read_text(encoding="utf-8")
        m_setup = re.search(
            r"(normalize_telegram_mode\(\).*?^finalize_telegram\(\).*?^\})",
            setup_text,
            re.M | re.S,
        )
        self.assertIsNotNone(m_setup)
        setup_funcs = m_setup.group(1)

        r_ok = subprocess.run(
            [
                "bash",
                "-c",
                setup_funcs
                + '\nTELEGRAM_MODE=" HUI "; TELEGRAM_BOT_TOKEN="123:abc"; TELEGRAM_CHAT_ID="111"; TELEGRAM_VOICE="1"'
                + '\nfinalize_telegram; printf "%s|%s\\n" "$TELEGRAM_MODE" "$TELEGRAM_VOICE"',
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("hui|", r_ok.stdout)

        for bad_chat in ("-100123", "0", "111,222", "111, 222", " 111", "111 ", " 111 ", "111,-222", "0123", "111,\t222", "\t111"):
            r_bad = subprocess.run(
                [
                    "bash",
                    "-c",
                    setup_funcs
                    + '\nTELEGRAM_MODE="hui"; TELEGRAM_BOT_TOKEN="123:abc"; TELEGRAM_CHAT_ID="$1"; finalize_telegram',
                    "--",
                    bad_chat,
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(r_bad.returncode, 2, f"setup.sh should reject {bad_chat!r} in hui mode")

        # Extract and run normalize_telegram_mode + validate_telegram_chat_id from container/bootstrap.sh
        boot_text = (REPO_ROOT / "container" / "bootstrap.sh").read_text(encoding="utf-8")
        m_boot = re.search(
            r"(normalize_telegram_mode\(\).*?^validate_telegram_chat_id\(\).*?^\})",
            boot_text,
            re.M | re.S,
        )
        self.assertIsNotNone(m_boot)
        boot_funcs = m_boot.group(1)

        r_boot_ok = subprocess.run(
            [
                "bash",
                "-c",
                boot_funcs
                + '\nm="$(normalize_telegram_mode " HUI ")" && [ "$m" = "hui" ] && validate_telegram_chat_id "111" "$m"',
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(r_boot_ok.returncode, 0, r_boot_ok.stderr)

        for bad_chat in ("-100123", "-55", "0", "111,222", "111, 222", " 111", "111 ", " 111 ", "111,-222", "0123", "111,\t222", "\t111"):
            r_boot_bad = subprocess.run(
                [
                    "bash",
                    "-c",
                    boot_funcs + '\nvalidate_telegram_chat_id "$1" "hui"',
                    "--",
                    bad_chat,
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(r_boot_bad.returncode, 0, f"bootstrap.sh should reject {bad_chat!r} in hui mode")

        # setup.sh export/unset block clears ambient TELEGRAM_ALLOWED_CHAT_IDS when wizard selects TELEGRAM_CHAT_ID
        m_export = re.search(
            r'(# Export/unset Telegram settings.*?^fi)',
            setup_text,
            re.M | re.S,
        )
        self.assertIsNotNone(m_export)
        export_block = m_export.group(1)
        r_amb = subprocess.run(
            [
                "bash",
                "-c",
                "set -euo pipefail\n"
                + export_block
                + '\nprintf "ALLOWED=%s|CHAT=%s|MODE=%s\\n" "${TELEGRAM_ALLOWED_CHAT_IDS:-}" "${TELEGRAM_CHAT_ID:-}" "${TELEGRAM_MODE:-}"',
            ],
            env={
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "TELEGRAM_ALLOWED_CHAT_IDS": "999999",
                "TELEGRAM_BOT_TOKEN": "123456:AMB_TEST_TOKEN",
                "TELEGRAM_CHAT_ID": "777888",
                "TELEGRAM_MODE": "hui",
                "TELEGRAM_VOICE": "",
            },
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(r_amb.stdout.strip(), "ALLOWED=|CHAT=777888|MODE=hui")

        # Export block must also pass under `set -euo pipefail` for classic, unset/default, and headless modes
        for mode_env, expected_mode in (
            ({"TELEGRAM_MODE": "classic"}, ""),
            ({}, ""),
            ({"TELEGRAM_MODE": "headless"}, "headless"),
        ):
            r_mode = subprocess.run(
                [
                    "bash",
                    "-c",
                    "set -euo pipefail\n"
                    + export_block
                    + '\nprintf "CHAT=%s|MODE=%s\\n" "${TELEGRAM_CHAT_ID:-}" "${TELEGRAM_MODE:-}"',
                ],
                env={
                    "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                    "TELEGRAM_BOT_TOKEN": "123456:AMB_TEST_TOKEN",
                    "TELEGRAM_CHAT_ID": "777888",
                    **mode_env,
                },
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(r_mode.stdout.strip(), f"CHAT=777888|MODE={expected_mode}")

        # Actual setup.sh input paths:
        # (a) Ambient TELEGRAM_CHAT_ID with trailing LF is preserved (not stripped by command substitution)
        #     and rejected by finalize_telegram
        m_load_chat = re.search(
            r'(if \[ -z "\$\{TELEGRAM_CHAT_ID:-\}" \]; then.*?^fi)',
            setup_text,
            re.M | re.S,
        )
        self.assertIsNotNone(m_load_chat)
        r_lf = subprocess.run(
            [
                "bash",
                "-c",
                'TENANT_ENV_GET() { printf "%s" "${2:-}"; }\n'
                + m_load_chat.group(1)
                + "\n"
                + setup_funcs
                + '\nTELEGRAM_MODE="hui"; TELEGRAM_BOT_TOKEN="123:abc"; finalize_telegram',
            ],
            env={
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "TELEGRAM_CHAT_ID": "123\n",
            },
            capture_output=True,
            text=True,
        )
        self.assertEqual(r_lf.returncode, 2, "setup.sh must preserve trailing LF on ambient TELEGRAM_CHAT_ID and reject it")

        # (b) Interactive IFS= read line in setup.sh preserves tab padding so finalize_telegram rejects it
        m_read_chat = re.search(
            r'^[ ]*(IFS= read -rp "  Telegram Chat ID[^\n]*IN_TG_CHAT\n[ ]*TELEGRAM_CHAT_ID="\$\{IN_TG_CHAT:-\$TELEGRAM_CHAT_ID\}")',
            setup_text,
            re.M,
        )
        self.assertIsNotNone(m_read_chat)
        r_tab_read = subprocess.run(
            [
                "bash",
                "-c",
                'TELEGRAM_CHAT_ID=""; TELEGRAM_MODE="hui"; TELEGRAM_BOT_TOKEN="123:abc"\n'
                + m_read_chat.group(1)
                + "\n"
                + setup_funcs
                + "\nfinalize_telegram",
            ],
            input="\t123\n",
            capture_output=True,
            text=True,
        )
        self.assertEqual(r_tab_read.returncode, 2, "setup.sh interactive IFS= read must preserve tab padding and reject it")

        # (c) Optional TELEGRAM_MODE=hui env preservation across setup.sh tenant-env rewrite
        #     and bootstrap.sh .env upsert (unit + actual bash blocks)
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            state_root = base / "state"
            voice_box = base / "my voice box"  # spaces in path must survive cleanly
            voice_box.mkdir()
            voice_helper = voice_box / "voice_helper.py"
            voice_helper.write_text("print('voice')\n", encoding="utf-8")
            os.chmod(voice_helper, 0o644)
            voice_dir = voice_box / "voice dir"
            voice_dir.mkdir(mode=0o755)

            # Direct filter_optional_hui_env checks: valid persisted preserved, ambient wins,
            # empty ambient keeps persisted, invalid dropped with warnings while valid siblings stay
            persisted_ok = {
                "TELEGRAM_VOICE_HELPER": str(voice_helper),
                "TELEGRAM_VOICE_DIR": str(voice_dir),
                "H_UI_OFFICE_PARTICIPANT": "telegram",
                "NO_ALERT_PUSH": "1",
                "TELEGRAM_API_BASE": "http://127.0.0.1:9000/",
            }
            kept_ok, warns_ok = telegram_hui.filter_optional_hui_env({}, persisted=persisted_ok)
            self.assertEqual(warns_ok, [])
            self.assertEqual(
                kept_ok,
                {
                    "TELEGRAM_VOICE_HELPER": str(voice_helper),
                    "TELEGRAM_VOICE_DIR": str(voice_dir),
                    "H_UI_OFFICE_PARTICIPANT": "telegram",
                    "NO_ALERT_PUSH": "1",
                    "TELEGRAM_API_BASE": "http://127.0.0.1:9000",
                },
            )

            # Non-empty ambient overrides persisted; empty ambient does NOT clobber persisted;
            # NO_ALERT_PUSH ASCII-space padding (" 1 ", " 0 ") normalizes consistently with launcher
            kept_ovr, warns_ovr = telegram_hui.filter_optional_hui_env(
                {
                    "TELEGRAM_VOICE_HELPER": "",
                    "H_UI_OFFICE_PARTICIPANT": "api",
                    "NO_ALERT_PUSH": " 0 ",
                },
                persisted=persisted_ok,
            )
            self.assertEqual(warns_ovr, [])
            self.assertEqual(kept_ovr["TELEGRAM_VOICE_HELPER"], str(voice_helper))
            self.assertEqual(kept_ovr["TELEGRAM_VOICE_DIR"], str(voice_dir))
            self.assertEqual(kept_ovr["H_UI_OFFICE_PARTICIPANT"], "api")
            self.assertEqual(kept_ovr["NO_ALERT_PUSH"], "0")

            kept_sp1, warns_sp1 = telegram_hui.filter_optional_hui_env({"NO_ALERT_PUSH": " 1 "})
            self.assertEqual(warns_sp1, [])
            self.assertEqual(kept_sp1, {"NO_ALERT_PUSH": "1"})

            # Half-configured or invalid voice drops BOTH helper and dir with warning;
            # invalid participant / NO_ALERT_PUSH / TELEGRAM_API_BASE drop with warnings
            kept_bad, warns_bad = telegram_hui.filter_optional_hui_env(
                {
                    "TELEGRAM_VOICE_HELPER": str(base / "missing.py"),
                    "H_UI_OFFICE_PARTICIPANT": "host",
                    "NO_ALERT_PUSH": "yes",
                    "TELEGRAM_API_BASE": "https://127.0.0.1:9000",
                },
                persisted={"TELEGRAM_VOICE_DIR": str(voice_dir)},
            )
            self.assertEqual(kept_bad, {})
            self.assertEqual(len(warns_bad), 4)
            for key_name in ("TELEGRAM_VOICE_HELPER/TELEGRAM_VOICE_DIR", "H_UI_OFFICE_PARTICIPANT", "NO_ALERT_PUSH", "TELEGRAM_API_BASE"):
                self.assertTrue(any(key_name in w for w in warns_bad), f"expected warning mentioning {key_name}: {warns_bad}")

            for bad_no_alert in ("true", "1\n", "\t1", "   ", "2"):
                k_na, w_na = telegram_hui.filter_optional_hui_env({"NO_ALERT_PUSH": bad_no_alert})
                self.assertEqual(k_na, {})
                self.assertEqual(len(w_na), 1)
            k_ws, w_ws = telegram_hui.filter_optional_hui_env({"TELEGRAM_API_BASE": "   "})
            self.assertEqual(k_ws, {})
            self.assertEqual(len(w_ws), 1)

            # Raw persisted validation (no pre-strip) & trailing/leading whitespace refusal on voice paths:
            # 1) Create real files/dirs WITH trailing spaces alongside stripped siblings; both launcher
            #    and setup filter must refuse them rather than persisting or retargeting to the sibling.
            trailing_helper = voice_box / "voice_helper.py "
            trailing_helper.write_text("print('trailing')\n", encoding="utf-8")
            os.chmod(trailing_helper, 0o644)
            trailing_dir = voice_box / "voice dir "
            trailing_dir.mkdir(mode=0o755)
            for ws_helper, ws_dir in (
                (str(trailing_helper), str(voice_dir)),
                (f" {voice_helper}", str(voice_dir)),
                (str(voice_helper), str(trailing_dir)),
                (str(voice_helper), f" {voice_dir}"),
            ):
                k_vws, w_vws = telegram_hui.filter_optional_hui_env(
                    {"TELEGRAM_VOICE_HELPER": ws_helper, "TELEGRAM_VOICE_DIR": ws_dir}
                )
                self.assertEqual(k_vws, {}, f"must drop whitespace-padded voice pair {(ws_helper, ws_dir)!r}")
                self.assertEqual(len(w_vws), 1)
                with self.assertRaises(telegram_hui.HuiLaunchConfigError):
                    telegram_hui.validate_voice_env(
                        {"TELEGRAM_VOICE_HELPER": ws_helper, "TELEGRAM_VOICE_DIR": ws_dir}
                    )

            # 2) Persisted raw file with tab-padded participant and trailing-space voice helper
            #    must be dropped with warnings (not silently stripped into valid/different targets!)
            raw_t_dir = state_root / "rawcheck"
            raw_t_dir.mkdir(parents=True)
            (raw_t_dir / "env").write_text(
                f"H_UI_OFFICE_PARTICIPANT=\ttelegram\n"
                f"TELEGRAM_VOICE_HELPER={trailing_helper}\n"
                f"TELEGRAM_VOICE_DIR={voice_dir}\n"
                f"NO_ALERT_PUSH= 1 \n",
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"H_MESH_STATE_DIR": str(state_root)}, clear=False):
                k_raw, w_raw = telegram_hui.filter_optional_hui_env_for_tenant("rawcheck", environ={})
            self.assertEqual(k_raw, {"NO_ALERT_PUSH": "1"})
            self.assertTrue(any("H_UI_OFFICE_PARTICIPANT" in w for w in w_raw), f"must reject tab-padded participant: {w_raw}")
            self.assertTrue(any("TELEGRAM_VOICE_HELPER/TELEGRAM_VOICE_DIR" in w for w in w_raw), f"must reject trailing-space helper: {w_raw}")

            # Invalid tenant segment fails closed with exit 2 on CLI
            r_bad_tenant = subprocess.run(
                [sys.executable, "-m", "services.telegram_hui", "--filter-optional-env", "--tenant", "../evil"],
                env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": str(H_APP)},
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(r_bad_tenant.returncode, 2)

            # No-follow tenant env walk checks: leaf symlink, swapped parent symlink (abs & relative),
            # valid relative state root, and FIFO (must not block) — all with zero FD leaks
            sym_target = base / "real-env"
            sym_target.write_text("NO_ALERT_PUSH=1\n", encoding="utf-8")
            (state_root / "symt").mkdir(parents=True)
            (state_root / "symt" / "env").symlink_to(sym_target)
            real_parent = base / "real-parent-tenant"
            real_parent.mkdir()
            (real_parent / "env").write_text("NO_ALERT_PUSH=1\n", encoding="utf-8")
            (state_root / "symparent").symlink_to(real_parent)
            (state_root / "fifot").mkdir(parents=True)
            os.mkfifo(state_root / "fifot" / "env")

            fds_before = set(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").is_dir() else None
            with patch.dict(os.environ, {"H_MESH_STATE_DIR": str(state_root)}, clear=False):
                k_sym, w_sym = telegram_hui.filter_optional_hui_env_for_tenant("symt", environ={})
                k_par, w_par = telegram_hui.filter_optional_hui_env_for_tenant("symparent", environ={})
                k_fifo, w_fifo = telegram_hui.filter_optional_hui_env_for_tenant("fifot", environ={})
            self.assertEqual(k_sym, {})
            self.assertTrue(any("symlinked tenant env" in w for w in w_sym), f"got {w_sym}")
            self.assertEqual(k_par, {})
            self.assertTrue(any("symlinked" in w for w in w_par), f"got {w_par}")
            self.assertEqual(k_fifo, {})
            self.assertTrue(any("non-regular tenant env" in w for w in w_fifo), f"got {w_fifo}")

            # Relative H_MESH_STATE_DIR: valid tenant env works; symlinked parent fails closed
            orig_cwd = os.getcwd()
            try:
                os.chdir(base)
                rel_state = Path("rel-state")
                (rel_state / "relok").mkdir(parents=True)
                (rel_state / "relok" / "env").write_text("H_UI_OFFICE_PARTICIPANT=telegram\n", encoding="utf-8")
                (rel_state / "relsym").symlink_to(real_parent)
                with patch.dict(os.environ, {"H_MESH_STATE_DIR": "rel-state"}, clear=False):
                    k_rel_ok, w_rel_ok = telegram_hui.filter_optional_hui_env_for_tenant("relok", environ={})
                    k_rel_sym, w_rel_sym = telegram_hui.filter_optional_hui_env_for_tenant("relsym", environ={})
                self.assertEqual(k_rel_ok, {"H_UI_OFFICE_PARTICIPANT": "telegram"})
                self.assertEqual(w_rel_ok, [])
                self.assertEqual(k_rel_sym, {})
                self.assertTrue(any("symlinked" in w for w in w_rel_sym), f"got {w_rel_sym}")
            finally:
                os.chdir(orig_cwd)
            if fds_before is not None:
                self.assertEqual(set(os.listdir("/proc/self/fd")), fds_before)

            # Extract actual setup.sh persist_line + HUI_OPT_KEYS block + export_block and run end-to-end
            m_persist_fn = re.search(
                r"(PERSIST_LINES=\(\)\nENV_SOURCED_KEYS=\"\"\npersist_line\(\) \{.*?\n\})",
                setup_text,
                re.M | re.S,
            )
            self.assertIsNotNone(m_persist_fn)
            m_hui_persist = re.search(
                r"(\[ -n \"\$TELEGRAM_BOT_TOKEN\" \] && persist_line TELEGRAM_BOT_TOKEN.*?^fi)",
                setup_text,
                re.M | re.S,
            )
            self.assertIsNotNone(m_hui_persist)

            with patch.dict(os.environ, {"H_MESH_STATE_DIR": str(state_root)}, clear=False):
                # 1. hui mode rerun preserves all 5 valid persisted keys (including spaces in voice path)
                #    across whole-file rewrite AND exports them to daemons
                write_tenant_env(
                    "huikeep",
                    {
                        "TELEGRAM_MODE": "hui",
                        "TELEGRAM_BOT_TOKEN": "123456:HUI_KEEP_SECRET",
                        "TELEGRAM_CHAT_ID": "777888",
                        **persisted_ok,
                    },
                )
                setup_rewrite_script = (
                    "set -euo pipefail\n"
                    f'PYTHON="{sys.executable}"\n'
                    'TENANT="huikeep"\n'
                    'TELEGRAM_BOT_TOKEN="123456:HUI_KEEP_SECRET"\n'
                    'TELEGRAM_CHAT_ID="777888"\n'
                    'TELEGRAM_MODE="hui"\n'
                    'TELEGRAM_VOICE=""\n'
                    + m_persist_fn.group(1)
                    + "\n"
                    + m_hui_persist.group(1)
                    + '\nprintf "%s\\n" "${PERSIST_LINES[@]}" | "$PYTHON" -m services.tenant_config set "$TENANT"\n'
                    + export_block
                    + '\nprintf "HELPER=%s|DIR=%s|PART=%s|NOALERT=%s|BASE=%s\\n" '
                    '"${TELEGRAM_VOICE_HELPER:-}" "${TELEGRAM_VOICE_DIR:-}" "${H_UI_OFFICE_PARTICIPANT:-}" '
                    '"${NO_ALERT_PUSH:-}" "${TELEGRAM_API_BASE:-}"\n'
                )
                r_keep = subprocess.run(
                    ["bash", "-c", setup_rewrite_script],
                    env={
                        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                        "PYTHONPATH": str(H_APP),
                        "H_MESH_STATE_DIR": str(state_root),
                    },
                    capture_output=True,
                    text=True,
                    check=True,
                )
                self.assertEqual(r_keep.stderr, "")
                self.assertEqual(
                    r_keep.stdout.strip(),
                    f"HELPER={voice_helper}|DIR={voice_dir}|PART=telegram|NOALERT=1|BASE=http://127.0.0.1:9000",
                )
                rewritten = read_tenant_env("huikeep")
                self.assertEqual(rewritten["TELEGRAM_VOICE_HELPER"], str(voice_helper))
                self.assertEqual(rewritten["TELEGRAM_VOICE_DIR"], str(voice_dir))
                self.assertEqual(rewritten["H_UI_OFFICE_PARTICIPANT"], "telegram")
                self.assertEqual(rewritten["NO_ALERT_PUSH"], "1")
                self.assertEqual(rewritten["TELEGRAM_API_BASE"], "http://127.0.0.1:9000")

                # 2. Invalid persisted & ambient values are dropped with warning AND unset before daemons start
                write_tenant_env(
                    "huidrop",
                    {
                        "TELEGRAM_MODE": "hui",
                        "TELEGRAM_BOT_TOKEN": "123456:HUI_DROP_SECRET",
                        "TELEGRAM_CHAT_ID": "777888",
                        "TELEGRAM_VOICE_HELPER": str(voice_helper),
                        # Missing TELEGRAM_VOICE_DIR -> half-configured pair must be dropped
                        "H_UI_OFFICE_PARTICIPANT": "relay",
                        "NO_ALERT_PUSH": "bogus",
                        "TELEGRAM_API_BASE": "http://127.0.0.2:9000",
                    },
                )
                setup_drop_script = setup_rewrite_script.replace('TENANT="huikeep"', 'TENANT="huidrop"')
                r_drop = subprocess.run(
                    ["bash", "-c", setup_drop_script],
                    env={
                        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                        "PYTHONPATH": str(H_APP),
                        "H_MESH_STATE_DIR": str(state_root),
                        "TELEGRAM_API_BASE": "https://evil.example.com",
                        "H_UI_OFFICE_PARTICIPANT": "host",
                        "NO_ALERT_PUSH": "yes",
                    },
                    capture_output=True,
                    text=True,
                    check=True,
                )
                self.assertIn("warning: dropping invalid", r_drop.stderr)
                self.assertEqual(r_drop.stdout.strip(), "HELPER=|DIR=|PART=|NOALERT=|BASE=")
                rewritten_drop = read_tenant_env("huidrop")
                for key_name in telegram_hui.OPTIONAL_HUI_ENV_KEYS:
                    self.assertNotIn(key_name, rewritten_drop)

                # 3. Legacy modes (classic and headless) remain unchanged: hui-only keys not persisted,
                #    and ambient NO_ALERT_PUSH is not stripped in classic mode
                write_tenant_env("classickeep", {"TELEGRAM_BOT_TOKEN": "123456:CLASSIC_SECRET", "TELEGRAM_CHAT_ID": "777888", **persisted_ok})
                setup_classic_script = (
                    setup_rewrite_script
                    .replace('TENANT="huikeep"', 'TENANT="classickeep"')
                    .replace('TELEGRAM_MODE="hui"', 'TELEGRAM_MODE=""')
                )
                r_classic = subprocess.run(
                    ["bash", "-c", setup_classic_script],
                    env={
                        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                        "PYTHONPATH": str(H_APP),
                        "H_MESH_STATE_DIR": str(state_root),
                        "NO_ALERT_PUSH": "1",
                    },
                    capture_output=True,
                    text=True,
                    check=True,
                )
                self.assertEqual(r_classic.stderr, "")
                self.assertIn("|NOALERT=1|", r_classic.stdout.strip())
                rewritten_classic = read_tenant_env("classickeep")
                for key_name in telegram_hui.OPTIONAL_HUI_ENV_KEYS:
                    self.assertNotIn(key_name, rewritten_classic)

            # 4. container/bootstrap.sh upsert_env_line / remove_env_line preserves operator-added
            #    optional hui keys in .env (including container-internal paths absent on the host)
            m_upsert = re.search(
                r"(upsert_env_line\(\) \{.*?^remove_env_line\(\) \{.*?\n\})",
                boot_text,
                re.M | re.S,
            )
            self.assertIsNotNone(m_upsert)
            boot_env_file = base / "office.env"
            boot_env_file.write_text(
                "TELEGRAM_MODE=hui\n"
                "TELEGRAM_BOT_TOKEN=123456:OLD_TOKEN_VAL\n"
                "TELEGRAM_CHAT_ID=777888\n"
                "TELEGRAM_VOICE_HELPER=/opt/h-ui/voice_helper.py\n"
                "TELEGRAM_VOICE_DIR=/var/lib/h-mesh/voice\n"
                "H_UI_OFFICE_PARTICIPANT=telegram\n"
                "NO_ALERT_PUSH=1\n"
                "TELEGRAM_API_BASE=http://127.0.0.1:9000\n",
                encoding="utf-8",
            )
            subprocess.run(
                [
                    "bash",
                    "-c",
                    f'ENV_FILE="{boot_env_file}"\n'
                    + m_upsert.group(1)
                    + '\nupsert_env_line TELEGRAM_BOT_TOKEN "123456:NEW_TOKEN_VAL"'
                    + '\nupsert_env_line TELEGRAM_CHAT_ID "777888"'
                    + '\nupsert_env_line TELEGRAM_MODE "hui"'
                    + '\nremove_env_line TELEGRAM_VOICE',
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            boot_after = boot_env_file.read_text(encoding="utf-8")
            self.assertIn("TELEGRAM_BOT_TOKEN=123456:NEW_TOKEN_VAL\n", boot_after)
            self.assertIn("TELEGRAM_VOICE_HELPER=/opt/h-ui/voice_helper.py\n", boot_after)
            self.assertIn("TELEGRAM_VOICE_DIR=/var/lib/h-mesh/voice\n", boot_after)
            self.assertIn("H_UI_OFFICE_PARTICIPANT=telegram\n", boot_after)
            self.assertIn("NO_ALERT_PUSH=1\n", boot_after)
            self.assertIn("TELEGRAM_API_BASE=http://127.0.0.1:9000\n", boot_after)

            # Hand-edited .env whose last line (NO_ALERT_PUSH=1) has NO trailing LF must not concatenate
            # with a newly appended key; an already-LF-terminated or empty .env must not get extra blank lines.
            no_lf_env = base / "no-lf.env"
            no_lf_env.write_text("TELEGRAM_BOT_TOKEN=123456:OLD_TOKEN_VAL\nNO_ALERT_PUSH=1", encoding="utf-8")
            subprocess.run(
                [
                    "bash",
                    "-c",
                    f'ENV_FILE="{no_lf_env}"\n'
                    + m_upsert.group(1)
                    + '\nupsert_env_line TELEGRAM_MODE "hui"'
                    + '\nupsert_env_line TELEGRAM_CHAT_ID "777888"',
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(
                no_lf_env.read_text(encoding="utf-8").splitlines(),
                [
                    "TELEGRAM_BOT_TOKEN=123456:OLD_TOKEN_VAL",
                    "NO_ALERT_PUSH=1",
                    "TELEGRAM_MODE=hui",
                    "TELEGRAM_CHAT_ID=777888",
                ],
            )
            empty_env = base / "empty.env"
            subprocess.run(
                [
                    "bash",
                    "-c",
                    f'ENV_FILE="{empty_env}"\n' + m_upsert.group(1) + '\nupsert_env_line TELEGRAM_MODE "hui"',
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(empty_env.read_text(encoding="utf-8"), "TELEGRAM_MODE=hui\n")


if __name__ == "__main__":
    unittest.main()
