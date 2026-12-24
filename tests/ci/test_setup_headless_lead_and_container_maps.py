"""CI tests for OFFICE_LEAD/--lead in setup.sh & container/bootstrap.sh
and per-agent override maps (AGENT_PORTS, AGENT_CLIS, AGENT_MODELS,
AGENT_EFFORTS, AGENT_PROFILES, AGENT_PROVIDERS) in container/bootstrap.sh.

Runs completely isolated without live Redis or Docker (using a tmpdir mock
for Redis/daemons/office-cli in setup.sh tests and a fake docker binary in
bootstrap.sh tests).
"""

from __future__ import annotations

import json
import os
import pty
import select
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SETUP_SH = REPO_ROOT / "setup.sh"
BOOTSTRAP_SH = REPO_ROOT / "container" / "bootstrap.sh"
H_APP = REPO_ROOT / "h-app"

_SCRUBBED_ENV_KEYS = (
    "H_MESH_TENANT_ENV_FILE",
    "H_MESH_INSTALL_MODE",
    "POD",
    "TENANT",
    "AGENTS",
    "OFFICE_LEAD",
    "DEFAULT_CLI",
    "DEFAULT_MODEL",
    "DEFAULT_PORT",
    "DEFAULT_EFFORT",
    "AGENT_PORTS",
    "AGENT_CLIS",
    "AGENT_MODELS",
    "AGENT_EFFORTS",
    "AGENT_PROFILES",
    "AGENT_PROVIDERS",
    "OPENSHELL_GATEWAY_ENDPOINT",
    "OPENSHELL_SANDBOX_IMAGE",
    "OPENSHELL_GATEWAY_BEARER_TOKEN",
    "H_MESH_OFFICE_NETWORK",
    "H_MESH_OFFICE_ALIAS",
    "OFFICE_NETWORK",
    "H_MESH_BIND_PORTS",
    "API_PORT",
    "SESSION_PORT",
    "ACCOUNTS",
    "DEFAULT_ACCOUNT",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "API_TOKEN",
    "API_BIND",
    "API_TLS_CERT",
    "API_TLS_KEY",
    "SESSION_TLS_CERT",
    "SESSION_TLS_KEY",
    "H_MESH_ALLOW_PLAINTEXT",
    "H_MESH_CA_CERT",
    "H_MESH_TLS_DIR",
    "WEB_MODE",
    "H_UI_WEB_BIND",
    "H_UI_PATH",
    "H_UI_WEB_OFFICE_LEAD",
    "WEB_BACKEND_URL",
    "API_INTERNAL_HTTP_PORT",
)


def _clean_base_env() -> dict[str, str]:
    env = dict(os.environ)
    for key in _SCRUBBED_ENV_KEYS:
        env.pop(key, None)
    for key in list(env):
        if key.startswith(("CLAUDE_OAUTH_TOKEN_", "TELEGRAM_", "PROVIDER_")):
            del env[key]
    return env


def _parse_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k] = v
    return out


def _make_fake_docker(bin_dir: Path, log_path: Path | None = None) -> None:
    docker = bin_dir / "docker"
    log_line = f'echo "$@" >> "{log_path}"\n' if log_path is not None else ""
    docker.write_text(f"#!/usr/bin/env bash\n{log_line}exit 0\n", encoding="utf-8")
    docker.chmod(docker.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)


def _run_pty(
    cmd: list[str],
    *,
    env: dict[str, str],
    answers: list[str],
    cwd: Path | None = None,
    timeout: float = 20.0,
) -> tuple[str, int]:
    master, slave = pty.openpty()
    proc = subprocess.Popen(
        cmd,
        stdin=slave,
        stdout=slave,
        stderr=slave,
        env=env,
        cwd=str(cwd) if cwd is not None else None,
    )
    os.close(slave)

    output = b""
    idx = 0
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            ready, _, _ = select.select([master], [], [], 0.1)
            if ready:
                try:
                    chunk = os.read(master, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                output += chunk
                if output.rstrip().endswith(b":") and idx < len(answers):
                    os.write(master, (answers[idx] + "\n").encode("utf-8"))
                    idx += 1
            elif proc.poll() is not None:
                break
        if proc.poll() is None:
            proc.wait(timeout=max(1.0, deadline - time.monotonic()))
    finally:
        os.close(master)
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    return output.decode("utf-8", errors="replace"), proc.returncode


def _make_setup_stub_dir(tmp: Path, *, hire_log: Path | None = None) -> Path:
    """Create a PYTHONPATH overlay that mocks Redis and optionally daemons/hire CLI
    so setup.sh runs completely offline without touching live Redis or tmux."""
    stub = tmp / "py_stubs"
    stub.mkdir(parents=True, exist_ok=True)
    # Stub redis module: ping() and hset()/hget() succeed in-memory without networking.
    (stub / "redis.py").write_text(
        "class RedisError(Exception):\n"
        "    pass\n"
        "class Redis:\n"
        "    def __init__(self, *a, **kw):\n"
        "        self._hashes = {}\n"
        "    @classmethod\n"
        "    def from_url(cls, url, **kw):\n"
        "        return cls()\n"
        "    def ping(self):\n"
        "        return True\n"
        "    def hset(self, key, mapping=None, **kw):\n"
        "        return 1\n"
        "    def hget(self, key, field):\n"
        "        return None\n"
        "    def exists(self, key):\n"
        "        return 0\n"
        "    def scan_iter(self, **kw):\n"
        "        return iter(())\n",
        encoding="utf-8",
    )

    if hire_log is not None:
        # Lightweight stubs for services.daemons and modules.office.cli when testing
        # setup.sh's step 7 hire-ordering loop (without starting real daemons).
        # Keep real services.tenant_config / services.web_hui / services.tmux_conf /
        # services.claude_statusline accessible via __path__ extension.
        svc_dir = stub / "services"
        svc_dir.mkdir(parents=True, exist_ok=True)
        (svc_dir / "__init__.py").write_text(
            f"__path__ = [{str(svc_dir)!r}, {str(H_APP / 'services')!r}]\n",
            encoding="utf-8",
        )
        (svc_dir / "daemons.py").write_text(
            "class DaemonError(Exception):\n"
            "    pass\n"
            "def merged_daemon_env(tenant):\n"
            "    return {}\n"
            "def enabled_daemon_modules(env):\n"
            "    return []\n"
            "def stop_disabled_daemons(run_dir, *, enabled, env):\n"
            "    pass\n"
            "def start_daemons(*, python, run_dir, env, daemon_modules):\n"
            "    pass\n",
            encoding="utf-8",
        )
        mod_dir = stub / "modules"
        off_dir = mod_dir / "office"
        off_dir.mkdir(parents=True, exist_ok=True)
        (mod_dir / "__init__.py").write_text(
            f"__path__ = [{str(mod_dir)!r}, {str(H_APP / 'modules')!r}]\n",
            encoding="utf-8",
        )
        (off_dir / "__init__.py").write_text(
            f"__path__ = [{str(off_dir)!r}, {str(H_APP / 'modules' / 'office')!r}]\n",
            encoding="utf-8",
        )
        (off_dir / "cli.py").write_text(
            "import json, sys\n"
            f"LOG = {str(hire_log)!r}\n"
            "with open(LOG, 'a', encoding='utf-8') as fh:\n"
            "    fh.write(json.dumps(sys.argv[1:]) + '\\n')\n"
            "sys.exit(0)\n",
            encoding="utf-8",
        )
    return stub


def _setup_env(tmp: Path, stub: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    home = tmp / "home"
    home.mkdir(parents=True, exist_ok=True)
    env = _clean_base_env()
    env.update({
        "HOME": str(home),
        "H_MESH_STATE_DIR": str(tmp / "state"),
        "H_MESH_RUN_DIR": str(tmp / "run"),
        "TMUX_TMPDIR": str(tmp / "tmux"),
        "PYTHON": sys.executable,
        "PYTHONPATH": f"{stub}:{H_APP}",
        "REDIS_URL": "redis://127.0.0.1:1/0",
    })
    if extra:
        env.update(extra)
    return env


def _bootstrap_env(tmp: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    bin_dir = tmp / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    _make_fake_docker(bin_dir, tmp / "docker.log")
    env = _clean_base_env()
    env["PATH"] = f"{bin_dir}:{env.get('PATH', '/usr/bin:/bin')}"
    env["HOME"] = str(tmp / "home")
    (tmp / "home").mkdir(parents=True, exist_ok=True)
    if extra:
        env.update(extra)
    return env


class TestSetupOfficeLead(unittest.TestCase):
    def test_setup_help_documents_lead_flag_and_env(self) -> None:
        res = subprocess.run(
            ["bash", str(SETUP_SH), "--host", "--help"],
            capture_output=True, text=True, timeout=10,
            env=_clean_base_env(),
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("--lead <name>", res.stdout)
        self.assertIn("OFFICE_LEAD", res.stdout)

    def test_setup_lead_flag_and_env_precedence_and_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            stub = _make_setup_stub_dir(tmp)
            tenant = "lead-prec"

            # 1. Default lead is first agent in AGENTS; not falsely tagged as from live env.
            res1 = subprocess.run(
                [
                    "bash", str(SETUP_SH), "--host", "--non-interactive",
                    "--pod", "p1", "--tenant", tenant,
                    "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                ],
                env=_setup_env(tmp, stub, {"AGENTS": "architect,coder", "DEFAULT_CLI": "codex"}),
                capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res1.returncode, 0, res1.stdout + res1.stderr)
            persisted1 = _parse_env_file(tmp / "state" / tenant / "env")
            self.assertEqual(persisted1.get("OFFICE_LEAD"), "architect")
            self.assertIn("Office lead: architect", res1.stdout)
            env_lines = [l for l in res1.stdout.splitlines() if l.startswith("Persisting from live environment:")]
            self.assertTrue(env_lines)
            self.assertIn("DEFAULT_CLI", env_lines[0])
            self.assertNotIn("OFFICE_LEAD", env_lines[0])

            # 2. Live OFFICE_LEAD env overrides persisted value.
            res2 = subprocess.run(
                [
                    "bash", str(SETUP_SH), "--host", "--non-interactive",
                    "--pod", "p1", "--tenant", tenant,
                    "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                ],
                env=_setup_env(tmp, stub, {"OFFICE_LEAD": "coder"}),
                capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res2.returncode, 0, res2.stdout + res2.stderr)
            persisted2 = _parse_env_file(tmp / "state" / tenant / "env")
            self.assertEqual(persisted2.get("OFFICE_LEAD"), "coder")
            env_lines2 = [l for l in res2.stdout.splitlines() if l.startswith("Persisting from live environment:")]
            self.assertTrue(env_lines2 and "OFFICE_LEAD" in env_lines2[0])

            # 3. Clean-shell rerun keeps persisted OFFICE_LEAD without live env line.
            res3 = subprocess.run(
                [
                    "bash", str(SETUP_SH), "--host", "--non-interactive",
                    "--pod", "p1", "--tenant", tenant,
                    "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                ],
                env=_setup_env(tmp, stub),
                capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res3.returncode, 0, res3.stdout + res3.stderr)
            self.assertEqual(_parse_env_file(tmp / "state" / tenant / "env").get("OFFICE_LEAD"), "coder")
            self.assertNotIn("Persisting from live environment:", res3.stdout)

            # 4. --lead CLI flag overrides live OFFICE_LEAD env var.
            res4 = subprocess.run(
                [
                    "bash", str(SETUP_SH), "--host", "--non-interactive",
                    "--pod", "p1", "--tenant", tenant, "--lead", "architect",
                    "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                ],
                env=_setup_env(tmp, stub, {"OFFICE_LEAD": "coder"}),
                capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res4.returncode, 0, res4.stdout + res4.stderr)
            self.assertEqual(_parse_env_file(tmp / "state" / tenant / "env").get("OFFICE_LEAD"), "architect")

            # 5. Changing AGENTS without explicit OFFICE_LEAD falls back from stale persisted lead.
            res5 = subprocess.run(
                [
                    "bash", str(SETUP_SH), "--host", "--non-interactive",
                    "--pod", "p1", "--tenant", tenant,
                    "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                ],
                env=_setup_env(tmp, stub, {"AGENTS": "alpha,beta"}),
                capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res5.returncode, 0, res5.stdout + res5.stderr)
            self.assertEqual(_parse_env_file(tmp / "state" / tenant / "env").get("OFFICE_LEAD"), "alpha")
            self.assertIn("warning: persisted OFFICE_LEAD 'architect' is not in AGENTS", res5.stderr)

    def test_setup_lead_rejects_unknown_reserved_and_malformed_fail_closed(self) -> None:
        cases = [
            ("unknown-flag", ["--lead", "bob"], {"AGENTS": "architect,coder"}, "not listed in AGENTS"),
            ("unknown-env", [], {"AGENTS": "architect,coder", "OFFICE_LEAD": "bob"}, "not listed in AGENTS"),
            ("reserved-host", ["--lead", "host"], {"AGENTS": "host,coder"}, "reserved name"),
            ("reserved-api", ["--lead", "api"], {"AGENTS": "api,coder"}, "reserved name"),
            ("reserved-all", ["--lead", "all"], {"AGENTS": "all,coder"}, "reserved name"),
            ("reserved-relay", ["--lead", "relay"], {"AGENTS": "relay,coder"}, "reserved name"),
            ("reserved-telegram", ["--lead", "telegram"], {"AGENTS": "telegram,coder"}, "reserved name"),
            ("reserved-watchdog", ["--lead", "watchdog"], {"AGENTS": "watchdog,coder"}, "reserved name"),
            ("reserved-audit", ["--lead", "audit"], {"AGENTS": "audit,coder"}, "reserved name"),
            ("reserved-docs", ["--lead", "docs"], {"AGENTS": "docs,coder"}, "reserved name"),
            ("all-digits", ["--lead", "123"], {"AGENTS": "123,coder"}, "cannot be all digits"),
            ("uppercase", ["--lead", "PM"], {"AGENTS": "PM,coder"}, "lowercase alphanumeric"),
            ("empty-flag", ["--lead", ""], {"AGENTS": "architect,coder"}, "requires a non-empty agent name"),
            ("newline-env", [], {"AGENTS": "architect,coder", "OFFICE_LEAD": "architect\nbad"}, "single-line"),
        ]
        for label, extra_args, extra_env, needle in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                stub = _make_setup_stub_dir(tmp)
                tenant = f"bad-{label}"
                res = subprocess.run(
                    [
                        "bash", str(SETUP_SH), "--host", "--non-interactive",
                        "--pod", "p1", "--tenant", tenant,
                        "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                        *extra_args,
                    ],
                    env=_setup_env(tmp, stub, extra_env),
                    capture_output=True, text=True, timeout=20, stdin=subprocess.DEVNULL,
                )
                self.assertEqual(res.returncode, 1, f"{label}: {res.stdout}\n{res.stderr}")
                self.assertIn(needle, res.stderr, f"{label}: {res.stderr}")
                self.assertFalse(
                    (tmp / "state" / tenant / "env").exists(),
                    f"{label}: tenant env must not be written on refusal",
                )

    def test_setup_hire_loop_hires_office_lead_first_even_when_listed_second(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            hire_log = tmp / "hires.jsonl"
            stub = _make_setup_stub_dir(tmp, hire_log=hire_log)
            tenant = "hire-order"

            res = subprocess.run(
                [
                    "bash", str(SETUP_SH), "--host", "--non-interactive",
                    "--pod", "p1", "--tenant", tenant, "--lead", "pm",
                    "--no-venv", "--skip-deps", "--skip-install",
                ],
                env=_setup_env(tmp, stub, {
                    "AGENTS": "coder,pm,qa",
                    "DEFAULT_PORT": "headless",
                    "AGENT_PORTS": "qa=openshell",
                }),
                capture_output=True, text=True, timeout=25, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
            calls = [json.loads(line) for line in hire_log.read_text(encoding="utf-8").splitlines() if line]
            hired_agents = [argv[1] for argv in calls if argv and argv[0] == "hire"]
            self.assertEqual(hired_agents, ["pm", "coder", "qa"])
            # Confirm headless/openshell port flags still propagate cleanly.
            self.assertIn("--port", calls[0])
            self.assertIn("headless", calls[0])
            self.assertIn("openshell", calls[2])

    def test_setup_interactive_office_lead_prompt_and_stale_rerun_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            stub = _make_setup_stub_dir(tmp)
            tenant = "wiz-lead"

            # Interactive run 1: 2 agents (architect, coder), choose Office lead = coder.
            answers1 = [
                "p1",        # Pod name
                tenant,      # Tenant name
                "2",         # How many agents?
                "architect", # Agent #1
                "coder",     # Agent #2
                "coder",     # Office lead [architect]
                "n",         # Use more than one account?
                "",          # OAuth token for 'default'
                "",          # Default CLI
                "",          # Default agent mode
                "",          # Any agents differing?
                "",          # Default vendor model
                "",          # Any agents with a different vendor model?
                "n",         # Point any agent at a local model provider?
                "n",         # Run the Telegram bot?
                "n",         # Expose the API?
            ]
            out1, rc1 = _run_pty(
                [
                    "bash", str(SETUP_SH), "--host",
                    "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                ],
                env=_setup_env(tmp, stub),
                answers=answers1,
                cwd=REPO_ROOT,
            )
            self.assertEqual(rc1, 0, out1)
            self.assertIn("Office lead [architect]:", out1)
            self.assertEqual(_parse_env_file(tmp / "state" / tenant / "env").get("OFFICE_LEAD"), "coder")

            # Interactive run 2: replace roster with alpha,beta; stale persisted 'coder'
            # must NOT fail -- prompt defaults cleanly to alpha.
            answers2 = [
                "p1",     # Pod name
                tenant,   # Tenant name
                "2",      # How many agents?
                "alpha",  # Agent #1
                "beta",   # Agent #2
                "",       # Office lead [alpha] -> accept new default
                "n",      # Use more than one account?
                "",       # OAuth token
                "",       # Default CLI
                "",       # Default agent mode
                "",       # Any agents differing?
                "",       # Default vendor model
                "",       # Model exceptions
                "n",      # Local provider?
                "n",      # Telegram?
                "n",      # Expose API?
            ]
            out2, rc2 = _run_pty(
                [
                    "bash", str(SETUP_SH), "--host",
                    "--no-venv", "--skip-deps", "--skip-install", "--no-daemons",
                ],
                env=_setup_env(tmp, stub),
                answers=answers2,
                cwd=REPO_ROOT,
            )
            self.assertEqual(rc2, 0, out2)
            self.assertIn("Office lead [alpha]:", out2)
            self.assertEqual(_parse_env_file(tmp / "state" / tenant / "env").get("OFFICE_LEAD"), "alpha")


class TestContainerBootstrapLeadAndAgentMaps(unittest.TestCase):
    def test_bootstrap_help_documents_lead_and_agent_maps(self) -> None:
        res = subprocess.run(
            ["bash", str(BOOTSTRAP_SH), "--help"],
            capture_output=True, text=True, timeout=10,
            env=_clean_base_env(),
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("--lead <name>", res.stdout)
        for var in ("AGENT_PORTS", "AGENT_CLIS", "AGENT_MODELS", "AGENT_EFFORTS", "AGENT_PROFILES", "AGENT_PROVIDERS"):
            self.assertIn(var, res.stdout)

    def test_bootstrap_lead_and_all_six_agent_maps_persist_and_survive_rerun(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            env_file = tmp / "office.env"
            extra = {
                "AGENTS": "coder,pm,qa",
                "OFFICE_LEAD": "pm",
                "DEFAULT_CLI": "claude",
                "DEFAULT_PORT": "headless",
                "AGENT_PORTS": "pm=tmux,qa=openshell",
                "AGENT_CLIS": "coder=codex,qa=grok",
                "AGENT_MODELS": "coder=gpt-5-codex,pm=opus",
                "AGENT_EFFORTS": "coder=high,qa=low",
                "AGENT_PROFILES": "coder=work",
                "AGENT_PROVIDERS": "qa=gpu",
            }
            res1 = subprocess.run(
                [
                    "bash", str(BOOTSTRAP_SH),
                    "--pod", "testpod", "--tenant", "testtenant",
                    "--env-file", str(env_file), "--skip-build", "--non-interactive",
                ],
                env=_bootstrap_env(tmp, extra),
                capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res1.returncode, 0, res1.stdout + res1.stderr)
            parsed1 = _parse_env_file(env_file)
            self.assertEqual(parsed1.get("OFFICE_LEAD"), "pm")
            self.assertEqual(parsed1.get("AGENT_PORTS"), "pm=tmux,qa=openshell")
            self.assertEqual(parsed1.get("AGENT_CLIS"), "coder=codex,qa=grok")
            self.assertEqual(parsed1.get("AGENT_MODELS"), "coder=gpt-5-codex,pm=opus")
            self.assertEqual(parsed1.get("AGENT_EFFORTS"), "coder=high,qa=low")
            self.assertEqual(parsed1.get("AGENT_PROFILES"), "coder=work")
            self.assertEqual(parsed1.get("AGENT_PROVIDERS"), "qa=gpu")
            self.assertIn("Office lead:  pm", res1.stdout)
            self.assertIn("Agent modes:  pm=tmux,qa=openshell", res1.stdout)
            self.assertIn("OpenShell:", res1.stdout)
            summary = (tmp / "SUMMARY.md").read_text(encoding="utf-8")
            self.assertIn("- **Office lead:** pm", summary)
            self.assertIn("- **Agent modes:** pm=tmux,qa=openshell", summary)

            # Clean-shell rerun without any env vars preserves all 6 maps + OFFICE_LEAD.
            res2 = subprocess.run(
                [
                    "bash", str(BOOTSTRAP_SH),
                    "--pod", "testpod", "--tenant", "testtenant",
                    "--env-file", str(env_file), "--skip-build", "--non-interactive",
                ],
                env=_bootstrap_env(tmp),
                capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res2.returncode, 0, res2.stdout + res2.stderr)
            parsed2 = _parse_env_file(env_file)
            for key in ("OFFICE_LEAD", "AGENT_PORTS", "AGENT_CLIS", "AGENT_MODELS", "AGENT_EFFORTS", "AGENT_PROFILES", "AGENT_PROVIDERS"):
                self.assertEqual(parsed2.get(key), extra[key], f"{key} must survive clean-shell rerun")

            # Live env override + --lead CLI flag win over existing .env values.
            res3 = subprocess.run(
                [
                    "bash", str(BOOTSTRAP_SH),
                    "--pod", "testpod", "--tenant", "testtenant",
                    "--env-file", str(env_file), "--lead", "coder",
                    "--skip-build", "--non-interactive",
                ],
                env=_bootstrap_env(tmp, {"OFFICE_LEAD": "qa", "AGENT_PORTS": "coder=tmux"}),
                capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
            )
            self.assertEqual(res3.returncode, 0, res3.stdout + res3.stderr)
            parsed3 = _parse_env_file(env_file)
            self.assertEqual(parsed3.get("OFFICE_LEAD"), "coder")
            self.assertEqual(parsed3.get("AGENT_PORTS"), "coder=tmux")
            # Unspecified maps still preserved.
            self.assertEqual(parsed3.get("AGENT_CLIS"), "coder=codex,qa=grok")

    def test_bootstrap_rejects_invalid_lead_and_malformed_maps_fail_closed(self) -> None:
        bad_cases = [
            ("lead-unknown", ["--lead", "bob"], {"AGENTS": "architect,coder"}, "not listed in AGENTS"),
            ("lead-reserved-host", ["--lead", "host"], {"AGENTS": "host,coder"}, "reserved name"),
            ("lead-reserved-api", ["--lead", "api"], {"AGENTS": "api,coder"}, "reserved name"),
            ("lead-empty", ["--lead", ""], {"AGENTS": "architect,coder"}, "non-empty"),
            ("ports-no-eq", [], {"AGENTS": "a,b", "AGENT_PORTS": "a:headless"}, "malformed"),
            ("ports-bad-mode", [], {"AGENTS": "a,b", "AGENT_PORTS": "a=bogus"}, "tmux, headless, or openshell"),
            ("ports-empty-val", [], {"AGENTS": "a,b", "AGENT_PORTS": "a="}, "malformed"),
            ("ports-trailing-comma", [], {"AGENTS": "a,b", "AGENT_PORTS": "a=headless,"}, "empty entry"),
            ("ports-two-eq", [], {"AGENTS": "a,b", "AGENT_PORTS": "a=headless=extra"}, "malformed"),
            ("ports-newline", [], {"AGENTS": "a,b", "AGENT_PORTS": "a=headless\nb=tmux"}, "single-line"),
            ("ports-reserved-agent", [], {"AGENTS": "a,b", "AGENT_PORTS": "host=headless"}, "reserved name"),
            ("clis-bad", [], {"AGENTS": "a,b", "AGENT_CLIS": "a=vim"}, "claude, codex, agy, or grok"),
            ("efforts-bad", [], {"AGENTS": "a,b", "AGENT_EFFORTS": "a=extreme"}, "low, medium, or high"),
            ("models-space", [], {"AGENTS": "a,b", "AGENT_MODELS": "a=bad model"}, "whitespace"),
            ("profiles-traversal", [], {"AGENTS": "a,b", "AGENT_PROFILES": "a=../evil"}, "account profile"),
            ("providers-no-eq", [], {"AGENTS": "a,b", "AGENT_PROVIDERS": "a:local"}, "malformed"),
            ("providers-bare-agent", [], {"AGENTS": "a,b", "AGENT_PROVIDERS": "a"}, "malformed"),
        ]
        for label, extra_args, extra_env, needle in bad_cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as td:
                tmp = Path(td)
                env_file = tmp / "office.env"
                res = subprocess.run(
                    [
                        "bash", str(BOOTSTRAP_SH),
                        "--pod", "testpod", "--tenant", "testtenant",
                        "--env-file", str(env_file), "--skip-build", "--non-interactive",
                        *extra_args,
                    ],
                    env=_bootstrap_env(tmp, extra_env),
                    capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
                )
                self.assertNotEqual(res.returncode, 0, f"{label}: expected failure, got {res.stdout}\n{res.stderr}")
                self.assertIn(needle, res.stderr, f"{label}: {res.stderr}")
                self.assertFalse(env_file.exists(), f"{label}: .env must not be written on refusal")

    def test_bootstrap_interactive_office_lead_and_lead_mode_merge_and_remove(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            env_file = tmp / "office.env"

            # 1. Fresh interactive run: AGENTS=coder,pm, lead=pm, default mode=headless,
            #    lead mode=tmux -> merges pm=tmux into AGENT_PORTS.
            answers1 = [
                "coder,pm",  # Agent names
                "pm",        # Office lead [coder]
                "",          # Default CLI [claude]
                "headless",  # Default agent mode [tmux]
                "tmux",      # Mode for pm [headless]
                "",          # Office network choice [1] (none)
                "n",         # Publish API/session ports? -> no (skips TLS prompt)
                "n",         # Use more than one account?
                "",          # OAuth token for 'default'
                "n",         # Local model provider?
                "n",         # Run the Telegram bot?
            ]
            out1, rc1 = _run_pty(
                [
                    "bash", str(BOOTSTRAP_SH),
                    "--pod", "testpod", "--tenant", "testtenant",
                    "--env-file", str(env_file), "--skip-build",
                ],
                env=_bootstrap_env(tmp),
                answers=answers1,
            )
            self.assertEqual(rc1, 0, out1)
            self.assertIn("Office lead [coder]:", out1)
            self.assertIn("Mode for pm (tmux/headless/openshell) [headless]:", out1)
            parsed1 = _parse_env_file(env_file)
            self.assertEqual(parsed1.get("OFFICE_LEAD"), "pm")
            self.assertEqual(parsed1.get("DEFAULT_PORT"), "headless")
            self.assertEqual(parsed1.get("AGENT_PORTS"), "pm=tmux")

            # 2. Seed an additional sibling override (coder=openshell), rerun interactively,
            #    keep pm=tmux (blank Enter accepts [tmux] default), and confirm OpenShell
            #    prompts fire because AGENT_PORTS contains coder=openshell!
            env_file.write_text(
                env_file.read_text(encoding="utf-8").replace(
                    "AGENT_PORTS=pm=tmux", "AGENT_PORTS=coder=openshell,pm=tmux"
                ),
                encoding="utf-8",
            )
            answers2 = [
                "",                             # Agent names [coder,pm]
                "",                             # Office lead [pm]
                "",                             # Default CLI [claude]
                "",                             # Default agent mode [headless]
                "",                             # Mode for pm [tmux] -> keep tmux
                "https://gw.example:8443",      # OpenShell gateway endpoint
                "registry.example/sandbox:v1",  # OpenShell sandbox image
                "",                             # Office network
                "",                             # Publish ports [y/N] -> no
                "n",                            # Multiple accounts?
                "",                             # OAuth token
                "n",                            # Local provider?
                "n",                            # Telegram?
            ]
            out2, rc2 = _run_pty(
                [
                    "bash", str(BOOTSTRAP_SH),
                    "--pod", "testpod", "--tenant", "testtenant",
                    "--env-file", str(env_file), "--skip-build",
                ],
                env=_bootstrap_env(tmp),
                answers=answers2,
            )
            self.assertEqual(rc2, 0, out2)
            self.assertIn("Mode for pm (tmux/headless/openshell) [tmux]:", out2)
            self.assertIn("OpenShell gateway endpoint", out2)
            parsed2 = _parse_env_file(env_file)
            self.assertEqual(parsed2.get("AGENT_PORTS"), "coder=openshell,pm=tmux")
            self.assertEqual(parsed2.get("OPENSHELL_GATEWAY_ENDPOINT"), "https://gw.example:8443")
            self.assertEqual(parsed2.get("OPENSHELL_SANDBOX_IMAGE"), "registry.example/sandbox:v1")

            # 3. Change Mode for pm to match DEFAULT_PORT (headless): removes pm=tmux
            #    while preserving coder=openshell!
            answers3 = [
                "",          # Agent names
                "",          # Office lead [pm]
                "",          # Default CLI
                "",          # Default mode [headless]
                "headless",  # Mode for pm [tmux] -> matches default
                "",          # OpenShell gateway [keep]
                "",          # OpenShell image [keep]
                "",          # Office network
                "",          # Publish ports [y/N]
                "n",         # Multiple accounts?
                "",          # OAuth token
                "n",         # Local provider?
                "n",         # Telegram?
            ]
            out3, rc3 = _run_pty(
                [
                    "bash", str(BOOTSTRAP_SH),
                    "--pod", "testpod", "--tenant", "testtenant",
                    "--env-file", str(env_file), "--skip-build",
                ],
                env=_bootstrap_env(tmp),
                answers=answers3,
            )
            self.assertEqual(rc3, 0, out3)
            parsed3 = _parse_env_file(env_file)
            self.assertEqual(parsed3.get("AGENT_PORTS"), "coder=openshell")

            # 4. If pm=tmux is the ONLY entry in AGENT_PORTS and user resets Mode for pm
            #    to match DEFAULT_PORT, AGENT_PORTS is removed cleanly from .env.
            env_file.write_text(
                env_file.read_text(encoding="utf-8").replace(
                    "AGENT_PORTS=coder=openshell", "AGENT_PORTS=pm=tmux"
                ),
                encoding="utf-8",
            )
            answers4 = [
                "",          # Agent names
                "",          # Office lead [pm]
                "",          # Default CLI
                "",          # Default mode [headless]
                "headless",  # Mode for pm [tmux] -> matches default, empties AGENT_PORTS
                "",          # Office network
                "",          # Publish ports [y/N]
                "n",         # Multiple accounts?
                "",          # OAuth token
                "n",         # Local provider?
                "n",         # Telegram?
            ]
            out4, rc4 = _run_pty(
                [
                    "bash", str(BOOTSTRAP_SH),
                    "--pod", "testpod", "--tenant", "testtenant",
                    "--env-file", str(env_file), "--skip-build",
                ],
                env=_bootstrap_env(tmp),
                answers=answers4,
            )
            self.assertEqual(rc4, 0, out4)
            parsed4 = _parse_env_file(env_file)
            self.assertNotIn("AGENT_PORTS", parsed4)


class TestHeadlessLeadDocs(unittest.TestCase):
    def test_docs_cover_office_lead_agent_maps_and_headless_lead_semantics(self) -> None:
        env_example = (REPO_ROOT / "container" / ".env.example").read_text(encoding="utf-8")
        setup_md = (REPO_ROOT / "docs" / "setup.md").read_text(encoding="utf-8")
        container_md = (REPO_ROOT / "docs" / "container.md").read_text(encoding="utf-8")
        readme_md = (REPO_ROOT / "README.md").read_text(encoding="utf-8")

        for text, name in (
            (env_example, "container/.env.example"),
            (setup_md, "docs/setup.md"),
            (container_md, "docs/container.md"),
            (readme_md, "README.md"),
        ):
            self.assertIn("OFFICE_LEAD", text, name)

        for var in ("AGENT_PORTS", "AGENT_CLIS", "AGENT_MODELS", "AGENT_EFFORTS", "AGENT_PROFILES", "AGENT_PROVIDERS"):
            self.assertIn(var, env_example)
            self.assertIn(var, container_md)

        for phrase in ("Watchdog", "GET /agents", "agent_details[].lead", "h-mesh-agent", "switch-port", "POST /agents/{agent}/port"):
            self.assertIn(phrase, setup_md)
            self.assertIn(phrase, container_md)
        self.assertIn("switch-port", readme_md)


if __name__ == "__main__":
    unittest.main()
