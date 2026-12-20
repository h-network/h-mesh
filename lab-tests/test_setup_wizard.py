import os
import pty
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest
import redis

from core.keys import prefix
from core.registry import port_type
from modules.tmux.ops import list_windows, run_tmux
from services.daemons import enabled_daemon_modules
from services.tenant_config import read_tenant_env
from _setup_test_env import ambient_setup_env

REPO_ROOT = Path(__file__).resolve().parents[1]
SETUP_SH = REPO_ROOT / "setup.sh"

# One blank answer per prompt in the "accept every default" path: pod,
# tenant, agent count, multiple-accounts?, default account's OAuth token,
# default CLI, default agent mode, CLI/mode/account exceptions, default model, model exceptions,
# local provider?, Telegram bot?.
DEFAULT_PATH_ANSWERS = [""] * 12


def _run_wizard(
    cwd: str, args: list[str], env: dict, answers: list[str], timeout: float = 60,
    api_answers: list[str] | None = None,
) -> tuple[str, int]:
    """Drive setup.sh through a real pty, sending one scripted answer per
    prompt. A pty is the only faithful way to exercise the `[ -t 0 ]`
    interactive branch -- a piped/redirected stdin (what subprocess.run
    would give it otherwise) is never a tty, so the wizard would never
    activate at all."""
    # --host: this whole module exercises the host wizard specifically: the
    # host-vs-container picker that now runs before it would otherwise
    # consume the first scripted answer in `answers` (it recognizes the same
    # ":"-ending prompt heuristic below) and desync every prompt after it.
    # The API / inter-office exposure prompt is the wizard's last question, after
    # Telegram (whatever the Telegram answers were). `api_answers` scripts it; the
    # default is the one blank answer: do not expose, change nothing.
    answers = [*answers, *([""] if api_answers is None else api_answers)]
    master, slave = pty.openpty()
    proc = subprocess.Popen(
        [str(SETUP_SH), "--host", *args],
        stdin=slave, stdout=slave, stderr=slave, env=env, cwd=cwd,
    )
    os.close(slave)

    output = b""
    answer_idx = 0
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            ready, _, _ = select.select([master], [], [], 1)
            if master not in ready:
                continue
            try:
                chunk = os.read(master, 4096)
            except OSError:
                break
            if not chunk:
                break
            output += chunk
            if output.rstrip().endswith(b":") and answer_idx < len(answers):
                os.write(master, (answers[answer_idx] + "\n").encode())
                answer_idx += 1

        if proc.poll() is None:
            proc.wait(timeout=max(1, deadline - time.monotonic()))
    finally:
        os.close(master)
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)

    return output.decode(errors="replace"), proc.returncode


@pytest.fixture
def wizard_env(ambient_setup_env):
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    r = redis.Redis.from_url(redis_url)
    try:
        r.ping()
    except Exception:
        pytest.skip("Redis server not available at REDIS_URL")

    tmpdir = tempfile.mkdtemp(prefix="h_mesh_test_wizard_")
    home_dir = os.path.join(tmpdir, "home")
    os.makedirs(home_dir, exist_ok=True)
    socket_path = os.path.join(tmpdir, "isolated.sock")
    run_dir = os.path.join(tmpdir, "run")
    pod = f"testpod-{os.urandom(4).hex()}"
    tenant = f"testtenant-{os.urandom(4).hex()}"
    session_name = f"sess-{os.urandom(4).hex()}"

    fake_bin = os.path.join(tmpdir, "bin")
    os.makedirs(fake_bin, exist_ok=True)
    fake_h_agent = os.path.join(fake_bin, "h-agent")
    with open(fake_h_agent, "w") as f:
        f.write("#!/usr/bin/env bash\nexec bash -il\n")
    os.chmod(fake_h_agent, 0o755)

    # Only explicit runtime inputs: ambient roster/account/provider settings
    # override persisted defaults by design and would invalidate rerun tests.
    env = {
        "HOME": home_dir,
        "H_MESH_STATE_DIR": os.path.join(home_dir, ".h-mesh"),
        "PATH": f"{fake_bin}:{sys.prefix}/bin:{os.defpath}",
        "LANG": "C.UTF-8",
        "TERM": "dumb",
        "PYTHONPATH": str(REPO_ROOT / "h-app"),
        "H_MESH_RUN_DIR": run_dir,
        "H_MESH_WORKDIR": os.path.join(tmpdir, "workdir"),
        "H_MESH_LOG_FILE": os.path.join(tmpdir, "window.log.jsonl"),
        "AGENT_NAME": "architect",
        "POD": pod,
        "TENANT": tenant,
        "REDIS_URL": redis_url,
        "TMUX_SESSION": session_name,
        "TMUX_SOCKET": socket_path,
        "TMUX_TMPDIR": os.path.join(tmpdir, "tmux"),
        # Setup now starts API for every office; isolate its listener too.
        "API_BIND": "127.0.0.1",
        "API_PORT": "0",
    }

    ctx = {
        "tmpdir": tmpdir, "home_dir": home_dir, "socket_path": socket_path,
        "run_dir": run_dir, "pod": pod, "tenant": tenant, "session_name": session_name,
        "env": env,
    }
    yield ctx

    try:
        run_tmux("kill-server", socket=socket_path)
    except Exception:
        pass
    # ⚠ Every pidfile actually under run_dir, not a hardcoded name list --
    # setup.sh starts every daemon in DAEMON_MODULES (now including
    # watchdog), and a fixed ("switch", "tmux_reconciler") list here
    # silently orphaned it on every wizard test run once that set grew.
    # Measured: it did.
    for pidfile in Path(run_dir).glob("*.pid"):
        try:
            os.kill(int(pidfile.read_text().strip()), signal.SIGKILL)
        except (ValueError, OSError):
            pass
    try:
        keys = r.keys(f"pod:{pod}:tenant:{tenant}:*") or []
        if keys:
            r.delete(*keys)
    except Exception:
        pass
    shutil.rmtree(tmpdir, ignore_errors=True)


def test_wizard_accepting_every_default_hires_a_single_architect_agent(wizard_env, monkeypatch):
    ctx = wizard_env
    output, code = _run_wizard(
        cwd=str(REPO_ROOT),
        args=[
            "--venv", sys.prefix,
            "--skip-install", "--skip-deps",
        ],
        env=ctx["env"],
        answers=DEFAULT_PATH_ANSWERS,
    )
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "Agents: architect" in output or "architect" in output, output

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    persisted = read_tenant_env(ctx["tenant"])
    assert persisted.get("AGENTS") == "architect"
    assert persisted.get("DEFAULT_CLI") == "claude"
    assert persisted.get("API_TOKEN"), "the guided host setup enables API without Telegram"
    assert persisted["API_TOKEN"] not in output
    assert "DEFAULT_MODEL" not in persisted
    assert "AGENT_MODELS" not in persisted

    redis_url = ctx["env"]["REDIS_URL"]
    r = redis.Redis.from_url(redis_url)
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if port_type(r, pod=ctx["pod"], tenant=ctx["tenant"], agent="architect") == "tmux":
            break
        time.sleep(0.2)
    assert port_type(r, pod=ctx["pod"], tenant=ctx["tenant"], agent="architect") == "tmux"

    windows = set()
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        windows = list_windows(ctx["session_name"], socket=ctx["socket_path"])
        if "architect" in windows:
            break
        time.sleep(0.2)
    assert "architect" in windows

    # setup.sh installs the statusline for the default account up front,
    # and write_agent_guide() re-installs it (idempotently) at hire time --
    # either way, the real hired claude agent's config dir has it.
    assert (Path(ctx["home_dir"]) / ".claude" / "scripts" / "statusline.py").exists()
    assert (Path(ctx["home_dir"]) / ".claude" / "settings.json").exists()


def test_wizard_rerun_is_idempotent_and_does_not_rehire(wizard_env, monkeypatch):
    ctx = wizard_env
    output1, code1 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps"],
        env=ctx["env"],
        answers=DEFAULT_PATH_ANSWERS,
    )
    assert code1 == 0, output1

    with open(Path(ctx["run_dir"]) / "switch.pid") as f:
        first_switch_pid = int(f.read().strip())
    with open(Path(ctx["run_dir"]) / "tmux_reconciler.pid") as f:
        first_reconciler_pid = int(f.read().strip())
    os.kill(first_switch_pid, signal.SIGKILL)

    output2, code2 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps"],
        env=ctx["env"],
        answers=DEFAULT_PATH_ANSWERS,
    )
    assert code2 == 0, output2
    assert "already running" in output2

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    persisted = read_tenant_env(ctx["tenant"])
    assert persisted.get("AGENTS") == "architect"

    with open(Path(ctx["run_dir"]) / "switch.pid") as f:
        second_switch_pid = int(f.read().strip())
    with open(Path(ctx["run_dir"]) / "tmux_reconciler.pid") as f:
        second_reconciler_pid = int(f.read().strip())
    # switch was killed before the re-run, so it should come back with a new
    # pid; tmux_reconciler was left alive, so start_daemons() should have
    # left it running rather than spawning a second one.
    assert second_switch_pid != first_switch_pid
    assert second_reconciler_pid == first_reconciler_pid

    reconciler_matches = subprocess.run(
        ["pgrep", "-f", "services.tmux_reconciler"], capture_output=True, text=True
    ).stdout.split()
    assert reconciler_matches.count(str(first_reconciler_pid)) == 1, (
        f"expected exactly one tmux_reconciler process, found pids: {reconciler_matches}"
    )


def test_wizard_hires_a_per_agent_cli_exception_with_the_right_cli(wizard_env):
    ctx = wizard_env
    answers = [
        "",       # pod
        "",       # tenant
        "2",      # how many agents
        "",       # agent #1 name -> architect
        "",       # agent #2 name -> sme-2
        "",       # use more than one account? -> n
        "",       # OAuth token for 'default'
        "",       # default CLI -> claude
        "",       # default agent mode -> tmux
        "sme-2",  # any agents differing
        "codex",  # sme-2 -- CLI
        "",  # sme-2 -- mode -> tmux
        "",       # default vendor model -> CLI default
        "",       # model exceptions -> none
        "",       # local model provider? -> n
        "",       # Telegram bot? -> n
    ]
    output, code = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps"],
        env=ctx["env"],
        answers=answers,
        timeout=90,
    )
    assert code == 0, f"setup.sh exited {code}:\n{output}"

    redis_url = ctx["env"]["REDIS_URL"]
    r = redis.Redis.from_url(redis_url)
    for agent in ("architect", "sme-2"):
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if port_type(r, pod=ctx["pod"], tenant=ctx["tenant"], agent=agent) == "tmux":
                break
            time.sleep(0.2)
        assert port_type(r, pod=ctx["pod"], tenant=ctx["tenant"], agent=agent) == "tmux"

    launch_key_architect = prefix(ctx["pod"], ctx["tenant"], agent="architect", resource="launch")
    launch_key_sme2 = prefix(ctx["pod"], ctx["tenant"], agent="sme-2", resource="launch")
    architect_cli = r.get(launch_key_architect)
    sme2_cli = r.get(launch_key_sme2)
    architect_cli = architect_cli.decode() if isinstance(architect_cli, bytes) else architect_cli
    sme2_cli = sme2_cli.decode() if isinstance(sme2_cli, bytes) else sme2_cli

    assert architect_cli == "claude"
    assert sme2_cli == "codex"


def test_wizard_rerun_preserves_a_per_agent_cli_exception(wizard_env, monkeypatch):
    # Real bug, reported live: re-running the wizard and accepting every
    # default (including the "Default CLI" prompt's own shown default)
    # silently reverted a per-agent CLI override back to the default CLI --
    # the "Default CLI" step unconditionally reset every agent's CLI map
    # entry, not just agents that were actually following the default. No
    # prior test drove the wizard twice AND checked an exception survived --
    # test_wizard_rerun_is_idempotent_and_does_not_rehire only re-runs the
    # trivial single-agent default path and only checks AGENTS, not
    # AGENT_CLIS.
    ctx = wizard_env
    setup_answers = [
        "",           # pod
        "",           # tenant
        "2",          # how many agents
        "",           # agent #1 name -> architect
        "observer",   # agent #2 name
        "",           # use more than one account? -> n
        "",           # OAuth token for 'default'
        "",           # default CLI -> claude
        "",           # default agent mode -> tmux
        "observer",   # any agents differing
        "codex",      # observer -- CLI
        "",      # observer -- mode -> tmux
        "",           # default vendor model -> CLI default
        "",           # model exceptions -> none
        "",           # local model provider? -> n
        "",           # Telegram bot? -> n
    ]
    output1, code1 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=setup_answers,
        timeout=60,
    )
    assert code1 == 0, f"setup.sh exited {code1}:\n{output1}"

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    assert read_tenant_env(ctx["tenant"]).get("AGENT_CLIS") == "observer=codex"

    # Re-run, accepting every default -- exactly the "add nothing, change
    # nothing, just re-run it" path a user would take.
    output2, code2 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=DEFAULT_PATH_ANSWERS,
        timeout=60,
    )
    assert code2 == 0, f"setup.sh exited {code2}:\n{output2}"

    persisted2 = read_tenant_env(ctx["tenant"])
    assert persisted2.get("AGENT_CLIS") == "observer=codex", (
        f"per-agent CLI override reverted on re-run -- full output:\n{output2}"
    )


def test_wizard_rerun_preserves_a_per_agent_account_exception(wizard_env, monkeypatch):
    # Same shape, one level down: AGENT_PROFILES's own "Default account for
    # every agent" step has the identical unconditional-reset bug, only
    # reachable once more than one account is configured. Checked
    # separately, not assumed, per the ticket that reported the CLI case.
    ctx = wizard_env
    setup_answers = [
        "",           # pod
        "",           # tenant
        "2",          # how many agents
        "",           # agent #1 name -> architect
        "observer",   # agent #2 name
        "y",          # use more than one account? -> y
        "2",          # how many accounts
        "",           # account #1 name -> default
        "",           # OAuth token for 'default'
        "backup",     # account #2 name
        "",           # OAuth token for 'backup'
        "",           # default CLI -> claude
        "",           # default agent mode -> tmux
        "",           # default account for every agent -> default
        "observer",   # any agents differing
        "",           # observer -- CLI [claude] -> keep
        "",           # observer -- mode -> tmux
        "backup",     # observer -- account
        "",           # default vendor model -> CLI default
        "",           # model exceptions -> none
        "",           # local model provider? -> n
        "",           # Telegram bot? -> n
    ]
    output1, code1 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=setup_answers,
        timeout=60,
    )
    assert code1 == 0, f"setup.sh exited {code1}:\n{output1}"

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    assert read_tenant_env(ctx["tenant"]).get("AGENT_PROFILES") == "observer=backup"

    # Re-run: keep the same two-account setup (answer "y" again, accept
    # every shown default) -- exactly the "add nothing, change nothing"
    # path, but for the multi-account branch specifically.
    rerun_answers = [
        "",  # pod
        "",  # tenant
        "",  # how many agents -> keeps existing roster (2)
        "y",  # use more than one account? -> y again
        "",  # how many accounts [2] -> keep
        "",  # account #1 name [default] -> keep
        "",  # OAuth token for 'default' [keep existing]
        "",  # account #2 name [backup] -> keep
        "",  # OAuth token for 'backup' [keep existing]
        "",  # default CLI -> claude
        "",  # default agent mode -> tmux
        "",  # default account for every agent [default] -> keep
        "",  # any agents differing -> blank, no exceptions re-typed
        "",  # default vendor model -> CLI default
        "",  # model exceptions -> none
        "",  # local model provider? -> n
        "",  # Telegram bot? -> n
    ]
    output2, code2 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=rerun_answers,
        timeout=60,
    )
    assert code2 == 0, f"setup.sh exited {code2}:\n{output2}"

    persisted2 = read_tenant_env(ctx["tenant"])
    assert persisted2.get("AGENT_PROFILES") == "observer=backup", (
        f"per-agent account override reverted on re-run -- full output:\n{output2}"
    )


def test_wizard_provided_token_reaches_the_daemon_hiring_the_first_agent_in_the_same_run(wizard_env):
    # Regression for a real bug: setup.sh's own shell never exports what
    # ask_token() collects (only the persisted tenant config gets it), so
    # the reconciler daemon started later in THIS SAME run needs to read
    # that persisted config itself -- not just a future run's daemons.
    ctx = wizard_env
    answers = [
        "",              # pod
        "",              # tenant
        "",              # how many agents -> 1 (architect)
        "",              # use more than one account? -> n
        "test-token-abc",  # OAuth token for 'default'
        "",              # default CLI
        "",              # default agent mode -> tmux
        "",              # any agents differing
        "",              # default vendor model -> CLI default
        "",              # model exceptions -> none
        "",              # local model provider? -> n
        "",              # Telegram bot? -> n
    ]
    output, code = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps"],
        env=ctx["env"],
        answers=answers,
    )
    assert code == 0, f"setup.sh exited {code}:\n{output}"

    with open(Path(ctx["run_dir"]) / "tmux_reconciler.pid") as f:
        reconciler_pid = int(f.read().strip())

    with open(f"/proc/{reconciler_pid}/environ", "rb") as f:
        environ_raw = f.read()
    env_pairs = dict(
        entry.split("=", 1) for entry in environ_raw.decode(errors="replace").split("\0") if "=" in entry
    )
    assert env_pairs.get("CLAUDE_OAUTH_TOKEN_DEFAULT") == "test-token-abc"


def test_wizard_prints_the_h_mesh_banner_before_the_first_prompt(wizard_env):
    ctx = wizard_env
    output, code = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps"],
        env=ctx["env"],
        answers=DEFAULT_PATH_ANSWERS,
    )
    assert code == 0, f"setup.sh exited {code}:\n{output}"

    banner_pos = output.find("H-MESH")
    prompt_pos = output.find("Pod name [")
    assert banner_pos != -1, "banner never printed"
    assert prompt_pos != -1, "wizard never prompted"
    assert banner_pos < prompt_pos, "banner must print before the first prompt"

    # Colors: yellow logo, cyan subtitle text, grey '//' separators.
    assert "\x1b[0;33m" in output  # YELLOW
    assert "\x1b[0;36m" in output  # CYAN
    assert "\x1b[0;37m" in output  # GREY
    assert "agentic office framework" in output
    assert "h-network" in output


def test_wizard_persists_telegram_config_and_generates_an_api_token(wizard_env, monkeypatch):
    # --no-daemons: the point of this test is what the wizard *persists*,
    # not the daemon-start step -- with a fake bot token, actually starting
    # services.telegram_bot would try to reach the real Telegram API.
    ctx = wizard_env
    answers = [
        "",                     # pod
        "",                     # tenant
        "",                     # how many agents -> 1 (architect)
        "",                     # use more than one account? -> n
        "",                     # OAuth token for 'default'
        "",                     # default CLI
        "",                     # default agent mode -> tmux
        "",                     # any agents differing
        "",                     # default vendor model -> CLI default
        "",                     # model exceptions -> none
        "",                     # local model provider? -> n
        "y",                    # Run the Telegram bot? -> y
        "fake-bot-token-123",   # Telegram Bot Token
        "555444333",            # Telegram Chat ID
        "",                     # headless Telegram mode -> n (default classic)
        "",                     # voice replies -> n (default)
    ]
    output, code = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=answers,
    )
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "Telegram bot: enabled, chat id 555444333" in output

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    persisted = read_tenant_env(ctx["tenant"])
    assert persisted.get("TELEGRAM_BOT_TOKEN") == "fake-bot-token-123"
    assert persisted.get("TELEGRAM_CHAT_ID") == "555444333"
    assert "TELEGRAM_MODE" not in persisted
    assert "TELEGRAM_VOICE" not in persisted
    assert persisted.get("API_TOKEN"), "an API_TOKEN should have been generated"

    modules = enabled_daemon_modules(persisted)
    assert "api" in modules
    assert "telegram_bot" in modules
    assert "session" in modules
    assert "telegram_headless" not in modules


def test_wizard_requires_both_bot_token_and_chat_id(wizard_env, monkeypatch):
    ctx = wizard_env
    answers = [
        "", "", "", "", "", "", "", "", "", "", "",  # defaults through local provider
        "y",                    # Run the Telegram bot? -> y
        "fake-bot-token-123",   # Telegram Bot Token
        "",                     # Telegram Chat ID -- left blank
    ]
    output, code = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=answers,
    )
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "Telegram Bot Token and Chat ID are required" in output
    assert "Telegram bot: not enabled" in output

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    persisted = read_tenant_env(ctx["tenant"])
    assert "TELEGRAM_BOT_TOKEN" not in persisted
    assert "TELEGRAM_CHAT_ID" not in persisted
    assert persisted.get("API_TOKEN"), "API is enabled independently of Telegram"


def test_wizard_round_trips_a_custom_provider_name_through_a_re_run(wizard_env, monkeypatch):
    # Regression for a real bug: the wizard let you name a provider away
    # from the default "local" and persisted it correctly under that name
    # (PROVIDER_OFFICE_GPU_*), but its own re-read of its own prompt
    # defaults was hardcoded to "local" regardless -- a re-run (e.g. to add
    # another agent) showed the provider section as blank/unconfigured even
    # though PROVIDER_OFFICE_GPU_URL was sitting right there in the tenant
    # config, and accepting "y" again without noticing would have created a
    # second, redundant "local"-named entry alongside the real one.
    #
    # 127.0.0.1:1 (nothing listens there) -- refused instantly, not the real
    # network -- and the model-id prompt is left blank so the (up to 90s)
    # messages probe never runs; this test is about name round-tripping,
    # not about actually probing a live provider.
    ctx = wizard_env
    run1_answers = [
        "",                   # pod
        "",                   # tenant
        "",                   # how many agents -> 1 (architect)
        "",                   # use more than one account? -> n
        "",                   # OAuth token for 'default'
        "",                   # default CLI
        "",                   # default agent mode -> tmux
        "",                   # any agents differing
        "",                   # default vendor model -> CLI default
        "",                   # model exceptions -> none
        "y",                  # local model provider? -> y
        "",                   # endpoint type [vllm] -> vllm
        "http://127.0.0.1:1",  # endpoint base URL
        "",                   # model id -> blank, skips the probe
        "office-gpu",         # endpoint name
        "architect",          # which agents use it
        "",                   # Telegram bot? -> n
    ]
    output1, code1 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=run1_answers,
        timeout=30,
    )
    assert code1 == 0, f"setup.sh exited {code1}:\n{output1}"

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    persisted1 = read_tenant_env(ctx["tenant"])
    assert persisted1.get("PROVIDER_NAME") == "office-gpu"
    assert persisted1.get("PROVIDER_OFFICE_GPU_URL") == "http://127.0.0.1:1"
    assert persisted1.get("AGENT_PROVIDERS") == "architect=office-gpu"
    assert "PROVIDER_LOCAL_URL" not in persisted1, (
        "must persist under the chosen name, not also/instead under the hardcoded default"
    )

    # Re-run: accept every default (including the provider prompt's own
    # default) -- this is exactly "add another agent later" from the bug
    # report. Before the fix, "Endpoint name [local]" and a blank URL
    # default would have shown here instead of the real, already-configured
    # values.
    run2_answers = [
        "",  # pod
        "",  # tenant
        "2",  # how many agents -> add a second
        "",  # agent #1 name -> architect
        "",  # agent #2 name -> sme-2
        "",  # use more than one account? -> n
        "",  # OAuth token for 'default'
        "",  # default CLI
        "",  # default agent mode -> tmux
        "",  # any agents differing
        "",  # default vendor model -> CLI default
        "",  # model exceptions -> none
        "n",  # local model provider? -> n this time (already configured, nothing to add)
        "",  # Telegram bot? -> n
    ]
    output2, code2 = _run_wizard(
        cwd=str(REPO_ROOT),
        args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
        env=ctx["env"],
        answers=run2_answers,
        timeout=30,
    )
    assert code2 == 0, f"setup.sh exited {code2}:\n{output2}"

    persisted2 = read_tenant_env(ctx["tenant"])
    assert persisted2.get("PROVIDER_NAME") == "office-gpu"
    assert persisted2.get("PROVIDER_OFFICE_GPU_URL") == "http://127.0.0.1:1"
    assert persisted2.get("AGENT_PROVIDERS") == "architect=office-gpu"
    assert "PROVIDER_LOCAL_URL" not in persisted2, (
        "declining the provider prompt on a re-run must not create a redundant "
        "'local'-named entry alongside the real one"
    )


def test_wizard_blank_for_none_clears_previously_bound_agents(wizard_env, monkeypatch):
    # bound -> none on the same tenant: the answer is the whole binding set,
    # so a blank "Which agents use it?" must not keep what a previous run seeded.
    ctx = wizard_env

    def answers(agents):
        return ["", "", "", "", "", "", "", "", "", "", "y", "", "http://127.0.0.1:1", "", "office-gpu", agents, ""]

    for agents, expected in (("architect", "architect=office-gpu"), ("", None)):
        output, code = _run_wizard(
            cwd=str(REPO_ROOT), args=["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"],
            env=ctx["env"], answers=answers(agents), timeout=30,
        )
        assert code == 0, output
        monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
        persisted = read_tenant_env(ctx["tenant"])
        assert persisted.get("AGENT_PROVIDERS") == expected
        assert persisted.get("PROVIDER_OFFICE_GPU_URL") == "http://127.0.0.1:1"
    assert "currently bound: architect (the answer below replaces these)" in output   # the rerun said so


_NO_DAEMONS_ARGS = ["--venv", sys.prefix, "--skip-install", "--skip-deps", "--no-daemons"]


def _persisted(ctx, monkeypatch):
    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    return read_tenant_env(ctx["tenant"])


def test_wizard_default_path_keeps_tmux_and_persists_no_headless_settings(wizard_env, monkeypatch):
    ctx = wizard_env
    output, code = _run_wizard(
        cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=DEFAULT_PATH_ANSWERS,
    )
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted.get("DEFAULT_PORT") == "tmux"
    for key in ("AGENT_PORTS", "DEFAULT_EFFORT", "AGENT_EFFORTS",
                "OPENSHELL_GATEWAY_ENDPOINT", "OPENSHELL_SANDBOX_IMAGE"):
        assert key not in persisted
    assert "OpenShell gateway endpoint" not in output
    assert "ambient" not in "".join(persisted.values())


def test_wizard_default_agent_mode_headless_is_persisted_without_openshell_prompts(wizard_env, monkeypatch):
    ctx = wizard_env
    answers = list(DEFAULT_PATH_ANSWERS)
    answers[6] = "headless"  # default agent mode
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=answers)
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted["DEFAULT_PORT"] == "headless"
    assert "AGENT_PORTS" not in persisted
    assert "OpenShell gateway endpoint" not in output


def test_wizard_default_agent_mode_openshell_prompts_for_gateway_and_image(wizard_env, monkeypatch):
    ctx = wizard_env
    answers = [
        "", "", "", "", "",   # pod, tenant, agents, more accounts?, token
        "grok",               # default CLI
        "openshell",          # default agent mode
        "",                   # exceptions
        "",                   # default vendor model
        "",                   # model exceptions
        "https://gw.example:8443",  # OpenShell gateway endpoint
        "registry.example/sandbox:1",  # OpenShell sandbox image
        "",                   # local provider?
        "",                   # Telegram bot?
    ]
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=answers)
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted["DEFAULT_CLI"] == "grok"
    assert persisted["DEFAULT_PORT"] == "openshell"
    assert persisted["OPENSHELL_GATEWAY_ENDPOINT"] == "https://gw.example:8443"
    assert persisted["OPENSHELL_SANDBOX_IMAGE"] == "registry.example/sandbox:1"


def test_wizard_per_agent_exception_can_set_cli_mode_and_effort(wizard_env, monkeypatch):
    ctx = wizard_env
    answers = [
        "", "", "2", "", "sme-2", "", "",  # pod, tenant, 2 agents, names, accounts, token
        "",                                 # default CLI
        "",                                 # default agent mode -> tmux
        "sme-2",                            # agents differing
        "grok",                             # sme-2 -- CLI
        "headless",                         # sme-2 -- mode
        "high",                             # sme-2 -- reasoning effort (asked: not tmux)
        "",                                 # default vendor model
        "",                                 # model exceptions
        "",                                 # local provider?
        "",                                 # Telegram bot?
    ]
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=answers)
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted["AGENT_CLIS"] == "sme-2=grok"
    assert persisted["AGENT_PORTS"] == "sme-2=headless"
    assert persisted["AGENT_EFFORTS"] == "sme-2=high"
    assert persisted["DEFAULT_PORT"] == "tmux"
    assert "DEFAULT_EFFORT" not in persisted


def test_wizard_rejects_an_unknown_agent_mode(wizard_env):
    ctx = wizard_env
    answers = list(DEFAULT_PATH_ANSWERS)
    answers[6] = "bogus"
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=answers)
    assert code == 2, output
    assert "must be one of: tmux, headless, openshell" in output


def test_wizard_resolved_openshell_settings_beat_values_exported_by_the_caller(wizard_env, tmp_path):
    ctx = wizard_env
    # A stand-in interpreter: the daemon-start step only records the
    # OpenShell settings it was exported (what merged_daemon_env would layer
    # over the persisted config), and the roster hire is a forced "requested".
    log = tmp_path / "daemon-env.log"
    fake_venv = tmp_path / "fake_venv"
    (fake_venv / "bin").mkdir(parents=True)
    wrapper = fake_venv / "bin" / "python"
    wrapper.write_text(
        "#!/usr/bin/env bash\n"
        'case " $* " in\n'
        f'  *start_daemons*) printf \'%s|%s\\n\' "${{OPENSHELL_GATEWAY_ENDPOINT:-}}" "${{OPENSHELL_SANDBOX_IMAGE:-}}" > "{log}"; exit 0 ;;\n'
        '  *"modules.office.cli hire "*) exit 2 ;;\n'
        "esac\n"
        f'exec {sys.executable} "$@"\n'
    )
    wrapper.chmod(0o755)
    env = dict(ctx["env"])
    env["OPENSHELL_GATEWAY_ENDPOINT"] = "https://old.invalid:1"
    env["OPENSHELL_SANDBOX_IMAGE"] = "old/image:1"
    answers = [
        "", "", "", "", "",   # pod, tenant, agents, more accounts?, token
        "",                   # default CLI
        "openshell",          # default agent mode
        "",                   # exceptions
        "",                   # default vendor model
        "",                   # model exceptions
        "https://new.example:8443",  # OpenShell gateway endpoint (overrides the exported one)
        "new/image:2",        # OpenShell sandbox image
        "",                   # local provider?
        "",                   # Telegram bot?
    ]
    output, code = _run_wizard(
        cwd=str(REPO_ROOT), args=["--venv", str(fake_venv), "--skip-install", "--skip-deps"],
        env=env, answers=answers, timeout=90,
    )
    assert code == 0, output
    assert log.read_text().strip() == "https://new.example:8443|new/image:2"


def test_wizard_default_single_agent_seeds_its_model_and_survives_a_blank_rerun(wizard_env, monkeypatch):
    # No roster yet + a non-tmux default + a default model: the implicit
    # "architect" must follow the default model, not persist `architect=`.
    ctx = wizard_env
    ctx["env"]["DEFAULT_PORT"] = "headless"
    ctx["env"]["DEFAULT_MODEL"] = "vendor-m"
    for run in (1, 2):
        output, code = _run_wizard(
            cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=DEFAULT_PATH_ANSWERS,
        )
        assert code == 0, f"run {run}: {output}"
        persisted = _persisted(ctx, monkeypatch)
        assert persisted["DEFAULT_PORT"] == "headless"
        assert persisted["DEFAULT_MODEL"] == "vendor-m"
        assert "AGENT_MODELS" not in persisted, persisted.get("AGENT_MODELS")
        assert "AGENT_PORTS" not in persisted and "AGENT_EFFORTS" not in persisted


def test_wizard_editing_only_mode_keeps_an_agents_cli_and_account_overrides(wizard_env, monkeypatch):
    ctx = wizard_env
    first = [
        "", "", "2", "", "observer",  # pod, tenant, 2 agents
        "y", "2", "", "", "backup", "",  # two accounts, no tokens
        "", "", "",                    # default CLI, default mode, default account
        "observer", "codex", "", "backup",  # observer: CLI codex, mode tmux, account backup
        "", "", "", "",                # default model, model exceptions, provider, Telegram
    ]
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=first, timeout=60)
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted["AGENT_CLIS"] == "observer=codex"
    assert persisted["AGENT_PROFILES"] == "observer=backup"

    rerun = [
        "", "", "",                    # pod, tenant, keep roster
        "y", "", "", "", "", "",       # keep both accounts, no new tokens
        "", "", "",                    # default CLI, default mode, default account
        "observer", "", "headless", "", "",  # observer: CLI keep, mode headless, effort blank, account keep
        "", "", "", "",                # default model, model exceptions, provider, Telegram
    ]
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=rerun, timeout=60)
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted["AGENT_CLIS"] == "observer=codex"
    assert persisted["AGENT_PROFILES"] == "observer=backup"
    assert persisted["AGENT_PORTS"] == "observer=headless"


def test_wizard_summary_has_a_mode_column_and_an_api_line(wizard_env, monkeypatch):
    ctx = wizard_env
    answers = list(DEFAULT_PATH_ANSWERS)
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=answers)
    assert code == 0, output
    header = next(l for l in output.splitlines() if "AGENT" in l and "ACCOUNT" in l)
    assert header.split() == ["AGENT", "CLI", "MODE", "ACCOUNT"]
    row = next(l for l in output.splitlines() if l.split()[:1] == ["architect"] and "tmux" in l)
    assert row.split() == ["architect", "claude", "tmux", "default"]
    assert "API: 127.0.0.1:0 (loopback only)" in output      # the effective value: the ambient API_PORT=0
    persisted = _persisted(ctx, monkeypatch)
    assert "API_BIND" not in persisted and "API_PORT" not in persisted     # blank answer changes nothing


def test_wizard_mode_column_follows_the_chosen_agent_mode(wizard_env):
    ctx = wizard_env
    answers = list(DEFAULT_PATH_ANSWERS)
    answers[6] = "headless"                                    # default agent mode
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=answers)
    assert code == 0, output
    assert any(l.split()[:3] == ["architect", "claude", "headless"] for l in output.splitlines() if l.split())


def test_wizard_exposes_the_api_with_plaintext_consent_and_keeps_it_on_a_blank_rerun(wizard_env, monkeypatch):
    ctx = wizard_env
    output, code = _run_wizard(
        cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=list(DEFAULT_PATH_ANSWERS),
        api_answers=["y", "0.0.0.0", "18080", "", "y"],      # expose, bind, port, no TLS, plaintext ok
    )
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted.get("API_BIND") == "0.0.0.0" and persisted.get("API_PORT") == "18080"
    assert persisted.get("H_MESH_ALLOW_PLAINTEXT") == "1"
    assert "API: 0.0.0.0:18080 (exposed, PLAINTEXT)" in output
    # a blank rerun (do not expose) must not silently take it back
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=list(DEFAULT_PATH_ANSWERS))
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted.get("API_BIND") == "0.0.0.0" and persisted.get("API_PORT") == "18080"
    assert persisted.get("H_MESH_ALLOW_PLAINTEXT") == "1"


def test_wizard_exposure_without_tls_or_plaintext_consent_stays_on_loopback(wizard_env, monkeypatch):
    ctx = wizard_env
    output, code = _run_wizard(
        cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=list(DEFAULT_PATH_ANSWERS),
        api_answers=["y", "0.0.0.0", "8080", "", ""],         # no TLS, plaintext declined
    )
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted.get("API_BIND") == "127.0.0.1"
    assert "H_MESH_ALLOW_PLAINTEXT" not in persisted
    assert "keeping it on 127.0.0.1" in output


def test_wizard_exposure_with_tls_needs_readable_cert_and_key(wizard_env, monkeypatch, tmp_path):
    ctx = wizard_env
    cert, key = tmp_path / "c.pem", tmp_path / "k.pem"
    cert.write_text("c"); key.write_text("k")
    output, code = _run_wizard(
        cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=list(DEFAULT_PATH_ANSWERS),
        api_answers=["y", "0.0.0.0", "8443", str(cert), str(key)],
    )
    assert code == 0, output
    persisted = _persisted(ctx, monkeypatch)
    assert persisted["API_TLS_CERT"] == str(cert) and persisted["API_TLS_KEY"] == str(key)
    assert "API: 0.0.0.0:8443 (exposed, TLS)" in output
    bad, code = _run_wizard(
        cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"], answers=list(DEFAULT_PATH_ANSWERS),
        api_answers=["y", "0.0.0.0", "8443", str(tmp_path / "missing.pem"), "x"],
    )
    assert code == 2 and "must both be readable files" in bad


FAKE_DAEMONS = REPO_ROOT / "h-app" / "tests" / "fake_start_daemons"


def _with_fake_daemons(ctx, tmp_path):
    """env + args that run setup.sh's daemon step for real except start_daemons,
    which records the environment it was given."""
    out = tmp_path / "daemons.json"
    env = dict(ctx["env"], FAKE_DAEMONS_OUT=str(out),
               PYTHONPATH=f"{FAKE_DAEMONS}:{ctx['env']['PYTHONPATH']}")
    args = ["--venv", sys.prefix, "--skip-install", "--skip-deps"]
    return env, args, out


def test_wizard_answers_win_over_an_ambient_bind_and_port_when_daemons_start(wizard_env, tmp_path):
    import json
    ctx = wizard_env                                   # ambient API_BIND=127.0.0.1, API_PORT=0
    env, args, out = _with_fake_daemons(ctx, tmp_path)
    output, code = _run_wizard(
        cwd=str(REPO_ROOT), args=args, env=env, answers=list(DEFAULT_PATH_ANSWERS), timeout=120,
        api_answers=["y", "0.0.0.0", "18080", "", "y"],
    )
    assert code == 0, output
    assert json.loads(out.read_text()) == {
        "API_BIND": "0.0.0.0", "API_PORT": "18080", "API_TLS_CERT": None, "API_TLS_KEY": None,
        "H_MESH_ALLOW_PLAINTEXT": "1"}
    assert "API: 0.0.0.0:18080 (exposed, PLAINTEXT)" in output


def test_a_blank_answer_reports_and_starts_with_the_effective_ambient_values_without_persisting_them(
        wizard_env, tmp_path, monkeypatch):
    import json
    ctx = wizard_env
    env, args, out = _with_fake_daemons(ctx, tmp_path)
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=args, env=env,
                               answers=list(DEFAULT_PATH_ANSWERS), timeout=120)
    assert code == 0, output
    started = json.loads(out.read_text())
    assert started["API_BIND"] == "127.0.0.1" and started["API_PORT"] == "0"
    assert "API: 127.0.0.1:0 (loopback only)" in output
    persisted = _persisted(ctx, monkeypatch)
    assert "API_BIND" not in persisted and "API_PORT" not in persisted


def _expose(ctx, monkeypatch, api_answers):
    output, code = _run_wizard(cwd=str(REPO_ROOT), args=_NO_DAEMONS_ARGS, env=ctx["env"],
                               answers=list(DEFAULT_PATH_ANSWERS), api_answers=api_answers)
    assert code == 0, output
    return output, _persisted(ctx, monkeypatch)


def test_a_tls_rerun_keeps_or_explicitly_removes_the_certificate(wizard_env, monkeypatch, tmp_path):
    ctx = wizard_env
    cert, key = tmp_path / "c.pem", tmp_path / "k.pem"
    cert.write_text("c"); key.write_text("k")
    _, persisted = _expose(ctx, monkeypatch, ["y", "0.0.0.0", "8443", str(cert), str(key)])
    assert persisted["API_TLS_CERT"] == str(cert)
    # blank cert and key answers keep what is there; the summary and the file agree
    output, persisted = _expose(ctx, monkeypatch, ["y", "0.0.0.0", "8443", "", ""])
    assert persisted["API_TLS_CERT"] == str(cert) and persisted["API_TLS_KEY"] == str(key)
    assert f"[{cert}] (blank keeps it, 'none' removes TLS)" in output
    assert "API: 0.0.0.0:8443 (exposed, TLS)" in output
    # 'none' removes it, and the plaintext question that follows is not decorative
    output, persisted = _expose(ctx, monkeypatch, ["y", "0.0.0.0", "8443", "none", "n"])
    assert "API_TLS_CERT" not in persisted and "API_TLS_KEY" not in persisted
    assert "keeping it on 127.0.0.1" in output
    assert persisted["API_BIND"] == "127.0.0.1"


def test_declining_plaintext_withdraws_an_earlier_consent_and_the_prompt_discloses_its_reach(wizard_env, monkeypatch):
    ctx = wizard_env
    _, persisted = _expose(ctx, monkeypatch, ["y", "0.0.0.0", "8080", "", "y"])
    assert persisted["H_MESH_ALLOW_PLAINTEXT"] == "1"
    output, persisted = _expose(ctx, monkeypatch, ["y", "0.0.0.0", "8080", "", "n"])
    assert "H_MESH_ALLOW_PLAINTEXT" not in persisted
    assert "also relaxes the session and relay doors" in output
    assert "[Y/n]" in output                      # the rerun defaulted to the consent already given


def _register_dummy_daemon(run_dir: Path, name: str) -> subprocess.Popen:
    import json
    from services.daemons import ALL_DAEMON_MODULES, _identity_path, _process_start_time

    run_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
    )
    start_time = _process_start_time(proc.pid)
    assert start_time is not None
    pidfile = run_dir / f"{name}.pid"
    pidfile.write_text(f"{proc.pid}\n")
    _identity_path(pidfile).write_text(json.dumps({
        "v": 1,
        "pid": proc.pid,
        "name": name,
        "module": ALL_DAEMON_MODULES[name],
        "start_time": start_time,
    }, separators=(",", ":")) + "\n")
    return proc


def test_wizard_persists_headless_telegram_mode_and_skips_voice_prompt(wizard_env, monkeypatch):
    ctx = wizard_env
    answers = [
        "", "", "", "", "", "", "", "", "", "", "",  # defaults through local provider
        "y",                        # Run the Telegram bot? -> y
        "fake-bot-token-headless",  # Telegram Bot Token
        "555444333",                # Telegram Chat ID
        "y",                        # Use headless Telegram mode? -> y (skips voice prompt)
    ]
    output, code = _run_wizard(
        cwd=str(REPO_ROOT),
        args=_NO_DAEMONS_ARGS,
        env=ctx["env"],
        answers=answers,
    )
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "Use headless Telegram mode" in output
    assert "Enable spoken voice replies?" not in output
    assert "Telegram bot: enabled (headless mode), chat id 555444333" in output

    persisted = _persisted(ctx, monkeypatch)
    assert persisted.get("TELEGRAM_BOT_TOKEN") == "fake-bot-token-headless"
    assert persisted.get("TELEGRAM_CHAT_ID") == "555444333"
    assert persisted.get("TELEGRAM_MODE") == "headless"
    assert "TELEGRAM_VOICE" not in persisted

    modules = enabled_daemon_modules(persisted)
    assert "api" in modules
    assert "telegram_headless" in modules
    assert "telegram_bot" not in modules
    assert "session" not in modules


def test_wizard_switches_telegram_mode_stops_old_daemons_and_overrides_ambient_env(
    wizard_env, tmp_path, monkeypatch
):
    import json
    from services.daemons import pid_alive

    ctx = wizard_env
    run_dir = Path(ctx["run_dir"])
    env, args, _ = _with_fake_daemons(ctx, tmp_path)
    mods_out = tmp_path / "mods.json"
    env["FAKE_DAEMONS_MODULES_OUT"] = str(mods_out)

    # Step 1: switch classic -> headless even when ambient TELEGRAM_MODE=classic is set.
    keep_switch = _register_dummy_daemon(run_dir, "switch")
    old_bot = _register_dummy_daemon(run_dir, "telegram_bot")
    old_session = _register_dummy_daemon(run_dir, "session")
    old_headless = None
    try:
        env_to_headless = dict(env, TELEGRAM_MODE="classic", TELEGRAM_VOICE="1")
        answers_to_headless = [
            "", "", "", "", "", "", "", "", "", "", "",
            "y",
            "fake-bot-token-switch",
            "555444333",
            "y",  # headless mode (skips voice)
        ]
        output1, code1 = _run_wizard(
            cwd=str(REPO_ROOT),
            args=args,
            env=env_to_headless,
            answers=answers_to_headless,
            timeout=120,
        )
        assert code1 == 0, f"setup.sh (to headless) exited {code1}:\n{output1}"
        assert "Telegram bot: enabled (headless mode), chat id 555444333" in output1

        persisted1 = _persisted(ctx, monkeypatch)
        assert persisted1.get("TELEGRAM_MODE") == "headless"
        assert "TELEGRAM_VOICE" not in persisted1

        started1 = json.loads(mods_out.read_text())
        assert started1["TELEGRAM_MODE"] == "headless"
        assert started1["TELEGRAM_VOICE"] is None
        assert "telegram_headless" in started1["modules"]
        assert "telegram_bot" not in started1["modules"]
        assert "session" not in started1["modules"]

        old_bot.wait(timeout=5)
        old_session.wait(timeout=5)
        assert not pid_alive(old_bot.pid)
        assert not pid_alive(old_session.pid)
        assert not (run_dir / "telegram_bot.pid").exists()
        assert not (run_dir / "session.pid").exists()
        assert pid_alive(keep_switch.pid)

        # Step 2: switch headless -> classic even when ambient TELEGRAM_MODE=headless is set.
        old_headless = _register_dummy_daemon(run_dir, "telegram_headless")
        env_to_classic = dict(env, TELEGRAM_MODE="headless")
        answers_to_classic = [
            "", "", "", "", "", "", "", "", "", "", "",
            "y",
            "",   # keep existing token
            "",   # keep existing chat id
            "n",  # switch back from [Y/n] headless to classic
            "",   # voice replies -> n (default)
        ]
        output2, code2 = _run_wizard(
            cwd=str(REPO_ROOT),
            args=args,
            env=env_to_classic,
            answers=answers_to_classic,
            timeout=120,
        )
        assert code2 == 0, f"setup.sh (to classic) exited {code2}:\n{output2}"
        assert "Use headless Telegram mode (AG-UI streaming for headless/openshell agents)? [Y/n]:" in output2
        assert "Telegram bot: enabled, chat id 555444333" in output2

        persisted2 = _persisted(ctx, monkeypatch)
        assert "TELEGRAM_MODE" not in persisted2

        started2 = json.loads(mods_out.read_text())
        assert started2["TELEGRAM_MODE"] is None
        assert "telegram_bot" in started2["modules"]
        assert "session" in started2["modules"]
        assert "telegram_headless" not in started2["modules"]

        old_headless.wait(timeout=5)
        assert not pid_alive(old_headless.pid)
        assert not (run_dir / "telegram_headless.pid").exists()
        assert pid_alive(keep_switch.pid)
    finally:
        for proc in (keep_switch, old_bot, old_session, old_headless):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def test_noninteractive_persists_headless_telegram_mode_and_clears_voice(wizard_env, monkeypatch):
    ctx = wizard_env
    env = dict(
        ctx["env"],
        TELEGRAM_BOT_TOKEN="fake-bot-token-ni",
        TELEGRAM_CHAT_ID="999888777",
        TELEGRAM_MODE=" HEADLESS ",
        TELEGRAM_VOICE="1",
    )
    res = subprocess.run(
        [str(SETUP_SH), "--host", "--non-interactive", *_NO_DAEMONS_ARGS],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=60,
    )
    output = res.stdout + res.stderr
    assert res.returncode == 0, f"setup.sh exited {res.returncode}:\n{output}"
    assert "Telegram bot: enabled (headless mode), chat id 999888777" in output

    persisted = _persisted(ctx, monkeypatch)
    assert persisted.get("TELEGRAM_BOT_TOKEN") == "fake-bot-token-ni"
    assert persisted.get("TELEGRAM_CHAT_ID") == "999888777"
    assert persisted.get("TELEGRAM_MODE") == "headless"
    assert "TELEGRAM_VOICE" not in persisted

    modules = enabled_daemon_modules(persisted)
    assert "api" in modules
    assert "telegram_headless" in modules
    assert "telegram_bot" not in modules
    assert "session" not in modules


def test_noninteractive_rejects_invalid_telegram_mode(wizard_env, monkeypatch):
    ctx = wizard_env
    env = dict(
        ctx["env"],
        TELEGRAM_BOT_TOKEN="fake-bot-token-bad",
        TELEGRAM_CHAT_ID="999888777",
        TELEGRAM_MODE="bogus",
    )
    res = subprocess.run(
        [str(SETUP_SH), "--host", "--non-interactive", *_NO_DAEMONS_ARGS],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=60,
    )
    output = res.stdout + res.stderr
    assert res.returncode == 2, f"expected exit 2, got {res.returncode}:\n{output}"
    assert "invalid TELEGRAM_MODE" in output
    assert _persisted(ctx, monkeypatch) == {}

    bad_chat_env = dict(
        ctx["env"],
        TELEGRAM_BOT_TOKEN="fake-bot-token-bad",
        TELEGRAM_CHAT_ID="not-an-integer",
        TELEGRAM_MODE="headless",
    )
    res_chat = subprocess.run(
        [str(SETUP_SH), "--host", "--non-interactive", *_NO_DAEMONS_ARGS],
        cwd=str(REPO_ROOT),
        env=bad_chat_env,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=60,
    )
    chat_output = res_chat.stdout + res_chat.stderr
    assert res_chat.returncode == 2, f"expected exit 2, got {res_chat.returncode}:\n{chat_output}"
    assert "invalid TELEGRAM_CHAT_ID" in chat_output
    assert _persisted(ctx, monkeypatch) == {}


def test_wizard_explicit_no_disables_telegram_clears_ambient_and_stops_poller(
    wizard_env, tmp_path, monkeypatch
):
    import json
    from services.daemons import pid_alive

    ctx = wizard_env
    run_dir = Path(ctx["run_dir"])

    # Seed an existing headless Telegram configuration first.
    seed_answers = [
        "", "", "", "", "", "", "", "", "", "", "",
        "y",
        "fake-bot-token-existing",
        "555444333",
        "y",  # headless mode (skips voice)
    ]
    out_seed, code_seed = _run_wizard(
        cwd=str(REPO_ROOT),
        args=_NO_DAEMONS_ARGS,
        env=ctx["env"],
        answers=seed_answers,
    )
    assert code_seed == 0, out_seed
    assert _persisted(ctx, monkeypatch).get("TELEGRAM_MODE") == "headless"

    # Blank Enter at "Run the Telegram bot?" preserves existing persisted settings.
    out_blank, code_blank = _run_wizard(
        cwd=str(REPO_ROOT),
        args=_NO_DAEMONS_ARGS,
        env=ctx["env"],
        answers=list(DEFAULT_PATH_ANSWERS),
    )
    assert code_blank == 0, out_blank
    persisted_blank = _persisted(ctx, monkeypatch)
    assert persisted_blank.get("TELEGRAM_BOT_TOKEN") == "fake-bot-token-existing"
    assert persisted_blank.get("TELEGRAM_CHAT_ID") == "555444333"
    assert persisted_blank.get("TELEGRAM_MODE") == "headless"

    # Explicit "n" disables Telegram, clears persisted + ambient settings, and
    # stops the live headless poller without stopping unrelated daemons.
    env, args, _ = _with_fake_daemons(ctx, tmp_path)
    mods_out = tmp_path / "mods_disabled.json"
    env["FAKE_DAEMONS_MODULES_OUT"] = str(mods_out)
    env.update(
        TELEGRAM_BOT_TOKEN="ambient-bot-token",
        TELEGRAM_CHAT_ID="999111222",
        TELEGRAM_MODE="headless",
        TELEGRAM_VOICE="1",
        TELEGRAM_ALLOWED_CHAT_IDS="111,222",
        TELEGRAM_API_BASE="http://127.0.0.1:19999",
        TELEGRAM_POLL_TIMEOUT_S="5",
    )

    keep_switch = _register_dummy_daemon(run_dir, "switch")
    old_headless = _register_dummy_daemon(run_dir, "telegram_headless")
    try:
        decline_answers = [
            "", "", "", "", "", "", "", "", "", "", "",  # defaults through local provider
            "n",                                         # explicit decline at Run the Telegram bot?
        ]
        out_no, code_no = _run_wizard(
            cwd=str(REPO_ROOT),
            args=args,
            env=env,
            answers=decline_answers,
            timeout=120,
        )
        assert code_no == 0, f"setup.sh exited {code_no}:\n{out_no}"
        assert "Telegram bot: not enabled" in out_no

        persisted_after = _persisted(ctx, monkeypatch)
        assert "TELEGRAM_BOT_TOKEN" not in persisted_after
        assert "TELEGRAM_CHAT_ID" not in persisted_after
        assert "TELEGRAM_MODE" not in persisted_after
        assert "TELEGRAM_VOICE" not in persisted_after

        started = json.loads(mods_out.read_text())
        assert started["TELEGRAM_MODE"] is None
        assert started["TELEGRAM_VOICE"] is None
        assert started["telegram_env_keys"] == []
        assert "telegram_headless" not in started["modules"]
        assert "telegram_bot" not in started["modules"]
        assert "session" not in started["modules"]

        old_headless.wait(timeout=5)
        assert not pid_alive(old_headless.pid)
        assert not (run_dir / "telegram_headless.pid").exists()
        assert pid_alive(keep_switch.pid)
    finally:
        for proc in (keep_switch, old_headless):
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def test_wizard_headless_csv_to_classic_switch_requires_single_chat_id(wizard_env, monkeypatch):
    ctx = wizard_env

    # Seed headless mode with a valid CSV chat ID list.
    seed_answers = [
        "", "", "", "", "", "", "", "", "", "", "",
        "y",
        "fake-bot-token-csv",
        "123, -55",
        "y",  # headless mode
    ]
    out_seed, code_seed = _run_wizard(
        cwd=str(REPO_ROOT),
        args=_NO_DAEMONS_ARGS,
        env=ctx["env"],
        answers=seed_answers,
    )
    assert code_seed == 0, out_seed
    assert _persisted(ctx, monkeypatch).get("TELEGRAM_CHAT_ID") == "123, -55"
    assert _persisted(ctx, monkeypatch).get("TELEGRAM_MODE") == "headless"

    # Non-interactive classic mode with CSV chat ID must fail closed without overwriting config.
    res_ni = subprocess.run(
        [str(SETUP_SH), "--host", "--non-interactive", *_NO_DAEMONS_ARGS],
        cwd=str(REPO_ROOT),
        env=dict(ctx["env"], TELEGRAM_MODE="classic"),
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=60,
    )
    assert res_ni.returncode == 2, res_ni.stdout + res_ni.stderr
    assert "single TELEGRAM_CHAT_ID" in res_ni.stdout + res_ni.stderr
    assert _persisted(ctx, monkeypatch).get("TELEGRAM_MODE") == "headless"

    # Interactive switch to classic leaving single-ID re-prompt blank fails closed.
    bad_switch_answers = [
        "", "", "", "", "", "", "", "", "", "", "",
        "y",
        "",   # keep token
        "",   # keep CSV chat ID
        "n",  # switch from [Y/n] headless to classic
        "",   # blank at Single Telegram Chat ID re-prompt -> still CSV -> exit 2
    ]
    out_bad, code_bad = _run_wizard(
        cwd=str(REPO_ROOT),
        args=_NO_DAEMONS_ARGS,
        env=ctx["env"],
        answers=bad_switch_answers,
    )
    assert code_bad == 2, out_bad
    assert "Single Telegram Chat ID for classic mode" in out_bad
    assert _persisted(ctx, monkeypatch).get("TELEGRAM_MODE") == "headless"

    # Interactive switch to classic supplying a single chat ID succeeds cleanly.
    ok_switch_answers = [
        "", "", "", "", "", "", "", "", "", "", "",
        "y",
        "",     # keep token
        "",     # keep CSV chat ID initially
        "n",    # switch to classic
        "123",  # Single Telegram Chat ID for classic mode
        "",     # voice replies -> n
    ]
    out_ok, code_ok = _run_wizard(
        cwd=str(REPO_ROOT),
        args=_NO_DAEMONS_ARGS,
        env=ctx["env"],
        answers=ok_switch_answers,
    )
    assert code_ok == 0, out_ok
    persisted_ok = _persisted(ctx, monkeypatch)
    assert persisted_ok.get("TELEGRAM_CHAT_ID") == "123"
    assert "TELEGRAM_MODE" not in persisted_ok


def test_noninteractive_rejects_multiline_and_oversized_telegram_chat_ids(wizard_env, monkeypatch):
    ctx = wizard_env
    for bad_chat_id in ("123,\n456", "123,\r456", "9" * 4500):
        res = subprocess.run(
            [str(SETUP_SH), "--host", "--non-interactive", *_NO_DAEMONS_ARGS],
            cwd=str(REPO_ROOT),
            env=dict(
                ctx["env"],
                TELEGRAM_BOT_TOKEN="fake-bot-token-bad",
                TELEGRAM_CHAT_ID=bad_chat_id,
                TELEGRAM_MODE="headless",
            ),
            capture_output=True,
            text=True,
            stdin=subprocess.DEVNULL,
            timeout=60,
        )
        output = res.stdout + res.stderr
        assert res.returncode == 2, f"expected exit 2 for {bad_chat_id[:20]!r}, got {res.returncode}:\n{output}"
        assert "invalid TELEGRAM_CHAT_ID" in output
        assert _persisted(ctx, monkeypatch) == {}
