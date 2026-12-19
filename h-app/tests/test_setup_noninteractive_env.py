"""setup.sh --non-interactive used to only read pod/tenant from env/flags --
every other wizard setting (agent roster, CLI/account choices, provider
config, TELEGRAM_*, API_TOKEN, per-profile OAuth tokens) was read via
TENANT_ENV_GET, which only ever looks at the persisted tenant config file,
never the live environment. That made non-interactive runs half-work by
accident: services.daemons.merged_daemon_env() layers live env on top of the
persisted file for a *running* daemon, so exporting e.g. TELEGRAM_BOT_TOKEN
+TELEGRAM_CHAT_ID before a non-interactive run did start the bot for that
one run -- but nothing was ever written to the tenant config, so a later
clean-shell run silently came up without it.

These tests exercise setup.sh's real --non-interactive path end to end
(subprocess, no pty needed -- unlike test_setup_wizard.py's interactive
tests) and assert on the persisted tenant config file, not just this run's
own daemon env, so a regression here is caught even if a single run happens
to "work by accident" again.
"""

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
import redis

from services.daemons import enabled_daemon_modules
from services.tenant_config import read_tenant_env

REPO_ROOT = Path(__file__).resolve().parents[2]
SETUP_SH = REPO_ROOT / "setup.sh"


@pytest.fixture
def noninteractive_env():
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    r = redis.Redis.from_url(redis_url)
    try:
        r.ping()
    except Exception:
        pytest.skip("Redis server not available at REDIS_URL")

    tmpdir = tempfile.mkdtemp(prefix="h_mesh_test_setup_noninteractive_")
    home_dir = os.path.join(tmpdir, "home")
    os.makedirs(home_dir, exist_ok=True)
    pod = f"testpod-{os.urandom(4).hex()}"
    tenant = f"testtenant-{os.urandom(4).hex()}"

    env = dict(os.environ)
    env["HOME"] = home_dir
    env["H_MESH_STATE_DIR"] = os.path.join(home_dir, ".h-mesh")
    env["PYTHONPATH"] = str(REPO_ROOT / "h-app")
    env["POD"] = pod
    env["TENANT"] = tenant
    env["REDIS_URL"] = redis_url
    env["API_BIND"] = "127.0.0.1"
    env["API_PORT"] = "0"

    # Scrub ambient tokens/telegram/api config so only what each test sets
    # explicitly is visible -- this office's own real env must not leak in.
    for k in list(env.keys()):
        if (k.startswith("CLAUDE_OAUTH_TOKEN_") or k == "CLAUDE_CODE_OAUTH_TOKEN"
                or k.startswith("TELEGRAM_") or k in ("API_TOKEN", "AGENTS", "DEFAULT_CLI",
                "ACCOUNTS", "DEFAULT_ACCOUNT", "AGENT_CLIS", "DEFAULT_MODEL", "AGENT_MODELS", "AGENT_PROFILES", "AGENT_PROVIDERS",
                "PROVIDER_LOCAL_URL", "PROVIDER_LOCAL_MODEL", "PROVIDER_LOCAL_KIND",
                "DEFAULT_PORT", "AGENT_PORTS", "DEFAULT_EFFORT", "AGENT_EFFORTS",
                "OPENSHELL_GATEWAY_ENDPOINT", "OPENSHELL_SANDBOX_IMAGE", "OPENSHELL_GATEWAY_BEARER_TOKEN")):
            del env[k]

    ctx = {"tmpdir": tmpdir, "home_dir": home_dir, "pod": pod, "tenant": tenant, "env": env}
    yield ctx

    try:
        keys = r.keys(f"pod:{pod}:tenant:{tenant}:*") or []
        if keys:
            r.delete(*keys)
    except Exception:
        pass
    shutil.rmtree(tmpdir, ignore_errors=True)


def _run_setup(ctx: dict, extra_env: dict | None = None, timeout: float = 30) -> tuple[str, int]:
    env = dict(ctx["env"])
    env.update(extra_env or {})
    res = subprocess.run(
        [str(SETUP_SH), "--venv", sys.prefix, "--skip-install", "--skip-deps",
         "--no-daemons", "--non-interactive"],
        env=env, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL,
    )
    return res.stdout + res.stderr, res.returncode


def _read_persisted(ctx: dict, monkeypatch) -> dict:
    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    return read_tenant_env(ctx["tenant"])


@pytest.mark.parametrize("initial", [None, ""], ids=["missing", "empty"])
def test_host_setup_generates_private_api_token_without_telegram_and_keeps_it(noninteractive_env, monkeypatch, initial):
    ctx = noninteractive_env
    from services.tenant_config import tenant_env_path

    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    path = tenant_env_path(ctx["tenant"])
    if initial is not None:
        path.parent.mkdir(parents=True)
        path.write_text("API_TOKEN=\n")
        path.chmod(0o644)
    output, code = _run_setup(ctx)
    assert code == 0, output
    token = _read_persisted(ctx, monkeypatch)["API_TOKEN"]
    assert re.fullmatch(r"[0-9a-f]{64}", token)
    assert token not in output
    assert path.stat().st_mode & 0o777 == 0o600
    persisted = _read_persisted(ctx, monkeypatch)
    modules = enabled_daemon_modules(persisted)
    assert "api" in modules and "interoffice_relay" in modules
    assert "session" not in modules and "telegram_bot" not in modules
    second_output, second_code = _run_setup(ctx)
    assert second_code == 0, second_output
    assert _read_persisted(ctx, monkeypatch)["API_TOKEN"] == token
    assert token not in second_output


def test_non_interactive_reads_the_full_wizard_setting_set_from_env_and_persists_it(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "AGENTS": "alice,bob",
        "DEFAULT_CLI": "codex",
        "ACCOUNTS": "default,work",
        "DEFAULT_ACCOUNT": "work",
        "AGENT_CLIS": "alice=claude",
        # ⚠ must genuinely differ from DEFAULT_ACCOUNT=work -- "only
        # exceptions travel" (see setup.sh) correctly drops an entry that
        # matches the default, same as the interactive wizard would.
        "AGENT_PROFILES": "bob=default",
        "CLAUDE_OAUTH_TOKEN_DEFAULT": "test-tok-default",
        "CLAUDE_OAUTH_TOKEN_WORK": "test-tok-work",
        "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000",
        "PROVIDER_LOCAL_MODEL": "some-model",
        "PROVIDER_LOCAL_KIND": "vllm",
        "AGENT_PROVIDERS": "alice=local",
        "TELEGRAM_BOT_TOKEN": "fake-bot-token-env",
        "TELEGRAM_CHAT_ID": "555444333",
        "TELEGRAM_VOICE": "1",
    })
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    # Never printed even for this env-sourced, entirely-fake test token.
    assert "test-tok-default" not in output
    assert "test-tok-work" not in output

    persisted = _read_persisted(ctx, monkeypatch)
    assert persisted.get("AGENTS") == "alice,bob"
    assert persisted.get("DEFAULT_CLI") == "codex"
    assert persisted.get("ACCOUNTS") == "default,work"
    assert persisted.get("DEFAULT_ACCOUNT") == "work"
    assert persisted.get("AGENT_CLIS") == "alice=claude"
    assert persisted.get("AGENT_PROFILES") == "bob=default"
    assert persisted.get("CLAUDE_OAUTH_TOKEN_DEFAULT") == "test-tok-default"
    assert persisted.get("CLAUDE_OAUTH_TOKEN_WORK") == "test-tok-work"
    assert persisted.get("AGENT_PROVIDERS") == "alice=local"
    assert persisted.get("PROVIDER_LOCAL_URL") == "http://10.0.0.5:8000"
    assert persisted.get("PROVIDER_LOCAL_MODEL") == "some-model"
    assert persisted.get("PROVIDER_LOCAL_KIND") == "vllm"
    assert persisted.get("TELEGRAM_BOT_TOKEN") == "fake-bot-token-env"
    assert persisted.get("TELEGRAM_CHAT_ID") == "555444333"
    assert persisted.get("TELEGRAM_VOICE") == "1"
    assert persisted.get("API_TOKEN"), "an API_TOKEN should have been auto-generated"

    modules = enabled_daemon_modules(persisted)
    assert "api" in modules and "telegram_bot" in modules


def test_non_interactive_explicit_api_token_env_is_persisted_verbatim_not_regenerated(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "API_TOKEN": "caller-supplied-api-token",
    })
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    persisted = _read_persisted(ctx, monkeypatch)
    assert persisted.get("API_TOKEN") == "caller-supplied-api-token"


def test_non_interactive_this_run_converges_with_a_later_clean_shell_run(noninteractive_env, monkeypatch):
    # The exact bug the ticket described: run #1 exports Telegram config,
    # run #2 (a later "clean shell") exports nothing at all -- it must still
    # see the bot as configured, because run #1 persisted it, not just
    # handed it to its own daemon's live env.
    ctx = noninteractive_env
    output1, code1 = _run_setup(ctx, {
        "TELEGRAM_BOT_TOKEN": "fake-bot-token-run1",
        "TELEGRAM_CHAT_ID": "555444333",
    })
    assert code1 == 0, output1

    output2, code2 = _run_setup(ctx, {})  # a later, genuinely clean shell
    assert code2 == 0, output2
    assert "Telegram bot: enabled, chat id 555444333" in output2

    persisted = _read_persisted(ctx, monkeypatch)
    assert persisted.get("TELEGRAM_BOT_TOKEN") == "fake-bot-token-run1"
    assert persisted.get("TELEGRAM_CHAT_ID") == "555444333"


def test_non_interactive_precedence_env_wins_blank_keeps_persisted(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    # Run 1: persist DEFAULT_CLI=claude (the hardcoded default, with nothing
    # set in env yet).
    output1, code1 = _run_setup(ctx, {})
    assert code1 == 0, output1
    assert _read_persisted(ctx, monkeypatch).get("DEFAULT_CLI") == "claude"

    # Run 2: an explicit env var overrides the persisted value.
    output2, code2 = _run_setup(ctx, {"DEFAULT_CLI": "codex"})
    assert code2 == 0, output2
    assert _read_persisted(ctx, monkeypatch).get("DEFAULT_CLI") == "codex"

    # Run 3: env var unset again -- keeps what's now persisted ("codex"),
    # does not revert to the "claude" hardcoded default.
    output3, code3 = _run_setup(ctx, {})
    assert code3 == 0, output3
    assert _read_persisted(ctx, monkeypatch).get("DEFAULT_CLI") == "codex"


def test_non_interactive_partial_telegram_env_warns_and_persists_neither(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {"TELEGRAM_BOT_TOKEN": "fake-bot-token-only"})
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "Telegram Bot Token and Chat ID are required" in output

    persisted = _read_persisted(ctx, monkeypatch)
    assert "TELEGRAM_BOT_TOKEN" not in persisted
    assert "TELEGRAM_CHAT_ID" not in persisted
    assert persisted.get("API_TOKEN"), "API is enabled independently of Telegram"


def test_non_interactive_agy_with_non_default_account_env_falls_back_to_default(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "AGENTS": "worker1",
        "ACCOUNTS": "default,other",
        "AGENT_CLIS": "worker1=agy",
        "AGENT_PROFILES": "worker1=other",
    })
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "worker1 runs agy" in output
    assert "supports only one account" in output

    persisted = _read_persisted(ctx, monkeypatch)
    assert persisted.get("AGENT_CLIS") == "worker1=agy"
    # worker1's account exception must have been reset to default, not kept.
    assert "AGENT_PROFILES" not in persisted or "worker1" not in persisted.get("AGENT_PROFILES", "")


def test_non_interactive_names_which_settings_came_from_live_env(noninteractive_env, monkeypatch):
    # Not a guard -- purely informational, so a human running this by hand
    # can see what got pulled from their live shell. Names only, never a
    # value (including for the fake tokens this test itself sets).
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "DEFAULT_CLI": "codex",
        "API_TOKEN": "test-api-token-for-env-line",
    })
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "Persisting from live environment:" in output
    line = next(l for l in output.splitlines() if l.startswith("Persisting from live environment:"))
    assert "DEFAULT_CLI" in line
    assert "API_TOKEN" in line
    assert "test-api-token-for-env-line" not in output


def test_non_interactive_says_nothing_when_nothing_came_from_env(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {})
    assert code == 0, f"setup.sh exited {code}:\n{output}"
    assert "Persisting from live environment:" not in output


def test_non_interactive_env_line_omits_a_value_a_second_run_reuses_from_persisted_config(noninteractive_env, monkeypatch):
    # A value that's already persisted and simply gets re-read back (no live
    # env override this run) must not be reported as "from live environment"
    # -- only a genuine env override counts.
    ctx = noninteractive_env
    output1, code1 = _run_setup(ctx, {"DEFAULT_CLI": "codex"})
    assert code1 == 0, output1
    assert "DEFAULT_CLI" in next(
        l for l in output1.splitlines() if l.startswith("Persisting from live environment:")
    )

    output2, code2 = _run_setup(ctx, {})
    assert code2 == 0, output2
    assert "Persisting from live environment:" not in output2
    assert _read_persisted(ctx, monkeypatch).get("DEFAULT_CLI") == "codex"


# ── Malformed AGENT_CLIS/AGENT_PROFILES/AGENT_PROVIDERS ─────────────────────
# Real bug, reported live: a wrong separator (':' instead of '=') was
# silently indistinguishable from an absent entry -- "${pair%%=*}"/
# "${pair#*=}" against a pair with no '=' both evaluate to the whole
# malformed string, so it set a bogus map key that never matched any real
# agent, leaving the real agent with no override at all. For
# AGENT_PROVIDERS specifically, that meant a hire proceeded silently against
# the real vendor API instead of the local provider that was configured --
# caught by inspecting a pane, not by this script. No prior test fed a
# malformed override map at all.

def test_non_interactive_malformed_agent_providers_refuses_rather_than_ignoring(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "AGENTS": "worker1",
        "AGENT_PROVIDERS": "worker1:local",  # wrong separator
        "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000",
        "PROVIDER_LOCAL_MODEL": "some-model",
    })
    assert code != 0, f"stdout/stderr:\n{output}"
    assert "AGENT_PROVIDERS" in output
    assert "malformed" in output
    persisted = _read_persisted(ctx, monkeypatch)
    assert "AGENT_PROVIDERS" not in persisted


def test_non_interactive_malformed_agent_clis_refuses_rather_than_ignoring(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "AGENTS": "worker1",
        "AGENT_CLIS": "worker1:codex",  # wrong separator
    })
    assert code != 0, f"stdout/stderr:\n{output}"
    assert "AGENT_CLIS" in output
    assert "malformed" in output


def test_non_interactive_malformed_agent_profiles_refuses_rather_than_ignoring(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "AGENTS": "worker1",
        "ACCOUNTS": "default,backup",
        "AGENT_PROFILES": "worker1:backup",  # wrong separator
    })
    assert code != 0, f"stdout/stderr:\n{output}"
    assert "AGENT_PROFILES" in output
    assert "malformed" in output


def test_non_interactive_malformed_agent_providers_never_hires_the_agent_at_all(noninteractive_env, monkeypatch):
    # The actual money question: does a malformed override still let a hire
    # through (which would run the agent against the real vendor API)? Runs
    # the real daemon+hire flow, not --no-daemons.
    from core.registry import port_type

    ctx = noninteractive_env
    env = dict(ctx["env"])
    env.update({
        "AGENTS": "worker1",
        "AGENT_PROVIDERS": "worker1:local",  # wrong separator
        "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000",
        "PROVIDER_LOCAL_MODEL": "some-model",
    })
    # ⚠ Not --no-daemons, unlike every other test here -- the fix should
    # abort before section 6 ever starts a daemon, but this cleanup is
    # defensive in case that ever shifts: sweep run_dir for any pidfile a
    # daemon left behind, rather than assuming none did. See
    # hmesh-conventions memory on why a fixed name list isn't safe here.
    run_dir = Path(ctx["home_dir"]) / ".h-mesh" / "run" / ctx["tenant"]
    try:
        res = subprocess.run(
            [str(SETUP_SH), "--venv", sys.prefix, "--skip-install", "--skip-deps", "--non-interactive"],
            env=env, capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL,
        )
        output = res.stdout + res.stderr
        assert res.returncode != 0, f"stdout/stderr:\n{output}"

        r = redis.Redis.from_url(ctx["env"]["REDIS_URL"])
        assert port_type(r, pod=ctx["pod"], tenant=ctx["tenant"], agent="worker1") is None, (
            "a malformed AGENT_PROVIDERS entry must never let a hire through -- "
            f"worker1 was registered anyway. stdout/stderr:\n{output}"
        )
    finally:
        for pidfile in run_dir.glob("*.pid") if run_dir.is_dir() else []:
            try:
                os.kill(int(pidfile.read_text().strip()), 9)
            except (ValueError, OSError):
                pass


# ── grok / port / effort / OpenShell settings ───────────────────────────────


def _run_setup_ok(ctx, monkeypatch, extra_env):
    output, code = _run_setup(ctx, extra_env)
    assert code == 0, output
    return output, _read_persisted(ctx, monkeypatch)


def test_noninteractive_persists_grok_port_effort_and_per_agent_maps(noninteractive_env, monkeypatch):
    output, persisted = _run_setup_ok(noninteractive_env, monkeypatch, {
        "AGENTS": "alice,bob",
        "DEFAULT_CLI": "grok",
        "DEFAULT_PORT": "headless",
        "AGENT_PORTS": "bob=openshell",
        "DEFAULT_EFFORT": "medium",
        "AGENT_EFFORTS": "bob=high",
    })
    assert persisted["DEFAULT_CLI"] == "grok"
    assert persisted["DEFAULT_PORT"] == "headless"
    assert persisted["AGENT_PORTS"] == "bob=openshell"
    assert persisted["DEFAULT_EFFORT"] == "medium"
    assert persisted["AGENT_EFFORTS"] == "bob=high"


def test_noninteractive_defaults_to_tmux_and_persists_no_effort_or_openshell(noninteractive_env, monkeypatch):
    _, persisted = _run_setup_ok(noninteractive_env, monkeypatch, {"AGENTS": "alice"})
    assert persisted["DEFAULT_PORT"] == "tmux"
    for key in ("AGENT_PORTS", "DEFAULT_EFFORT", "AGENT_EFFORTS",
                "OPENSHELL_GATEWAY_ENDPOINT", "OPENSHELL_SANDBOX_IMAGE"):
        assert key not in persisted


def test_noninteractive_port_and_effort_survive_a_rerun_without_env(noninteractive_env, monkeypatch):
    _run_setup_ok(noninteractive_env, monkeypatch, {
        "AGENTS": "alice", "DEFAULT_PORT": "headless", "DEFAULT_EFFORT": "low",
        "AGENT_PORTS": "alice=openshell", "AGENT_EFFORTS": "alice=high",
    })
    _, persisted = _run_setup_ok(noninteractive_env, monkeypatch, {})
    assert persisted["DEFAULT_PORT"] == "headless"
    assert persisted["AGENT_PORTS"] == "alice=openshell"
    assert persisted["DEFAULT_EFFORT"] == "low"
    assert persisted["AGENT_EFFORTS"] == "alice=high"


def test_noninteractive_persists_openshell_settings_and_never_prints_the_bearer_token(noninteractive_env, monkeypatch):
    secret = "bearer-secret-value-123"
    output, persisted = _run_setup_ok(noninteractive_env, monkeypatch, {
        "AGENTS": "alice",
        "DEFAULT_PORT": "openshell",
        "OPENSHELL_GATEWAY_ENDPOINT": "https://gw.example:8443",
        "OPENSHELL_SANDBOX_IMAGE": "registry.example/sandbox:1",
        "OPENSHELL_GATEWAY_BEARER_TOKEN": secret,
    })
    assert persisted["OPENSHELL_GATEWAY_ENDPOINT"] == "https://gw.example:8443"
    assert persisted["OPENSHELL_SANDBOX_IMAGE"] == "registry.example/sandbox:1"
    assert secret not in output
    # the whole-config rewrite keeps the credential for a later clean-shell run
    assert persisted["OPENSHELL_GATEWAY_BEARER_TOKEN"] == secret
    output2, persisted2 = _run_setup_ok(noninteractive_env, monkeypatch, {})
    assert secret not in output2
    assert persisted2["OPENSHELL_GATEWAY_BEARER_TOKEN"] == secret


@pytest.mark.parametrize(
    ("extra", "needle"),
    [
        ({"DEFAULT_PORT": "bogus"}, "must be one of: tmux, headless, openshell"),
        ({"DEFAULT_PORT": "head less"}, "must be one of: tmux, headless, openshell"),
        ({"AGENT_PORTS": "alice=bogus"}, "must be one of: tmux, headless, openshell"),
        ({"AGENT_PORTS": "alice:headless"}, "AGENT_PORTS"),
        ({"AGENT_PORTS": "alice="}, "AGENT_PORTS"),
        ({"DEFAULT_EFFORT": "very high"}, "effort must not contain whitespace or commas"),
        ({"DEFAULT_EFFORT": "high,low"}, "effort must not contain whitespace or commas"),
        ({"AGENT_EFFORTS": "alice=very-high now"}, "AGENT_EFFORTS"),
        ({"AGENT_EFFORTS": "alice:high"}, "AGENT_EFFORTS"),
    ],
    ids=["port-unknown", "port-space", "agent-port-unknown", "agent-port-separator",
         "agent-port-empty", "effort-space", "effort-comma", "agent-effort-space", "agent-effort-separator"],
)
def test_noninteractive_rejects_malformed_port_and_effort(noninteractive_env, monkeypatch, extra, needle):
    output, code = _run_setup(noninteractive_env, {"AGENTS": "alice", **extra})
    assert code != 0, output
    assert needle in output
    from services.tenant_config import tenant_env_path
    monkeypatch.setenv("H_MESH_STATE_DIR", noninteractive_env["env"]["H_MESH_STATE_DIR"])
    assert not tenant_env_path(noninteractive_env["tenant"]).exists(), "nothing may be persisted on rejection"


def test_noninteractive_refuses_a_provider_binding_without_an_endpoint(noninteractive_env, monkeypatch):
    # Dropping the binding would hire the agent as if it had no provider
    # override -- i.e. against the vendor. Refuse before writing anything.
    output, code = _run_setup(noninteractive_env, {"AGENTS": "worker", "AGENT_PROVIDERS": "worker=local"})
    assert code != 0, output
    assert "AGENT_PROVIDERS" in output and "PROVIDER_LOCAL_URL" in output
    from services.tenant_config import tenant_env_path
    monkeypatch.setenv("H_MESH_STATE_DIR", noninteractive_env["env"]["H_MESH_STATE_DIR"])
    assert not tenant_env_path(noninteractive_env["tenant"]).exists()


def test_noninteractive_refuses_a_binding_to_a_provider_other_than_the_configured_one(noninteractive_env, monkeypatch):
    # PROVIDER_LOCAL_URL exists, but the binding names office-gpu, whose
    # endpoint was never configured: refuse rather than persist and hire it.
    output, code = _run_setup(noninteractive_env, {
        "AGENTS": "worker", "DEFAULT_PORT": "headless",
        "AGENT_PROVIDERS": "worker=office-gpu",
        "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000",
    })
    assert code != 0, output
    assert "worker=office-gpu" in output and "office-gpu" in output
    from services.tenant_config import tenant_env_path
    monkeypatch.setenv("H_MESH_STATE_DIR", noninteractive_env["env"]["H_MESH_STATE_DIR"])
    assert not tenant_env_path(noninteractive_env["tenant"]).exists()


def test_noninteractive_accepts_a_binding_to_the_named_provider(noninteractive_env, monkeypatch):
    output, code = _run_setup(noninteractive_env, {
        "AGENTS": "worker", "AGENT_PROVIDERS": "worker=office-gpu",
        "PROVIDER_NAME": "office-gpu", "PROVIDER_OFFICE_GPU_URL": "http://10.0.0.5:8000",
    })
    assert code == 0, output
    persisted = _read_persisted(noninteractive_env, monkeypatch)
    assert persisted["AGENT_PROVIDERS"] == "worker=office-gpu"
    assert persisted["PROVIDER_OFFICE_GPU_URL"] == "http://10.0.0.5:8000"


# ── Register-only local provider (#66) ──────────────────────────────────────

def test_non_interactive_registers_a_provider_with_no_agent_bindings(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    output, code = _run_setup(ctx, {
        "AGENTS": "alice,bob",
        "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000",
        "PROVIDER_LOCAL_MODEL": "some-model",
        "PROVIDER_LOCAL_TOKEN": "register-only-token",
    })
    assert code == 0, output
    assert "register-only-token" not in output
    persisted = _read_persisted(ctx, monkeypatch)
    assert persisted.get("PROVIDER_NAME") == "local"
    assert persisted.get("PROVIDER_LOCAL_URL") == "http://10.0.0.5:8000"
    assert persisted.get("PROVIDER_LOCAL_MODEL") == "some-model"
    assert persisted.get("PROVIDER_LOCAL_TOKEN") == "register-only-token"
    assert "AGENT_PROVIDERS" not in persisted      # nobody is bound to it yet

    # visible to `h-mesh-office providers` through the tenant config, no daemon env needed
    from lib import provider_config
    monkeypatch.delenv("PROVIDER_LOCAL_URL", raising=False)
    assert [p["name"] for p in provider_config.list_providers(ctx["tenant"])] == ["local"]


def test_setup_clears_only_the_stale_runtime_override_of_the_provider_it_wrote(noninteractive_env, monkeypatch):
    from lib import provider_config
    ctx = noninteractive_env
    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    tenant = ctx["tenant"]
    provider_config.add_provider(tenant, "local", "http://stale-override:1", "stale")
    provider_config.add_provider(tenant, "extra", "http://extra:1", "m")
    output, code = _run_setup(ctx, {
        "AGENTS": "alice",
        "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000", "PROVIDER_LOCAL_MODEL": "fresh",
    })
    assert code == 0, output
    monkeypatch.delenv("PROVIDER_LOCAL_URL", raising=False)
    assert provider_config.resolve_provider(tenant, "local")["url"] == "http://10.0.0.5:8000"
    assert provider_config.resolve_provider(tenant, "extra")["url"] == "http://extra:1"


def test_setup_aborts_before_hiring_when_the_runtime_override_cannot_be_cleared(noninteractive_env, monkeypatch):
    from lib import provider_config
    ctx = noninteractive_env
    monkeypatch.setenv("H_MESH_STATE_DIR", ctx["env"]["H_MESH_STATE_DIR"])
    store = provider_config.store_path(ctx["tenant"])
    store.parent.mkdir(parents=True)
    store.write_text("{corrupt")                     # clear-override must fail on this
    output, code = _run_setup(ctx, {
        "AGENTS": "alice",
        "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000", "PROVIDER_LOCAL_MODEL": "fresh",
    })
    assert code != 0
    assert "could not clear the runtime override for provider 'local'" in output
    assert "nothing was hired" in output
    assert store.read_text() == "{corrupt"
    # the base config was written first, so the failure never leaves the override cleared but the base missing
    assert _read_persisted(ctx, monkeypatch).get("PROVIDER_LOCAL_URL") == "http://10.0.0.5:8000"


def test_bound_to_none_clears_the_persisted_bindings_and_survives_a_restart(noninteractive_env, monkeypatch):
    ctx = noninteractive_env
    provider = {"AGENTS": "alice,bob", "PROVIDER_LOCAL_URL": "http://10.0.0.5:8000",
                "PROVIDER_LOCAL_MODEL": "m"}
    output, code = _run_setup(ctx, {**provider, "AGENT_PROVIDERS": "alice=local,bob=local"})
    assert code == 0, output
    assert _read_persisted(ctx, monkeypatch).get("AGENT_PROVIDERS") == "alice=local,bob=local"
    # bootstrap.sh now writes AGENT_PROVIDERS=none into the container's .env
    output, code = _run_setup(ctx, {**provider, "AGENT_PROVIDERS": "none"})
    assert code == 0, output
    persisted = _read_persisted(ctx, monkeypatch)
    assert "AGENT_PROVIDERS" not in persisted and persisted["PROVIDER_LOCAL_URL"] == "http://10.0.0.5:8000"
    # a restart re-runs setup with the same .env, and also with nothing at all
    for extra in ({**provider, "AGENT_PROVIDERS": "NONE"}, {}):
        output, code = _run_setup(ctx, extra)
        assert code == 0, output
        persisted = _read_persisted(ctx, monkeypatch)
        assert "AGENT_PROVIDERS" not in persisted, extra
        assert persisted["PROVIDER_LOCAL_URL"] == "http://10.0.0.5:8000"


@pytest.mark.parametrize("initial_mode", ["classic", "headless"])
def test_bootstrap_explicit_disable_clears_retained_tenant_volume_telegram(
    noninteractive_env, tmp_path, monkeypatch, initial_mode
):
    from test_container_bootstrap import _bootstrap_wizard, _env_with_fake_docker, _fake_docker

    ctx = noninteractive_env
    _fake_docker(tmp_path, tmp_path / "docker.log")
    env_file = tmp_path / ".env"
    boot_env = _env_with_fake_docker(tmp_path)
    boot_env["H_MESH_ALLOW_PLAINTEXT"] = "1"
    pre_tg = [""] * 10

    # 1. Enable Telegram in bootstrap.sh and persist it into the retained tenant state volume
    # via setup.sh --non-interactive (matching container entrypoint.sh).
    if initial_mode == "headless":
        tg_answers = ["y", "tg-retained-tok", "123, -55", "y"]
    else:
        tg_answers = ["y", "tg-retained-tok", "123", "n", "n"]
    out_en, code_en = _bootstrap_wizard(env_file, boot_env, [*pre_tg, *tg_answers])
    assert code_en == 0, out_en

    def _parse_env_file(path: Path) -> dict[str, str]:
        parsed: dict[str, str] = {}
        for line in path.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                parsed[k] = v
        return parsed

    initial_env = _parse_env_file(env_file)
    initial_env["AGENTS"] = "alice,bob"
    out_setup1, code_setup1 = _run_setup(ctx, {
        k: v for k, v in initial_env.items() if k not in ("POD", "TENANT")
    })
    assert code_setup1 == 0, out_setup1
    persisted1 = _read_persisted(ctx, monkeypatch)
    assert persisted1.get("TELEGRAM_BOT_TOKEN") == "tg-retained-tok"
    assert persisted1.get("API_TOKEN")
    api_token = persisted1["API_TOKEN"]
    if initial_mode == "headless":
        assert persisted1.get("TELEGRAM_MODE") == "headless"
        assert "telegram_headless" in enabled_daemon_modules(persisted1)
    else:
        assert "telegram_bot" in enabled_daemon_modules(persisted1)

    # 2. Explicitly disable Telegram ('n') in container/bootstrap.sh -> writes TELEGRAM_MODE=off.
    out_dis, code_dis = _bootstrap_wizard(env_file, boot_env, [*pre_tg, "n"])
    assert code_dis == 0, out_dis
    disabled_env = _parse_env_file(env_file)
    assert disabled_env.get("TELEGRAM_MODE") == "off"
    assert "TELEGRAM_BOT_TOKEN" not in disabled_env
    assert "TELEGRAM_CHAT_ID" not in disabled_env

    # 3. Simulate container recreate: run setup.sh --non-interactive with the generated .env
    # against the SAME retained tenant state volume. Telegram must be cleared, not resurrected.
    out_setup2, code_setup2 = _run_setup(ctx, {
        k: v for k, v in disabled_env.items() if k not in ("POD", "TENANT")
    })
    assert code_setup2 == 0, out_setup2
    assert "Telegram bot: not enabled" in out_setup2
    persisted2 = _read_persisted(ctx, monkeypatch)
    for key in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "TELEGRAM_MODE", "TELEGRAM_VOICE"):
        assert key not in persisted2
    assert persisted2.get("API_TOKEN") == api_token
    assert persisted2.get("AGENTS") == disabled_env["AGENTS"]
    modules = enabled_daemon_modules(persisted2)
    assert "api" in modules
    assert "telegram_bot" not in modules
    assert "session" not in modules
    assert "telegram_headless" not in modules
