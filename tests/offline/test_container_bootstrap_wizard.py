"""container/bootstrap.sh's interactive wizard -- the OAuth-token/Telegram
prompts and banner added in ticket b87f9f0a, driven through a real pty the
same way tests/test_setup_wizard.py drives setup.sh's own host wizard (a
piped/redirected stdin is never a tty, so `[ -t 0 ]` would never see this
code path at all otherwise). No real docker or Redis needed: this exercises
only the prompt/upsert-into-env-file logic, which runs entirely before
bootstrap.sh ever calls `docker compose up` -- a fake `docker` on PATH (same
technique tests/test_container_bootstrap.py already uses) stands in for it.
"""

import os
import pty
import select
import subprocess
import time
from pathlib import Path

import pytest

from _tls_test_material import tls_host_uid

REPO_ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP = REPO_ROOT / "container" / "bootstrap.sh"


def _fake_docker(bin_dir: Path) -> None:
    docker = bin_dir / "docker"
    docker.write_text("#!/usr/bin/env bash\nexit 0\n")
    docker.chmod(0o755)


def _run_wizard(args: list[str], env: dict, answers: list[str], timeout: float = 15) -> tuple[str, int]:
    master, slave = pty.openpty()
    proc = subprocess.Popen(
        ["bash", str(BOOTSTRAP), *args],
        stdin=slave, stdout=slave, stderr=slave, env=env,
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
            if chunk.rstrip().endswith(b":") and answer_idx < len(answers):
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


def _env(bin_dir: Path) -> dict:
    env = dict(os.environ)
    env["PATH"] = f"{bin_dir}:{env['PATH']}"
    env.pop("ACCOUNTS", None)
    env.pop("DEFAULT_ACCOUNT", None)
    for key in list(env):
        if (key.startswith(("CLAUDE_OAUTH_TOKEN_", "TELEGRAM_", "PROVIDER_"))
                or key in ("CLAUDE_CODE_OAUTH_TOKEN", "API_TOKEN", "API_TLS_CERT",
                           "API_TLS_KEY", "H_MESH_ALLOW_PLAINTEXT", "H_MESH_CA_CERT",
                           "SESSION_TLS_CERT", "SESSION_TLS_KEY", "H_MESH_TLS_DIR",
                           "H_MESH_OFFICE_NETWORK", "H_MESH_OFFICE_ALIAS", "OFFICE_NETWORK",
                           "AGENT_PROVIDERS", "DEFAULT_PORT", "OPENSHELL_GATEWAY_ENDPOINT",
                           "OPENSHELL_SANDBOX_IMAGE", "OPENSHELL_GATEWAY_BEARER_TOKEN")):
            del env[key]
    return env


def _env_file_text(path: Path) -> str:
    return path.read_text() if path.exists() else ""


def _with_defaults(answers: list[str]) -> list[str]:
    """Accept default agent mode, default office network, default port publishing, default single account, and no local provider."""
    return [*answers[:2], "", "", "", "", "", "", answers[2], "", *answers[3:]]


def test_banner_prints_at_a_real_terminal(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # agents, cli, oauth, telegram(no)
        answers=_with_defaults(["", "", "", "n", "", "y"]),
    )
    assert code == 0, output
    assert "H-MESH" in output
    assert "agentic office framework" in output


def test_oauth_token_answer_is_persisted(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults(["", "", "tok-abc123", "n", "", "y"]),
    )
    assert code == 0, output
    assert "CLAUDE_OAUTH_TOKEN_DEFAULT=tok-abc123" in _env_file_text(env_file)


def test_blank_oauth_token_answer_is_not_persisted_at_all(tmp_path):
    """'blank to log in interactively later' must not write an empty
    CLAUDE_OAUTH_TOKEN_DEFAULT= line -- absent means unconfigured, not
    configured-as-empty (same distinction write_tenant_env's own docstring
    draws for the host wizard's persisted config)."""
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults(["", "", "", "n", "", "y"]),
    )
    assert code == 0, output
    assert "CLAUDE_OAUTH_TOKEN_DEFAULT" not in _env_file_text(env_file)


def test_rerun_keeps_existing_oauth_token_when_answer_is_blank(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    env_file.write_text("POD=testpod\nTENANT=testtenant\nCLAUDE_OAUTH_TOKEN_DEFAULT=already-set\n")

    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults(["", "", "", "n", "", "y"]),
    )
    assert code == 0, output
    assert "CLAUDE_OAUTH_TOKEN_DEFAULT=already-set" in _env_file_text(env_file)
    assert "[keep existing]" in output


def test_telegram_yes_with_both_values_persists_all_three(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # ..., headless=n (default), voice=n, TLS cert path=blank, explicit plaintext=yes
        answers=_with_defaults(["", "", "", "y", "tg-token-xyz", "12345", "", "n", "", "y"]),
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "TELEGRAM_BOT_TOKEN=tg-token-xyz" in text
    assert "TELEGRAM_CHAT_ID=12345" in text
    assert "TELEGRAM_MODE=classic" in text
    assert "TELEGRAM_VOICE=0" in text


def test_enabling_telegram_forces_a_plaintext_or_tls_decision(tmp_path):
    """A guided install resolves API transport even with Telegram enabled;
    selecting plaintext requires explicit consent, not just a blank cert."""
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults(["", "", "", "y", "tg-token-xyz", "12345", "", "n", "", "y"]),  # blank cert + explicit yes = plaintext
    )
    assert code == 0, output
    assert "H_MESH_ALLOW_PLAINTEXT=1" in _env_file_text(env_file)
    assert "TLS certificate HOST path (blank for plaintext; you will be asked to confirm):" in output
    assert "unencrypted" in output


def test_telegram_with_a_real_cert_path_persists_cert_and_key_not_plaintext(tmp_path, tls_host_uid):
    from _tls_test_material import certificate_pair
    cert, key = certificate_pair(tmp_path)
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults([
            "", "", "", "y", "tg-token-xyz", "12345", "", "n",
            str(cert), str(key), "",
        ]),
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "API_TLS_CERT=/run/h-mesh/tls/api.crt" in text
    assert "API_TLS_KEY=/run/h-mesh/tls/api.key" in text
    assert "H_MESH_ALLOW_PLAINTEXT" not in text


def test_a_cert_path_with_no_key_is_a_hard_error_before_persisting_anything(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults(["", "", "", "y", "tg-token-xyz", "12345", "", "n", "/home/ubuntu/tlscerts/tls.crt", ""]),
    )
    assert code != 0
    text = _env_file_text(env_file)
    assert "API_TLS_CERT" not in text
    assert "H_MESH_ALLOW_PLAINTEXT" not in text


def test_rerun_with_existing_plaintext_choice_does_not_reprompt(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    env_file.write_text(
        "POD=testpod\nTENANT=testtenant\n"
        "TELEGRAM_BOT_TOKEN=already-set\nTELEGRAM_CHAT_ID=99999\n"
        "H_MESH_ALLOW_PLAINTEXT=1\n"
    )
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # oauth blank, telegram=y, both prompts show "[keep existing]" so
        # blank keeps them, headless=n (default), voice -- no TLS/plaintext answer supplied at all
        answers=_with_defaults(["", "", "", "y", "", "", "", "n"]),
    )
    assert code == 0, output
    assert "H_MESH_ALLOW_PLAINTEXT=1" in _env_file_text(env_file)
    assert "Telegram turns on the API and session doors" not in output


def test_telegram_partial_pair_is_not_persisted(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # telegram=y, token given, chat id left blank
        answers=_with_defaults(["", "", "", "y", "tg-token-xyz", "", "", "y"]),
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "TELEGRAM_BOT_TOKEN" not in text
    assert "TELEGRAM_CHAT_ID" not in text
    assert "required" in output


def test_telegram_declined_prompts_nothing_further(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults(["", "", "", "", "", "y"]),  # blank telegram answer = No, same as setup.sh's own default
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "TELEGRAM_BOT_TOKEN" not in text
    assert "TELEGRAM_CHAT_ID" not in text


def test_non_interactive_never_prompts_for_oauth_or_telegram(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    proc = subprocess.run(
        [
            "bash", str(BOOTSTRAP),
            "--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file),
            "--non-interactive",
        ],
        env=_env(tmp_path),
        capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
    )
    assert proc.returncode == 0, f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
    text = _env_file_text(env_file)
    assert "CLAUDE_OAUTH_TOKEN_DEFAULT" not in text
    assert "TELEGRAM_BOT_TOKEN" not in text
    assert "ACCOUNTS=default" in text
    assert "DEFAULT_ACCOUNT=default" in text


def test_port_prompt_accepts_custom_ports(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # agents, cli, office net=none, bind=yes, api, session, single account, oauth, local provider=no, telegram=no
        answers=["", "", "", "", "y", "18080", "18081", "", "", "", "n", "", "y"],
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "H_MESH_BIND_PORTS=1" in text
    assert "API_PORT=18080" in text
    assert "SESSION_PORT=18081" in text


def test_port_prompt_can_disable_host_publishing(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # agents, cli, office net=none, bind=no (no port prompts), single account, oauth, local provider=no, telegram=no (no TLS prompt when unreachable)
        answers=["", "", "", "", "n", "", "", "", "n"],
    )
    assert code == 0, output
    assert "H_MESH_BIND_PORTS=0" in _env_file_text(env_file)
    assert "Host ports:   not published" in output
    assert "TLS certificate HOST path" not in output
    assert "no office network or published host port" in (tmp_path / "SUMMARY.md").read_text()


def test_multiple_accounts_and_oauth_tokens_are_persisted(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # agents, cli, office net=none, bind=yes, api, session, multi=yes, count, account names/tokens, default, local provider=no, telegram=no
        answers=["", "", "", "", "", "", "", "y", "2", "", "tok-default", "backup", "tok-backup", "backup", "", "n", "", "y"],
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "ACCOUNTS=default,backup" in text
    assert "DEFAULT_ACCOUNT=backup" in text
    assert "CLAUDE_OAUTH_TOKEN_DEFAULT=tok-default" in text
    assert "CLAUDE_OAUTH_TOKEN_BACKUP=tok-backup" in text
    assert "OAuth tokens: 2/2 configured" in output


def test_multiple_account_rerun_keeps_existing_names_and_tokens(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    env_file.write_text(
        "POD=testpod\nTENANT=testtenant\nACCOUNTS=default,backup\n"
        "DEFAULT_ACCOUNT=default\nCLAUDE_OAUTH_TOKEN_DEFAULT=one\n"
        "CLAUDE_OAUTH_TOKEN_BACKUP=two\n"
    )
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        # agents, cli, office net=none, bind=yes, api, session, multi=yes, keep count/names/tokens/default, local provider=no, telegram=no
        answers=["", "", "", "", "", "", "", "y", "", "", "", "", "", "", "", "n", "", "y"],
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "ACCOUNTS=default,backup" in text
    assert "CLAUDE_OAUTH_TOKEN_DEFAULT=one" in text
    assert "CLAUDE_OAUTH_TOKEN_BACKUP=two" in text
    assert output.count("[keep existing]") == 2


def test_local_provider_interactive_and_noninteractive_and_rerun(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    # Interactive: agents=architect,worker, cli=claude, office net=none, bind=no, single account, oauth=blank,
    # local provider=yes, url=http://10.0.0.5:8000/v1/, model=nemotron-30b, agents="", token="secret-prov-tok", telegram=no
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=[
            "architect,worker", "", "", "", "n", "", "",
            "y", "http://10.0.0.5:8000/v1/", "nemotron-30b", "", "secret-prov-tok",
            "n",
        ],
    )
    assert code == 0, output
    assert "Point any agent at a local model provider? [y/N]:" in output
    text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=http://10.0.0.5:8000" in text
    assert "PROVIDER_LOCAL_MODEL=nemotron-30b" in text
    assert "AGENT_PROVIDERS=architect=local,worker=local" in text
    assert "PROVIDER_LOCAL_TOKEN=secret-prov-tok" in text
    assert "secret-prov-tok" not in output
    assert "token: configured" in output
    summary = (tmp_path / "SUMMARY.md").read_text()
    assert "nemotron-30b @ http://10.0.0.5:8000 (agents: architect=local,worker=local; token: configured)" in summary
    assert "secret-prov-tok" not in summary

    # Rerun when a provider is already configured asks "Keep it? [Y/n]:"; blank keeps existing settings.
    output_rerun, code_rerun = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=["", "", "", "", "", "", "", "", "n"],
    )
    assert code_rerun == 0, output_rerun
    assert "A local model provider is already configured (http://10.0.0.5:8000, nemotron-30b). Keep it? [Y/n]:" in output_rerun
    rerun_text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=http://10.0.0.5:8000" in rerun_text
    assert "PROVIDER_LOCAL_MODEL=nemotron-30b" in rerun_text
    assert "AGENT_PROVIDERS=architect=local,worker=local" in rerun_text
    assert "PROVIDER_LOCAL_TOKEN=secret-prov-tok" in rerun_text
    assert "secret-prov-tok" not in output_rerun

    # Answering 'n' to "Keep it? [Y/n]:" on rerun removes the provider (same effect as --no-provider).
    output_remove, code_remove = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=["", "", "", "", "", "", "", "n", "n"],
    )
    assert code_remove == 0, output_remove
    assert "A local model provider is already configured (http://10.0.0.5:8000, nemotron-30b). Keep it? [Y/n]:" in output_remove
    removed_text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=" not in removed_text
    assert "PROVIDER_LOCAL_MODEL=" not in removed_text
    assert "PROVIDER_LOCAL_TOKEN=" not in removed_text
    assert "AGENT_PROVIDERS=" not in removed_text

    # Non-interactive --provider-url / --provider-model / --provider-agents writes them before compose up.
    proc_set = subprocess.run(
        [
            "bash", str(BOOTSTRAP),
            "--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file),
            "--agents", "architect,worker",
            "--provider-url", "http://172.16.0.11:8000/v1",
            "--provider-model", "nemotron-3.5",
            "--provider-agents", "worker",
            "--non-interactive",
        ],
        env=_env(tmp_path), capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
    )
    assert proc_set.returncode == 0, proc_set.stderr
    set_text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=http://172.16.0.11:8000" in set_text
    assert "PROVIDER_LOCAL_MODEL=nemotron-3.5" in set_text
    assert "AGENT_PROVIDERS=worker=local" in set_text
    assert "token: not set" in proc_set.stdout

    # Non-interactive --no-provider also clears the provider settings.
    proc_clear = subprocess.run(
        [
            "bash", str(BOOTSTRAP),
            "--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file),
            "--no-provider", "--non-interactive",
        ],
        env=_env(tmp_path), capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
    )
    assert proc_clear.returncode == 0, proc_clear.stderr
    cleared = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=" not in cleared
    assert "PROVIDER_LOCAL_MODEL=" not in cleared
    assert "PROVIDER_LOCAL_TOKEN=" not in cleared
    assert "AGENT_PROVIDERS=" not in cleared


def test_wizard_default_mode_is_tmux_and_never_asks_about_openshell(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=_with_defaults(["", "", "", "n", "", "y"]),
    )
    assert code == 0, output
    assert "Default agent mode (tmux/headless/openshell) [tmux]:" in output
    assert "OpenShell gateway endpoint" not in output
    assert "DEFAULT_PORT=tmux" in _env_file_text(env_file)


def test_wizard_grok_and_headless_are_accepted_without_openshell_prompts(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    answers = _with_defaults(["", "grok", "", "n", "", "y"])
    answers[2] = "headless"  # default agent mode follows the CLI prompt
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path), answers=answers,
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "DEFAULT_CLI=grok" in text and "DEFAULT_PORT=headless" in text
    assert "OpenShell gateway endpoint" not in output
    assert "OPENSHELL_" not in text


def test_wizard_openshell_mode_prompts_for_gateway_and_image_and_persists_them(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    answers = _with_defaults(["", "", "", "n", "", "y"])
    # CLI blank, mode=openshell, then the two OpenShell prompts, then the rest
    answers[2:3] = ["openshell", "https://gw.example:8443", "registry.example/sandbox:1"]
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path), answers=answers,
    )
    assert code == 0, output
    text = _env_file_text(env_file)
    assert "DEFAULT_PORT=openshell" in text
    assert "OPENSHELL_GATEWAY_ENDPOINT=https://gw.example:8443" in text
    assert "OPENSHELL_SANDBOX_IMAGE=registry.example/sandbox:1" in text
    summary = (tmp_path / "SUMMARY.md").read_text()
    assert "gateway https://gw.example:8443, image registry.example/sandbox:1" in summary


def _bootstrap(tmp_path, env_file, *args, extra_env=None):
    env = _env(tmp_path)
    env.update(extra_env or {})
    return subprocess.run(
        ["bash", str(BOOTSTRAP), "--pod", "testpod", "--tenant", "testtenant",
         "--env-file", str(env_file), "--agents", "architect,worker", *args, "--non-interactive"],
        env=env, capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
    )


@pytest.mark.parametrize("how", ["flag", "env", "uppercase"])
def test_register_only_provider_non_interactive_binds_no_agent(tmp_path, how):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    args = ["--provider-url", "http://10.0.0.5:8000/v1", "--provider-model", "m1"]
    extra = {"PROVIDER_LOCAL_TOKEN": "reg-only-secret"}
    if how == "env":
        extra["AGENT_PROVIDERS"] = "none"
    else:
        args += ["--provider-agents", "NONE" if how == "uppercase" else "none"]
    proc = _bootstrap(tmp_path, env_file, *args, extra_env=extra)
    assert proc.returncode == 0, proc.stderr
    text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=http://10.0.0.5:8000" in text
    assert "PROVIDER_LOCAL_MODEL=m1" in text
    assert "PROVIDER_LOCAL_TOKEN=reg-only-secret" in text
    assert "AGENT_PROVIDERS=none" in text           # explicit, so a restart cannot revive old bindings
    assert "agents: none; token: configured" in proc.stdout
    assert "reg-only-secret" not in proc.stdout + proc.stderr


def test_register_only_provider_survives_reruns_without_auto_binding_every_agent(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    first = _bootstrap(tmp_path, env_file, "--provider-url", "http://10.0.0.5:8000",
                       "--provider-model", "m1", "--provider-agents", "none")
    assert first.returncode == 0, first.stderr
    rerun = _bootstrap(tmp_path, env_file)               # no provider flags at all
    assert rerun.returncode == 0, rerun.stderr
    text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=http://10.0.0.5:8000" in text and "PROVIDER_LOCAL_MODEL=m1" in text
    assert "AGENT_PROVIDERS=none" in text
    # binding agents later is still explicit
    bound = _bootstrap(tmp_path, env_file, "--provider-url", "http://10.0.0.5:8000",
                       "--provider-model", "m1", "--provider-agents", "worker")
    assert bound.returncode == 0, bound.stderr
    assert "AGENT_PROVIDERS=worker=local" in _env_file_text(env_file)
    # and going back to register-only clears the bindings but keeps the endpoint
    unbound = _bootstrap(tmp_path, env_file, "--provider-url", "http://10.0.0.5:8000",
                         "--provider-model", "m1", "--provider-agents", "none")
    assert unbound.returncode == 0, unbound.stderr
    text = _env_file_text(env_file)
    assert "AGENT_PROVIDERS=none" in text and "AGENT_PROVIDERS=worker" not in text
    assert "PROVIDER_LOCAL_URL=http://10.0.0.5:8000" in text


def test_a_new_provider_without_an_agent_choice_still_binds_every_agent(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    proc = _bootstrap(tmp_path, env_file, "--provider-url", "http://10.0.0.5:8000",
                      "--provider-model", "m1")
    assert proc.returncode == 0, proc.stderr
    assert "AGENT_PROVIDERS=architect=local,worker=local" in _env_file_text(env_file)


def test_register_only_provider_interactive_and_kept_on_rerun(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    output, code = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=[
            "architect,worker", "", "", "", "n", "", "",
            "y", "http://10.0.0.5:8000", "m1", "none", "",
            "n",
        ],
    )
    assert code == 0, output
    assert "'none' to only register it" in output
    text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=http://10.0.0.5:8000" in text
    assert "AGENT_PROVIDERS=none" in text

    output_rerun, code_rerun = _run_wizard(
        ["--pod", "testpod", "--tenant", "testtenant", "--env-file", str(env_file)],
        env=_env(tmp_path),
        answers=["", "", "", "", "", "", "", "", "n"],
    )
    assert code_rerun == 0, output_rerun
    assert "Keep it? [Y/n]:" in output_rerun
    rerun_text = _env_file_text(env_file)
    assert "PROVIDER_LOCAL_URL=http://10.0.0.5:8000" in rerun_text
    assert "AGENT_PROVIDERS=none" in rerun_text


def test_bound_to_none_writes_an_explicit_clear_and_keeps_it_across_reruns(tmp_path):
    _fake_docker(tmp_path)
    env_file = tmp_path / "office.env"
    bound = _bootstrap(tmp_path, env_file, "--provider-url", "http://10.0.0.5:8000",
                       "--provider-model", "m1", "--provider-agents", "architect,worker")
    assert bound.returncode == 0, bound.stderr
    assert "AGENT_PROVIDERS=architect=local,worker=local" in _env_file_text(env_file)
    cleared = _bootstrap(tmp_path, env_file, "--provider-url", "http://10.0.0.5:8000",
                         "--provider-model", "m1", "--provider-agents", "none")
    assert cleared.returncode == 0, cleared.stderr
    for _ in range(2):                                    # and across restarts of the wizard
        text = _env_file_text(env_file)
        assert text.count("AGENT_PROVIDERS=") == 1 and "AGENT_PROVIDERS=none" in text
        assert "=local" not in text
        again = _bootstrap(tmp_path, env_file)
        assert again.returncode == 0, again.stderr
