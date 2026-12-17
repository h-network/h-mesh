"""#75: the recorded walkthrough, its recorder, the Grok badge and the README demo section."""

import os
import re
import stat
import subprocess
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WALKTHROUGH = REPO_ROOT / "docs" / "demo" / "walkthrough.sh"
RECORDER = REPO_ROOT / "docs" / "demo" / "record_demo.sh"
BADGE = REPO_ROOT / "docs" / "assets" / "badges" / "agents.svg"
BANNER_SVG = REPO_ROOT / "docs" / "assets" / "banner.svg"
README = REPO_ROOT / "README.md"
DEMO_README = REPO_ROOT / "docs" / "demo" / "README.md"

PROVIDER = {"DEMO_PROVIDER": "gpu", "DEMO_PROVIDER_URL": "http://10.0.0.5:8000",
            "DEMO_PROVIDER_MODEL": "qwen"}
BLUE = "\x1b[1;34m"
YELLOW = "\x1b[1;33m"
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _env(**extra):
    # A clean shell: nothing of the live office this suite may be running from.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("DEMO_", "AGENT_", "POD", "TENANT", "TMUX_SESSION", "TMUX_SOCKET",
                                "H_MESH_RUN_DIR", "REDIS_URL"))}
    env.update(extra)
    return env


def _dry_run(**extra):
    proc = subprocess.run([str(WALKTHROUGH), "--dry-run"], env=_env(DEMO_PAUSE="0", **extra),
                          capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL)
    assert proc.returncode == 0, proc.stderr
    return proc.stdout


def _commands(output):
    """The yellow command lines, in order, without colour or the `$ ` prompt."""
    return [ANSI.sub("", line)[2:] for line in output.splitlines() if line.startswith(YELLOW)]


@pytest.mark.parametrize("script", [WALKTHROUGH, RECORDER], ids=["walkthrough", "record_demo"])
def test_scripts_are_executable_strict_and_syntactically_valid(script):
    assert script.stat().st_mode & stat.S_IXUSR
    assert "set -euo pipefail" in script.read_text()
    assert subprocess.run(["bash", "-n", str(script)], capture_output=True).returncode == 0


def test_dry_run_prints_the_hero_banner_from_the_repo_art():
    out = _dry_run()
    art = re.findall(r'xml:space="preserve">(.*?)</text>', BANNER_SVG.read_text())
    for row in art:
        assert row.strip() in out, row
    assert "\x1b[38;2;227;179;65m" in out and "\x1b[38;2;86;212;221m" in out   # amber art, cyan caption


def test_dry_run_uses_blue_explanations_and_yellow_commands_and_runs_nothing(tmp_path):
    out = _dry_run()
    assert f"{BLUE}Step 1/4" in out and f"{BLUE}Step 4/4" in out
    assert out.count(YELLOW) > 20
    # nothing was executed: no office was created in the (throwaway) state dir
    proc = subprocess.run([str(WALKTHROUGH), "--dry-run"],
                          env=_env(DEMO_PAUSE="0", HOME=str(tmp_path), H_MESH_STATE_DIR=str(tmp_path / "state")),
                          capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0 and not (tmp_path / "state").exists()


def test_dry_run_commands_are_real_and_in_the_four_step_order():
    cmds = _commands(_dry_run())
    def first(prefix):
        return next(i for i, c in enumerate(cmds) if c.startswith(prefix))
    setup = first("env AGENTS=pm DEFAULT_PORT=tmux DEFAULT_CLI=claude ./setup.sh --host --non-interactive --require-fresh-office --pod demo --tenant showcase")
    tmux_hire = [i for i, c in enumerate(cmds) if c.startswith("h-mesh-office hire tmux-") and "--port tmux" in c]
    head_hire = [i for i, c in enumerate(cmds) if c.startswith("h-mesh-office hire hl-") and "--headless" in c]
    sends = [i for i, c in enumerate(cmds) if c.startswith("h-mesh-office send -a hl-") and "--context sprint-review" in c]
    contexts = [i for i, c in enumerate(cmds) if c.startswith("h-mesh-office contexts -a hl-")]
    let_go = [i for i, c in enumerate(cmds) if c.startswith("h-mesh-office let-go ")]
    assert len(tmux_hire) == 2 and len(head_hire) == 3
    assert {cmds[i].split("--cli ")[1].split()[0] for i in tmux_hire} == {"codex", "grok"}
    assert {cmds[i].split("--cli ")[1].split()[0] for i in head_hire} == {"claude", "codex", "grok"}
    assert len(sends) == 6 and len(contexts) == 3 and len(let_go) == 5
    assert setup < min(tmux_hire) < max(tmux_hire) < min(head_hire) < max(head_hire) < min(sends) \
        < max(sends) < min(contexts) < max(contexts) < min(let_go)
    peers_status = [c for c in cmds if c in ("h-mesh-office peers", "h-mesh-office status")]
    assert len(peers_status) >= 4 and cmds[-2:] == ["h-mesh-office peers", "h-mesh-office status"]


class _ParsedOk(Exception):
    """Raised by the patched _context: argument parsing got that far, so the flags are real."""


def test_every_printed_office_command_parses_with_the_real_cli():
    """The commands are not a script of the author's memory: the real parsers accept them."""
    import shlex
    import sys
    from unittest.mock import patch
    sys.path.insert(0, str(REPO_ROOT / "h-app"))
    from modules.office import cli
    checked = set()
    for command in _commands(_dry_run(**PROVIDER)):
        words = shlex.split(command)
        if words[0] != "h-mesh-office":
            continue
        name = words[1]
        assert name in cli._DISPATCH, command
        with patch("modules.office.cli._context", side_effect=_ParsedOk):
            try:
                cli._DISPATCH[name](words[2:])
            except _ParsedOk:
                checked.add(name)
            except SystemExit as exc:                  # argparse rejected the flags, or no context was needed
                assert exc.code in (0, None), command
    assert {"hire", "send", "contexts", "let-go"} <= checked


def test_provider_context_and_cli_settings_reach_the_commands():
    cmds = _commands(_dry_run(**PROVIDER, DEMO_CONTEXT="standup", DEMO_POD="p1", DEMO_TENANT="t1",
                               DEMO_PM_CLI="codex", DEMO_TMUX_CLIS="grok", DEMO_HEADLESS_CLIS="agy"))
    hires = [c for c in cmds if c.startswith("h-mesh-office hire")]
    assert hires and all(c.endswith("--provider gpu") for c in hires)
    assert any("DEFAULT_CLI=codex" in c and "--pod p1 --tenant t1" in c for c in cmds)
    assert any(c.startswith("h-mesh-office hire tmux-grok --port tmux --cli grok") for c in cmds)
    assert any(c.startswith("h-mesh-office hire hl-agy --headless --cli agy") for c in cmds)
    assert any("send -a hl-agy --context standup" in c for c in cmds)


def test_no_provider_flag_without_demo_provider():
    assert not any("--provider" in c for c in _commands(_dry_run()))


def test_walkthrough_rejects_an_unknown_argument():
    proc = subprocess.run([str(WALKTHROUGH), "--nope"], capture_output=True, text=True, timeout=10)
    assert proc.returncode == 2 and "unknown argument" in proc.stderr


def test_recorder_help_documents_the_three_tools_and_outputs():
    proc = subprocess.run([str(RECORDER), "--help"], capture_output=True, text=True, timeout=10)
    assert proc.returncode == 0
    for word in ("asciinema", "agg", "ffmpeg", "docs/demo/poc.cast", "docs/assets/demo.gif",
                 "docs/assets/demo.mp4", "--check"):
        assert word in proc.stdout, word


def test_recorder_check_names_each_missing_tool_with_an_install_hint(tmp_path):
    bash = Path("/bin/bash") if Path("/bin/bash").exists() else Path("/usr/bin/bash")
    proc = subprocess.run([str(bash), str(RECORDER), "--check"], env={"PATH": str(tmp_path)},
                          capture_output=True, text=True, timeout=10)
    assert proc.returncode == 1
    for tool in ("asciinema", "agg", "ffmpeg"):
        assert re.search(rf"✗ {tool} -- install it", proc.stderr), proc.stderr


def test_recorder_check_passes_and_records_nothing_when_the_tools_exist(tmp_path):
    for tool in ("asciinema", "agg", "ffmpeg"):
        fake = tmp_path / tool
        fake.write_text("#!/bin/sh\nexit 99\n")
        fake.chmod(0o755)
    proc = subprocess.run([str(RECORDER), "--check"], env=_env(PATH=f"{tmp_path}:{os.environ['PATH']}"),
                          capture_output=True, text=True, timeout=10)
    assert proc.returncode == 0 and "All recording tools present." in proc.stdout


def _stub_tools(tmp_path, log):
    """agg/ffmpeg only log; asciinema logs, runs the --command it was given, and exits 0 regardless."""
    for tool in ("agg", "ffmpeg"):
        fake = tmp_path / tool
        fake.write_text(f'#!/bin/sh\necho "{tool} $*" >> "{log}"\n')
        fake.chmod(0o755)
    fake = tmp_path / "asciinema"
    fake.write_text(
        f'#!/bin/bash\necho "asciinema $*" >> "{log}"\n'
        'while [ "$1" != "--command" ]; do shift; done\n'
        'bash -c "$2" >/dev/null 2>&1 || true\n'
        'exit 0\n')
    fake.chmod(0o755)


def test_recorder_runs_the_three_steps_in_order_with_the_documented_flags(tmp_path):
    log = tmp_path / "calls.log"
    _stub_tools(tmp_path, log)
    proc = subprocess.run([str(RECORDER)], env=_env(PATH=f"{tmp_path}:{os.environ['PATH']}",
                          DEMO_DRY_RUN="1", DEMO_PAUSE="0",
                          CAST_PATH=str(tmp_path / "c.cast"), GIF_PATH=str(tmp_path / "d.gif"),
                          MP4_PATH=str(tmp_path / "d.mp4")),
                          capture_output=True, text=True, timeout=10, cwd=str(tmp_path))
    assert proc.returncode == 0, proc.stderr
    lines = log.read_text().splitlines()
    assert re.fullmatch(rf"asciinema rec --overwrite --command \S+/record-walkthrough\.sh {re.escape(str(tmp_path))}/c\.cast", lines[0]), lines[0]
    assert lines[1] == f"agg {tmp_path}/c.cast {tmp_path}/d.gif"
    assert lines[2].startswith(f"ffmpeg -y -i {tmp_path}/d.gif -movflags faststart -pix_fmt yuv420p -vf ")
    assert "scale=trunc(iw/2)*2:trunc(ih/2)*2" in lines[2] and lines[2].endswith(f"{tmp_path}/d.mp4")


def test_badge_is_valid_svg_and_lists_grok_without_clipping():
    root = ET.fromstring(BADGE.read_text())
    texts = [t.text for t in root.iter("{http://www.w3.org/2000/svg}text")]
    assert "CLAUDE CODEX AGY GROK" in texts
    assert "GROK" in root.get("aria-label")
    width = int(root.get("width"))
    rects = {r.get("fill"): r for r in root.iter("{http://www.w3.org/2000/svg}rect")}
    green = rects["#22C55E"]
    assert int(green.get("x")) + int(green.get("width")) == width      # the green panel ends at the edge
    centre = float(next(t for t in root.iter("{http://www.w3.org/2000/svg}text") if "GROK" in (t.text or "")).get("x"))
    assert abs(centre - (int(green.get("x")) + int(green.get("width")) / 2)) < 1      # text centred in it
    # 21 characters at the badge's ~8.25px advance need to fit with the same side margins as before
    assert int(green.get("width")) >= 21 * 8.25


def test_readme_names_grok_and_documents_the_demo_without_pasting_the_banner():
    text = README.read_text()
    assert "AGENTS: CLAUDE CODEX AGY GROK" in text
    assert "(Claude, Codex, Grok, or Gemini/agy)" in text
    assert "docs/assets/banner.svg" in text.split("# h-mesh")[0]               # the hero stays the svg
    assert "██" not in text                                                    # no pasted ASCII block
    section = text.split("## Demo\n", 1)[1].split("\n## ", 1)[0]
    for needle in ("docs/assets/demo.gif", "docs/assets/demo.mp4", "docs/demo/poc.cast", "docs/demo/README.md"):
        assert needle in section, needle
    demo_doc = DEMO_README.read_text()
    for needle in ("docs/demo/walkthrough.sh", "docs/demo/record_demo.sh", "asciinema", "agg", "ffmpeg",
                   "let-go", "--context", "docs/assets/demo.mp4", "docs/demo/poc.cast", "docs/assets/demo.gif"):
        assert needle in demo_doc, needle


def test_a_failed_walkthrough_stops_the_recorder_before_agg_and_ffmpeg_even_though_asciinema_exits_0(tmp_path):
    log = tmp_path / "calls.log"
    _stub_tools(tmp_path, log)
    proc = subprocess.run([str(RECORDER)], env=_env(PATH=f"{tmp_path}:{os.environ['PATH']}",
                          DEMO_PM_CLI="bogus",                                  # the walkthrough exits 2
                          CAST_PATH=str(tmp_path / "c.cast"), GIF_PATH=str(tmp_path / "d.gif"),
                          MP4_PATH=str(tmp_path / "d.mp4")),
                          capture_output=True, text=True, timeout=20, cwd=str(tmp_path))
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "did not finish successfully (exit status: 2)" in proc.stderr
    assert "Done:" not in proc.stdout
    calls = log.read_text().splitlines()
    assert len(calls) == 1 and calls[0].startswith("asciinema rec")          # agg and ffmpeg never ran


def test_a_recording_with_no_completion_marker_is_not_trusted(tmp_path):
    log = tmp_path / "calls.log"
    for tool in ("agg", "ffmpeg", "asciinema"):
        fake = tmp_path / tool
        fake.write_text(f'#!/bin/sh\necho "{tool} $*" >> "{log}"\n')       # asciinema never runs the command
        fake.chmod(0o755)
    proc = subprocess.run([str(RECORDER)], env=_env(PATH=f"{tmp_path}:{os.environ['PATH']}"),
                          capture_output=True, text=True, timeout=20, cwd=str(tmp_path))
    assert proc.returncode == 1 and "exit status: none recorded" in proc.stderr
    assert [l.split()[0] for l in log.read_text().splitlines()] == ["asciinema"]


# ── walkthrough hardening ────────────────────────────────────────────────────

def _run(args=(), **env):
    return subprocess.run([str(WALKTHROUGH), *args], env=_env(**{"DEMO_PAUSE": "0", **env}),
                          capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL)


@pytest.mark.parametrize("env", [
    {"DEMO_PM_CLI": "bogus"}, {"DEMO_TMUX_CLIS": "codex bogus"},
    {"DEMO_HEADLESS_CLIS": "claude claude"}, {"DEMO_HEADLESS_CLIS": "  "}, {"DEMO_TMUX_CLIS": "*"},
    {"DEMO_TMUX_CLIS": "codex; true"}, {"DEMO_CONTEXT": "Bad Context"}, {"DEMO_CONTEXT": "a.b"},
    {"DEMO_POD": "UP"}, {"DEMO_TENANT": "123"}, {"DEMO_PAUSE": "soon"},
], ids=lambda e: "-".join(f"{k}={v!r}" for k, v in e.items()))
def test_bad_settings_are_refused_before_anything_is_printed_or_run(env):
    proc = _run(["--dry-run"], **env)
    assert proc.returncode == 2, proc.stdout + proc.stderr
    assert proc.stderr.startswith("error: ") and "$ " not in proc.stdout and "Step 1/4" not in proc.stdout


def test_cli_lists_are_split_without_globbing_the_repository(tmp_path):
    (tmp_path / "codex").write_text("")                      # a file that a glob or word-split could pick up
    proc = subprocess.run([str(WALKTHROUGH), "--dry-run"], env=_env(DEMO_PAUSE="0", DEMO_TMUX_CLIS="codex"),
                          capture_output=True, text=True, timeout=30, cwd=str(tmp_path))
    assert proc.returncode == 0 and "hire tmux-codex" in proc.stdout


@pytest.mark.parametrize("env,message", [
    ({"AGENT_NAME": "architect"}, "AGENT_NAME is set"),
    ({"TMUX_SESSION": "office"}, "TMUX_SESSION is set"),
    ({"TMUX_SOCKET": "/tmp/x"}, "TMUX_SOCKET is set"),
    ({"H_MESH_RUN_DIR": "/tmp/run"}, "H_MESH_RUN_DIR is set"),
    ({"REDIS_URL": "redis://user:s3cret@127.0.0.1:6379/0"}, "userinfo, a query or a fragment"),
    ({"POD": "demo", "TENANT": "showcase"}, "demo office itself"),
])
def test_a_real_run_refuses_a_live_shell_and_credentialed_redis_before_setup(env, message, tmp_path):
    proc = _run(HOME=str(tmp_path), H_MESH_STATE_DIR=str(tmp_path / "state"), **env)
    assert proc.returncode == 2 and message in proc.stderr, proc.stderr
    assert "s3cret" not in proc.stdout + proc.stderr
    assert "$ " not in proc.stdout                                   # nothing was shown, let alone run
    assert not (tmp_path / "state").exists()
    assert _run(["--dry-run"], **env).returncode == 0                # a dry run touches nothing, so it is fine


def test_a_real_run_refuses_a_tenant_that_already_has_state_instead_of_reusing_or_retiring_it(tmp_path):
    (tmp_path / "state" / "showcase").mkdir(parents=True)
    proc = _run(HOME=str(tmp_path), H_MESH_STATE_DIR=str(tmp_path / "state"))
    assert proc.returncode == 2 and "already has state" in proc.stderr and "DEMO_TENANT" in proc.stderr
    assert "$ " not in proc.stdout


def test_a_local_provider_binds_pm_too_and_keeps_its_token_out_of_the_recording():
    out = _dry_run(**PROVIDER, DEMO_PROVIDER_TOKEN="tok-secret")
    assert "tok-secret" not in out and "10.0.0.5" not in out          # the endpoint is passed by environment only
    cmds = _commands(out)
    setup = next(c for c in cmds if "./setup.sh" in c)
    assert "PROVIDER_NAME=gpu" in setup and "AGENT_PROVIDERS=pm=gpu" in setup
    assert all(c.endswith("--provider gpu") for c in cmds if c.startswith("h-mesh-office hire"))


@pytest.mark.parametrize("env", [
    {"DEMO_PROVIDER": "gpu"},
    {"DEMO_PROVIDER": "gpu", "DEMO_PROVIDER_URL": "http://h:1"},
    {**PROVIDER, "DEMO_PROVIDER_URL": "http://user:pw@h:1"},
    {**PROVIDER, "DEMO_PROVIDER_URL": "ftp://h"},
    {**PROVIDER, "DEMO_PROVIDER": "Bad Name"},
    {**PROVIDER, "DEMO_PROVIDER_MODEL": "two words"},
], ids=["no-url", "no-model", "credentialed-url", "not-http", "bad-name", "bad-model"])
def test_a_local_provider_without_its_endpoint_or_with_an_unsafe_one_is_refused(env):
    proc = _run(["--dry-run"], **env)
    assert proc.returncode == 2 and proc.stderr.startswith("error: "), proc.stdout + proc.stderr
    assert "pw" not in proc.stderr.replace("password", "")


def test_walkthrough_says_memory_is_per_agent_not_shared():
    out = ANSI.sub("", _dry_run())
    assert "Memory is per agent" in out and "do not read each other's" in out
    assert "shared context" not in out and "share the memory" not in out
    demo_doc = DEMO_README.read_text()
    assert "Memory is per agent" in demo_doc and "memory they share" not in demo_doc


def test_setup_never_prints_redis_credentials(tmp_path):
    env = _env(HOME=str(tmp_path), H_MESH_STATE_DIR=str(tmp_path / "state"), H_MESH_RUN_DIR=str(tmp_path / "run"),
               REDIS_URL="redis://user:s3cret@127.0.0.1:1/0", PYTHONPATH=str(REPO_ROOT / "h-app"))
    proc = subprocess.run([str(REPO_ROOT / "setup.sh"), "--host", "--non-interactive", "--skip-install", "--skip-deps",
                           "--no-daemons", "--pod", "p", "--tenant", "t", "--venv", __import__("sys").prefix],
                          env=env, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
    text = proc.stdout + proc.stderr
    assert "s3cret" not in text
    assert "redis://***@127.0.0.1:1/0" in text


@pytest.mark.parametrize("url", [
    "redis://127.0.0.1:1/0?password=qsecret",
    "redis://127.0.0.1:1/0?db=0&password=qsecret#qsecret",
    "unix:///nonexistent-h-mesh.sock?password=qsecret&db=0",
    "redis://user:usecret@127.0.0.1:1/0?password=qsecret",
])
def test_setup_never_prints_a_redis_password_from_the_query_or_fragment(url, tmp_path):
    env = _env(HOME=str(tmp_path), H_MESH_STATE_DIR=str(tmp_path / "state"), H_MESH_RUN_DIR=str(tmp_path / "run"),
               REDIS_URL=url, PYTHONPATH=str(REPO_ROOT / "h-app"))
    proc = subprocess.run([str(REPO_ROOT / "setup.sh"), "--host", "--non-interactive", "--skip-install", "--skip-deps",
                           "--no-daemons", "--pod", "p", "--tenant", "t", "--venv", __import__("sys").prefix],
                          env=env, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
    text = proc.stdout + proc.stderr
    assert "qsecret" not in text and "usecret" not in text
    assert "failed to connect to Redis" in text and "(" in text.split("failed to connect to Redis", 1)[1]


@pytest.mark.parametrize("url", [
    "redis://127.0.0.1:6379/0?password=qsecret", "redis://127.0.0.1:6379/0#qsecret",
    "unix:///var/run/redis.sock?password=qsecret",
])
def test_a_real_run_refuses_a_redis_url_with_a_query_or_fragment(url, tmp_path):
    proc = _run(HOME=str(tmp_path), H_MESH_STATE_DIR=str(tmp_path / "state"), REDIS_URL=url)
    assert proc.returncode == 2 and "userinfo, a query or a fragment" in proc.stderr
    assert "qsecret" not in proc.stdout + proc.stderr and "$ " not in proc.stdout
    assert _run(["--dry-run"], REDIS_URL=url).returncode == 0       # nothing runs in a dry run


def test_the_state_directory_is_resolved_from_the_repo_root_like_setup_does(tmp_path):
    state = tmp_path / "state"
    (state / "showcase").mkdir(parents=True)
    relative = os.path.relpath(state, REPO_ROOT)                     # relative to the repo root, not to the caller
    proc = subprocess.run([str(WALKTHROUGH)], env=_env(DEMO_PAUSE="0", HOME=str(tmp_path), H_MESH_STATE_DIR=relative),
                          capture_output=True, text=True, timeout=30, cwd=str(tmp_path), stdin=subprocess.DEVNULL)
    assert proc.returncode == 2 and "already has state" in proc.stderr
    tilde = subprocess.run([str(WALKTHROUGH)], env=_env(DEMO_PAUSE="0", HOME=str(tmp_path), H_MESH_STATE_DIR="~/state"),
                           capture_output=True, text=True, timeout=30, cwd=str(tmp_path), stdin=subprocess.DEVNULL)
    assert tilde.returncode == 2 and "already has state" in tilde.stderr


def test_the_setup_command_demands_a_fresh_office():
    setup = next(c for c in _commands(_dry_run()) if "./setup.sh" in c)
    assert "--require-fresh-office" in setup


# ── setup.sh --require-fresh-office, against a real Redis ────────────────────

@pytest.fixture
def fresh_office(tmp_path):
    import redis
    from core.keys import prefix
    url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    r = redis.Redis.from_url(url)
    try:
        r.ping()
    except Exception:
        pytest.skip("Redis server not available at REDIS_URL")
    pod, tenant = f"fresh-{os.urandom(3).hex()}", f"t-{os.urandom(3).hex()}"
    state = tmp_path / "state"
    ctx = {"r": r, "pod": pod, "tenant": tenant, "state": state, "prefix": prefix, "url": url}
    ctx["env"] = _env(HOME=str(tmp_path), H_MESH_STATE_DIR=str(state), H_MESH_RUN_DIR=str(tmp_path / "run"),
                      REDIS_URL=url, PYTHONPATH=str(REPO_ROOT / "h-app"), API_BIND="127.0.0.1", API_PORT="0")
    yield ctx
    keys = r.keys(f"pod:{pod}:tenant:{tenant}:*")
    if keys:
        r.delete(*keys)


def _setup_fresh(ctx, env=None):
    return subprocess.run(
        [str(REPO_ROOT / "setup.sh"), "--host", "--non-interactive", "--skip-install", "--skip-deps", "--no-daemons",
         "--require-fresh-office", "--pod", ctx["pod"], "--tenant", ctx["tenant"], "--venv", __import__("sys").prefix],
        env=env or ctx["env"], capture_output=True, text=True, timeout=90, cwd=str(REPO_ROOT), stdin=subprocess.DEVNULL)


def _snapshot(ctx):
    return sorted(k.decode() for k in ctx["r"].keys(f"pod:{ctx['pod']}:tenant:{ctx['tenant']}:*"))


def test_a_fresh_office_passes_the_preflight_and_is_then_set_up(fresh_office):
    proc = _setup_fresh(fresh_office)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert fresh_office["r"].exists(fresh_office["prefix"](fresh_office["pod"], fresh_office["tenant"], resource="registry"))


def test_a_preexisting_registry_on_a_shared_redis_is_refused_before_anything_is_written(fresh_office):
    ctx = fresh_office
    ctx["r"].hset(ctx["prefix"](ctx["pod"], ctx["tenant"], resource="registry"), "old-agent", "tmux")
    before = _snapshot(ctx)
    proc = _setup_fresh(ctx)
    assert proc.returncode == 1 and "already has state in Redis" in proc.stderr, proc.stdout + proc.stderr
    assert "retire its agents" in proc.stderr
    assert _snapshot(ctx) == before and ctx["r"].hkeys(before[0]) == [b"old-agent"]
    assert not (ctx["state"] / ctx["tenant"]).exists()                 # no tenant config written either


def test_any_other_key_of_the_pod_and_tenant_also_means_not_fresh(fresh_office):
    ctx = fresh_office
    ctx["r"].set(ctx["prefix"](ctx["pod"], ctx["tenant"], agent="ghost", resource="inbox"), "x")
    proc = _setup_fresh(ctx)
    assert proc.returncode == 1 and "already has state in Redis" in proc.stderr
    assert not (ctx["state"] / ctx["tenant"]).exists()


def test_existing_state_on_disk_is_refused_even_with_a_relative_state_directory(fresh_office, tmp_path):
    ctx = fresh_office
    (ctx["state"] / ctx["tenant"]).mkdir(parents=True)
    env = dict(ctx["env"], H_MESH_STATE_DIR=os.path.relpath(ctx["state"], REPO_ROOT))   # resolved from where setup runs
    proc = _setup_fresh(ctx, env)
    assert proc.returncode == 1 and "already has state on disk" in proc.stderr
    assert _snapshot(ctx) == []                                          # and Redis was not touched


def test_freshness_that_cannot_be_established_is_a_refusal_without_leaking_the_url(fresh_office):
    ctx = fresh_office
    env = dict(ctx["env"], REDIS_URL="redis://user:s3cret@127.0.0.1:1/0?password=qsecret")
    proc = _setup_fresh(ctx, env)
    assert proc.returncode == 1 and "cannot establish" in proc.stderr
    text = proc.stdout + proc.stderr
    assert "s3cret" not in text and "qsecret" not in text
    assert not (ctx["state"] / ctx["tenant"]).exists()


def test_every_command_runs_with_stdin_from_dev_null_so_daemons_cannot_hold_the_recording_open(tmp_path):
    """setup.sh's background daemons inherit stdin; a terminal there keeps asciinema's pty open forever."""
    root = tmp_path / "repo"
    (root / "docs" / "demo").mkdir(parents=True)
    script = root / "docs" / "demo" / "walkthrough.sh"
    script.write_text(WALKTHROUGH.read_text())
    script.chmod(0o755)
    log = tmp_path / "stdin.log"
    probe = f'#!/bin/bash\necho "$(basename "$0") $(readlink /proc/self/fd/0)" >> "{log}"\n'
    setup = root / "setup.sh"
    setup.write_text(probe)
    setup.chmod(0o755)
    venv_bin = tmp_path / "venv" / "bin"
    venv_bin.mkdir(parents=True)
    office = venv_bin / "h-mesh-office"
    office.write_text(probe)
    office.chmod(0o755)
    proc = subprocess.run([str(script)], input="a terminal would be here\n", text=True, capture_output=True,
                          timeout=60, env=_env(DEMO_PAUSE="0", DEMO_WAIT="0", HOME=str(tmp_path),
                                               H_MESH_STATE_DIR=str(tmp_path / "state"), DEMO_VENV=str(tmp_path / "venv")))
    assert proc.returncode == 0, proc.stdout + proc.stderr
    seen = log.read_text().splitlines()
    assert seen[0] == "setup.sh /dev/null"
    assert len(seen) > 20 and all(line.endswith(" /dev/null") for line in seen), seen


def _redis_less_python(tmp_path):
    """A fresh venv that cannot import redis, behind a shim whose `pip install -e .` 'installs' it.

    Stands in for a clean VM's brand-new .venv without needing the network: the shim records the
    install and links the test interpreter's site-packages (which has redis) into the venv.
    """
    import sys
    import redis as real_redis
    venv = tmp_path / "venv"
    subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True, capture_output=True)
    py = venv / "bin" / "python"
    assert subprocess.run([str(py), "-c", "import redis"], capture_output=True).returncode != 0
    site = next((venv / "lib").glob("python*/site-packages"))
    log = tmp_path / "pip.log"
    shim = tmp_path / "python-shim"
    shim.write_text(
        "#!/bin/bash\n"
        'if [ "$1" = "-m" ] && [ "$2" = "pip" ] && [ "$3" = "install" ]; then\n'
        f'  echo "pip $*" >> "{log}"\n'
        f'  echo "{Path(real_redis.__file__).parent.parent}" > "{site}/linked.pth"\n'
        "  exit 0\n"
        "fi\n"
        f'exec "{py}" "$@"\n')
    shim.chmod(0o755)
    return shim, log


def test_a_fresh_venv_is_provisioned_before_the_freshness_check_needs_redis(fresh_office, tmp_path):
    ctx = fresh_office
    shim, log = _redis_less_python(tmp_path)
    env = dict(ctx["env"], PYTHON=str(shim))
    proc = subprocess.run(
        [str(REPO_ROOT / "setup.sh"), "--host", "--non-interactive", "--skip-deps", "--no-daemons", "--no-venv",
         "--require-fresh-office", "--pod", ctx["pod"], "--tenant", ctx["tenant"]],
        env=env, capture_output=True, text=True, timeout=120, cwd=str(REPO_ROOT), stdin=subprocess.DEVNULL)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "ModuleNotFoundError" not in proc.stdout + proc.stderr
    assert log.read_text().count("pip install -e .") == 1                       # once: no second install later
    assert proc.stdout.index("needed to check the office is fresh") < proc.stdout.index("Seeding registry")
    assert ctx["r"].exists(ctx["prefix"](ctx["pod"], ctx["tenant"], resource="registry"))


def test_skip_install_stays_skipped_and_a_missing_redis_module_is_a_refusal_not_a_crash(fresh_office, tmp_path):
    ctx = fresh_office
    shim, log = _redis_less_python(tmp_path)
    env = dict(ctx["env"], PYTHON=str(shim))
    proc = subprocess.run(
        [str(REPO_ROOT / "setup.sh"), "--host", "--non-interactive", "--skip-install", "--skip-deps", "--no-daemons",
         "--no-venv", "--require-fresh-office", "--pod", ctx["pod"], "--tenant", ctx["tenant"]],
        env=env, capture_output=True, text=True, timeout=120, cwd=str(REPO_ROOT), stdin=subprocess.DEVNULL)
    assert proc.returncode == 1 and "cannot establish" in proc.stderr
    assert not log.exists()                                                     # --skip-install was honoured
    assert not (ctx["state"] / ctx["tenant"]).exists() and _snapshot(ctx) == []
