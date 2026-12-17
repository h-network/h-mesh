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

BLUE = "\x1b[1;34m"
YELLOW = "\x1b[1;33m"
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def _env(**extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DEMO_", "AGENT_", "POD", "TENANT"))}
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
    setup = first("env AGENTS=pm DEFAULT_PORT=tmux DEFAULT_CLI=claude ./setup.sh --host --non-interactive --pod demo --tenant showcase")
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
    for command in _commands(_dry_run(DEMO_PROVIDER="gpu")):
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
    cmds = _commands(_dry_run(DEMO_PROVIDER="gpu", DEMO_CONTEXT="standup", DEMO_POD="p1", DEMO_TENANT="t1",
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


def test_recorder_runs_the_three_steps_in_order_with_the_documented_flags(tmp_path):
    log = tmp_path / "calls.log"
    for tool in ("asciinema", "agg", "ffmpeg"):
        fake = tmp_path / tool
        fake.write_text(f'#!/bin/sh\necho "{tool} $*" >> "{log}"\n')
        fake.chmod(0o755)
    proc = subprocess.run([str(RECORDER)], env=_env(PATH=f"{tmp_path}:{os.environ['PATH']}",
                          CAST_PATH=str(tmp_path / "c.cast"), GIF_PATH=str(tmp_path / "d.gif"),
                          MP4_PATH=str(tmp_path / "d.mp4")),
                          capture_output=True, text=True, timeout=10, cwd=str(tmp_path))
    assert proc.returncode == 0, proc.stderr
    lines = log.read_text().splitlines()
    assert lines[0] == f"asciinema rec --overwrite --command docs/demo/walkthrough.sh {tmp_path}/c.cast"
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
    section = text.split("## Demo & walkthrough", 1)[1].split("\n## ", 1)[0]
    for needle in ("docs/demo/walkthrough.sh", "docs/demo/record_demo.sh", "asciinema", "agg", "ffmpeg",
                   "let-go", "--context", "docs/assets/demo.mp4", "docs/demo/poc.cast", "docs/assets/demo.gif"):
        assert needle in section, needle
