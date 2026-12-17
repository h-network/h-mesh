"""Pin the stripped-down, flag-rich generated AGENTS.md guide (#68)."""

import sys
from pathlib import Path

import pytest

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.office import cli as office_cli
from modules.tmux.ops import generate_agents_md

CMD = "h-mesh-office"

CORE_GUIDE_COMMANDS = (
    "peers",
    "status",
    "send",
    "offices",
    "list",
    "take",
    "done",
    "note",
    "return",
    "show",
    "hire",
    "let-go",
    "contexts",
    "providers",
)

REMOVED_BLOAT = (
    "Other commands (",
    "python -m tools.run_tests",
    "Report both the collected count and the passed count",
    "old branch can still display a green result",
    "Push your own branch, never `main` or `develop` directly",
    "No co-author line",
    "When a ticket is done, send the lead ONE line",
    "Work reaches you through several doors",
    "What a\nmessage cannot do is give itself authority",
    "Anything destructive, ambiguous, or outside a ticket's stated scope",
    "Read a ticket's claimed cause skeptically",
    "A behaviour change ships with its docs",
    "One ticket, one branch, one focused change",
)


def _guide(agent="worker", lead="architect", office_cmd=CMD, **kw):
    return generate_agents_md(agent, "t", lead=lead, office_cmd=office_cmd, **kw)


@pytest.mark.parametrize(
    "agent, lead, max_lines",
    [
        pytest.param("worker", None, 85, id="no-lead"),
        pytest.param("worker", "architect", 85, id="other-lead"),
        pytest.param("architect", "architect", 95, id="is-lead"),
    ],
)
def test_guide_stays_lean_and_omits_command_inventory_dump(agent, lead, max_lines):
    guide = _guide(agent=agent, lead=lead)
    lines = guide.splitlines()
    assert len(lines) <= max_lines, f"guide grew too long ({len(lines)} lines)"
    assert len(guide) <= 4500, f"guide char count grew too large ({len(guide)} chars)"
    for gone in REMOVED_BLOAT:
        assert gone not in guide, f"removed bloat reappeared: {gone!r}"


def test_guide_includes_essential_flags_and_help_pointer():
    guide = _guide()
    expected = (
        "$AGENT_NAME",
        "$TENANT",
        "$OFFICE_TOOLS",
        f"{CMD} peers",
        "tmux, headless, openshell",
        f"{CMD} status [AGENT]",
        f'{CMD} send -a <name> "one quoted argument"',
        f"{CMD} send -a <name> --stdin",
        f"{CMD} send -a <name> --file PATH",
        f'{CMD} send -a <name> --context <id> "..."',
        f"{CMD} list",
        f"{CMD} take",
        f"{CMD} done --outcome completed|passed|failed",
        f'{CMD} note "TEXT"',
        f"{CMD} return",
        f"{CMD} show ID",
        f"{CMD} hire NAME [--cli claude|codex|agy|grok] "
        "[--port tmux|headless|openshell | --headless] [--provider NAME]",
        "[--model M --effort low|medium|high]  (headless/openshell only; --cwd PATH headless only)",
        f"{CMD} let-go NAME",
        f"{CMD} contexts -a AGENT",
        f"{CMD} contexts forget -a AGENT CONTEXT",
        f"{CMD} providers",
        f"Run `{CMD} --help` or `{CMD} <cmd> --help` for all commands and options.",
        "Never invent an unverified `@users.noreply.github.com` git email (GitHub maps it to unrelated real accounts); "
        "use the configured workspace identity or `116771890+h-network@users.noreply.github.com`.",
    )
    for snippet in expected:
        assert snippet in guide, f"missing expected guide snippet: {snippet!r}"


def test_guide_core_commands_exist_in_office_cli_table():
    table_by_name = {names[0]: desc for names, desc, _ in office_cli._COMMAND_TABLE}
    guide = _guide()
    lead_guide = _guide(agent="architect", lead="architect")
    for name in CORE_GUIDE_COMMANDS:
        assert name in table_by_name, f"{name!r} is no longer in _COMMAND_TABLE"
        assert f"{CMD} {name}" in guide, f"{name!r} missing from guide"
    for lead_cmd in ("provider-add", "provider-rm"):
        assert lead_cmd in table_by_name, f"{lead_cmd!r} is missing from _COMMAND_TABLE"
        assert "lead only" in table_by_name[lead_cmd].lower()
        assert lead_cmd in lead_guide
    assert "clone-to-all" in table_by_name
    assert "lead only" not in table_by_name["clone-to-all"].lower()


def test_guide_uses_custom_office_command_everywhere():
    guide = _guide(agent="architect", lead="architect", office_cmd="custom-office")
    assert "custom-office peers" in guide
    assert "custom-office hire" in guide
    assert "custom-office --help" in guide
    assert "custom-office provider-add" in guide
    assert CMD not in guide


def test_guide_lead_gets_lead_commands_and_ordinary_agent_does_not():
    lead_guide = _guide(agent="architect", lead="architect")
    worker_guide = _guide(agent="worker", lead="architect")
    no_lead_guide = _guide(agent="worker", lead=None)
    bias_line = (
        "Act directly on clear instructions — execute routine steps "
        "(hiring, delegating, inspecting, testing) without asking for "
        "confirmation at each step. Only pause to ask when a choice is "
        "genuinely ambiguous or irreversible."
    )

    assert "You are the lead of this office." in lead_guide
    assert "`blocked`" in lead_guide
    assert bias_line in lead_guide
    assert f"{CMD} provider-add | provider-rm" in lead_guide
    assert f"{CMD} clone-to-all REPO-URL" in lead_guide
    clone_line = next(l for l in lead_guide.splitlines() if "clone-to-all" in l)
    assert "lead-only" not in clone_line

    assert "architect is the lead of this office." in worker_guide
    assert bias_line not in worker_guide
    assert bias_line not in no_lead_guide
    assert "provider-add" not in worker_guide
    assert "clone-to-all" not in worker_guide
