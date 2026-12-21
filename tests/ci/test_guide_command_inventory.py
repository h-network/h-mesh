"""CLI-table sync and lead/worker branching contracts for generated AGENTS.md."""

import sys
from pathlib import Path

H_APP = Path(__file__).resolve().parents[2] / "h-app"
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


def _guide(agent="worker", lead="architect", office_cmd=CMD, **kw):
    return generate_agents_md(agent, "t", lead=lead, office_cmd=office_cmd, **kw)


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


def test_guide_lead_gets_lead_commands_and_ordinary_agent_does_not():
    for port_type in ("tmux", "headless"):
        lead_guide = _guide(agent="architect", lead="architect", port_type=port_type)
        worker_guide = _guide(agent="worker", lead="architect", port_type=port_type)
        assert "You are the lead of this office." in lead_guide
        assert f"{CMD} provider-add | provider-rm" in lead_guide
        assert f"{CMD} clone-to-all REPO-URL" in lead_guide
        assert "architect is the lead of this office." in worker_guide
        assert "provider-add" not in worker_guide
        assert "clone-to-all" not in worker_guide
