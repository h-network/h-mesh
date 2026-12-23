"""CLI-table sync and lead/worker branching contracts for generated AGENTS.md."""

import sys
from pathlib import Path

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.office import cli as office_cli
from modules.tmux.ops import generate_agents_md

CMD = "h-mesh-agent"

COLLEAGUE_GUIDE_COMMANDS = (
    "peers",
    "send",
    "send-file",
    "doc",
    "delivery",
    "list",
    "take",
    "done",
    "note",
    "return",
    "show",
    "retitle",
    "hold",
    "cancel",
    "reopen",
    "recall",
    "remember",
)

LEAD_GUIDE_COMMANDS = (
    "status",
    "broadcast",
    "add",
    "delete",
    "hire",
    "let-go",
    "pause",
    "resume",
    "switch-port",
    "run",
    "run-rm",
    "forget-memory",
    "offices",
)


def _guide(agent="worker", lead="architect", office_cmd=CMD, **kw):
    return generate_agents_md(agent, "t", lead=lead, office_cmd=office_cmd, **kw)


def test_guide_core_commands_exist_in_office_cli_table():
    table_by_name = {names[0]: desc for names, desc, _ in office_cli._COMMAND_TABLE}
    guide = _guide()
    lead_guide = _guide(agent="architect", lead="architect")
    for name in COLLEAGUE_GUIDE_COMMANDS:
        assert name in table_by_name, f"{name!r} is no longer in _COMMAND_TABLE"
        assert name in office_cli.COLLEAGUE_COMMANDS
        assert name in guide, f"{name!r} missing from colleague guide"
    for name in LEAD_GUIDE_COMMANDS:
        assert name in table_by_name, f"{name!r} is no longer in _COMMAND_TABLE"
        assert name in office_cli.LEAD_ONLY_COMMANDS
        assert name in lead_guide, f"{name!r} missing from lead guide"
    # Minimal [from <name>] format, human inbox note, [board] wake notice, and no --reply-to
    assert "[from <name>]" in guide
    assert "[message from " not in guide
    assert "--reply-to" not in guide
    assert "--reply-to" not in lead_guide
    assert "`api` (and `telegram` if enrolled) is the human/UI inbox" in guide
    assert "wake you automatically with a `[board]` notice" in guide
    assert "Nothing notifies you about new tickets" not in guide


def test_guide_lead_gets_lead_commands_and_ordinary_agent_does_not():
    for port_type in ("tmux", "headless"):
        lead_guide = _guide(agent="architect", lead="architect", port_type=port_type)
        worker_guide = _guide(agent="worker", lead="architect", port_type=port_type)
        assert "You are the lead of this office." in lead_guide
        assert f"{CMD} status [AGENT]" in lead_guide
        assert f"{CMD} hire NAME" in lead_guide
        assert f"{CMD} switch-port NAME" in lead_guide
        assert f"{CMD} add -a AGENT" in lead_guide
        assert f"{CMD} offices" in lead_guide
        assert "architect is the lead of this office." in worker_guide
        for lead_only in (
            f"{CMD} status",
            f"{CMD} hire",
            f"{CMD} let-go",
            f"{CMD} switch-port",
            f"{CMD} broadcast",
            f"{CMD} add ",
            f"{CMD} delete",
            f"{CMD} offices",
            f"{CMD} forget-memory",
        ):
            assert lead_only not in worker_guide, f"{lead_only!r} leaked into colleague guide"
        # Operator-only commands appear in NEITHER colleague nor lead agent guides
        for op_only in (
            "provider-add",
            "cluster-add",
            "clusters",
            "cluster-rm",
            "provider-rm",
            "clone-to-all",
            "office-add",
            "office-rm",
            "coop-grant",
            "coop-revoke",
            "memory-stats",
            f"{CMD} contexts",
            f"{CMD} providers",
        ):
            assert op_only not in worker_guide, f"operator-only {op_only!r} in colleague guide"
            assert op_only not in lead_guide, f"operator-only {op_only!r} in lead guide"
