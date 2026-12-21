"""The generated guide teaches reaching another office; only the lead gets the linking commands."""

import shlex
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.office import cli as office_cli
from modules.office.cli import main as office_main
from modules.tmux.ops import generate_agents_md

CMD = "h-mesh-office"
START = "to confirm it arrived intact."
END = "## Task board"
LEAD_HEADING = "Linking offices (lead-only):"


def _guide(agent="worker", lead="architect"):
    return generate_agents_md(agent, "t", lead=lead, office_cmd=CMD)


def _section(guide):
    return guide.split(START, 1)[1].split(END, 1)[0]


def _lead_only_commands():
    # Only the commands that link offices belong in the inter-office text;
    # other lead-only commands (provider-add, provider-rm) are not about it.
    return {
        names[0]
        for names, description, _ in office_cli._COMMAND_TABLE
        if "lead only" in description.lower() and names[0].startswith(("office-", "coop-"))
    }


@pytest.mark.parametrize("agent, lead", [
    pytest.param("worker", "architect", id="other-lead"),
    pytest.param("worker", None, id="no-lead"),
])
def test_ordinary_agents_get_no_linking_syntax(agent, lead):
    guide = _guide(agent, lead)
    assert LEAD_HEADING not in guide
    for syntax in ("coop-grant <participant>", "office-add <name> <url>", "--token-stdin",
                   "coop-revoke <token-id>", "Give a token only to"):
        assert syntax not in guide, f"{syntax!r} is lead-only syntax in an ordinary agent's guide"


def test_the_lead_gets_every_lead_only_command_the_table_marks():
    commands = _lead_only_commands()
    assert commands >= {"office-add", "office-rm", "coop-grant", "coop-revoke"}
    section = _section(_guide("architect", "architect"))
    assert LEAD_HEADING in section
    for name in commands:
        assert name in section, f"lead-only {name} is missing from the lead's inter-office text"


def test_the_printed_send_form_is_accepted_by_the_real_parser():
    line = next(l for l in _section(_guide()).splitlines() if "send --office" in l)
    words = shlex.split(line.strip().replace("<office>", "labb").replace("<agent>", "worker"))
    assert words[:2] == [CMD, "send"]
    with patch("modules.office.cli._send_to_office") as send_to_office:
        office_main(words[1:])
    send_to_office.assert_called_once_with("labb", "worker", "one quoted argument")
