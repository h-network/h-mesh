"""The generated slim guide documents cross-office `-a <office>/<agent>` sends;
only the lead gets `offices` in `h-mesh-agent --help`, and operator-only linking
commands stay on `h-mesh`."""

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

CMD = "h-mesh-agent"


def _guide(agent="worker", lead="architect"):
    return generate_agents_md(agent, "t", lead=lead, office_cmd=CMD)


@pytest.mark.parametrize("agent, lead", [
    pytest.param("worker", "architect", id="other-lead"),
    pytest.param("worker", None, id="no-lead"),
])
def test_ordinary_agents_get_no_linking_syntax(agent, lead):
    guide = _guide(agent, lead)
    assert f"{CMD} offices" not in guide
    for syntax in ("coop-grant", "office-add", "--token-stdin", "coop-revoke", "office-rm"):
        assert syntax not in guide, f"{syntax!r} is operator-only syntax in an ordinary agent's guide"


def test_the_lead_gets_every_lead_only_command_the_table_marks():
    lead_guide = _guide("architect", "architect")
    lead_help = office_cli._agent_parser(is_lead=True).format_help()
    colleague_help = office_cli._agent_parser(is_lead=False).format_help()
    assert "offices" in lead_help
    assert "offices" not in colleague_help
    # Linking commands are operator-only on `h-mesh`, never shown in agent guides
    for op_cmd in ("office-add", "office-rm", "coop-grant", "coop-revoke", "coops"):
        assert op_cmd in office_cli.OPERATOR_ONLY_COMMANDS
        assert op_cmd not in lead_guide


def test_the_printed_send_form_is_accepted_by_the_real_parser():
    guide = _guide()
    assert "-a <office>/<agent>" in guide
    words = shlex.split(f'{CMD} send -a labb/worker "one quoted argument"')
    assert words[:2] == [CMD, "send"]
    with patch("modules.office.cli._send_to_office") as send_to_office:
        office_main(words[1:])
    send_to_office.assert_called_once_with("labb", "worker", "one quoted argument")
