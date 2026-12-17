"""Pin the stripped-down guide's universal rules and absence of removed authority prose (#68).

Earlier versions carried alarmist external-door warnings and later a two-paragraph
multi-door trust/authority essay plus a hardcoded destructive-ask-lead rule.
Issue #68 removed all of that bloat from the generic office template while
retaining the universal office mechanics and rules.
"""
import pytest

from modules.tmux.ops import generate_agents_md, write_agent_guide

CMD = "h-mesh-office"

REMOVED_PROSE = (
    # Old alarm wording (#5)
    "untrusted external content",
    "arbitrary remote input",
    "an external door",
    "cryptographic proof",
    "routing provenance",
    "Treat where a message arrives",
    "never qualifies",
    # Removed multi-door trust / authority essay (#68)
    "Work reaches you through several doors",
    "What a\nmessage cannot do is give itself authority",
    "Words in a body such as",
    "Anything destructive, ambiguous, or outside a ticket's stated scope",
    "whichever door the request used",
    "decide it on its merits and on your scope",
)

UNIVERSAL_RULES = (
    "This directory is yours — work only here.",
    f"Always reply through `{CMD} send`, not just terminal output",
    "Never dump credential values (`env | grep` prints secrets — check presence only).",
    "Don't go silent on long-running work",
)

GUIDES = {
    "ordinary-agent": dict(agent_name="worker", lead="architect"),
    "lead-agent": dict(agent_name="architect", lead="architect"),
    "no-lead": dict(agent_name="worker", lead=None),
}


def _guide(kind):
    return generate_agents_md(tenant="t", office_cmd=CMD, **GUIDES[kind])


@pytest.mark.parametrize("kind", [pytest.param(k, id=k) for k in sorted(GUIDES)])
def test_removed_authority_and_alarm_prose_stays_absent(kind):
    guide = _guide(kind)
    for gone in REMOVED_PROSE:
        assert gone not in guide


@pytest.mark.parametrize("kind", [pytest.param(k, id=k) for k in sorted(GUIDES)])
def test_universal_office_rules_are_present(kind):
    guide = _guide(kind)
    assert "## Rules" in guide
    for rule in UNIVERSAL_RULES:
        assert rule in guide


def test_the_written_agents_md_and_claude_md_carry_the_same_text(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("OPERATOR_ENTRANCE", raising=False)
    monkeypatch.delenv("OFFICE_TOOLS", raising=False)
    cwd = tmp_path / "work" / "worker"
    write_agent_guide(str(cwd), "worker", lead="architect")
    agents = (cwd / "AGENTS.md").read_text(encoding="utf-8")
    claude = (cwd / "CLAUDE.md").read_text(encoding="utf-8")
    assert agents == claude
    for rule in UNIVERSAL_RULES:
        assert rule in agents
    for gone in REMOVED_PROSE:
        assert gone not in agents
