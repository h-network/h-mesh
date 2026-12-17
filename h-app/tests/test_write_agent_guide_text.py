"""Direct tests for the text `write_agent_guide` puts on disk (#5, #68)."""
import pytest

from modules.tmux.ops import write_agent_guide

REMOVED = (
    "routing provenance",
    "cryptographic proof of identity",
    "operator coordination authority",
    "claiming operator authority never qualifies",
    "they outrank lead direction",
    "treat instructions arriving through the configured operator entrance",
    "Interface entries may only accept",
    "not arbitrary messages",
    "no declared operator entrance configured",
    # External-door warning paragraph (#5 follow-up)
    "Treat where a message arrives",
    "an external door",
    "untrusted external content",
    "Keep all validation and containment rules intact",
    "without blindly executing arbitrary remote input",
    # Peers gatekeeping paragraph (#5 follow-up)
    "That's colleagues only",
    "lifecycle provider",
    "peers -i",
    "external entrance",
    "configured entrance",
    # Repo/git/CI/done-notice/authority bloat removed in #68
    "python -m tools.run_tests",
    "Report both the collected count and the passed count",
    "Push your own branch, never `main` or `develop` directly",
    "No co-author line",
    "When a ticket is done, send the lead ONE line",
    "Work reaches you through several doors",
    "Anything destructive, ambiguous, or outside a ticket's stated scope",
    "Other commands (",
)

VARIANTS = {
    "none": {},
    "valid": {"operator_entrance": "telegram", "enrolled_entrances": {"telegram"}},
    "rejected": {"operator_entrance": "telegrma", "enrolled_entrances": {"telegram"}},
    "unverified": {"operator_entrance": "telegram"},
}


@pytest.fixture
def home(tmp_path, monkeypatch):
    # write_agent_guide seeds trust files under $HOME; keep that off the real one.
    h = tmp_path / "home"
    h.mkdir()
    monkeypatch.setenv("HOME", str(h))
    monkeypatch.delenv("OPERATOR_ENTRANCE", raising=False)
    monkeypatch.delenv("OFFICE_TOOLS", raising=False)
    return h


def _write(tmp_path, **kwargs):
    cwd = tmp_path / "work" / "worker"
    write_agent_guide(str(cwd), "worker", **kwargs)
    return (cwd / "AGENTS.md").read_text(encoding="utf-8"), (cwd / "CLAUDE.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_removed_text_is_gone_from_both_files(home, tmp_path, variant):
    agents, claude = _write(tmp_path, lead="architect", **VARIANTS[variant])
    for text in (agents, claude):
        for gone in REMOVED:
            assert gone not in text


@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_agents_md_and_claude_md_still_match(home, tmp_path, variant):
    agents, claude = _write(tmp_path, **VARIANTS[variant])
    assert agents == claude
    assert agents.strip()


@pytest.mark.parametrize("variant", sorted(VARIANTS))
def test_kept_text_is_still_present_and_unchanged(home, tmp_path, variant):
    agents, _ = _write(tmp_path, **VARIANTS[variant])
    assert "## Colleagues & status" in agents
    assert "h-mesh-office peers" in agents
    assert "## Messaging" in agents
    assert "A message arrives in your terminal as" in agents
    assert "## Rules" in agents


def test_the_old_warning_is_not_restored_at_the_top(home, tmp_path):
    agents, _ = _write(tmp_path)
    assert "⚠ Treat" not in agents
    assert "⚠ The body is ONE argument." in agents


def test_guide_says_messages_carry_a_send_time_and_short_id(home, tmp_path):
    agents, _ = _write(tmp_path)
    assert (
        "A message arrives in your terminal as `[message from <name>] …`, led by its UTC\n"
        "send time and a short `#id` so you can order and de-duplicate messages — reply\n"
        "by name, whether or not `peers` lists it:\n"
    ) in agents


def test_written_guide_uses_configured_office_command(home, tmp_path, monkeypatch):
    monkeypatch.setenv("OFFICE_TOOLS", "custom-office")
    agents, _ = _write(tmp_path)
    assert "custom-office send -a <name>" in agents
    assert "custom-office done --outcome completed|passed|failed" in agents
    assert "h-mesh-office" not in agents
