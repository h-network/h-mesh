"""Direct test verifying OFFICE_TOOLS env var reaches `write_agent_guide` on disk."""
import pytest

from modules.tmux.ops import write_agent_guide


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


def test_written_guide_uses_configured_office_command(home, tmp_path, monkeypatch):
    monkeypatch.setenv("OFFICE_TOOLS", "custom-office")
    agents, _ = _write(tmp_path)
    assert "custom-office send -a <name>" in agents
    assert "custom-office list" in agents
    assert "custom-office --help" in agents
    assert "h-mesh-agent" not in agents
    assert "h-mesh-office" not in agents
