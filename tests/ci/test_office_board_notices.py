"""#18: `add` notifies the assignee, `done` notifies the creator.

Notices are ordinary Message envelopes written through the real send() into
the sender's egress list on real isolated Redis, so they appear in the mesh
log like any other and debounce uses real Redis SET NX EX.
"""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

TESTS_DIR = Path(__file__).resolve().parents[1]
H_APP = TESTS_DIR.parent / "h-app"
for _p in (str(TESTS_DIR), str(H_APP)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from _office_redis_helper import isolated_office_redis
from core.envelope import parse
from modules.office import cli as office_cli
from modules.office.cli import main as office_main
from test_office_cli import _env, _ticket


@pytest.fixture
def office():
    with isolated_office_redis(tenant_prefix="notices") as ctx:
        yield ctx


def _run(office, agent, argv):
    with patch("modules.office.cli._context", return_value=(office.r, office.pod, office.tenant, agent)):
        office_main(argv)


def _sent(office, agent):
    return [parse(raw) for raw in office.r.lrange(office.key(agent, "egress"), 0, -1)]


def _doing(office, agent, **extra):
    office.r.rpush(
        office.key(agent, "tasks.doing"),
        json.dumps(_ticket(agent, status="doing", **extra)),
    )


def test_add_sends_the_ticket_then_an_assignment_notice(office, monkeypatch, capsys):
    _env(monkeypatch)
    office.seed_registry({"architect": "tmux", "backend": "tmux"})
    _run(office, "architect", ["add", "-a", "backend", "-t", "fix the thing", "-d", "details"])
    ticket_id = capsys.readouterr().out.strip()
    ticket, notice = _sent(office, "architect")
    assert ticket["kind"] == "AddTicket" and notice["kind"] == "Message"
    assert notice["l2"]["destination"] == "backend"
    text = notice["payload"]["text"]
    assert ticket_id[:8] in text and "fix the thing" in text and "architect assigned you" in text
    assert "no reply needed" in text


def test_a_bulk_add_announces_only_the_first_ticket_per_window(office, monkeypatch):
    _env(monkeypatch)
    office.seed_registry({"architect": "tmux", "backend": "tmux"})
    for n in range(4):
        _run(office, "architect", ["add", "-a", "backend", "-t", f"t{n}", "-d", "d"])
    kinds = [e["kind"] for e in _sent(office, "architect")]
    assert kinds.count("AddTicket") == 4 and kinds.count("Message") == 1
    ttl = office.r.ttl(office.key("backend", "notice.add"))
    assert 0 < ttl <= office_cli._ADD_NOTICE_WINDOW_SECONDS


def test_different_targets_are_debounced_independently(office, monkeypatch):
    _env(monkeypatch)
    office.seed_registry({"architect": "tmux", "backend": "tmux", "frontend": "tmux"})
    _run(office, "architect", ["add", "-a", "backend", "-t", "a", "-d", "d"])
    _run(office, "architect", ["add", "-a", "frontend", "-t", "b", "-d", "d"])
    assert [e["kind"] for e in _sent(office, "architect")].count("Message") == 2


def test_add_no_notify_and_self_add_send_no_notice(office, monkeypatch):
    _env(monkeypatch)
    office.seed_registry({"architect": "tmux", "backend": "tmux"})
    _run(office, "architect", ["add", "-a", "backend", "-t", "a", "-d", "d", "--no-notify"])
    _run(office, "architect", ["add", "-a", "architect", "-t", "mine", "-d", "d"])
    assert {e["kind"] for e in _sent(office, "architect")} == {"AddTicket"}


def test_a_failing_notice_does_not_fail_add(office, monkeypatch, capsys):
    _env(monkeypatch)
    office.seed_registry({"architect": "tmux", "backend": "tmux"})
    with patch("modules.office.cli._message", side_effect=RuntimeError("boom")):
        _run(office, "architect", ["add", "-a", "backend", "-t", "a", "-d", "d"])
    captured = capsys.readouterr()
    assert len(captured.out.strip()) == 32          # the ticket id still printed
    assert "notice to backend was not sent" in captured.err


def test_done_notifies_the_creator_with_the_outcome(office, monkeypatch, capsys):
    _env(monkeypatch, agent="worker")
    office.seed_registry({"architect": "tmux", "worker": "tmux"})
    _doing(office, "worker", created_by="architect", title="ship it")
    _run(office, "worker", ["done", "--outcome", "passed"])
    (notice,) = _sent(office, "worker")
    assert notice["kind"] == "Message" and notice["l2"]["destination"] == "architect"
    text = notice["payload"]["text"]
    assert "worker finished ticket a1b2c3d4" in text and "ship it" in text and "(passed)" in text
    assert "no reply needed" in text
    assert capsys.readouterr().out.strip() == 'done a1b2c3d4: "ship it" (passed)'


@pytest.mark.parametrize("creator, flags", [
    ("worker", []),                 # self-created
    ("architect", ["--no-notify"]),
    ("ghost", []),                  # creator not enrolled any more
])
def test_done_sends_no_notice_when_it_should_not(creator, flags, office, monkeypatch):
    _env(monkeypatch, agent="worker")
    office.seed_registry({"architect": "tmux", "worker": "tmux"})
    _doing(office, "worker", created_by=creator)
    _run(office, "worker", ["done", "--outcome", "completed", *flags])
    assert _sent(office, "worker") == []
    assert office.r.llen(office.key("worker", "tasks.done")) == 1        # still closed


def test_cancel_and_return_send_no_notice(office, monkeypatch):
    _env(monkeypatch, agent="worker")
    office.seed_registry({"architect": "tmux", "worker": "tmux"})
    _doing(office, "worker", created_by="architect")
    _run(office, "worker", ["cancel"])
    assert _sent(office, "worker") == []


def test_a_failing_done_notice_does_not_fail_done(office, monkeypatch, capsys):
    _env(monkeypatch, agent="worker")
    office.seed_registry({"architect": "tmux", "worker": "tmux"})
    _doing(office, "worker", created_by="architect")
    with patch("modules.office.cli._message", side_effect=RuntimeError("boom")):
        _run(office, "worker", ["done", "--outcome", "completed"])
    captured = capsys.readouterr()
    assert captured.out.startswith("done a1b2c3d4")
    assert "notice to architect was not sent" in captured.err
    assert office.r.llen(office.key("worker", "tasks.done")) == 1


def test_a_multi_target_add_notifies_each_assignee_once(office, monkeypatch):
    _env(monkeypatch)
    office.seed_registry({"architect": "tmux", "backend": "tmux", "frontend": "tmux"})
    _run(office, "architect", ["add", "-a", "backend,frontend", "-t", "t", "-d", "d"])
    sent = _sent(office, "architect")
    assert [e["kind"] for e in sent] == ["AddTicket", "Message", "AddTicket", "Message"]
    assert [e["l2"]["destination"] for e in sent if e["kind"] == "Message"] == ["backend", "frontend"]
