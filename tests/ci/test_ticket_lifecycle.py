"""`office reopen` and `office note`: durable ticket lifecycle (#22)."""

import io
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

from _office_redis_helper import isolated_office_redis, lrange_json, lrange_str
from lib.board_interaction import NOTE_MAX_CHARS, NOTES_MAX, normalize_ticket, serialize_ticket
from modules.office.cli import main as office_main
from test_office_cli import _env, _ticket

ME = "architect"


@pytest.fixture
def office():
    with isolated_office_redis(tenant_prefix="lifecycle") as ctx:
        yield ctx


def key(office, state):
    return office.key(ME, f"tasks.{state}")


def run(office, argv, monkeypatch):
    _env(monkeypatch)
    with patch("modules.office.cli._context", return_value=(office.r, office.pod, office.tenant, ME)):
        office_main(argv)


def done_ticket(task_id="done0001", **extra):
    fields = {
        "status": "done", "done_ts": "2026-11-01T00:00:00.000Z",
        "started_ts": "2026-10-31T00:00:00.000Z", "outcome": "failed",
    }
    fields.update(extra)
    return _ticket(ME, task_id=task_id, **fields)


# --- reopen ----------------------------------------------------------------


def test_reopen_moves_done_to_doing_and_keeps_the_old_verdict_as_a_note(office, monkeypatch, capsys):
    office.r.rpush(key(office, "done"), json.dumps(done_ticket()))
    run(office, ["reopen", "done0001"], monkeypatch)

    assert office.r.llen(key(office, "done")) == 0
    saved = lrange_json(office.r, key(office, "doing"))[0]
    assert saved["status"] == "doing"
    assert saved["done_ts"] is None
    assert "outcome" not in saved
    assert saved["started_ts"] not in (None, "2026-10-31T00:00:00.000Z")  # a fresh doing age
    assert [n["text"] for n in saved["notes"]] == ["reopened; was done (failed)"]
    assert saved["notes"][0]["by"] == ME
    assert json.loads(capsys.readouterr().out)["id"] == "done0001"


def test_reopen_todo_queues_it_without_starting(office, monkeypatch):
    office.r.rpush(key(office, "done"), json.dumps(done_ticket()))
    office.r.rpush(key(office, "doing"), json.dumps(_ticket(ME, task_id="busy", status="doing")))
    run(office, ["reopen", "done0001", "--todo"], monkeypatch)

    saved = lrange_json(office.r, key(office, "todo"))[0]
    assert saved["status"] == "todo" and saved["started_ts"] is None
    assert office.r.llen(key(office, "doing")) == 1  # the one-doing invariant is untouched


def test_reopen_refuses_when_something_is_already_doing_and_changes_nothing(office, monkeypatch, capsys):
    original = json.dumps(done_ticket())
    office.r.rpush(key(office, "done"), original)
    office.r.rpush(key(office, "doing"), json.dumps(_ticket(ME, task_id="busy", status="doing")))
    with pytest.raises(SystemExit) as exc:
        run(office, ["reopen", "done0001"], monkeypatch)
    assert exc.value.code == 1
    assert "reopen with --todo" in capsys.readouterr().err
    assert lrange_str(office.r, key(office, "done")) == [original]
    assert office.r.llen(key(office, "doing")) == 1


def test_reopen_a_cancelled_ticket_records_that_it_was_cancelled(office, monkeypatch):
    office.r.rpush(key(office, "done"), json.dumps(done_ticket(status="cancelled", outcome=None)))
    run(office, ["reopen", "done0001"], monkeypatch)
    saved = lrange_json(office.r, key(office, "doing"))[0]
    assert saved["notes"][0]["text"] == "reopened; was cancelled"


def test_reopen_twice_accumulates_history_instead_of_replacing_it(office, monkeypatch):
    office.r.rpush(key(office, "done"), json.dumps(done_ticket(outcome="failed")))
    run(office, ["reopen", "done0001"], monkeypatch)
    run(office, ["done", "--outcome", "passed"], monkeypatch)
    run(office, ["reopen", "done0001"], monkeypatch)
    texts = [n["text"] for n in lrange_json(office.r, key(office, "doing"))[0]["notes"]]
    assert texts == ["reopened; was done (failed)", "reopened; was done (passed)"]


def test_reopen_only_sees_finished_tickets_on_your_own_board(office, monkeypatch, capsys):
    office.r.rpush(key(office, "todo"), json.dumps(_ticket(ME, task_id="todo0001")))
    with pytest.raises(SystemExit):
        run(office, ["reopen", "todo0001"], monkeypatch)
    assert "no finished task matches" in capsys.readouterr().err
    assert office.r.llen(key(office, "todo")) == 1


def test_reopen_ambiguous_prefix_is_refused(office, monkeypatch, capsys):
    office.r.rpush(
        key(office, "done"),
        json.dumps(done_ticket("aaaa0001")),
        json.dumps(done_ticket("aaaa0002")),
    )
    with pytest.raises(SystemExit):
        run(office, ["reopen", "aaaa"], monkeypatch)
    assert "ambiguous" in capsys.readouterr().err
    assert office.r.llen(key(office, "done")) == 2


# --- note ------------------------------------------------------------------


def test_note_appends_to_the_doing_ticket_in_place(office, monkeypatch, capsys):
    office.r.rpush(key(office, "doing"), json.dumps(_ticket(ME, task_id="work0001", status="doing")))
    run(office, ["note", "tried A; found B"], monkeypatch)
    run(office, ["note", "second finding"], monkeypatch)

    saved = lrange_json(office.r, key(office, "doing"))[0]
    assert [n["text"] for n in saved["notes"]] == ["tried A; found B", "second finding"]
    assert all(n["by"] == ME and n["ts"].endswith("Z") for n in saved["notes"])
    assert office.r.llen(key(office, "doing")) == 1
    assert "noted work0001 (2 on ticket)" in capsys.readouterr().out


def test_note_preserves_every_unknown_field_and_the_queue_position(office, monkeypatch):
    first = _ticket(ME, task_id="first", external_ref="keep", future={"a": [1, 2]})
    second = _ticket(ME, task_id="second")
    office.r.rpush(key(office, "todo"), json.dumps(first), json.dumps(second))
    run(office, ["note", "-i", "first", "context"], monkeypatch)

    rows = lrange_json(office.r, key(office, "todo"))
    saved = rows[0]
    assert saved["external_ref"] == "keep" and saved["future"] == {"a": [1, 2]}
    assert saved["notes"][0]["text"] == "context"
    assert rows[1]["id"] == "second"


def test_note_survives_take_done_and_return_round_trips(office, monkeypatch):
    office.r.rpush(key(office, "todo"), json.dumps(_ticket(ME, task_id="trip0001")))
    run(office, ["note", "-i", "trip0001", "before taking"], monkeypatch)
    run(office, ["take"], monkeypatch)
    run(office, ["note", "while doing"], monkeypatch)
    run(office, ["return"], monkeypatch)
    run(office, ["take"], monkeypatch)
    run(office, ["done", "--outcome", "completed"], monkeypatch)
    notes = lrange_json(office.r, key(office, "done"))[0]["notes"]
    assert [n["text"] for n in notes] == ["before taking", "while doing"]


def test_note_needs_an_open_ticket_and_says_how_to_reach_a_finished_one(office, monkeypatch, capsys):
    office.r.rpush(key(office, "done"), json.dumps(done_ticket()))
    with pytest.raises(SystemExit):
        run(office, ["note", "x"], monkeypatch)
    assert "you have no open task" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        run(office, ["note", "-i", "done0001", "x"], monkeypatch)
    assert "office reopen" in capsys.readouterr().err


def test_note_from_stdin_keeps_multiline_text(office, monkeypatch):
    office.r.rpush(key(office, "doing"), json.dumps(_ticket(ME, task_id="work0001", status="doing")))
    monkeypatch.setattr(sys, "stdin", io.StringIO("line one\nline two\n"))
    run(office, ["note", "--stdin"], monkeypatch)
    assert lrange_json(office.r, key(office, "doing"))[0]["notes"][0]["text"] == "line one\nline two"


@pytest.mark.parametrize("text", ["", "   \n"], ids=["empty", "blank"])
def test_empty_note_is_refused(office, monkeypatch, capsys, text):
    office.r.rpush(key(office, "doing"), json.dumps(_ticket(ME, task_id="work0001", status="doing")))
    with pytest.raises(SystemExit):
        run(office, ["note", text], monkeypatch)
    # The shared text resolver (since the lead branch's change) rejects an empty
    # body itself, with its own wording; either refusal is the contract.
    err = capsys.readouterr().err
    assert "message text is empty" in err or "note cannot be empty" in err
    assert "notes" not in lrange_json(office.r, key(office, "doing"))[0]


def test_oversized_note_is_refused_not_truncated(office, monkeypatch, capsys):
    stored = json.dumps(_ticket(ME, task_id="work0001", status="doing"))
    office.r.rpush(key(office, "doing"), stored)
    with pytest.raises(SystemExit):
        run(office, ["note", "x" * (NOTE_MAX_CHARS + 1)], monkeypatch)
    assert f"the limit is {NOTE_MAX_CHARS}" in capsys.readouterr().err
    assert lrange_str(office.r, key(office, "doing")) == [stored]


def test_note_cap_refuses_instead_of_dropping_history(office, monkeypatch, capsys):
    notes = [{"ts": "t", "by": ME, "text": str(i)} for i in range(NOTES_MAX)]
    stored = json.dumps(_ticket(ME, task_id="work0001", status="doing", notes=notes))
    office.r.rpush(key(office, "doing"), stored)
    with pytest.raises(SystemExit):
        run(office, ["note", "one too many"], monkeypatch)
    assert "nothing was added or dropped" in capsys.readouterr().err
    assert lrange_str(office.r, key(office, "doing")) == [stored]


def test_note_refuses_a_ticket_with_duplicate_fields(office, monkeypatch, capsys):
    stored = '{"v":1,"id":"dup0001","title":"a","title":"b","status":"doing"}'
    office.r.rpush(key(office, "doing"), stored)
    with pytest.raises(SystemExit):
        run(office, ["note", "x"], monkeypatch)
    assert "duplicate fields" in capsys.readouterr().err
    assert lrange_str(office.r, key(office, "doing")) == [stored]


# --- shared shape ----------------------------------------------------------


def test_normalize_keeps_only_well_formed_notes():
    ticket = _ticket(ME, notes=[
        {"ts": "t", "by": "a", "text": "ok", "extra": 1},
        {"ts": "t", "by": "a"},
        {"ts": 1, "by": "a", "text": "bad ts"},
        "not a dict",
    ])
    assert normalize_ticket(serialize_ticket(ticket))["notes"] == [{"ts": "t", "by": "a", "text": "ok"}]
    assert "notes" not in normalize_ticket(serialize_ticket(_ticket(ME, notes="nope")))


def test_list_shows_the_note_count(office, monkeypatch, capsys):
    office.r.rpush(key(office, "doing"), json.dumps(_ticket(ME, task_id="work0001", status="doing")))
    run(office, ["note", "one"], monkeypatch)
    capsys.readouterr()
    run(office, ["list"], monkeypatch)
    assert "notes:1" in capsys.readouterr().out
