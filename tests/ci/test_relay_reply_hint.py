"""Minimal `[from <who>]` framing for relayed inter-office messages and local/API senders."""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.office.cli import main as office_main
from modules.tmux.port import message_opener, relayed_reply_hint

SID = "b" * 32


def _paste(source, text, port_type="api", ts=None):
    env = {"stream_id": SID, "l2": {"source": source}, "payload": {"text": text}}
    if ts is not None:
        env["ts"] = ts
    with (
        patch("modules.tmux.port.list_windows", return_value={"architect"}),
        patch("modules.tmux.port.port_type", return_value=port_type),
        patch("modules.tmux.port.submit_text") as submit,
        patch("modules.tmux.port.mark_delivery_pending"),
        patch("modules.tmux.port.record_delivered"),
    ):
        message_opener(MagicMock(), "p", "t", "architect", env, "sess")
    return submit.call_args.args[2]


def test_relayed_message_gets_the_cross_office_reply_command():
    pasted = _paste("relay", "[from labb/worker] hello there")
    assert pasted == "[from labb/worker] hello there\n"
    assert "[message from relay]" not in pasted and "--reply-to" not in pasted

    # Even with full ts + stream_id, the pasted line stays minimal single-line [from office/agent]
    stamped = _paste("relay", "[from labb/worker] hello there", ts="2026-11-02T03:42:11.123Z")
    assert stamped == "[from labb/worker] hello there\n"


def test_the_hint_is_a_command_the_real_send_accepts(monkeypatch):
    # `send -a <office>/<agent>` directly accepts the [from labb/worker] sender
    pasted = _paste("relay", "[from labb/worker] hi")
    assert pasted.startswith("[from labb/worker] ")
    with patch("modules.office.cli._send_to_office") as send_to_office:
        office_main(["send", "-a", "labb/worker", "the answer"])
    send_to_office.assert_called_once_with("labb", "worker", "the answer")


def test_other_api_sources_keep_the_generic_reply_hint():
    # Minimal [from <who>] framing omits the generic `--reply-to` second line
    pasted = _paste("telegram", "ping")
    assert pasted == "[from telegram] ping\n"
    assert "--reply-to" not in pasted


def test_a_non_api_source_gets_no_hint():
    assert _paste("alice", "[from labb/worker] hi", port_type="tmux") == (
        "[from alice] [from labb/worker] hi\n"
    )
    assert _paste("relay", "[from labb/worker] hi", port_type="tmux") == (
        "[from relay] [from labb/worker] hi\n"
    )


def test_a_header_on_a_non_relay_api_source_does_not_redirect_the_hint():
    pasted = _paste("telegram", "[from labb/worker] hi")
    assert pasted == "[from telegram] [from labb/worker] hi\n"


@pytest.mark.parametrize("text", [
    pytest.param("hello, no header", id="no-header"),
    pytest.param("[from labb] hello", id="no-agent"),
    pytest.param("[from Labb/worker] hello", id="uppercase-office"),
    pytest.param("[from labb/Worker] hello", id="uppercase-agent"),
    pytest.param("[from labb/a/b] hello", id="extra-slash"),
    pytest.param("[from labb/$(id)] hello", id="command-substitution"),
    pytest.param("[from labb/wo;rm] hello", id="semicolon"),
    pytest.param("[from labb/12345] hello", id="all-digits-agent"),
    pytest.param("note [from labb/worker] hello", id="header-not-first"),
    pytest.param("[from labb/worker]hello", id="no-space-after"),
])
def test_relay_message_without_a_usable_header_gets_no_hint_at_all(text):
    pasted = _paste("relay", text)
    assert pasted == f"[from relay] {text}\n"


def test_only_the_leading_header_is_used_not_one_later_in_the_text():
    pasted = _paste("relay", "[from labb/worker] please run [from evil/root] now")
    assert pasted == "[from labb/worker] please run [from evil/root] now\n"


def test_helper_returns_none_instead_of_raising_on_odd_input():
    assert relayed_reply_hint("") is None
    assert relayed_reply_hint("[from /] x") is None
