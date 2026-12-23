import os
import sys
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.channels import DeadLetter
from lib.agentlifecycle.lifecycle import SwitchPortRejection, _IncompleteLifecycle
from modules.office import port


POD = "testpod"
TENANT = "testtenant"


def test_lifecycle_validation_failure_is_explicit_rejection():
    with pytest.raises(DeadLetter):
        port._lifecycle_opener(
            port.start_agent, r=MagicMock(), pod=POD, tenant=TENANT,
            envelope={"payload": {"agent": "worker", "profile": "bad profile!"}},
            replace_window=MagicMock(), available_profiles=lambda *_: None,
        )


def test_lifecycle_unknown_failure_is_not_misclassified_as_rejection():
    r = MagicMock()
    r.set.side_effect = ValueError("redis encoder rejected after write attempt")
    with pytest.raises(_IncompleteLifecycle, match="outcome UNKNOWN"):
        port._lifecycle_opener(
            port.start_agent, r=r, pod=POD, tenant=TENANT,
            envelope={"payload": {"agent": "worker"}},
            replace_window=MagicMock(), available_profiles=lambda *_: None,
        )


def test_late_validation_rejection_writes_nothing_and_is_dead_letterable():
    r = MagicMock()
    with pytest.raises(DeadLetter, match="payload.resume must be a boolean"):
        port._lifecycle_opener(
            port.start_agent, r=r, pod=POD, tenant=TENANT,
            envelope={"payload": {"agent": "worker", "resume": "yes"}},
            replace_window=MagicMock(), available_profiles=lambda *_: None,
        )

    # The harm is partial desired state followed by a dead-letter verdict.
    # A proven rejection must reach the dead path with no lifecycle writes.
    assert r.method_calls == []


@patch("modules.office.port.receive")
@patch("modules.office.port.start_agent")
@patch("modules.office.port.run_tmux", return_value=(0, "", ""))
@patch("modules.office.port.resume_agent")
def test_deliver_office_wires_lifecycle_openers(mock_resume, mock_tmux, mock_start, mock_receive):
    r = MagicMock()
    r.hget.return_value = None
    port.deliver_office(
        r, pod=POD, tenant=TENANT, agent="host", session_name="session", socket="sock"
    )

    kwargs = mock_receive.call_args.kwargs
    openers = kwargs["openers"]
    assert set(openers) == {"StartAgent", "StopAgent", "PauseAgent", "ResumeAgent", "SwitchPort"}
    assert kwargs["module"] == "office"
    assert kwargs["timeout"] == 0
    assert kwargs["blocking"] is False

    start_env = {"kind": "StartAgent", "payload": {"agent": "new-agent"}}
    openers["StartAgent"](start_env)
    start_kw = mock_start.call_args.kwargs
    assert start_kw["envelope"] is start_env
    assert start_kw["available_profiles"](POD, TENANT) is None
    with patch("modules.office.port.kill_window", return_value=(0, "", "")) as kill:
        start_kw["replace_window"]("new-agent")
    kill.assert_called_once_with("session", "new-agent", socket="sock")

    openers["ResumeAgent"]({"kind": "ResumeAgent", "payload": {"agent": "bob"}})
    resume_kw = mock_resume.call_args.kwargs
    resume_kw["resume_window"]("bob")
    mock_tmux.assert_called_once_with(
        "send-keys", "-t", "session:bob", "startAgent --resume", "Enter", socket="sock"
    )
    with patch("modules.office.port.subprocess.Popen") as popen:
        resume_kw["kick_agent"]("bob")
    popen.assert_called_once_with([sys.executable, "-m", "modules.tmux.port", "bob"])


@patch("modules.office.port.receive")
@patch("modules.office.port.switch_port")
def test_deliver_office_wires_the_switchport_opener_to_the_swap_hooks(mock_switch, mock_receive):
    r = MagicMock()
    r.hget.return_value = None
    port.deliver_office(r, pod=POD, tenant=TENANT, agent="host", session_name="session", socket="sock")
    opener = mock_receive.call_args.kwargs["openers"]["SwitchPort"]

    envelope = {"kind": "SwitchPort", "payload": {"agent": "bob", "port_type": "tmux"}}
    opener(envelope)
    kwargs = mock_switch.call_args.kwargs
    assert (kwargs["r"], kwargs["pod"], kwargs["tenant"], kwargs["envelope"]) == (r, POD, TENANT, envelope)
    hooks = kwargs["hooks"]
    with patch("modules.office.port.kill_window", return_value=(0, "", "")) as kill:
        hooks.kill_window("bob")
    kill.assert_called_once_with("session", "bob", socket="sock")
    with patch("modules.office.port.subprocess.Popen") as popen:
        hooks.kick_agent("bob")
    popen.assert_called_once_with([sys.executable, "-m", "modules.tmux.port", "bob"])

    # a swap the host refuses is a dead letter (reason in the message), never an unresolved opener
    mock_switch.side_effect = SwitchPortRejection("drain_timeout", "turn still running")
    with pytest.raises(DeadLetter, match="drain_timeout"):
        opener(envelope)
    mock_switch.side_effect = RuntimeError("redis went away")
    with pytest.raises(RuntimeError):
        opener(envelope)


@patch("modules.office.port.receive")
@patch("modules.office.port.resume_agent")
def test_resume_kick_targets_the_agents_own_port_module(mock_resume, mock_receive):
    for registered, module in (("headless", "modules.headless.port"), ("tmux", "modules.tmux.port"),
                               ("openshell", "modules.openshell.port"), (None, "modules.tmux.port"),
                               ("api", "modules.tmux.port")):
        r = MagicMock()
        r.hget.return_value = registered
        port.deliver_office(r, pod=POD, tenant=TENANT, agent="host", session_name="session")
        mock_receive.call_args.kwargs["openers"]["ResumeAgent"](
            {"kind": "ResumeAgent", "payload": {"agent": "bob"}}
        )
        with patch("modules.office.port.subprocess.Popen") as popen:
            mock_resume.call_args.kwargs["kick_agent"]("bob")
        popen.assert_called_once_with([sys.executable, "-m", module, "bob"])


def test_nested_kick_preserves_switch_custody_pipe():
    read_fd, write_fd = os.pipe()
    try:
        with (
            patch.dict(os.environ, {"H_MESH_LOG_FILE": f"/proc/self/fd/{write_fd}"}),
            patch("modules.office.port.subprocess.Popen") as popen,
        ):
            port._kick("bob")
        popen.assert_called_once_with(
            [sys.executable, "-m", "modules.tmux.port", "bob"],
            pass_fds=(write_fd,),
        )
    finally:
        os.close(read_fd)
        os.close(write_fd)


@patch("modules.office.port.receive")
def test_tmux_callback_failure_is_not_silenced(mock_receive):
    r = MagicMock()
    port.deliver_office(r, pod=POD, tenant=TENANT, agent="host", session_name="session")
    with patch("modules.office.port.kill_window", return_value=(1, "", "missing")):
        with patch("modules.office.port.stop_agent") as mock_stop:
            mock_receive.call_args.kwargs["openers"]["StopAgent"]({"payload": {"agent": "bob"}})
            callback = mock_stop.call_args.kwargs["kill_window"]
            with pytest.raises(RuntimeError, match="kill-window failed: missing"):
                callback("bob")


@patch("modules.office.port.deliver_office")
@patch("modules.office.port.delivery_lock")
@patch("modules.office.port.redis.Redis.from_url")
def test_main_owns_redis_and_delivery_lock(mock_from_url, mock_lock, mock_deliver, monkeypatch):
    r = MagicMock()
    r.get.return_value = None
    mock_from_url.return_value = r
    mock_lock.return_value.__enter__.return_value = None
    monkeypatch.setenv("POD", POD)
    monkeypatch.setenv("TENANT", TENANT)
    monkeypatch.setenv("REDIS_URL", "redis://example/4")

    port.main(["host"])

    mock_from_url.assert_called_once_with("redis://example/4")
    mock_lock.assert_called_once_with(r, pod=POD, tenant=TENANT, agent="host")
    mock_deliver.assert_called_once_with(r, pod=POD, tenant=TENANT, agent="host")


def test_main_requires_agent(capsys):
    with pytest.raises(SystemExit) as exc:
        port.main([])
    assert exc.value.code == 1
    assert "modules.office.port <agent>" in capsys.readouterr().err
