import inspect
import json
import tomllib
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.keys import prefix
from lib import port_switch
from modules.office import cli as office_cli
from modules.office import dispatcher


def test_no_args_prints_unified_help(capsys):
    dispatcher.main([])
    out = capsys.readouterr().out
    assert "usage: h-mesh" in out
    assert "hire" in out
    assert "api" in out
    assert "start" in out
    assert "upgrade" in out
    assert "tmux-reconciler" in out


def test_office_command_delegates_with_original_argv(monkeypatch):
    target = Mock()
    monkeypatch.setattr(dispatcher.office_cli, "main", target)

    dispatcher.main(["send", "-a", "worker", "hello"])

    target.assert_called_once_with(["send", "-a", "worker", "hello"])


# Console scripts that are not dispatcher service routes (agent CLI and
# the telegram client have their own entry points).
_NOT_SERVICE_ROUTES = {"h-mesh", "h-mesh-agent", "h-mesh-clone-to-all", "h-mesh-telegram-headless"}
# Services whose main() takes the remaining argv; every other service takes none.
_ARGV_SERVICES = {"headless-port", "openshell-port", "pair", "start", "tmux-port", "upgrade", "web"}


def test_every_service_route_matches_the_published_scripts_and_argv_contract(monkeypatch):
    pyproject = tomllib.loads((Path(dispatcher.__file__).resolve().parents[3] / "pyproject.toml").read_text())
    scripts = pyproject["project"]["scripts"]
    assert scripts["h-mesh"] == "modules.office.dispatcher:main"
    assert scripts["h-mesh-agent"] == "modules.office.cli:agent_main"
    assert "h-mesh-office" not in scripts
    expected = {
        name.removeprefix("h-mesh-"): tuple(target.split(":"))
        for name, target in scripts.items()
        if name not in _NOT_SERVICE_ROUTES
    }
    routes = dispatcher._SERVICE_ROUTES
    assert {name: (route.module, route.callable_name) for name, route in routes.items()} == expected
    assert {name for name, route in routes.items() if route.accepts_argv} == _ARGV_SERVICES

    for name, route in routes.items():
        main = dispatcher._load(route)  # imports cleanly and exposes the entry point
        required = [
            p for p in inspect.signature(main).parameters.values()
            if p.default is inspect.Parameter.empty
        ]
        assert not required, name
        assert bool(inspect.signature(main).parameters) == (name in _ARGV_SERVICES), name

    for name, route in routes.items():
        target = Mock()
        loader = Mock(return_value=target)
        monkeypatch.setattr(dispatcher, "_load", loader)

        dispatcher.main([name, "--verbose"] if name in _ARGV_SERVICES else [name])

        assert loader.call_args.args[0] is route, name
        if name in _ARGV_SERVICES:
            target.assert_called_once_with(["--verbose"])
        else:
            target.assert_called_once_with()


def test_zero_argument_service_rejects_extra_arguments(monkeypatch, capsys):
    target = Mock()
    monkeypatch.setattr(dispatcher, "_load", Mock(return_value=target))

    with pytest.raises(SystemExit) as exc:
        dispatcher.main(["switch", "--unexpected"])

    assert exc.value.code == 2
    assert "switch does not accept arguments" in capsys.readouterr().err
    target.assert_not_called()


def test_unknown_command_is_an_argparse_error(capsys):
    with pytest.raises(SystemExit) as exc:
        dispatcher.main(["no-such-command"])

    assert exc.value.code == 2
    assert "unknown command: no-such-command" in capsys.readouterr().err


@pytest.mark.parametrize("alias", ["cloneToAll", "sendFile", "letGo"])
def test_camel_case_office_aliases_are_not_dispatched(alias, capsys):
    with pytest.raises(SystemExit) as exc:
        dispatcher.main([alias])

    assert exc.value.code == 2
    assert f"unknown command: {alias}" in capsys.readouterr().err


def test_service_modules_are_loaded_only_when_dispatched(monkeypatch):
    imported = []
    target = Mock()

    def import_module(name):
        imported.append(name)
        return type("Module", (), {"main": target})

    monkeypatch.setattr(dispatcher.importlib, "import_module", import_module)

    dispatcher.main(["watchdog"])

    assert imported == ["services.watchdog"]
    target.assert_called_once_with()


def test_h_mesh_agent_role_gating_help_counts_and_operator_refusal(monkeypatch, capsys):
    # Exact partition of _COMMANDS: 17 colleague (+unhold alias), 13 lead-only, 20 operator-only
    assert len(office_cli.COLLEAGUE_PRIMARY_COMMANDS) == 17
    assert len(office_cli.LEAD_ONLY_COMMANDS) == 13
    assert len(office_cli.LEAD_PRIMARY_COMMANDS) == 30
    assert len(office_cli.OPERATOR_ONLY_COMMANDS) == 20
    assert "switch-port" in office_cli.LEAD_ONLY_COMMANDS
    assert {"cluster-add", "clusters", "cluster-rm"} <= office_cli.OPERATOR_ONLY_COMMANDS
    assert office_cli.COLLEAGUE_COMMANDS.isdisjoint(office_cli.LEAD_ONLY_COMMANDS)
    assert office_cli.LEAD_COMMANDS.isdisjoint(office_cli.OPERATOR_ONLY_COMMANDS)
    assert (office_cli.LEAD_COMMANDS | office_cli.OPERATOR_ONLY_COMMANDS) == frozenset(office_cli._COMMANDS)

    # _caller_is_lead fails closed when AGENT_NAME is unset or Redis raises
    real_caller_is_lead = office_cli._caller_is_lead
    monkeypatch.delenv("AGENT_NAME", raising=False)
    assert real_caller_is_lead() is False
    monkeypatch.setenv("AGENT_NAME", "pm")
    monkeypatch.setattr(office_cli.redis.Redis, "from_url", Mock(side_effect=OSError("down")))
    assert real_caller_is_lead() is False

    # Fake Redis lead lookup: matches exact enrolled colleague lead; fails closed on
    # mismatch, None, invalid UTF-8/segment, fixed/reserved participants, or non-colleague port_type.
    class _FakeLeadRedis:
        def __init__(self, value, registry=None):
            self._value = value
            self._registry = registry or {}
            self.closed = False
        def get(self, key):
            return self._value
        def hget(self, key, field):
            return self._registry.get(field)
        def close(self):
            self.closed = True

    monkeypatch.setattr(
        office_cli.redis.Redis, "from_url",
        lambda url, **kw: _FakeLeadRedis(b"pm", {"pm": b"tmux"}),
    )
    assert real_caller_is_lead() is True
    # Non-colleague port_type (e.g. api) or unenrolled lead fails closed
    monkeypatch.setattr(
        office_cli.redis.Redis, "from_url",
        lambda url, **kw: _FakeLeadRedis(b"pm", {"pm": b"api"}),
    )
    assert real_caller_is_lead() is False
    monkeypatch.setattr(
        office_cli.redis.Redis, "from_url",
        lambda url, **kw: _FakeLeadRedis(b"pm", {}),
    )
    assert real_caller_is_lead() is False
    # Fixed/reserved participants never qualify even if stored as lead with matching AGENT_NAME and tmux port
    for reserved in ("api", "host", "relay", "all"):
        monkeypatch.setenv("AGENT_NAME", reserved)
        monkeypatch.setattr(
            office_cli.redis.Redis, "from_url",
            lambda url, res=reserved, **kw: _FakeLeadRedis(res.encode(), {res: b"tmux"}),
        )
        assert real_caller_is_lead() is False, reserved
    monkeypatch.setenv("AGENT_NAME", "pm")
    monkeypatch.setattr(
        office_cli.redis.Redis, "from_url",
        lambda url, **kw: _FakeLeadRedis(b"architect", {"architect": b"tmux", "pm": b"tmux"}),
    )
    assert real_caller_is_lead() is False
    monkeypatch.setattr(office_cli.redis.Redis, "from_url", lambda url, **kw: _FakeLeadRedis(None))
    assert real_caller_is_lead() is False
    monkeypatch.setattr(office_cli.redis.Redis, "from_url", lambda url, **kw: _FakeLeadRedis(b"\xff\xfe"))
    assert real_caller_is_lead() is False
    monkeypatch.setenv("AGENT_NAME", "Bad Name")
    monkeypatch.setattr(office_cli.redis.Redis, "from_url", lambda url, **kw: _FakeLeadRedis(b"Bad Name"))
    assert real_caller_is_lead() is False
    monkeypatch.setenv("AGENT_NAME", "pm")

    # Colleague --help lists ONLY the 17 colleague commands
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: False)
    with pytest.raises(SystemExit) as exc:
        office_cli.agent_main(["--help"])
    assert exc.value.code == 0
    colleague_help = capsys.readouterr().out
    assert "usage: h-mesh-agent" in colleague_help
    for cmd in office_cli.COLLEAGUE_PRIMARY_COMMANDS:
        assert f"  {cmd}" in colleague_help or f"{{{cmd}," in colleague_help or f",{cmd}" in colleague_help
    for forbidden in (*office_cli.LEAD_ONLY_COMMANDS, *sorted(office_cli.OPERATOR_ONLY_COMMANDS)):
        assert f"\n    {forbidden} " not in colleague_help

    # Lead --help lists all 30 colleague + lead commands and zero operator-only commands
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: True)
    with pytest.raises(SystemExit) as exc:
        office_cli.agent_main(["--help"])
    assert exc.value.code == 0
    lead_help = capsys.readouterr().out
    for cmd in office_cli.LEAD_PRIMARY_COMMANDS:
        assert f"    {cmd}" in lead_help
    for op_cmd in sorted(office_cli.OPERATOR_ONLY_COMMANDS):
        assert f"\n    {op_cmd} " not in lead_help

    # Every lead-only command fails closed with exit 2 for a non-lead colleague
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: False)
    for lead_cmd in office_cli.LEAD_ONLY_COMMANDS:
        with pytest.raises(SystemExit) as exc:
            office_cli.agent_main([lead_cmd])
        assert exc.value.code == 2, lead_cmd
        err = capsys.readouterr().err
        assert "restricted to the office lead" in err

    # Every operator-only command AND every h-mesh service route fails closed with exit 2 for BOTH colleague and lead
    for is_lead in (False, True):
        monkeypatch.setattr(office_cli, "_caller_is_lead", lambda flag=is_lead: flag)
        for op_cmd in (*sorted(office_cli.OPERATOR_ONLY_COMMANDS), *sorted(dispatcher._SERVICE_ROUTES)):
            with pytest.raises(SystemExit) as exc:
                office_cli.agent_main([op_cmd])
            assert exc.value.code == 2, (is_lead, op_cmd)
            err = capsys.readouterr().err
            assert "operator-only command" in err
            assert f"h-mesh {op_cmd}" in err

    # Colleague can invoke `unhold` alias of `take`, and lead can invoke a lead-only command
    fake_take = Mock()
    fake_status = Mock()
    monkeypatch.setitem(office_cli._DISPATCH, "unhold", fake_take)
    monkeypatch.setitem(office_cli._DISPATCH, "status", fake_status)
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: False)
    office_cli.agent_main(["unhold"])
    fake_take.assert_called_once_with([])
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: True)
    office_cli.agent_main(["status"])
    fake_status.assert_called_once_with([])


def test_send_office_shorthand_and_helpful_usage_hints(monkeypatch, capsys):
    # `send -a office/agent "text"` routes to _send_to_office; `--office` still works
    sent = []
    monkeypatch.setattr(office_cli, "_send_to_office", lambda off, ag, txt: sent.append((off, ag, txt)))
    office_cli.main(["send", "-a", "beta/pm", "hello remote"])
    office_cli.main(["send", "--office", "beta", "-a", "pm", "hello explicit"])
    assert sent == [("beta", "pm", "hello remote"), ("beta", "pm", "hello explicit")]

    # Invalid remote shorthand shapes or conflicting flags raise OfficeError (exit 1)
    for bad_argv in (
        ["send", "-a", "Beta/pm", "hi"],
        ["send", "-a", "beta/12345", "hi"],
        ["send", "-a", "beta/pm/extra", "hi"],
        ["send", "-a", "/pm", "hi"],
        ["send", "-a", "beta/", "hi"],
        ["send", "--office", "beta", "-a", "beta/pm", "hi"],
        ["send", "-a", "beta/pm", "--reply-to", "a" * 32, "hi"],
        ["send", "-a", "beta/pm", "--context", "c1", "hi"],
    ):
        with pytest.raises(SystemExit) as exc:
            office_cli.main(bad_argv)
        assert exc.value.code == 1, bad_argv
        capsys.readouterr()

    # Helpful usage hints on common argument mistakes
    with pytest.raises(SystemExit) as exc:
        office_cli.main(["add", "-a", "bob", "-t", "T", "--body", "D"])
    assert exc.value.code == 2
    assert "--description-stdin" in capsys.readouterr().err

    with pytest.raises(SystemExit) as exc:
        office_cli.main(["show"])
    assert exc.value.code == 2
    assert "ticket id" in capsys.readouterr().err.lower()

    with pytest.raises(SystemExit) as exc:
        office_cli.main(["send", "-a", "bob", "--body", "hi"])
    assert exc.value.code == 2
    assert "--stdin" in capsys.readouterr().err


def test_switch_port_cli_validation_and_dispatch(monkeypatch, capsys):
    class _FakeSwitchRedis:
        def __init__(self, registry, kv=None, fail_on=None):
            self.registry = dict(registry)
            self.kv = dict(kv or {})
            self.fail_on = fail_on

        def hexists(self, key, field):
            if self.fail_on == "hexists":
                raise office_cli.redis.RedisError("down")
            return field in self.registry

        def hget(self, key, field):
            if self.fail_on == "hget":
                raise office_cli.redis.RedisError("down")
            return self.registry.get(field)

        def exists(self, key):
            if self.fail_on == "exists":
                raise office_cli.redis.RedisError("down")
            return 1 if key in self.kv else 0

        def get(self, key):
            if self.fail_on == "get":
                raise office_cli.redis.RedisError("down")
            return self.kv.get(key)

    pod, tenant = "default", "default"
    fake_r = _FakeSwitchRedis(
        registry={
            "alice": b"tmux",
            "bob": b"headless",
            "shell": b"openshell",
            "custom": b"headless",
            "badcli": b"tmux",
            "badutf8": b"tmux",
            "busy": b"tmux",
        },
        kv={
            prefix(pod, tenant, agent="alice", resource="launch"): b"claude",
            prefix(pod, tenant, agent="bob", resource="launch"): b"codex",
            prefix(pod, tenant, agent="custom", resource="launch"): b"claude",
            prefix(pod, tenant, agent="custom", resource="cwd"): b"/tmp/custom-work",
            prefix(pod, tenant, agent="badcli", resource="launch"): b"unknown-cli",
            prefix(pod, tenant, agent="badutf8", resource="launch"): b"\xff\xfe",
            prefix(pod, tenant, agent="busy", resource="launch"): b"claude",
            port_switch.marker_key(pod, tenant, "busy"): b'{"from":"tmux","to":"headless"}',
        },
    )
    sent = []

    def fake_send(r, **kwargs):
        sent.append(kwargs)
        return "a" * 32

    monkeypatch.setattr(office_cli, "_context", lambda: (fake_r, pod, tenant, "pm"))
    monkeypatch.setattr(office_cli, "send", fake_send)

    # 1. Operator `h-mesh switch-port` to headless with explicit model & effort
    dispatcher.main(
        ["switch-port", "alice", "--port", "headless", "--model", "claude-sonnet-4-6", "--effort", "high"]
    )
    out = capsys.readouterr().out
    assert "a" * 32 in out
    assert f"h-mesh delivery {'a' * 32}" in out
    assert sent[-1] == {
        "pod": pod,
        "tenant": tenant,
        "source": "pm",
        "destination": "host",
        "payload": {
            "agent": "alice",
            "port_type": "headless",
            "model": "claude-sonnet-4-6",
            "effort": "high",
        },
        "kind": "SwitchPort",
        "module": "office",
    }

    # 2. Lead `h-mesh-agent switch-port` to headless omitting model/effort (provider default)
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: True)
    office_cli.agent_main(["switch-port", "alice", "--port", "headless"])
    out = capsys.readouterr().out
    assert f"h-mesh-agent delivery {'a' * 32}" in out
    assert sent[-1]["payload"] == {"agent": "alice", "port_type": "headless"}
    assert "model" not in sent[-1]["payload"]
    assert "effort" not in sent[-1]["payload"]

    # 3. Lead `h-mesh-agent switch-port` to tmux with --json
    office_cli.agent_main(["switch-port", "bob", "--port", "tmux", "--json"])
    parsed = json.loads(capsys.readouterr().out)
    assert parsed == {
        "agent": "bob",
        "from_port_type": "headless",
        "port_type": "tmux",
        "stream_id": "a" * 32,
    }
    assert sent[-1]["payload"] == {"agent": "bob", "port_type": "tmux"}

    # 4. Non-lead colleague calling `h-mesh-agent switch-port` exits 2 before touching Redis or send
    count_before = len(sent)
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: False)
    with pytest.raises(SystemExit) as exc:
        office_cli.agent_main(["switch-port", "alice", "--port", "headless"])
    assert exc.value.code == 2
    assert "restricted to the office lead" in capsys.readouterr().err
    assert len(sent) == count_before

    # 5. Argument/payload validation exits 2 before touching Redis or send
    monkeypatch.setattr(office_cli, "_caller_is_lead", lambda: True)
    monkeypatch.setattr(
        office_cli, "_context", lambda: (_ for _ in ()).throw(AssertionError("_context must not run"))
    )
    bad_argvs = (
        ["switch-port", "bob", "--port", "tmux", "--model", "claude-sonnet-4-6"],
        ["switch-port", "bob", "--port", "tmux", "--effort", "low"],
        ["switch-port", "alice", "--port", "openshell"],
        ["switch-port", "alice", "--port", "headless", "--effort", "ultra"],
        ["switch-port", "alice", "--port", "headless", "--model", "   "],
        ["switch-port", "alice", "--port", "headless", "--model", "m\nnext"],
        ["switch-port", "alice", "--port", "headless", "--model", "m\x85next"],
        ["switch-port", "alice", "--port", "headless", "--model", "m\ud800"],
        ["switch-port", "Bad Name", "--port", "headless"],
        ["switch-port", "12345", "--port", "headless"],
        ["switch-port", "api", "--port", "headless"],
        ["switch-port", "host", "--port", "headless"],
        ["switch-port", "relay", "--port", "headless"],
        ["switch-port", "all", "--port", "headless"],
        ["switch-port", "switch", "--port", "headless"],
        ["switch-port", "watchdog", "--port", "headless"],
        ["switch-port", "office", "--port", "headless"],
    )
    for bad_argv in bad_argvs:
        with pytest.raises(SystemExit) as exc:
            office_cli.main(bad_argv)
        assert exc.value.code == 2, bad_argv
        capsys.readouterr()
    assert len(sent) == count_before

    # 6. Redis state pre-flight refusals exit 1 before enqueueing
    monkeypatch.setattr(office_cli, "_context", lambda: (fake_r, pod, tenant, "pm"))
    for bad_state_argv, needle in (
        (["switch-port", "ghost", "--port", "headless"], "unknown agent"),
        (["switch-port", "shell", "--port", "headless"], "only a tmux or headless"),
        (["switch-port", "alice", "--port", "tmux"], "already on port_type"),
        (["switch-port", "busy", "--port", "headless"], "swap_in_progress"),
        (["switch-port", "custom", "--port", "tmux"], "custom workspace"),
        (["switch-port", "badcli", "--port", "headless"], "cannot run headless"),
        (["switch-port", "badutf8", "--port", "headless"], "cannot validate port switch"),
    ):
        with pytest.raises(SystemExit) as exc:
            office_cli.main(bad_state_argv)
        assert exc.value.code == 1, bad_state_argv
        assert needle in capsys.readouterr().err, bad_state_argv
    assert len(sent) == count_before

    # Redis error during pre-flight fails closed (exit 1, zero enqueue)
    broken_r = _FakeSwitchRedis({"alice": b"tmux"}, fail_on="exists")
    monkeypatch.setattr(office_cli, "_context", lambda: (broken_r, pod, tenant, "pm"))
    with pytest.raises(SystemExit) as exc:
        office_cli.main(["switch-port", "alice", "--port", "headless"])
    assert exc.value.code == 1
    assert "cannot validate port switch" in capsys.readouterr().err
    assert len(sent) == count_before

    # 7. `delivery <stream_id>` surfaces SwitchPort failure reason matching GET /deliveries/{stream_id}
    sid = "b" * 32
    outcome_r = _FakeSwitchRedis(
        {},
        kv={port_switch.outcome_key(pod, tenant, sid): b'{"state":"failed","reason":"drain_timeout"}'},
    )
    monkeypatch.setattr(office_cli, "_context", lambda: (outcome_r, pod, tenant, "pm"))
    monkeypatch.setattr(
        office_cli,
        "trace_delivery",
        lambda *a, **kw: {"stream_id": sid, "state": "failed", "locations": [{"agent": "host", "stage": "dead"}]},
    )
    office_cli.main(["delivery", sid])
    delivery_out = json.loads(capsys.readouterr().out)
    assert delivery_out["state"] == "failed"
    assert delivery_out["reason"] == "drain_timeout"
