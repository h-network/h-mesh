import inspect
import tomllib
from pathlib import Path
from unittest.mock import Mock

import pytest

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
    # Exact partition of _COMMANDS: 17 colleague (+unhold alias), 12 lead-only, 17 operator-only
    assert len(office_cli.COLLEAGUE_PRIMARY_COMMANDS) == 17
    assert len(office_cli.LEAD_ONLY_COMMANDS) == 12
    assert len(office_cli.LEAD_PRIMARY_COMMANDS) == 29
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

    # Lead --help lists all 29 colleague + lead commands and zero operator-only commands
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
