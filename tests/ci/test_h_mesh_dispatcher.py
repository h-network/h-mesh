import inspect
import tomllib
from pathlib import Path
from unittest.mock import Mock

import pytest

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


# Console scripts that are not dispatcher service routes (office commands and
# the telegram client have their own entry points).
_NOT_SERVICE_ROUTES = {"h-mesh", "h-mesh-office", "h-mesh-clone-to-all", "h-mesh-telegram-headless"}
# Services whose main() takes the remaining argv; every other service takes none.
_ARGV_SERVICES = {"headless-port", "openshell-port", "pair", "start", "tmux-port", "upgrade"}


def test_every_service_route_matches_the_published_scripts_and_argv_contract(monkeypatch):
    pyproject = tomllib.loads((Path(dispatcher.__file__).resolve().parents[3] / "pyproject.toml").read_text())
    scripts = pyproject["project"]["scripts"]
    assert scripts["h-mesh"] == "modules.office.dispatcher:main"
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
