"""Operator ``h-mesh`` command dispatcher.

Combines all host infrastructure/service commands (``_SERVICE_ROUTES``) and all
office commands (including operator-only admin commands). Inside agent windows,
colleagues and leads use the role-gated ``h-mesh-agent`` entry point
(``modules.office.cli:agent_main``).
"""

from __future__ import annotations

import argparse
import importlib
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from modules.office import cli as office_cli


@dataclass(frozen=True)
class _Route:
    description: str
    module: str
    callable_name: str = "main"
    accepts_argv: bool = False


_SERVICE_ROUTES: dict[str, _Route] = {
    "api": _Route("run the API service", "services.api"),
    "headless-port": _Route(
        "run the headless port", "modules.headless.port", accepts_argv=True
    ),
    "memory-indexer": _Route(
        "run the shared vector-memory indexer", "services.memory_indexer"
    ),
    "openshell-port": _Route(
        "run the OpenShell port", "modules.openshell.port", accepts_argv=True
    ),
    "openshell-reconciler": _Route(
        "run the OpenShell reconciler", "services.openshell_reconciler"
    ),
    "pair": _Route(
        "pair a client device via QR code or manage paired devices",
        "services.pair_cli",
        accepts_argv=True,
    ),
    "session": _Route("run the session service", "services.session"),
    "start": _Route("start h-mesh daemons", "services.daemons", accepts_argv=True),
    "switch": _Route("run the message switch", "core.service"),
    "tmux-port": _Route("run the tmux port", "modules.tmux.port", accepts_argv=True),
    "tmux-reconciler": _Route(
        "run the tmux reconciler", "services.tmux_reconciler"
    ),
    "upgrade": _Route(
        "upgrade an h-mesh installation", "services.upgrade", accepts_argv=True
    ),
    "watchdog": _Route("run the watchdog service", "services.watchdog"),
    "web": _Route(
        "print or reissue the h-ui web one-time launch link",
        "services.web_cli",
        accepts_argv=True,
    ),
}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="h-mesh",
        description="Run h-mesh office commands and services.",
    )
    subcommands = parser.add_subparsers(dest="command", metavar="COMMAND")
    for name in office_cli._COMMANDS:
        subcommands.add_parser(name, help=office_cli._DESCRIPTIONS[name], add_help=False)
    for name, route in _SERVICE_ROUTES.items():
        subcommands.add_parser(name, help=route.description, add_help=False)
    return parser


def _load(route: _Route) -> Callable[..., None]:
    module = importlib.import_module(route.module)
    return getattr(module, route.callable_name)


def _dispatch(argv: list[str]) -> None:
    parser = _parser()
    if not argv:
        parser.print_help()
        return
    if argv[0] in ("-h", "--help"):
        parser.parse_args(argv)
        return

    command, remainder = argv[0], argv[1:]
    if command in office_cli._DISPATCH:
        office_cli.main([command, *remainder])
        return

    route = _SERVICE_ROUTES.get(command)
    if route is None:
        parser.error(f"unknown command: {command}")
    target = _load(route)
    if route.accepts_argv:
        target(remainder)
        return
    if remainder:
        parser.error(f"{command} does not accept arguments")
    target()


def main(argv: Sequence[str] | None = None) -> None:
    """Dispatch one h-mesh subcommand without changing its implementation."""

    _dispatch(list(sys.argv[1:] if argv is None else argv))


if __name__ == "__main__":
    main()
