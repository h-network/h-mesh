"""OpenShell sandbox client, reconciler, and one-shot `h-agent run` delivery port.

`SUPPORTED_CLIS` and `build_h_agent_run_command` live in `.port` and are loaded on first use (PEP 562), not
here: importing the port from the package would put `modules.openshell.port` in `sys.modules` before
`python -m modules.openshell.port` runs it, which makes runpy print a `RuntimeWarning` on every launch.
"""

from .client import OpenShellClient, OpenShellNotFound, OpenShellUnavailable
from .naming import sandbox_name, short_name, workspace_name
from .reconciler import OpenShellReconciler

_LAZY_FROM_PORT = frozenset({"SUPPORTED_CLIS", "build_h_agent_run_command"})

__all__ = [
    "OpenShellClient",
    "OpenShellNotFound",
    "OpenShellReconciler",
    "OpenShellUnavailable",
    "SUPPORTED_CLIS",
    "build_h_agent_run_command",
    "sandbox_name",
    "short_name",
    "workspace_name",
]


def __getattr__(name: str):
    if name in _LAZY_FROM_PORT:
        from . import port

        value = getattr(port, name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | _LAZY_FROM_PORT)
