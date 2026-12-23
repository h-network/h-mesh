"""Pure builders for ``GET /capabilities`` and ``agent_details[].capabilities``.

Everything here is computed from values the caller already read (port type, CLI,
resolved model name, token kind). Nothing reads Redis, a login file or a
provider address, and nothing launches a CLI or performs inference.

The grant vocabularies are the frozen ``h-ui`` CONTRACT v1 enums. They are
deliberately flat lists of action names: delivery *paths* (``ag_ui``,
``envelope``) and UI-derived actions (``select_target``, ``new_session``,
``activity``, ``sessions``) are never grants.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from lib.chat_memory import HOT_KEEP_COUNT, TTL_SECONDS_MAX

BACKEND = "mesh"
API_VERSION = "2.0"
SESSION_SCOPE = "target"
# The CLIs h-agent can run, in the order GET /capabilities lists their accounts.
ACCOUNT_CLIS = ("claude", "codex", "grok", "agy")

OPERATOR_OFFICE_GRANTS = (
    "overview", "agents_read", "agents_admin", "providers",
    "board_read", "board_write", "documents", "usage",
    "alerts", "messages_feed", "events_stream", "deliveries", "broadcast", "offices", "coops",
    "terminal_watch", "memory", "agents_switch_port", "clusters",
)
# A paired device (lib/device_pairing.py): no agents_admin, providers, broadcast, offices, coops, memory or
# agents_switch_port (the live tmux <-> headless swap, `POST /agents/{agent}/port`, is operator-only) or
# clusters (`/clusters`, the named OpenShell gateways, is operator-only).
DEVICE_OFFICE_GRANTS = (
    "overview", "agents_read", "board_read", "board_write", "documents", "usage",
    "alerts", "messages_feed", "events_stream", "deliveries", "terminal_watch",
)
# The envelope kinds a device may post: PauseAgent and ResumeAgent go to `host`, the rest to an agent.
DEVICE_KINDS = ("Message", "AddTicket", "Attachment", "PauseAgent", "ResumeAgent")
OPERATOR_TARGET_GRANTS = {
    "headless": ("submit", "cancel", "contexts", "attachments"),
    "openshell": ("submit", "cancel", "contexts", "attachments"),
    "tmux": ("submit", "attachments", "activity_stream", "terminal_watch"),
}
COOP_TARGET_GRANT_PORT_TYPES = ("headless", "openshell", "tmux")

# ChatMemory keeps HOT_KEEP_COUNT turn records (a user and an assistant record per
# exchange) for at most TTL_SECONDS_MAX seconds.
HISTORY_TURNS = HOT_KEEP_COUNT // 2
HISTORY_AGE_SECONDS = TTL_SECONDS_MAX

_TEXT_GRANULARITY = {"codex": "message", "agy": "delta"}


def text_granularity(cli: str | None) -> str:
    """How finely a CLI streams text; unknown or missing CLIs are ``both``."""
    return _TEXT_GRANULARITY.get(cli or "", "both")


def _no_model_tuning() -> dict[str, Any]:
    return {"mode": "none", "fixed": None, "choices": []}


def target_capabilities(
    port_type: str | None, cli: str | None, model: str | None, *, accounts: Sequence[str] | None = None,
) -> dict[str, Any] | None:
    """What a colleague target supports; ``None`` for anything that is not one.

    ``tuning.model`` is ``fixed`` only for a non-empty model name, never a
    ``fixed`` mode with a ``null`` value. ``tuning.accounts`` is the account
    names the caller already discovered for the target's CLI (names only), or
    ``[]`` when none were given.
    """
    tuned_accounts = list(accounts) if accounts is not None else []
    if port_type in ("headless", "openshell"):
        granularity = text_granularity(cli)
        common = {
            "supports_streaming": True,
            "text_granularity": granularity,
            "supports_activity": True,
            "supports_cancel": True,
            "supports_reattach": False,
            "status_lookup": "delivery",
        }
        fixed = model if isinstance(model, str) and model.strip() else None
        model_tuning = (
            {"mode": "fixed", "fixed": fixed, "choices": []} if fixed else _no_model_tuning()
        )
        return {
            "paths": [
                {"path_id": "ag_ui", **common, "supports_feed_resume": False},
                {"path_id": "envelope", **common, "supports_feed_resume": True},
            ],
            "selected_path": "ag_ui",
            "supports_history": True,
            "supports_named_sessions": False,
            "supports_new_session": True,
            "supports_attachments": True,
            "supports_attachment_context": False,
            "tuning": {
                "model": model_tuning,
                "efforts": [],
                "accounts": list(tuned_accounts),
                "profile_fixed": True,
                "profiles": [],
            },
        }
    if port_type == "tmux":
        return {
            "paths": [{
                "path_id": "envelope",
                "supports_streaming": False,
                "text_granularity": "none",
                "supports_activity": True,
                "supports_cancel": False,
                "supports_reattach": False,
                "supports_feed_resume": True,
                "status_lookup": "delivery",
            }],
            "selected_path": "envelope",
            "supports_history": False,
            "supports_named_sessions": False,
            "supports_new_session": False,
            "supports_attachments": True,
            "supports_attachment_context": False,
            "tuning": {
                "model": _no_model_tuning(),
                "efforts": [],
                "accounts": list(tuned_accounts),
                "profile_fixed": True,
                "profiles": [],
            },
        }
    return None


def account_names(names: Sequence[str] | None) -> list[str]:
    """Sorted, deduplicated account names with ``default`` first; ``["default"]`` for none."""
    unique = {name for name in (names or ()) if isinstance(name, str) and name}
    unique.discard("default")
    return ["default", *sorted(unique)]


def accounts_by_cli(discovered: Mapping[str, Sequence[str]] | None) -> dict[str, list[str]]:
    """Every supported CLI mapped to its normalised account names (a missing CLI is ``["default"]``)."""
    found = discovered or {}
    return {cli: account_names(found.get(cli)) for cli in ACCOUNT_CLIS}


def grants(coop: dict[str, Any] | None, *, device: bool = False) -> dict[str, Any]:
    """The caller's grants. A cooperation token may only ``submit``, and only if
    its kinds include ``Message``; anything else fails closed to no grants. A paired
    device has the operator's per-target actions and the narrower `DEVICE_OFFICE_GRANTS`."""
    if device and coop is None:
        return {
            "office_grants": list(DEVICE_OFFICE_GRANTS),
            "target_grants_by_port_type": {
                port: list(actions) for port, actions in OPERATOR_TARGET_GRANTS.items()
            },
        }
    if coop is None:
        return {
            "office_grants": list(OPERATOR_OFFICE_GRANTS),
            "target_grants_by_port_type": {
                port: list(actions) for port, actions in OPERATOR_TARGET_GRANTS.items()
            },
        }
    kinds = coop.get("kinds")
    can_submit = isinstance(kinds, (list, tuple)) and "Message" in kinds
    return {
        "office_grants": [],
        "target_grants_by_port_type": {
            port: (["submit"] if can_submit else []) for port in COOP_TARGET_GRANT_PORT_TYPES
        },
    }


def capabilities_response(
    *, pod: str, tenant: str, coop: dict[str, Any] | None, participant: str | None,
    kinds: list[str], prompt_bytes: int, envelope_bytes: int, attachment_bytes: int, document_bytes: int,
    accounts: Mapping[str, Sequence[str]] | None = None, memory_available: bool | None = None,
    device: bool = False,
) -> dict[str, Any]:
    """``accounts`` (CLI name to the account names found on this host) is shown to the operator
    only; a cooperation token never sees the host's account inventory. ``memory_available`` (whether
    the memory indexer answered, probed by the caller) is likewise operator only: ``None`` or a
    cooperation token leaves the ``memory`` key out entirely."""
    office = f"{pod}/{tenant}"
    if coop is None:
        role = "device" if device else "operator"
        limits: dict[str, Any] = {
            "prompt_bytes": prompt_bytes,
            "envelope_bytes": envelope_bytes,
            "attachment_bytes": attachment_bytes,
            "document_bytes": document_bytes,
            "history_turns": {"default": HISTORY_TURNS, "max": HISTORY_TURNS},
            "history_age_seconds": {"default": HISTORY_AGE_SECONDS, "max": HISTORY_AGE_SECONDS},
            "history_budget_bytes": None,
        }
    else:
        role = "coop"
        limits = {
            "prompt_bytes": None,
            "envelope_bytes": envelope_bytes,
            "attachment_bytes": None,
            "document_bytes": None,
            "history_turns": None,
            "history_age_seconds": None,
            "history_budget_bytes": None,
        }
    response = {
        "backend": BACKEND,
        "api_version": API_VERSION,
        "office": office,
        "instance_id": office,
        "session_scope": SESSION_SCOPE,
        "caller": {"role": role, "participant": participant, "kinds": kinds},
        "grants": grants(coop, device=device),
        "limits": limits,
    }
    if coop is None and not device:
        response["accounts"] = accounts_by_cli(accounts)
        if memory_available is not None:
            response["memory"] = {"available": bool(memory_available)}
    return response
