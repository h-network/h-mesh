"""Reconciler loop for OpenShell sandboxes backing enrolled `openshell` agents.

Mirrors `modules/tmux/reconciler.py`: Redis (`core.registry.member_types`) is
the single source of truth for desired `openshell` agents, and this reconciler
converges the OpenShell workspace's sandboxes to match:

- Calls `client.ensure_workspace()` once / idempotently before creating or
  listing sandboxes.
- For each enrolled agent with `port_type == "openshell"`:
  - Ensures `sandbox_name(agent)` exists (`get_sandbox`; on
    `OpenShellNotFound`, calls `create_sandbox` with `OPENSHELL_SANDBOX_IMAGE`,
    ownership labels carrying the full `(pod, tenant, agent)` identity, and
    any configured policy -- never passing credentials into sandbox creation
    environment).
  - If an existing sandbox is stopped/suspended and the agent is not paused,
    calls `start_sandbox`.
- For sandboxes listed in the workspace that carry this `(pod, tenant)`'s
  exact ownership labels (`h-mesh.managed-by=openshell-reconciler`,
  `h-mesh.pod=<pod>`, `h-mesh.tenant=<tenant>`, `h-mesh.agent=<agent>`) whose
  agent is no longer enrolled with `port_type == "openshell"`: calls
  `delete_sandbox`. Sandboxes without our ownership labels or belonging to
  other pods/tenants are never deleted.
"""

from __future__ import annotations

import base64
import json
import signal
import threading
from typing import Mapping

import redis
from openshell._proto import openshell_pb2

from core.keys import prefix
from core.logging import log_record
from core.registry import member_types
from lib.git_identity import render_agent_git_system_config, sandbox_git_config_path

from .client import OpenShellClient, OpenShellNotFound, OpenShellUnavailable
from .naming import sandbox_name, workspace_name

LABEL_MANAGED_BY = "h-mesh.managed-by"
LABEL_MANAGED_BY_VALUE = "openshell-reconciler"
LABEL_POD = "h-mesh.pod"
LABEL_TENANT = "h-mesh.tenant"
LABEL_AGENT = "h-mesh.agent"

ALLOWED_POLICY_KEYS = frozenset(
    {
        "filesystem_read_only",
        "filesystem_read_write",
        "include_workdir",
        "run_as_user",
        "run_as_group",
        "network_allow",
    }
)

_STOPPED_PHASE_INTS = frozenset(
    {
        openshell_pb2.SANDBOX_PHASE_STOPPED,
        openshell_pb2.SANDBOX_PHASE_SUSPENDED,
    }
)
_STOPPED_PHASE_STRINGS = frozenset(
    {
        "stopped",
        "sandbox_phase_stopped",
        "suspended",
        "sandbox_phase_suspended",
    }
)


def ownership_labels(pod: str, tenant: str, agent: str) -> dict[str, str]:
    """Labels written on every reconciler-created sandbox for safe ownership."""
    return {
        LABEL_MANAGED_BY: LABEL_MANAGED_BY_VALUE,
        LABEL_POD: pod,
        LABEL_TENANT: tenant,
        LABEL_AGENT: agent,
    }


def parse_policy_json(raw: str | None) -> dict[str, object]:
    """Parse optional OPENSHELL_SANDBOX_POLICY_JSON into create_sandbox kwargs."""
    if raw is None or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"OPENSHELL_SANDBOX_POLICY_JSON is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError("OPENSHELL_SANDBOX_POLICY_JSON must be a JSON object")
    unknown = sorted(set(parsed) - ALLOWED_POLICY_KEYS)
    if unknown:
        raise ValueError(
            "OPENSHELL_SANDBOX_POLICY_JSON contains unsupported keys: "
            + ", ".join(unknown)
        )
    return dict(parsed)


def _owned_agent_from_sandbox(sandbox: object, pod: str, tenant: str) -> str | None:
    """Return the full agent name if `sandbox` is owned by this (pod, tenant)."""
    raw_labels = getattr(sandbox, "labels", None)
    if raw_labels is None:
        return None
    try:
        labels = dict(raw_labels)
    except (TypeError, ValueError):
        return None
    if labels.get(LABEL_MANAGED_BY) != LABEL_MANAGED_BY_VALUE:
        return None
    if labels.get(LABEL_POD) != pod or labels.get(LABEL_TENANT) != tenant:
        return None
    agent = labels.get(LABEL_AGENT)
    if not isinstance(agent, str) or not agent:
        return None
    return agent


def _is_stopped_sandbox(sandbox: object) -> bool:
    status = getattr(sandbox, "status", None)
    phase = getattr(status, "phase", None)
    if phase is None:
        return False
    if isinstance(phase, int) and not isinstance(phase, bool):
        return phase in _STOPPED_PHASE_INTS
    if isinstance(phase, str):
        return phase.strip().lower() in _STOPPED_PHASE_STRINGS
    return False


class OpenShellReconciler:
    """Periodic reconciler converging OpenShell sandboxes to Redis registry state."""

    def __init__(
        self,
        pod: str,
        tenant: str,
        redis_url: str,
        *,
        poll_seconds: float = 5.0,
        image: str | None = None,
        policy: Mapping[str, object] | None = None,
    ) -> None:
        self.pod = pod
        self.tenant = tenant
        self.redis_url = redis_url
        self.poll_seconds = poll_seconds
        self.image = image.strip() if isinstance(image, str) and image.strip() else None
        if policy is not None:
            unknown = sorted(set(policy) - ALLOWED_POLICY_KEYS)
            if unknown:
                raise ValueError(
                    "unsupported OpenShell sandbox policy keys: " + ", ".join(unknown)
                )
            self.policy: dict[str, object] = dict(policy)
        else:
            self.policy = {}
        self._workspace_ensured = False
        self._git_seeded: set[str] = set()
        self._stop_event = threading.Event()

    def request_stop(self) -> None:
        self._stop_event.set()

    def _is_paused(self, r, agent: str) -> bool:
        return bool(r.get(prefix(self.pod, self.tenant, agent=agent, resource="paused")))

    def _seed_git_identity(self, client: OpenShellClient, ref: object, agent: str) -> None:
        """Write the non-GitHub fallback system gitconfig inside the sandbox once per sandbox id."""
        sandbox_id = getattr(ref, "id", None)
        if not isinstance(sandbox_id, str) or not sandbox_id:
            return
        if sandbox_id in self._git_seeded:
            return
        exec_fn = getattr(client, "exec_sandbox", None)
        if not callable(exec_fn):
            return
        path = sandbox_git_config_path(agent)
        directory = path.rsplit("/", 1)[0]
        content = render_agent_git_system_config(agent)
        encoded = base64.b64encode(content.encode("utf-8"))
        script = 'mkdir -p "$1" && base64 -d > "$2.tmp" && chmod 644 "$2.tmp" && mv -f "$2.tmp" "$2"'
        try:
            result = exec_fn(
                sandbox_id,
                ["/bin/sh", "-c", script, "sh", directory, path],
                stdin=encoded,
            )
        except OpenShellUnavailable as exc:
            log_record(
                "openshell_reconciler",
                "sandbox_git_identity_failed",
                destination=agent,
                reason=str(exc),
            )
            return
        if getattr(result, "exit_code", 1) != 0:
            detail = getattr(result, "stderr", "") or getattr(result, "stdout", "")
            log_record(
                "openshell_reconciler",
                "sandbox_git_identity_failed",
                destination=agent,
                reason=f"exit={getattr(result, 'exit_code', '?')} {detail}".strip(),
            )
            return
        self._git_seeded.add(sandbox_id)

    def reconcile_once(self, r, client: OpenShellClient) -> dict[str, list[str]]:
        """Run one deterministic reconciliation pass and return an action summary."""
        summary: dict[str, list[str]] = {
            "created": [],
            "started": [],
            "deleted": [],
            "errors": [],
        }

        if not self._workspace_ensured:
            try:
                client.ensure_workspace()
                self._workspace_ensured = True
            except OpenShellUnavailable as exc:
                log_record(
                    "openshell_reconciler",
                    "ensure_workspace_failed",
                    reason=str(exc),
                )
                summary["errors"].append(f"ensure_workspace: {exc}")
                return summary

        desired_types = member_types(r, pod=self.pod, tenant=self.tenant)
        desired_agents = sorted(
            agent for agent, pt in desired_types.items() if pt == "openshell"
        )
        desired_set = set(desired_agents)

        for agent in desired_agents:
            sbx_name = sandbox_name(agent)
            try:
                ref = client.get_sandbox(sbx_name)
            except OpenShellNotFound:
                labels = ownership_labels(self.pod, self.tenant, agent)
                try:
                    created_ref = client.create_sandbox(
                        sbx_name,
                        image=self.image,
                        labels=labels,
                        **self.policy,
                    )
                except OpenShellNotFound as exc:
                    self._workspace_ensured = False
                    log_record(
                        "openshell_reconciler",
                        "sandbox_create_failed",
                        destination=agent,
                        reason=str(exc),
                    )
                    summary["errors"].append(f"create {agent}: {exc}")
                except (OpenShellUnavailable, ValueError) as exc:
                    log_record(
                        "openshell_reconciler",
                        "sandbox_create_failed",
                        destination=agent,
                        reason=str(exc),
                    )
                    summary["errors"].append(f"create {agent}: {exc}")
                else:
                    self._seed_git_identity(client, created_ref, agent)
                    log_record(
                        "openshell_reconciler",
                        "sandbox_created",
                        destination=agent,
                        reason=sbx_name,
                    )
                    summary["created"].append(agent)
                continue
            except OpenShellUnavailable as exc:
                log_record(
                    "openshell_reconciler",
                    "sandbox_lookup_failed",
                    destination=agent,
                    reason=str(exc),
                )
                summary["errors"].append(f"get {agent}: {exc}")
                continue

            owned = _owned_agent_from_sandbox(ref, self.pod, self.tenant)
            ref_name = getattr(ref, "name", None)
            if owned != agent or ref_name != sbx_name:
                log_record(
                    "openshell_reconciler",
                    "sandbox_ownership_mismatch",
                    destination=agent,
                    reason=f"existing sandbox {sbx_name!r} failed ownership/name check",
                )
                summary["errors"].append(f"ownership mismatch {agent}: {sbx_name}")
                continue

            if _is_stopped_sandbox(ref):
                if self._is_paused(r, agent):
                    continue
                try:
                    started_ref = client.start_sandbox(sbx_name)
                except OpenShellUnavailable as exc:
                    log_record(
                        "openshell_reconciler",
                        "sandbox_start_failed",
                        destination=agent,
                        reason=str(exc),
                    )
                    summary["errors"].append(f"start {agent}: {exc}")
                    continue
                else:
                    log_record(
                        "openshell_reconciler",
                        "sandbox_started",
                        destination=agent,
                        reason=sbx_name,
                    )
                    summary["started"].append(agent)
                    self._seed_git_identity(client, started_ref or ref, agent)
            else:
                self._seed_git_identity(client, ref, agent)

        try:
            sandboxes = client.list_sandboxes()
        except OpenShellNotFound as exc:
            self._workspace_ensured = False
            log_record(
                "openshell_reconciler",
                "sandbox_list_failed",
                reason=str(exc),
            )
            summary["errors"].append(f"list: {exc}")
            return summary
        except OpenShellUnavailable as exc:
            log_record(
                "openshell_reconciler",
                "sandbox_list_failed",
                reason=str(exc),
            )
            summary["errors"].append(f"list: {exc}")
            return summary

        for sbx in sandboxes:
            owned_agent = _owned_agent_from_sandbox(sbx, self.pod, self.tenant)
            if owned_agent is None or owned_agent in desired_set:
                continue
            expected_name = sandbox_name(owned_agent)
            sbx_name = getattr(sbx, "name", None)
            if not isinstance(sbx_name, str) or not sbx_name.strip():
                log_record(
                    "openshell_reconciler",
                    "sandbox_delete_skipped_missing_name",
                    destination=owned_agent,
                    reason="listed sandbox entry missing name",
                )
                summary["errors"].append(f"delete {owned_agent}: missing sandbox name")
                continue
            if sbx_name != expected_name:
                log_record(
                    "openshell_reconciler",
                    "sandbox_delete_skipped_name_mismatch",
                    destination=owned_agent,
                    reason=f"listed name {sbx_name!r} != expected {expected_name!r}",
                )
                summary["errors"].append(
                    f"delete {owned_agent}: name mismatch {sbx_name!r} != {expected_name!r}"
                )
                continue
            listed_id = getattr(sbx, "id", None)
            if not isinstance(listed_id, str) or not listed_id:
                log_record(
                    "openshell_reconciler",
                    "sandbox_delete_skipped_missing_id",
                    destination=owned_agent,
                    reason=f"listed sandbox {sbx_name!r} missing id",
                )
                summary["errors"].append(f"delete {owned_agent}: missing sandbox id")
                continue
            try:
                current = client.get_sandbox(sbx_name)
            except OpenShellNotFound:
                continue
            except OpenShellUnavailable as exc:
                log_record(
                    "openshell_reconciler",
                    "sandbox_delete_recheck_failed",
                    destination=owned_agent,
                    reason=str(exc),
                )
                summary["errors"].append(f"recheck {owned_agent}: {exc}")
                continue
            current_name = getattr(current, "name", None)
            current_id = getattr(current, "id", None)
            current_owner = _owned_agent_from_sandbox(current, self.pod, self.tenant)
            if (
                current_name != sbx_name
                or current_id != listed_id
                or current_owner != owned_agent
            ):
                log_record(
                    "openshell_reconciler",
                    "sandbox_delete_skipped_replaced",
                    destination=owned_agent,
                    reason=f"sandbox {sbx_name!r} changed before delete",
                )
                summary["errors"].append(
                    f"delete {owned_agent}: sandbox {sbx_name!r} replaced or mismatched before delete"
                )
                continue
            try:
                client.delete_sandbox(sbx_name)
            except OpenShellUnavailable as exc:
                log_record(
                    "openshell_reconciler",
                    "sandbox_delete_failed",
                    destination=owned_agent,
                    reason=str(exc),
                )
                summary["errors"].append(f"delete {owned_agent}: {exc}")
            else:
                self._git_seeded.discard(current_id)
                log_record(
                    "openshell_reconciler",
                    "sandbox_deleted",
                    destination=owned_agent,
                    reason=sbx_name,
                )
                summary["deleted"].append(owned_agent)

        return summary

    def run_forever(self, *, client: OpenShellClient | None = None) -> None:
        """Run reconcile_once() on `poll_seconds` cadence until SIGTERM/SIGINT."""
        def _handle_signal(_signum, _frame) -> None:
            self.request_stop()

        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT, _handle_signal)

        r = redis.Redis.from_url(self.redis_url)
        owns_client = client is None
        client = client or OpenShellClient(workspace_name(self.pod, self.tenant))
        try:
            log_record(
                "openshell_reconciler",
                "started",
                reason=f"workspace={workspace_name(self.pod, self.tenant)} poll={self.poll_seconds}s",
            )
            while not self._stop_event.is_set():
                try:
                    self.reconcile_once(r, client)
                except Exception as exc:
                    log_record(
                        "openshell_reconciler",
                        "reconcile_error",
                        reason=str(exc),
                    )
                self._stop_event.wait(self.poll_seconds)
        finally:
            if owns_client:
                client.close()
            log_record("openshell_reconciler", "stopped")
