"""Reconciler loop for OpenShell sandboxes backing enrolled `openshell` agents.

Mirrors `modules/tmux/reconciler.py`: Redis (the registry, via `lib.openshell_clusters.bindings`) is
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

Several clusters (`lib/openshell_clusters.py`): the env-backed default gateway (when
`OPENSHELL_GATEWAY_ENDPOINT` is set) and every cluster registered in Redis are reconciled in turn, each pass on its
own client and isolated from the others, so one unreachable remote cluster never stalls a healthy one. An agent is
reconciled only on the cluster it is bound to (`<agent>:openshell.cluster`, none = the default gateway), with that
cluster's image and policy (falling back to `OPENSHELL_SANDBOX_IMAGE` / `OPENSHELL_SANDBOX_POLICY_JSON` for what the
cluster does not set). An agent whose binding or cluster is missing or corrupt is reported and left alone: it is
never created on, nor garbage-collected from, any other cluster. A retired agent's sandbox is found on every
configured cluster by its ownership labels, so deleting the binding at retirement does not strand it.
"""

from __future__ import annotations

import json
import os
import signal
import threading
import time
from typing import Callable, Mapping

import redis
from openshell._proto import openshell_pb2

from core.keys import prefix
from core.logging import log_record
from lib import openshell_clusters
from lib.git_identity import sandbox_git_identity_seed_command
from lib.openshell_clusters import ClusterConfig, ClusterError

from .client import OPENSHELL_GATEWAY_ENDPOINT_ENV, OpenShellClient, OpenShellNotFound, OpenShellUnavailable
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

def _stopped_phase_ints(pb2=openshell_pb2) -> frozenset[int]:
    """Phase numbers that mean "stopped", for whichever openshell proto is installed.

    ``SANDBOX_PHASE_SUSPENDED`` does not exist on openshell 0.0.116; a phase
    the installed proto lacks is skipped, never an import error.
    """
    phases = (getattr(pb2, name, None) for name in ("SANDBOX_PHASE_STOPPED", "SANDBOX_PHASE_SUSPENDED"))
    return frozenset(phase for phase in phases if phase is not None)


def _failed_phase_ints(pb2=openshell_pb2) -> frozenset[int]:
    """Phase numbers that mean "failed to start / crashed" (`SANDBOX_PHASE_ERROR`, `SANDBOX_PHASE_FAILED`).

    Looked up by name like `_stopped_phase_ints`, so a name the installed proto lacks is skipped (0.0.116 and
    0.1.x differ). Nothing transitional (provisioning, starting, stopping, deleting) or unknown is ever a failure.
    """
    phases = (getattr(pb2, name, None) for name in ("SANDBOX_PHASE_ERROR", "SANDBOX_PHASE_FAILED"))
    return frozenset(phase for phase in phases if phase is not None)


def _ready_phase_ints(pb2=openshell_pb2) -> frozenset[int]:
    """The `SANDBOX_PHASE_READY` number of whichever openshell proto is installed (empty if it has none)."""
    phase = getattr(pb2, "SANDBOX_PHASE_READY", None)
    return frozenset() if phase is None else frozenset({phase})


def _deleting_phase_ints(pb2=openshell_pb2) -> frozenset[int]:
    """The `SANDBOX_PHASE_DELETING` number of whichever openshell proto is installed (empty if it has none)."""
    phase = getattr(pb2, "SANDBOX_PHASE_DELETING", None)
    return frozenset() if phase is None else frozenset({phase})


_STOPPED_PHASE_INTS = _stopped_phase_ints()
_DELETING_PHASE_INTS = _deleting_phase_ints()
_DELETING_PHASE_STRINGS = frozenset({"deleting", "sandbox_phase_deleting"})
_READY_PHASE_INTS = _ready_phase_ints()
_READY_PHASE_STRINGS = frozenset({"ready", "sandbox_phase_ready"})
_FAILED_PHASE_INTS = _failed_phase_ints()
_FAILED_PHASE_STRINGS = frozenset({"error", "sandbox_phase_error", "failed", "sandbox_phase_failed"})
# Self-heal backoff: the first recreate is immediate, then 10 s, 20 s, 40 s ... capped at 5 minutes.
HEAL_BACKOFF_BASE_SECONDS = 10.0
HEAL_BACKOFF_MAX_SECONDS = 300.0
# DeleteSandbox can be asynchronous (the sandbox goes to DELETING first): wait this long, polling this often, for it
# to be gone before creating it again; and a sandbox seen in DELETING this long is stuck and is deleted again.
DELETE_WAIT_SECONDS = 5.0
DELETE_POLL_SECONDS = 0.25
STUCK_DELETING_GRACE_SECONDS = 10.0
# A sandbox seen failed is only observed for this long before it is deleted: right after a gateway restart the
# gateway is still starting up, and a DeleteSandbox that lands before its driver watch is subscribed is lost
# (openshell-gateway 0.1.12 then leaves the sandbox in DELETING until its own 5-minute reaper).
FAILED_GRACE_SECONDS = 10.0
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
    except RecursionError:
        raise ValueError("OPENSHELL_SANDBOX_POLICY_JSON is nested too deeply") from None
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


def _phase_of(sandbox: object) -> object:
    return getattr(getattr(sandbox, "status", None), "phase", None)


def _is_failed_sandbox(sandbox: object) -> bool:
    """True for a sandbox whose phase is `SANDBOX_PHASE_ERROR` / `SANDBOX_PHASE_FAILED` (int or string form)."""
    phase = _phase_of(sandbox)
    if phase is None:
        return False
    if isinstance(phase, int) and not isinstance(phase, bool):
        return phase in _FAILED_PHASE_INTS
    if isinstance(phase, str):
        return phase.strip().lower() in _FAILED_PHASE_STRINGS
    return False


def _is_deleting_sandbox(sandbox: object) -> bool:
    """True for a sandbox whose phase is `SANDBOX_PHASE_DELETING` (int, never bool, or its string form)."""
    phase = _phase_of(sandbox)
    if isinstance(phase, int) and not isinstance(phase, bool):
        return phase in _DELETING_PHASE_INTS
    if isinstance(phase, str):
        return phase.strip().lower() in _DELETING_PHASE_STRINGS
    return False


def _is_ready_sandbox(sandbox: object) -> bool:
    """True only for an explicit `SANDBOX_PHASE_READY` (int or string); transitional and unknown phases are not."""
    phase = _phase_of(sandbox)
    if isinstance(phase, int) and not isinstance(phase, bool):
        return phase in _READY_PHASE_INTS
    if isinstance(phase, str):
        return phase.strip().lower() in _READY_PHASE_STRINGS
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
        clock: Callable[[], float] = time.monotonic,
        wait: Callable[[float], bool] | None = None,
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
        self._ensured: set[str | None] = set()  # clusters (None = the default gateway) whose workspace exists
        self._git_seeded: set[str] = set()
        self._clock = clock
        # (cluster, agent) -> (recreate attempts so far, earliest monotonic time of the next one)
        self._heal_backoff: dict[tuple[str | None, str], tuple[int, float]] = {}
        # (cluster, agent) -> (sandbox id, monotonic time its deletion was started or first seen)
        self._deleting_since: dict[tuple[str | None, str], tuple[str | None, float]] = {}
        # (cluster, agent) -> (sandbox id, monotonic time it was first seen failed)
        self._failed_since: dict[tuple[str | None, str], tuple[str | None, float]] = {}
        self._clients: dict[str | None, tuple[ClusterConfig | None, OpenShellClient]] = {}
        self._stop_event = threading.Event()
        # sleeps between delete polls; True means a stop was requested. Injectable so tests never really sleep.
        self._wait: Callable[[float], bool] = wait if wait is not None else self._stop_event.wait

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
        cmd, encoded = sandbox_git_identity_seed_command(agent)
        try:
            result = exec_fn(sandbox_id, cmd, stdin=encoded)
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

    def _heal_due(self, cluster: str | None, agent: str) -> bool:
        entry = self._heal_backoff.get((cluster, agent))
        return entry is None or self._clock() >= entry[1]

    def _heal_attempted(self, cluster: str | None, agent: str) -> None:
        """Record a recreate attempt: the next one waits 10 s, then 20 s, 40 s ... at most 300 s."""
        attempts = self._heal_backoff.get((cluster, agent), (0, 0.0))[0] + 1
        delay = min(HEAL_BACKOFF_BASE_SECONDS * 2 ** min(attempts - 1, 16), HEAL_BACKOFF_MAX_SECONDS)  # the cap keeps 2 ** n a float
        self._heal_backoff[(cluster, agent)] = (attempts, self._clock() + delay)

    def _heal_settled(self, cluster: str | None, agent: str) -> None:
        """A READY sandbox clears the backoff, but only once it has outlived the wait it earned.

        A broken image can come up READY and die seconds later: a healthy reading inside the wait must not reset
        it, or the next failure would be recreated at once and a bad image would thrash the gateway."""
        entry = self._heal_backoff.get((cluster, agent))
        if entry is not None and self._clock() >= entry[1]:
            del self._heal_backoff[(cluster, agent)]

    def _wait_until_deleted(
        self, client: OpenShellClient, agent: str, sbx_name: str, old_id: str | None, delete_started: float,
    ) -> tuple[str, str]:
        """Poll until `sbx_name` is gone: `("deleted", "")`, or why not: `pending` (still there after
        DELETE_WAIT_SECONDS, or a stop was requested), `unavailable` (the gateway failed), `replaced` (what is
        there now is not the sandbox that was deleted, or is not ours: never clobber it)."""
        deadline = delete_started + DELETE_WAIT_SECONDS
        while True:
            try:
                current = client.get_sandbox(sbx_name)
            except OpenShellNotFound:
                return "deleted", ""  # the usual case when DeleteSandbox was synchronous: no sleep at all
            except OpenShellUnavailable as exc:
                return "unavailable", str(exc)
            current_id = getattr(current, "id", None)
            if _owned_agent_from_sandbox(current, self.pod, self.tenant) != agent or (old_id and current_id != old_id):
                return "replaced", f"{sbx_name!r} is no longer the sandbox that was deleted"
            if self._stop_event.is_set():
                return "pending", "stopping"
            remaining = deadline - self._clock()
            if remaining <= 0:
                return "pending", f"still {_phase_of(current)!r} after {DELETE_WAIT_SECONDS:g}s"
            if self._wait(min(DELETE_POLL_SECONDS, remaining)):
                return "pending", "stopping"

    def _recreate_failed(
        self, client: OpenShellClient, cluster: str | None, agent: str, ref: object, sbx_name: str,
        image: str | None, policy: Mapping[str, object], summary: dict[str, list[str]],
    ) -> None:
        """Replace a failed sandbox: delete it, create it again from the same labels, image and policy.

        Everything h-mesh keeps for the agent lives in Redis on the office host, so nothing is lost; the
        sandbox's own filesystem is."""
        self._heal_attempted(cluster, agent)
        log_record(
            "openshell_reconciler", "sandbox_failed_recreating", destination=agent,
            reason=f"{sbx_name} is in phase {_phase_of(ref)!r}",
        )
        old_id = getattr(ref, "id", None)
        old_id = old_id if isinstance(old_id, str) and old_id else None
        delete_started = self._clock()
        try:
            client.delete_sandbox(sbx_name)
        except OpenShellNotFound:
            pass  # already gone
        except OpenShellUnavailable as exc:
            log_record("openshell_reconciler", "sandbox_recreate_failed", destination=agent, reason=f"delete: {exc}")
            summary["errors"].append(f"recreate {agent}: delete: {exc}")
            return
        self._failed_since.pop((cluster, agent), None)  # a sandbox that fails next time gets a fresh grace
        if old_id is not None:
            self._git_seeded.discard(old_id)
        # DeleteSandbox may only accept the request (the sandbox goes to DELETING): creating now would be
        # ALREADY_EXISTS. Remember when it started so a sandbox that stays DELETING is recognised as stuck.
        self._deleting_since[(cluster, agent)] = (old_id, delete_started)
        outcome, detail = self._wait_until_deleted(client, agent, sbx_name, old_id, delete_started)
        if outcome == "pending":
            log_record("openshell_reconciler", "sandbox_recreate_delete_pending", destination=agent, reason=detail)
            summary["errors"].append(f"recreate {agent}: delete pending: {detail}")
            return
        if outcome != "deleted":
            self._deleting_since.pop((cluster, agent), None)
            log_record("openshell_reconciler", "sandbox_recreate_failed", destination=agent, reason=f"delete: {detail}")
            summary["errors"].append(f"recreate {agent}: delete: {detail}")
            return
        self._deleting_since.pop((cluster, agent), None)
        try:
            created_ref = client.create_sandbox(
                sbx_name, image=image, labels=ownership_labels(self.pod, self.tenant, agent), **policy,
            )
        except OpenShellNotFound as exc:
            self._ensured.discard(cluster)
            log_record("openshell_reconciler", "sandbox_recreate_failed", destination=agent, reason=f"create: {exc}")
            summary["errors"].append(f"recreate {agent}: create: {exc}")
            return
        except (OpenShellUnavailable, ValueError) as exc:
            log_record("openshell_reconciler", "sandbox_recreate_failed", destination=agent, reason=f"create: {exc}")
            summary["errors"].append(f"recreate {agent}: create: {exc}")
            return
        self._seed_git_identity(client, created_ref, agent)
        log_record("openshell_reconciler", "sandbox_recreated", destination=agent, reason=sbx_name)
        summary["recreated"].append(agent)

    def reconcile_once(
        self,
        r,
        client: OpenShellClient,
        *,
        cluster: str | None = None,
        image: str | None = None,
        policy: Mapping[str, object] | None = None,
        assignments: Mapping[str, object] | None = None,
    ) -> dict[str, list[str]]:
        """Run one deterministic reconciliation pass on ONE cluster and return an action summary.

        `cluster` names it (None = the default gateway); only the agents bound to it are created or started
        there, and a sandbox of any other agent that carries our ownership labels is retired from it. `image` and
        `policy` are that cluster's; omitted, the reconciler's own (the env defaults) apply.
        """
        image = self.image if image is None else image
        policy = self.policy if policy is None else dict(policy)
        if assignments is None:
            assignments = openshell_clusters.bindings(r, self.pod, self.tenant)
        summary: dict[str, list[str]] = {
            "created": [],
            "started": [],
            "deleted": [],
            "recreated": [],
            "errors": [],
        }

        if cluster not in self._ensured:
            try:
                client.ensure_workspace()
                self._ensured.add(cluster)
            except OpenShellUnavailable as exc:
                log_record(
                    "openshell_reconciler",
                    "ensure_workspace_failed",
                    reason=str(exc),
                )
                summary["errors"].append(f"ensure_workspace: {exc}")
                return summary

        desired_agents = sorted(agent for agent, bound in assignments.items() if bound == cluster)
        desired_set = set(desired_agents)
        # An unreadable binding says nothing about where the sandbox belongs: never delete on its account.
        desired_set |= {agent for agent, bound in assignments.items() if isinstance(bound, ClusterError)}

        for agent in desired_agents:
            sbx_name = sandbox_name(agent)
            try:
                ref = client.get_sandbox(sbx_name)
            except OpenShellNotFound:
                self._deleting_since.pop((cluster, agent), None)
                self._failed_since.pop((cluster, agent), None)
                if (cluster, agent) in self._heal_backoff:
                    # a recreate that deleted the failed sandbox and then failed to create it: the backoff it earned
                    # still governs, and each failed create here escalates it like any other recreate attempt
                    if not self._heal_due(cluster, agent):
                        continue
                    self._heal_attempted(cluster, agent)
                labels = ownership_labels(self.pod, self.tenant, agent)
                try:
                    created_ref = client.create_sandbox(
                        sbx_name,
                        image=image,
                        labels=labels,
                        **policy,
                    )
                except OpenShellNotFound as exc:
                    self._ensured.discard(cluster)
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

            if not _is_deleting_sandbox(ref):
                self._deleting_since.pop((cluster, agent), None)
            if not _is_failed_sandbox(ref):
                self._failed_since.pop((cluster, agent), None)

            if _is_failed_sandbox(ref):
                # e.g. a gateway killed uncleanly: its restart cannot reattach and leaves the sandbox in ERROR for good
                if self._is_paused(r, agent):
                    continue  # never spin up compute for a paused agent
                ref_id = getattr(ref, "id", None)
                ref_id = ref_id if isinstance(ref_id, str) and ref_id else None
                seen = self._failed_since.get((cluster, agent))
                if seen is None or seen[0] != ref_id:
                    self._failed_since[(cluster, agent)] = (ref_id, self._clock())  # first sight: just watch
                    continue
                if self._clock() - seen[1] < FAILED_GRACE_SECONDS:
                    continue
                if self._heal_due(cluster, agent):
                    self._recreate_failed(client, cluster, agent, ref, sbx_name, image, policy, summary)
                continue

            if _is_deleting_sandbox(ref):
                # Deleting is normally over in moments; one that is not (openshell-gateway 0.1.12 can leave a
                # sandbox in DELETING until the delete is sent again) is replaced like a failed one. Never exec into it.
                ref_id = getattr(ref, "id", None)
                ref_id = ref_id if isinstance(ref_id, str) and ref_id else None
                seen = self._deleting_since.get((cluster, agent))
                if seen is None or seen[0] != ref_id:
                    self._deleting_since[(cluster, agent)] = (ref_id, self._clock())
                    continue
                if self._clock() - seen[1] < STUCK_DELETING_GRACE_SECONDS:
                    continue
                if self._is_paused(r, agent):
                    continue
                if self._heal_due(cluster, agent):
                    self._recreate_failed(client, cluster, agent, ref, sbx_name, image, policy, summary)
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
                # only READY counts, and only READY is exec'd into: a PROVISIONING/STARTING/UNKNOWN sandbox may yet
                # fail, and an exec into it is FAILED_PRECONDITION "sandbox is not ready" on every poll
                if _is_ready_sandbox(ref):
                    self._heal_settled(cluster, agent)
                    self._seed_git_identity(client, ref, agent)

        for state in (self._heal_backoff, self._deleting_since, self._failed_since):
            for key in [key for key in state if key[0] == cluster and key[1] not in desired_set]:
                del state[key]  # retired or moved: never leak state across churn

        try:
            sandboxes = client.list_sandboxes()
        except OpenShellNotFound as exc:
            self._ensured.discard(cluster)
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

    def _client_for(self, label: str | None, config: ClusterConfig | None) -> OpenShellClient:
        """The cached client of one cluster, rebuilt when its registration changed. Raises OpenShellUnavailable."""
        cached = self._clients.get(label)
        if cached is not None and cached[0] == config:
            return cached[1]
        if cached is not None:
            self._drop_client(label)
        workspace = workspace_name(self.pod, self.tenant)
        client = OpenShellClient(workspace) if config is None else OpenShellClient.from_cluster(workspace, config)
        self._clients[label] = (config, client)
        return client

    def _drop_client(self, label: str | None) -> None:
        cached = self._clients.pop(label, None)
        self._ensured.discard(label)
        if cached is not None:
            try:
                cached[1].close()
            except Exception:
                pass

    def reconcile_all(self, r, *, environ: Mapping[str, str] | None = None) -> dict[str, object]:
        """One pass over every configured cluster: the env default (when set) and each registered one.

        Each cluster is its own try block, client and summary, so an unreachable or misconfigured cluster costs
        only its own agents a retry. Returns `{"clusters": {name: summary}, "errors": [...]}` (the default
        gateway is named `default`); `errors` holds what no single cluster's summary can: a corrupt registry row,
        or an agent whose binding points nowhere usable.
        """
        env = environ if environ is not None else os.environ
        result: dict[str, object] = {"clusters": {}, "errors": []}
        errors: list[str] = result["errors"]  # type: ignore[assignment]
        assignments = openshell_clusters.bindings(r, self.pod, self.tenant)
        entries = openshell_clusters.read_all(r, self.pod, self.tenant)
        usable = {entry.name: entry.config for entry in entries if entry.config is not None}
        for entry in entries:
            if entry.config is None:
                errors.append(f"cluster {entry.name}: {entry.error}")
        for agent, bound in sorted(assignments.items()):
            if isinstance(bound, ClusterError):
                errors.append(f"agent {agent}: {bound}")
            elif bound is not None and bound not in usable:
                errors.append(f"agent {agent}: bound cluster {bound!r} is not registered or is corrupt; left alone")
        targets: list[tuple[str | None, ClusterConfig | None]] = []
        default_configured = bool((env.get(OPENSHELL_GATEWAY_ENDPOINT_ENV) or "").strip())
        if default_configured:
            targets.append((None, None))
        elif any(bound is None for bound in assignments.values()):
            errors.append(f"agent(s) without a cluster need {OPENSHELL_GATEWAY_ENDPOINT_ENV}, which is not set")
        targets.extend((name, config) for name, config in usable.items())
        live = {label for label, _ in targets}
        for label in [label for label in self._clients if label not in live]:
            self._drop_client(label)  # unregistered since the last pass
        for state in (self._heal_backoff, self._deleting_since, self._failed_since):
            for key in [key for key in state if key[0] not in live]:
                del state[key]
        for label, config in targets:
            name = openshell_clusters.DEFAULT_CLUSTER if label is None else label
            try:
                client = self._client_for(label, config)
                result["clusters"][name] = self.reconcile_once(  # type: ignore[index]
                    r, client, cluster=label,
                    image=(config.image if config and config.image else None),
                    policy=(config.policy if config and config.policy_json else None),
                    assignments=assignments,
                )
            except Exception as exc:  # one cluster failing is its own summary, never the pass
                log_record("openshell_reconciler", "cluster_reconcile_error", reason=f"{name}: {type(exc).__name__}: {exc}")
                result["clusters"][name] = {"created": [], "started": [], "deleted": [], "recreated": [], "errors": [f"{name}: {exc}"]}  # type: ignore[index]
                if isinstance(exc, OpenShellUnavailable):
                    self._drop_client(label)  # rebuilt next pass: the files or the token may have been fixed
        return result

    def run_forever(self, *, client: OpenShellClient | None = None) -> None:
        """Reconcile on `poll_seconds` cadence until SIGTERM/SIGINT.

        With no `client`, every configured cluster is reconciled each pass (`reconcile_all`); an injected `client`
        is used as the one default gateway (tests, single-cluster embedding).
        """
        def _handle_signal(_signum, _frame) -> None:
            self.request_stop()

        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT, _handle_signal)

        r = redis.Redis.from_url(self.redis_url)
        try:
            log_record(
                "openshell_reconciler",
                "started",
                reason=f"workspace={workspace_name(self.pod, self.tenant)} poll={self.poll_seconds}s",
            )
            while not self._stop_event.is_set():
                try:
                    if client is not None:
                        self.reconcile_once(r, client)
                    else:
                        self.reconcile_all(r)
                except Exception as exc:
                    log_record(
                        "openshell_reconciler",
                        "reconcile_error",
                        reason=str(exc),
                    )
                self._stop_event.wait(self.poll_seconds)
        finally:
            for label in list(self._clients):
                self._drop_client(label)
            log_record("openshell_reconciler", "stopped")
