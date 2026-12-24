"""Agent lifecycle logic: start/stop/pause/resume.

This is the library a module uses to keep track of agent lifecycles --
it keeps track of which agent ran where, which profile.
It's used AFTER the agent has started; the starting of the agent is done by
h-agent. This library keeps track of it.
"""

import json
import time
from collections.abc import Callable
from contextlib import ExitStack
from functools import wraps
from uuid import uuid4

from core.keys import (
    SEGMENT_REGEX, incarnation_key, prefix, receive_opening_key, receive_processing_key,
    receive_undeliverable_key, receive_unresolved_key, retired_inbox_key,
)
from core.dispatch import delivery_lock, delivery_lock_key
from core.logging import log_record
from core.policy import tags_key
from core.registry import TUI_PORT_TYPES, port_type
from lib import port_switch
from lib.openshell_clusters import ClusterError, DEFAULT_CLUSTER, binding_key, clusters_key, get_cluster
from lib.presence_events import publish_switching


_STARTABLE_VABS = {"tmux", "api", "headless", "openshell"}
_HEADLESS_CLIS = frozenset({"claude", "codex", "agy", "grok"})
_FIXED_PARTICIPANTS = {"api", "host"}
_START_AGENT_KEYS = frozenset(
    {
        "agent", "port_type", "cli", "profile", "provider", "model", "effort", "cwd", "cluster",
        "export", "import", "resume", "skip_permissions", "claude_tools",
        "hmac_secret", "kid", "revoke_kid",
    }
)
_MIN_HMAC_SECRET_LEN = 16
_TARGET_ONLY_KEYS = frozenset({"agent"})

_PUBLISH_WINDOW_CAUSE_LUA = """
-- Atomic, not merely isolated: the only type-sensitive write is HSET, and it
-- is the first mutation. HEXISTS performs the same hash-type check before any
-- write, and its result -- together with whether an incarnation id already
-- exists -- decides incarnation minting: a genuinely NEW membership always
-- gets a fresh id (overwriting any orphan a failed prior attempt could have
-- left); an EXISTING membership with no incarnation yet (every agent alive
-- before this binding shipped) self-heals with one fresh mint; an existing
-- membership that already has one keeps it -- an idempotent re-enrol of an
-- already-registered name must not rebind it, or a process restart would
-- invalidate its own just-established delivery claims. The following SETs
-- accept and replace a key of every Redis type.
local already_member = redis.call('HEXISTS', KEYS[2], ARGV[2])
local has_incarnation = redis.call('EXISTS', KEYS[3])
if already_member == 0 or has_incarnation == 0 then
    redis.call('SET', KEYS[3], ARGV[4])
end
redis.call('HSET', KEYS[2], ARGV[2], ARGV[3])
redis.call('SET', KEYS[1], ARGV[1])
return 1
"""

_PUBLISH_LEAD_MEMBERSHIP_LUA = """
-- Atomic through preflight, not because EVAL rolls back (it does not).
-- Registry is the only key whose command can fail with WRONGTYPE; validate it
-- as a hash before the optional cause SET becomes the first mutation. The
-- same HEXISTS-plus-EXISTS decision as _PUBLISH_WINDOW_CAUSE_LUA decides
-- incarnation minting -- see that script's comment for the three cases and
-- why idempotent re-enrols must not rebind it. Lead is claimed dynamically,
-- not by an explicit flag: the first hire to find KEYS[1] empty becomes
-- lead, and every later hire of any other name preserves the incumbent.
-- All SET writes accept and replace keys of every Redis type.
local current_lead = redis.call('GET', KEYS[1])
local already_member = redis.call('HEXISTS', KEYS[2], ARGV[1])
local has_incarnation = redis.call('EXISTS', KEYS[4])
if ARGV[3] ~= '' then
    redis.call('SET', KEYS[3], ARGV[3])
end
if already_member == 0 or has_incarnation == 0 then
    redis.call('SET', KEYS[4], ARGV[4])
end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
if not current_lead or current_lead == '' then
    redis.call('SET', KEYS[1], ARGV[1])
    return 1
end
return 0
"""

_PUBLISH_MEMBERSHIP_LUA = """
-- Atomic through preflight, not because EVAL rolls back (it does not).
-- Same incarnation-minting rule as _PUBLISH_WINDOW_CAUSE_LUA and
-- _PUBLISH_LEAD_MEMBERSHIP_LUA, for the plain membership-only path (no lead,
-- no fresh window cause) neither of those two Lua scripts covers.
local already_member = redis.call('HEXISTS', KEYS[1], ARGV[1])
local has_incarnation = redis.call('EXISTS', KEYS[2])
if already_member == 0 or has_incarnation == 0 then
    redis.call('SET', KEYS[2], ARGV[3])
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1
"""

_PUBLISH_HEADLESS_MEMBERSHIP_LUA = """
-- Atomic through preflight, not because EVAL rolls back (it does not).
-- Registry is the only key whose command can fail with WRONGTYPE; HEXISTS
-- validates it as a hash before any SET becomes the first mutation.
-- Sets all headless launch/config resources, mints incarnation on new or
-- legacy membership, and publishes the registry row in one atomic script.
-- KEYS (arity 10, 12 with the openshell cluster binding, or 13 with the office lead):
--   1: registry, 2: incarnation, 3: launch, 4: profile, 5: provider,
--   6: model, 7: effort, 8: cwd, 9: skip-permissions, 10: claude-tools,
--   11: openshell.cluster binding, 12: openshell.clusters registry hash,
--   13: the office `lead` key (omitted by a caller that does not claim it)
-- ARGV (arity 12, or 13 with the cluster name):
--   1: agent, 2: port_type, 3: fresh_incarnation, 4: cli, 5: profile,
--   6: provider, 7: model, 8: effort, 9: cwd, 10: skip_permissions,
--   11: claude_tools_present ('1'|'0'), 12: claude_tools,
--   13: cluster name ('' = unbound: the binding is cleared, never inherited)
-- A named cluster that is not registered returns 0 before the first write: the cluster is checked in the same
-- atomic step that publishes the binding, so remove_cluster can never leave an agent bound to a deleted cluster.
-- Lead is claimed exactly as _PUBLISH_LEAD_MEMBERSHIP_LUA does for tmux: the first colleague to find KEYS[13] empty
-- becomes the lead, every later hire preserves the incumbent, and a rejected hire (above) claims nothing.
if KEYS[12] and ARGV[13] and ARGV[13] ~= '' and redis.call('HEXISTS', KEYS[12], ARGV[13]) == 0 then
    return 0
end
local already_member = redis.call('HEXISTS', KEYS[1], ARGV[1])
local current_lead = nil
if KEYS[13] then
    current_lead = redis.call('GET', KEYS[13])
end
local has_incarnation = redis.call('EXISTS', KEYS[2])
redis.call('SET', KEYS[3], ARGV[4])
if ARGV[5] ~= '' then
    redis.call('SET', KEYS[4], ARGV[5])
end
if ARGV[6] ~= '' then
    redis.call('SET', KEYS[5], ARGV[6])
end
if ARGV[7] ~= '' then
    redis.call('SET', KEYS[6], ARGV[7])
end
if ARGV[8] ~= '' then
    redis.call('SET', KEYS[7], ARGV[8])
end
if ARGV[9] ~= '' then
    redis.call('SET', KEYS[8], ARGV[9])
end
if ARGV[10] ~= '' then
    redis.call('SET', KEYS[9], ARGV[10])
end
if ARGV[11] == '1' then
    redis.call('SET', KEYS[10], ARGV[12])
end
if KEYS[11] then
    if ARGV[13] and ARGV[13] ~= '' then
        redis.call('SET', KEYS[11], ARGV[13])
    else
        redis.call('DEL', KEYS[11])
    end
end
if already_member == 0 or has_incarnation == 0 then
    redis.call('SET', KEYS[2], ARGV[3])
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
if KEYS[13] and (not current_lead or current_lead == '') then
    redis.call('SET', KEYS[13], ARGV[1])
end
return 1
"""

# tools/conservation_harness.py's retirement-conservation scenario assumes
# this is one of exactly two scripts (the other is core/channels.py's
# _TRANSFER_RECEIVE_CUSTODY) that ever move a raw ENVELOPE (something with
# a `stream_id`, sourced from KEYS[3]/[4]/[5] processing/opening/ingress)
# out of custody -- a new envelope-shaped destination added here needs
# that instrument's sink list updated too (see tools/conservation_harness.md).
# The inbox-conservation branch below is NOT that: it moves stream ENTRIES
# (keyed by `entry_id`, sourced from KEYS[20], a disjoint identifier space
# with no `stream_id` at all) and does not need that instrument's scan to
# reach it -- see the .md for why that's a real distinction, not a gap.
_REMOVE_MEMBERSHIP_AND_OWN_LEAD_LUA = """
-- Atomic through deterministic preflight, not because EVAL rolls back (it
-- does not). Validate every type-sensitive source and destination, snapshot
-- every raw, and encode every evidence record before HDEL is the first write.
-- Port-type classification for the inbox branch below is read HERE, from
-- the registry itself, before it is removed -- not trusted from an earlier
-- Python-side observation, so classification stays at the same
-- linearization point as the removal it gates.
local this_port_type = redis.call('HGET', KEYS[1], ARGV[1])
redis.call('HEXISTS', KEYS[1], ARGV[1])
local current_lead = redis.call('GET', KEYS[2])
for _, spec in ipairs({{3, 'list'}, {4, 'list'}, {5, 'list'}, {17, 'list'}, {18, 'list'}, {20, 'stream'}, {21, 'list'}}) do
    local index, expected = spec[1], spec[2]
    local kind = redis.call('TYPE', KEYS[index])['ok']
    if kind ~= 'none' and kind ~= expected then
        return redis.error_reply('lifecycle custody key is not a ' .. expected .. ': ' .. KEYS[index])
    end
end

local processing = redis.call('LRANGE', KEYS[3], 0, -1)
local opening = redis.call('LRANGE', KEYS[4], 0, -1)
local ingress = redis.call('LRANGE', KEYS[5], 0, -1)
local function hex(raw)
    local encoded = {}
    for index = 1, #raw do
        encoded[index] = string.format('%02x', string.byte(raw, index))
    end
    return table.concat(encoded)
end
local undeliverable = {}
for _, raw in ipairs(processing) do
    table.insert(undeliverable, cjson.encode({
        agent=ARGV[1], reason='destination retired before opening',
        encoding='hex', envelope=hex(raw)
    }))
end
for _, raw in ipairs(ingress) do
    table.insert(undeliverable, cjson.encode({
        agent=ARGV[1], reason='destination retired before opening',
        encoding='hex', envelope=hex(raw)
    }))
end
local unresolved = {}
for _, raw in ipairs(opening) do
    table.insert(unresolved, cjson.encode({
        agent=ARGV[1], reason='opener outcome unknown when destination retired',
        encoding='hex', envelope=hex(raw)
    }))
end

-- Inbox conservation: keyed on whether a STREAM actually exists at the
-- canonical inbox resource, not on what the registry currently says this
-- agent's port type is. A valid stream there is already-delivered
-- mailbox content regardless of why it exists -- modules/api is the sole
-- writer today, but "preserve in place instead of conserving" for a
-- port-type mismatch was a real bypass in an earlier version: a same-
-- named successor hired later as an api-type agent would read straight
-- through to whatever an untouched predecessor inbox still held, the
-- exact inheritance this whole script exists to close, reached through a
-- port-type change instead of a same-type stop+rehire. So this always
-- conserves and always deletes; a non-api port type at retirement only
-- changes the RECORDED REASON, to make an operator reading retired-inbox
-- aware the source was not the expected api shape. XRANGE and encode
-- every entry before HDEL is the first mutation, same discipline as
-- everything above. Field NAMES and VALUES are hex-encoded -- Redis
-- permits arbitrary binary in either, including from a manual or legacy
-- write this script has no way to rule out -- as an ORDERED ARRAY of
-- [field_hex, value_hex] pairs (a Lua table with sequential integer keys
-- encodes as a JSON array), not a JSON object, so duplicate field names
-- and field order are preserved exactly rather than reconstructed. The
-- stream entry id itself is Redis-generated/validated ASCII
-- (milliseconds-sequence) and is stored as plain text: a real storage
-- invariant backs it, unlike the fields.
local retired_inbox = {}
local inbox_reason = 'destination retired with unread inbox content'
if this_port_type ~= 'api' then
    inbox_reason = 'destination retired with unread inbox content for a non-api port type'
end
local entries = redis.call('XRANGE', KEYS[20], '-', '+')
for _, entry in ipairs(entries) do
    local entry_id = entry[1]
    local raw_fields = entry[2]
    local fields = {}
    for index = 1, #raw_fields, 2 do
        table.insert(fields, {hex(raw_fields[index]), hex(raw_fields[index + 1])})
    end
    table.insert(retired_inbox, cjson.encode({
        agent=ARGV[1], reason=inbox_reason,
        entry_id=entry_id, encoding='hex', fields=fields
    }))
end

redis.call('HDEL', KEYS[1], ARGV[1])
if current_lead == ARGV[1] then
    redis.call('DEL', KEYS[2])
end
-- Keep every mutation's command arity constant. Expanding either unbounded
-- table with unpack() can itself fail after HDEL (Lua stack/argument limit),
-- and EVAL would preserve that partial membership removal.
for _, record in ipairs(undeliverable) do
    redis.call('RPUSH', KEYS[17], record)
end
for _, record in ipairs(unresolved) do
    redis.call('RPUSH', KEYS[18], record)
end
for _, record in ipairs(retired_inbox) do
    redis.call('RPUSH', KEYS[21], record)
end
-- Unconditional, matching the unconditional read/conserve above -- a
-- no-op if no inbox stream ever existed at this key.
redis.call('DEL', KEYS[20])
redis.call('DEL', KEYS[3])
redis.call('DEL', KEYS[4])
redis.call('DEL', KEYS[5])
-- Opened receipts are deliberately absent from KEYS: completed effects are
-- never replayed, and their bounded acknowledgement evidence survives stop.
-- Pause state and the delivery lease are disposable instance state.
redis.call('DEL', KEYS[6])
redis.call('DEL', KEYS[7])
-- Desired launch identity and security configuration must not cross a
-- stop/re-hire boundary when the successor omits optional StartAgent fields.
redis.call('DEL', KEYS[8])
redis.call('DEL', KEYS[9])
redis.call('DEL', KEYS[10])
redis.call('DEL', KEYS[11])
redis.call('DEL', KEYS[12])
redis.call('DEL', KEYS[13])
redis.call('DEL', KEYS[14])
redis.call('DEL', KEYS[15])
redis.call('DEL', KEYS[16])
-- The incarnation id: deleting it here, rather than at the next hire,
-- means the id exists for exactly the span between a real stop and that
-- name's next hire. A later start_agent (genuine re-hire or an ordinary
-- restart) mints a fresh one only if it finds this key already absent --
-- see _PUBLISH_MEMBERSHIP_LUA and its siblings.
redis.call('DEL', KEYS[19])
-- Headless/optional instance configuration resources appended after KEYS[21]
-- so existing KEYS[1..21] indices stay fixed. Guarded for callers passing
-- fewer keys directly.
if KEYS[22] then
    redis.call('DEL', KEYS[22])
end
if KEYS[23] then
    redis.call('DEL', KEYS[23])
end
if KEYS[24] then
    redis.call('DEL', KEYS[24])
end
if KEYS[25] then
    redis.call('DEL', KEYS[25])
end
if KEYS[26] then
    redis.call('DEL', KEYS[26])
end
if KEYS[27] then
    redis.call('DEL', KEYS[27])
end
-- The openshell cluster binding goes with the membership. The reconciler garbage-collects the retired
-- agent's sandbox from the cluster by its ownership labels (it lists every configured cluster), not by this key.
if KEYS[28] then
    redis.call('DEL', KEYS[28])
end
return {#processing, #ingress, #opening, #retired_inbox}
"""


class _IncompleteLifecycle(RuntimeError):
    """A desired or actual-state attempt has an UNKNOWN outcome."""


class ProvableActualFailure(RuntimeError):
    """An actual-state action was observably rejected and did not occur."""


class ProvableLifecycleRejection(ValueError):
    """Lifecycle validation rejected the request before any mutation began."""


class _PartialLifecycle(RuntimeError):
    """Some work was acknowledged before a later action provably failed."""


class SwitchPortRejection(ProvableLifecycleRejection):
    """A SwitchPort that did not complete; `reason` is one of `port_switch.FAILURE_REASONS`.

    The registry is back in the state the swap found it in, so receive() dead-letters the envelope."""

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else reason)


def _reject_if_switching(r, pod: str, tenant: str, agent: str, kind: str) -> None:
    """A swap owns the agent until it ends: Pause/Resume/Stop must not interleave with it."""
    if port_switch.marker_present(r, pod, tenant, agent):
        raise ProvableLifecycleRejection(f"swap_in_progress: cannot {kind} {agent} while its port is switching")


def _lifecycle_log(event: str, **fields) -> None:
    """Secondary observation must never replace lifecycle classification."""
    try:
        log_record("agentlifecycle", event, **fields)
    except Exception:
        pass


def _record_lifecycle(kind: str):
    """Record accepted, partially failed, incomplete, or pre-mutation failure outcomes."""
    def decorate(opener):
        @wraps(opener)
        def recorded(r, *, pod, tenant, envelope, **kwargs):
            payload = envelope.get("payload", {}) if isinstance(envelope, dict) else {}
            agent = payload.get("agent") if isinstance(payload, dict) else None
            correlation_id = envelope.get("correlation_id") if isinstance(envelope, dict) else None
            try:
                result = opener(r, pod=pod, tenant=tenant, envelope=envelope, **kwargs)
            except _PartialLifecycle as exc:
                _lifecycle_log(
                    f"{kind}_partially_failed", correlation_id=correlation_id,
                    destination=agent if isinstance(agent, str) else None,
                    reason=str(exc),
                )
                raise
            except _IncompleteLifecycle as exc:
                _lifecycle_log(
                    f"{kind}_incomplete", correlation_id=correlation_id,
                    destination=agent if isinstance(agent, str) else None,
                    reason=str(exc),
                )
                raise
            except Exception as exc:
                _lifecycle_log(
                    f"{kind}_failed", correlation_id=correlation_id,
                    destination=agent if isinstance(agent, str) else None,
                    reason=str(exc) or type(exc).__name__,
                )
                raise
            fields = {"correlation_id": correlation_id,
                      "destination": agent if isinstance(agent, str) else None}
            if result in ("lead_claimed", "lead_preserved"):
                fields["lead_outcome"] = result
            _lifecycle_log(f"{kind}_accepted", **fields)
            return result
        return recorded
    return decorate


def _write_desired(
    committed: list[str],
    committed_label: str,
    failure_label: str,
    mutation: Callable[[], object],
) -> object:
    """Run one desired-state write and preserve the observed commit boundary."""
    try:
        result = mutation()
    except Exception as exc:
        acknowledged = f"acknowledged: {', '.join(committed)}" if committed else "none acknowledged"
        raise _IncompleteLifecycle(
            f"{acknowledged}; {failure_label} outcome UNKNOWN after {exc}"
        ) from exc
    committed.append(committed_label)
    return result


def _actual_unknown(
    committed: list[str],
    action: str,
    exc: Exception,
    *,
    actual_acknowledged: list[str] | None = None,
) -> _IncompleteLifecycle:
    """Describe observed acknowledgements separately from an unanswered attempt."""
    parts = [f"acknowledged: {', '.join(committed)}"]
    if actual_acknowledged:
        parts.append(f"actual acknowledged: {', '.join(actual_acknowledged)}")
    parts.append(f"{action} outcome UNKNOWN after {exc}")
    return _IncompleteLifecycle("; ".join(parts))


def _actual_failed(
    committed: list[str],
    action: str,
    exc: ProvableActualFailure,
    *,
    actual_acknowledged: list[str] | None = None,
) -> _PartialLifecycle:
    """Name acknowledged work and a later actual-state action known not to occur."""
    parts = [f"acknowledged: {', '.join(committed)}"]
    if actual_acknowledged:
        parts.append(f"actual acknowledged: {', '.join(actual_acknowledged)}")
    parts.append(f"{action} failed: {exc}")
    return _PartialLifecycle("; ".join(parts))


def _target(envelope: dict, allowed_keys: frozenset[str]) -> tuple[str, dict]:
    if not isinstance(envelope, dict):
        raise ProvableLifecycleRejection("lifecycle envelope must be an object")
    try:
        payload = envelope["payload"]
    except KeyError as exc:
        raise ProvableLifecycleRejection("lifecycle envelope requires payload") from exc
    if not isinstance(payload, dict):
        raise ProvableLifecycleRejection("lifecycle payload must be an object")
    unknown_keys = sorted(set(payload) - allowed_keys)
    if unknown_keys:
        raise ProvableLifecycleRejection(f"unknown payload key {unknown_keys[0]!r}")
    agent = payload.get("agent")
    if not isinstance(agent, str):
        raise ProvableLifecycleRejection("lifecycle payload.agent must be a string")
    # Constructing an agent key validates the target before any state changes.
    try:
        prefix("check", "check", agent=agent, resource="launch")
    except KeyError as exc:
        raise ProvableLifecycleRejection(str(exc)) from exc
    return agent, payload


@_record_lifecycle("start_agent")
def start_agent(
    r,
    *,
    pod: str,
    tenant: str,
    envelope: dict,
    replace_window: Callable[[str], object],
    available_profiles: Callable[[str, str], list[str] | None],
) -> None:
    """Publish desired state using a tenant-wide profile lookup supplied by the caller."""
    agent, payload = _target(envelope, _START_AGENT_KEYS)
    policy = {}
    policy_supplied = any(side in payload for side in ("export", "import"))
    for side in ("export", "import"):
        values = payload.get(side)
        if values is None:
            continue
        if (
            not isinstance(values, list)
            or not all(isinstance(value, str) and SEGMENT_REGEX.fullmatch(value) for value in values)
        ):
            raise ProvableLifecycleRejection(
                f"StartAgent payload.{side} must be a list of tag names"
            )
        policy[side] = sorted(set(values))

    agent_port_type = payload.get("port_type", "tmux")
    if agent_port_type not in _STARTABLE_VABS:
        raise ProvableLifecycleRejection(
            f"StartAgent payload.port_type must be one of: {', '.join(sorted(_STARTABLE_VABS))}"
        )


    hmac_secret = payload.get("hmac_secret")
    kid = payload.get("kid")
    revoke_kid = payload.get("revoke_kid")
    if (hmac_secret is None) != (kid is None):
        raise ProvableLifecycleRejection(
            "StartAgent payload.hmac_secret and payload.kid must be supplied together"
        )
    if kid is not None and not (isinstance(kid, str) and SEGMENT_REGEX.fullmatch(kid)):
        raise ProvableLifecycleRejection("StartAgent payload.kid must be a segment string")
    if hmac_secret is not None and not (
        isinstance(hmac_secret, str) and len(hmac_secret) >= _MIN_HMAC_SECRET_LEN
    ):
        raise ProvableLifecycleRejection(
            f"StartAgent payload.hmac_secret must be a string of at least {_MIN_HMAC_SECRET_LEN} characters"
        )
    if revoke_kid is not None and not (isinstance(revoke_kid, str) and SEGMENT_REGEX.fullmatch(revoke_kid)):
        raise ProvableLifecycleRejection("StartAgent payload.revoke_kid must be a segment string")
    if agent_port_type != "api" and (kid is not None or revoke_kid is not None):
        raise ProvableLifecycleRejection(
            "StartAgent payload.hmac_secret/kid/revoke_kid only apply to port_type 'api'"
        )

    # Complete validation, key construction, and fallible serialization before
    # the first desired-state mutation. This is the only boundary from which a
    # validation rejection can truthfully be labelled pre-mutation.
    serialized_policy = {
        side: json.dumps(values, separators=(",", ":"))
        for side, values in policy.items()
    }
    hmac_keys_key = prefix(pod, tenant, agent=agent, resource="hmac-keys")
    policy_key = tags_key(pod, tenant, agent)
    key_record = (
        json.dumps({"secret": hmac_secret, "created_ts": time.time()}, separators=(",", ":"))
        if kid is not None else None
    )
    registry_key = prefix(pod, tenant, resource="registry")
    launch_key = prefix(pod, tenant, agent=agent, resource="launch")
    profile_key = prefix(pod, tenant, agent=agent, resource="profile")
    provider_key = prefix(pod, tenant, agent=agent, resource="provider")
    model_key = prefix(pod, tenant, agent=agent, resource="model")
    effort_key = prefix(pod, tenant, agent=agent, resource="effort")
    cwd_key = prefix(pod, tenant, agent=agent, resource="cwd")
    resume_key = prefix(pod, tenant, agent=agent, resource="resume")
    skip_key = prefix(pod, tenant, agent=agent, resource="skip-permissions")
    tools_key = prefix(pod, tenant, agent=agent, resource="claude-tools")
    cause_key = prefix(pod, tenant, agent=agent, resource="window.cause")

    cli = payload.get("cli", "claude")
    profile = payload.get("profile")
    provider = payload.get("provider")
    model = payload.get("model")
    effort = payload.get("effort")
    cwd = payload.get("cwd")
    resume = payload.get("resume")
    skip_permissions = payload.get("skip_permissions")
    claude_tools = payload.get("claude_tools") if "claude_tools" in payload else None
    if cwd is not None and agent_port_type != "headless":
        raise ProvableLifecycleRejection(
            "StartAgent payload.cwd only applies to port_type 'headless'"
        )
    cluster = payload.get("cluster")
    if cluster is not None:
        if agent_port_type != "openshell":
            raise ProvableLifecycleRejection(
                "StartAgent payload.cluster only applies to port_type 'openshell'"
            )
        if not isinstance(cluster, str) or not cluster or cluster == DEFAULT_CLUSTER:
            raise ProvableLifecycleRejection(
                f"StartAgent payload.cluster must name a registered cluster (omit it for the env-backed {DEFAULT_CLUSTER!r} gateway)"
            )
        try:
            get_cluster(r, pod, tenant, cluster)
        except ClusterError as exc:
            raise ProvableLifecycleRejection(f"StartAgent payload.cluster {cluster!r}: {exc}") from exc
    if agent_port_type not in ("headless", "openshell") and (
        model is not None or effort is not None
    ):
        raise ProvableLifecycleRejection(
            "StartAgent payload.model/effort only apply to port_type 'headless' or 'openshell'"
        )
    if agent_port_type in ("tmux", "headless", "openshell"):
        if agent_port_type in ("headless", "openshell"):
            if not isinstance(cli, str) or cli not in _HEADLESS_CLIS:
                raise ProvableLifecycleRejection(
                    f"StartAgent payload.cli for port_type {agent_port_type!r} must be one of: "
                    + ", ".join(sorted(_HEADLESS_CLIS))
                )
        elif not isinstance(cli, str) or not cli:
            raise ProvableLifecycleRejection("StartAgent payload.cli must be a non-empty string")
        if profile:
            try:
                prefix("check", "check", agent=profile, resource="profile")
            except KeyError as exc:
                raise ProvableLifecycleRejection(str(exc)) from exc
            profiles = available_profiles(pod, tenant)
            if profiles is not None and profile not in profiles:
                raise ProvableLifecycleRejection(
                    f"unknown account {profile!r}; available accounts: {', '.join(profiles)}"
                )
        elif profile not in (None, ""):
            raise ProvableLifecycleRejection("StartAgent payload.profile must be a segment string")
        if provider:
            try:
                prefix("check", "check", agent=provider, resource="provider")
            except KeyError as exc:
                raise ProvableLifecycleRejection(str(exc)) from exc
        elif provider not in (None, ""):
            raise ProvableLifecycleRejection("StartAgent payload.provider must be a segment string")
        if model is not None:
            if (
                not isinstance(model, str)
                or not model.strip()
                or any(ord(c) < 32 or ord(c) == 127 for c in model)
            ):
                raise ProvableLifecycleRejection(
                    "StartAgent payload.model must be a non-empty string without control characters"
                )
        if effort is not None:
            if (
                not isinstance(effort, str)
                or not effort.strip()
                or any(ord(c) < 32 or ord(c) == 127 for c in effort)
            ):
                raise ProvableLifecycleRejection(
                    "StartAgent payload.effort must be a non-empty string without control characters"
                )
        if cwd is not None:
            if (
                not isinstance(cwd, str)
                or not cwd.strip()
                or any(c in cwd for c in ("\x00", "\n", "\r"))
            ):
                raise ProvableLifecycleRejection(
                    "StartAgent payload.cwd must be a non-empty path string"
                )
        if agent_port_type in ("headless", "openshell"):
            if resume is not None:
                raise ProvableLifecycleRejection(
                    f"StartAgent payload.resume does not apply to port_type {agent_port_type!r}"
                )
        elif resume is not None and not isinstance(resume, bool):
            raise ProvableLifecycleRejection("StartAgent payload.resume must be a boolean")
        if skip_permissions is not None and not isinstance(skip_permissions, bool):
            raise ProvableLifecycleRejection(
                "StartAgent payload.skip_permissions must be a boolean"
            )
        if "claude_tools" in payload and not isinstance(claude_tools, str):
            raise ProvableLifecycleRejection("StartAgent payload.claude_tools must be a string")

    committed: list[str] = []
    if agent_port_type == "api":
        # Both self-supplied: the enrolling client generates its own secret and
        # hands it to lifecycle, rather than lifecycle minting one it has no
        # synchronous channel to hand back over (StartAgent is fire-and-forget,
        # HMAC verification needs the same secret on both sides to
        # recompute the MAC, so it is stored in the clear here, not hashed —
        # unlike a password hash, a digest of the secret could never reproduce
        # a matching signature.
        if revoke_kid is not None:
            _write_desired(
                committed, f"hmac key {revoke_kid!r} revoked", "hmac key revoke",
                lambda: r.hdel(hmac_keys_key, revoke_kid),
            )
        if kid is not None:
            _write_desired(
                committed, f"hmac key {kid!r} published", "hmac key publish",
                lambda: r.hset(hmac_keys_key, kid, key_record),
            )
        if policy_supplied:
            _write_desired(
                committed, "policy reset", "policy reset", lambda: r.delete(policy_key)
            )
            for side, values in policy.items():
                _write_desired(
                    committed, f"{side} policy published", f"{side} policy publish",
                    lambda side=side, values=values: r.hset(
                        policy_key, side, serialized_policy[side]
                    ),
                )
        _write_desired(
            committed, "registry row published", "registry row publish",
            lambda: r.eval(
                _PUBLISH_MEMBERSHIP_LUA,
                2,
                registry_key,
                incarnation_key(pod, tenant, agent),
                agent,
                agent_port_type,
                uuid4().hex,
            ),
        )
        return

    if agent_port_type in ("headless", "openshell"):
        if policy_supplied:
            _write_desired(
                committed, "policy reset", "policy reset", lambda: r.delete(policy_key)
            )
            for side, values in policy.items():
                _write_desired(
                    committed, f"{side} policy published", f"{side} policy publish",
                    lambda side=side, values=values: r.hset(
                        policy_key, side, serialized_policy[side]
                    ),
                )
        skip_value = "" if skip_permissions is None else ("1" if skip_permissions else "0")
        tools_present = "1" if "claude_tools" in payload else "0"
        published = _write_desired(
            committed, f"{agent_port_type} config and registry row published",
            f"{agent_port_type} config and registry row publish",
            lambda: r.eval(
                _PUBLISH_HEADLESS_MEMBERSHIP_LUA,
                13,
                registry_key,
                incarnation_key(pod, tenant, agent),
                launch_key,
                profile_key,
                provider_key,
                model_key,
                effort_key,
                cwd_key,
                skip_key,
                tools_key,
                binding_key(pod, tenant, agent),
                clusters_key(pod, tenant),
                prefix(pod, tenant, resource="lead"),
                agent,
                agent_port_type,
                uuid4().hex,
                cli,
                profile or "",
                provider or "",
                model or "",
                effort or "",
                cwd or "",
                skip_value,
                tools_present,
                claude_tools if tools_present == "1" else "",
                cluster or "",
            ),
        )
        if published == 0:
            # The script checks the named cluster before its first write: only the policy keys above may have been written.
            committed.pop()  # _write_desired counted the publish; nothing in it was written
            message = f"StartAgent payload.cluster {cluster!r} is not registered (it was removed before the start was published)"
            if committed:
                raise _PartialLifecycle(f"acknowledged: {', '.join(committed)}; {message}")
            raise ProvableLifecycleRejection(message)
        return

    existing_port_type = port_type(r, pod=pod, tenant=tenant, agent=agent)
    old_launch = r.get(launch_key) if existing_port_type == "tmux" else None
    old_launch = old_launch.decode() if isinstance(old_launch, bytes) else old_launch

    config_changed = existing_port_type == "tmux" and old_launch != cli
    if profile:
        # A profile becomes part of a config-directory path. Validate it before
        # any state mutation, then persist it before registry visibility: tmuxhost
        # may reconcile as soon as the row appears and must see the right account.
        old_profile = r.get(profile_key) if existing_port_type == "tmux" else None
        old_profile = old_profile.decode() if isinstance(old_profile, bytes) else old_profile
        config_changed = config_changed or (existing_port_type == "tmux" and old_profile != profile)
        _write_desired(
            committed, "profile published", "profile publish",
            lambda: r.set(profile_key, profile),
        )

    if provider:
        # Same ordering rule as profile: published before registry visibility, or
        # tmuxhost builds the window against the vendor's provider instead.
        old_provider = r.get(provider_key) if existing_port_type == "tmux" else None
        old_provider = old_provider.decode() if isinstance(old_provider, bytes) else old_provider
        config_changed = config_changed or (existing_port_type == "tmux" and old_provider != provider)
        _write_desired(
            committed, "provider published", "provider publish",
            lambda: r.set(provider_key, provider),
        )

    # Publish all launch state before registry membership: tmuxhost reconciles on
    # that row and an early window cannot be corrected by name-idempotent create.
    _write_desired(
        committed, "launch published", "launch publish", lambda: r.set(launch_key, cli)
    )

    if resume is not None:
        old_resume = r.get(resume_key) if existing_port_type == "tmux" else None
        old_resume = old_resume.decode() if isinstance(old_resume, bytes) else old_resume
        desired_resume = "1" if resume else "0"
        config_changed = config_changed or (existing_port_type == "tmux" and old_resume != desired_resume)
        _write_desired(
            committed, "resume published", "resume publish",
            lambda: r.set(resume_key, desired_resume),
        )

    if skip_permissions is not None:
        old_skip = r.get(skip_key) if existing_port_type == "tmux" else None
        old_skip = old_skip.decode() if isinstance(old_skip, bytes) else old_skip
        desired_skip = "1" if skip_permissions else "0"
        config_changed = config_changed or (existing_port_type == "tmux" and old_skip != desired_skip)
        _write_desired(
            committed, "skip_permissions published", "skip_permissions publish",
            lambda: r.set(skip_key, desired_skip),
        )

    # ⚠ Presence, not truthiness: `""` (unrestricted tools) is a valid desired
    # value, distinct from the key being absent from the payload at all — same
    # "absent is not empty" rule `window_env` applies on the way out.
    if "claude_tools" in payload:
        old_tools = r.get(tools_key) if existing_port_type == "tmux" else None
        old_tools = old_tools.decode() if isinstance(old_tools, bytes) else old_tools
        config_changed = config_changed or (existing_port_type == "tmux" and old_tools != claude_tools)
        _write_desired(
            committed, "claude_tools published", "claude_tools publish",
            lambda: r.set(tools_key, claude_tools),
        )
    if policy_supplied:
        _write_desired(
            committed, "policy reset", "policy reset", lambda: r.delete(policy_key)
        )
        for side, values in policy.items():
            _write_desired(
                committed, f"{side} policy published", f"{side} policy publish",
                lambda side=side, values=values: r.hset(
                    policy_key, side, serialized_policy[side]
                ),
            )
    correlation_id = envelope.get("correlation_id")
    cause = correlation_id if (
        existing_port_type != "tmux" and isinstance(correlation_id, str) and correlation_id
    ) else ""
    # Generated unconditionally, written only by whichever Lua branch below
    # finds this is a genuinely new membership (HEXISTS was false) --
    # wasted entropy on an idempotent re-enrol costs nothing, and keeping
    # the mint decision inside the SAME atomic script as the registry
    # HSET (rather than a separate SETNX call before or after it) is load
    # -bearing: a start that mints an incarnation and then fails or races
    # before its OWN registry write must not leave an orphaned id a later,
    # unrelated hire of the same name could silently inherit.
    fresh_incarnation = uuid4().hex
    if agent_port_type == "tmux":
        lead_result = _write_desired(
            committed,
            "lead and registry row published",
            "lead and registry row publish",
            lambda: r.eval(
                _PUBLISH_LEAD_MEMBERSHIP_LUA,
                4,
                prefix(pod, tenant, resource="lead"),
                registry_key,
                prefix(pod, tenant, agent=agent, resource="window.cause"),
                incarnation_key(pod, tenant, agent),
                agent,
                agent_port_type,
                cause,
                fresh_incarnation,
            ),
        )
    elif cause:
        # A fresh tmux membership makes a later window necessary. Publish its
        # cause before registry visibility so tmuxhost cannot observe the hire
        # without also observing the join key. Idempotent starts do not replace
        # this marker: their envelope did not cause a new window.
        _write_desired(
            committed,
            "window cause and registry row published",
            "window cause and registry row publish",
            lambda: r.eval(
                _PUBLISH_WINDOW_CAUSE_LUA,
                3,
                cause_key,
                registry_key,
                incarnation_key(pod, tenant, agent),
                cause,
                agent,
                agent_port_type,
                fresh_incarnation,
            ),
        )
    else:
        _write_desired(
            committed, "registry row published", "registry row publish",
            lambda: r.eval(
                _PUBLISH_MEMBERSHIP_LUA,
                2,
                registry_key,
                incarnation_key(pod, tenant, agent),
                agent,
                agent_port_type,
                fresh_incarnation,
            ),
        )
    if config_changed:
        # Remove only stale actual state. tmuxhost observes the registry row and
        # recreates the window through its canonical lead/profile/provider path.
        try:
            replace_window(agent)
        except Exception as exc:
            raise _actual_unknown(committed, "replacing the stale window", exc) from exc
    if agent_port_type == "tmux":
        return "lead_claimed" if lead_result == 1 else "lead_preserved"


@_record_lifecycle("stop_agent")
def stop_agent(
    r,
    *,
    pod: str,
    tenant: str,
    envelope: dict,
    kill_window: Callable[[str], object],
) -> None:
    """Remove desired state, then any port_type-specific state or actual window."""
    agent, _ = _target(envelope, _TARGET_ONLY_KEYS)
    if agent in _FIXED_PARTICIPANTS:
        raise ProvableLifecycleRejection(f"cannot stop fixed participant: {agent}")
    _reject_if_switching(r, pod, tenant, agent, "stop")
    registry_key = prefix(pod, tenant, resource="registry")
    agent_port_type = port_type(r, pod=pod, tenant=tenant, agent=agent)
    committed: list[str] = []
    _write_desired(
        committed, "registry row removed and owned lead cleared", "registry/lead removal",
        lambda: r.eval(
            _REMOVE_MEMBERSHIP_AND_OWN_LEAD_LUA,
            28,
            registry_key,
            prefix(pod, tenant, resource="lead"),
            receive_processing_key(pod, tenant, agent),
            receive_opening_key(pod, tenant, agent),
            prefix(pod, tenant, agent=agent, resource="ingress"),
            prefix(pod, tenant, agent=agent, resource="paused"),
            delivery_lock_key(pod, tenant, agent),
            prefix(pod, tenant, agent=agent, resource="launch"),
            prefix(pod, tenant, agent=agent, resource="profile"),
            prefix(pod, tenant, agent=agent, resource="provider"),
            prefix(pod, tenant, agent=agent, resource="resume"),
            prefix(pod, tenant, agent=agent, resource="skip-permissions"),
            prefix(pod, tenant, agent=agent, resource="claude-tools"),
            tags_key(pod, tenant, agent),
            prefix(pod, tenant, agent=agent, resource="hmac-keys"),
            prefix(pod, tenant, agent=agent, resource="window.cause"),
            receive_undeliverable_key(pod, tenant),
            receive_unresolved_key(pod, tenant),
            incarnation_key(pod, tenant, agent),
            prefix(pod, tenant, agent=agent, resource="inbox"),
            retired_inbox_key(pod, tenant),
            prefix(pod, tenant, agent=agent, resource="model"),
            prefix(pod, tenant, agent=agent, resource="effort"),
            prefix(pod, tenant, agent=agent, resource="cwd"),
            prefix(pod, tenant, agent=agent, resource="context"),
            prefix(pod, tenant, agent=agent, resource="tmux.fresh-session"),
            prefix(pod, tenant, agent=agent, resource="tmux.rolled-session"),
            binding_key(pod, tenant, agent),
            agent,
        ),
    )
    if agent_port_type in TUI_PORT_TYPES:
        try:
            kill_window(agent)
        except Exception as exc:
            raise _actual_unknown(committed, "killing the window", exc) from exc


@_record_lifecycle("pause_agent")
def pause_agent(
    r,
    *,
    pod: str,
    tenant: str,
    envelope: dict,
    interrupt_window: Callable[[str], object],
) -> None:
    """Mark an agent paused, then interrupt its CLI without changing membership."""
    agent, _ = _target(envelope, _TARGET_ONLY_KEYS)
    _reject_if_switching(r, pod, tenant, agent, "pause")
    agent_port_type = port_type(r, pod=pod, tenant=tenant, agent=agent)
    committed: list[str] = []
    _write_desired(
        committed, "paused marker published", "paused marker publish",
        lambda: r.set(prefix(pod, tenant, agent=agent, resource="paused"), 1),
    )
    if agent_port_type in TUI_PORT_TYPES:
        try:
            interrupt_window(agent)
        except Exception as exc:
            raise _actual_unknown(committed, "interrupting the window", exc) from exc


@_record_lifecycle("resume_agent")
def resume_agent(
    r,
    *,
    pod: str,
    tenant: str,
    envelope: dict,
    resume_window: Callable[[str], object],
    kick_agent: Callable[[str], object],
) -> None:
    """Clear pause, resume the CLI, then kick once per queued ingress envelope."""
    agent, _ = _target(envelope, _TARGET_ONLY_KEYS)
    _reject_if_switching(r, pod, tenant, agent, "resume")
    agent_port_type = port_type(r, pod=pod, tenant=tenant, agent=agent)
    committed: list[str] = []
    _write_desired(
        committed, "paused marker removed", "paused marker removal",
        lambda: r.delete(prefix(pod, tenant, agent=agent, resource="paused")),
    )
    actual_acknowledged: list[str] = []
    if agent_port_type in TUI_PORT_TYPES:
        try:
            resume_window(agent)
            actual_acknowledged.append("window resumed")
        except Exception as exc:
            raise _actual_unknown(committed, "resuming the window", exc) from exc
    try:
        depth = r.llen(prefix(pod, tenant, agent=agent, resource="ingress"))
    except Exception as exc:
        raise _actual_unknown(
            committed, "reading ingress depth", exc,
            actual_acknowledged=actual_acknowledged,
        ) from exc
    for index in range(depth):
        try:
            kick_agent(agent)
            actual_acknowledged.append(f"kick {index + 1}")
        except ProvableActualFailure as exc:
            raise _actual_failed(
                committed, f"kick {index + 1}", exc,
                actual_acknowledged=actual_acknowledged,
            ) from exc
        except Exception as exc:
            raise _actual_unknown(
                committed, f"kick {index + 1}", exc,
                actual_acknowledged=actual_acknowledged,
            ) from exc


_SWITCH_PORT_KEYS = frozenset({"agent", "port_type", "model", "effort"})


def _swap_preflight(r, pod: str, tenant: str, agent: str, request: "port_switch.SwitchRequest") -> str:
    """The agent's current port type, once the swap is known to be valid. Nothing has been written yet."""
    if agent in _FIXED_PARTICIPANTS:
        raise SwitchPortRejection("invalid_state", f"{agent!r} is a system participant")
    current = port_type(r, pod=pod, tenant=tenant, agent=agent)
    if current is None:
        raise SwitchPortRejection("invalid_state", f"unknown agent {agent!r}")
    if current not in port_switch.PORT_TYPES:
        raise SwitchPortRejection("invalid_state", f"{agent!r} is a {current} participant; only tmux and headless colleagues can switch")
    if current == request.port_type:
        raise SwitchPortRejection("invalid_state", f"{agent!r} is already on port_type {current!r}")
    if request.port_type == "headless":
        cli = r.get(prefix(pod, tenant, agent=agent, resource="launch"))
        cli = cli.decode("utf-8", "replace") if isinstance(cli, bytes) else cli
        if cli not in _HEADLESS_CLIS:
            raise SwitchPortRejection(
                "invalid_state", f"cli {cli!r} cannot run headless; one of: {', '.join(sorted(_HEADLESS_CLIS))}"
            )
    elif r.get(prefix(pod, tenant, agent=agent, resource="cwd")):
        raise SwitchPortRejection(
            "invalid_state", "the agent has a custom workspace (cwd); a tmux window always uses the default one"
        )
    return current


@_record_lifecycle("switch_port")
def switch_port(
    r,
    *,
    pod: str,
    tenant: str,
    envelope: dict,
    hooks: "port_switch.SwitchHooks",
    drain_timeout: float | None = None,
    window_timeout: float | None = None,
) -> None:
    """Swap one colleague between the tmux and headless ports without retiring it.

    Validate, publish the in-flight marker, pause the agent, wait (never kill) for its active turn, move
    the hot tail to where the new port reads it, flip the registry row and the port-specific keys in one
    atomic script, then resume. Incarnation, board, workspace, private memory and lead are not touched.
    Every failure before the flip leaves the agent exactly as found. A failure is a `SwitchPortRejection`
    (`drain_timeout`, `invalid_state` or `host_error`), and `GET /deliveries/{stream_id}` reports it.
    """
    stream_id = envelope.get("stream_id") if isinstance(envelope, dict) else None
    if not port_switch.is_stream_id(stream_id):
        raise SwitchPortRejection("invalid_state", "envelope has no stream_id")

    def fail(reason: str, detail: str = "") -> SwitchPortRejection:
        try:
            port_switch.record_outcome(
                r, pod=pod, tenant=tenant, stream_id=stream_id, state="failed", reason=reason, detail=detail,
            )
        except Exception:
            pass
        return SwitchPortRejection(reason, detail)

    try:
        agent, payload = _target(envelope, _SWITCH_PORT_KEYS)
        request = port_switch.parse_request(payload)
        current = _swap_preflight(r, pod, tenant, agent, request)
    except port_switch.SwitchPortError as exc:
        raise fail(exc.reason, exc.detail) from exc
    except SwitchPortRejection as exc:
        raise fail(exc.reason, exc.detail) from exc
    except ProvableLifecycleRejection as exc:
        raise fail("invalid_state", str(exc)) from exc
    except Exception as exc:
        raise fail("host_error", f"preflight failed: {type(exc).__name__}") from exc

    drain = port_switch.drain_timeout_s() if drain_timeout is None else drain_timeout
    window_wait = port_switch.window_timeout_s() if window_timeout is None else window_timeout
    marker = port_switch.marker_json(current, request.port_type, stream_id)
    paused_key = prefix(pod, tenant, agent=agent, resource="paused")
    try:
        published = port_switch.publish_marker(
            r, pod=pod, tenant=tenant, agent=agent, from_type=current, marker=marker,
        )
    except Exception as exc:
        raise fail("host_error", f"marker publish outcome UNKNOWN: {type(exc).__name__}") from exc
    if published != "ok":
        detail = "swap_in_progress" if published == "in_progress" else f"{agent!r} changed port type"
        raise fail("invalid_state", detail)

    def announce(switching: dict | None) -> None:
        publish_switching(r, pod=pod, tenant=tenant, agent=agent, switching=switching, ts=port_switch.now_iso())

    paused_by_swap = False
    flipped = False
    window_ready = True
    try:
        announce(port_switch.parse_marker(marker))
        # Safety net for a host that dies mid-swap: our own pause expires with the marker.
        paused_by_swap = bool(r.set(paused_key, 1, nx=True, ex=port_switch.MARKER_TTL_SECONDS))
        with ExitStack() as held:
            try:
                held.enter_context(delivery_lock(r, pod=pod, tenant=tenant, agent=agent, acquire_timeout=drain))
            except TimeoutError as exc:
                raise SwitchPortRejection(
                    "drain_timeout", f"the active turn did not finish within {drain:g}s; the agent was left as it was"
                ) from exc
            # No new run starts from here (paused), and none is running (we hold the lock).
            _swap_step(hooks.flush_tmux if current == "tmux" else hooks.flush_headless, agent, "flush hot tail")
            outcome = port_switch.flip_registry(
                r, pod=pod, tenant=tenant, agent=agent, from_type=current, to_type=request.port_type,
                marker=marker, model=request.model, effort=request.effort,
            )
            if outcome != "ok":
                raise SwitchPortRejection("invalid_state", f"{agent!r} changed while switching ({outcome})")
            flipped = True
            _lifecycle_log(
                "switch_port_committed", correlation_id=envelope.get("correlation_id"), destination=agent,
                reason=f"{current} -> {request.port_type}",
            )
            # After the flip, so the tmux reconciler cannot respawn the window it is about to lose.
            if current == "tmux":
                _swap_step(hooks.kill_window, agent, "kill window")
            else:
                window_ready = bool(_swap_step(hooks.await_window, agent, "await window", window_wait))
                if window_ready:
                    _swap_step(hooks.hand_off, agent, "hand off")
        if paused_by_swap:
            r.delete(paused_key)
            paused_by_swap = False
        if window_ready and not r.get(paused_key):
            for _ in range(int(r.llen(prefix(pod, tenant, agent=agent, resource="ingress")))):
                _swap_step(hooks.kick_agent, agent, "kick")
        elif not window_ready:
            _lifecycle_log(
                "switch_port_incomplete", correlation_id=envelope.get("correlation_id"), destination=agent,
                reason="tmux window did not appear in time; queued messages wait for the next kick",
            )
        port_switch.clear_marker(r, pod=pod, tenant=tenant, agent=agent, marker=marker)
        announce(None)
        port_switch.record_outcome(r, pod=pod, tenant=tenant, stream_id=stream_id, state="delivered", reason=None)
    except SwitchPortRejection as exc:
        _swap_cleanup(r, pod, tenant, agent, marker, paused_key, paused_by_swap, announce)
        raise fail(exc.reason, exc.detail) from exc
    except Exception as exc:
        _swap_cleanup(r, pod, tenant, agent, marker, paused_key, paused_by_swap, announce)
        where = "after the registry flip (the agent is on the new port type)" if flipped else "before the registry flip"
        raise fail("host_error", f"{type(exc).__name__} {where}") from exc


def _swap_step(hook, agent: str, label: str, *args):
    """One post-flip actual-state action: logged, never fatal, because the swap is already committed."""
    try:
        return hook(agent, *args)
    except Exception as exc:
        _lifecycle_log("switch_port_step_failed", destination=agent, reason=f"{label}: {type(exc).__name__}: {exc}")
        return False if label == "await window" else None


def _swap_cleanup(r, pod, tenant, agent, marker, paused_key, paused_by_swap, announce) -> None:
    """Give the agent back: lift our own pause, drop the marker, end the SSE `switching`. Best effort each."""
    for step in (
        lambda: r.delete(paused_key) if paused_by_swap else None,
        lambda: port_switch.clear_marker(r, pod=pod, tenant=tenant, agent=agent, marker=marker),
        lambda: announce(None),
    ):
        try:
            step()
        except Exception:
            pass
