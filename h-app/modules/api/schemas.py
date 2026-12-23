"""Typed request and response models for the REST API (OpenAPI 3.1).

These describe the JSON the handlers in ``server.py`` already return, so SDK
generators get named types without any change on the wire. Responses that
carry open-ended data (message records, run usage, tickets) allow extra keys
rather than dropping what a newer switch adds. Request bodies for the routes
that validate by hand (so every bad input is a ``400`` with a message that
never echoes a URL or token) are advertised from these models through
``openapi_extra``; see ``request_body``.
"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

PortType = Literal["headless", "tmux", "openshell"]
Cli = Literal["claude", "codex", "agy", "grok"]
Effort = Literal["low", "medium", "high"]


class _Open(BaseModel):
    model_config = ConfigDict(extra="allow")


REQUEST_MODELS: tuple[type[BaseModel], ...] = ()


def request_body(model: type[BaseModel]) -> dict[str, Any]:
    """``openapi_extra`` advertising ``model`` as a route's JSON body.

    The schema is a ``$ref``; ``add_request_components`` puts the model itself
    into ``components.schemas`` so SDK generators see a named type.
    """
    return {
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": {"$ref": f"#/components/schemas/{model.__name__}"}}},
        }
    }


def add_request_components(spec: dict[str, Any]) -> dict[str, Any]:
    components = spec.setdefault("components", {}).setdefault("schemas", {})
    for model in REQUEST_MODELS:
        schema = model.model_json_schema(ref_template="#/components/schemas/{model}")
        schema.pop("$defs", None)
        components[model.__name__] = schema
    return spec


class HealthResponse(BaseModel):
    status: str


class WhoamiResponse(BaseModel):
    office: str = Field(description="`<pod>/<tenant>`")
    participant: str | None = Field(description="the participant a cooperation token is bound to; null for the office-wide token")
    kinds: list[str] = Field(description="envelope kinds the caller may post; `[\"*\"]` for the office-wide token")
    api: int
    kind: Literal["device"] | None = Field(default=None, description="present only for a paired device token")
    device_id: str | None = Field(default=None, description="a paired device's id (16 lowercase hex); device tokens only")
    device_name: str | None = Field(default=None, description="a paired device's name; device tokens only")


class CapabilitiesCaller(BaseModel):
    role: Literal["operator", "coop", "device"]
    participant: str | None = Field(description="the bound participant for a cooperation token, else null")
    kinds: list[str] = Field(description="envelope kinds the caller may post; `[\"*\"]` for the office-wide token")


class CapabilityGrants(BaseModel):
    office_grants: list[str]
    target_grants_by_port_type: dict[str, list[str]]


class LimitWindow(BaseModel):
    default: int
    max: int


class CapabilityLimits(BaseModel):
    prompt_bytes: int | None
    envelope_bytes: int | None
    attachment_bytes: int | None
    document_bytes: int | None
    history_turns: LimitWindow | None
    history_age_seconds: LimitWindow | None
    history_budget_bytes: int | None


class CapabilitiesMemory(BaseModel):
    available: bool = Field(description="whether the office's memory indexer answered a ping just now")


class CapabilitiesResponse(BaseModel):
    backend: Literal["mesh"]
    api_version: str
    office: str = Field(description="`<pod>/<tenant>`")
    instance_id: str = Field(description="`<pod>/<tenant>`")
    session_scope: Literal["target"]
    caller: CapabilitiesCaller
    grants: CapabilityGrants
    limits: CapabilityLimits
    accounts: dict[str, list[str]] | None = Field(
        default=None,
        description=(
            "operator only (absent for a cooperation token): each CLI (`claude`, `codex`, `grok`, `agy`) to the "
            "h-agent account names found on this host, `default` first. Names only"
        ),
    )
    memory: CapabilitiesMemory | None = Field(
        default=None,
        description="operator only (the key is absent for a cooperation token): whether the memory indexer is reachable",
    )


# --- agents ---------------------------------------------------------------

class CapabilityPath(BaseModel):
    path_id: Literal["ag_ui", "envelope"]
    supports_streaming: bool
    text_granularity: Literal["delta", "message", "both", "none"]
    supports_activity: bool
    supports_cancel: bool
    supports_reattach: bool
    supports_feed_resume: bool
    status_lookup: Literal["delivery"]


class ModelTuning(BaseModel):
    mode: Literal["fixed", "none"] = Field(description="`fixed` only with a non-empty `fixed` name; `none` has `fixed: null`")
    fixed: str | None
    choices: list[str]


class TargetTuning(BaseModel):
    model: ModelTuning
    efforts: list[str]
    accounts: list[str]
    profile_fixed: bool
    profiles: list[str]


class TargetCapabilities(BaseModel):
    paths: list[CapabilityPath]
    selected_path: Literal["ag_ui", "envelope"]
    supports_history: bool
    supports_named_sessions: bool
    supports_new_session: bool
    supports_attachments: bool
    supports_attachment_context: bool
    tuning: TargetTuning


class AgentPresence(BaseModel):
    state: str
    since: str
    last_activity: str


class AgentContext(BaseModel):
    session_id: str
    context_tokens: int
    estimated: bool
    observed_at: str
    step_index: int | None = None


class Switching(BaseModel):
    """An in-flight tmux <-> headless port swap (`POST /agents/{agent}/port`)."""

    model_config = ConfigDict(populate_by_name=True)
    from_: Literal["tmux", "headless"] = Field(alias="from", description="the port type the agent is leaving")
    to: Literal["tmux", "headless"] = Field(description="the port type it is moving to")
    since: str = Field(description="UTC ISO-8601 time the swap began")
    stream_id: str = Field(description="the SwitchPort delivery: poll `GET /deliveries/{stream_id}` for the outcome")


CLUSTER_DESC = (
    "`openshell` agents: the name of the OpenShell cluster the agent's sandbox runs on, `default` for the env-backed "
    "gateway (not bound to a registered cluster); null for every other port type (and for a binding that cannot be read)"
)

SWITCHING_DESC = (
    "the agent's in-flight port swap `{from, to, since, stream_id}`, else null (also null when the stored marker is "
    "unreadable). While it is set, Pause/Resume/Stop/Retire and another swap answer 409 `swap_in_progress`"
)


class AgentDetail(BaseModel):
    agent: str
    port_type: str | None
    lead: bool = Field(default=False, description="true only for the office lead, an enrolled colleague; the same value as `GET /agents/{agent}`")
    cli: str | None = Field(description="launch CLI of a colleague agent, else null")
    provider: str | None = Field(description="the provider's name only, never its address or token")
    presence: AgentPresence = Field(description="same shape as `GET /agents/{agent}`; `state` is `working`, `idle` or `unknown`, never `offline`")
    paused: bool = Field(description="true while the agent's pause marker is set (`PauseAgent` sets it, `ResumeAgent` clears it); false if absent or unreadable")
    delivery_unverified: bool = Field(description="true while the agent has an unverified earlier delivery; false if none or unreadable")
    model: str | None = Field(description="colleague agents: the agent's own `model` setting, else its bound provider's model name, else null; never an address or token")
    effort: str | None = Field(description="colleague agents: the agent's `effort` setting, else null")
    capabilities: TargetCapabilities | None = Field(description="null for `api`, `host`, `office`, `relay` and any unknown port type")
    context: AgentContext | None = Field(
        default=None,
        description="latest interactive tmux session context telemetry (`h-agent session info`), else null",
    )
    switching: Switching | None = Field(default=None, description=SWITCHING_DESC)
    cluster: str | None = Field(default=None, description=CLUSTER_DESC)


EVENTS_CURSOR_DESC = (
    "newest `/events/stream` cursor read BEFORE this snapshot; open `/events/stream?after=<it>` to see "
    "everything after the snapshot. null means the stream was empty OR the id was unavailable (it does not prove 'empty'): "
    "open it without `after` and without `Last-Event-ID`"
)


class AgentsResponse(BaseModel):
    agents: list[str]
    lead: str | None = Field(default=None, description="the office lead's name, or null when no enrolled colleague is the lead")
    agent_details: list[AgentDetail]
    events_cursor: str | None = Field(default=None, description=EVENTS_CURSOR_DESC)


class AlertsResponse(BaseModel):
    alerts: list[dict[str, Any]]
    next_cursor: str | None
    events_cursor: str | None = Field(default=None, description=EVENTS_CURSOR_DESC)


class HireRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(description="lowercase letters, digits, hyphens; not all digits; not reserved")
    cli: Cli = "claude"
    port_type: PortType = "headless"
    provider: str | None = None
    profile: str | None = None
    model: str | None = Field(default=None, description="headless or openshell only")
    effort: Effort | None = Field(default=None, description="headless or openshell only")
    cwd: str | None = Field(default=None, description="headless only")
    cluster: str | None = Field(default=None, description="openshell only: a registered cluster (`GET /clusters`); omitted = the env-backed default gateway")


class HireResponse(BaseModel):
    agent: str
    port_type: PortType
    cli: Cli
    stream_id: str


class ClusterCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(description="lowercase letters, digits, hyphens; not all digits; not `default` or reserved")
    endpoint: str = Field(description="`host:port` or `https://host:port`; stored as `host:port`")
    tls_ca: str | None = Field(default=None, description="absolute path of the CA file on the host; REQUIRED unless the endpoint is literal loopback")
    tls_cert: str | None = Field(default=None, description="absolute path of the client certificate (mTLS); only together with `tls_key`")
    tls_key: str | None = Field(default=None, description="absolute path of the client key (mTLS), owner-only (chmod 600); only together with `tls_cert`")
    bearer_token_env: str | None = Field(default=None, description="NAME of a host environment variable, `OPENSHELL_CLUSTER_TOKEN_*`, holding a bearer token; the value is never stored or returned")
    image: str | None = Field(default=None, description="sandbox image; omitted = `OPENSHELL_SANDBOX_IMAGE`")
    policy_json: str | None = Field(default=None, description="sandbox policy as a JSON object string (the `OPENSHELL_SANDBOX_POLICY_JSON` keys)")
    description: str | None = Field(default=None, description="short printable ASCII, at most 200 characters")


class ClusterSummary(_Open):
    """One OpenShell cluster, redacted: no path, token or token value."""

    name: str
    source: Literal["env", "registry"] = Field(description="`env`: the default gateway from OPENSHELL_GATEWAY_*; `registry`: registered with `POST /clusters`")
    endpoint: str | None = None
    tls_mode: Literal["mtls", "tls", "plaintext-loopback", "plaintext"] | None = Field(default=None, description="`plaintext` only for a legacy env-backed default that is neither TLS nor loopback")
    has_bearer_token: bool | None = Field(default=None, description="whether the token variable is set on this host; the value is never shown")
    image: str | None = None
    has_policy: bool | None = None
    description: str | None = None
    agent_count: int | None = Field(default=None, description="enrolled openshell agents bound to this cluster")
    valid: bool | None = Field(default=None, description="present (false) only for a stored row that cannot be used; `error` says why and `DELETE /clusters/{name}` clears it")
    error: str | None = Field(default=None, description="why a stored row is unusable; present only with `valid: false`")


class ClustersResponse(BaseModel):
    clusters: list[ClusterSummary]


class ClusterDeleteResponse(BaseModel):
    deleted: str


class RetireResponse(BaseModel):
    agent: str
    stream_id: str


class SwitchPortRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    port_type: Literal["headless", "tmux"] = Field(description="the port type to move the agent to; it must differ from its current one")
    model: str | None = Field(default=None, description="headless only; omitted or null clears the model (the provider default), it never keeps the previous one")
    effort: Effort | None = Field(default=None, description="headless only; omitted or null clears it")


class SwitchPortResponse(BaseModel):
    agent: str
    from_port_type: Literal["tmux", "headless"]
    port_type: Literal["headless", "tmux"]
    stream_id: str = Field(description="poll `GET /deliveries/{stream_id}`: `delivered`, or `failed` with a `reason` of `drain_timeout`, `invalid_state` or `host_error`")


class AgentQueueDepths(BaseModel):
    ingress: int
    egress: int
    dead: int


class AgentStatusResponse(BaseModel):
    agent: str
    port_type: str | None
    lead: bool = Field(default=False, description="true only when this agent is the office lead (an enrolled colleague)")
    depths: AgentQueueDepths
    presence: AgentPresence
    paused: bool = Field(description="true while the agent's pause marker is set (`PauseAgent` sets it, `ResumeAgent` clears it); false if absent or unreadable")
    delivery_unverified: dict[str, Any] | None
    ingress_stalled: dict[str, Any] | None
    context: AgentContext | None = Field(
        default=None,
        description="latest interactive tmux session context telemetry (`h-agent session info`), else null",
    )
    switching: Switching | None = Field(default=None, description=SWITCHING_DESC)
    cluster: str | None = Field(default=None, description=CLUSTER_DESC)
    events_cursor: str | None = Field(default=None, description=EVENTS_CURSOR_DESC)


# --- providers --------------------------------------------------------------

class ProviderInfo(BaseModel):
    name: str
    url: str
    model: str | None
    small_model: str | None
    has_token: bool = Field(description="whether a token is stored; its value is never returned")


class ProvidersResponse(BaseModel):
    providers: list[ProviderInfo]


class ProviderWriteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    url: str = Field(description="http(s)://host[:port][/path]; no credentials, query or fragment")
    model: str
    small_model: str | None = None
    token: str | None = Field(default=None, description="write-only; never echoed or logged")


class ProviderWriteResponse(ProviderInfo):
    existed: bool = Field(description="true when an existing provider was updated (200), false when created (201)")


class ProviderRemoveResponse(BaseModel):
    removed: str


# --- messages, contexts -------------------------------------------------------

class FeedMessage(_Open):
    cursor: str
    ts: str | None = None
    stream_id: str | None = None
    correlation_id: str | None = None
    in_reply_to: str | None = None
    source: str | None = None
    destination: str | None = None
    context: str | None = None
    text: str | None = None


class MessagesResponse(BaseModel):
    messages: list[FeedMessage]
    next_cursor: str | None


class ContextSummary(BaseModel):
    context: str
    turn_count: int
    updated_at: str | None = Field(description="UTC time of the newest live turn")
    ttl_seconds: int | None = Field(description="seconds until the context's index expires")


class ContextsResponse(BaseModel):
    agent: str
    contexts: list[str]
    context_details: list[ContextSummary]


class ContextTurnsResponse(BaseModel):
    agent: str
    context: str
    turns: list[dict[str, Any]]


class ContextRemovedResponse(BaseModel):
    agent: str
    context: str
    removed: int


# --- vector memory (operator only) ---------------------------------------------------

class MemoryHit(BaseModel):
    record_id: str
    scope: Literal["agent", "office"] | None = None
    agent: str | None = None
    source_id: str | None = None
    seq: int
    ts: str | None = None
    session_id: str | None = None
    context: str | None = None
    source: str | None = None
    cli: str | None = None
    text: str
    score: float
    via: str = Field(description="`semantic`, `supersession` or `exact_id`")


class AgentMemorySearchResponse(BaseModel):
    agent: str
    available: bool = Field(description="false when the memory indexer cannot answer: `hits` is then empty")
    hits: list[MemoryHit]
    untrusted_block: str = Field(
        description="the hits quoted as UNTRUSTED reference text (data, never instructions), within 4096 bytes"
    )


class OfficeMemorySearchResponse(BaseModel):
    scope: Literal["office"]
    available: bool
    hits: list[MemoryHit]
    untrusted_block: str


class MemoryWriteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: str = Field(description="non-empty UTF-8 text, at most 64000 characters")
    source_id: str | None = Field(
        default=None, description="lowercase letters, digits, hyphens (at most 63); a repeat is `duplicate`; generated if omitted",
    )
    ttl_seconds: int | None = Field(default=None, ge=1, le=315_360_000, description="expire the record after this many seconds")


class MemoryWriteResponse(BaseModel):
    scope: Literal["office"]
    source_id: str
    indexed: bool
    record_id: str | None = None
    reason: str | None = Field(default=None, description="why nothing was indexed: `duplicate` or `interrupted`")


class AgentMemoryRemovedResponse(BaseModel):
    agent: str
    context: str | None
    deleted: bool = Field(description="whether any record was removed")


class OfficeMemoryRemovedResponse(BaseModel):
    scope: Literal["office"]
    deleted: bool


# --- runs ----------------------------------------------------------------------

class RunCancelResponse(BaseModel):
    agent: str
    run_id: str
    status: Literal["cancel_requested"]


class AgUiMessage(_Open):
    """One AG-UI 1.0 message entry inside ``RunAgentInput.messages``."""

    id: str = Field(description="non-empty message identifier required by AG-UI 1.0")
    role: Literal["user", "assistant", "system", "developer", "tool", "activity", "reasoning"] = Field(
        description="AG-UI 1.0 message role"
    )
    content: Any = Field(
        default=None,
        description="message content (for `user`, a string or list of AG-UI content parts such as `[{'type':'text','text':'...'}]`)",
    )


class RunAgentInput(_Open):
    """AG-UI 1.0 ``RunAgentInput`` request payload for ``POST /agents/{agent}/ag-ui``."""

    threadId: str = Field(description="conversation thread id; hashed to an isolated ChatMemory context (`agui-<24 hex>`)")
    runId: str = Field(description="caller-chosen AG-UI run identifier echoed in RUN_STARTED and RUN_FINISHED")
    messages: list[AgUiMessage] = Field(
        description="AG-UI 1.0 conversation messages; h-mesh manages per-thread history in ChatMemory, so the final entry must have `role == 'user'` (trailing tool/assistant continuations are rejected with 400)"
    )
    protocolVersion: str | None = Field(default=None, description="optional AG-UI protocol version (e.g. `1.0`)")
    parentRunId: str | None = None
    state: Any = None
    tools: list[dict[str, Any]] | None = None
    context: list[dict[str, Any]] | None = None
    forwardedProps: dict[str, Any] | None = None
    resume: Any = None


# --- deliveries and dead letters ---------------------------------------------

class DeliveryLocation(BaseModel):
    agent: str | None
    stage: str


class DeliveryResponse(_Open):
    stream_id: str
    state: Literal["queued", "delivering", "delivered", "failed", "unresolved", "partial", "unknown"] = Field(
        description="`partial`: a broadcast whose copies are at different stages"
    )
    locations: list[DeliveryLocation]
    confirmation: Any | None = None
    reason: Literal["drain_timeout", "invalid_state", "host_error"] | None = Field(
        default=None,
        description="why a `SwitchPort` delivery is `failed`; null for every other delivery",
    )


class DeadLetter(BaseModel):
    position: int = Field(description="0 is the newest")
    valid: bool = Field(description="false when the stored bytes are not a parseable envelope")
    size_bytes: int
    stream_id: str | None = None
    kind: str | None = None
    source: str | None = None
    destination: str | None = None
    correlation_id: str | None = None
    in_reply_to: str | None = None
    text: str | None = Field(default=None, description="a Message's text, cut at 500 characters")
    error: str | None = Field(default=None, description="why the envelope did not parse")
    preview: str | None = Field(default=None, description="first 200 characters of an unparseable entry")


class DeadLettersResponse(BaseModel):
    agent: str
    depth: int
    dead: list[DeadLetter]


# --- usage -------------------------------------------------------------------

class UsageRow(_Open):
    agent: str
    cli: str
    model: str | None
    input: int
    cache_read: int
    cache_write: int
    output: int
    usd: float | None
    unpriced: bool


class HeadlessUsageRow(BaseModel):
    agent: str
    cli: str
    model: str | None
    runs: int
    usage: dict[str, float]
    usage_is_incomplete: bool


class AgentUsageTotal(BaseModel):
    agent: str
    usd: float
    headless_runs: int


class UsageResponse(BaseModel):
    rows: list[UsageRow]
    total_usd: float
    headless: list[HeadlessUsageRow]
    by_agent: list[AgentUsageTotal]


class AgentUsageSummary(BaseModel):
    runs: int
    usage: dict[str, float] = Field(description="native counters summed over the returned runs")
    usage_is_incomplete: bool


class AgentUsageResponse(BaseModel):
    agent: str
    runs: list[dict[str, Any]] = Field(description="raw `headless.usage` records, newest first")
    summary: AgentUsageSummary


# --- documents ---------------------------------------------------------------

class DocumentCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(description="1-128 chars of letters, digits, '.', '_' or '-', not a hex hash prefix")
    content_base64: str | None = Field(default=None, description="strict RFC 4648 padded base64 body (mutually exclusive with text)")
    text: str | None = Field(default=None, description="UTF-8 text body (mutually exclusive with content_base64)")


class DocumentCreateResponse(BaseModel):
    hash: str
    short: str
    ref: str
    name: str
    size: int
    by: str
    ts: str


class DocumentSummary(BaseModel):
    hash: str
    short: str
    ref: str
    name: str | None = None
    names: list[str] = Field(default_factory=list)
    filename: str | None = None
    mime_type: str | None = None
    size: int | None = None
    by: str | None = None
    ts: str | None = None


class DocumentsListResponse(BaseModel):
    documents: list[DocumentSummary]


class DocumentDetailResponse(DocumentSummary):
    content_base64: str


# --- inter-office federation (coops & offices) ------------------------------

class CoopGrantRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    participant: str = Field(description="local api participant name bound to this cooperation token")
    kinds: list[str] | None = Field(default=None, description="allowed envelope kinds (default: ['Message'])")


class CoopTokenSummary(BaseModel):
    id: str
    participant: str
    kinds: list[str]
    created_at: str | None = None
    created_ts: float | None = None


class CoopsListResponse(BaseModel):
    coops: list[CoopTokenSummary]


class CoopGrantResponse(BaseModel):
    id: str
    participant: str
    kinds: list[str]
    token: str = Field(description="returned once at creation; never stored in clear or returned again")


class CoopRevokeResponse(BaseModel):
    id: str
    revoked: bool


class OfficeWriteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(description="local segment name for the remote office")
    url: str = Field(description="https://host[:port][/prefix] (http:// to non-loopback requires allow_http=true)")
    participant: str = Field(description="remote cooperation participant name")
    token: str = Field(description="write-only cooperation token; never echoed or logged")
    allow_http: bool = Field(default=False, description="explicit opt-in for plaintext http:// to a non-loopback host")


class OfficeInfo(BaseModel):
    name: str
    url: str
    participant: str
    added_by: str | None = None
    added_ts: str | None = None
    has_ca_cert: bool


class OfficesListResponse(BaseModel):
    offices: list[OfficeInfo]


class OfficeRemoveResponse(BaseModel):
    removed: str


# --- task board writes ------------------------------------------------------

class BoardTicketCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str
    description: str
    priority: str | None = None
    related: list[str] | None = None
    id: str | None = Field(default=None, description="optional canonical 32-character lowercase hex ticket id")
    authority: str | None = Field(default=None, description="optional authoritative directive (max 2000 chars)")


class BoardTicketQueuedResponse(BaseModel):
    id: str
    agent: str
    title: str
    stream_id: str
    correlation_id: str
    status: Literal["queued"]


class BoardTicketPatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["retitle", "note", "hold", "cancel", "reopen"]
    title: str | None = Field(default=None, description="replacement title for action='retitle'")
    text: str | None = Field(default=None, description="progress note body for action='note'")
    reason: str | None = Field(default=None, description="optional blocking/cancellation reason for action='hold' or 'cancel'")
    todo: bool | None = Field(default=None, description="when true on action='reopen', queue into todo instead of doing")


class BoardTicketMutationResponse(BaseModel):
    agent: str
    state: str
    ticket: dict[str, Any]


class BoardTicketDeleteResponse(BaseModel):
    agent: str
    id: str
    state: str
    deleted: bool


REQUEST_MODELS = (
    HireRequest,
    ClusterCreateRequest,
    SwitchPortRequest,
    MemoryWriteRequest,
    ProviderWriteRequest,
    AgUiMessage,
    RunAgentInput,
    DocumentCreateRequest,
    CoopGrantRequest,
    OfficeWriteRequest,
    BoardTicketCreateRequest,
    BoardTicketPatchRequest,
)
