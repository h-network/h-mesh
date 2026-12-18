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


# --- agents ---------------------------------------------------------------

class AgentDetail(BaseModel):
    agent: str
    port_type: str | None
    cli: str | None = Field(description="launch CLI of a colleague agent, else null")
    provider: str | None = Field(description="the provider's name only, never its address or token")


class AgentsResponse(BaseModel):
    agents: list[str]
    agent_details: list[AgentDetail]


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


class HireResponse(BaseModel):
    agent: str
    port_type: PortType
    cli: Cli
    stream_id: str


class RetireResponse(BaseModel):
    agent: str
    stream_id: str


class AgentQueueDepths(BaseModel):
    ingress: int
    egress: int
    dead: int


class AgentPresence(BaseModel):
    state: str
    since: str
    last_activity: str


class AgentStatusResponse(BaseModel):
    agent: str
    port_type: str | None
    depths: AgentQueueDepths
    presence: AgentPresence
    delivery_unverified: dict[str, Any] | None
    ingress_stalled: dict[str, Any] | None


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


REQUEST_MODELS = (HireRequest, ProviderWriteRequest, AgUiMessage, RunAgentInput)
