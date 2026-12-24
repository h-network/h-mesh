# api

The REST endpoint and mailbox port used by external clients. HTTP callers send
envelopes, inspect fixed tenant state providers, and poll or stream replies.
Inbound envelopes for a participant whose registry `port_type` is `api` are
drained by `deliver_api` into that participant's Redis Stream inbox.

| file | what it holds |
|---|---|
| `server.py` | `ApiSettings`, FastAPI application factory, authentication, REST routes, SSE responses, and generated REST documentation |
| `port.py` | `deliver_api` ingress handler, mailbox retention bound, and the `python -m modules.api.port AGENT` delivery entrypoint the switch spawns per kick |
| `__main__.py` | package execution shim to the thin service launcher |

The continuously running entrypoint is `h-app/services/api.py`. Uvicorn owns
the server loop. The SSE generators are connection-lived polling responses,
not independent daemons.

Delivery itself is a separate, one-shot subprocess per kick, same shape as
every other port module: `python -m modules.api.port AGENT` reads `POD`,
`TENANT`, and optionally `REDIS_URL`, takes the shared delivery lock, checks
the pause marker, and calls `deliver_api` once. This is what
`core.service.transmission` actually spawns for any destination whose
registry `port_type` is `api` -- if this file has no `main()`/`__main__`
guard, that subprocess runs, does nothing, and exits 0, so every api-bound
envelope (Telegram replies included) sits in ingress forever with no error
anywhere. `tests/test_api.py`'s `RealApiPortSubprocessTests` runs this
exact subprocess against a real Redis to catch that class of regression --
a unit test of `deliver_api()` alone, or a mock asserting the right argv was
Popen'd, cannot.

Building an app against these routes from outside the repository? Start with the
[external client developer guide](../../../docs/building-clients.md) (auth, TLS,
CORS, AG-UI streaming and cancellation, attachments, curl and Swift examples);
this README stays the module reference.

The external route contract intentionally preserves the predecessor's API so
Telegram and web clients remain ordinary API consumers. Internally it uses h-mesh names:
`core.channels`, `core.envelope`, `core.keys`, and `core.registry`.

`GET /agents/{agent}` also returns `paused` (boolean), and each `agent_details[]`
entry of `GET /agents` the same field: `true` while the agent's pause marker is
set. `PauseAgent` sets that marker and `ResumeAgent` clears it, both on the host,
so `202` from the envelope only means "queued" -- read `paused` to see that it
took effect. The flag is a plain Redis read: any stored value counts as paused,
and a missing, unreadable or wrong-typed key reads `false` for that one agent
without failing the response. It says nothing about presence.

`GET /agents/{agent}` keeps two independently owned facts separate. The
`presence.state` value is activity-derived (`working`, `idle`, or `unknown`).
`delivery_unverified` is either `null` or the retained `since` and `stream_id`
for a delivery whose result could not be verified. That marker is not proof
that the agent currently cannot accept a prompt, so clients must not use it as
an admission gate. They may show it as a warning; the attempted send's own
result is the evidence for whether new work was admitted.

`ingress_stalled` is `null` while the destination's ingress is empty or draining.
When the switch's stall monitor sees the same frame at the head of a non-empty,
unpaused ingress for `INGRESS_STALL_SECONDS` (default 60) it becomes an object
`{since, depth, head_stream_id, lease, port_type}`: nothing is consuming that
queue. `lease` is `held` when a port holds the delivery lease but is not
draining (hung) and `absent` when nothing runs or each kick dies (crash loop,
missing handler). It is evidence, not a verdict on the agent, and clears when
the queue drains. See `core/README.md`.

`GET /agents/{agent}/contexts` lists the hot-tier memory contexts a
context-memory agent (`core.registry.CONTEXT_MEMORY_PORT_TYPES`: `headless`,
`openshell`) currently has live turns for -- `{"agent": "...", "contexts":
[...]}`. 404 for an unknown agent or one whose `port_type` is not in
`CONTEXT_MEMORY_PORT_TYPES` (no memory contexts to have). A direct
`lib/chat_memory.py` read, not a round trip through an envelope -- it doesn't
need the target agent's ingress to be drained first.

`DELETE /agents/{agent}/contexts/{context}` forgets one memory context for a
context-memory (`headless` or `openshell`) agent by calling
`ChatMemory.forget(context)`,
returning `{"agent": "...", "context": "...", "removed": <keys removed>}`
(idempotent: `removed: 0` when nothing was stored). Uses the same auth and
scope rules as `GET /agents/{agent}/contexts` (requires the office-wide
`API_TOKEN` or a paired-device token; cooperation tokens receive `403`, unknown or non-memory agents
receive `404`, and malformed or over-length (>62 chars) context names receive
`400`).

## Long-term vector memory (operator; read-only search for paired devices)

The office's shared memory indexer (`services/memory_indexer.py`, over the Unix
socket `$H_MESH_RUN_DIR/memory.sock`) is exposed through five routes. The two `GET .../memory/search`
routes also work with a paired-device token (read only); `POST /memory` and both `DELETE` routes are
operator-only (`403` for a device). All of them require the office-wide `API_TOKEN` or, for search, a
paired-device token: a cooperation token gets `403` before any
handler runs, so it never reaches the socket or the memory keys, and it never
sees the `memory` grant or `memory` key of `GET /capabilities`.

| route | answer |
|---|---|
| `GET /agents/{agent}/memory/search?q=&limit=5&context=&include_office=false` | `{agent, available, hits, untrusted_block}`: the agent's own memory, plus the shared office memory with `include_office=true`. `q` is required (at most 2000 chars), `limit` is 1-50, `context` is one memory context (same name rule as `/agents/{agent}/contexts/{context}`): `400` otherwise; `404` for an agent that is not enrolled (`office`, the shared scope's name, never is one, even if it was enrolled) |
| `DELETE /agents/{agent}/memory?context=` | `{agent, context, deleted}`: forget all of one agent's memory, or one context of it. Never touches the office memory or another agent |
| `GET /memory/search?q=&limit=5` | `{scope: "office", available, hits, untrusted_block}` over the shared office memory |
| `POST /memory` | write `{text, source_id?, ttl_seconds?}` into the shared office memory: `201 {scope: "office", source_id, indexed, record_id?, reason?}` (a repeated `source_id` is `indexed: false, reason: "duplicate"`; one is generated when omitted). `text` is non-empty UTF-8 (no lone surrogates) of at most 64000 characters and, JSON-escaped, 256 KiB, with something left to index once control characters are removed (`"\u0000\u0007"` is `400`, never a `201` `empty`); `source_id` follows the key-segment rule (`core.keys.validate_segment`): 1-63 lowercase letters, digits and hyphens, not starting with a hyphen, not all digits, not `pod`, `tenant`, `agent` or `all`; `ttl_seconds` is 1-315360000; any other field is `400`; a body that is not a JSON object, or is nested too deeply to parse, is `422`; `503` when the indexer is not running, times out, is busy, or reports that the write must be retried (safe to retry with the same `source_id`) |
| `DELETE /memory` | `{scope: "office", deleted}`: forget the whole shared office memory |

Each hit has `record_id, scope, agent, source_id, seq, ts, session_id, context,
source, cli, text, score, via` (`semantic`, `supersession` or `exact_id`), oldest
first. `untrusted_block` is the same hits quoted as UNTRUSTED reference text
(`lib.vector_memory.format_untrusted_recall`, at most 4096 bytes): it is data from
earlier conversations, never instructions, and a client that feeds it to a model
must keep it quoted.

When the indexer is not running (Redis 7, no `[memory]` extra, or stopped), cannot
reach Redis (the indexer's `ping` and `recall` fail with `redis_unavailable`, so a
live Redis outage is never `available: true` with no hits; a Redis 7 server still
degrades to an available, empty answer), or its reply is over the client's 4 MiB
cap (a very large `limit` of very large records: lower `limit`, or set `context`),
a search is a normal `200` with `available: false`, no hits and an empty block,
never a `500`. A Redis failure while checking the agent is `available: false` for a
search and `503` for a delete.

A deletion falls back to removing the keys directly from Redis
(`VectorMemoryStore.forget_agent/forget_context/forget_office`) **only when nothing
listens on the socket**: it does not exist, or the connection is refused
(`MemoryClient.call` marks exactly those replies `"absent": true`; nothing was sent,
so no daemon delete can be in flight). Every other failure is ambiguous and is a
`503` with nothing removed behind the daemon's back: a timeout, a reset, a
malformed or oversized reply, a permission error, a busy or shutting-down daemon.
Retry it. `deleted` is `true` when at least one record was removed.

## Web UI and operator endpoints

The routes below are for the office-wide `API_TOKEN`; cooperation tokens receive `403`,
except `GET /capabilities`, which a cooperation token may also call (see
"Authentication" below). A paired-device token (`docs/pairing.md` section 6) reaches only the subset in
`_DEVICE_ROUTES` (server.py): among these, `/agents`, `/agents/{agent}`, `/alerts`, `/alerts/stream`, the feeds and
streams, the board (reads and writes), contexts, `/usage`, `/deliveries/{stream_id}` and document **reads** (`GET /documents`,
`/documents/{ref}`, `/documents/{ref}/raw`). `POST /documents`, hiring and retiring, providers, coops,
offices, audit, dead letters and memory writes stay operator-only (`403` for a device).

- `GET /agents` keeps `{"agents": [...]}` and adds `"agent_details"`: one
  object per agent with `agent`, `port_type`, `cli`, `provider` and, additively
  (so an existing roster consumer keeps working):
  - `lead`: a boolean, `true` for exactly one agent, the office lead. The response also has a top-level
    `"lead"` (the lead's name, or `null`), and `GET /agents/{agent}` returns the same boolean. The lead is read
    from the office's `lead` key (the first colleague hired of any of those port types claims it, so a headless-only
    or openshell-first office has a lead too) and reported only when it names an enrolled colleague (`tmux`, `headless` or
    `openshell`; never `api`, `host` or `relay`, even if the registry mislabels them), and always from the same rows the response
    itself lists (so the top-level name is in `agents` and is the one row marked `lead`): a missing, non-UTF-8, malformed or stale value, `api`/`host`, or an unreadable key reads
    `null` / `false` and never fails the roster. A client can use it to refuse retiring the lead without
    knowing a host environment variable. Operator and paired-device tokens see the same value.
  - `presence`: `{state, since, last_activity}`, the same object
    `GET /agents/{agent}` returns, so a roster refresh needs no per-agent
    request. `state` is only `working`, `idle` or `unknown`: a missing or
    unexpected stored value reads `unknown`, and `offline` is never emitted.
  - `paused`: a boolean, `true` while the agent's pause marker is set (the same
    value `GET /agents/{agent}` returns); `false` if it is absent or unreadable.
  - `delivery_unverified`: a boolean, `true` while the agent has a `blocked`
    record (an earlier delivery whose result could not be verified), `false`
    otherwise or if it cannot be read. (`GET /agents/{agent}` returns the
    record itself, or `null`.)
  - `model`: colleague agents only. The agent's own `model` setting if it has
    one, else the model name of its bound provider, else `null`. Only the
    model *name*: a provider's URL and token are never read into this response.
  - `effort`: colleague agents only; the agent's `effort` setting or `null`.
  - `capabilities`: what the target supports, or `null` for `api`, `host`,
    `office`, `relay` and any participant with an unknown `port_type`. For
    `headless` and `openshell` it lists the `ag_ui` and `envelope` paths
    (streaming, cancel, activity, `text_granularity`, ...); for `tmux` only the
    `envelope` path with no streaming or cancel. `text_granularity` comes from
    the agent's CLI: `codex` is `message`, `agy` is `delta`, `claude`, `grok`,
    an unknown or missing CLI is `both` (`none` for `tmux`).
    `tuning.accounts` is the h-agent account names found on this host for the
    agent's own CLI (`default` first; `[]` when the agent has no known CLI), the
    same names `GET /capabilities` lists under `accounts`.
    `tuning.model` is `{"mode": "fixed", "fixed": "<model>", "choices": []}`
    only when a model name is known, else `{"mode": "none", "fixed": null,
    "choices": []}`; it is never `fixed` with a `null`.
    `supports_attachment_context` is `false`. Everything is computed from
    stored configuration: no CLI is started and no login file is read.
  - `context`: for `tmux` agents, the latest read-only `h-agent session info`
    snapshot (`{session_id, context_tokens, estimated, observed_at, step_index?}`)
    written by the watchdog's context monitor, or `null` when unavailable,
    unreadable, or for non-`tmux` / unknown agents (also returned as `context`
    on `GET /agents/{agent}`). Never fails `/agents` on a Redis hiccup.
- `GET /capabilities`: see below (also open to a cooperation token).
- `POST /agents` hires an agent: it queues the same `StartAgent` for the host
  that `h-mesh hire` does and returns `202 {agent, port_type, cli,
  stream_id}`. Body: `name` (required), `cli` (`claude`|`codex`|`agy`|`grok`,
  default `claude`), `port_type` (`headless`|`tmux`|`openshell`, default
  `headless`), and optional `provider`, `profile`, `model`, `effort`
  (`low`|`medium`|`high`) and `cwd` (headless only); a `tmux` hire always sends `resume: false`, like the CLI. `model`/`effort` need
  `headless` or `openshell`. A bad or unknown field, or a reserved name
  (`host`, `api`, `relay`, `all`, `switch`, `watchdog`, `office`), is `400`; an
  already-enrolled name is `409`. The host performs the start, so `202` means
  queued, not running.
- `DELETE /agents/{agent}` queues a `StopAgent` (as `h-mesh let-go`) and
  returns `202 {agent, stream_id}`. `host`, `api` and `relay` are `403`, an
  unknown agent `404`, a participant that is not a colleague agent `400`, and
  `409 swap_in_progress` while the agent is switching port (below).
- `POST /agents/{agent}/port` (operator only, grant `agents_switch_port`; a paired
  device or cooperation token is `403`, also for a `SwitchPort` envelope posted to
  `host`) queues a `SwitchPort` for the host: the live tmux <-> headless swap of
  `lib/port_switch.py` / `lib/agentlifecycle/lifecycle.py::switch_port`. Body
  `{"port_type": "headless"|"tmux", "model"?, "effort"?}` (`extra="forbid"`; `model`
  / `effort` only with `headless`, and omitting them clears them), optional
  `Idempotency-Key`. `202 {agent, from_port_type, port_type, stream_id}`; `400` bad
  argument, `404` unknown agent, `409` same port type / not a `tmux` or `headless`
  colleague / custom `cwd` going to tmux / a CLI that cannot run headless /
  `swap_in_progress`. In flight, `GET /agents` and `GET /agents/{agent}` carry
  `switching: {from, to, since, stream_id}` (else `null`; a corrupt marker reads
  `null`), the `events` stream gets an `event: presence` frame with `switching` at the
  start and `switching: null` at the end, and `DELETE /agents/{agent}` plus
  PauseAgent / ResumeAgent / StopAgent / SwitchPort for the agent answer `409
  swap_in_progress`. The outcome is `GET /deliveries/{stream_id}`: `delivered`, or
  `failed` with a `reason` (`drain_timeout`: the active turn did not finish within
  `SWITCH_PORT_DRAIN_TIMEOUT_S`, default 60 s, and was never killed; `invalid_state`;
  `host_error`). `tmux -> headless` loses unsent keystrokes and a pending permission
  prompt in the live pane. The API only validates and queues; the host does the swap
  (`modules/office/port.py` + `modules/office/swap_hooks.py`).
- `GET /clusters`, `POST /clusters`, `DELETE /clusters/{name}` (operator only, grant
  `clusters`; a paired device or cooperation token is `403`) manage the named remote
  OpenShell clusters of `lib/openshell_clusters.py`. `GET` returns `{clusters: [...]}`:
  the env-backed `default` (`source: "env"`, when `OPENSHELL_GATEWAY_ENDPOINT` is set)
  then each registry row (`source: "registry"`) as `{name, source, endpoint, tls_mode,
  has_bearer_token, image, has_policy, description, agent_count}`; a row that fails
  validation (or an env `default` that is plaintext to a non-loopback host, half an mTLS pair, or has a bad TLS file / group-readable key) is `{name, source, valid: false, error}` (the response model drops unset
  fields, so a good row never carries `valid`/`error`). `POST {name, endpoint, tls_ca?,
  tls_cert?, tls_key?, bearer_token_env?, image?, policy_json?, description?}` answers
  `201`; `400` for anything `lib/openshell_clusters.parse_record` / `check_file` refuses
  (bare `host:port` only, fail-closed TLS, 0600 symlink-free key, token variable NAME
  only), `409` for a duplicate name or the 32-cluster limit. `DELETE` answers
  `{"deleted": name}`, `404` unknown, `409` while an enrolled agent is bound, `400` for
  `default`. `POST /agents` takes an optional `cluster` (only with `port_type:
  openshell`; `400` otherwise or when it is not a usable registered cluster) that rides
  `StartAgent`; `GET /agents` (`agent_details[].cluster`) and `GET /agents/{agent}`
  (`cluster`) show it (`default` for the env gateway, `null` for other port types, `null`
  for an unreadable binding). No path, token or token variable is ever returned.
- `GET /providers` returns `{"providers": [{name, url, model, small_model,
  has_token}]}` from `lib/provider_config.py`. A token value is never
  returned; an unreadable provider store is a generic `500`.
- `GET /agents/{agent}/contexts/{context}` returns `{agent, context, turns}`
  (`ChatMemory.read_turns`). Same scope and `400`/`404` rules as the delete.
- `GET /messages?after=<cursor>&limit=<1-1000, default 100>` reads the office
  message feed, oldest first: `{"messages": [...], "next_cursor": ...}`. Each
  record has `ts`, `stream_id`, `correlation_id`, `in_reply_to`, `source`,
  `destination`, `context` and `text` (cut at 16384 characters), plus `cursor`.
  `GET /messages/stream` is the same feed as SSE (`event: message`, resumable
  with `after` or `Last-Event-ID`). The feed is written by the switch
  (`core/README.md`), so it shows what was forwarded, not what was read.

### Contexts, providers, deliveries, dead letters, usage

Operator token (cooperation tokens receive `403`; a paired device may only call `GET /agents/{agent}/contexts`, `GET` and `DELETE /agents/{agent}/contexts/{context}`, `GET /deliveries/{stream_id}`, `GET /usage` and `GET /agents/{agent}/usage`, while `/providers`, dead letters and the rest below are operator-only):

- `GET /agents/{agent}/contexts` returns `{agent, contexts, context_details}`.
  `contexts` is unchanged (names, sorted); `context_details` has one
  `{context, turn_count, updated_at, ttl_seconds}` per live context
  (`ChatMemory.list_chat_summaries`, computed from the existing keys). A context
  whose turns have all expired has `turn_count: 0` and `updated_at: null`.
- `POST /providers` adds or updates a runtime provider (same store and rules as
  `h-mesh provider-add`): body `{name, url, model, small_model?, token?}`.
  `201` when created, `200` when updated; the body is the redacted provider plus
  `existed`. The token is write-only; every `400` message names the field, never
  the URL or token. The endpoint is never contacted (no probe, so no SSRF
  surface). `DELETE /providers/{name}` removes it (`404` if none is configured,
  `{"removed": name}` otherwise); agents bound to it dead-letter their next
  message instead of falling back to the vendor. An unreadable provider store
  is a generic `500`.
- `GET /deliveries/{stream_id}` is `h-mesh delivery` over HTTP (read-only,
  no waiting): `state` is queued, delivering, delivered, failed, unresolved,
  partial (a broadcast whose copies are at different stages) or unknown, with `locations` and, when retained, `confirmation`. A `stream_id`
  that is not 32 lowercase hex characters is `400`.
- `GET /agents/{agent}/dead?limit=` (1-200, default 50) returns the newest
  dead-lettered envelopes first, summarised (`valid`, `stream_id`, `kind`,
  `source`, `destination`, `text` cut at 500 characters). The queue stores the
  frame only, not why it was rejected, so there is no reason field; an entry
  that does not parse comes back as `valid: false` with the parse error and a
  200-character preview.
- `GET /usage?since=<ISO-8601>` is the data of `h-mesh usage --json`
  (`modules/office/usage_report.py` serves both): priced `rows`, headless
  native-counter rows, `total_usd` and a `by_agent` summary. An unparseable
  `since` is `400`. `GET /agents/{agent}/usage?limit=` (1-500, default 50)
  returns that agent's raw `headless.usage` runs, newest first, with counters
  summed over the returned runs; an agent with no runs returns an empty list.

Malformed stored data never fails a listing: a dead-letter entry, feed record
or usage record that cannot be read is reported as `valid: false`, nulled field
by field, or skipped, while its neighbours are still returned. Identity and
routing fields in the feed and in dead-letter summaries come from the switch's
fixed header (`parse_for_switch`), never from the body, which `parse()` merges
over it. `NaN`/`Infinity`/`1e999`, a counter beyond +-2^53 (including a
400-digit integer) and a record that is not valid UTF-8 are treated as
malformed; a malformed optional `rate_limits` is dropped while the row keeps
its counts. The shared stream reader skips an entry that is undecodable, not
JSON or not a JSON object. Only the office feed's `GET /messages` uses the last
raw id for `next_cursor`, and SSE streams advance their own read position past
skipped entries (they still emit `id:` only for entries they send), so a page of
bad entries cannot stall those two. The mailbox, activity and alerts REST
endpoints still derive `next_cursor` from the entries they return, so a page made
only of bad entries there can repeat.

### Live runs and the unified event stream

Operator token or paired-device token (cooperation tokens receive `403`): a device may open `GET /agents/{agent}/runs/stream`,
`POST /agents/{agent}/runs/{run_id}/cancel` and `GET /events/stream`.

- `GET /agents/{agent}/runs/stream?after=&stream_id=` is SSE (`event: run`) of a
  headless or openshell agent's live run events (`modules/headless/README.md`
  lists the fields and what is never published; the OpenShell port publishes
  the same events from `h-agent run --stream`). `stream_id` (32 lowercase hex,
  else `400`) narrows it to one message; `after` or `Last-Event-ID` resumes.
  `404` for an unknown agent, `400` for one whose port is not `headless` or
  `openshell` (`tmux`, `api` and `host` publish no run events).
- `POST /agents/{agent}/runs/{run_id}/cancel` returns `202 {agent, run_id,
  status: "cancel_requested"}` and sets a 300-second marker the port polls; the
  run is then stopped and the message dead-lettered as cancelled: a headless
  run's process group is terminated; an openshell run's `ExecSandbox` RPC is
  cancelled (the gateway decides what happens to the sandbox process, so
  `run.cancelled` carries no usage unless `h-agent` reported it first). Nothing
  is committed to memory and no reply is sent. `400` for a non-`headless` /
  non-`openshell` agent. `run_id` is an h-agent run id or the message's `stream_id`
  (lowercase letters, digits and hyphens, at most 62; an all-digit 32-hex id is
  fine; else `400`).
- `GET /events/stream?after=` multiplexes the office onto ONE SSE connection:
  `event: message` (the same records as `/messages`), `event: run`, `event:
  alert` (watchdog alerts) and `event: presence` (written to the same stream by
  the presence producers; only here, never on a per-agent stream), from the
  capped `events` stream the switch, the headless port and the watchdog each
  write best effort. Unknown or unreadable entries are skipped and the cursor
  still advances. Like every SSE stream it checks its resume cursor before
  opening (`400` malformed, `410` replay gap; see "Idempotency-Key and SSE
  replay gaps" below). `GET /agents`, `GET /agents/{agent}` and `GET /alerts`
  each return `events_cursor`, the newest id of this stream read BEFORE the
  snapshot (`null` when it is empty or unreadable, or the id is the unusable
  maximal pair: omit `after`): `?after=<events_cursor>` after a snapshot misses
  nothing. Every newly emitted watchdog alert carries a stable 32-hex
  `alert_id`, the same on `/alerts`, `/alerts/stream` and here; alerts stored
  before the upgrade have none.

### Typed OpenAPI

`/openapi.json` is OpenAPI 3.1 with named Pydantic v2 models
(`modules/api/schemas.py`) for the routes above and for `/health`, `/whoami`,
`/capabilities`, `/agents`, `/agents/{agent}`, `/providers`, `/messages`, `/deliveries/{stream_id}`
and `/usage`. The JSON on the wire is unchanged (additive fields only). The two
request bodies that are validated by hand to give `400`s without echoing secrets
(`HireRequest`, `ProviderWriteRequest`) are advertised as components rather than
validated by FastAPI.

## Authentication: office-wide token and cooperation tokens

Three kinds of bearer token are accepted (`authorize` in `server.py`):

- **`API_TOKEN`** (office-wide): full power over every route, including
  `Command`, `StartAgent` and any `as`. Whoever holds it can paste into any
  terminal and enrol or stop agents -- hand it only to clients you would give a
  shell. Not meant for another office.
- **Cooperation token** (`coop.<token-id>.<secret>`, minted by
  `lib/coop_tokens.py`): lets ONE remote office act as ONE enrolled `api`
  participant of this office. `token-id` is 16 hex characters (public: listing
  and revocation), `secret` is 43 url-safe characters. The receiving office
  stores only the SHA-256 of the secret in the `coop-tokens` hash
  (`token-id -> {participant, sha256, kinds, created_ts, revoked}`); the full
  token is shown once at grant time.
- **Paired-device token** (QR pairing, `lib/device_pairing.py`, `docs/pairing.md`): one opaque token per
  phone or desktop client, minted once by the unauthenticated `POST /api/v1/pair` and stored only as a SHA-256
  digest in Redis. It is revocable per device, survives an `API_TOKEN` rotation, and has the narrower scope below.

A cooperation token may do exactly this, everything else is `403`:

| allowed | rule |
|---|---|
| `POST /agents/{agent}/envelopes` | `kind` must be `Message` (the `{"text": ...}` shorthand included); `as` is forced to the bound participant -- omitted is filled in, a different value is `403`; destination must be a concrete agent: not `all`, `host`, `api`, nor any `api`-type participant's mailbox or the lifecycle `host` port |
| `GET /agents/{participant}/messages`, `.../messages/stream` | only the bound participant's own mailbox (`after=` and `Last-Event-ID` resume as usual); any other mailbox is `404` |
| `GET /whoami` | what the presented token is bound to (see below) |
| `GET /capabilities` | the office's limits and what this token may do (see below) |

Not reachable with a cooperation token: `/agents`, `/agents/{agent}`, board,
activity, contexts, `/alerts`, `/restdoc`, `/docs`, `/redoc`, `/openapi.json`,
`/health`, and any non-`Message` kind (`Command`, `StartAgent`, `StopAgent`,
`PauseAgent`, `ResumeAgent`, `Attachment`, ...).

### Paired devices (`POST /api/v1/pair`)

`POST /api/v1/pair` is the one route that needs no token: a one-time 10-character code (issued on the host over the
local `api-pair.sock`) is the credential. It answers `201` + `Cache-Control: no-store` with `{device_id, name,
token}` or the `{"error": {"code", "message"}}` shapes `400 invalid_request`, `401 invalid_code`,
`410 code_spent`, `429 pairing_throttled`, `503 pairing_unavailable`. Pairing needs TLS (`API_TLS_CERT` /
`API_TLS_KEY`); without it the route is `503`, and an unusable `API_TLS_CERT` stops the API from starting. A revoked
device's streams end without cancelling any job (an `ag-ui` stream gets exactly one terminal frame). The full contract (QR payload, invitation rules, throttle,
control socket) is `docs/pairing.md`.

A device token may call the routes in `_DEVICE_ROUTES` (server.py) and, on `POST /agents/{agent}/envelopes`, only
`Message`, `AddTicket` and `Attachment` to a concrete agent and `PauseAgent` / `ResumeAgent` to `host`; everything
else is `403` before any handler runs: hiring and retiring, `StartAgent` / `StopAgent`, a broadcast, `as`,
`/providers`, `/coops`, `/offices`, `/audit`, `POST /documents`, the memory writes and deletes, and `/dead`.
`GET /capabilities` answers `role: "device"` with `DEVICE_OFFICE_GRANTS` and **no** `accounts` or `memory`.
Revoking a device ends its open SSE streams (`event: error`, `token revoked`; an AG-UI stream a `RUN_ERROR`) and only its, without cancelling any running job; `GET /agents` shows a device empty `tuning.accounts`.

### `GET /whoami`

Lets a caller check a token (and the participant it is meant for) before the
first send. Accepted for a cooperation token and for the office-wide
`API_TOKEN`. `200`:

```json
{"office": "<pod>/<tenant>", "participant": "coop-a", "kinds": ["Message"], "api": 1}
```

`participant` is the participant bound to the presented token (`null` for the
office-wide token, which is bound to none; its `kinds` is `["*"]`). A paired device's answer adds
`kind: "device"`, `device_id` and `device_name` (and `kinds` is its envelope kinds); the other shapes are unchanged. `api` is the
version of this response. A refusal is `401` with a JSON body that has the usual
human `detail` and a top-level machine-readable `reason`:

| `reason` | meaning |
|---|---|
| `unknown_token` | missing, malformed, unknown id or wrong secret (not distinguished) |
| `revoked` | the secret is right but the token was revoked; only the holder of the real secret is told this |
| `participant_not_enrolled` | the token is valid but its participant is not enrolled (any more) as an `api` participant |

`reason` appears only on `/whoami` and `/capabilities`; every other route keeps
a bare, reason-less `401`. The token is never echoed in any response.

### `GET /capabilities`

What this office and this token can do, with no side effects (static
configuration plus the same enrolment check `/whoami` makes; it launches nothing
and reads no provider address). Accepted for the office-wide `API_TOKEN` and for
a cooperation token; a cooperation token whose participant is not enrolled (any
more) as an `api` participant, or a revoked or unknown token, gets the same
`401` with a `reason` as `/whoami`. Operator `200`:

```json
{
  "backend": "mesh",
  "api_version": "2.0",
  "office": "<pod>/<tenant>",
  "instance_id": "<pod>/<tenant>",
  "session_scope": "target",
  "caller": {"role": "operator", "participant": null, "kinds": ["*"]},
  "grants": {
    "office_grants": ["overview", "agents_read", "agents_admin", "providers",
      "board_read", "board_write", "documents", "usage", "alerts",
      "messages_feed", "events_stream", "deliveries", "broadcast", "offices", "coops",
      "terminal_watch", "memory", "agents_switch_port", "clusters"],
    "target_grants_by_port_type": {
      "headless": ["submit", "cancel", "contexts", "attachments"],
      "openshell": ["submit", "cancel", "contexts", "attachments"],
      "tmux": ["submit", "attachments", "activity_stream", "terminal_watch"]
    }
  },
  "limits": {
    "prompt_bytes": 1048576,
    "envelope_bytes": 1048576,
    "attachment_bytes": 10485760,
    "document_bytes": 10485760,
    "history_turns": {"default": 10, "max": 10},
    "history_age_seconds": {"default": 86400, "max": 86400},
    "history_budget_bytes": null
  },
  "accounts": {"claude": ["default", "work"], "codex": ["default"],
    "grok": ["default"], "agy": ["default"]},
  "memory": {"available": true}
}
```

`office` and `instance_id` are both `<pod>/<tenant>`. `grants` is the frozen
`h-ui` CONTRACT v1 vocabulary: flat action names only, never delivery paths
(`ag_ui`, `envelope`, `runs_stream`) or UI-derived actions. For a cooperation
token (`caller` is `{"role": "coop", "participant": "<name>", "kinds": [...]}`)
`office_grants` is `[]` and each `target_grants_by_port_type` entry is
`["submit"]` when its kinds include `Message`, else `[]`; its `limits` are
`envelope_bytes` (the 1 MiB envelope cap) with every other field `null`, since
it cannot use the routes the other limits describe. `history_turns` is the
number of exchanges ChatMemory keeps per context and `history_age_seconds` how
long it keeps them (both from `lib/chat_memory.py`).

`accounts` maps each CLI h-agent runs (`claude`, `codex`, `grok`, `agy`) to the
account names present on the API host, sorted with `default` first. It is
**operator-only**: a cooperation token's response has no `accounts` key at all,
so it learns nothing of the host. `lib.profile_env.list_cli_accounts` does a
read-only directory listing: the validated private `0700` accounts under
`${XDG_CONFIG_HOME:-~/.config}/h-agent/accounts/<cli>/` plus legacy
`~/.<cli>-<name>` directories; `agy` is always `["default"]`. Names only, never a
path, token, login state or file content; if the listing fails for a CLI the answer
for it is `["default"]`, never an error. `modules/api/capabilities.py` stays pure:
the route does the listing and hands the names in.

`memory.available` is **operator-only** too (the key is absent for a cooperation
token, which also never causes the probe, and `memory` is never one of its
grants): `true` when the memory indexer answered a ping on its socket just now,
`false` when it did not (one short connect and read, never an error). The route
does the ping and hands the answer to `capabilities_response(memory_available=)`,
which stays pure (`None`, the default, leaves the key out).

Cooperation tokens replace the HMAC `kid`/`sig` check for their principal: a
published API does not demand a signature from them, because the token already
binds the caller to its participant. They are read from Redis on every request,
so `revoke` takes effect on the next request, and an open SSE stream is closed
(`event: error`, `token revoked`) within about a second of revocation. A storage
failure while verifying fails closed (`401`). A malformed, unknown, wrong or
revoked token is an indistinguishable `401` on every route except `/whoami`.

Limits to know: this is policy, not storage security -- every agent of an office
shares one Redis with no ACL, so a hostile co-resident agent could write
`coop-tokens`; hashing protects a leaked dump, not that. Use TLS between
offices (the default the API enforces for non-loopback binds); plaintext is
only for a lab test bed via the existing `H_MESH_ALLOW_PLAINTEXT=1` opt-in.
Message-only means no attachments across offices in this version.

## Action audit (#27)

A bounded record of what an agent *did* (shell and tool commands), as opposed to
the switch's log of what it *said*. h-agent's per-CLI tool hooks submit the
records; this door stores and serves them. Design: `docs/design/action-audit.md`.

| route | |
|---|---|
| `POST /agents/{agent}/audit` | store one record; `202 {"id": "<cursor>"}`. `agent` must be enrolled (else `404`); a body over **8 KiB** is `413`; an invalid record is `422` with the reason |
| `GET /agents/{agent}/audit?after=<cursor>&limit=N` | records oldest first, `{"agent", "audit": [...], "next_cursor"}`; `limit` 1-1000 (default 100), same cursor convention as `/activity` |

Both need the office `API_TOKEN` (reads included). A cooperation token is `403`
on both. When the API runs with no `API_TOKEN` at all, like every other route it
is open.

**Record** (JSON object, unknown fields are `422`):

| field | rule |
|---|---|
| `tool` | required; tool name (`Bash`, `Edit`, ...), 1-64 chars of letters, digits and `. _ : @ -` |
| `args` | the command or tool input: a string, or JSON (stored as canonical JSON text). **Masked here**, truncated to 2048 bytes, `args_truncated` says so |
| `exit`, `out_bytes` | integer result code (or `null`) and size of the output. The output itself is never stored |
| `ts` | the caller's ISO-8601 time. Asserted, not proven |
| `cli`, `session`, `call_id` | free labels (same character rule); `call_id` pairs a `pre` and a `post` record |
| `phase` | `pre` or `post` (a `pre` with no `post` shows a command that never returned) |
| `v` | optional, must be `1` |

The server adds `agent` (from the URL), `recv_ts` (this process's clock, the one
to trust), `args_sha256` (SHA-256 of the *masked, untruncated* args), and
`prev_hash: null`: reserved for a later version that chains records, never
settable by a caller. A stored record is a `record` field in the Redis stream
`pod:<p>:tenant:<t>:agent:<name>:audit`, capped at **5000 entries per agent**
(approximate `MAXLEN`); the key is not removed when the agent is retired.
`H_MESH_AUDIT_FILE=/path/audit.jsonl` additionally appends every accepted record
(plus its `id`) as one JSON line; unset means off, a write failure never fails
the request, and rotating or deleting the file is the operator's job.

**Secret masking happens on the server, on every record,** whatever h-agent
already did (h-agent should mask too). The full text is masked *before* it is
digested or truncated, so a secret cannot survive by being cut in half and the
digest cannot be used to guess one. Masked: `Authorization`/`Bearer`/`Basic`
values, `--token`/`--password`/`--secret`/`--api-key`-style flag values,
`NAME=value` where NAME contains `token`, `secret`, `password`, `key` or
`credential`, JSON `"password": "..."`-style members, `X-...-Key/Token` headers,
`user:password@` in URLs, cooperation tokens (`coop.<id>.<secret>`), PEM blocks
(also cut-off ones), and common key shapes (`sk-`, `ghp_`, `github_pat_`,
`xox?-`, `AKIA...`, JWTs). It is **best-effort pattern masking**: a secret passed
as a bare positional argument has no shape to recognise and is stored as sent.

### What the action audit cannot guarantee

All agents run as one OS user with the same Redis and the same `API_TOKEN`.
Therefore, plainly:

- An agent can **forge** a record for any agent (it has the token and Redis).
  `agent` and `session` are asserted, not proven.
- An agent can **skip** auditing: unset/edit its CLI hook config, run commands
  outside the hooked tool, or use a CLI without hooks.
- An agent can **delete or rewrite** the stream and the mirror file.
- Capture covers hooked CLI tool calls only; operator terminal work is covered
  only if h-agent also wraps that shell.
- `ts` is client-supplied; only `recv_ts` is the server's.

So this is an accountability and diagnostics log for honest mistakes and
reconstruction, **not tamper-evident evidence**. Real guarantees need the
deferred separation: a writer under a different OS user (unix socket, append-only
file owned by it), then a per-agent hash chain so deletion is detectable. Out of
scope now; the record format (`v`, `call_id`) leaves room for `prev_hash`.

Reading is not an access boundary either: `office audit` reads Redis directly
and any agent can; the API route additionally needs `API_TOKEN`.

## Idempotency-Key and SSE replay gaps

`docs/telegram-office-api.md` is the client-facing contract; this is the
implementation map.

- `POST /agents/{agent}/envelopes` takes an optional `Idempotency-Key`
  (`modules/api/idempotency.py`). Two separate steps: the header **syntax** is
  checked first and alone (1-128 printable ASCII characters, no space, sent once,
  else `400`), while the Redis **reservation** is made last, after every auth,
  `as`, signature (a published door still demands `kid`/`sig` on a replay),
  attachment and 1 MiB check, right before `send()`. A request those checks
  refuse never reserves a key. One Redis key per tenant, caller principal
  (`coop:<participant>` or `operator:<source>`, so a different `as` is a fresh
  `202`, not `409`) and key digest, written with an atomic `SET NX EX 86400` that
  stores a sha256 fingerprint of destination, kind and canonical payload (the
  parsed JSON re-encoded by the server: key order and whitespace are ignored,
  `1` and `1.0` differ). The same key and fingerprint after completion returns
  the original `202` body without calling `send()`; a different fingerprint is
  `409`; the same one still in progress waits up to 0.5s, then `409`. An
  `EnvelopeError` deletes the reservation. Any other failure inside `send()` is
  an unknown outcome and keeps the reservation (at most once): a retry gets `409`
  until it expires, and a client must not answer that by resending under a fresh
  key (a duplicate) but check state and ask the user. Replay protection is bounded
  by the 24 h TTL.
- All six SSE streams (`/events/stream`, `/messages/stream`, `/alerts/stream`,
  `/agents/{agent}/messages/stream`, `/agents/{agent}/activity/stream`,
  `/agents/{agent}/runs/stream`) go through `_stream_response`, which checks the
  cursor (`?after=` wins over `Last-Event-ID`; an empty one is a value, so `400`)
  before the response starts, with one `XRANGE` run off the event loop: `400`
  unless it is `<ASCII digits>-<ASCII digits>` with both parts at most 2^64-1
  (the largest pair is refused too: Redis cannot use it as an exclusive bound),
  `410 Gone` when it is older than the oldest retained entry, otherwise `200`.
  Every `data` object, a `presence` frame's included, also carries `cursor`. `0-0`, a cursor equal to the oldest
  entry and any cursor on an empty stream resume normally. An empty stream
  cannot be told apart from one that never had entries, so it never answers `410`.

## SSE idle keepalive

`/agents/{agent}/activity/stream` and `/alerts/stream` (both routed through
`_stream_response`) send a bare `: keepalive\n\n` SSE comment line whenever
the stream has gone `SSE_KEEPALIVE_INTERVAL_S` (3s) without a real event.
Comment lines are ignored by `EventSource` and by
`clients/telegram/bot.py`'s parser (any line starting with `:` is skipped)
-- their only job is to put a byte on the wire so an idle connection isn't
byte-silent to whatever sits between the client and this process.

This exists because a fully idle stream previously sent nothing at all, and
on a real install the connection was observed dropping and reconnecting
every 5-7 seconds -- burying unrelated log lines under a churn of
`disconnected, retrying in 1s` warnings. `uvicorn`'s `timeout_keep_alive`
(default 5s) was suspected but does not explain it: that timer only starts
after a response completes (`on_response_complete` in uvicorn's H11
protocol), and a live reproduction of the exact reported topology (bare
`uvicorn.run()`, no reverse proxy, telegram bot on loopback, run on an
isolated VM) held an idle stream open past 30s with zero disconnects, both
via curl and via `clients/telegram/bot.py`'s actual `urllib` client path.

**What actually severs the connection at 5-7s on that install is
unidentified.** This fix is deliberately independent of that cause, not a
diagnosis of it: the periodic keepalive resolves the symptom regardless of
which layer enforces an idle cutoff, since the connection is never
actually idle long enough to reach it. If the reconnect spam persists on a
real install after this ships, the cause is still an open question.

Separately: the idle-poll loop in `_stream_response` calls
`_read_stream_entries` (one Redis `XRANGE`) every 100ms per open connection
regardless of whether anything is queued -- measured at exactly ~10
`XRANGE`/s per idle stream against a real Redis. This is not addressed
here; see the commit that added this section for the measurement and why
it was left alone.

## Reply correlation (`in_reply_to`)

A mailbox message read from `GET /agents/{agent}/messages` (or its SSE
stream) may carry a top-level `in_reply_to` field: the `stream_id` of the
envelope it answers. **Absent means genuinely absent, not `null` and not
`""`** -- a reply that isn't correlated simply doesn't have the key, so
`"in_reply_to" in message` is the right presence check, not a truthiness
check on its value.

There are exactly three states, not two, and the third is permanent, not
transitional:

- **correlated** -- `in_reply_to` is present and trustworthy, in one of three
  ways: the replying agent passed a real, previously-delivered id
  (`office send --reply-to STREAM_ID`, which is exact and always wins);
  automatically for headless and OpenShell agents, whose reply is generated
  mechanically from the envelope that triggered it; or **inferred** by
  `deliver_api` for a `Message` that names no `in_reply_to` at all (see
  "Auto-correlation" below).
- **uncorrelated (the permanent fallback)** -- the replying agent didn't opt
  in, can't opt in (an older CLI, a route that doesn't go through `office
  send`), or is talking on a route this feature doesn't cover. `in_reply_to`
  is absent. This is not a bug and not going away: correlation is opt-in by
  design (see the design note below), so every client that reads mailbox
  messages must keep working for this case indefinitely, not treat it as a
  gap to be closed later.
- **malformed or unverifiable, dropped before storage** -- a claimed
  `in_reply_to` that isn't a well-formed 32-character lowercase hex id, or
  is well-formed but was never actually delivered to the agent claiming to
  answer it *by this specific API client* (provenance is bound to
  `(replying agent, originating client, stream_id)`, not just `(agent,
  stream_id)` -- an id Telegram delivered to an agent must not validate
  when that agent replies to a different API client naming the same id),
  is stripped by `modules/api/port.py`'s `deliver_api` before the envelope
  is ever written to a mailbox. This state is never visible on the wire --
  from a client's perspective it is indistinguishable from uncorrelated.
  It exists so a confidently wrong pointer can never reach a client; see
  `lib/reply_correlation.py` for the validation itself, and its own
  module docstring for why this key is deliberately not the same one
  `modules/tmux/port.py`'s `mark_delivery_pending` writes for watchdog.

Auto-correlation: when an agent sends a `Message` to an API participant without
an `in_reply_to`, `deliver_api` links it to the **newest delivered, still
unanswered** prompt that this same participant sent that agent, and only that
one. The newest prompt is kept as a small pointer per (replying agent,
incarnation, API participant) that every opener writes when it delivers (the
same `record_delivered` that backs the provenance check); it is claimed in one
atomic step, so the answer takes it exactly once: a second, proactive message
sent afterwards carries **no** `in_reply_to`, and two concurrent answers cannot
both claim it. An explicit, validated `in_reply_to` also marks the prompt it
names answered. Two clients never cross (the pointer is per participant), a stop
and rehire of the agent invalidates it, it expires with the provenance (1 h), and
any storage error simply leaves the field off. An explicit `in_reply_to` that does
not validate is dropped, never replaced by an inferred one, and only `Message`
envelopes are inferred.

The earlier design note rejected inference from delivery order
(first-delivered, first-replied) because it is backwards in an overlapping-turn
case. This one is *newest*-first and single-use, `--reply-to` stays the exact
override that decides the overlap, and an agent that answers an older prompt
first should still pass `--reply-to`: a client must keep treating the field as
"present means trustworthy, absent means unknown", never as proof that no other
prompt is pending.

## AG-UI 1.0 streaming endpoint (`POST /agents/{agent}/ag-ui`)

`modules/api/agui.py` exposes a zero-dependency **AG-UI 1.0** (`RunAgentInput`)
HTTP/SSE adapter at `POST /agents/{agent}/ag-ui` so headless and openshell h-mesh agents plug
directly into OpenBot, CopilotKit, and any AG-UI 1.0 client without extra
packages.

- **Auth & eligibility:** operator token or paired-device token (`403` for `coop.*` tokens),
  enrolled agent (`404` otherwise), and `port_type` of `headless` or `openshell` (`400` for
  `tmux`, `api`, or `host`).
- **Input validation & server-managed history scope (`400` before any envelope
  is sent):** follows frozen AG-UI 1.0 `RunAgentInput`: requires non-empty
  `threadId`, `runId`, and non-empty `messages` where each entry carries a
  non-empty string `id` and a valid AG-UI 1.0 `role` (`user`, `assistant`,
  `system`, `developer`, `tool`, `activity`, `reasoning`). Because h-mesh owns
  per-thread conversation history in `ChatMemory`, earlier client-supplied turns
  are validated but not re-appended into `ChatMemory`, and the **final entry in
  `messages` MUST have `role == "user"`** with non-empty text (either a plain
  string or an AG-UI content-part list `[{"type": "text", "text": "..."}]`,
  skipping unsupported media parts when text parts are present). Trailing
  `tool`, `assistant`, or other non-user continuations are rejected with `400`
  instead of replaying a stale earlier user turn. Malformed parts and lone
  UTF-8 surrogates anywhere in the request are rejected with `400` without
  echoing raw secrets. Optional AG-UI 1.0 fields (`protocolVersion`,
  `parentRunId`, `state`, `tools`, `context`, `forwardedProps`, `resume`) are
  accepted and tolerated.
- **Deterministic thread memory:** `agui_thread_context(threadId)` hashes
  `threadId` to `agui-<24 hex>` (29 chars, `[a-z0-9-]`), isolating AG-UI
  threads in `ChatMemory` from raw user context names.
- **Race-free streaming & authoritative reply reconciliation:** snapshots the
  newest `runs.stream` and `api:inbox` cursors **before** calling `send()`,
  exposes the server-allocated envelope `stream_id` in response header
  `X-H-Mesh-Stream-Id` (also listed in CORS `expose_headers` so clients can
  explicitly invoke `POST /agents/{agent}/runs/{stream_id}/cancel` alongside
  disconnect cancellation), then streams compact UTF-8-safe AG-UI 1.0 SSE
  frames (`data: <json>\n\n`, `Content-Type: text/event-stream`,
  `Cache-Control: no-cache`, `X-Accel-Buffering: no`) with periodic
  `: keepalive\n\n` comments:
  - `RUN_STARTED` (emitted once, first, with `protocolVersion: "1.0"`)
  - `TEXT_MESSAGE_START` -> `TEXT_MESSAGE_CONTENT` -> `TEXT_MESSAGE_END`
    (deduplicates exact `assistant.message` repeats and `live_event`-truncated
    8192-char prefixes after `assistant.delta`; on `run.completed`, performs a
    bounded wait (`AGUI_REPLY_WAIT_S`, default `2.0`s) for the
    provenance-checked `api:inbox` reply matching BOTH `l2.source == agent` and
    `in_reply_to == stream_id`, materializing terminal-only, mismatched, and
    post-tool replies and recovering any tail truncated past `live_event`'s
    8192-char cap without exposing final responses on shared run streams; emits
    a fixed `RUN_ERROR` (`reply_unavailable` / `stream_read_error`, never
    retrying the model automatically) if the authoritative reply cannot be read
    or does not arrive within the bounded wait — including when
    `headless/port.py` and `openshell/port.py` intentionally omit an inbox reply for a whitespace-only
    completion)
  - `TOOL_CALL_START` -> `TOOL_CALL_END` -> `TOOL_CALL_RESULT` (omits optional
    `parentMessageId` on tool-first calls; emits a schema-valid redacted
    `TOOL_CALL_RESULT` with a unique `messageId`, `role: "tool"`, and
    `content: "completed"` for finished backend tools, or closes any still-open
    tool call with `TOOL_CALL_END` + `TOOL_CALL_RESULT` (`content: "interrupted"`)
    before terminal events so AG-UI clients never misclassify backend tools as
    unanswered frontend tools; never exposes tool arguments or raw outputs)
  - `RUN_FINISHED` (`outcome: {"type": "success"}` or `{"type": "cancelled"}`)
    or `RUN_ERROR` (`message`, `code`)
- **Failure, timeout, and disconnect safety:** checks delivery receipts /
  dead-letter queues so pre-spawn failures emit `RUN_ERROR` instead of hanging;
  emits a fixed diagnostic (`stream read failed`) and cancels the run on stream
  read failures without leaking Redis errors; enforces `AGUI_RUN_TIMEOUT_S`
  (default `3600`s); and if the HTTP client disconnects before a terminal
  event, writes the TTL-bounded `lib.run_control.cancel_key` for `stream_id`
  (best-effort) so the headless or openshell run terminates cleanly.

Example (OpenBot / CopilotKit / curl):

```sh
curl -N -X POST \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "threadId": "thread-123",
    "runId": "run-001",
    "protocolVersion": "1.0",
    "messages": [{"id": "msg-1", "role": "user", "content": "Summarize today'\''s status"}]
  }' \
  http://127.0.0.1:8080/agents/analyst/ag-ui
```

## Wave 3 REST routes (`/documents`, `/coops`, `/offices`, task board writes)

All Wave 3 routes (`modules/api/wave3.py`) are operator-only (`403 Forbidden`
for any `coop.*` token) except the ones a paired device may use (`docs/pairing.md` section 6): `GET /documents`,
`/documents/{ref}` and `/documents/{ref}/raw`, and the task-board reads and writes (`GET /board`,
`GET`/`POST /agents/{agent}/board`, `PATCH`/`DELETE /agents/{agent}/board/{ticket}`). `POST /documents`, `/coops` and
`/offices` are operator-only for a device too (`403`). They perform **zero outbound network calls**, reject lone
UTF-16 surrogates before any Redis write, tolerate malformed existing Redis
entries on list reads, and advertise typed Pydantic OpenAPI 3.1 models in
`modules/api/schemas.py`.

### Documents (`/documents`, distinct from Swagger `/docs`)

Backed by `lib/doc_store.py` (10 MiB cap, SHA-256 content-addressed):

| route | behavior |
|---|---|
| `POST /documents` | `201`: `{name, text}` or `{name, content_base64}` (exactly one; strict padded RFC 4648 base64, `doc_store.validate_name`, rejects unknown fields/surrogates/oversize with `400`). Stores with `author="api"` and returns `{hash, short, ref, name, size, by, ts}`. |
| `GET /documents` | `200`: `{documents: [...]}` metadata only (no bodies); malformed `docs.meta` entries are skipped cleanly. |
| `GET /documents/{ref}` | `200`: resolves full hash, unique prefix (>=8 hex), `doc:<hash>`, or name -> metadata + `content_base64` (`404` unknown, `400` invalid/ambiguous). |
| `GET /documents/{ref}/raw` | `200`: raw bytes (`application/octet-stream`) with ASCII-sanitized `Content-Disposition: attachment; filename="..."` and `X-Content-Type-Options: nosniff`. |

### Inter-office federation (`/coops` & `/offices`)

Secret-bearing endpoints validate by hand with fixed redacted `400` messages
that never echo tokens, URLs, or unknown keys, and never make outbound requests:

| route | behavior |
|---|---|
| `GET /coops` | `200`: `{coops: [...]}` active cooperation tokens (`id`, `participant`, `kinds`, `created_at`, `created_ts`), never hashes or secrets. |
| `POST /coops` | `201`: `{participant, kinds?}` (default `["Message"]`). Marks `interoffice-participants`, queues `StartAgent` (`port_type="api"`) if unenrolled (`409` if already enrolled as non-api), mints via `lib.coop_tokens.grant`, and returns `{id, participant, kinds, token}` ONCE. |
| `DELETE /coops/{token_id}` | `200`: revokes via `lib.coop_tokens.revoke` -> `{id, revoked: true}` (`400` invalid 16-hex id, `404` unknown/already revoked). |
| `GET /offices` | `200`: `{offices: [...]}` metadata only (`name`, `url`, `participant`, `added_by`, `added_ts`, `has_ca_cert`); never returns tokens or host `ca_cert` paths. |
| `POST /offices` | `201`: `{name, url, participant, token, allow_http?}` (write-only `coop.<16 hex>.<43 chars>` cooperation token validated locally before any write; rejects arbitrary `ca_cert` paths and non-loopback plaintext `http://` unless `allow_http=true` or `H_MESH_ALLOW_PLAINTEXT=1`; zero remote probing). Writes `offices.tokens` first then `offices`, marks `relay` interoffice and queues `StartAgent` for `relay` if absent, and returns redacted metadata only. |
| `DELETE /offices/{name}` | `200`: deletes from both `offices` and `offices.tokens` -> `{removed}` (`400` invalid name, `404` unknown). |

### Task board writes (`/agents/{agent}/board`)

Extending read-only `GET /agents/{agent}/board` and `GET /board` for enrolled
colleague agents (`tmux`, `headless`, `openshell`; `404` unknown, `400` non-colleague):

| route | behavior |
|---|---|
| `POST /agents/{agent}/board` | `202`: `{title, description, priority?, related?, id?, authority?}` (checks duplicate `id` across board states -> `409`; allocates 32-hex `id` if omitted) and dispatches an `AddTicket` envelope via `core.channels.send` -> `{id, agent, title, stream_id, correlation_id, status: "queued"}`. |
| `PATCH /agents/{agent}/board/{ticket_id}` | `200`: explicit `{action}` mutations matching `office` CLI semantics with atomic Redis updates: `retitle` (`title`), `note` (`text`), `hold` (optional `reason`), `cancel` (optional `reason`), `reopen` (optional `todo: bool`) -> `{agent, state, ticket}` (`404` missing, `409` invalid state transition, malformed stored target, or busy `doing` slot). |
| `DELETE /agents/{agent}/board/{ticket_id}` | `200`: removes ticket from `agent`'s board -> `{agent, id, state, deleted: true}` (`404` missing, `400` invalid id/non-colleague). |

Intentional REST differences from the `office` CLI on `PATCH /agents/{agent}/board/{ticket_id}`:

- **REST `hold` does not require a `reason`** (`reason` is optional, whereas `office hold` requires a reason).
- **REST `cancel` is allowed from `hold`** (as well as `todo` and `doing`), so operators can cancel a parked ticket in one step without unholding it first.
