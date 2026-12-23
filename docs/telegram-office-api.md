# h-mesh REST/SSE contract for a chat front end (telegram-office)

The wire contract a chat front end such as `h_ui.surfaces.telegram_office` can
rely on when it drives an office through the REST/SSE door (`API_PORT`, default
`8080`). It is the short, strict companion to `docs/building-clients.md` (the
full guide) and to `/openapi.json`. Everything here is checked against
`h-app/modules/api/server.py`, `idempotency.py` and `h-app/core/receipts.py`;
where the code does not guarantee something, this page says so.

Every request carries `Authorization: Bearer <token>`. **Operator** is the
office-wide `API_TOKEN`; **coop** is a cooperation token (`coop.<id>.<secret>`).
A coop token reaches only `POST /agents/{agent}/envelopes` (kind `Message`, as
its own participant), `GET /agents/{participant}/messages` and `…/messages/stream`
for its own participant, `GET /whoami` and `GET /capabilities`; every other route
is `403` for it, and another participant's mailbox is `404`.

## 1. Status codes

| code | meaning here |
|---|---|
| `200` | read succeeded, or an SSE stream opened |
| `202` | accepted into the outbound queue. **Not** delivered, not answered |
| `400` | bad input: malformed `Idempotency-Key`, malformed SSE cursor (1-20 ASCII digits per component, each <= 2^64-1; the maximal pair `18446744073709551615-18446744073709551615` is refused too), bad `stream_id`, a run route on a non-live agent |
| `401` | missing or wrong token. Only `/whoami` and `/capabilities` add a `reason` |
| `403` | authenticated but not permitted (coop token on an operator route, a forbidden destination or kind) |
| `404` | unknown agent or resource (also a coop token asking for someone else's mailbox) |
| `409` | `Idempotency-Key` reused for a different request, or its first request is still in progress |
| `410` | SSE cursor older than the oldest retained entry: events were lost (section 4) |
| `413` | audit record too large |
| `422` | envelope rejected: oversized (>1 MiB JSON), bad `as`, attachment schema (>10 MiB decoded), non-object payload, framework validation (`detail` may then be a list) |

Errors are `{"detail": "..."}` (a string, or a list for framework `422`).
`limit` query parameters are `1-1000` (default `100`) unless a route says otherwise.

## 2. Endpoints

| endpoint | auth | answer |
|---|---|---|
| `GET /health` | operator, paired device | `{"status": "ok"}` |
| `GET /whoami` | operator, coop, paired device | office, bound participant, allowed kinds |
| `GET /capabilities` | operator, coop, paired device | what this token can do; `limits` carry the real byte caps; for the operator also `accounts` (section 9) and `memory: {available}` |
| `GET /agents/{agent}/memory/search`, `GET /memory/search` | operator, paired device (read only) | `{agent or scope, available, hits[], untrusted_block}`; `available: false` (never an error) when the memory indexer is down |
| `POST /memory` | operator | write one record into the shared office memory: `201 {scope, source_id, indexed, record_id?, reason?}`; `400` for a bad body (control-only text, a `source_id` that breaks the key-segment rule: no leading hyphen, not all digits, not `pod`/`tenant`/`agent`/`all`), `422` for a body that is not a JSON object, `503` when the indexer is down, busy, times out or says to retry |
| `DELETE /agents/{agent}/memory`, `DELETE /memory` | operator | forget an agent's (or the office's) long-term memory, `{..., deleted}`; direct Redis fallback only when the indexer's socket is absent or refuses connections, `503` for any ambiguous failure (timeout, busy, shutting down) |
| `GET /agents` | operator, paired device | `{agents, lead, agent_details[], events_cursor}`; `lead` is the office lead's name or `null`, `agent_details[].lead` is `true` for that agent only; `agent_details[].presence` is `{state, since, last_activity}`; `agent_details[].switching` is the in-flight port swap or `null` (section 11); `agent_details[].cluster` is an `openshell` agent's cluster (`default` or a registered name), else `null` |
| `GET /agents/{agent}` | operator, paired device | queue depths, `presence`, `paused`, `lead` (boolean), `switching` (section 11), `cluster` (`openshell` agents, else `null`), `delivery_unverified`, `ingress_stalled`, `events_cursor`; `404` unknown |
| `POST /agents/{agent}/envelopes` | operator, coop (`Message` only), paired device (`Message`, `AddTicket`, `Attachment` to an agent; `PauseAgent` / `ResumeAgent` to `host`) | `202 {stream_id, correlation_id}` |
| `GET /agents/{agent}/messages?after=&limit=` | operator, coop (own mailbox), paired device | `{agent, messages[], next_cursor}` |
| `GET /messages?after=&limit=` | operator, paired device | the office feed `{messages[], next_cursor}` |
| `GET /deliveries/{stream_id}` | operator, paired device | `{stream_id, state, locations[], confirmation, reason}` (section 5; `reason` only for a failed `SwitchPort`) |
| `POST /agents/{agent}/port` | operator only (`agents_switch_port`) | live tmux <-> headless swap: `202 {agent, from_port_type, port_type, stream_id}` (section 11) |
| `GET /clusters`, `POST /clusters`, `DELETE /clusters/{name}` | operator only (`clusters`) | OpenShell clusters: `{clusters[]}`, `201` summary, `{deleted}` (section 11) |
| `GET /alerts?after=&limit=` | operator, paired device | `{alerts[], next_cursor, events_cursor}`; every newly emitted alert carries `alert_id` (an older stored one has none) |
| `GET /agents/{agent}/activity?after=&limit=` | operator, paired device | stored activity events |
| SSE: see section 3 | | |

### `POST /agents/{agent}/envelopes`

Body: `{"text": "..."}` (a `Message`) or `{"kind": "...", "payload": {...}}`,
optionally `"as": "<api participant>"`. Limit: 1 MiB of JSON (`422` above it;
the exact `json.dumps` size calculation is in `docs/building-clients.md` section 5,
separate from the canonical encoding used for the idempotency fingerprint);
an `Attachment` is validated against its schema instead (10 MiB decoded).

**`Idempotency-Key`** (optional request header). Use it so a retry after a lost
`202` cannot send twice.

- **Syntax is checked first.** The value must be 1-128 printable ASCII
  characters, no space or control character, sent once. Anything else is `400`
  at the very start of the request, before auth-dependent work, and nothing is
  sent or reserved. The bearer-token check (FastAPI `authorize`) still runs
  before the handler, so a missing or bad token together with a malformed
  `Idempotency-Key` gets `401`, not `400`.
- **The reservation happens last.** The key is reserved in Redis only after every
  auth, `as`, signature, attachment and size check passed, immediately before the
  send. A request those checks refuse never reserves the key, so fixing it and
  retrying with the same key works. On a published door an operator request that
  names `as` still needs a valid `kid`/`sig`; that check runs on every request, a
  replay included, so a replay without a valid signature is `401`, not a replay.
- Scope: this office, this caller and the key. The caller is a coop participant,
  or the operator acting as its source identity (`as`, else `api`). Changing `as`
  selects a different caller, so the same key then yields a fresh `202`, not
  `409`. Two callers never see each other's keys. The reservation lives 24
  hours; after that the same key is a new request.
- Same key, same request (same destination, kind and payload), already
  completed: the **original** `202` body again, and nothing is sent. The request
  is compared as parsed JSON, re-encoded canonically by the server, so key order,
  whitespace and the `text` shorthand do not matter, but values do (`1` and `1.0`
  differ).
- Same key, different destination, kind or payload: `409`.
- Same key, same request, original still running: it waits up to 0.5 s for the
  original to finish, then returns that `202`, or `409` if it has not.
- If the send is refused before anything is queued (`422`), the key is released.
- If the send fails in a way that leaves the outcome unknown (for example Redis
  dropped mid-write), the key stays reserved and a retry gets `409` until it
  expires: that keeps the guarantee at most once. Do not answer that `409` by
  resending under a fresh key: that is the duplicate the key exists to prevent.
  Check what the office shows (`GET /messages`, the destination's state) and let
  the user decide.

**Retry-after-lost-202 rule:** generate the key once per user action, store it
with the pending action, resend with the same key until you get any `202` or a
`4xx`. Never generate a new key for a retry of the same action. Replay protection
lasts 24 hours from the first accepted request; stop retrying well before that.

## 3. SSE streams

Six routes stream Server-Sent Events: `/events/stream`, `/messages/stream`,
`/alerts/stream`, `/agents/{agent}/messages/stream`,
`/agents/{agent}/activity/stream` and `/agents/{agent}/runs/stream`. Auth is the
same as the matching `GET` route (coop: only its own `…/messages/stream`; the
rest are operator or paired device, `docs/pairing.md` section 6). A frame is

```
id: 1723150000000-0
event: <name>
data: {"cursor": "1723150000000-0", ...}

```

`: keepalive` comment lines arrive every 3 s while idle. An unreadable entry is
skipped and the cursor still advances. A stream the server must end sends
`event: error` with `{"error": "..."}` (for example `token revoked`) and closes.

| stream | `event:` | `data` |
|---|---|---|
| `/events/stream` | `message` | the `/messages` record: `{cursor, ts, stream_id, correlation_id, in_reply_to, source, destination, context, text}` |
| | `run` | a live run event of a headless or openshell agent (`run.started`, `assistant.delta`, `tool.*`, one terminal `run.completed` / `run.failed` / `run.cancelled`) |
| | `alert` | a watchdog alert; a newly emitted one carries a stable 32-hex `alert_id` |
| | `presence` | `{event, agent, state, previous_state, since, last_activity, ts}`; the two frames of a port swap also carry `switching` (sections 6 and 11) |
| `/messages/stream` | `message` | as above |
| `/alerts/stream` | `alert` | a watchdog alert; a newly emitted one carries a stable 32-hex `alert_id` |
| `/agents/{agent}/messages/stream` | `message` | the api participant's mailbox envelope |
| `/agents/{agent}/activity/stream` | `activity` | `{v, agent, ts, kind, tool?, cursor}`: `kind` is `input`, `output` or `tool`, and `tool` (the tool name, no arguments) is present only for `kind: "tool"`. **Only here**, never on `/events/stream` |
| `/agents/{agent}/runs/stream` | `run` | run events; `?stream_id=` narrows to one message |

`presence` is carried only by `/events/stream`. `activity` is carried only by
`/agents/{agent}/activity/stream`.

### Alert record shapes

Every alert is one JSON object the watchdog writes once (`_alert` in `h-app/modules/watchdog/service.py`), in
the alerts stream (`maxlen` about 1000) and, best effort, in the office event stream. Where it is read:

| route | the object is | `cursor` is |
|---|---|---|
| `GET /alerts` (`alerts[]`), `/alerts/stream` (`data:`) | the stored record plus `cursor` | the id in the alerts stream |
| `/events/stream` (`event: alert`) | the same record plus `"event": "alert"` and `cursor` | the id in the events stream (not the alerts one) |

The `alert_id` is identical across the routes: dedup on it. Common fields: `v` (`1`), `ts` (UTC ISO-8601 with
milliseconds, `...Z`; one scan stamps several alerts with the same `ts`), `kind` (`blocked`, `stalled`,
`credential` or `sandbox`), `writer` (`"watchdog"`), `alert_id` (32 lowercase hex; absent on an entry stored before it was
added) and `cursor`. There is **no** `severity` and no `text` / `message` field, and `delivery_unverified` is an agent
status field, not an alert kind.

| `kind` | fields beyond the common ones |
|---|---|
| `blocked` | `agent` (str), `since` (UTC ISO: the original pending-delivery marker's timestamp, written when the delivery was **attempted**, before the text is submitted to the pane, so it marks the attempt and not a confirmed delivery; `ts` is the watchdog scan that emitted the alert, which can be later than the verification), `stream_id` (str, `""` when unknown), `unconsumed_s` (int, 0 or more) |
| `stalled` | `agent` (str), `ticket` (str, the ticket title), `doing_age_s` (int), `no_activity_s` (int or `null`), `no_output_s` (int or `null`), `unchecked` (list of str, `[]` or `["activity"]`). Present only when they apply: `window_missing` (`true`), `blocked` (`{since, stream_id, unconsumed_s}`), `last_activity_kind` (`input`, `tool` or `output`), `last_activity_tool` (str, only when the kind is `tool`) |
| `credential` | **no** `agent`; `account` (str), `cli` (str), `status` (`absent`, `unknown`, `expired`, `expiring` or `present`), `expires_ts` (UTC ISO or `null`) |
| `sandbox` | `cluster` (str), optional `agent` (str, present only on per-sandbox alerts; omitted on cluster-level alerts), `status` (`unreachable`, `unready` or `ready`), optional `reason` (closed static category: `"gateway_unavailable"` or `"invalid_config"` when `status` is `unreachable`; `"missing"` or `"not_ready"` when `status` is `unready`; omitted on `ready` recovery) |

```json
{"v":1,"ts":"2026-12-23T00:10:00.000Z","kind":"blocked","agent":"bob","since":"2026-12-23T00:08:30.000Z","stream_id":"9f2c...","unconsumed_s":90,"writer":"watchdog","alert_id":"0123456789abcdef0123456789abcdef","cursor":"1797984600000-0"}
{"v":1,"ts":"2026-12-23T00:10:00.000Z","kind":"stalled","agent":"alice","ticket":"Fix the build","doing_age_s":2400,"no_activity_s":900,"no_output_s":1200,"unchecked":[],"last_activity_kind":"tool","last_activity_tool":"Bash","writer":"watchdog","alert_id":"fedcba9876543210fedcba9876543210","cursor":"1797984600001-0"}
{"v":1,"ts":"2026-12-23T00:10:00.000Z","kind":"credential","account":"work","cli":"claude","status":"expiring","expires_ts":"2026-12-24T00:00:00.000Z","writer":"watchdog","alert_id":"00112233445566778899aabbccddeeff","event":"alert","cursor":"1797984600002-0"}
{"v":1,"ts":"2026-12-23T00:10:30.000Z","kind":"sandbox","cluster":"dc-a","status":"unreachable","reason":"gateway_unavailable","writer":"watchdog","alert_id":"11223344556677889900aabbccddeeff","cursor":"1797984630000-0"}
{"v":1,"ts":"2026-12-23T00:11:00.000Z","kind":"sandbox","cluster":"dc-a","agent":"worker","status":"unready","reason":"not_ready","writer":"watchdog","alert_id":"22334455667788990011aabbccddeeff","cursor":"1797984660000-0"}
{"v":1,"ts":"2026-12-23T00:11:30.000Z","kind":"sandbox","cluster":"dc-a","agent":"worker","status":"ready","writer":"watchdog","alert_id":"33445566778899001122aabbccddeeff","cursor":"1797984690000-0"}
```

The third line is the shape on `/events/stream`; the others are as `GET /alerts` returns them (`stream_id` shortened
here). **Nothing says an alert is cleared.** `blocked` and `stalled` have no resolved event (stream entries are
immutable and trimmed): read the live state on `GET /agents` / `GET /agents/{agent}` (`delivery_unverified`, `presence`).
A `credential` alert for a monitored Claude account is followed by another with `status: "present"` once its
refresh-token expiry is known and beyond the warning threshold (only after an earlier alert for it). Codex and
agy accounts cannot be checked: their recovery shows as `absent` then `unknown`, never `present`. An account that is
no longer configured is dropped silently, with no alert.
Similarly, a `sandbox` alert (`unreachable` for a cluster, or `unready` for a bound `openshell` agent's sandbox while
its cluster is reachable) is deduplicated in `<pod>:<tenant>:sandbox.alerted` and followed by a single `status: "ready"`
recovery alert once the cluster or sandbox becomes healthy again (only after an earlier alert for it; while a cluster is
`unreachable`, per-agent `unready` alerts are suppressed). Removed clusters and retired agents are pruned silently.

### Ordering and duplicates

- Ids are Redis stream ids: strictly increasing within one stream, so frames of
  one stream arrive in id order. There is **no ordering across streams**.
- Resume is "everything after this cursor" (`?after=<cursor>` is exclusive). If
  you reconnect with the last `id:` you processed you lose nothing and repeat
  nothing, while the entry is still retained. Treat `cursor` as the dedup key.
- `/events/stream` is best effort and capped at about 1000 entries; the mailbox
  keeps roughly the newest 1000 messages. Use the `GET` routes for history.
- A `message`'s `stream_id` identifies the send and is the handle for
  `GET /deliveries/{stream_id}`.

## 4. Resuming, and `410 Gone`

The cursor is `?after=<cursor>` or the `Last-Event-ID` header; **`?after=` wins**
when both are present. It is checked **before** the response starts, so a bad
cursor is a normal HTTP error and never an error frame inside a `200` stream:

| cursor | answer |
|---|---|
| absent, or `0-0` | `200`, from the start of what is retained |
| empty (`?after=` or `Last-Event-ID:` given but blank; it never falls back to the other one) | `400` |
| not `<digits>-<digits>`: ASCII digits only, each part 0 to 2^64-1 (so `18446744073709551616-0` and non-ASCII digits are refused), nor the largest id `18446744073709551615-18446744073709551615` after which nothing can exist | `400` |
| older than the oldest retained entry | `410 Gone` |
| equal to the oldest retained entry, or newer | `200`, entries after it |
| any *valid* cursor, on an empty stream (an invalid one is still `400`) | `200` (an empty stream cannot be told from one that never had entries) |

**Snapshot, then stream: the `events_cursor` watermark.** `GET /agents`,
`GET /agents/{agent}` and `GET /alerts` each return `events_cursor`: the newest
`/events/stream` id, read **before** the snapshot itself. Open
`/events/stream?after=<events_cursor>` right after the snapshot and nothing that
happened during or after it is missed. `?after=` replays only entries strictly
*after* that tail: it does not bring back run events retained before it, so a
run that was active at the snapshot is recovered from its own
`/agents/{agent}/runs/stream`. `events_cursor: null` means the `events` stream
was empty **or** its newest id could not be read (or is the unusable maximal
id): in both cases open `/events/stream` **without** `?after=`, never with a
blank or stale one. If the recovery takes several `GET`s or pages, keep the
**first** `events_cursor` you received (`null` stays `null`); a later one, say
from `/alerts` after `/agents`, can skip a presence change between the two reads. The
replay may repeat state the snapshot already shows, so dedup (section 3):
`message` by `(stream_id, destination)`, `run` by `(agent, stream_id, sequence)`,
`alert` by `alert_id`, anything on one stream by `cursor`. An alert stored
before the upgrade has no `alert_id`, and no field of it is a safe key (one
watchdog scan stamps several alerts with the same `ts`): dedup it by
`(stream, cursor)` within each stream, and tolerate a duplicate across streams. The cursor is only
valid for `/events/stream`; ids are per stream. Answered `410` on that cursor,
take a fresh snapshot and start again.

**`410` recovery.** The client missed events that no longer exist. Do **not**
replay or resubmit anything automatically, and do not feed a cursor from one
stream to another (ids are per stream). Rebuild state from the snapshot that
matches the stream, then reconnect **on the same stream**:

| stream | snapshot | reconnect |
|---|---|---|
| `/messages/stream` | `GET /messages` (page until empty; what is left is all that exists) | `/messages/stream?after=<its next_cursor>` |
| `/agents/{agent}/messages/stream` | `GET /agents/{agent}/messages`, same | `…/messages/stream?after=<its next_cursor>` |
| `/alerts/stream` | `GET /alerts`, same | `/alerts/stream?after=<its next_cursor>` |
| `/agents/{agent}/activity/stream` | `GET /agents/{agent}/activity`, same | `…/activity/stream?after=<its next_cursor>` |
| `/events/stream` | no paged `GET` covers it: re-read `GET /agents` (presence, `paused`) or `GET /agents/{agent}`, `GET /messages`, `GET /alerts`; each of `GET /agents`, `GET /agents/{agent}` and `GET /alerts` returns `events_cursor` | connect with `?after=<the FIRST events_cursor you received>` (keep the first one across several `GET`s or pages; `null` stays `null`). `?after=` replays only entries strictly *after* that tail, so a run active at the snapshot is recovered from its own `/agents/{agent}/runs/stream`. When it is `null` omit **both** `after` **and** `Last-Event-ID` (the server falls back to `Last-Event-ID` when `after` is absent), and never send either blank. It replays what the stream still retains (up to about 1000 events). Do not treat a replayed frame as covered just because it is older than your snapshot: `GET /agents` and `GET /messages` hold no run history, so keep every replayed `run` frame you do not already hold. Dedup `message` frames by `(stream_id, destination)` (a broadcast is one copy per recipient, so `stream_id` alone drops recipients), `run` frames by `(agent, stream_id, sequence)`, and anything replayed twice on the same connection by its `cursor`. Apply `presence` frames in order (the last per agent wins), then fetch `GET /agents` or `GET /agents/{agent}` **again after the replay** so a stale pre-snapshot transition cannot overwrite newer presence |
| `/agents/{agent}/runs/stream` | `GET /agents/{agent}` for presence; `GET /deliveries/{stream_id}` for each message you sent | connect without a cursor (optionally `?stream_id=`). Do not dedup by `(run_id, sequence)`: distinct pre-start cancellations can each carry `("unknown", 1)` under different `stream_id`s. Dedup by `(agent, stream_id, sequence)`, or by the `cursor` when replaying the same stream. Then re-read `GET /agents/{agent}` for presence |

For any message you sent, ask `GET /deliveries/{stream_id}` what became of it
before deciding to send again; a `202` you saw is not lost by a `410`.

## 5. `GET /deliveries/{stream_id}`

Read-only and idempotent: it scans the custody lists and mailboxes with no write,
so asking twice gives the same answer until the message moves, and asking never
changes where it is. `stream_id` is 32 lowercase hex (else `400`).

| `state` | meaning |
|---|---|
| `queued` | in the sender's outbound queue, the destination's ingress, or claimed by a port before any effect |
| `delivering` | a port began the effect and has not recorded the outcome |
| `delivered` | pasted into the agent's terminal, or stored in the api participant's mailbox |
| `failed` | dead-lettered (`dead`) or its destination retired (`undeliverable`) |
| `unresolved` | the opener failed after the effect may have begun; outcome unknown |
| `partial` | a broadcast whose copies are at different stages |
| `unknown` | nothing holds it: never sent, or its custody records are gone |

`locations` lists `{agent, stage}` for every place the frame is. `delivered`
means delivered, **not read or answered**; `confirmation` is `null`, `pending` or
`unverified` and reflects only what the watchdog still retains.

`reason` is `null` for every delivery except a `SwitchPort` (section 11) whose
`state` is `failed`: then it is `drain_timeout`, `invalid_state` or `host_error`.

## 6. Presence

`presence` is `{state, since, last_activity}` on `GET /agents` and
`GET /agents/{agent}`, and one `event: presence` frame per **change** on
`/events/stream`.

| `state` | who sets it and when |
|---|---|
| `working` | **tmux** agents: the watchdog's `PresenceSampler` saw agent activity within the last 30 s (`PRESENCE_WORKING_SECONDS`). **headless / openshell**: the port sets it the moment a run starts |
| `idle` | **tmux**: the last activity is older than 30 s, or a tailable CLI (`claude`, `codex`, `agy`) has not spoken yet. **headless / openshell**: the port sets it the moment a run ends, including a failed run |
| `unknown` | **tmux** agents whose CLI exposes no readable activity (for example `grok`, or a bare shell) |

The sampler runs about every 2 s (`ACTIVITY_POLL_SECONDS`), so a tmux transition
can lag by that much plus the 30 s window going idle; headless and openshell
transitions are immediate. `"stalled"` and `"blocked"` are **alert kinds**
(`event: alert`), never presence states, and `delivery_unverified` is a separate
field. `paused` is a separate boolean, not a state.

A presence frame is `{"event": "presence", "agent": "alice", "state": "working",
"previous_state": "idle", "since": "...Z", "last_activity": "...Z" or "", "ts": "...Z"}`;
like every SSE `data` object it also carries `"cursor"`, the same value as the
frame's `id:`.
`previous_state` is `null` for the first observation of an agent. Frames are
emitted **only on a state change**: a steady `working` with a moving
`last_activity` emits none, so clients keep the last `state` per agent and read
`GET /agents` after a reconnect or a `410` for the current snapshot.

The one exception is a live port swap (section 11): it writes two extra
presence frames with the same shape plus a `switching` key, one when the swap
starts (`switching: {from, to, since, stream_id}`) and one when it ends
(`switching: null`). They are **not** state changes: `state` and `previous_state`
are both the agent's current state. A client that ignores `switching` is
unaffected; one that shows it clears the indicator on the `null` frame, and
re-reads `GET /agents` (`switching`) after a reconnect.

`GET /agents` (`agent_details[].context`) and `GET /agents/{agent}` (`context`)
also include optional interactive `tmux` context telemetry
(`{session_id, context_tokens, estimated, observed_at, step_index?}`) from
read-only `h-agent session info` polling, or `null` when unavailable or for
non-`tmux` agents.

## 7. Wake-up versus the authoritative mailbox

Two things look alike and differ.

| | `/events/stream` `event: message` (and `GET /messages`, `/messages/stream`) | `GET /agents/<participant>/messages` and `…/messages/stream` |
|---|---|---|
| source | the switch's office feed, written as a message is forwarded (`core/service.py::_record_feed`) | the api participant's own mailbox, written by `modules/api/port.py` on delivery |
| `text` | **capped at 16,384 characters** | full text |
| `in_reply_to` | the raw value the sender wrote, **unverified** | validated by `modules/api/port.py`: kept only if the claimed source was really sent that message, else stripped |
| use it for | waking up and showing "something arrived" | reading the message and trusting its reply correlation |

So treat an `event: message` as a wake-up and read the mailbox for the content.
A broadcast appears in the feed as one record per recipient with the same
`stream_id` (dedup by `(stream_id, destination)`).

A tmux agent's message carries `in_reply_to` only when it replies with the
correlation the delivered message offered. For an api-type sender the delivered
text is followed by a `[reply to <source>: … send -a <source> --reply-to <stream_id> "..."]`
hint line, and `--reply-to` is the only way the CLI sets `in_reply_to`. A message
without it simply has none; never infer a reply from timing.

## 8. Which participant a chat front end is

Two supported paths; both stay.

1. **Built-in `api` participant (default for a v1 proof of concept).** Send with
   the operator `API_TOKEN` and omit `as`: the message comes from `api`, with no
   `kid` or `sig`. Replies land in the shared `api` mailbox, so filter it by
   `source` and `in_reply_to`.
2. **A dedicated enrolled participant (recommended for what ships).** Enrol one
   participant for the front end, send with `"as": "<participant>"` and read
   `GET /agents/<participant>/messages`. On a published door an operator's `as` requires
   `kid` and `sig` (the signed envelope), so the front end holds a key, not just
   the token, and its mailbox is its own. A cooperation token is the separate,
   narrower route: it is bound to its participant, needs no `kid` or `sig`, and
   allows only `Message` sends and that participant's own mailbox.

Office identity is `<pod>/<tenant>`: `office` in `GET /whoami`, and `office` and
`instance_id` in `GET /capabilities`. A client should not invent its own.

## 9. Grants, and what `/events/stream` needs

`GET /capabilities` lists what the token may do. For an operator token
`office_grants` is `overview`, `agents_read`, `agents_admin`, `providers`,
`board_read`, `board_write`, `documents`, `usage`, `alerts`, `messages_feed`,
`events_stream`, `deliveries`, `broadcast`, `offices`, `coops`, `terminal_watch`, `memory`,
`agents_switch_port` (`POST /agents/{agent}/port`, section 11), `clusters` (`/clusters`, section 11),
and `target_grants_by_port_type` adds per target: `headless` and `openshell`
`submit`, `cancel`, `contexts`, `attachments`; `tmux` `submit`, `attachments`,
`activity_stream`, `terminal_watch`. A coop token has no office grants and only
`submit` (when it may send `Message`). A paired device (`docs/pairing.md`) has the operator's
per-target actions and the office grants `overview`, `agents_read`, `board_read`, `board_write`, `documents`,
`usage`, `alerts`, `messages_feed`, `events_stream`, `deliveries`, `terminal_watch` (no `agents_admin`,
`providers`, `broadcast`, `offices`, `coops`, `memory`, `agents_switch_port` or `clusters`, and no `accounts` / `memory` key).

`events_stream` names `GET /events/stream`; `deliveries` names
`GET /deliveries/{stream_id}`. Both are for the operator and paired devices, **never a cooperation token**. `/events/stream`
is one mixed feed of every agent's messages, runs, alerts and presence with no
per-event filtering, so it is **not** safe to hand to a future token holding
only some grants until the server filters events per grant.

**Accounts.** For the operator token `GET /capabilities` also returns
`accounts`: each CLI h-agent runs (`claude`, `codex`, `grok`, `agy`) mapped to the
account names present on the host, sorted with `default` first (`agy` is always
`["default"]`). The listing is read-only and names only: never a path, token or
login state, and a CLI whose listing fails answers `["default"]`. A cooperation
token's response has **no** `accounts` key, so it learns nothing of the host. The
same names, for one agent's own CLI, are `agent_details[].capabilities.tuning.accounts`
on `GET /agents`.

**Memory.** `memory: {available}` (operator only, absent for a cooperation token, which
never causes the probe) says whether the office's memory indexer answered a ping just
now. The `memory` grant covers the five long-term memory routes above; every one of them
is `403` for a cooperation token. A search answers `available: false` rather than an
error when the indexer is down or cannot reach Redis (or its reply is over 4 MiB), and a deletion falls back to Redis
directly only when nothing listens on the socket; anything ambiguous is a `503` so a fallback
never races an in-flight daemon delete.

## 10. Writes, idempotency and fan-out

| route | grant | `Idempotency-Key` | notes |
|---|---|---|---|
| `POST /agents` (hire) | `agents_admin` | no | `202 {agent, port_type, cli, stream_id}`; `409` if the name is already enrolled; `400` bad field |
| `DELETE /agents/{agent}` (retire) | `agents_admin` | no | `202 {agent, stream_id}` |
| `POST /agents/host/envelopes` | `agents_admin` | **yes** | kind `PauseAgent` or `ResumeAgent`, `payload: {"agent": "<target>"}`; `409 swap_in_progress` while the target is switching port |
| `POST /agents/{agent}/port` | `agents_switch_port` | **yes** | live tmux <-> headless swap, section 11; operator only: `403` for a paired device and a cooperation token |
| `POST /agents/all/envelopes` | `broadcast` | **yes** | broadcast, below |
| `POST /agents/{agent}/board` | `board_write` | no | body may carry a client-chosen 32-hex `id`; `409` only once a ticket with that `id` is already on the board (see below) |

Hire, retire, pause and resume only **queue** a request for the host: confirm it
took effect by reading `GET /agents` or `GET /agents/{agent}` (roster, `paused`,
`presence`) and trace the request itself with `GET /deliveries/{stream_id}`. Board
writes have no `Idempotency-Key` and no lookup by key; a retry of an envelope
`POST` with the same key within 24 h returns the original `202`.

**Board creation is not safe to retry automatically.** The `409` for a repeated
`id` fires only for a ticket that is already materialized and visible on the
board. The create is first queued as an `AddTicket`, and the board appends it
unconditionally, so a retry sent while the first is still queued is accepted
and can add the ticket twice. A client must **not** retry board creation by
itself after an uncertain outcome (timeout, lost `202`): read
`GET /agents/{agent}/board` and look for the `id` first.

**Broadcast fan-out.** `all` reaches every enrolled registry member except the
sender (`core/service.py`), the `host` port included: `host` has no handler for a
plain `Message`, so that copy is **dead-lettered** (`core/channels.py`). The server does not narrow it to a roster the client supplies. Copies
can end differently: `GET /deliveries/{stream_id}` reports `partial`, and
`GET /agents/{agent}/dead` shows the copies that dead-lettered.

## 11. Targets, tickets and conversations

- **OpenShell clusters** (operator only, grant `clusters`; `403` for a paired device and a
  cooperation token) are named remote gateways an `openshell` agent can run on instead of the
  env-backed default. `GET /clusters` lists the default (`source: "env"`, only when
  `OPENSHELL_GATEWAY_ENDPOINT` is set) and every registered cluster (`source: "registry"`) as
  `{name, source, endpoint, tls_mode, has_bearer_token, image, has_policy, description, agent_count}`;
  `tls_mode` is `mtls`, `tls` or `plaintext-loopback`. A stored row that no longer validates is listed as
  `{name, source, valid: false, error}` and can be cleared with `DELETE`; an env-backed `default`
  that breaks the same rules (a non-loopback endpoint without `OPENSHELL_GATEWAY_TLS_CA`, half an
  mTLS pair, a bad TLS file or a group-readable key) is listed `valid: false` with the reason and is
  fixed in the environment. The default is held to the same fail-closed TLS policy as a registered
  cluster: no plaintext connection to a non-loopback gateway, ever. Nothing secret is ever shown, and
  nothing secret is ever stored: a cluster holds the host **paths** of its TLS files and the **name** of
  the environment variable that carries its bearer token. `POST /clusters`
  `{name, endpoint, tls_ca?, tls_cert?, tls_key?, bearer_token_env?, image?, policy_json?, description?}`
  (no other field) answers `201` with the summary:

  | rule | |
  |---|---|
  | `name` | a lowercase name (letters, digits, hyphens; not all digits), never `default`; at most 32 clusters |
  | `endpoint` | bare `host:port` (`172.16.1.29:17670`, `[::1]:17670`); a `http://` / `https://` scheme, userinfo, path, query or whitespace is `400` (the gRPC SDK cannot resolve a URL) |
  | TLS | fail closed: any endpoint but literal `127.0.0.1` / `localhost` / `::1` needs `tls_ca`; `tls_cert` and `tls_key` come together (mTLS) |
  | TLS files | absolute paths to regular files with no symlink on the way; `tls_key` must not be readable by group or others (`chmod 600`); checked again every time a connection is built |
  | `bearer_token_env` | the NAME of a host variable matching `OPENSHELL_CLUSTER_TOKEN_[A-Z0-9_]+`, read when connecting; a token value is `400` and is never echoed; `has_bearer_token` only says whether the variable is set |
  | `image` / `policy_json` | optional; the cluster's sandbox image and policy (a JSON object string, same keys as `OPENSHELL_SANDBOX_POLICY_JSON`), else the `OPENSHELL_SANDBOX_*` defaults |
  | `description` | printable ASCII, at most 200 characters |

  `409` for a name already registered or the 32-cluster limit. `DELETE /clusters/{name}` answers
  `200 {"deleted": name}`, `404` unknown, `409` while any enrolled agent is bound to it (the check and the
  delete are one atomic step), `400` for `default`. Bind an agent with `cluster` on `POST /agents`
  (only with `port_type: "openshell"`; `400` for any other port type, for `default` and for an unknown or
  unusable cluster; omitted means the env-backed default). `GET /agents` (`agent_details[].cluster`) and
  `GET /agents/{agent}` (`cluster`) show it: the cluster name, `default` for the env-backed gateway, `null`
  for any other port type. An agent is only ever served by its own cluster: if that cluster is gone,
  corrupt or unreachable its messages are dead-lettered (`gateway_unavailable`), never sent to another one.

- **Switch port** (`POST /agents/{agent}/port`, operator only, grant
  `agents_switch_port`) moves a `tmux` or `headless` colleague to the other port
  **live**, without a retire and re-hire: the agent keeps its incarnation, board,
  workspace, private vector memory and lead (`lead` stays `true`; the roster
  never drops it). Body `{"port_type": "headless"|"tmux", "model"?, "effort"?}`,
  no other field. `model` / `effort` (`low`, `medium`, `high`) apply to `headless`
  only; **omitting them clears the agent's model/effort** (the provider default),
  it does not keep the old ones; with `tmux` they are `400`. `Idempotency-Key`
  is honoured as on envelopes (24 h).

  | status | meaning |
  |---|---|
  | `202 {agent, from_port_type, port_type, stream_id}` | queued for the host; `stream_id` is the `SwitchPort` delivery |
  | `400` | unknown field, `port_type` not `headless` or `tmux`, bad `model` / `effort`, `model` / `effort` with `tmux`, bad `Idempotency-Key` |
  | `403` | a paired device or a cooperation token (also for a `SwitchPort` envelope posted to `host`) |
  | `404` | unknown agent, or a system participant |
  | `409` | already on that `port_type`; not a `tmux` / `headless` colleague (`openshell`, `api`); `swap_in_progress` (a swap is already running); a `headless` agent with a custom `cwd` going to `tmux` (a tmux window always uses the default workspace); a CLI that cannot run headless; or the same `Idempotency-Key` with a different body |

  While a swap runs, `GET /agents` (`agent_details[].switching`) and
  `GET /agents/{agent}` (`switching`) carry `{"from", "to", "since", "stream_id"}`
  (`since` UTC ISO-8601), else `null` (also `null` for a stored marker the server
  cannot read). `DELETE /agents/{agent}` and `PauseAgent` / `ResumeAgent` /
  `StopAgent` / `SwitchPort` for that agent answer `409` with `detail` and
  `reason` `swap_in_progress` until it ends; messages to the agent are still
  accepted and queue. `/events/stream` shows the start and the end as two
  `event: presence` frames (section 6).

  The outcome is `GET /deliveries/{stream_id}`: `delivered`, or `failed` with
  `reason` `drain_timeout` (the agent's active turn did not finish within
  `SWITCH_PORT_DRAIN_TIMEOUT_S`, default 60 s, at most 150 s: the turn is **never** killed, the
  agent is left exactly as it was and un-paused), `invalid_state` (the host
  re-checked and the agent was no longer a valid swap target) or `host_error`
  (an unexpected failure; read `GET /agents/{agent}` for the port it ended on).
  Poll it until it leaves `queued` / `delivering`; the swap is done when
  `switching` is `null` again.

  ⚠ **`tmux -> headless` drops what is only in the live pane**: keystrokes typed
  but not sent and a pending permission prompt are lost when the window is
  closed. The conversation itself is not lost: the pane's transcript is indexed
  into the agent's private memory and its newest exchanges (up to 20 turns) are
  seeded into the headless `office` context. `headless -> tmux` indexes the hot
  turns of every context into private memory and queues one handoff message
  (open ticket, recent notes, how to recall) for the new session, which starts
  fresh. Lifecycle requests for the host are handled one at a time, so a swap
  that is waiting on a running turn delays the host's other lifecycle requests
  (hire, retire, pause, resume) by up to the drain timeout.

- **Hire** takes `cli` one of `claude`, `codex`, `agy`, `grok` and `port_type`
  one of `headless` (default), `tmux`, `openshell`; `model` and `effort`
  (`low`, `medium`, `high`) apply to headless and openshell only, `cwd` to
  headless only. What one target supports comes from `GET /agents`,
  `agent_details[].capabilities`; `GET /capabilities` describes the caller's
  token and limits, not a target. `capabilities.tuning.accounts` there is the
  h-agent account names on the host for the agent's own CLI (`default` first;
  `[]` when the agent has no known CLI).
- **Ticket `priority`** is free text (one non-empty line), trimmed; the server
  enforces no value list. When omitted, the ticket created through
  `POST /agents/{agent}/board` has `priority` `null`, not `normal`.
- **`/new` is a context rotation**: send a `Message` whose `payload.context` is a
  fresh name. It is offered only when the target's capabilities say
  `supports_new_session` and `contexts` is granted, which is headless and
  openshell. A `tmux` agent has one terminal session and will not rotate.
- **Runs** (headless and openshell): a run **event** is
  identified by `(agent, stream_id, sequence)` (not `(run_id, sequence)`); `sequence`
  changes with every event of a run; the terminal event
  (`run.completed`, `run.failed` or `run.cancelled`) carries a status and, when
  the port has them, `duration_ms` and `usage` (both optional), but **never the
  final text**: read the reply from the mailbox. Cancel with
  `POST /agents/{agent}/runs/{id}/cancel`, where `{id}` is the message's
  `stream_id` or the `run_id`.
- **Alerts** emitted from now on carry one stable 32-hex `alert_id`, the same on
  `GET /alerts`, `/alerts/stream` and `/events/stream`. An alert stored before
  the upgrade passes through unchanged, without one.
