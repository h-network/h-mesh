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
| `400` | bad input: malformed `Idempotency-Key`, malformed SSE cursor, bad `stream_id`, a run route on a non-live agent |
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
| `GET /health` | operator | `{"status": "ok"}` |
| `GET /whoami` | operator, coop | office, bound participant, allowed kinds |
| `GET /capabilities` | operator, coop | what this token can do; `limits` carry the real byte caps |
| `GET /agents` | operator | `{agents, agent_details[]}`; `agent_details[].presence` is `{state, since, last_activity}` |
| `GET /agents/{agent}` | operator | queue depths, `presence`, `paused`, `delivery_unverified`, `ingress_stalled`; `404` unknown |
| `POST /agents/{agent}/envelopes` | operator, coop (`Message` only) | `202 {stream_id, correlation_id}` |
| `GET /agents/{agent}/messages?after=&limit=` | operator, coop (own mailbox) | `{agent, messages[], next_cursor}` |
| `GET /messages?after=&limit=` | operator | the office feed `{messages[], next_cursor}` |
| `GET /deliveries/{stream_id}` | operator | `{stream_id, state, locations[], confirmation}` (section 5) |
| `GET /alerts?after=&limit=` | operator | watchdog alerts |
| `GET /agents/{agent}/activity?after=&limit=` | operator | stored activity events |
| SSE: see section 3 | | |

### `POST /agents/{agent}/envelopes`

Body: `{"text": "..."}` (a `Message`) or `{"kind": "...", "payload": {...}}`,
optionally `"as": "<api participant>"`. Limit: 1 MiB of JSON (`422` above it);
an `Attachment` is validated against its schema instead (10 MiB decoded).

**`Idempotency-Key`** (optional request header). Use it so a retry after a lost
`202` cannot send twice.

- Value: 1-128 printable ASCII characters, no space or control character, sent
  once. Anything else is `400` and nothing is sent.
- The key is checked **after** every validation, auth, `as`, signature, attachment
  and size check. A request that fails those never reserves the key, so fixing
  the request and retrying with the same key works.
- Scope: this office, this caller (a coop participant, or the operator acting as
  its `as` identity) and the key. Two callers never see each other's keys. The
  reservation lives 24 hours.
- Same key, same request (same destination, sender, kind and payload; JSON key
  order and `text` shorthand do not matter), already completed: the **original**
  `202` body again, and nothing is sent.
- Same key, different destination, sender, kind or payload: `409`.
- Same key, same request, original still running: it waits up to 0.5 s for the
  original to finish, then returns that `202`, or `409` if it has not.
- If the send is refused before anything is queued (`422`), the key is released.
- If the send fails in a way that leaves the outcome unknown (for example Redis
  dropped mid-write), the key stays reserved and a retry gets `409` until it
  expires: that keeps the guarantee at most once. If you retry under a new key
  you accept that the message may then be sent twice.

**Retry-after-lost-202 rule:** generate the key once per user action, store it
with the pending action, resend with the same key until you get any `202` or a
`4xx`. Never generate a new key for a retry of the same action.

## 3. SSE streams

Six routes stream Server-Sent Events: `/events/stream`, `/messages/stream`,
`/alerts/stream`, `/agents/{agent}/messages/stream`,
`/agents/{agent}/activity/stream` and `/agents/{agent}/runs/stream`. Auth is the
same as the matching `GET` route (coop: only its own `…/messages/stream`; the
rest are operator). A frame is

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
| | `alert` | a watchdog alert |
| | `presence` | `{event, agent, state, previous_state, since, last_activity, ts}` (section 6) |
| `/messages/stream` | `message` | as above |
| `/alerts/stream` | `alert` | a watchdog alert |
| `/agents/{agent}/messages/stream` | `message` | the api participant's mailbox envelope |
| `/agents/{agent}/activity/stream` | `activity` | a privacy-reduced activity event. **Only here**, never on `/events/stream` |
| `/agents/{agent}/runs/stream` | `run` | run events; `?stream_id=` narrows to one message |

`presence` is carried only by `/events/stream`. `activity` is carried only by
`/agents/{agent}/activity/stream`.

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
| not `<digits>-<digits>` (each 1-20 digits) | `400` |
| older than the oldest retained entry | `410 Gone` |
| equal to the oldest retained entry, or newer | `200`, entries after it |
| anything, on an empty stream | `200` (an empty stream cannot be told from one that never had entries) |

**`410` recovery:** the client missed events that no longer exist. Do **not**
replay or resubmit anything automatically. Resync from the `GET` routes
(`GET /agents`, `GET /agents/{agent}`, `GET /messages`, `GET /agents/{agent}/messages`)
and take their `next_cursor` as the new resume point. For a message you sent, ask
`GET /deliveries/{stream_id}` what became of it before deciding to send again.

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
transitions are immediate. `"stuck"` and `"blocked"` are **alert kinds**
(`event: alert`), never presence states, and `delivery_unverified` is a separate
field. `paused` is a separate boolean, not a state.

A presence frame is `{"event": "presence", "agent": "alice", "state": "working",
"previous_state": "idle", "since": "...Z", "last_activity": "...Z" or "", "ts": "...Z"}`.
`previous_state` is `null` for the first observation of an agent. Frames are
emitted **only on a state change**: a steady `working` with a moving
`last_activity` emits none, so clients keep the last `state` per agent and read
`GET /agents` after a reconnect or a `410` for the current snapshot.
