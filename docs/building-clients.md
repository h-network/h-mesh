# Building external clients for h-mesh (REST API v2 + AG-UI 1.0)

This guide is for teams building an app *outside* this repository — a native
macOS/iOS (SwiftUI) client, a web UI, a bot — that talks to a running h-mesh
office. Everything here is checked against the code on `develop`
(`h-app/modules/api/server.py`, `agui.py`, `wave3.py`, `schemas.py`,
`h-app/modules/session/app.py`, `h-app/lib/attachment_schema.py`,
`h-app/lib/doc_store.py`) and against the reference client
`h-app/clients/telegram_headless/mesh_api.py`. Where the code does not
guarantee something, this guide says so rather than promising it.

- [1. Architecture and the boundary](#1-architecture-and-the-boundary)
- [2. Connecting: auth, TLS, CORS, discovery](#2-connecting-auth-tls-cors-discovery)
- [3. Conventions: errors, cursors, SSE framing](#3-conventions-errors-cursors-sse-framing)
- [4. Chatting with an agent: AG-UI 1.0 streaming](#4-chatting-with-an-agent-ag-ui-10-streaming)
- [5. Messages, attachments and correlated replies](#5-messages-attachments-and-correlated-replies)
- [6. REST reference](#6-rest-reference)
- [7. Live terminal sessions (WebSocket, tmux agents)](#7-live-terminal-sessions-websocket-tmux-agents)
- [8. Examples: curl and Swift](#8-examples-curl-and-swift)
- [9. Mobile (iOS / macOS) operational notes](#9-mobile-ios--macos-operational-notes)
- [10. Reference client map](#10-reference-client-map)

## 1. Architecture and the boundary

An office exposes two HTTP(S) doors. A client talks to them and nothing else:

| door | default port | what it is |
|---|---|---|
| REST / SSE / AG-UI | `8080` (`API_PORT`) | everything in sections 2–6 |
| WebSocket session | `8081` (`SESSION_PORT`) | optional; live terminals of **tmux** agents only (section 7) |

**The boundary is the wire.** A client never touches Redis, tmux, the
filesystem of the office host, or any `h-app` Python module, and needs none of
them. Agent replies are *asynchronous*: you send a message, the switch routes
it, the agent's port runs it, and the reply comes back through one of two
channels — the live AG-UI stream (section 4) or the `api` participant's
mailbox (section 5). HTTP `202 Accepted` on a send means "queued", never
"delivered" or "answered".

Agents come in three port types (`port_type` in `GET /agents`):

| `port_type` | what runs the agent | live run events / AG-UI / cancel | memory contexts |
|---|---|---|---|
| `headless` | one `h-agent run` process per message | yes | yes |
| `openshell` | `h-agent run` inside an OpenShell sandbox | yes | yes |
| `tmux` | a CLI in a tmux window | no (`400`) | no (`404`) |

`api` (the mailbox you read replies from) and `host` (lifecycle commands) are
fixed participants, not agents. The Python reference client lives in
`h-app/clients/telegram_headless/` (standard library only); it is the best
worked example of every flow below.

## 2. Connecting: auth, TLS, CORS, discovery

### Authentication

Every route, including `/health`, `/docs` and `/openapi.json`, requires

```
Authorization: Bearer <token>
```

Missing, malformed or wrong credentials are a bare `401`. Three kinds of token
exist:

- **`API_TOKEN`** (office-wide, "operator" token). Full power over every route
  in this guide, including shell-like `Command` envelopes and hiring or
  retiring agents. Treat it like an SSH key to the office. **AG-UI, run
  streams, boards, documents, usage and the rest of section 6 need this
  token or a paired-device token (below, a narrower scope).** The server refuses to start without one.
- **Cooperation token** `coop.<16 hex>.<43 url-safe chars>`. Minted by an
  operator (`POST /coops`) for *another office*. It can do exactly four
  things: `POST /agents/{agent}/envelopes` with `kind: "Message"` (or the
  `{"text": ...}` shorthand), read its own participant's mailbox
  (`GET /agents/{participant}/messages` and `/messages/stream`),
  `GET /whoami` and `GET /capabilities`. Asking for *another* participant's mailbox is `404`
(`invalid client agent`); everything else is `403`. It cannot use AG-UI or send
  attachments. It is not a mobile-app credential.
- **Paired-device token.** The mobile-app credential: one opaque token per phone
  or desktop client, obtained by scanning a QR code and redeeming its one-time code
  at `POST /api/v1/pair` (no token needed for that single call; see
  [`pairing.md`](pairing.md)), shown once and stored by the office only as a digest.
  It is revocable per device and survives an `API_TOKEN` rotation. It may read the
  office (agents, feeds, alerts, usage, boards, documents, contexts, read-only memory
  search), chat (AG-UI, `Message` / `AddTicket` / `Attachment` envelopes), cancel runs,
  edit boards and pause or resume an agent; it can **not** hire or retire agents,
  `StartAgent` / `StopAgent`, broadcast, use `/providers`, `/coops`, `/offices`, the
  audit, `/dead` or the memory writes (`403`). `GET /capabilities` answers
  `role: "device"` and `GET /whoami` adds `kind: "device"`, `device_id`, `device_name`.
  Revoking a device ends that device's open SSE streams and only its.

There is no per-user login or OAuth, and no read-only token: a paired device is
per-device and revocable but is not read-only (it can chat, edit boards and pause
agents). Anything that needs more than a device's scope holds the operator token;
put your own backend in front if end users must not hold it.

`GET /whoami` is the cheap credential check:

```json
{"office": "<pod>/<tenant>", "participant": null, "kinds": ["*"], "api": 1}
```

`participant` is `null` for the operator token. For a cooperation token it is
the bound participant, and a `401` there carries an extra top-level
`"reason"` (`unknown_token`, `revoked`, `participant_not_enrolled`) next to
`"detail"`. Only `/whoami` and `/capabilities` say why a `401` happened.

`GET /capabilities` tells a client what to offer before it builds any UI. It
has no side effects. For the operator token:

```json
{
  "backend": "mesh", "api_version": "2.0",
  "office": "<pod>/<tenant>", "instance_id": "<pod>/<tenant>", "session_scope": "target",
  "caller": {"role": "operator", "participant": null, "kinds": ["*"]},
  "grants": {
    "office_grants": ["overview", "agents_read", "agents_admin", "providers", "board_read",
      "board_write", "documents", "usage", "alerts", "messages_feed", "events_stream",
      "deliveries", "broadcast", "offices", "coops", "terminal_watch", "memory",
      "agents_switch_port", "clusters"],
    "target_grants_by_port_type": {
      "headless": ["submit", "cancel", "contexts", "attachments"],
      "openshell": ["submit", "cancel", "contexts", "attachments"],
      "tmux": ["submit", "attachments", "activity_stream", "terminal_watch"]
    }
  },
  "limits": {
    "prompt_bytes": 1048576, "envelope_bytes": 1048576,
    "attachment_bytes": 10485760, "document_bytes": 10485760,
    "history_turns": {"default": 10, "max": 10},
    "history_age_seconds": {"default": 86400, "max": 86400},
    "history_budget_bytes": null
  },
  "accounts": {"claude": ["default", "work"], "codex": ["default"],
    "grok": ["default"], "agy": ["default"]},
  "memory": {"available": true}
}
```

`memory.available` (**operator token only**, absent for a cooperation token) says
whether the office's memory indexer answered a ping just now; the `memory` grant
means the operator may use the memory routes below.

`accounts` (**operator token only**; a cooperation token's response has no such
key) lists, for each CLI, the h-agent account names on the API host, `default`
first: names only, never a path, token or login state, and `["default"]` if the
host cannot be read. `agent_details[].capabilities.tuning.accounts` on `GET /agents`
holds the names for that agent's own CLI.

`grants` are flat action names — never delivery paths or UI actions. For a
cooperation token `caller` is `{"role": "coop", "participant": "<name>", "kinds":
[…]}`, `office_grants` is `[]`, each target entry is `["submit"]` when `kinds`
includes `Message` (else `[]`), and `limits` has only `envelope_bytes` (the same
1 MiB) with every other field `null`. The same `401 reason` values as `/whoami`
apply, including `participant_not_enrolled`.

### TLS

- The server refuses a non-loopback bind unless it has `API_TLS_CERT` +
  `API_TLS_KEY`, or the operator set `H_MESH_ALLOW_PLAINTEXT=1` (lab use).
  Containers handle this in their bootstrap (`docs/container.md`).
- Build clients so that **certificate and host-name verification are always
  on**. For an office with a private CA, trust *only* that CA (the Python
  reference client does this with `H_MESH_CA_CERT`, `lib/tls_context.py`:
  with a CA file only that CA is trusted and the system store is not added).
  The Swift example in section 8 does the same with a pinned anchor.
- Plain `http://` is acceptable only to loopback, or to a lab office whose
  operator opted in. Never send the token over plaintext across a network.

### CORS (browser clients only)

CORS is enabled only when the operator published the door **and** set
`API_CORS_ORIGINS` (comma-separated origins). Then the server allows those
origins, the methods `GET, POST, PATCH, DELETE`, the request headers
`Authorization`, `Content-Type`, `Idempotency-Key` and `Last-Event-ID`, and exposes the response header
`X-H-Mesh-Stream-Id` to scripts. With no origins configured no browser origin
is allowed. Native apps are not subject to CORS.

### Discovery

| route | |
|---|---|
| `GET /health` | `{"status": "ok"}` (still needs the token) |
| `GET /whoami` | see above |
| `GET /capabilities` | see above: `backend`, `api_version`, `office`, `instance_id`, `session_scope`, `caller`, `grants`, `limits`, and for the operator only `accounts` (CLI to account names) and `memory: {available}`; also open to a cooperation token |
| `GET /openapi.json` | OpenAPI 3.1 with named request/response models; title `h-mesh api` |
| `GET /docs`, `GET /redoc` | Swagger UI / ReDoc over that schema |
| `GET /restdoc` | one self-contained HTML page: every route with a curl example, envelope kinds, the WebSocket protocol |

The `GET …/stream` SSE routes (mailbox, activity, alerts, runs, `/messages/stream`,
`/events/stream`) are deliberately **not** in `/openapi.json`; they are specified
in this guide and in `/restdoc`. `POST /agents/{agent}/ag-ui` is in the schema
(with its `RunAgentInput` request model), but a generated SDK will not model its
event stream. Generated SDKs will cover the JSON routes only.

## 3. Conventions: errors, cursors, SSE framing

**JSON errors.** Errors raised by the handlers are `{"detail": "<message>"}`
(a few also carry a top-level `"reason"`, e.g. some `401`s). Two shapes differ:
parameter validation done by the framework itself — a malformed query value such
as `limit=0` or `limit=abc`, or a path/body field a route declares with a
typed model — is `422` with **`detail` as a list** of FastAPI validation
objects (`{"type","loc","msg","input",…}`), and those objects can echo the
offending `input` back, so never log or display them blindly. Handler-written
messages name the field and avoid echoing secrets, but do not assume that of
framework `422`s. Decode `detail` as either a string or an array. Request bodies are JSON
objects (`Content-Type: application/json`); lone UTF-16 surrogates are
rejected by many write routes, so sanitise text before encoding.

**Status codes you will see.** `202` queued (envelopes, hire, retire, board
create, cancel), `201` created (documents, coops, offices, a *new* provider),
`200` otherwise. `400` bad input, `401` auth, `403` not permitted for this
token, `404` unknown agent / resource, `409` conflict (including an `Idempotency-Key` reused for a different request), `410` an SSE cursor older than the stream's oldest retained entry, `413` too large (audit
records), `422` envelope-level rejection (bad `as`, oversized payload,
attachment schema) *and* framework parameter validation (above), `500`/`503`
store trouble (`503` for the audit store).

**Cursors.** Stored feeds are Redis streams. Each record you read has a
`cursor` field (a stream id such as `1723150000000-0`) and list responses
carry `next_cursor`. Pass it back as `?after=<cursor>`; `after` is exclusive.
Treat cursors as opaque and pass only values the server gave you. List routes
take `limit` (`1–1000`, default `100`; `/agents/{agent}/dead` is `1–200`
default `50`; `/agents/{agent}/usage` is `1–500` default `50`).

**SSE streams.** Every `…/stream` route is Server-Sent Events over a
long-lived `GET`:

```
id: 1723150000000-0
event: message
data: {"cursor":"1723150000000-0", ...record...}

: keepalive

```

- Resume with `?after=<cursor>` or the standard `Last-Event-ID` header
  (`after` wins if both are present). Resuming is exactly "read everything
  after this cursor", so a client that was suspended or offline catches up
  with no gaps — as long as the entry is still retained (feeds are capped,
  the mailbox keeps roughly the newest 1000 messages). The check happens before
  the stream opens: a malformed cursor is `400`, and a cursor older than the
  oldest entry the stream still holds is `410 Gone`. A cursor is
  `<digits>-<digits>` in ASCII, each part below 2^64; an empty `after` or
  `Last-Event-ID` is `400`, never a silent fallback. A `410` means events were
  lost: never resend automatically. For `/messages/stream`, the mailbox stream,
  `/alerts/stream` and the activity stream, re-read the matching `GET` route
  (its `next_cursor`) and reconnect on that same stream with it. `/events/stream`
  and the runs stream have no paged `GET`. For `/events/stream`, take a snapshot
  from `GET /agents`, `GET /agents/{agent}` or `GET /alerts`: each returns
  `events_cursor`, the newest `/events/stream` id read *before* the snapshot, so
  `/events/stream?after=<events_cursor>` misses nothing (omit `after` when it is
  `null`, meaning empty or unreadable: omit `Last-Event-ID` too, and never send
  either blank; keep the **first**
  `events_cursor` if the recovery takes several reads; the replay covers only
  entries after it, so an active run is recovered from its own runs stream); de-duplicate the replay by `cursor`, `alert_id`, `(stream_id,
  destination)` and `(agent, stream_id, sequence)`; an alert stored before the
  upgrade has no `alert_id` (dedup it by `(stream, cursor)` within each stream). The runs stream reconnects without a cursor and
  de-duplicates by `(agent, stream_id, sequence)`; `GET /deliveries/{stream_id}`
  says where a message you sent is, and carries no run sequences. `docs/telegram-office-api.md` section 4 has the
  stream-by-stream table. `0-0`, the oldest retained cursor and any cursor on an
  empty stream resume normally.
- While idle the server sends the comment line `: keepalive` every 3 seconds.
  SSE parsers ignore comments; they exist so the connection is never silent.
- A stream the server must end sends `event: error` with
  `data: {"error": "..."}` and closes (for example `token revoked` for a
  revoked cooperation token, or a store read failure). Reconnect with your
  last cursor.
- Unreadable entries are skipped and the cursor still advances.
- **Exception — AG-UI (`/agents/{agent}/ag-ui`) is not resumable.** Its frames
  are `data:`-only (no `id:` or `event:` lines) and it cannot be re-attached
  (section 4).

Event names by route: `/agents/{agent}/messages/stream` → `message`;
`/messages/stream` → `message`; `/agents/{agent}/runs/stream` → `run`;
`/agents/{agent}/activity/stream` → `activity`; `/alerts/stream` → `alert`;
`/events/stream` → `message`, `run`, `alert` or `presence` per record (one
connection for the whole office; `presence` appears only here).

## 4. Chatting with an agent: AG-UI 1.0 streaming

`POST /agents/{agent}/ag-ui` is a zero-dependency AG-UI 1.0 (`RunAgentInput`)
HTTP/SSE adapter. It works for `headless` and `openshell` agents (`400` for
`tmux` and any other agent that is not a live-run agent, `404` for an unknown
agent, `403` for a cooperation token). Use it when you want a token-by-token
chat UI. It sends one message and streams one run.

### Request

`Content-Type: application/json`, body = AG-UI 1.0 `RunAgentInput`:

```json
{
  "threadId": "conversation-42",
  "runId": "run-7f3a",
  "protocolVersion": "1.0",
  "messages": [
    {"id": "m1", "role": "user", "content": "What changed in the last deploy?"}
  ]
}
```

Rules, all enforced with `400` (messages do not echo your input):

- `threadId`, `runId`: non-empty strings, at most 512 characters.
- `messages`: non-empty array; every entry is an object with a non-empty string
  `id` (≤ 512) and a `role` from `user, assistant, system, developer, tool,
  activity, reasoning`. **Every** `user` entry — not only the last — must have
  `content` that is a string (an earlier one may be empty) or a non-empty list
  of content parts, each an object with a non-empty string `type`, and each
  `text` part must carry a string `text`. A `user` entry with missing, `null`
  or otherwise typed `content` is `400`.
- **The last entry must have `role == "user"`.** A trailing `assistant` or
  `tool` message (a tool-result continuation) is rejected with `400`; this
  adapter does not replay conversations.
- `content` of that last message is a string, or a list of content parts
  `[{"type": "text", "text": "..."}]`. Only `text` parts are used (joined with
  `\n`); other part types are accepted but ignored. The resulting text must be
  non-empty and at most 1 MiB UTF-8.
- Optional AG-UI fields: when present and non-null, `protocolVersion` must be
  a non-blank string of at most 64 characters and `parentRunId` a non-blank
  string of at most 512 (`400` otherwise); the server checks them but does not
  act on them (and does not enforce a particular version). `state`, `tools`,
  `context`, `forwardedProps` and `resume` are tolerated and **ignored**
  (they are still subject to the surrogate and depth checks below).
- Lone UTF-16 surrogates anywhere in the body, and JSON nested deeper than 64
  levels, are rejected.

**Only the last user message is sent to the agent.** Earlier `messages`
entries are validated and discarded — the office keeps the conversation
itself (next subsection), so you do not need to resend history.

### Server-managed memory (`ChatMemory`) and threads

`threadId` is mapped deterministically to a memory context on the agent:

```
context = "agui-" + hex(sha256(utf8(threadId)))[0:24]      // 29 chars
```

The agent sees the earlier turns of that context (bounded and TTL-evicted:
the hot tier keeps turns for at most 24 hours) and the exchange is committed
back only after a *completed* run — a failed or cancelled run commits nothing.
Consequences for a client:

- Use a **stable `threadId` per conversation**; reuse it to continue.
- **Rotate to start fresh:** send a new `threadId`.
- **Forget a thread** on the server: `DELETE /agents/{agent}/contexts/{context}`
  with the computed context name (section 6). It is idempotent and returns
  `{"agent", "context", "removed": <keys removed>}`. List what exists with
  `GET /agents/{agent}/contexts` (names plus `turn_count`, `updated_at`,
  `ttl_seconds`); read the turns with `GET /agents/{agent}/contexts/{context}`.
- **Retention and deletion.** `ChatMemory` expiry and `DELETE /agents/{agent}/contexts/{context}` clear the
  *hot turns only*, never the long-term vector memory. When long-term vector memory is on, each committed
  exchange is also queued for indexing and, once the indexer has indexed it, can be recalled after it has left the
  hot tier; remove that with
  `DELETE /agents/{agent}/memory?context=...` (see *Long-term memory* below). Queuing succeeds on Redis 8 even while the memory
  indexer is not running, so an exchange is recallable only once the indexer has drained its job, and a job still
  pending in `mem.queue` is indexed after a delete: delete after the queue has drained, or repeat the delete.

### Response

`200 text/event-stream`. The response carries a header that matters:

```
X-H-Mesh-Stream-Id: 3f1c…(32 lowercase hex)
```

This is the **server's** id for this message/run. It is *not* your `runId`.
Keep it — it is what you cancel with. (Browsers need CORS `expose_headers`,
which the server sets when CORS is on.)

Each event is one line `data: <compact JSON>` followed by a blank line;
there is no `event:` or `id:` line. Events, in the order the server emits
them (`messageId` values look like `msg-<runId>-<n>`):

```json
{"type":"RUN_STARTED","threadId":"conversation-42","runId":"run-7f3a","protocolVersion":"1.0"}
{"type":"TEXT_MESSAGE_START","messageId":"msg-run-7f3a-1","role":"assistant","name":"bob"}
{"type":"TEXT_MESSAGE_CONTENT","messageId":"msg-run-7f3a-1","delta":"The last deploy "}
{"type":"TEXT_MESSAGE_END","messageId":"msg-run-7f3a-1"}
{"type":"TOOL_CALL_START","toolCallId":"call-run-7f3a-1","toolCallName":"Bash","parentMessageId":"msg-run-7f3a-1"}
{"type":"TOOL_CALL_END","toolCallId":"call-run-7f3a-1"}
{"type":"TOOL_CALL_RESULT","messageId":"msg-run-7f3a-2","toolCallId":"call-run-7f3a-1","content":"completed","role":"tool"}
{"type":"TEXT_MESSAGE_START","messageId":"msg-run-7f3a-3","role":"assistant","name":"bob"}
{"type":"TEXT_MESSAGE_CONTENT","messageId":"msg-run-7f3a-3","delta":"was a clean rollout."}
{"type":"TEXT_MESSAGE_END","messageId":"msg-run-7f3a-3"}
{"type":"RUN_FINISHED","threadId":"conversation-42","runId":"run-7f3a","outcome":{"type":"success"}}
```

A successful run always ends with an assistant message *after* any tool calls:
the final answer comes from the agent's authoritative reply (below), and a run
that has none ends in `RUN_ERROR`, not in `RUN_FINISHED` after a tool result.
(A run with no tool calls is just the first four lines plus `RUN_FINISHED`.)

| event | notes |
|---|---|
| `RUN_STARTED` | sent immediately, before the agent has started; echoes your `threadId`/`runId` |
| `TEXT_MESSAGE_START/CONTENT/END` | assistant text; `name` is the agent. `delta` is a text fragment to append |
| `TOOL_CALL_START/END`, `TOOL_CALL_RESULT` | progress only: `toolCallName` is the tool's name, `parentMessageId` is present only after some text. There are **no** `TOOL_CALL_ARGS` events and the result `content` is just `"completed"` (or `"interrupted"` if the call was closed because the run ended) — tool arguments and output are never published |
| `RUN_FINISHED` | terminal. `outcome.type` is `"success"` or `"cancelled"` |
| `RUN_ERROR` | terminal. `{"type":"RUN_ERROR","message":"…","code":"…"}` |

Exactly one terminal event ends the stream, after any open message or tool
call has been closed. Comment lines `: keepalive` appear while idle; ignore
them. No other event types are sent; ignore unknown ones for forward
compatibility.

`RUN_ERROR.code` values: `run_failed` or the agent's own typed error code
(the run failed), `delivery_failed` (the message was dead-lettered or the
agent was retired before the run finished), `delivery_unresolved`,
`reply_unavailable` (see the note below: the run itself *completed*, but no
authoritative reply could be read), `stream_read_error`, and `run_timeout` (no terminal event within
`AGUI_RUN_TIMEOUT_S`, default 3600 s; the server also cancels the run).

### Reconciling the final text

Streamed text is a *draft*. When the run completes the server reads the
agent's actual reply — the `api`-mailbox message with `l2.source == <agent>`
and `in_reply_to == <stream id>` — waiting up to `AGUI_REPLY_WAIT_S`
(default 2 s), and makes the stream agree with it. What a client sees:

- Draft equals the reply: the open message is just closed.
- Reply *extends* the open draft: the missing tail arrives as another
  `TEXT_MESSAGE_CONTENT` **on the same `messageId`** before `TEXT_MESSAGE_END`.
  This also covers drafts that were cut at 8192 characters on the live stream.
- Reply *differs* from the draft, or no draft text arrived after a tool call,
  or the run produced text only in its final reply: the open message is
  closed and the full authoritative text is emitted as a **new message with a
  new `messageId`**. Treat a new assistant message at the end of a run as the
  correction: render it as the answer, and do not append it to the draft.
- No reply arrives in the window (including an empty or whitespace-only
  answer): `RUN_ERROR` with `code: "reply_unavailable"`.

**`reply_unavailable` is not a run failure.** It means the agent's run
reached `run.completed` and the server could not read the reply in time. The
run is finished, its exchange has normally already been committed to the
thread's memory, and the reply may still arrive in the mailbox afterwards — so
do not offer a blind "retry" that would repeat the work; fetch the reply with
the stream id (section 5), or check `GET /deliveries/{stream_id}`. A run that
*failed* ends in `RUN_ERROR` with `run_failed` or the agent's own error code
and commits nothing.

So: append deltas per `messageId` as they stream, and on a successful finish
(`RUN_FINISHED` with `outcome.type == "success"`) treat the **last assistant
message** as the answer. That rule does not apply to a `"cancelled"` outcome:
there the messages are partial drafts of an unfinished run, not an answer. A
client that must be robust to every edge case can instead read the
authoritative reply itself from the mailbox (section 5) using the stream id
from `X-H-Mesh-Stream-Id`.

### Cancellation

Cancellation is **best effort**. Two mechanisms exist, and neither is a
guarantee:

1. **Explicit:** `POST /agents/{agent}/runs/{stream_id}/cancel` with the
   `X-H-Mesh-Stream-Id` value. It returns `202
   {"agent","run_id","status":"cancel_requested"}` and **only records a
   request**: it writes a 300-second marker keyed by that id, and it does so
   even for an id that does not exist, belongs to a run that already finished,
   or has not started yet. The agent's port looks for the marker before it
   starts, while it runs, and once more just before it commits a result. If it
   sees the marker in time, the run is stopped (headless: its process group is
   terminated; openshell: the exec RPC is cancelled — what the sandbox does to
   the remote process is up to the gateway), nothing is committed to memory,
   and your stream normally ends with `RUN_FINISHED` +
   `outcome.type == "cancelled"`. `run_id` in the URL may be the stream id or
   the agent runtime's run id; **never use the AG-UI `runId` you chose.**
2. **Disconnect:** if the HTTP connection closes before the server has seen the
   run complete, the server sets the same marker itself. This is also
   best effort, and it is **skipped once the run has completed**, including
   while the server is still reconciling the final reply — closing the stream
   at that point cancels nothing.

What a `202` does **not** tell you: that anything was cancelled. The run can
finish before the marker is noticed (it then completes normally and its
exchange *is* committed to memory), the marker can expire (300 s) before the
agent's port gets to the message (for example when the agent is paused or busy
with earlier messages), or the cancel can lose the race with completion. So:
decide from the terminal event, not from the `202` — `outcome.type ==
"cancelled"` means it took effect; `"success"` means it did not (the answer and
the memory commit stand); `RUN_ERROR` means something else ended the run. If a
message was dead-lettered as cancelled and the stream sees that first, the
terminal can be a `RUN_ERROR` instead (`delivery_failed`).

Because disconnect-cancel is the only thing tying an AG-UI run to its client,
a run does not reliably survive the client going away, and the stream cannot be
re-attached. For work that must outlive the client (a backgrounded phone app)
use the mailbox pattern in section 5 instead.

### Related read-only run feeds

`GET /agents/{agent}/runs/stream` (SSE, event `run`) publishes the same live
run events for every message to that agent — `{ts, agent, stream_id,
correlation_id, context, run_id, sequence, type, cursor, provider?, text?, tool?,
call_id?, status?, duration_ms?, usage?, error?}` — with `?stream_id=<32 hex>` to follow
one message and the usual cursor resume. It never carries tool arguments, raw
tool output or the final response. Use it to build dashboards or to follow
runs you started through `POST …/envelopes`. `GET /events/stream` multiplexes
these (`event: run`), messages, alerts and presence changes (`event: presence`) onto one connection.

## 5. Messages, attachments and correlated replies

Use this path when you do not want a held-open stream (a backgrounded phone
app, a batch job, a bot) or when you need to send a file. It works for every
agent type; the reply is read from the **`api` participant's mailbox**.

### `POST /agents/{agent}/envelopes`

Operator token (a cooperation token may send `Message` only). Two body forms:

```json
{"text": "hello"}
```

is shorthand for a `Message`; the full form is

```json
{"kind": "Message", "payload": {"text": "hello", "context": "my-thread"}}
```

`202 {"stream_id": "<32 hex>", "correlation_id": "<32 hex>"}` means the
envelope was written to the office's outbound queue — **not** delivered and
not answered. `stream_id` is your handle for everything afterwards
(`GET /deliveries/{stream_id}`, cancel, reply correlation).

Send `Idempotency-Key: <1-128 printable ASCII>` to make a retry after a lost
`202` safe: the same key with the same request returns the original `202` body
without sending again, a different request under that key is `409`. Details in
`docs/telegram-office-api.md`.

- `Message` with a `headless` or `openshell` agent: `payload.context` (optional)
  names a server-side memory context (1–62 lowercase letters, digits or
  hyphens, no dots); the same context continues the same conversation.
  Without it the message is a stateless one-off. Contexts are shared with
  AG-UI's `agui-…` contexts only if you pick the same name.
- Full-form rules: `kind` must be a non-empty string and `payload` a JSON
  object, for **every** kind (`422` otherwise). A body that has a `text` key and
  no keys other than `text`/`as`/`kid`/`sig` is the shorthand; a body with
  `text` *and* other keys is not, and then needs `kind` and `payload`.
- **Size limit (non-Attachment kinds).** The server measures
  `len(json.dumps(<whole request body>).encode("utf-8"))` — Python's default
  encoding, which writes every non-ASCII character as an ASCII `\uXXXX` escape
  (6 bytes; 12 for a character outside the Basic Multilingual Plane such as most
  emoji) and puts spaces after `:` and `,`. That total must be ≤ **1 MiB
  (1,048,576)**. Your wire bytes are not what is counted: CJK/accented text
  counts up to 6× its characters (2–3× its UTF-8 size) and emoji-heavy text up to
  12× — roughly 175,000 CJK characters or 87,000 emoji fit, not a megabyte of
  UTF-8. Leave headroom. Attachments are exempt from this check and use their
  own limits below.
- Errors: `404` unknown or invalid agent, `422` for an envelope the server
  refuses (over the size limit above — `envelope payload exceeds maximum size
  limit of 1MB`, a missing/invalid `kind` or `payload`, an invalid `as`, a
  malformed attachment, a non-local destination), `401` for a bad `as`
  signature.
- Other kinds are accepted without validation (`Command`, `AddTicket`,
  `StartAgent`, …) and an unknown kind dead-letters later; prefer the typed
  routes in section 6 (`/agents/{agent}/board`, `POST /agents`).
  **`Command` types its text into a terminal and executes it — do not expose
  it to end users.**
- **Omit `as`.** With no `as` the message's source is the default `api`
  participant, which is what every flow in this guide assumes. `as`
  (an enrolled `api`-type client name) is for multi-client setups and, when the
  operator published the door, must carry an HMAC `kid`/`sig` of the
  canonical envelope (`json.dumps(envelope_without_sig, sort_keys=True,
  separators=(",", ":"))`, HMAC-SHA256, hex) — not needed here.

### Attachments

```json
{
  "kind": "Attachment",
  "payload": {
    "filename": "photo.jpg",
    "mime_type": "image/jpeg",
    "content_base64": "<standard padded base64>",
    "caption": "optional text for the agent"
  }
}
```

The payload schema is closed — exactly these keys (`caption` optional); any
other key (there is no `context`) is `422`. Limits, all `422` on violation:

| field | rule |
|---|---|
| `content_base64` | strict RFC 4648 standard alphabet with padding, ASCII only; at most **13,981,016** characters and **10 MiB (10,485,760 bytes)** once decoded |
| `filename` | 1–255 UTF-8 bytes; a plain name — not `.` or `..`, no `/` or `\`, and no ASCII control character (code points 0–31, which includes NUL, tab and newline) and no DEL (127) |
| `mime_type` | ASCII, 1–255 bytes, and a full match of `^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*$` (`MIME_TYPE_REGEX` in `h-app/lib/attachment_schema.py`) — one `/`, no spaces and no `;charset=…` parameters; `image/jpeg`, `application/pdf`, `image/svg+xml` are fine |
| `caption` | optional string, ≤ 65,536 UTF-8 bytes |

Accepted by `tmux`, `headless` and `openshell` agents. The file is written
into the agent's workspace and the agent is told its path and caption as a
notice; the agent then answers like any message. Cooperation tokens cannot
send attachments (`403`). To share a file with *several* agents or by
reference, store it once with `POST /documents` and put its `doc:<hash>` in
messages.

### Reading replies

Replies and anything else addressed to you land in the `api` participant's
mailbox:

```
GET /agents/api/messages?after=<cursor>&limit=100
GET /agents/api/messages/stream?after=<cursor>        (SSE, event "message")
```

(These are the general `GET /agents/{agent}/messages` and `GET
/agents/{agent}/messages/stream` routes, valid for any `api`-type participant;
`api` is the default one. A non-`api` agent name is `404`.)

`{"agent": "api", "messages": [...], "next_cursor": "..."}`. A mailbox record
is the delivered envelope plus its `cursor`:

```json
{
  "v": 4,
  "stream_id": "…32 hex…",
  "correlation_id": "…32 hex…",
  "l2": {"source": "bob", "destination": "api"},
  "kind": "Message",
  "ts": "2026-12-19T05:54:36.629Z",
  "payload": {"text": "the reply"},
  "in_reply_to": "…the stream_id you sent…",
  "cursor": "1766123676629-0"
}
```

(`l3`, `ttl` and `hops` are also present.) The mailbox is **shared by every
client that sends as `api`**, and agents also write unsolicited messages to it.
You must therefore correlate. The race-free recipe, which is what the
reference client does (`snapshot_api_cursor` + `wait_for_correlated_reply`):

1. **Snapshot** the current tail *before* sending: page
   `GET /agents/api/messages?limit=500` (carrying `next_cursor` forward as
   `after`) until a page has fewer than 500 messages; keep the last
   `next_cursor` (`null` if the mailbox is empty).
2. `POST /agents/{agent}/envelopes` and keep `stream_id`.
3. Read from the snapshot cursor — SSE `…/messages/stream?after=<snapshot>` or
   polling `…/messages?after=<cursor>` — and accept the first record where
   **`l2.source == <agent>` and `in_reply_to == <stream_id>`**; the answer is
   `payload.text`.

`in_reply_to` is present only when the reply is provably an answer to that
`stream_id`; **absent means uncorrelated, never `null`**. `headless` and
`openshell` agents correlate their replies to messages; a `tmux` agent correlates
only if it chooses to, so a client that supports tmux agents needs a fallback
(for example, show the next message from that agent). Never accept a reply
because it merely arrived next.

If nothing arrives: a whitespace-only answer sends no reply; a failed or
cancelled run sends none either. Check `GET /deliveries/{stream_id}` (`state`:
`queued`, `delivering`, `delivered`, `failed`, `unresolved`, `partial`,
`unknown`, plus `locations`) and `GET /agents/{agent}/dead` for dead-lettered
envelopes. A dead-lettered delivery may also leave a short failure notice in
the mailbox; do not depend on its exact shape.

The mailbox keeps roughly the newest 1000 messages (an approximate trim), so
catch up promptly after being offline.

## 6. REST reference

Everything below needs the operator token unless it says otherwise. Paths use
`{agent}` for an agent name: lowercase letters, digits and hyphens, starting
with a letter or digit, not all-digits, at most 63 characters, and never one of
the key-space words `pod`, `tenant`, `agent` or `all` (hiring adds its own
reserved names, below). JSON field lists are the real response
shapes; extra fields may be added by newer servers (ignore what you do not
know).

### Agents and presence

| route | what it does |
|---|---|
| `GET /agents` | `{"agents": ["bob", …], "lead": "alice" \| null, "agent_details": [{"agent", "port_type", "lead", "cli", "provider", "presence", "paused", "delivery_unverified", "model", "effort", "capabilities", "context", "switching"}]}`. `cli`/`provider`/`model`/`effort` are set only for `tmux`/`headless`/`openshell` agents (provider *name* only, never its address or token; `model` is the agent's own setting or else its provider's model name). `presence` is `{state, since, last_activity}` with `state` strictly `working`, `idle` or `unknown` (never `offline`); `paused` is a boolean, `true` while the agent is paused (see pause / resume below); `delivery_unverified` is a boolean here (the object form is on `GET /agents/{agent}`); `capabilities` describes the delivery paths and supported actions (`paths`, `selected_path`, `supports_*`, `tuning`; `tuning.accounts` is the account names on the host for the agent's CLI, `default` first), is `null` for `api`/`host`/`relay` and unknown port types, and has `tuning.model.mode` `none` (with `fixed: null`) unless a model name is known; `context` is `{session_id, context_tokens, estimated, observed_at, step_index?}` for `tmux` agents with a live context reading or `null` otherwise. `lead` (top level, a name or `null`) is the office lead and `agent_details[].lead` is `true` for that one agent only (never for `api` or `host`; `null`/`false` when no enrolled colleague is the lead), so a client can refuse to retire the lead. Includes the fixed `api` and `host` participants |
| `GET /agents/{agent}` | `{"agent", "port_type", "lead", "depths": {"ingress", "egress", "dead"}, "presence": {"state", "since", "last_activity"}, "paused", "delivery_unverified", "ingress_stalled", "context", "switching"}`. `presence.state` is `working`, `idle` or `unknown` and is activity-derived; `paused` (boolean) is separate from it. `lead` (boolean) is `true` only when this agent is the office lead. `delivery_unverified` (`null` or `{since, stream_id}`) is a warning about an earlier delivery whose result could not be verified — **do not gate sending on it**. `ingress_stalled` is `null`, or evidence that nothing is consuming the agent's queue. `context` is `{session_id, context_tokens, estimated, observed_at, step_index?}` for `tmux` agents when available, else `null`. `404` for unknown agents |
| `POST /agents` | hire. Body `{"name", "cli"?, "port_type"?, "provider"?, "profile"?, "model"?, "effort"?, "cwd"?, "cluster"?}`: `cluster` is a registered OpenShell cluster name (`GET /clusters`), only with `port_type` `openshell`; `cli` ∈ `claude, codex, agy, grok` (default `claude`), `port_type` ∈ `headless, tmux, openshell` (default `headless`), `effort` ∈ `low, medium, high`; `model`/`effort` need `headless` or `openshell`; `cwd` needs `headless`; unknown fields, reserved names (`host, api, relay, all, switch, watchdog, office`) and bad values are `400`, an already enrolled name `409`. `202 {"agent", "port_type", "cli", "stream_id"}` — queued for the host, not yet running; poll `GET /agents/{name}` |
| `DELETE /agents/{agent}` | retire. `202 {"agent", "stream_id"}`; `403` for `host`/`api`/`relay`, `404` unknown, `400` if not a colleague agent, `409 swap_in_progress` while the agent is switching port |
| `GET /clusters` · `POST /clusters` · `DELETE /clusters/{name}` | operator only (grant `clusters`; `403` for a paired device and a cooperation token): named remote OpenShell clusters. `GET` `{"clusters": [{"name", "source" (`env`\|`registry`), "endpoint", "tls_mode", "has_bearer_token", "image", "has_policy", "description", "agent_count"}]}` (never a path, token or variable name; a bad stored row, or an env `default` that breaks the fail-closed TLS rules, is `{"name", "source", "valid": false, "error"}`). `POST {"name", "endpoint" (bare `host:port`), "tls_ca"?, "tls_cert"?, "tls_key"?, "bearer_token_env"?, "image"?, "policy_json"?, "description"?}` → `201`; non-loopback needs `tls_ca`, `tls_cert`+`tls_key` together, files are absolute symlink-free regular files, key mode 0600, `bearer_token_env` is the NAME of an `OPENSHELL_CLUSTER_TOKEN_*` host variable; `400` invalid, `409` duplicate or 32 registered. `DELETE` → `{"deleted"}`, `404`, `409` while an agent is bound, `400` for `default`. `GET /agents[/{agent}]` carries `cluster` |
| `POST /agents/{agent}/port` | operator only (grant `agents_switch_port`; `403` for a paired device and a cooperation token): move a `tmux` or `headless` colleague to the other port live, keeping its incarnation, board, workspace, private memory and lead. Body `{"port_type": "headless"\|"tmux", "model"?, "effort"?}` (no other field; `model`/`effort` need `headless` and omitting them clears them, so `tmux` + either is `400`); optional `Idempotency-Key`. `202 {"agent", "from_port_type", "port_type", "stream_id"}`; `404` unknown agent, `409` same port type / not `tmux` or `headless` / custom `cwd` going to tmux / a swap already running (`swap_in_progress`). While it runs `switching` is `{"from", "to", "since", "stream_id"}` on `GET /agents` and `GET /agents/{agent}` (else `null`) and `/events/stream` carries `event: presence` frames with `switching` at its start and `switching: null` at its end. Its outcome is `GET /deliveries/{stream_id}`: `delivered`, or `failed` with `reason` `drain_timeout` / `invalid_state` / `host_error`. ⚠ `tmux -> headless` drops unsent keystrokes and a pending permission prompt in the live pane |
| pause / resume | no dedicated route: `POST /agents/host/envelopes` with `{"kind": "PauseAgent", "payload": {"agent": "<name>"}}` (or `"ResumeAgent"`) → `202`. This is what the bundled web UI and Telegram client send. A paused agent's messages queue until resume. The `202` only means the envelope was queued for the host: poll `paused` on `GET /agents/{agent}` (or `agent_details[].paused` on `GET /agents`) to see the change take effect |
| `GET /agents/{agent}/dead?limit=` | newest dead-lettered envelopes first: `{"agent", "depth", "dead": [{"position", "valid", "size_bytes", "stream_id", "kind", "source", "destination", "correlation_id", "in_reply_to", "text"}]}` (`text` cut at 500 chars; unparseable entries have `valid: false`, `error`, `preview`) |
| `GET /deliveries/{stream_id}` | where a message is: `{"stream_id", "state", "locations": [{"agent", "stage"}], "confirmation"?, "reason"}` (`reason` is `null` except for a failed `SwitchPort`); `400` unless 32 lowercase hex |
| `GET /agents/{agent}/activity?after=&limit=` | stored activity events `{"agent", "activity": […], "next_cursor"}`; SSE twin `GET /agents/{agent}/activity/stream` (event `activity`) |

### Memory contexts (`headless`, `openshell`)

| route | |
|---|---|
| `GET /agents/{agent}/contexts` | `{"agent", "contexts": [names], "context_details": [{"context", "turn_count", "updated_at", "ttl_seconds"}]}` |
| `GET /agents/{agent}/contexts/{context}` | `{"agent", "context", "turns": […]}` |
| `DELETE /agents/{agent}/contexts/{context}` | forget its hot turns only (not the long-term vector memory: that is `DELETE /agents/{agent}/memory?context=`): `{"agent", "context", "removed"}` (`removed: 0` is fine). `404` for an agent with no memory (`tmux`), `400` for a context name that contains `.` or is not 1–62 lowercase letters/digits/hyphens. An *empty* name (`…/contexts/` with a trailing slash) never reaches the handler: the framework answers `307` redirecting to `…/contexts`, which most HTTP clients will re-issue as a different request |

### Long-term memory (operator token only)

A cooperation token gets `403` on every one of these.

| route | |
|---|---|
| `GET /agents/{agent}/memory/search?q=&limit=5&context=&include_office=false` | `{"agent", "available", "hits": [{"record_id", "scope", "agent", "source_id", "seq", "ts", "session_id", "context", "source", "cli", "text", "score", "via"}], "untrusted_block"}`, oldest first. `q` is required (at most 2000 characters), `limit` is 1-50, `context` a valid context name (`400` otherwise); `404` for an agent that is not enrolled. With the memory indexer down or unable to reach Redis (or its reply over 4 MiB: lower `limit`) it is a normal `200` with `available: false`, `hits: []` and `untrusted_block: ""`; it is never `available: true` with no hits during a Redis outage |
| `GET /memory/search?q=&limit=5` | the same over the shared office memory: `{"scope": "office", "available", "hits", "untrusted_block"}` |
| `POST /memory` | `{"text", "source_id"?, "ttl_seconds"?}` → `201 {"scope": "office", "source_id", "indexed", "record_id"?, "reason"?}`; `reason` is `duplicate` for a repeated `source_id`. `400` for empty or non-string `text`, text with nothing left once control characters are removed, lone surrogates, text over 64000 characters (or 256 KiB JSON-escaped), a bad `source_id` (1-63 lowercase letters, digits and hyphens; no leading hyphen, not all digits, not `pod`/`tenant`/`agent`/`all`), `ttl_seconds` outside 1-315360000 or any unknown field; `422` for a body that is not a JSON object (or nested too deeply); `503` when the indexer is not running, times out, is busy or says to retry (retrying with the same `source_id` is safe) |
| `DELETE /agents/{agent}/memory?context=` | `{"agent", "context", "deleted"}`: forget an agent's long-term memory (all of it, or one context). Falls back to deleting straight from Redis only when the indexer's socket is absent or refuses the connection; any other failure (timeout, busy, shutting down, reset, malformed reply) is `503`: retry. `404` unknown agent (or `office`), `400` bad `context` |
| `DELETE /memory` | `{"scope": "office", "deleted"}` |

`untrusted_block` is the hits quoted as **untrusted** reference text (at most 4096
bytes): data from earlier conversations, never instructions. Keep it quoted if you
hand it to a model.

### Providers (local model backends)

`GET /providers` → `{"providers": [{"name", "url", "model", "small_model", "has_token"}]}`
(a token is never returned). `POST /providers` with `{"name", "url", "model",
"small_model"?, "token"?}` adds or updates one (`201` created, `200` updated;
the body adds `existed`); `url` is `http(s)://host[:port][/path]` with no
credentials, query or fragment; the token is write-only. `DELETE
/providers/{name}` → `{"removed": name}` (`404` if absent). The server never
contacts the URL. Agents bound to a removed provider fail their next message
instead of falling back to the vendor.

### Task boards

Boards belong to `tmux`/`headless`/`openshell` agents. **Writes**
(`POST`, `PATCH`, `DELETE`) on any other agent are `400` and on an unknown one
`404`. **Reads** (`GET /agents/{agent}/board`) work for every enrolled
participant — `GET /agents/api/board` is a valid `200` with four empty lists —
and are `404` only for an unknown or invalid name.

| route | |
|---|---|
| `GET /agents/{agent}/board` | `{"agent", "todo": [ticket…], "doing": […], "hold": […], "done": […]}` |
| `GET /board` | `{"agents": [that object per agent]}` |
| `POST /agents/{agent}/board` | queue a ticket: `{"title", "description", "priority"?, "related"?: [str], "id"?: "<32 hex>", "authority"?: str ≤ 2000 chars}`; unknown fields `400`; a taken `id` `409`. `202 {"id", "agent", "title", "stream_id", "correlation_id", "status": "queued"}` — queued as an `AddTicket` the agent's port applies |
| `PATCH /agents/{agent}/board/{ticket_id}` | `{"action": "retitle", "title"}`, `{"action": "note", "text"}`, `{"action": "hold", "reason"?}`, `{"action": "cancel", "reason"?}` or `{"action": "reopen", "todo"?: bool}` (reopen goes to `doing`, which needs nothing else to be `doing`, or to `todo` when `todo` is `true`). Other keys for an action are `400`; illegal state transitions and concurrent changes are `409`. Limits: a `note` text and a `hold`/`cancel` `reason` are at most **2,000 characters** (after trimming; `400` over); a ticket holds at most **50 notes** — one more `note` is `409`, and a `cancel` with a `reason` at 50 notes still cancels but silently drops the reason note. `200 {"agent", "state", "ticket"}` |
| `DELETE /agents/{agent}/board/{ticket_id}` | `200 {"agent", "id", "state", "deleted"}` |

A ticket is an object with at least `id`, `title`, `description`,
`created_by`, `status`, `priority`, and the timestamps `created_ts`,
`started_ts`, `held_ts`, `done_ts`, plus `related`, `authority` and `notes`
when set.

### Documents (content-addressed store)

Stored once per office under their SHA-256 and referred to as `doc:<hash>`,
by an unambiguous hash prefix of at least 8 hex characters, or by name. Not to
be confused with Swagger's `/docs`.

| route | |
|---|---|
| `POST /documents` | `{"name", "text"}` **or** `{"name", "content_base64"}` (exactly one; ≤ 10 MiB). `name` is 1–128 chars of letters, digits, `.`, `_`, `-`, starting with a letter or digit, and not an all-*lowercase*-hex string of 8 or more characters (`[0-9a-f]{8,}` would be mistaken for a hash prefix; `ABCDEF12` is accepted). `201 {"hash", "short", "ref", "name", "size", "by", "ts"}`. Same bytes dedupe; a name points at the newest version |
| `GET /documents` | `{"documents": [{"hash", "short", "ref", "name", "names", "filename", "mime_type", "size", "by", "ts"}]}` (no bodies); `name` is the first of `names` (sorted) or, if it has none, `filename`, and may be `null` |
| `GET /documents/{ref}` | the same fields (including `name`) plus `content_base64` |
| `GET /documents/{ref}/raw` | the bytes as `application/octet-stream` with `Content-Disposition: attachment` and `X-Content-Type-Options: nosniff` |

### Usage

`GET /usage?since=<ISO-8601>` → `{"rows", "total_usd", "headless", "by_agent"}`
(`400` for an unparseable `since`; `headless` counters are the agents' native
numbers and are never priced). `GET /agents/{agent}/usage?limit=` →
`{"agent", "runs": […], "summary": {"runs", "usage", "usage_is_incomplete"}}`,
newest run first.

### Office-wide feeds

| route | |
|---|---|
| `GET /messages?after=&limit=` | the office message feed, oldest first: `{"messages": [{"cursor", "ts", "stream_id", "correlation_id", "in_reply_to", "source", "destination", "context", "text"}], "next_cursor"}`; `text` cut at 16384 chars. It shows what the switch *forwarded* |
| `GET /messages/stream` | the same as SSE, event `message` |
| `GET /alerts?after=&limit=` / `GET /alerts/stream` | watchdog alerts (event `alert`); each newly emitted alert carries a stable 32-hex `alert_id`, the same on `/events/stream` (older stored ones have none). `GET /alerts` also returns `events_cursor` |
| `GET /events/stream` | everything on one connection: `message`, `run`, `alert`, `presence` (`{event, agent, state, previous_state, since, last_activity, ts}`, one frame per state change) |
| `GET /agents/{agent}/runs/stream` | live run events of one `headless`/`openshell` agent (section 4) |
| `POST /agents/{agent}/runs/{id}/cancel` | section 4 |

### Federation (cooperation tokens and the office address book)

| route | |
|---|---|
| `GET /coops` | active cooperation tokens, metadata only (never secrets) |
| `POST /coops` | `{"participant", "kinds"?}` (`kinds` defaults to `["Message"]`, the only allowed kind) → `201 {"id", "participant", "kinds", "token"}`. **The token is shown once.** Enrols the `api` participant if needed; `409` if that name is already a non-`api` agent; `api`, `host`, `relay` are reserved |
| `DELETE /coops/{token_id}` | revoke (16 lowercase hex id) → `{"id", "revoked": true}`; effective on the next request, and open streams close within about a second |
| `GET /offices` | the address book of remote offices: `{"offices": [{"name", "url", "participant", "added_by", "added_ts", "has_ca_cert"}]}` (never tokens) |
| `POST /offices` | `{"name", "url", "participant", "token", "allow_http"?}`; `url` is `https://host[:port][/prefix]` (`http://` to a non-loopback host needs `allow_http: true`), `token` is a write-only `coop.…` token → `201` (redacted record). No outbound probe is made |
| `DELETE /offices/{name}` | `{"removed": name}` |

### Action audit

`POST /agents/{agent}/audit` stores one record of what an agent did (secrets
masked server-side; body > 8,192 bytes → `413`, not a valid JSON object → `422`,
audit store unavailable → `503`, unknown agent → `404`, success `202 {"id"}`);
`GET /agents/{agent}/audit?after=&limit=` reads them. It exists for agent-side
hooks, is not tamper-evident, and normal clients do not need it; see
`h-app/modules/api/README.md`.

## 7. Live terminal sessions (WebSocket, tmux agents)

`ws(s)://<host>:8081/session` mirrors and drives the terminals of **tmux**
agents (fixed 120×32 geometry; clients cannot resize). It is optional and runs
only when the operator enabled the session door. Auth is checked once, at
connection, with the operator `API_TOKEN` only (cooperation tokens do not
work): either `Authorization: Bearer <API_TOKEN>` or, for clients that cannot
set headers, `?token=<API_TOKEN>` — prefer the header, because a URL token can
end up in logs. A refused connection is rejected **before** the WebSocket is accepted
(the server calls `close(4401)` ahead of `accept`), so a client does not see a
`4401` close frame: the upgrade fails with HTTP `403` (a client library reports
a failed handshake). TLS is required
for non-loopback binds unless the operator opted into plaintext
(`SESSION_TLS_CERT`/`SESSION_TLS_KEY`, defaulting to the API's).

| direction | JSON |
|---|---|
| client → server | `{"subscribe": ["a", "b"], "mode": "read-only" \| "read-write", "refresh": false}` — `mode` defaults to `read-write` and cannot change once chosen on the connection; `refresh` is optional |
| client → server | `{"agent": "a", "data": "<keystrokes>"}` — must be subscribed, and not in read-only mode |
| server → client | `{"agent": "a", "data": "<output bytes>"}` — first a snapshot of the *visible pane* (clear-screen and cursor-home escape sequences, the current screen with its colours, then a cursor-position escape) — **not** the scrollback history — then live output |
| server → client | `{"error": "<reason>"}` — e.g. `invalid json`, `read-only`, `unknown agents` (with an `agents` list), `agent is not subscribed`; an error from the terminal side also closes the socket with code `1011` |

Chat-style apps should use AG-UI (section 4) instead; sessions are for a
terminal view.

## 8. Examples: curl and Swift

### curl

```sh
export H_MESH_URL=https://office.example:8080      # or http://127.0.0.1:8080
export API_TOKEN=...                                # operator token
# private CA?  add:  --cacert /path/to/office-ca.pem   to every curl below
AUTH="Authorization: Bearer $API_TOKEN"

# Who am I, what agents exist, is one busy?
curl -sS -H "$AUTH" "$H_MESH_URL/whoami"
curl -sS -H "$AUTH" "$H_MESH_URL/agents"
curl -sS -H "$AUTH" "$H_MESH_URL/agents/bob"

# Stream one AG-UI run, then cancel it. -N disables curl's buffering and
# -D "$HDR" writes the response headers (including X-H-Mesh-Stream-Id) to a file
# as soon as they arrive. The run goes to the background so this shell can cancel
# it. Everything is in a subshell so the `trap` always removes the header file and
# stops the background curl, whichever way it exits. (bash/zsh: uses [[ … =~ … ]].)
(
  HDR=$(mktemp); CURL_PID=
  trap 'rm -f "$HDR"; if [ -n "${CURL_PID:-}" ] && kill -0 "$CURL_PID" 2>/dev/null; then kill "$CURL_PID"; fi' EXIT
  curl -sS -N -D "$HDR" -X POST "$H_MESH_URL/agents/bob/ag-ui" \
    -H "$AUTH" -H 'Content-Type: application/json' -H 'Accept: text/event-stream' \
    -d '{"threadId":"demo-1","runId":"run-1","protocolVersion":"1.0",
         "messages":[{"id":"m1","role":"user","content":"Summarise the open tickets."}]}' &
  CURL_PID=$!

  # Read the server's stream id (NOT your runId) from the saved header: at most
  # 50 tries x 0.1 s, and stop early if curl has already exited (HTTP error, no stream).
  get_sid() { tr -d '\r' < "$HDR" | awk 'tolower($1)=="x-h-mesh-stream-id:" {print $2}'; }
  STREAM_ID=
  for _ in $(seq 50); do
    STREAM_ID=$(get_sid)
    [ -n "$STREAM_ID" ] && break
    if ! kill -0 "$CURL_PID" 2>/dev/null; then STREAM_ID=$(get_sid); break; fi
    sleep 0.1
  done
  if ! [[ $STREAM_ID =~ ^[0-9a-f]{32}$ ]]; then
    echo "no valid X-H-Mesh-Stream-Id (status line: $(head -n1 "$HDR" | tr -d '\r'))" >&2
    exit 1                                   # the trap cleans up
  fi

  # Cancel it (best effort — see section 4). The stream's final event tells you
  # what actually happened. Alternatively just `kill $CURL_PID`: disconnecting
  # asks the server to cancel as well.
  curl -sS --max-time 10 -X POST -H "$AUTH" "$H_MESH_URL/agents/bob/runs/$STREAM_ID/cancel"

  # Give the stream up to 10 s to end by itself.
  for _ in $(seq 100); do kill -0 "$CURL_PID" 2>/dev/null || break; sleep 0.1; done
  if kill -0 "$CURL_PID" 2>/dev/null; then       # still streaming: stalled, so fail
    kill "$CURL_PID"; wait "$CURL_PID" 2>/dev/null || true; CURL_PID=""
    echo "stream did not end within 10 s after cancel" >&2
    exit 1
  fi
  wait "$CURL_PID"; rc=$?; CURL_PID=""           # ended by itself: curl's own exit status
  exit "$rc"
)
```

Optionally forget the conversation afterwards — kept in its own block so a failed
or stalled run above can never trigger it. The context is
"agui-" + first 24 hex of sha256(threadId):

```sh
CTX=agui-$(printf %s demo-1 | shasum -a 256 | cut -c1-24)     # Linux: sha256sum
curl -sS -X DELETE -H "$AUTH" "$H_MESH_URL/agents/bob/contexts/$CTX"
```

Message + correlated reply (no held-open stream). These helpers use `local`,
`<<<` and `<( … )` process substitution, so run them under **bash or zsh**, not
a plain POSIX `sh`:

```sh
# Cursor of the newest entry now in the api mailbox (empty if it is empty).
# Pages through the whole mailbox, so a busy mailbox is handled.
tail_cursor() {
  local cur="" page next
  while :; do
    page=$(curl -sS -H "$AUTH" "$H_MESH_URL/agents/api/messages?limit=1000${cur:+&after=$cur}")
    next=$(jq -r '.next_cursor // empty' <<<"$page")
    if [ "$(jq '.messages | length' <<<"$page")" -lt 1000 ]; then echo "${next:-$cur}"; return; fi
    cur=$next
  done
}

# Poll for the reply that answers <stream_id> from <agent>, starting after <cursor>.
# The cursor advances on EVERY page, so replies behind more than 100 unrelated
# entries are still found.
await_reply() {
  local agent=$1 sid=$2 cur=$3 page text
  for _ in $(seq 60); do
    page=$(curl -sS -H "$AUTH" "$H_MESH_URL/agents/api/messages?limit=100${cur:+&after=$cur}")
    text=$(jq -r --arg a "$agent" --arg sid "$sid" \
      '[.messages[] | select(.l2.source == $a and .in_reply_to == $sid) | .payload.text] | last // empty' <<<"$page")
    if [ -n "$text" ]; then printf '%s\n' "$text"; return 0; fi
    cur=$(jq -r --arg c "$cur" '.next_cursor // $c' <<<"$page")
    [ "$(jq '.messages | length' <<<"$page")" -ge 100 ] || sleep 2   # a full page: read the next one at once
  done
  return 1
}

# 1. snapshot the mailbox tail BEFORE sending
CUR=$(tail_cursor)

# 2. send; keep the stream_id
SID=$(curl -sS -X POST "$H_MESH_URL/agents/bob/envelopes" -H "$AUTH" \
  -H 'Content-Type: application/json' \
  -d '{"kind":"Message","payload":{"text":"ping","context":"my-thread"}}' | jq -r .stream_id)

# 3. poll until the correlated reply shows up
await_reply bob "$SID" "$CUR"

# or stream the mailbox as SSE and resume with ?after= / Last-Event-ID
curl -sS -N -H "$AUTH" "$H_MESH_URL/agents/api/messages/stream?after=$CUR"
```

Attachment (macOS `base64` has no `-w`; `tr -d '\n'` works on both). Take a new
mailbox snapshot **before** posting and correlate on the **Attachment's own**
`stream_id` — not the one from an earlier message:

```sh
CUR=$(tail_cursor)                       # from the helpers above; bash/zsh only
SID=$(jq -n --arg name photo.jpg --arg mime image/jpeg --arg cap 'what is this?' \
        --rawfile b64 <(base64 < photo.jpg | tr -d '\n') \
  '{kind:"Attachment", payload:{filename:$name, mime_type:$mime, content_base64:$b64, caption:$cap}}' |
  curl -sS -X POST "$H_MESH_URL/agents/bob/envelopes" -H "$AUTH" \
    -H 'Content-Type: application/json' --data-binary @- | jq -r .stream_id)
# the response is 202 {"stream_id": "...", "correlation_id": "..."}
await_reply bob "$SID" "$CUR"
```

Office operations (bash/zsh; each `until` loop needs a retry limit in real code):

```sh
# Hire. 202 only means "queued for the host": wait until the agent exists.
curl -sS -X POST -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"name":"scout","cli":"claude","port_type":"headless"}' "$H_MESH_URL/agents"
until curl -fsS -o /dev/null -H "$AUTH" "$H_MESH_URL/agents/scout"; do sleep 1; done

# Board: create (queues an AddTicket the agent applies — keep scout running,
# a paused agent applies nothing), keep the id, wait for it to appear.
TICKET_ID=$(curl -sS -X POST -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"title":"Check logs","description":"Look at yesterday'"'"'s errors"}' \
  "$H_MESH_URL/agents/scout/board" | jq -r .id)
until curl -sS -H "$AUTH" "$H_MESH_URL/agents/scout/board" |
      jq -e --arg id "$TICKET_ID" '[.todo[], .doing[], .hold[], .done[]] | any(.id == $id)' >/dev/null
do sleep 1; done

# Read, update, delete.
curl -sS -H "$AUTH" "$H_MESH_URL/agents/scout/board"             # one agent's board
curl -sS -H "$AUTH" "$H_MESH_URL/board"                          # every agent's board
curl -sS -X PATCH -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"action":"note","text":"started"}' "$H_MESH_URL/agents/scout/board/$TICKET_ID"
curl -sS -X DELETE -H "$AUTH" "$H_MESH_URL/agents/scout/board/$TICKET_ID"

# Pause / resume (host envelopes); a paused agent's messages queue until resume.
curl -sS -X POST -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"kind":"PauseAgent","payload":{"agent":"scout"}}' "$H_MESH_URL/agents/host/envelopes"
curl -sS -H "$AUTH" "$H_MESH_URL/agents/scout" | jq .paused   # true once the host has applied it
curl -sS -X POST -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"kind":"ResumeAgent","payload":{"agent":"scout"}}' "$H_MESH_URL/agents/host/envelopes"

curl -sS -N -H "$AUTH" "$H_MESH_URL/events/stream"            # whole office, one connection
```

### Swift (macOS 12+ / iOS 15+, `Foundation` + `Security` + SwiftUI)

A minimal AG-UI client: it streams a run with `URLSession.bytes(for:)`,
captures the server's `X-H-Mesh-Stream-Id`, and stops a run both ways — an
explicit server `POST …/cancel` (once the id is known) *and* a local
`Task.cancel()` that is never held up by it. No third-party packages. Written for Swift 5.9 with strict
concurrency in mind (events cross actors as `Sendable` values; UI state lives on
`@MainActor`). The snippets are illustrative: they are not compiled by this
repository's tests, so build them in your project before relying on them.

The networking layer. It never touches UI state, and it never reports a run as
successful unless the server said so: malformed event data or a connection that
ends before `RUN_FINISHED`/`RUN_ERROR` **throws**.

```swift
import Foundation

struct MeshError: Error { let status: Int; let detail: String }

enum MeshStreamError: Error {
    case malformedEvent            // a `data:` line that is not a JSON object with a string "type"
    case endedWithoutTerminalEvent // EOF before RUN_FINISHED / RUN_ERROR — outcome unknown
}

/// How a run that reached a terminal event ended.
enum RunOutcome: Equatable, Sendable {
    case success                                   // RUN_FINISHED, outcome.type "success"
    case cancelled                                 // RUN_FINISHED, outcome.type "cancelled"
    case failed(code: String, message: String)     // RUN_ERROR
}

/// The fields of an AG-UI event this client uses. `Sendable`, so it can cross to the main actor.
struct AGUIEvent: Sendable {
    let type: String
    let delta: String?
    let code: String?
    let message: String?
    let outcome: String?

    init?(json: [String: Any]) {
        guard let type = json["type"] as? String else { return nil }
        self.type = type
        delta = json["delta"] as? String
        code = json["code"] as? String
        message = json["message"] as? String
        outcome = (json["outcome"] as? [String: Any])?["type"] as? String
    }
}

final class MeshClient: Sendable {
    let base: URL            // e.g. URL(string: "https://office.example:8080")!
    let token: String        // operator token — keep it in the Keychain
    let session: URLSession  // injected: e.g. the PinnedCADelegate session below

    init(base: URL, token: String, session: URLSession) {
        self.base = base; self.token = token; self.session = session
    }

    private func request(_ method: String, _ path: String) -> URLRequest {
        var req = URLRequest(url: base.appendingPathComponent(path))
        req.httpMethod = method
        req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        return req
    }

    /// Streams one AG-UI run and returns how it ended. `onStreamId` fires as soon as
    /// the headers arrive — that id (NOT `runId`) is what `cancel` needs.
    /// Throws `CancellationError`/`URLError(.cancelled)` if the task is cancelled
    /// (also before the headers arrive), `MeshError` for a non-200 answer, and
    /// `MeshStreamError` if the stream is malformed or ends without a terminal event.
    func run(agent: String, threadId: String, text: String,
             onStreamId: @MainActor @Sendable (String) -> Void,
             onEvent: @MainActor @Sendable (AGUIEvent) -> Void) async throws -> RunOutcome {
        let runId = UUID().uuidString
        let body: [String: Any] = [
            "threadId": threadId,
            "runId": runId,
            "protocolVersion": "1.0",
            "messages": [["id": "msg-\(runId)", "role": "user", "content": text]],
        ]
        var req = request("POST", "agents/\(agent)/ag-ui")
        req.httpBody = try JSONSerialization.data(withJSONObject: body)
        req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        req.setValue("text/event-stream", forHTTPHeaderField: "Accept")

        let (bytes, response) = try await session.bytes(for: req)
        guard let http = response as? HTTPURLResponse else {
            throw MeshError(status: -1, detail: "not an HTTP response")
        }
        guard http.statusCode == 200 else {
            var data = Data()
            for try await byte in bytes where data.count < 65_536 { data.append(byte) }
            // `detail` is a string for most errors but an ARRAY for framework 422s.
            let json = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
            throw MeshError(status: http.statusCode,
                            detail: (json?["detail"] as? String) ?? "HTTP \(http.statusCode)")
        }
        if let sid = http.value(forHTTPHeaderField: "X-H-Mesh-Stream-Id") { await onStreamId(sid) }

        // Each AG-UI event is exactly one "data: {json}" line. Comment lines
        // (": keepalive") and blank lines are skipped. (AsyncBytes.lines may drop
        // empty lines; that is harmless here because no event spans lines.)
        for try await line in bytes.lines {
            try Task.checkCancellation()
            guard line.hasPrefix("data:") else { continue }
            var payload = line.dropFirst(5)
            if payload.first == " " { payload = payload.dropFirst() }
            // Never skip a bad event silently: a broken stream is not a finished run.
            guard let obj = (try? JSONSerialization.jsonObject(with: Data(payload.utf8))) as? [String: Any],
                  let event = AGUIEvent(json: obj) else {
                throw MeshStreamError.malformedEvent
            }
            await onEvent(event)
            switch event.type {
            case "RUN_FINISHED":
                switch event.outcome {                    // never default an unknown outcome to success
                case "success":   return .success
                case "cancelled": return .cancelled
                default:          throw MeshStreamError.malformedEvent
                }
            case "RUN_ERROR":    return .failed(code: event.code ?? "run_failed", message: event.message ?? "")
            default:             continue
            }
        }
        throw MeshStreamError.endedWithoutTerminalEvent   // do NOT treat EOF as success
    }

    /// Explicit cancel. Expect 202 {"agent","run_id","status":"cancel_requested"}.
    /// That only records the request: the outcome is whatever terminal event the
    /// open stream ends with (outcome.type "cancelled" means it took effect).
    func cancel(agent: String, streamId: String) async throws {
        let (data, response) = try await session.data(
            for: request("POST", "agents/\(agent)/runs/\(streamId)/cancel"))
        let status = (response as? HTTPURLResponse)?.statusCode ?? -1
        guard status == 202 else {
            throw MeshError(status: status, detail: String(decoding: data, as: UTF8.self))
        }
    }
}
```

The SwiftUI side. All UI-visible state is `@MainActor`; the callbacks the client
invokes are `@MainActor` closures, so a nonisolated `async` run can never mutate
UI state off the main thread. Each run carries a token so a stale run cannot
touch the state of a newer one:

```swift
import SwiftUI

@MainActor
final class ChatModel: ObservableObject {
    @Published var answer = ""          // the last assistant message wins
    @Published var status = "Idle"
    @Published var isRunning = false

    private let client: MeshClient
    private let agent: String
    private let threadId: String
    private var runTask: Task<Void, Never>?
    private var currentRun: UUID?
    private var streamId: String?       // set once the response headers arrive

    init(client: MeshClient, agent: String, threadId: String) {
        self.client = client; self.agent = agent; self.threadId = threadId
    }

    func send(_ text: String) {
        guard runTask == nil else { return }               // one run at a time
        let token = UUID()
        currentRun = token; streamId = nil                 // clear any stale ids
        answer = ""; status = "Running…"; isRunning = true
        runTask = Task { [weak self] in await self?.execute(text, token: token) }
    }

    /// Stop button: cancel the local task IMMEDIATELY — that drops the connection,
    /// which the server also treats as a cancel request, and works before the
    /// headers arrive (`bytes(for:)` itself is cancelled). In parallel, when the
    /// stream id is known, fire the explicit `POST …/cancel` from a separate task so
    /// a slow or stuck request can never delay the local cancellation. Both are
    /// best effort (section 4).
    func stop() {
        guard let task = runTask else { return }
        let client = self.client, agent = self.agent, sid = streamId
        task.cancel()
        if let sid { Task.detached { try? await client.cancel(agent: agent, streamId: sid) } }
    }

    private func execute(_ text: String, token: UUID) async {
        do {
            let outcome = try await client.run(
                agent: agent, threadId: threadId, text: text,
                onStreamId: { [weak self] sid in
                    guard let self, self.currentRun == token else { return }
                    self.streamId = sid
                },
                onEvent: { [weak self] event in
                    guard let self, self.currentRun == token else { return }
                    switch event.type {
                    case "TEXT_MESSAGE_START":   self.answer = ""             // a new message replaces drafts
                    case "TEXT_MESSAGE_CONTENT": self.answer += event.delta ?? ""
                    default: break
                    }
                })
            switch outcome {
            case .success:                  finish(token, "Done")
            case .cancelled:                finish(token, "Cancelled by the server — the text above is partial")
            case .failed(let code, let m):  finish(token, "Error \(code): \(m)")
            }
        } catch is CancellationError {
            finish(token, "Stopped")
        } catch let error as URLError where error.code == .cancelled {
            finish(token, "Stopped")                       // cancelled before or during the request
        } catch let error as MeshError {
            finish(token, "HTTP \(error.status): \(error.detail)")
        } catch {
            // Malformed stream, EOF without a terminal event, timeout, offline …: the run's
            // fate is UNKNOWN. Do not show "Done". The reply may still arrive in the api
            // mailbox: look it up with the saved stream id (section 5).
            finish(token, "Connection lost — the answer may still arrive")
        }
    }

    private func finish(_ token: UUID, _ message: String) {
        guard currentRun == token else { return }          // a newer run owns the state now
        status = message
        isRunning = false
        runTask = nil; currentRun = nil; streamId = nil     // clear stale ids
    }
}

// Leaving the screen:  model.stop()  — or cancel the task in `.onDisappear`.
```

(The `answer = ""` on every `TEXT_MESSAGE_START` implements "the last assistant
message is the answer" **for a successful run**; after `.cancelled` or an error
the text is a partial draft. A UI that wants to show earlier messages keeps one
buffer per `messageId` instead.)

Trusting a private CA (an office with its own certificate authority) without
turning verification off — anchor the trust evaluation to your CA only. The
session is built once and **injected** into `MeshClient`; a bad CA file stops
you instead of silently falling back to the system trust store:

```swift
import Foundation
import Security

final class PinnedCADelegate: NSObject, URLSessionDelegate {
    private let anchor: SecCertificate

    /// `caDER` is the CA certificate in DER form (not PEM); returns nil if it is not valid DER.
    init?(caDER: Data) {
        guard let certificate = SecCertificateCreateWithData(nil, caDER as CFData) else { return nil }
        anchor = certificate
        super.init()
    }

    func urlSession(_ session: URLSession, didReceive challenge: URLAuthenticationChallenge,
                    completionHandler: @escaping (URLSession.AuthChallengeDisposition, URLCredential?) -> Void) {
        guard challenge.protectionSpace.authenticationMethod == NSURLAuthenticationMethodServerTrust,
              let trust = challenge.protectionSpace.serverTrust else {
            completionHandler(.performDefaultHandling, nil); return
        }
        // Both calls must succeed before the evaluation means anything.
        let setAnchors = SecTrustSetAnchorCertificates(trust, [anchor] as CFArray)
        let anchorsOnly = SecTrustSetAnchorCertificatesOnly(trust, true)   // ONLY this CA; host name is still checked
        if setAnchors == errSecSuccess, anchorsOnly == errSecSuccess,
           SecTrustEvaluateWithError(trust, nil) {
            completionHandler(.useCredential, URLCredential(trust: trust))
        } else {
            completionHandler(.cancelAuthenticationChallenge, nil)
        }
    }
}

func makeClient(caDER: Data, token: String) -> MeshClient? {
    guard let delegate = PinnedCADelegate(caDER: caDER) else { return nil }   // invalid CA file
    let session = URLSession(configuration: .default, delegate: delegate, delegateQueue: nil)
    return MeshClient(base: URL(string: "https://office.example:8080")!, token: token, session: session)
}
```

(A `URLSession` keeps its delegate alive until it is invalidated; call
`session.finishTasksAndInvalidate()` when you discard the client.)

Convert the office CA once with `openssl x509 -in office-ca.pem -outform der
-out office-ca.der` and ship or import the `.der`.

## 9. Mobile (iOS / macOS) operational notes

- **A suspended app loses its streams.** iOS suspends a backgrounded app and
  the OS drops its sockets; SSE over a `URLSession` default configuration does
  not run in the background (background sessions only support upload/download
  tasks, not `bytes(for:)`). Plan for it: on `scenePhase == .active`, reconnect
  and **catch up by cursor** — `GET …/messages?after=<last cursor>` (or the SSE
  stream with `?after=`/`Last-Event-ID`) returns everything missed. Persist the
  last cursor you processed (it is a plain string). Cursors only work while
  the server still retains the entries (about 1000 per mailbox).
- **An AG-UI run is tied to its connection.** Closing the stream asks the
  server to cancel the run — best effort, and not once the run has completed
  (section 4). If the user may leave mid-answer, send with
  `POST …/envelopes` (section 5) and collect the reply from the mailbox
  later, or ask for a brief background grace period
  (`UIApplication.beginBackgroundTask`) and cancel/resume deliberately —
  that grace is a platform best effort, not something to rely on for long runs.
- **Store the token in the Keychain**, never in `UserDefaults`, a plist,
  source, logs or crash reports. Use `kSecClassGenericPassword` with
  `kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly` (readable after the first
  unlock, not synced or backed up). Remember it is the operator token:
  anyone who extracts it controls the office, so for a multi-user product put
  your own authenticated backend between users and h-mesh.
- **Custom CA / self-hosted offices:** use the pinned-anchor delegate above;
  never disable trust evaluation, and do not add App Transport Security
  exceptions for anything but a loopback lab. ATS blocks cleartext HTTP by
  default, which matches the server's own TLS rule.
- **Push notifications are not part of h-mesh.** There is no APNs integration
  and the office cannot reach out to a phone. The usual pattern is a small
  relay *you* run: it holds a server-side token, follows
  `/events/stream` (or `/agents/api/messages/stream`) with a persisted cursor,
  and sends an APNs push when something relevant arrives; the app then opens
  and catches up by cursor. The relay is your component, with its own
  credentials and TLS.
- **Timeouts and reconnects:** the server emits `: keepalive` every 3 s on every
  stream, so a client-side read timeout of about 15–30 s detects a dead
  connection. Reconnect with backoff and your last cursor. An AG-UI stream
  that ends without `RUN_FINISHED`/`RUN_ERROR` has no cursor to resume from:
  fall back to the mailbox using the saved stream id.
- **Foreground-only is fine for chat:** one `ag-ui` request per user turn, a
  stable `threadId` per conversation, a stop button that calls `cancel` and then cancels the local task, and a
  delete-conversation action that calls `DELETE …/contexts/{context}`.
- **Large attachments:** a 10 MiB file is about 14 MB of base64 in one JSON
  request. Use a generous request timeout, check the size client-side before
  encoding (the server answers `422` with the reason), and map the file with
  `Data(contentsOf:options: .mappedIfSafe)` before base64-encoding it.

## 10. Reference client map

`h-app/clients/telegram_headless/mesh_api.py` (`MeshApiClient`, Python standard
library only) uses exactly the surface in this guide:

| method | route / behaviour |
|---|---|
| `list_agents`, `get_agent_status`, `list_headless_agents` | `GET /agents`, `GET /agents/{agent}`; keeps `headless`/`openshell` agents and their `presence.state` |
| `open_agui_stream` | `POST /agents/{agent}/ag-ui`; reads `X-H-Mesh-Stream-Id`; parses `data:` lines and ignores `:` comments |
| `ActiveAgUiStream.close` | cancels by shutting the socket down (the disconnect fallback) |
| `cancel_run` | `POST /agents/{agent}/runs/{id}/cancel` with the **server** stream id |
| `delete_context` | `DELETE /agents/{agent}/contexts/{context}`; `agui_thread_context` reproduces the `agui-<sha256[:24]>` mapping |
| `send_attachment` | `POST /agents/{agent}/envelopes` `kind: "Attachment"`, 10 MiB cap, falls back to `application/octet-stream` for a bad MIME type |
| `snapshot_api_cursor`, `get_api_messages`, `wait_for_correlated_reply` | the pre-send cursor snapshot and the `l2.source` + `in_reply_to` match of section 5 |
| `get_agent_board`, `get_office_board`, `get_usage` | `GET /agents/{agent}/board`, `GET /board`, `GET /usage` |

It also shows the safe habits worth copying: validate the base URL (HTTPS
unless loopback), build a verifying TLS context from an optional CA, scrub
tokens and `Bearer` headers out of every error message, and refuse lone
surrogates before encoding.

## What this guide does not promise

- The server has no per-user accounts, scopes or rate limits; the operator
  token is all-powerful.
- AG-UI streams cannot be resumed or re-attached.
- `202` never means delivered; a reply can legitimately never arrive (empty
  answer, failed or cancelled run, retired agent).
- `/health` and the OpenAPI document require the token like everything else.
- The SSE `GET …/stream` routes are absent from `/openapi.json`, and generated SDKs do not model the AG-UI event stream.
