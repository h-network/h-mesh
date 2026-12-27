# headless module

The delivery port for agents whose `port_type` is `headless`. Each `Message`
runs exactly one `h-agent run <cli> --stream -` process and the opener sends the
reply itself (there is no pane or sandbox to paste into). It replaces the old
`claude_sdk` port. The h-agent contract is pinned to h-network/h-agent
`h-agent-dev/middleware` @ `afec06a` (`docs/run.md`, `docs/sessions.md`); the
pure argv/stdin/result helpers live in `lib/h_agent_contract.py` so another
port can reuse them.

```sh
python -m modules.headless.port AGENT        # or: h-mesh-headless-port AGENT
```

`POD`, `TENANT` and optionally `REDIS_URL` are read from the environment; the
shared delivery lock is taken, a `paused` agent is skipped, and ingress is
drained through `core.channels.receive`. Hire with `office hire --headless`.

## Office lead

The first enrolled colleague of any colleague port type (`tmux`, `headless` or `openshell`)
claims the office lead when the `lead` key is absent or empty; later hires of any port type keep
the incumbent, and `api`/`relay`/`host` participants never claim it. The claim is part of the same
atomic script that publishes the registry row, so a hire that is rejected (for example an
`openshell` agent whose named cluster is not registered) claims nothing. A headless
lead has no persistent tmux pane: the Watchdog escalates to it as a headless turn, `GET /agents`
reports it as `lead` (the badge, and the roster's retire protection), and the lead-only
`h-mesh-agent` commands accept it. It can be moved to a tmux pane and back with `switch-port`
without losing the lead. An office whose first hire was headless before this behaviour has an
empty `lead`: the next `StartAgent` of any colleague (or a re-enrol of an existing one) claims it.

## Per-agent configuration (Redis, set by `StartAgent`)

`launch` (cli, default `claude`), `profile`, `provider`, `model`, `effort`,
`cwd` (default `get_agent_workdir(agent)`, created if missing),
`skip-permissions`, `claude-tools`.

- `--model` is passed only when no provider is set; with a `provider`, the
  provider is resolved by `lib/provider_config.py` on every delivery (a runtime
  `provider-add` wins over `PROVIDER_<NAME>_URL/TOKEN/MODEL/SMALL_MODEL` in the
  environment or tenant `env`, a `provider-rm` hides them; no restart) and
  handed over as `AGENT_PROVIDER_*`; the local model wins. A named provider
  that resolves to nothing (or whose `providers.json` is unreadable)
  dead-letters before spawning (it never silently falls back to the vendor).
- The child environment is this process's environment (scrubbing stray
  `AGENT_ACCOUNT`, unrelated CLIs' config-dir/token env vars,
  `CLAUDE_OAUTH_TOKEN_*` for non-Claude CLIs, and per-CLI conflict vars when
  `AGENT_ACCOUNT` is active) plus `AGENT_NAME`, the hired CLI's scoped account
  override from `lib/profile_env.py` (`AGENT_ACCOUNT` + validated
  `XDG_CONFIG_HOME` for named private accounts without conflicts; default
  profiles add no config-dir override, emitting `CLAUDE_CODE_OAUTH_TOKEN` only
  for `claude` when `CLAUDE_OAUTH_TOKEN_DEFAULT` is set; legacy or local-provider
  named profiles emit only the CLI's own `CLAUDE_CONFIG_DIR` + optional
  `CLAUDE_CODE_OAUTH_TOKEN` for `claude`, `CODEX_HOME` for `codex`, `GROK_HOME`
  for `grok`, or none for `agy`), `AGENT_PROVIDER_*`, and `AGENT_SKIP_PERMISSIONS` /
  `AGENT_CLAUDE_TOOLS` only when configured (`""` for tools is a real value,
  not "unset"). This process's own `os.environ` is never modified.

## Memory

A `Message` that names no `context` runs in the agent's default rolling
**`"office"` context**: the same memory handling as an explicit one (hot turns,
vector recall, opt-in rollover), so the agent keeps one continuing conversation
with whoever writes to it (colleagues, the lead, the watchdog, a client that sets
no context). Only an envelope with no usable `stream_id` (nothing to key the
exchange's dedup on) runs as plain-text stdin with no memory. An explicit
`context` (validated before anything runs; invalid -> dead letter) stays a
separate context, never mixed with `office` (a client that names `"office"`
itself joins the default one). The prompt is `[from <source>] <text>`. The port
reads `ChatMemory.read_turns`, sends them as strict
user/assistant pairs with `--input-format json` (no `ts`, `completed_at` in UTC,
orphan turns dropped), and after a run that exits 0 with `status: completed`
and a string `response` commits the raw `(text, response)` with
`ChatMemory.commit_exchange(..., stream_id=..., source_id=...)`, so a replay of
the same `stream_id` writes nothing. `source_id` is the long-term-memory index id of the exchange
(`s<stream_id>`, as `enqueue_exchange_memory` indexes it); it is stored on both turns so a later swap to tmux
indexes the exchange under the id it already has (a duplicate, not a second record), and it is never sent to
`h-agent` (history carries `role`/`content`/`completed_at` only). A failed or cancelled run commits nothing and
dead-letters the envelope. `--session` is never used. `ListContexts` replies
with the agent's live contexts.

A message whose source is `watchdog` (an escalation to a headless lead) runs a turn
exactly like any other, is remembered, and gets **no reply** (`watchdog_alert_handled`
is logged instead): `watchdog` is not an enrolled mailbox, so a reply would only
dead-letter.

### Reply budget and the reply gate

The turn's stdout goes back to `source` as one `Message` -- unless `lib/reply_policy.should_auto_reply` says
no (logged as `auto_reply_suppressed` with a `reason`; the turn itself still runs, is remembered and recorded
as delivered). It reads only fields the envelope already has, so nothing new travels on the wire and no text is
inspected. No answer is sent when:

- `source` is `watchdog` (`watchdog`);
- the delivered `ttl` is `<= 1` (`ttl_exhausted`): the switch decrements before it delivers, so a
  one-way `[board]` notice sent with `ttl=2` arrives with `ttl=1` and is read but never answered, and an
  answer to a spent chain would only be dead-lettered;
- the delivered envelope carries a valid `in_reply_to` (`reply_to_reply`) -- it *is* an answer, and answering
  an answer is how two headless agents ack each other forever -- unless `source` is a direct `api` client
  (`direct_api`): a human or an operator tool always gets its answer, even if it set `in_reply_to`. An
  inter-office relay participant is not a direct client. A malformed `in_reply_to` is ignored, and a Redis
  fault while classifying the sender fails open to the answer.

An answer that is sent continues the delivered flow instead of starting one: it keeps the envelope's
`correlation_id`, sets `in_reply_to` to the delivered `stream_id`, and carries the delivered header's
remaining `ttl`/`hops` (not a fresh 16/0), so a chain of answers shares one bounded budget and dies at the
switch (`ttl` 0 dead-letters). `lib/reply_policy.reply_fields` builds those `send(...)` arguments and drops any
invalid counter rather than losing the answer. A first request therefore yields exactly one answer; an agent
that wants a *new* exchange sends a fresh message (`h-mesh-agent send`).

The child `h-agent run` also receives `H_MESH_TURN_TTL`, `H_MESH_TURN_HOPS` and `H_MESH_TURN_CORRELATION_ID`
(each only when the delivered field is valid; stale inherited values are removed) so an explicit send made
inside the turn can inherit the remaining budget.

### Long-term memory (vector memory)

For a turn in a context (including the default `office` one) the port also uses the office's shared memory indexer
(`services/memory_indexer.py`, see `lib/port_memory.py`), best effort and
silent when it is not running (`H_MESH_MEMORY_ENABLED=0`, no Vector Sets, or
no daemon):

- **Recall, before the run**: the agent's older exchanges of THIS `context`
  that the hot buffer no longer holds (top 3, scoped strictly to this agent and
  context, never the office scope or another context) are put in front of the
  prompt as one quoted, untrusted `[Recalled memory ...]` block (at most 4 KiB;
  0.15 s connect / 1 s read / 1.2 s for the whole call, then the turn simply runs without it). They are
  not added to `history`, and the raw `text` is what `ChatMemory` stores, so the
  block never snowballs. `H_MESH_PORT_MEMORY_RECALL=0` turns recall off alone.
- **Index, after the commit**: the committed `(text, response)` is queued on
  `mem.queue` (`source_id` = `s<stream_id>`, so a redelivery is a no-op) only when
  the commit was new and the job is one the indexer can index. A turn with no usable
  `stream_id` (no context) queues nothing.
- **Opt-in rollover**: with `HEADLESS_ROLLOVER_TOKENS=N` the hot buffer is
  trimmed to the newest 2 exchanges once a run reports `context_tokens >= N`;
  `HEADLESS_ROLLOVER_BYTES=N` does the same for `history_bytes_included`
  (else `rendered_prompt_bytes`). These metrics are the optional fields of
  h-agent `658f5537`; an h-agent that omits them never triggers a rollover.
  It runs only after the exchange was newly committed (a replayed `stream_id`
  is not) and queued. Unset (the default) = the hot buffer behaves as before.

  Rollover is not an instant-recovery guarantee: the exchange is queued with `XADD`, which succeeds on Redis 8 even when `memory_indexer` is not running (jobs wait in `mem.queue`, capped at 10,000 entries, and are indexed once the daemon runs), so a turn trimmed from the hot buffer is recallable only after the indexer has drained its job. Retention and deletion: hot `ChatMemory` turns expire on their TTL (at most 24 h) and `DELETE /agents/{agent}/contexts/{context}` clears hot turns ONLY; the long-term vector memory of a context is removed with `DELETE /agents/{agent}/memory?context=...`, and a job still pending in `mem.queue` is indexed after such a delete, so let the queue drain first (or repeat the delete).

## Live run events, presence and cancellation

The port reads `h-agent run --stream` (JSON Lines, `docs/run.md`) line by line
instead of waiting for one result; `lib/h_agent_contract.py`'s
`StreamAccumulator` folds it into the same `HeadlessResult` a `--json` run gave,
so nothing downstream changed. **Only the terminal event is trusted**: a
`run.completed` needs a valid result and exit 0; `run.failed` and
`run.cancelled` carry no response, and partial `assistant.delta` /
`assistant.message` text is a live draft that is never committed or replied. A
stream with no terminal event is a failed `incomplete_stream`. The child runs in
its own process group.

- **Live events** (best effort; a Redis fault never fails the delivery) go to
  the per-agent `runs.stream` and the office-wide `events` stream (both capped
  at about 1000 entries; the latter also carries `message` and `alert` events
  for `GET /events/stream`). A record is `{ts, agent, stream_id,
  correlation_id, context, run_id, sequence, type, text?, tool?, call_id?,
  status?, duration_ms?, usage?, error?}`: draft text is cut, and tool arguments,
  raw output, stderr and the final response are never published. Non-terminal
  events go out as they arrive; the **terminal event is held** until the process
  has exited and the result is validated, then exactly one accurate
  `run.completed` / `run.failed` / `run.cancelled` is published (a `completed`
  line followed by a failing exit, an invalid or self-contradictory result
  (`run.completed` carrying another `status`), a timeout or a cancel is
  therefore never reported as completed).
- **Fail closed at the edges**: a message whose text cannot be encoded as UTF-8
  (a JSON-escaped lone surrogate) is dead-lettered before anything is spawned;
  every step after the spawn runs under the same cleanup that reaps the group
  and closes the pipes; a run's reported `error` is reduced to typed, bounded
  fields before it reaches logs, the dead-letter notice or the streams.
- **Presence**: the `presence` hash is `working` from just before the run until
  `finally`, then `idle` (`since` and `last_activity` are set on each change),
  and state transitions publish one best-effort `event: presence` entry onto
  the tenant `events` stream (`lib/presence_events.py`). A write failure is
  logged, never raised.
- **Pipes and descendants**: one `select` loop drives raw nonblocking
  stdin/stdout/stderr (no reader thread can be stuck on a pipe a descendant
  holds), so a leader that exits while a child keeps the pipes open cannot hang
  the delivery. The process group is swept (`SIGKILL`) on every exit, normal
  ones included. A vendor h-agent started in its own session is not in that
  group; h-agent stops it itself on `SIGTERM`.
- **Cancellation**: `POST /agents/{agent}/runs/{run_id}/cancel` sets a
  300-second marker (`lib/run_control.py` names the key, shared with the API;
  it works for all-digit ids too). The port polls it every half second while
  reading, and once more before it accepts a completion, so a marker that
  arrives between polls still wins. On a hit h-agent gets `SIGTERM` (the pinned
  runner stops its vendor group and reports `run.cancelled` with usage), output
  keeps draining for 5 s so a full pipe cannot block that, then the group is
  killed. Usage the run reported is kept even for a cancelled, timed-out or
  output-limited run; **nothing** is committed to `ChatMemory`; the message is
  dead-lettered as cancelled (the sender gets the usual failure notice, never an
  invented reply). `RUN_TIMEOUT_SECONDS` takes the same path. `openshell` agents
  support the same live run-event streams and cancel routes (see
  `modules/openshell/README.md`).

## Workspace guide (`AGENTS.md`)

Before each run the port writes the headless guide
(`generate_agents_md(port_type="headless")`, see `modules/tmux/README.md`) into
the agent's working directory with `write_agent_guide`, using the office
`lead` and the enrolled participants. It does not seed profile, trust or
statusline files: a headless run has no TUI to seed, so delivery never rewrites
the shared `~/.claude*.json`, codex or agy config.

`cwd` is read from Redis once per delivery; the path and the managed-or-custom
decision come from that one read. A default workspace is refreshed every time
(a symlink, non-regular or unreadable `AGENTS.md`/`CLAUDE.md` is still left
alone). A custom `--cwd` is the operator's project: `AGENTS.md` or `CLAUDE.md`
is created, replaced or (duplicate `CLAUDE.md`) removed only when its full bytes
were recorded as written by h-mesh for THAT file name, agent and directory
(SHA-256s under `<state>/<tenant>/guides/<agent>.json`; the hash is recorded
before the write and withdrawn if the write fails). An identical but unrecorded
file, an edited, partial, other-agent or foreign file is kept. The decision is
re-verified (type, identity, bytes) just before the replace or removal, and an
edit made meanwhile wins. Files are created exclusively
and replaced atomically, never through a symlink. A failure to write the guide
is logged (`warning`) and never fails or dead-letters the delivery.

## Child environment: PATH, OFFICE_TOOLS, POD/TENANT

The port is started by the switch from a minimal environment, with no shell
startup files, so it does not hand its own `PATH` on unchanged. The child's
`PATH` is rebuilt with `lib.paths.build_pane_path()` (the same function tmux
panes use): the venv `bin` first (`VIRTUAL_ENV`, else the interpreter's own
directory), then `$PREFIX/bin`, `~/.local/bin` and `~/bin`, then the entries
this process was started with, then the standard system directories, with
duplicates removed. This is the tmux panes' precedence: the h-mesh venv and user
bin directories come before the caller's own `PATH` entries. `h-agent` itself is
resolved through this PATH too.

The child also gets `AGENT_NAME` (the agent), `POD` and `TENANT` (this
office), so any `h-mesh-agent` command it runs addresses exactly this agent,
`OFFICE_TOOLS`: the caller's value when it is set and not blank (whitespace
only counts as blank), else `h-mesh-agent`, and `GIT_CONFIG_SYSTEM` from
`lib/git_identity.py` (pointing to `<state_dir>/<tenant>/git/<agent>.gitconfig`
unless `GIT_CONFIG_NOSYSTEM` is truthy), giving unconfigured workspaces a
lowest-precedence `<agent>` / `116771890+h-network@users.noreply.github.com` fallback without
overriding `/etc/gitconfig`, `~/.gitconfig`, repo `.git/config`, or
`GIT_AUTHOR_*`/`GIT_COMMITTER_*`. This process's own `os.environ` is never modified.

Troubleshooting a child that cannot reach the office: first tell an absent
installation from a missing `PATH` entry. A failed `command -v h-mesh-agent`
alone cannot show absence (it only searches the shell's own `PATH`), so check
the venv executable directly -- `ls -l <venv>/bin/h-mesh-agent` -- and the
user bin directories listed above. If the file exists, the problem is a
missing `PATH` entry (its directory is not the venv `bin`, a user bin
directory, or on the port's own `PATH`); if it does not, h-mesh is not
installed in that venv. Check only those paths and names -- do not dump the
whole environment, which holds credentials.

## Usage

Any run that reports `usage` appends a raw record (usage, `usage_is_incomplete`,
run id, provider, model, duration, status) to `headless.usage` (newest first,
capped at 500) on every outcome, including failures; `office usage` shows
these as unpriced native counters (see `modules/office/README.md`).

## Task board and attachments

Alongside `Message` and `ListContexts`, `deliver_headless` supports the same
board and attachment envelope kinds as the `tmux` and `openshell` ports:

- **`AddTicket`**: delegates directly to the shared
  `lib.board_interaction.add_ticket`, appending the ticket to the agent's
  `tasks.todo` board without spawning `h-agent`. Headless agents can run
  `h-mesh-agent list`/`take`/`note`/`done`/`return`/`show` during a turn.
- **`Attachment`**: validates the payload with
  `lib.attachment_schema.validate_attachment_payload` (strict RFC 4648 base64,
  safe basename, 10 MiB decoded cap) and resolves agent provider/CLI config
  before touching the filesystem, writes the decoded bytes into
  `<cwd>/attachments/<stream_id>/<filename>` using `O_DIRECTORY | O_NOFOLLOW`
  subdirectory traversal and an exclusive temp file plus atomic `os.link`
  (never following symlinks and never clobbering an existing file or symlink),
  applies `ensure_workdir_ownership`, logs `headless_attachment_saved`, and
  delivers the standard `[attachment from <source>] saved to <path> (<mime>, <N> bytes)`
  notice (plus `\n[attachment caption] <caption>` when present) through the same
  `h-agent run --stream` execution path as `Message` (live run events,
  `working`/`idle` presence, cancel polling, usage accounting, `record_delivered`
  and correlated reply back to `source` only on completed success). Invalid
  payloads, invalid `stream_id`s, or symlink/existing-target conflicts
  dead-letter cleanly before writing or spawning; failed or cancelled runs
  dead-letter without recording `delivered`.
