# tmux

The tmux port: mechanism library, delivery, and the reconciler daemon that
turns desired registry state into real tmux windows. This is the first
module in h-mesh with both a passive library and a daemon of its own -- the
daemon's *entrypoint* lives in `h-app/services/tmux_reconciler.py` (a thin
launcher), but the daemon's actual logic stays here, in `reconciler.py`,
same as every module owning its own daemon logic.

| file | what it holds |
|---|---|
| `ops.py` | passive tmux mechanics: `run_tmux`, `create_window`, `kill_window`, `submit_text`, session-history detection, CLI trust/guide seeding, single-guide decision (`claude_reads_agents_md`, `migrate_agent_guide`) |
| `port.py` | `deliver_tmux` entrypoint and terminal delivery handlers (`message_opener`, `command_opener`, `attachment_opener`), delivery-verification marking |
| `run_windows.py` | observe and remove `office run` windows: `snapshot` (state of every `__run__*` window), `publish` (mirror it to Redis `run.windows`), `process_removals` (honour `run.remove`) |
| `reconciler.py` | `TmuxReconciler` -- the daemon logic: compares desired tmux membership against real windows, creates/removes them |

⚠ `require_isolated_tmux()` and `run_tmux()` in `ops.py` enforce strict isolation:
- `require_isolated_tmux()` refuses execution if no isolated socket/tmpdir is set, or if an explicit socket matches the ambient `$TMUX` socket.
- `run_tmux()` and `ControlModeClient.start()` pass explicit `-S <socket>` if specified, and strip ambient `TMUX`/`TMUX_PANE` from the subprocess environment so tmux natively computes its socket path under `TMUX_TMPDIR` without preferring outer sessions.
Never run anything in this module against an unset or ambient tmux server.

`start_agent_command(cli, resume=False, model=None)` adds optional vendor
model passthrough while preserving the existing argv when no model is chosen.
Claude and agy use `--model <id>`; Codex uses `-c` with a quoted model string.
The reconciler resolves `AGENT_MODELS` before `DEFAULT_MODEL` from its merged
tenant environment for both the initial session window and later windows.
Providers resolve through `lib/provider_config.py` on every pass, so
`h-mesh-office provider-add` / `provider-rm` take effect without a restart. The
reconciler fails closed: an agent bound to a provider that is not configured
(no URL, removed, or an unreadable `providers.json`) is never launched, not for
the session's first window either; the error is logged
(`tmux_reconciler error`), the agent waits in the usual failure backoff (up to
60s), and it starts on the first eligible pass after the provider is added.
An agent with a local provider receives no vendor-model argument: the provider
model stays authoritative. The settings affect launches, not a CLI already
running; restart the reconciler to reload changed tenant configuration.

## Raw process windows

`create_run_window` backs `office run` and bypasses agent enrollment, guide
generation, and `window_env`. Raw windows use the reserved `__run__` prefix:
underscores are invalid in participant addresses, and `submit_text` also
rejects this namespace before issuing a tmux command. The reconciler excludes
these windows from stale-window cleanup and agent restart tracking, including
when the registry has no tmux agents.

At the end of each pass the reconciler also calls `run_windows.process_removals`
and `run_windows.publish` (inside a try/except, so a fault there never stops
agent reconciliation). It is the one process that can always ask tmux: an agent
pane may not, because of the isolation guard. `publish` mirrors every run window
to the tenant hash `run.windows` (`name -> {state: running|exited, exit_status,
signal, command, since}`), writing only on a change, and `process_removals`
kills the windows named in the set `run.remove` **by tmux window id**, never by
name (tmux resolves `-t session:a` by prefix, so removing `a` must not be able to
take `ab`). A dead pane can briefly (tmux 3.5a: sometimes for a long while) have
no `pane_dead_status`; `publish` stores `exit_status: null` and rewrites as soon
as the status appears, and the CLI shows `exited (status pending)` meanwhile. The
reconciler does not nudge tmux to reap. Both go through `ops.run_tmux`; `ops.py` is unchanged.

A new window initially holds a private placeholder process while
`remain-on-exit` and rename protection are set. Only then is the requested
literal argv launched, with agent identity and custody variables removed.
This preserves even a command that exits immediately; no automatic respawn
is registered. Failure cleanup targets only the unique window id returned by
that creation. Existing names are refused, never replaced.

## Delivery

`message_opener` pastes `[message from {source}] {text}`, unchanged from
before opt-in reply correlation existed, for every message. When `source`

`message_opener` pastes `[message from {source}] {text}` for every message,
led by a stamp from `message_stamp`: `<UTC send time> #<id> ` (#20), e.g.
`2026-11-02T03:42:11Z #4f3a9c21 [message from alice] hello`. The time is the
frame's own `ts` (when the sender built it, not when it was pasted, so a
message that sat in a queue still reads as old), cut to whole seconds; the id
is the first 8 hex of its `stream_id` (the full id is still what `--reply-to`
takes). Both fields are checked against a strict pattern before use because
the sender controls them and they land in a terminal; one that does not match
is left out, and a frame with neither gets the old plain line. Delivery order
is unchanged (queue order); the stamp makes it, and staleness, visible. The
`[message from ...]` text itself is untouched, so guides already written for
live agents stay accurate. Attachment notices (`[attachment from ...]`) are not
stamped. When `source`
is an api-type participant, a second line follows:
`[reply to {source}: office send -a {source} --reply-to {stream_id} "..."]`
-- the id lives only there, not on the primary line, because
`in_reply_to` is only ever validated when the reply's destination is
api-type (see `modules/api/README.md`'s "Reply correlation" section), which
is exactly the condition that already gated this hint line before the id
existed. `record_delivered()` (`lib/reply_correlation.py`) runs on every
delivery regardless of source type, so a later `--reply-to` can be
validated against real provenance.

**Relayed inter-office messages.** The relay delivers a remote agent's message
as local source `relay` (an api-type participant) with the text prefix
`[from <office>/<agent>]`. The generic hint above would point the answer at the
local `relay`, whose API inbox keeps it and nothing crosses back (seen in the
live laba/labb run). So for source `relay` the hint is instead
`[reply to <office>/<agent>: office send --office <office> -a <agent> "..."]`,
taken from that leading header by `relayed_reply_hint`; both names are
re-validated as agent segments before they reach a line the agent reads as a
command, only the leading header counts, and a relay message without a usable
header gets no hint at all. There is no `--reply-to` in it: `send --office`
rejects that flag, and the office-sent record already routes the remote's answer
back to the sender. Hints for every other api-type source are unchanged.
The #20 stamp is written before `[message from relay]`, outside the text the
header is parsed from, so a stamped relayed message still gets its hint
(`test_the_hint_still_matches_with_the_full_time_and_id_stamp_in_front`).

**Terminal submission (`submit_text`).** Before loading a message into a
per-delivery tmux buffer, `submit_text` strips embedded/nested bracketed-paste
control sequences (`ESC[200~`, `ESC[201~`, and their 8-bit C1 equivalents
`0x9b 200~` / `0x9b 201~`) in a fixpoint loop so untrusted message text cannot
break out of bracketed paste mid-message, and trims trailing `\r`/`\n` so a
single-line message does not pick up a trailing blank line inside the TUI input
box. It pastes with `paste-buffer -b <buf> -p -r -d -t <target>` — letting tmux
apply bracketed paste only when the pane requested it (`-p`) while preserving
internal newlines raw (`-r`) — waits `PASTE_ENTER_DELAY` seconds (default `0.5`,
capped at `60.0`; under multi-agent CPU contention, async TUI input loops like
Claude Code Ink can swallow an `Enter` arriving in the same PTY read chunk as
`ESC[201~`), and sends `Enter`. Setting `PASTE_ENTER_DELAY=0` opts into a
single chained tmux invocation (`paste-buffer ... ; send-keys ... Enter`) with
no sleep. When a payload is empty after normalization (for example `""` or
`"\n"`), `submit_text` skips `load-buffer`/`paste-buffer` and sends `Enter`
directly.

## Default tmux.conf keys

`assets/tmux.conf` is the tmux config h-mesh ships (installed as `~/.tmux.conf` by
`setup.sh` / `h-mesh upgrade` via `services.tmux_conf`; a user's own file or a link
elsewhere is never touched). Prefix is `Ctrl+b`. Mouse mode is **on** by default.

| Keys | Action |
|---|---|
| `Ctrl+b m` | toggle mouse mode and show `mouse on` / `mouse off` |
| `Ctrl+b \|` / `Ctrl+b -` | split right / below, in the current path |
| `Ctrl+b z` | zoom the pane |
| `Ctrl+b .` | set the pane title |
| `Ctrl+b r` | reload `~/.tmux.conf` |
| `Ctrl+b k` / `Ctrl+b K` | kill the pane / the session |
| `Alt+Arrow` / `Ctrl+Arrow` | move between panes / resize (no prefix) |

**Copying text.** With mouse on, a drag selects in tmux's own copy mode, copies to
tmux's buffer and leaves copy mode, so nothing reaches the system clipboard.
`Ctrl+b m` turns mouse off for terminal-native select/copy/paste (press it again to
get click-between-panes, scroll and drag-resize back), and **Shift-drag** (Option-drag
on macOS) selects natively even while mouse is on. `m` replaces tmux's default
binding for marking a pane (`select-pane -m`). No OSC 52 / vi-mode copy settings are
changed.

**Moved from the repo root.** The file used to be `tmux.conf` at the repo root, so
existing installs hold `~/.tmux.conf -> <repo>/tmux.conf`, now dangling. The
installer treats a symlink whose target is exactly this repo's old root `tmux.conf`
(dangling or not, absolute or relative, through a symlinked directory) as its own and
re-points it at `assets/tmux.conf` atomically. A real file, a link anywhere else, or a
dangling link to another checkout is left alone. The container image copies `assets/`
(not a root file); nothing in the image links it into `~/.tmux.conf` itself.

## Agent guide

`write_agent_guide` (called by `create_window` on every hire/reconcile, and by
`ensure_server_and_session` for the first window) renders `generate_agents_md`
and writes it to `AGENTS.md` in the agent's directory. codex and agy read that
file; claude reads `CLAUDE.md` and, when a project has none of its own, falls
back to `AGENTS.md` (its `instructionFiles` setting, default
`claude-md-or-agents-md`).

### One file, or two (#31)

The per-agent `CLAUDE.md` is no longer written **when claude's fallback can be
positively established**. That fallback was tested by the operator on the live
office; issue #31 verified the fallback against **Claude Code 2.1.302**, which is recorded as `CLAUDE_AGENTS_MD_FLOOR`
and is the minimum version. `claude_reads_agents_md` decides, and **fails
closed**: any doubt keeps writing `CLAUDE.md` exactly as before (a guide-less
claude agent is worse than one identical extra file). It requires all of:

1. `claude --version` (5 s timeout, cached for 30 s only: a fresh container writes the guide on the installer's claude, which self-updates about a minute later) parses and is >= the floor.
2. No settings file sets a blocking override. Checked: the agent's user config
   dir (`~/.claude` or `~/.claude-<profile>`) `settings.json`, the agent's
   `<workdir>/.claude/settings.json` and `settings.local.json`, and
   `/etc/claude-code/managed-settings.json` plus `managed-settings.d/*.json`.
   `instructionFiles` must be `claude-md-or-agents-md` or
   `claude-md-and-agents-md`; the legacy `projectInstructions` must be
   `agents-fallback` or `both`. A file that exists but is unreadable, not JSON, or
   not an object also keeps the dual-write.
3. No `CLAUDE.md` in any ancestor directory of the agent's workdir (whether that
   counts as the project's "own" is unverified, so it is treated as blocking).

Decided on every guide write, so adding an override later brings `CLAUDE.md`
back on the agent's next window creation.

**Cleaning up a stale `CLAUDE.md`** (left by an older dual-writing build) never
deletes anything we cannot prove we generated. It is removed only if
byte-identical to the `AGENTS.md` that was on disk before it was overwritten
(the old dual-write wrote identical files, so this holds even if the template
has since changed) or to the newly generated guide. Anything else (including a
symlink) is left in place and logged as an `error` event, and claude will then
read it **instead of** `AGENTS.md`.

**Already-running agents.** Their window is never recreated, so the guide is not
rewritten. The reconciler therefore runs `migrate_agent_guide` once per agent per
reconciler process: when the conditions above hold and `CLAUDE.md` is
byte-identical to the `AGENTS.md` beside it, it is removed (`AGENTS.md` is not
rewritten); otherwise it is kept. Each outcome is logged as a `guide_migrated`
event. A live claude session keeps what it already loaded; the change takes effect
at its next start.

**Retry.** A sweep blocked only by claude's version (`kept: claude ...`: unavailable
or older than the floor) is not final: claude can self-update after the reconciler
started, so the agent is re-checked on every reconcile (the version probe itself
runs at most once per 30 s) and the status is logged only when it changes. Every
other outcome (foreign `CLAUDE.md`, settings override, ancestor `CLAUDE.md`, no
`AGENTS.md`) is final for the process. An agent whose window is recreated goes
back into the sweep, since its guide was just rewritten.

**Headless variant.** `generate_agents_md(..., port_type="headless")` renders
the guide for a headless agent (`modules/headless/port.py` seeds it, see its
README): it explains that the final response is delivered to the sender
automatically (so no duplicate `send`), notes per-agent context memory, and
includes a concise `## Task board` section reminding headless agents to update
or finish board state before returning since no persistent session stays open
after the turn. The default `port_type="tmux"` output is byte-identical to before.
`write_agent_guide(managed=False)` is for an operator-chosen `--cwd`: a file
there is replaced (or a duplicate `CLAUDE.md` removed) only if its full bytes
were recorded as written by h-mesh for that file name, agent and directory
(hashes under `<state>/<tenant>/guides/`, recorded before and withdrawn after a
failed write); an unrecorded identical, edited, partial or foreign file is never
touched, and a file that changed since it was read (e.g. during the claude
probe) is skipped.
In every workspace a symlink (even dangling), non-regular or unreadable
`AGENTS.md`/`CLAUDE.md` is left alone, absent files are created with
`O_EXCL|O_NOFOLLOW`, and existing ones are replaced atomically. `port_type="headless"`
skips profile, trust and statusline seeding. The default managed workspace is
always refreshed.

**What cannot be detected:** organisation/remote policy settings (not readable
from files); settings added after the last check; a claude binary replaced
under a running reconciler (the version is cached for 30 s); the agent
editing its own `.claude/settings.json`; settings passed on the command line
(h-agent only passes a capture-hook `--settings`, but that is outside this
module).

### Guide contents

`generate_agents_md` renders a lean, universal (~65–80 lines) office guide with
copy-pasteable flags and zero repo-specific instructions:

- **Identity & lead role:** `$AGENT_NAME`, `$TENANT`, `$OFFICE_TOOLS`, plus a
  short lead role sentence (`status` blocked check and a bias-to-action rule
  for the lead; `<lead> is the lead of this office` for non-lead agents).
- **Colleagues & status:** `{cmd} peers` (tmux, headless, and openshell
  colleagues) and `{cmd} status [AGENT]`.
- **Messaging:** exact flags for `{cmd} send` (`-a <name>`, `--stdin`,
  `--file PATH`, `--context <id>` for headless/openshell memory contexts), the
  single-argument + byte-count check warning, and a compact inter-office
  section (`inter_office_guide`: `{cmd} offices`,
  `{cmd} send --office <office> -a <agent> "one quoted argument"`, exit codes
  `0`/`1`/`3`, and `[message from relay] [from <office>/<agent>] …`; lead also
  gets `coop-grant`, `office-add ... --token-stdin`, `coops`, `coop-revoke`,
  `office-rm` and the token-handling warning).
- **Task board:** compact syntax for `list`, `take`,
  `done --outcome completed|passed|failed`, `note "TEXT"`, `return`, and
  `show ID`.
- **Commands & colleagues:** copy-pasteable flags for `hire` (`--cli`,
  `--port` / `--headless`, `--provider`, with `--model`/`--effort` qualified
  as headless/openshell-only and `--cwd` as headless-only), `let-go`,
  `contexts -a AGENT` / `contexts forget`, `providers` (plus lead-guide lines
  for lead-only `provider-add`/`provider-rm` and `clone-to-all REPO-URL`), and
  a pointer to `{cmd} --help` / `{cmd} <cmd> --help` instead of dumping the
  full command table into every agent's context window.
- **Universal rules:** work only in your own directory, reply via `{cmd} send`
  without looping on closing acknowledgments, never dump credential values,
  don't go silent on long-running work, and never invent a
  `@users.noreply.github.com` git email (use the configured workspace identity
  or `116771890+h-network@users.noreply.github.com`). Repo/git/CI workflow rules, hardcoded
  done-notice prose, and multi-door trust/authority essays are deliberately
  absent from the generic template.

## Fallback Git identity (#73)

`window_env` injects `GIT_CONFIG_SYSTEM` via `lib/git_identity.py` pointing at
`<state_dir>/<tenant>/git/<agent>.gitconfig` (unless `GIT_CONFIG_NOSYSTEM` is
truthy). The generated file declares `[user]` (`name = <agent>`,
`email = 116771890+h-network@users.noreply.github.com`) BEFORE `[include] path = <caller GIT_CONFIG_SYSTEM or /etc/gitconfig>`,
so `/etc/gitconfig`, human `~/.gitconfig`, repo `.git/config`, `git -c`, and
`GIT_AUTHOR_*`/`GIT_COMMITTER_*` all override it automatically, while fresh
containers commit cleanly without tempting agents to invent
`@users.noreply.github.com` addresses.

`operator_entrance` / `OPERATOR_ENTRANCE`, `enrolled_entrances`, and
`raise_on_invalid` remain backwards-compatible parameters on
`generate_agents_md` and keep their validation side effects only: an enrolled
mismatch raises `ValueError` when `raise_on_invalid=True` (which
`write_agent_guide` logs as an `error` event and then regenerates), and an
unverifiable entrance logs a `warning`.

⚠ A guide is only (re)written when a window is created. Agents that are already
running keep their old `AGENTS.md`/`CLAUDE.md` text until their window is next
created (hire, or the reconciler recreating a missing window).

## Session history & grok parity

`has_session_history` detects an agent's prior on-disk CLI session (claude:
`~/.claude[-ACCOUNT]/projects/<cwd>/*.jsonl`; codex: `rollout-*.jsonl` whose
`session_meta` cwd matches; agy: lines of the shared `history.jsonl` whose
`workspace` matches). `purge_session_history` is its deleting twin, used by
`office purge`; see `modules/office/README.md` for the safety contract (it does
not know about liveness, so the caller must refuse an enrolled agent). It
validates the account name, requires an absolute normalised cwd, never follows
symlinks, and rewrites agy's shared file atomically instead of deleting it.

**Grok Build (`grok`) in tmux:**

- `start_agent_command("grok", resume=True, model=...)` emits
  `["h-agent", "grok", "--continue", ...]` (matching `h-agent`'s verified
  `--continue` / `--model` support for Grok Build).
- `has_session_history` accepts `"grok"` and returns `False` directly (read-only,
  without running purge checks); `purge_session_history` accepts `"grok"`, enforces
  its normal `profile` and `cwd` validation, and returns `0` — because Grok Build
  has no verified on-disk per-workspace session history path in `h-agent`/`h-mesh`.
- `grok` is deliberately excluded from `VERIFIABLE_CLIS` in `modules/tmux/port.py`
  because Grok Build writes no verified on-disk session transcript to tail;
  excluding it prevents tmux `grok` deliveries from generating false
  `delivery_unverified` / `blocked` markers. Headless and OpenShell `grok`
  agents do not depend on tmux transcript tailing (they report structured
  completion and usage directly from `h-agent run --json`).

## Context monitor and opt-in clean rollover (`context_monitor.py`)

`modules/tmux/context_monitor.py` adds read-only session context telemetry and
optional clean rollover for interactive `tmux` agents without ever touching
provider `/compact` or modifying Claude's `statusLine` / CLI config:

- **Read-only probe (`probe_session_context`):** runs
  `h-agent session info <cli> --cwd <cwd> [--account <account>] [--pid <pid>] --json`
  with a bounded timeout and strict field validation (`session_id`, positive int
  `context_tokens`, boolean `estimated`, `observed_at`, optional non-negative int
  `step_index`). Non-zero exits (e.g. older `h-agent`), timeouts, malformed JSON,
  or `reason` in `{not_found, ambiguous, unavailable}` degrade cleanly to `None`.
- **Redis snapshot & stale-poll fencing:** latest valid reading is stored under
  `prefix(pod, tenant, agent, "context")` (24 h TTL), deduplicating unchanged
  `(session_id, observed_at, step_index)` polls and exposed on `GET /agents` and
  `GET /agents/{agent}` via `read_agent_context`. `ContextMonitor` fences writes
  against retirement/rehire/pane swaps (verifying enrollment, `incarnation`, and
  unique `pane_id`/`pane_pid` before writing), and `StopAgent` clears `context`,
  `tmux.fresh-session`, and `tmux.rolled-session` on retirement.
- **Directory-fd symlink-pinned transcript extractor (`extract_session_exchanges`):**
  walks every directory component with `O_RDONLY | O_DIRECTORY | O_NOFOLLOW`
  before opening the leaf with `O_NOFOLLOW | O_NONBLOCK`, `S_ISREG`, and an
  8 MiB bound (rejecting non-absolute `cwd` and unsafe `profile` values):
  - Claude: `<claude-config>/projects/<slug>/<session_id>.jsonl` (`[^A-Za-z0-9]`
    replaced with `-`, >200-char prefix handling, verifying `cwd` & `sessionId`).
  - Codex: `<codex-config>/sessions/**/rollout-*-<session_id>.jsonl` (rejecting
    ambiguous matches, verifying bounded first-line `session_meta` `cwd`, `id`,
    and `source == "cli"` on the same opened fd before tail-seeking, and
    skipping initial `# AGENTS.md` bootstrap prompts).
  - `agy`: `~/.gemini/antigravity-cli/brain/<session_id>/.system_generated/logs/transcript.jsonl`
    (reading `created_at` timestamps).
  - `grok`: returns `[]` cleanly.
- **Opt-in two-stage rollover (`TMUX_ROLLOVER_TOKENS`):** disabled by default
  (monitoring only unless set to an integer `>= 1000`). Never triggers while
  `paused`, non-`idle` (`working`/`unknown`), or while ingress messages are
  queued:
  - **Soft watermark (`int(cap * 0.75)`):** eligible when `idle`, ingress empty,
    and either no open `doing` ticket (clean post-`done` boundary) or idle for
    `>= TMUX_ROLLOVER_SOFT_IDLE_SECONDS` (default `120`).
  - **Hard watermark (`cap`):** eligible as soon as `idle` and ingress empty.
- **Safe rollover sequence:** deduplicates by `session_id`
  (`tmux.rolled-session`, 24 h TTL), resolves one unambiguous `#{pane_id}` and
  positive `#{pane_pid}` for the agent (aborting if missing or ambiguous),
  aborts without respawning if no exchanges can be extracted (e.g. `grok`) or if
  synchronous indexing via `MemoryClient.call("index", ...)` does not strictly
  confirm non-retryable `indexed: true` / `duplicate` (`source_id` is a
  tail-invariant SHA-256 hash over full `session_id`, absolute file byte
  offsets, and full untruncated turn text), runs the PID re-probe and builds the
  command and bounded handoff message under `delivery_lock`, then re-verifies
  pane identity and fresh presence and atomically validates enrollment/
  port_type/incarnation/CLI/profile/not-paused/empty-ingress/idle/eligibility in
  ONE Lua script that publishes `tmux.fresh-session` (1 h TTL) and
  `tmux.rolled-session` (unwinding only owned markers on pre-respawn error or
  shutdown), respawns the exact pane via `tmux respawn-pane -k -t <pane_id>`
  (`resume=False`), and admits the handoff message under the same
  `delivery_lock` using configured `INGRESS_MAX`.
- **`tmux/reconciler.py` integration:** while `tmux.fresh-session` is set (or
  fails closed on a Redis error reading it), missing-window launches pass
  `resume=False` (ignoring prior session history). Once `context_monitor`
  observes a new `session_id` different from the rolled-over one, it atomically
  deletes `tmux.fresh-session`.
