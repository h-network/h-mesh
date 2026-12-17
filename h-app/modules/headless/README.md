# headless module

The delivery port for agents whose `port_type` is `headless`. Each `Message`
runs exactly one `h-agent run <cli> --json -` process and the opener sends the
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
- The child environment is this process's environment plus `AGENT_NAME`, the
  profile's `CLAUDE_CONFIG_DIR`/`CODEX_HOME`/token (`lib/profile_env.py`),
  `AGENT_PROVIDER_*`, and `AGENT_SKIP_PERMISSIONS` / `AGENT_CLAUDE_TOOLS` only
  when configured (`""` for tools is a real value, not "unset"). This
  process's own `os.environ` is never modified.

## Memory

A `Message` without `context` is a genuine one-off: plain-text stdin, no memory
read or write. With `context` (validated before anything runs; invalid ->
dead letter), the port reads `ChatMemory.read_turns`, sends them as strict
user/assistant pairs with `--input-format json` (no `ts`, `completed_at` in UTC,
orphan turns dropped), and after a run that exits 0 with `status: completed`
and a string `response` commits the raw `(text, response)` with
`ChatMemory.commit_exchange(..., stream_id=...)`, so a replay of the same
`stream_id` writes nothing. A failed or cancelled run commits nothing and
dead-letters the envelope. `--session` is never used. `ListContexts` replies
with the agent's live contexts.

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
office), so any `h-mesh-office` command it runs addresses exactly this agent,
`OFFICE_TOOLS`: the caller's value when it is set and not blank (whitespace
only counts as blank), else `h-mesh-office`, and `GIT_CONFIG_SYSTEM` from
`lib/git_identity.py` (pointing to `<state_dir>/<tenant>/git/<agent>.gitconfig`
unless `GIT_CONFIG_NOSYSTEM` is truthy), giving unconfigured workspaces a
lowest-precedence `<agent>` / `116771890+h-network@users.noreply.github.com` fallback without
overriding `/etc/gitconfig`, `~/.gitconfig`, repo `.git/config`, or
`GIT_AUTHOR_*`/`GIT_COMMITTER_*`. This process's own `os.environ` is never modified.

Troubleshooting a child that cannot reach the office: first tell an absent
installation from a missing `PATH` entry. A failed `command -v h-mesh-office`
alone cannot show absence (it only searches the shell's own `PATH`), so check
the venv executable directly -- `ls -l <venv>/bin/h-mesh-office` -- and the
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
