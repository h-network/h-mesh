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
  tenant's `PROVIDER_<NAME>_URL/TOKEN/MODEL/SMALL_MODEL` are handed over as
  `AGENT_PROVIDER_*` and the local model wins. A named provider without a
  `PROVIDER_<NAME>_URL` dead-letters before spawning (it never silently falls
  back to the vendor).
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

## Usage

Any run that reports `usage` appends a raw record (usage, `usage_is_incomplete`,
run id, provider, model, duration, status) to `headless.usage` (newest first,
capped at 500) on every outcome, including failures; `office usage` shows
these as unpriced native counters (see `modules/office/README.md`).
