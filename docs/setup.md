# Setup & Host Installation

Detailed reference for bootstrapping `h-mesh` on a bare host, configuring vendor models, local providers, agent modes (`tmux`, `headless`, `openshell`), and manual Python/development installation. For Docker deployment, see [`docs/container.md`](container.md).

## Quick install (`install.sh`)

On a fresh host, one command clones `h-mesh` and hands off straight to `setup.sh`:

```bash
curl -fsSL https://raw.githubusercontent.com/h-network/h-mesh/main/install.sh | sh
```

It clones into `~/.local/share/h-mesh` by default (`H_MESH_INSTALL_DIR` to choose another location), or updates an existing checkout there if one already exists. That's a hidden, machine-managed location on purpose -- `~/h-mesh` itself is reserved for agent working directories (see `setup.sh`'s wizard), not the source checkout. Extra arguments pass straight through to `setup.sh` -- e.g. to skip the wizard:

```bash
curl -fsSL https://raw.githubusercontent.com/h-network/h-mesh/main/install.sh \
  | sh -s -- --pod mypod --tenant mytenant --non-interactive
```

## Bootstrap script (`setup.sh`)

Cloning it yourself first works exactly the same way:

```bash
git clone https://github.com/h-network/h-mesh.git
cd h-mesh
./setup.sh
```

`./setup.sh` bootstraps a fresh host or pod (already have a checkout? this is what `install.sh` above hands off to). At a real terminal it first offers container or host installation, defaulting to container; press Enter for container or type `host` for the host path. `--host` skips that picker and opens the interactive host wizard: pod/tenant name, how many agents and their names (`architect` is agent #1 by default), which agent is the office lead (`Office lead`, defaulting to agent #1 and validated as a member of `AGENTS`), which CLI each runs (claude/codex/agy/grok), how agents are hired (`tmux`, `headless` or `openshell` -- a default plus per-agent exceptions, with a reasoning effort for non-tmux agents), account setup if more than one credential is needed, optional vendor-model choice (a default and per-agent exceptions), optional local model provider config (endpoint URL and model id, verified with a real probe against the endpoint before it's accepted), optional Telegram bot config (bot token, chat ID, classic or headless AG-UI mode via `TELEGRAM_MODE=headless`, and spoken voice replies in classic mode), and an optional "expose the API / inter-office door beyond this host?" prompt (bind address, port, TLS certificate and key -- on a rerun a blank answer keeps the current ones and `none` removes TLS -- or an explicit plaintext consent). A blank answer to the prompt itself changes nothing: whatever exposure an earlier run saved stays as it was (not necessarily loopback). It writes, and exports to the daemons that same run starts, the `API_BIND`/`API_PORT`/`API_TLS_*`/`H_MESH_ALLOW_PLAINTEXT` settings the API already reads; declining plaintext withdraws an earlier consent. `H_MESH_ALLOW_PLAINTEXT` is not API-only: it also relaxes the TLS requirement for the session and relay doors. The summary table shows each agent's `AGENT / CLI / MODE / ACCOUNT`, the configured `Office lead:`, and an `API:` line next to the Telegram one, showing the values the daemons actually start with (a caller's own `API_BIND`/`API_PORT` are reported but never saved). Re-running it never silently wipes a prior answer -- blank at a prompt keeps whatever's already there.

Piped, scripted, or passed `--non-interactive`, it defaults to host unless `--container` or `H_MESH_INSTALL_MODE=container` selects container explicitly. It never prompts -- flags, environment, and whatever's already been configured for that tenant are all it uses. Pass `--lead <name>` or set `OFFICE_LEAD=<name>` to choose which member of `AGENTS` is the office lead (precedence: `--lead` > `OFFICE_LEAD` env > persisted value > first agent in `AGENTS`; unknown or reserved names like `host`, `api`, `all`, `relay`, `telegram`, `watchdog`, `audit`, `docs` fail closed before anything is persisted). `setup.sh` always hires `OFFICE_LEAD` first so it claims the office lead role regardless of its position in `AGENTS` or its port mode (`tmux`, `headless`, or `openshell`). Per-agent exceptions (`AGENT_CLIS`, `AGENT_MODELS`, `AGENT_PORTS`, `AGENT_EFFORTS`, `AGENT_PROFILES`, `AGENT_PROVIDERS`) are each set as a comma-separated list of `agent=value` pairs, e.g. `AGENT_CLIS=worker1=codex,worker2=agy` -- exactly one `=` per pair, agent name on the left. A malformed entry (wrong separator, a missing value) is a hard error, not a silently-ignored one: this matters most for `AGENT_PROVIDERS`, since an agent with no override that `setup.sh` recognizes runs against the real vendor API, not the local provider you configured for it -- a typo there is real spend, not just a wrong setting. A provider can also be registered with no agent bound to it (`AGENT_PROVIDERS=none` clears earlier bindings; in the host wizard a blank "Which agents use it?" does the same): set `PROVIDER_LOCAL_URL` and `PROVIDER_LOCAL_MODEL` and leave `AGENT_PROVIDERS` empty; `PROVIDER_NAME`, `PROVIDER_<NAME>_URL/_MODEL/_TOKEN` are persisted and the operator binds agents or adds more providers later with `h-mesh provider-add`. Either way it also:

- verifies/auto-installs system dependencies (`redis-server`, `python3-venv`, and `h-agent` itself via its own installer) -- skip with `--skip-deps`. An `h-agent` already on `PATH` is checked: `h-agent --help` must exit 0 and show the `h-agent run` usage and `grok`; an older one triggers the installer (upgrade) rather than being skipped. If the installer exits nonzero after placing `h-agent`, or `h-agent` still lacks `run`/`grok` afterwards, setup warns and continues (only a missing `h-agent` is fatal)
- installs `h-mesh` into a venv and persists that venv's `bin` dir on `PATH` (via `~/.bashrc` and `~/.profile`, so it's on `PATH` for every future shell/pane, not just the one running `setup.sh`)
- installs `h-mesh`'s default `~/.tmux.conf` (mouse mode, status bar, pane borders -- the same UX the container base image otherwise bakes in, for a bare host that has none; never overwrites an existing `~/.tmux.conf`). It is a symlink to `assets/tmux.conf`; an install from before that file moved out of the repo root has a dangling link to the old path, which `setup.sh` and `h-mesh upgrade` re-point (and nothing else). Keys: see [the tmux module README](../h-app/modules/tmux/README.md#default-tmuxconf-keys)
- installs a context-usage statusline (a progress bar showing how full the model's context window is) for the default account's claude config; profiled accounts get it too, at hire time, since that account's config dir doesn't exist until then. codex/agy agents are untouched -- they have their own statusline mechanisms, or none
- seeds the registry's fixed lifecycle participants (`host` -> office, `api` -> api) for the given pod/tenant
- starts the `h-mesh-switch`, `h-mesh-tmux-reconciler` and `h-mesh-watchdog` daemons (always-on -- watchdog needs no credentials, and every multi-agent office wants presence sampling and stall/silence alerting from the first hire on). Setup generates a random `API_TOKEN` once and starts the REST API even without Telegram, for example for inter-office cooperation. Setting `WEB_MODE=hui` additionally starts the isolated `web_hui` launcher (`h_ui.surfaces.web`, bound to loopback `H_UI_WEB_BIND`, default `127.0.0.1:8787`, publishing a private `0600` single-use 120 s launch link readable with `h-mesh web --link` or rotated with `h-mesh web --reissue`, which restarts `web_hui` and ends existing browser sessions while open sessions otherwise survive link expiry; set `API_INTERNAL_HTTP_PORT` to run a second loopback-only `127.0.0.1` plain-HTTP API listener alongside TLS with `/api/v1/pair` disabled; pass `WEB_MODE=off` to stop `web_hui` and clear persisted `WEB_MODE`, `H_UI_WEB_BIND`, `H_UI_WEB_OFFICE_LEAD`, and `WEB_BACKEND_URL` — clearing `H_UI_PATH` too unless `TELEGRAM_MODE=hui` is active; optional UI surfaces (`web_hui`, `telegram_hui`, `telegram_bot`, `telegram_headless`) are non-fatal on startup so a misconfigured UI surface degrades with a warning without tearing down core office daemons; see [`h-app/services/README.md`](../h-app/services/README.md)). Configuring both `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` enables the REST API and Telegram daemons too: classic mode (`TELEGRAM_MODE=classic` or unset) starts `api`, `telegram_bot`, and `session` (to back `/watch`), opt-in headless mode (`TELEGRAM_MODE=headless`) starts `api` and `telegram_headless` only (skipping `telegram_bot`, `session`, and voice replies), and opt-in `TELEGRAM_MODE=hui` starts `api` and `telegram_hui` (preserving valid optional `hui` keys — `TELEGRAM_VOICE_HELPER`, `TELEGRAM_VOICE_DIR`, `H_UI_OFFICE_PARTICIPANT`, `NO_ALERT_PUSH`, `TELEGRAM_API_BASE`, plus `WEB_MODE`, `H_UI_WEB_BIND`, `H_UI_PATH`, `H_UI_WEB_OFFICE_LEAD`, `WEB_BACKEND_URL`, `API_INTERNAL_HTTP_PORT` — across tenant-env rewrites and dropping invalid ones with a warning; see [`h-app/services/README.md`](../h-app/services/README.md)). Passing `TELEGRAM_MODE=off` clears persisted Telegram settings and disables all Telegram daemons while keeping `API_TOKEN` and unrelated settings intact. There is no separate "enable the API" question. The API alone starts neither Telegram nor session; existing bind/TLS validation still applies to the API. All duplicate-safe: a re-run against an already-running install restarts nothing that's already up, and a daemon disabled since a previous run gets stopped, not orphaned
- hires every agent from the wizard's roster that isn't already running

The always-on [inter-office reply relay](../h-app/modules/interoffice/README.md) stays idle until the lead records a remote office. It then reads that office's reply stream with the cooperation token and admits replies locally as `relay`. It checkpoints after admission; a crash before checkpoint can duplicate a reply. For a complete step-by-step walk-through of setting up, pairing, verifying, and troubleshooting two offices over HTTPS or plaintext lab HTTP, see the [Inter-Office Communication Guide](inter-office.md).

```bash
./setup.sh                          # interactive picker, container by default
./setup.sh --host                   # interactive host wizard
./setup.sh --pod mypod --tenant mytenant --non-interactive   # scripted, no prompts
```

Run `./setup.sh --help` for the full set of flags (Redis URL, tmux session name and socket, an existing venv, `--skip-install`, `--skip-deps`, `--no-daemons`, `--non-interactive`, etc.). Daemon logs and PID files are written under `$H_MESH_RUN_DIR` (default `~/.h-mesh/run/<tenant>`).

A host that never used the wizard (flags only, no roster ever configured) keeps manual-hire behavior:

```bash
export AGENT_NAME=host POD=mypod TENANT=mytenant
h-mesh hire <agent-name>
```

Hiring starts a fresh CLI session by default, even when that agent name has local session history. Pass `--resume` to opt into restoring prior history. To delete a retired agent's saved history for good, use `h-mesh purge <agent> --cli <claude|codex|agy|grok> [--profile <account>] --confirm <agent>` (refused while the agent is still enrolled; see [`h-app/modules/office/README.md`](../h-app/modules/office/README.md)).

From an operator shell outside the office, use `h-mesh run scratch` or `h-mesh run monitor -- top`. These open non-addressable tmux windows, separate from agents: messages are never pasted into them. Commands run once and retain their exited output; close the window manually when finished. See [raw process windows](../h-app/modules/office/README.md) for working-directory selection and lifecycle details.

## Optional vendor models

The host wizard accepts a free-text default model and per-agent model exceptions. Hints depend on the chosen CLI; they are examples, not a list of allowed IDs. Leave the model unconfigured to keep each CLI's own default. On a rerun, blank keeps a saved choice; changing the default preserves agents whose model differed from the previous default.

The same settings work without prompts:

```bash
AGENTS=architect,worker DEFAULT_MODEL=sonnet AGENT_MODELS=worker=opus \
  ./setup.sh --host --non-interactive
```

`DEFAULT_MODEL` and `AGENT_MODELS` are saved with the tenant configuration. Model IDs retain their spelling and may not contain whitespace or commas. They are not probed: an unavailable or incompatible vendor ID is reported by the CLI at launch. Claude and agy receive `--model <id>`; Codex receives a quoted `-c model="<id>"` override, including when resuming. Local-provider agents use `PROVIDER_<NAME>_MODEL` instead and receive no vendor-model flag. Settings are loaded when the reconciler starts and apply to subsequent launches; changing them does not switch an already-running CLI session.

## Agent mode, effort and OpenShell

`DEFAULT_PORT` (`tmux`, `headless` or `openshell`; default `tmux`) chooses how the roster is hired, and `AGENT_PORTS=agent=mode,...` overrides it per agent. `DEFAULT_EFFORT` / `AGENT_EFFORTS` set an optional reasoning effort the same way (free text without whitespace or commas, like a model ID). An unknown mode, a malformed pair, or an effort with whitespace or commas is a hard error and nothing is saved. The interactive wizard asks `Default agent mode (tmux/headless/openshell) [tmux]:` right after the default CLI (blank keeps the saved or `tmux` value), and, for an agent you customise, its mode and (for a non-tmux agent) its effort.

Roster hires pass `--port <mode>` for non-tmux agents. Only `headless` and `openshell` agents also get `--model` (omitted for an agent on a local provider, whose model wins) and `--effort`; `office hire` rejects both on a `tmux` agent, so they are never passed there. Agents already registered as `headless` or `openshell` are skipped on a rerun, like running tmux agents.

`OPENSHELL_GATEWAY_ENDPOINT` and `OPENSHELL_SANDBOX_IMAGE` are saved when set in the environment or the tenant config; the interactive wizard asks for them only when the default mode or some agent's mode is `openshell`. The gateway bearer token (`OPENSHELL_GATEWAY_BEARER_TOKEN`) and TLS settings are never prompted for or printed; they are carried across a setup rerun.

```bash
AGENTS=architect,worker OFFICE_LEAD=architect DEFAULT_CLI=grok DEFAULT_PORT=headless DEFAULT_EFFORT=medium \
  AGENT_PORTS=worker=openshell OPENSHELL_GATEWAY_ENDPOINT=gw.example:8443 \
  ./setup.sh --host --non-interactive
```

### What `lead` means for a `headless` or `openshell` agent

The office lead is no longer restricted to `tmux` agents — the first enrolled colleague of any mode (`tmux`, `headless`, or `openshell`) claims the office lead role, and `OFFICE_LEAD` / `--lead` guarantees your chosen agent is hired first. For a `headless` or `openshell` lead, `lead` provides:

- **Watchdog escalation target:** stall, silence, and stuck-delivery alerts are delivered to the lead's ingress queue (starting a turn on demand in its default rolling `"office"` context).
- **API visibility & retire protection:** surfaced on `GET /agents` as top-level `"lead"` and `agent_details[].lead: true` (for UI badges such as `h-ui`), with the same lead retire protection as a `tmux` lead.
- **Lead-only `h-mesh-agent` commands:** the lead retains access to the full lead-only command set (`hire`, `let-go`, `pause`, `resume`, `switch-port`, `forget-memory --scope office`, inter-office commands, etc.).
- **No persistent tmux pane:** unlike a `tmux` lead, a `headless` or `openshell` lead runs one `h-agent run` per incoming message with no persistent terminal session to attach to.
- **Live-swappable anytime:** promote or demote the lead between `tmux` and `headless` at runtime without retiring or losing its lead role via `h-mesh switch-port <lead> --port tmux|headless` or `POST /agents/{agent}/port`.

Restart the office daemons to reload settings after changing them on a rerun.

## Headless agents and memory

Not every agent needs a persistent terminal session. A `headless`-type agent (see [`h-app/modules/headless/README.md`](../h-app/modules/headless/README.md)) runs one `h-agent run` process per message instead of hosting a live CLI pane -- no persistent vendor session, the opener sends the reply itself. Hire one with `h-mesh hire --headless`.

A `Message` payload's `context` field names a hot-tier, TTL-evicted conversation ([`h-app/lib/chat_memory.py`](../h-app/lib/chat_memory.py)) -- the same `context` on a later message recalls that thread's recent turns, while omitting `context` uses the agent's default rolling `"office"` context (so peer, lead, and watchdog messages stay in one continuing conversation):

```bash
h-mesh send -a AGENT --context bgp-65001 "..."   # threads into a separate named context
h-mesh send -a AGENT "..."                        # uses the default rolling "office" context
h-mesh contexts -a AGENT                          # list AGENT's live contexts
```

The same discovery is reachable externally at `GET /agents/{agent}/contexts` (see [`h-app/modules/api/README.md`](../h-app/modules/api/README.md)). Long-term/semantic memory -- what, if anything, happens once a context's TTL elapses -- is deliberately out of scope today; see `lib/chat_memory.py`'s own module docstring.

## Manual Python & developer installation

`h-mesh` is installed from the repository root. An editable install is useful for development; a regular install uses the same package metadata for production:

```bash
python -m venv .venv
.venv/bin/python -m pip install -e .
```

Contributors running the test suite should install the test extra with `.venv/bin/python -m pip install -e '.[test]'`.

After activating the project virtual environment, run the complete suite with the canonical runner. The runner resolves the repository root itself, so the command works from any working directory:

```bash
python -m tools.run_tests
```

The configured test path covers the entire `h-app` source tree, including tests colocated under `clients/web`. The runner checks collection against the reviewed node list `h-app/tools/test_nodeids.txt` and reports every `added` or `missing` node, so adding, removing or renaming a test means updating that file in the same change (see [`docs/ci.md`](ci.md)). Passing an explicit path such as `pytest tests/` overrides configured discovery and intentionally runs only the selected subtree; do not use a narrowed path as evidence that the complete suite passes.

Use an isolated environment when developing or validating an install. In particular, do not install `h-mesh` into an environment that provides another application's live commands; keeping prefixes separate prevents either application from replacing the other's executables.

The install makes the top-level `core`, `lib`, `modules`, and `services` packages importable independently of the current working directory. It also provides these process entry points:

- `h-mesh-switch` — the core switch daemon
- `h-mesh-api` — the REST API daemon
- `h-mesh-openshell-port AGENT` — direct OpenShell delivery-port invocation
- `h-mesh-session` — the tmux control-mode session daemon
- `h-mesh-tmux-reconciler` — the tmux registry reconciler daemon
- `h-mesh-memory-indexer` — the shared vector-memory indexer daemon (also `h-mesh memory-indexer`; `h-mesh start` runs it only when the `[memory]` extra, a verified model and Redis 8 Vector Sets are present)
- `h-mesh-watchdog` — the delivery and presence watchdog daemon
- `h-mesh-tmux-port AGENT` — direct tmux delivery-port invocation
- `h-mesh` — the operator CLI & unified command dispatcher (`h-mesh start`, `h-mesh upgrade`, `h-mesh hire`, `h-mesh cluster-add`, `h-mesh clusters`, `h-mesh audit`, ...)
- `h-mesh-agent` — the role-gated agent CLI (`$OFFICE_TOOLS` inside agent windows: 17 colleague commands, or 30 for the registered lead)
- `h-mesh-headless-port AGENT` — direct headless delivery-port invocation
- `h-mesh-pair` — host-side QR device pairing CLI (also `h-mesh pair`; see [`docs/pairing.md`](pairing.md))
- `h-mesh-web` — host-side `WEB_MODE=hui` launch-link CLI (`h-mesh web --link` / `--reissue`; for containerized offices, use `./container/bootstrap.sh --web`; see [`h-app/services/README.md`](../h-app/services/README.md) and [`docs/container.md`](container.md))
- `h-mesh-clone-to-all` — the standalone clone-to-all compatibility command
- `h-mesh-upgrade` — pull, reinstall, and cleanly restart the daemons `setup.sh` started
- `h-mesh-start` — start those same daemons if not already running, without pulling or reinstalling

The `h-mesh-` prefix is intentional: `h-mesh` can share an installation prefix with another application without replacing its live `office` executable. Each process reads its deployment configuration from environment variables; the module READMEs document the required variables and external services.
