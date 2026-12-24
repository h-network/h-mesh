# Container Deployment

`container/Dockerfile`, `container/compose.yaml`, and the optional `container/compose.ports.yaml` overlay are the supported way to run `h-mesh` entirely in Docker -- one container per office (pod/tenant), nothing assumed to exist outside the image. The container's `entrypoint.sh` starts Redis (loopback-only, AOF-persisted under a state volume) and then calls `setup.sh --non-interactive` -- the roster, hire, and daemon-start steps are the exact same ones documented in [`docs/setup.md`](setup.md), not a separate implementation.

```bash
./setup.sh --container                          # interactive wizard, at a terminal
./setup.sh --container --non-interactive        # scripted, flags/env only (or H_MESH_INSTALL_MODE=container ./setup.sh)
```

## Bootstrap wizard (`container/bootstrap.sh`)

At a real terminal with no `--host`/`--container` flag, `./setup.sh` asks which you want before anything else, with container as the default. Selecting container or passing `--container` hands off entirely to `container/bootstrap.sh`, a smaller wizard (same banner as the host wizard) that collects `POD`/`TENANT`/`AGENTS`, the office lead `OFFICE_LEAD` (defaulting to the first agent in `AGENTS`, validated as a member of `AGENTS`), `DEFAULT_CLI` (`claude`/`codex`/`agy`/`grok`), the default agent mode `DEFAULT_PORT` (`tmux`/`headless`/`openshell`), the explicit mode for `$OFFICE_LEAD` (merging any non-default choice into `AGENT_PORTS` and clearing a redundant lead entry when it matches `DEFAULT_PORT`; whenever `DEFAULT_PORT=openshell` or any `AGENT_PORTS` entry uses `openshell`, it also asks for `OPENSHELL_GATEWAY_ENDPOINT` and `OPENSHELL_SANDBOX_IMAGE`), an optional shared `h-mesh` office network choice (`1` none, `2` create a new office network, or `3` join an existing office network), whether to publish the API/session ports (and which host ports to use), one or more Claude account names, and each account's OAuth token (blank to log in interactively later -- see [Finding and attaching a running office's tmux session](#finding-and-attaching-a-running-offices-tmux-session) below), an optional local OpenAI-compatible model provider (`PROVIDER_LOCAL_URL`, `PROVIDER_LOCAL_MODEL`, which agents use it via `AGENT_PROVIDERS`, and optional `PROVIDER_LOCAL_TOKEN`), and optional Telegram bot config.

It writes these settings to `offices/<pod>/<tenant>/.env` (alongside an optional `compose.network.yaml`, a regenerated `SUMMARY.md`, and executable `attach.sh` and `login.sh` helpers, none of which contain secret values), and runs `docker compose up --build`. Whenever the API is reachable outside the container (via published host ports or a shared office network), the interactive wizard requires a TLS-or-plaintext choice for the API, including when Telegram is declined. When no office network is joined and no host ports are published, nothing outside the container can reach the API, so the wizard skips the TLS/plaintext prompt and keeps the API loopback-only inside the container. Run `./container/bootstrap.sh --help` for its full flag/env surface.

## Shared office network

`container/bootstrap.sh` can attach offices on the same Docker host to a labelled `h-mesh` Docker network (`io.h-mesh.office-network=1`) for same-host inter-office communication without publishing host ports:

- **Interactive picker:** Offers `(1) none` (default on a fresh office), `(2) create a new office network`, or `(3) join an existing office network`. The picker lists **only** Docker networks carrying the label `io.h-mesh.office-network=1` (filtered by label, never by name, so `bridge` or unrelated Docker networks are never shown or joined; when joining, it defaults to the only labelled network when there is just one, and has no default when multiple exist).
- **Non-interactive flag/env:** `--office-network <name>` (or `H_MESH_OFFICE_NETWORK=<name>`) creates `<name>` with label `io.h-mesh.office-network=1` if missing, or joins it if it already carries that label. If a network named `<name>` already exists without `io.h-mesh.office-network=1`, `bootstrap.sh` refuses before starting Compose.
- **Stable DNS alias (`<pod>-<tenant>`):** The container joins the office network with the alias `<pod>-<tenant>` (validated as a legal RFC 1123 DNS label), so sibling offices on the same office network reach its API at `http://<pod>-<tenant>:8080` (or `https://<pod>-<tenant>:8080`) without publishing any ports on the host.
- **Pairing by name:** on a shared office network the operator/lead registers the peer with `h-mesh office-add <pod>-<tenant> --token-stdin` and no url; see [Inter-Office Communication Guide](inter-office.md).
- **Host port publishing default:** When an office network is chosen, host port publishing defaults to **no** (`H_MESH_BIND_PORTS=0`); pass `--bind-ports` (or answer `y` interactively) to also publish host ports.
- **Persistence and idempotent reruns:** `bootstrap.sh` records `H_MESH_OFFICE_NETWORK` and `H_MESH_OFFICE_ALIAS` in `offices/<pod>/<tenant>/.env` and `SUMMARY.md`, and writes `offices/<pod>/<tenant>/compose.network.yaml` next to `.env` (included in `SUMMARY.md` and `attach.sh` Compose commands so the network attachment survives container recreates and manual `docker compose up`). Rerunning `./container/bootstrap.sh --pod <pod> --tenant <tenant>` is idempotent and keeps the office on its configured network unless `--no-office-network` (or interactive choice `1`) is explicitly given. Existing offices without `H_MESH_OFFICE_NETWORK` keep working unchanged.

## One office, one directory, one explicit Compose project

Docker Compose's own project-name default is the *containing folder's* name (`container`), identical for every checkout of this repo regardless of pod/tenant -- two offices sharing a host, or even two checkouts of the same repo, collide on that default, and one `docker compose up` silently recreates the other's live office. `bootstrap.sh` always resolves an office to `offices/<pod>/<tenant>/.env` and always passes `docker compose -p h-mesh-<pod>-<tenant>` explicitly, so multiple offices are isolated by construction. The container itself is named `h-mesh-<pod>-<tenant>` (e.g. `h-mesh-lab-ops`, not Compose's default `h-mesh-lab-ops-h-mesh-1`), so `docker exec h-mesh-lab-ops ...` works; set `H_MESH_CONTAINER_NAME` in the office `.env` to override it. The project name, service name (`h-mesh`) and volumes are unchanged. `offices/` is gitignored -- it holds live credentials (`CLAUDE_OAUTH_TOKEN_<PROFILE>`, `API_TOKEN`, etc.), the same as `container/.env` (kept as a single-office convenience default) always was.

Without an office network, port publishing defaults to yes, with `API_PORT=8080` and `SESSION_PORT=8081`, preserving single-office behavior. The wizard warns if a selected port appears in a sibling office's `.env` or is already listening locally; choose distinct ports for multiple offices, or decline publishing when an office only needs in-container access. Scripted callers can use `--bind-ports`/`--no-bind-ports`, `--api-port`, and `--session-port` (or `H_MESH_BIND_PORTS`, `API_PORT`, and `SESSION_PORT`). An older office without `H_MESH_BIND_PORTS` is treated as bound for backward compatibility.

For direct/manual Compose use, `compose.yaml` intentionally publishes no ports on its own. Add the overlay when host access is wanted:

```bash
docker compose -p h-mesh-POD-TENANT \
  -f container/compose.yaml -f container/compose.ports.yaml \
  --env-file offices/POD/TENANT/.env up -d --build
```

## Finding and attaching a running office's tmux session

Every bootstrap run writes executable `offices/<pod>/<tenant>/attach.sh` and `offices/<pod>/<tenant>/login.sh` helpers (using absolute paths so they work from any directory) and a regenerated `offices/<pod>/<tenant>/SUMMARY.md` (recording the deployed pod, tenant, agents, default CLI, account names, published ports, Telegram on/off and classic vs headless mode, TLS vs plaintext mode, Compose project name, and the exact commands to attach, log in to vendor CLIs, stop, start, tail logs, and upgrade -- with no OAuth tokens, bot tokens, or chat IDs written to any of those files). You can also run `./container/bootstrap.sh --pod POD --tenant TENANT --attach` (defaults: `default`/`default`) to attach directly in one step -- it resolves the same office identity `bootstrap.sh` always does, then runs `docker compose exec` into the container and `tmux attach`s there. Every `up`/`--attach` run also prints the exact one-liner for the office it just resolved (including the equivalent plain `docker compose ... exec ... tmux attach ...` form). The tmux session name is always the tenant name (`$TENANT`), inside the container's own `$HOME/.h-mesh/tmux` socket directory -- not the host's tmux, and not guessable from a bare `tmux attach` run outside the container.

## Post-setup provider login (`login.sh`)

When you leave OAuth tokens blank during bootstrap or want to authenticate `claude`, `codex`, `grok`, or `agy` interactively inside the running office container, use the generated `offices/<pod>/<tenant>/login.sh` helper:

```bash
./offices/<pod>/<tenant>/login.sh                    # interactive: checks status for all 4 CLIs, then prompts to log in
./offices/<pod>/<tenant>/login.sh status             # check login status for claude, codex, grok, agy (default account)
./offices/<pod>/<tenant>/login.sh status claude work # check login status for one CLI/account
./offices/<pod>/<tenant>/login.sh codex              # direct login (default account)
./offices/<pod>/<tenant>/login.sh codex --device-auth # direct login (default account + extra flags)
./offices/<pod>/<tenant>/login.sh claude work        # direct login (named account; agy is fixed to 'default')
```

`login.sh` contains no secrets and prefers `docker compose ... exec h-mesh h-agent account login|status` against the exact Compose project, overlays, and `.env` file for that office (which automatically passes `--device-auth` for Codex inside containers and manages `h-agent`'s private default and named accounts under `$HOME/.config/h-agent/accounts/<cli>/<account>`). On older `h-agent` images predating `h-agent account login`, `login.sh` falls back cleanly to direct vendor CLI login inside the container (defaulting Codex to `--device-auth` and setting `CLAUDE_CONFIG_DIR`/`CODEX_HOME`/`GROK_HOME` for named accounts).

## Configuration, secrets, and providers

Every non-interactive env var from [`docs/setup.md`](setup.md) (`AGENTS`, `OFFICE_LEAD`, `DEFAULT_CLI`, `DEFAULT_PORT`, `ACCOUNTS`, `AGENT_PORTS`/`AGENT_CLIS`/`AGENT_MODELS`/`AGENT_EFFORTS`/`AGENT_PROFILES`/`AGENT_PROVIDERS`, `DEFAULT_MODEL`/`DEFAULT_EFFORT`, `OPENSHELL_GATEWAY_ENDPOINT`/`OPENSHELL_SANDBOX_IMAGE`, `CLAUDE_OAUTH_TOKEN_<PROFILE>`, `PROVIDER_LOCAL_*`, `TELEGRAM_*`, `API_TOKEN`, `H_MESH_BIND_PORTS`, `API_PORT`, and `SESSION_PORT`) applies unchanged.

`bootstrap.sh`'s interactive wizard prompts for:
- `AGENTS`, `OFFICE_LEAD` (`Office lead`, defaulting to the first agent in `AGENTS`), `DEFAULT_CLI`, `DEFAULT_PORT`, and the explicit `Mode for <lead>` (updating `AGENT_PORTS` when the lead's mode differs from `DEFAULT_PORT`, or removing a redundant lead override when they match; if either `DEFAULT_PORT` or any `AGENT_PORTS` entry is `openshell`, it prompts for `OPENSHELL_GATEWAY_ENDPOINT` and `OPENSHELL_SANDBOX_IMAGE`)
- account count, names, and each account's `CLAUDE_OAUTH_TOKEN_<PROFILE>`
- optional local model provider settings (`PROVIDER_LOCAL_URL`, `PROVIDER_LOCAL_MODEL`, `AGENT_PROVIDERS`, and optional `PROVIDER_LOCAL_TOKEN`). On a rerun when a provider is already configured, `A local model provider is already configured (<url>, <model>). Keep it? [Y/n]:` keeps it on `Y`/blank and removes it on `n` (same as `--no-provider`). Non-interactively use `--provider-url`, `--provider-model`, `--provider-agents`, `--no-provider`. Answering `none` at "Which agents use it?", or passing `--provider-agents none` / `AGENT_PROVIDERS=none`, registers the provider with no agent bound; `.env` carries an explicit `AGENT_PROVIDERS=none` so a restart or rerun keeps bindings cleared instead of binding every agent
- optional `TELEGRAM_*` settings: bot token, chat ID, classic vs opt-in headless AG-UI mode (`TELEGRAM_MODE=headless`, skipping voice replies and `session`), and spoken voice replies in classic mode. Switching back to classic writes `TELEGRAM_MODE=classic` explicitly to `.env` so restarts override any stale `TELEGRAM_MODE=headless` in the persisted state volume (and requires a single chat ID if a headless CSV list was configured). Answering `n` at `Run the Telegram bot?` (or passing `TELEGRAM_MODE=off` non-interactively) removes `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, and `TELEGRAM_VOICE` from `.env` and writes `TELEGRAM_MODE=off` so a container recreate clears retained Telegram settings from the persisted tenant state volume, while a blank Enter preserves existing rerun settings.

All six per-agent override maps (`AGENT_PORTS`, `AGENT_CLIS`, `AGENT_MODELS`, `AGENT_EFFORTS`, `AGENT_PROFILES`, `AGENT_PROVIDERS`) are read from live env or existing `.env` (live env wins; existing `.env` values are preserved on clean-shell reruns), validated fail-closed as comma-separated `agent=value` pairs before anything is written, and persisted into `offices/<pod>/<tenant>/.env` so Docker Compose passes them into the container. Non-interactive flags include `--lead <name>`, `--cli <claude|codex|agy|grok>`, `--port <tmux|headless|openshell>`, `--openshell-gateway URL` and `--openshell-image IMAGE`; `SUMMARY.md` and the pre-launch summary show the office lead, default mode, any `Agent modes:` (`AGENT_PORTS`), OpenShell gateway and image, and only whether a gateway bearer token is set (never its value).

A `headless` or `openshell` office lead works identically in container mode: it is Watchdog's escalation target, appears in `GET /agents` (`"lead"` and `agent_details[].lead`) with retire protection, keeps all lead-only `h-mesh-agent` commands, has no persistent tmux pane, and can be live-swapped to or from `tmux` anytime with `h-mesh switch-port <lead> --port tmux|headless` (or `POST /agents/{agent}/port`). See [`docs/setup.md`](setup.md#what-lead-means-for-a-headless-or-openshell-agent).

`API_TOKEN` is never prompted anywhere. Both host setup and container bootstrap generate 32 random bytes (64 hex characters) when no token is configured, including without Telegram. Container bootstrap persists it in `offices/<pod>/<tenant>/.env` **before** starting Compose; reruns preserve the existing office token even if a different `API_TOKEN` is ambient. A supplied `API_TOKEN` seeds a fresh container office. Host setup keeps its existing explicit-env-over-persisted precedence and stores the resolved token in `~/.h-mesh/<tenant>/env` (or `$H_MESH_STATE_DIR/<tenant>/env`). Neither path regenerates an existing token on an ordinary rerun. Both secret files are created/restricted to mode `0600` before secrets are written; token values never appear in bootstrap output, `SUMMARY.md`, or `attach.sh`.

`H_MESH_BIND_PORTS=1` selects the ports overlay, while `API_PORT`/`SESSION_PORT` choose the **host** side of that mapping only; the api and session doors use fixed internal ports `8080`/`8081` inside the container (`compose.yaml` and `entrypoint.sh` pin internal `API_PORT=8080` and `SESSION_PORT=8081` so custom host ports in `.env` never move the container's internal listen ports away from `compose.ports.yaml`'s `:8080`/`:8081` targets), so publishing them is Compose's decision, not the process's.

## TLS & transport security

Each bootstrap starts `api` and the idle `interoffice_relay` without Telegram. Setting `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` together additionally starts `telegram_bot` and `session` in classic mode (`TELEGRAM_MODE=classic` or unset), or `telegram_headless` only (no `telegram_bot`, `session`, or voice) when `TELEGRAM_MODE=headless` is configured. With `API_TLS_CERT`/`API_TLS_KEY` or explicit `H_MESH_ALLOW_PLAINTEXT=1`, the container API listens on `0.0.0.0:8080` and can be reached through its published host port.

Container bootstrap takes **host** `API_TLS_CERT`/`API_TLS_KEY` paths (and optional `SESSION_TLS_CERT`/`SESSION_TLS_KEY` and `H_MESH_CA_CERT` host paths). It requires OpenSSL, validates readable regular PEM files and matching unencrypted keys before Compose starts, and copies them to `offices/<pod>/<tenant>/tls/`. That directory is mode `0700`, the copies are `0600`, and `compose.tls.yaml` mounts it **read-only** at `/run/h-mesh/tls`. The private copies belong to container UID 1000: run bootstrap as host UID 1000 or root (root chowns only these copies/directory); other UIDs fail before Compose starts with a permission message. Original host files are untouched. Certificates are supplied by the operator, never generated by bootstrap.

```bash
API_TLS_CERT=/host/certs/office.crt API_TLS_KEY=/host/certs/office.key \
H_MESH_CA_CERT=/host/certs/peer-ca.crt \
  ./container/bootstrap.sh --pod mypod --tenant mytenant --non-interactive
```

The guided wizard asks for these host paths and an optional peer CA. The generated `.env` contains the fixed **container** paths and `H_MESH_TLS_DIR`; its summary/start/upgrade commands include the TLS overlay. On a clean-shell rerun bootstrap reuses its staged files without rotating keys or changing their contents. Supply new host paths explicitly to replace material. Host setup and upgrades preserve the server TLS settings and `H_MESH_CA_CERT` in the private tenant config, so restarted daemons and newly created agent panes inherit the same trust. Existing panes retain their original environment. The office directory, including keys and tokens, is excluded from Docker's build context. Keep it private and retain it alongside the state volumes.

Relay and office CLI use the same verifying TLS context: an office record's `ca_cert` wins over `H_MESH_CA_CERT`, then system trust. A supplied bundle is the only trusted CA store for that connection. A per-office path must resolve inside the relay container (the staged bundle is `/run/h-mesh/tls/ca.crt`). Certificate and hostname verification are always enabled.

A **non-interactive** bootstrap with neither TLS nor plaintext opt-in still starts the office and API. The entrypoint restricts the API (and an enabled session door without TLS) to **container loopback**. The published API port then remains closed from the host. The last bootstrap output line and the office's `SUMMARY.md` explain how to open it: rerun bootstrap with `API_TLS_CERT` and `API_TLS_KEY`, or explicitly accept plaintext:

```bash
H_MESH_ALLOW_PLAINTEXT=1 ./container/bootstrap.sh --pod mypod --tenant mytenant --non-interactive
```

The app-level refusal of plaintext on non-loopback binds remains in force. On bare hosts the API defaults to loopback; configuring a non-loopback host bind still requires TLS or the same explicit plaintext opt-in. Session starts only with complete Telegram settings, and otherwise stays off.

## Persistent volumes & image contents

Four named volumes per office carry state that must survive a container recreate:
- Redis's AOF file, persisted tenant config, and daemon logs/pidfiles (`$HOME/.h-mesh`)
- `h-agent` private default and named account configs, logins (`login.sh`), and session history (`$HOME/.config/h-agent`, volume `h-mesh-h-agent-config`; note that an existing non-empty volume takes precedence over the image's mountpoint and can mask newer image seed files on upgrade)
- Legacy Claude local state, including `--continue`/`--resume` session history (`$HOME/.claude`)
- Legacy Codex local state and session history (`$HOME/.codex`)

`docker compose down` keeps all four; `down -v` drops them. `docker compose logs -f` shows the same daemon logs `$H_MESH_RUN_DIR` would on a bare host, tailed by the entrypoint. The image ships **Redis 8.2** (with native Vector Sets, launched by `entrypoint.sh` with `--maxmemory-policy volatile-lru` so non-expiring keys like the registry, boards, and vector memory are never evicted ahead of volatile keys if `maxmemory` is set), installs `h-mesh` with the optional `[memory]` extra (`numpy`, `onnxruntime`, `tokenizers`), and bakes the SHA-256-verified `all-MiniLM-L6-v2` ONNX embedding model into `/opt/h-mesh/models/all-MiniLM-L6-v2` (`H_MESH_MEMORY_MODEL_DIR=/opt/h-mesh/models/all-MiniLM-L6-v2`). `h-agent`, its CLIs, `jq`, `qrencode` (so `docker exec -it h-mesh-<pod>-<tenant> h-mesh pair --url https://<host>:<port>` renders QR codes directly in the terminal; see [`docs/pairing.md`](pairing.md)), and `h-mesh`'s own package are installed at image build time (with `H_AGENT_INSTALL_UI=0` so the image stays lean and does not pull `h-agent`'s standalone `h-ui` copy) so a running container never needs outbound network just to boot. To build against a specific `h-agent` branch or tag, pass `--build-arg H_AGENT_VERSION=<ref>` (defaults to `main`, deriving the installer URL unless `H_AGENT_INSTALLER_URL` is explicitly overridden).

`clients/web` (the legacy browser console) is not part of this image -- it has its own separate container path; see [`h-app/clients/web/README.md`](../h-app/clients/web/README.md).

## Running `h-ui` surfaces (`WEB_MODE=hui` / `TELEGRAM_MODE=hui`) via `H_UI_PATH`

The stock container image intentionally does **not** bake `h-ui` into the image. To run the isolated `h-ui` Web UI (`WEB_MODE=hui`) or Telegram office surface (`TELEGRAM_MODE=hui`) inside a containerized office without building a custom image, mount a pinned local `h-ui` checkout **read-only** into the container and set `H_UI_PATH` in `offices/<pod>/<tenant>/.env`:

1. Add a small Compose overlay next to your office `.env` (for example, `offices/<pod>/<tenant>/compose.hui.yaml`):

   ```yaml
   services:
     h-mesh:
       volumes:
         - /host/path/to/h-ui:/opt/h-ui:ro
   ```

   Keep the mount path symlink-free and read-only (`:ro`). Do **not** add a `ports:` mapping for `8787` and do **not** bind `0.0.0.0:8787` — `services.web_hui` enforces loopback-only `H_UI_WEB_BIND` (`127.0.0.1`, `localhost`, or `[::1]`) and `h_ui.surfaces.web` requires a loopback peer socket inside the container. Docker port publishing routes traffic to the container's `eth0` interface from the bridge gateway IP, so published ports cannot reach a loopback-only gateway; use the host-side loopback bridge in step 4 instead.

2. Add the `WEB_MODE=hui` settings to `offices/<pod>/<tenant>/.env` (operator-added keys survive `bootstrap.sh` and `setup.sh` reruns once validated):

   ```dotenv
   WEB_MODE=hui
   H_UI_PATH=/opt/h-ui
   H_UI_WEB_BIND=127.0.0.1:8787
   # If the container API uses HTTPS/TLS (for QR device pairing), also add a
   # private loopback-only plain-HTTP port for h-ui web/telegram (never published):
   # API_INTERNAL_HTTP_PORT=8082
   # Optional fallback lead name (validated ^[a-z0-9][a-z0-9-]{0,62}$, not all digits):
   # H_UI_WEB_OFFICE_LEAD=pm
   ```

3. Start or recreate the container including the overlay:

   ```bash
   docker compose -p h-mesh-POD-TENANT \
     -f container/compose.yaml -f offices/POD/TENANT/compose.hui.yaml \
     --env-file offices/POD/TENANT/.env up -d
   ```

4. Open the host-side loopback bridge and print the private `0600` single-use 120 s browser launch link from an interactive terminal (`--web` binds host `127.0.0.1:<port>` on the same port as container `H_UI_WEB_BIND` and forwards each TCP connection full-duplex into the container's loopback via `docker compose exec -T` so `Host`/`Origin` and the loopback peer check match unmodified; pass `--reissue` to restart `web_hui` and mint a fresh 120 s link, ending existing browser sessions, or `--no-link` to run the bridge without printing the link):

   ```bash
   ./container/bootstrap.sh --web --pod POD --tenant TENANT
   ./container/bootstrap.sh --web --pod POD --tenant TENANT --reissue
   ```

   Existing browser sessions keep running indefinitely after the 120 s launch link expires (as long as the bridge process stays open; press `Ctrl-C` to close it cleanly). You can also inspect or rotate the link directly inside the container with `docker exec -it h-mesh-POD-TENANT h-mesh web --link|--reissue --tenant TENANT`.

5. To disable `WEB_MODE=hui` cleanly on a container restart or `setup.sh` rerun, set `WEB_MODE=off` in `offices/<pod>/<tenant>/.env` (or pass `WEB_MODE=off` into `setup.sh`): this stops `web_hui` and clears persisted `WEB_MODE`, `H_UI_WEB_BIND`, `H_UI_WEB_OFFICE_LEAD`, and `WEB_BACKEND_URL` from the tenant state env (keeping `H_UI_PATH` if `TELEGRAM_MODE=hui` is active, and clearing `H_UI_PATH` otherwise). Both `web_hui` and `telegram_hui` wait up to `H_UI_BACKEND_WAIT_SECONDS` (default `30 s`) for the API door to bind before spawning `h-ui`, and optional UI surfaces are non-fatal on startup so a misconfigured `h-ui` surface degrades cleanly without crash-looping the container.

See [`h-app/services/README.md`](../h-app/services/README.md) for the full `WEB_MODE=hui` environment contract and security guarantees.
