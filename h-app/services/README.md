# services

Entrypoints for anything that runs continuously and never exits on its own --
a daemon, a monitoring loop, a reconciler. If your module needs a script that
keeps running (not something invoked once per request, and not a one-off
tool), its entrypoint goes here.

Each module still owns the actual logic. A file here is a thin launcher --
import that module's own daemon/service class and call its run loop, nothing
more. This is a shared, discoverable place to start things individually or as
a bundle; it does not centralize or couple the logic itself.

One exception: core's own daemon (the switch) stays in `core/`, since core
*is* the switch's module -- there's no separate library/daemon split to make
there the way another module might have its own mechanism library and a
separate reconciler daemon as two different things.

Nothing per-request (e.g. `agentlifecycle`) and nothing CLI-invoked (e.g.
`office`) belongs here.

`services.daemons` enables the REST API when `API_TOKEN` is non-empty, even
without Telegram. A complete `TELEGRAM_BOT_TOKEN`/`TELEGRAM_CHAT_ID` pair also
enables the API and selects which Telegram client runs via `TELEGRAM_MODE`:
empty or `classic` (default) starts `telegram_bot` and `session`; `headless`
starts `telegram_headless` only (no `telegram_bot` or `session`); `hui` starts
`telegram_hui` only (an isolated `python -I -u` launcher for
`h_ui.surfaces.telegram_office` enforcing a single positive private chat ID and
a narrow allowlisted environment, with no `telegram_bot`, `telegram_headless`, or
`session`); `off` explicitly disables all Telegram daemons even if credentials
remain in a lower-precedence config layer; any other non-empty value fails
closed with `DaemonError`. Both `setup.sh` and `h-mesh start`
call `stop_disabled_daemons()` before starting the enabled set so switching
modes stops the previous Telegram daemon(s) cleanly without two bots polling
`getUpdates` against the same token. An API-only opt-in does not start those
companions or relax API bind/TLS checks.

`services.daemons` writes a numeric `.pid` file for compatibility and a paired
`.pid.identity` record containing the process's Linux `/proc` start time. Stop
opens a Linux pidfd before checking that identity and sends every signal through
that same handle, binding evidence and signalling to one process lifetime even
if its numeric PID is reused. Missing, unreadable, malformed, or mismatched evidence never
falls back to trusting the number: it fails closed. A first upgrade from a
legacy numeric-only pidfile authenticates the expected `python -m` module plus
its POD/TENANT environment before stopping it; otherwise it refuses to signal.
A proven reused PID is ordinary stale state (“daemon not running”), not an
operator error.

A pod/tenant-scoped launcher first calls
`services.daemon_identity.require_daemon_identity()`, before connections,
threads, or other daemon work. This gives directly invoked daemons the same
clear namespace rejection as `h-mesh start` and `h-mesh upgrade`, instead of
depending on a later Redis-key construction to fail by accident.

Launchers then call `core.logging.configure_logging()`, which sets the stdlib
logging threshold from `H_MESH_LOG_LEVEL` (see `core/README.md`, "Two logging
systems, one file"). A new launcher should do the same — the process that
starts is the one entitled to pick the level, and without it stdlib logging
drops everything below WARNING with no way to turn it up. `telegram_bot.py`
is the one that does not, because `clients.telegram.bot` already configures
itself at import from the same variable.

| file | service |
|---|---|
| `api.py` | Loads API settings and runs the module's FastAPI application with uvicorn. With TLS it also prints the bound origin and the leaf certificate's `cert_sha256` (public values only) and serves the certificate from a private `0600` snapshot (so the pinned hash is the served certificate; an unusable `API_TLS_CERT` makes it exit 1 instead of serving unpinned) and the local `0600` `api-pair.sock` control socket for device pairing (see `docs/pairing.md`), removing it on shutdown. When optional `API_INTERNAL_HTTP_PORT` is set (`1-65535`, distinct from `API_PORT` and `H_UI_WEB_BIND`), runs a second loopback-only (`127.0.0.1` only) plain-HTTP listener serving the same app and auth with `/api/v1/pair` strictly disabled (`503 pairing_unavailable`) and coordinated SIGTERM/SIGINT shutdown. |
| `pair_cli.py` | Host-side `h-mesh pair` (`h-mesh-pair`) operator CLI for QR device pairing: talks to `$H_MESH_RUN_DIR/api-pair.sock` via `PairingControlClient` to issue 120 s invitations (rendering QR via `qrencode -t ANSIUTF8` on stdin with manual-entry fallback), list `--devices`, and `--revoke <device_id>` (see `docs/pairing.md`). |
| `tmux_reconciler.py` | Loads tmux configuration and runs `TmuxReconciler.run_forever()`. |
| `telegram_bot.py` | `clients.telegram.bot.TelegramBot` classic polling client (`TELEGRAM_MODE=classic`/unset) |
| `telegram_headless.py` | `clients.telegram_headless` AG-UI streaming polling client (`TELEGRAM_MODE=headless`) |
| `telegram_hui.py` | Isolated `os.execve` launcher for `h_ui.surfaces.telegram_office` (`TELEGRAM_MODE=hui`, single positive private chat ID, allowlisted env) |
| `telegram_pairing.py` | One-link `/start <nonce>` (or direct positive `--chat-id`) pairing helper for `TELEGRAM_MODE=hui`; refuses to run while any `telegram_*` poller is active and persists `0600` tenant env |
| `web_hui.py` | Isolated supervised launcher for `h_ui.surfaces.web` (`WEB_MODE=hui`, loopback-only `H_UI_WEB_BIND`/`BACKEND_URL`, allowlisted env, `READY\n` handshake, `0600` `web-hui.link`, clean signal/link teardown) |
| `web_cli.py` | Host-side `h-mesh web` (`h-mesh-web`) operator CLI: `--link` reads private `0600` `<run_dir>/web-hui.link` safely (refusing non-TTY human output unless `--json`), `--reissue` restarts `web_hui` and prints the fresh link |
| `web_console.py` | `clients.web.server.WebConsoleServer` HTTP/WS proxy server |
| `interoffice_relay.py` | Always-on idle supervisor for recorded offices' reply SSE streams; see `modules/interoffice/README.md`. |
| `session.py` | `modules.session.app` WebSocket daemon (tmux control-mode session door) |
| `memory_indexer.py` | The office's ONE shared vector-memory indexer (`h-mesh-memory-indexer`): holds a single encoder (about one model's RAM for the whole office), serves newline-delimited JSON on `$H_MESH_RUN_DIR/memory.sock` (mode `0600`, atomic bind, symlink-refusing, same-uid peers only, requests capped at 256 KiB; methods `ping`, `stats`, `index`, `recall`, `forget`) and drains the `office` `mem.queue` stream through a consumer group under one stable consumer name (`indexer`, so a restart retries its own pending jobs at once; entries an older or differently named consumer left pending are taken over with `XAUTOCLAIM` once idle for 30 s). Each job's `index_record` result is checked before it is acknowledged: indexed, `duplicate`, `empty` and a job forgotten mid-index are acked and deleted; malformed, oversized (over 256 KiB) or too deeply nested jobs are logged and dropped for good; `in_progress`, `redis_unavailable`, `vector_sets_unsupported` and any transient or encoder failure stay pending and retry with backoff, after the newer entries have had their turn, so a stuck job never starves the ones behind it (the pending cursor carries over between cycles and wraps only after the end of the pending list, so even a full slice of failing entries cannot starve the next). The raw request or entry is validated before anything is filtered, so an unknown or misspelled field (`ttl_second`), a lone surrogate or an out-of-range `ttl_seconds` is refused (`invalid`) or dropped, never silently ignored. Only reading and validating an entry can drop it: a `ValueError`/`TypeError` from indexing or the encoder is never a reason to drop. `forget` takes exactly one selector (`office` as the JSON boolean `true`, or `agent` with an optional `context`); anything else is `invalid`. Index, recall, forget, stats and the queue's indexing run one at a time under one lock, and `index_record` re-checks its lease before it writes, so a forget can never be undone by an index it overlaps. Another binder is refused unless the existing socket answers `ECONNREFUSED` (any other probe failure is an error and nothing is removed); the stale check and the daemon's own socket are pinned with an `O_PATH | O_NOFOLLOW` descriptor (where available) so the inode cannot be recycled by a replacement file, and the daemon removes only the socket it bound (same `(st_dev, st_ino)`, still linked). Peer credentials that cannot be read are refused. `h-mesh start` starts it only when `H_MESH_MEMORY_ENABLED` is not `0`, the `[memory]` extra and a valid model directory are present and Redis has Vector Sets (`daemons.memory_indexer_skip_reason`); otherwise it logs one info line and the office runs exactly as before. SIGTERM/SIGINT close the listener and every client connection, join the workers on one 10 s deadline, and refuse to commit anything after the shutdown has begun (the stop check runs again immediately before `EXEC`); a client is registered and its thread started under one lock together with the stop check, so shutdown never misses a client nor joins an unstarted thread. See `lib/vector_memory.py` |
| `watchdog.py` | `modules.watchdog.service` delivery and presence watchdog daemon |

## `TELEGRAM_MODE=hui` (`telegram_hui` & one-link pairing)

- **Prerequisite (`h_ui` package):** `services.telegram_hui` launches
  `h_ui.surfaces.telegram_office` via `python -I -u` (`os.execve`). Note that
  the stock `container/Dockerfile` does **not** install `h-ui` for `h-mesh` —
  install `h-ui` into the `h-mesh` Python environment, or set `H_UI_PATH` to an
  existing absolute non-symlink checkout containing
  `h_ui/surfaces/telegram_office/__main__.py`.
- **Stop-before-pair / start-after-pair sequence:** run
  `python -m services.telegram_pairing` **while no `telegram_*` poller is
  running** so two pollers never conflict on one bot token:
  1. `TELEGRAM_MODE=off h-mesh start --pod <pod> --tenant <tenant>` (stops any
     running `telegram_*` daemon for the tenant via `stop_disabled_daemons`)
  2. `python -m services.telegram_pairing --tenant <tenant>` (interactive hidden
     token prompt + one-link `https://t.me/<bot>?start=<nonce>`, or pass
     `--token-stdin` / `--chat-id <positive-private-id>`)
  3. `h-mesh start --pod <pod> --tenant <tenant>` (with clean Telegram env,
     starting `api` + `telegram_hui` and stopping any disabled Telegram daemon)
  The pairing helper checks `~/.h-mesh/run/<tenant>` (or `$H_MESH_RUN_DIR` /
  `--run-dir`) via `services.daemons._open_owned_pidfd` both before token input
  and immediately before contacting the Bot API, failing closed on any live or
  unverified `telegram_*` poller.
- **Single private chat ID & bot token:** `services.telegram_hui` requires
  **exactly one** positive private numeric chat ID (`^[1-9][0-9]{0,19}$`, no
  commas, whitespace, `0`, or negative/group IDs) from
  `TELEGRAM_ALLOWED_CHAT_IDS` (falling back to `TELEGRAM_CHAT_ID`). CSV/multi-ID
  values fail closed with exit 2 in the launcher. `TELEGRAM_BOT_TOKEN` must
  match `^[1-9][0-9]{0,19}:[A-Za-z0-9_-]{8,128}$`.
- **Loopback `TELEGRAM_API_BASE`:** when set, `TELEGRAM_API_BASE` must be a
  loopback `http://` URL on `127.0.0.1`, `::1`, or `localhost` only (with
  explicit ports in `1-65535`); `https://`, other `127.0.0.0/8` hosts, port `0`,
  and non-loopback URLs fail closed with exit 2 to match `telegram_office`.
- **HTTPS / CA rules:** `BACKEND_URL` allows loopback `http://` (`127.0.0.1`,
  `::1`, `localhost` only; explicit ports `1-65535`, no query/fragment) without
  a CA file, or `https://` (explicit ports `1-65535`, no query/fragment).
  `API_TOKEN` (or `H_MESH_API_TOKEN`, passed as `BACKEND_TOKEN`) must be a
  non-empty ASCII token without whitespace or control characters. Over
  `https://`, omitting `API_CA_CERT` (and `H_MESH_CA_CERT`) uses the system CA
  trust store (matching `h-ui`'s `docs/TELEGRAM-OFFICE.md`), while self-signed
  or container TLS requires `API_CA_CERT` (falling back to `H_MESH_CA_CERT`;
  validated as an absolute, non-symlink, existing readable regular file and
  passed as `BACKEND_CA_FILE`).
- **Alert push controls:** `services.telegram_hui` does **not** pass
  `TELEGRAM_ALERT_CHAT_IDS`. It always passes an explicit
  `H_UI_OFFICE_ALERT_PUSH="0"` when `NO_ALERT_PUSH` normalizes (ASCII-space
  trimmed) to `"1"`, else `"1"`. Accepted `NO_ALERT_PUSH` values are `"0"` and
  `"1"` (optional leading/trailing ASCII spaces are normalized to `"0"`/`"1"`
  when preserved by `setup.sh`; any other non-empty value is dropped with a
  warning by `setup.sh` and treated as alerts enabled).
- **Optional voice passthrough:** `TELEGRAM_VOICE_HELPER` (printable, absolute,
  symlink-free, readable regular file — no `+x` bit required, as `h-ui` runs it
  via `python -I -B -S <helper>`) and `TELEGRAM_VOICE_DIR` (printable,
  absolute, symlink-free, existing readable and searchable directory) must have
  no leading or trailing whitespace, are
  validated with no-follow descriptors (`O_CLOEXEC` pins held across setup),
  re-checked by `st_nlink >= 1` and `(st_dev, st_ino)` across parent and target
  immediately after redirecting stdin and before `os.execve`, and passed through
  only when **both** are set. Setting only one or an invalid/replaced path fails closed
  with exit 2. Because `h-ui` reopens these paths by name on each use, both
  paths and their parent directories must live in trusted, operator-owned,
  stable locations.
- **Optional participant identity (`H_UI_OFFICE_PARTICIPANT`):** passed through
  only when set in the tenant env, validated as a registry segment name
  (`core.keys.validate_segment`) and rejecting reserved/fixed participants other
  than `api` (`host`, `relay`, `switch`, `watchdog`, `office`, `pod`, `tenant`,
  `agent`, `all`). When unset or empty, `H_UI_OFFICE_PARTICIPANT` is omitted so
  `telegram_office` defaults to `api`.
- **Backend scope:** `services.telegram_hui` passes `BACKEND_KIND=mesh` and
  `H_UI_SCOPE=<pod>/<tenant>` alongside `BACKEND_URL`, `BACKEND_TOKEN`,
  `XDG_STATE_HOME`, and minimal `PATH`/`HOME`/`LANG`.
- **Preservation across `setup.sh` / `bootstrap.sh` reruns:** when `setup.sh`
  rewrites `<state_dir>/<tenant>/env` in `TELEGRAM_MODE=hui`, it preserves the
  optional `hui` settings (`TELEGRAM_VOICE_HELPER`, `TELEGRAM_VOICE_DIR`,
  `H_UI_OFFICE_PARTICIPANT`, `NO_ALERT_PUSH`, `TELEGRAM_API_BASE`) validated
  with the exact `services.telegram_hui` rules (ambient non-empty values win
  over persisted ones; invalid values or half-configured voice pairs are dropped
  with a warning and unset before starting daemons). Legacy `classic` and
  `headless` modes are unchanged. `container/bootstrap.sh` updates `.env` via
  in-place upsert, so operator-added optional `hui` keys in `.env` already
  survive container reruns and are then validated by `setup.sh` inside the
  container.

## `WEB_MODE=hui` (`web_hui` launcher & `h-mesh web`)

- **Enablement & non-fatal startup (`services.daemons`):** setting `WEB_MODE=hui` alongside
  `API_TOKEN` (or `H_MESH_API_TOKEN`) enables `web_hui` (and `api`) in
  `enabled_daemon_modules()`. `WEB_MODE=off` or unset leaves `web_hui` disabled
  (and `stop_disabled_daemons()` stops any previously running instance); any
  other non-empty `WEB_MODE` fails closed with `DaemonError`. Optional UI
  surfaces (`OPTIONAL_UI_DAEMONS`: `web_hui`, `telegram_hui`, `telegram_bot`,
  `telegram_headless`) are non-fatal during `start_daemons()`: if one fails to
  start, `daemons.py` logs a `degraded:` warning and keeps all core office
  daemons (`switch`, `api`, `tmux_reconciler`, `watchdog`, etc.) running instead
  of tearing down the office.
- **Isolated child environment (`services.web_hui`):** validates daemon
  identity (`require_daemon_identity`), constructs a narrow allowlisted env
  (never passing `REDIS_URL`, provider secrets, Telegram tokens, or arbitrary
  host env), and spawns `h_ui.surfaces.web` via `python -I -u` (installed
  package, or an absolute, printable, symlink-free `H_UI_PATH` checkout
  containing `h_ui/surfaces/web/__main__.py`):
  - `H_UI_WEB_BIND`: loopback-only `<host>:<port>` (`127.0.0.1`, `localhost`,
    or `[::1]`, port `1-65535`, default `127.0.0.1:8787`; port must differ from
    `BACKEND_URL` port).
  - `BACKEND_URL`: literal loopback `http://` only (`http://127.0.0.1:<port>`,
    `http://localhost:<port>`, `http://[::1]:<port>`, port `1-65535`, no
    credentials, query, fragment, or path). Precedence: explicit
    `WEB_BACKEND_URL` > `H_MESH_API_URL` > `API_INTERNAL_HTTP_PORT`
    (`http://127.0.0.1:<port>`, preferred over TLS `API_URL` for both
    `web_hui` and `telegram_hui` with no `BACKEND_CA_FILE` needed) > `API_URL`
    > `API_HOST`/`API_BIND` + `API_PORT`. Fails closed with exit `2` if the
    resolved URL is `https://` without `API_INTERNAL_HTTP_PORT` or an explicit
    loopback `http://` override, or if its port collides with `H_UI_WEB_BIND`.
  - `BACKEND_TOKEN`: validated `API_TOKEN` / `H_MESH_API_TOKEN` (non-empty
    ASCII without whitespace or control chars; never printed/logged).
  - `H_UI_WEB_LAUNCH_TOKEN`: fresh per-launch `secrets.token_urlsafe(32)`
    (never printed or logged).
  - `XDG_STATE_HOME`: `<state_dir>/<tenant>/h-ui-web-state` (created/verified
    mode `0700` via no-follow walk).
  - Optional `H_UI_WEB_OFFICE_LEAD`: fallback only, validated
    `^[a-z0-9][a-z0-9-]{0,62}$` not all digits; omitted when unset.
  - Minimal `PATH`, `HOME`, `LANG` passthrough.
- **Backend readiness wait, handshake, scrubbed failure logs & backoff:** before
  spawning `h_ui.surfaces.web` (and before `os.execve` in `telegram_hui.py`),
  the launcher polls `<BACKEND_URL>/health` every `0.25 s` up to
  `H_UI_BACKEND_WAIT_SECONDS` (default `30 s`, `0` disables the wait; honors
  `BACKEND_CA_FILE` on HTTPS in `telegram_hui`, never sends auth tokens on the
  probe, and exits cleanly on `SIGTERM`/`SIGINT`). The `web_hui` supervisor then
  spawns the child with `stdin=DEVNULL`, drains `stderr` continuously into a
  bounded 2 KiB ring buffer, and waits up to 30 s for exact `READY\n` on stdout.
  On early exit, non-`READY` output, timeout, or post-`READY` crash, it logs the
  exact exit code and secret-scrubbed stderr tail (redacting `BACKEND_TOKEN`,
  `H_UI_WEB_LAUNCH_TOKEN`, `launch=` fragments, and Bearer headers) and writes a
  secret-free `0600` status file `<run_dir>/web-hui.status` (`{"state":
  "starting"|"ready"|"degraded", "reason": ..., "updated_at": ...}`). Transient
  failures (backend unreachable or child exit != `2`) record `"degraded"` status
  and retry with bounded backoff (`2s -> 4s -> 8s -> 16s -> 30s`, capped,
  respecting `SIGTERM`/`SIGINT` immediately); child exit `2` (permanent bad
  config/auth/discovery) records `"degraded"` status and stops retrying cleanly.
  Strictly after `READY\n`, the supervisor atomically publishes
  `http://<bind>/#launch=<launch_token>` to `<run_dir>/web-hui.link` (mode
  `0600`, temp file + `O_NOFOLLOW` + `os.replace` inside a caller-owned `0700`
  run dir; never written to logs) and sets `web-hui.status` to `"ready"`. The
  launch token is single-use and valid for **120 s** after `READY\n`: the
  supervisor removes `web-hui.link` automatically after 120 s, and `h-mesh web
  --link` also checks file `mtime` so it never hands out a dead >120 s link
  (and reads `web-hui.status` safely when `web-hui.link` is absent to report
  `web surface not running: <reason>`). The running `web_hui` gateway continues
  serving open browser sessions indefinitely even after the 120 s link expires;
  running `h-mesh web --reissue` (or restarting `web_hui`) SIGTERMs the gateway
  and starts a fresh process with a new 120 s launch link, which ends existing
  browser sessions. On `SIGTERM`/`SIGINT`, the supervisor removes its owned link
  file (verified by `(st_dev, st_ino)`) and `web-hui.status`, forwards `SIGTERM`
  (escalating to `SIGKILL` after 10 s), and reaps cleanly.
- **Dual TLS + loopback HTTP API listener (`API_INTERNAL_HTTP_PORT`):** when
  an office serves public HTTPS/TLS (for QR device pairing and native clients),
  set `API_INTERNAL_HTTP_PORT=<port>` (`1-65535`, distinct from `API_PORT` and
  `H_UI_WEB_BIND`) so `services.api` runs a second loopback-only
  (`127.0.0.1` only, never externally published) plain-HTTP listener alongside
  the primary listener, serving the same FastAPI app and auth while keeping
  `POST /api/v1/pair` strictly HTTPS-only (`503 pairing_unavailable` on the
  internal HTTP listener). Both `services.web_hui` and `services.telegram_hui`
  automatically prefer `http://127.0.0.1:<API_INTERNAL_HTTP_PORT>` over a TLS
  `API_URL` (no `BACKEND_CA_FILE` needed on the loopback hop).
- **Operator CLI (`h-mesh web` / `h-mesh-web`):** operator-only (refused with
  exit `2` on `h-mesh-agent web`):
  - `h-mesh web --link [--tenant T] [--json]` reads `<run_dir>/web-hui.link`
    via a component-by-component no-follow walk (`O_NOFOLLOW | O_NONBLOCK`,
    regular file, UID match, mode `0600`, `mtime` within 120 s, strict link
    validation). Human output refuses non-TTY stdout so launch tokens cannot
    leak into redirected logs; pass `--json` explicitly for automation.
  - `h-mesh web --reissue [--tenant T] [--pod P] [--venv V] [--json]` cleanly
    restarts `web_hui` via `services.daemons` (ending existing browser
    sessions), waits for a fresh 120 s link with a distinct token, and prints
    it under the same TTY/`--json` guard.
- **Preservation across `setup.sh` reruns & explicit `WEB_MODE=off`:** `setup.sh`
  preserves validated `WEB_MODE`, `H_UI_WEB_BIND`, `H_UI_PATH`,
  `H_UI_WEB_OFFICE_LEAD`, `WEB_BACKEND_URL`, and `API_INTERNAL_HTTP_PORT` across
  tenant-env rewrites via `python -m services.web_hui --filter-optional-env
  --tenant <tenant>` (dropping invalid values with a warning). Passing
  `WEB_MODE=off` explicitly clears persisted `WEB_MODE`, `H_UI_WEB_BIND`,
  `H_UI_WEB_OFFICE_LEAD`, and `WEB_BACKEND_URL` from the tenant env file
  (leaving `H_UI_PATH` untouched when `TELEGRAM_MODE=hui` is active, and
  clearing `H_UI_PATH` when neither `WEB_MODE=hui` nor `TELEGRAM_MODE=hui` is
  active) and unsets them before daemons start. For mounting a local `h-ui`
  checkout into a container via `H_UI_PATH` and bridging a host browser into
  the container's loopback via `./container/bootstrap.sh --web` (Docker port
  publishing cannot reach the loopback-only gateway), see
  [`docs/container.md`](../../docs/container.md).
