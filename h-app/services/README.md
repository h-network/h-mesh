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
`h_ui.surfaces.telegram_office` enforcing positive private chat IDs and a narrow
allowlisted environment, with no `telegram_bot`, `telegram_headless`, or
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
| `api.py` | Loads API settings and runs the module's FastAPI application with uvicorn. |
| `tmux_reconciler.py` | Loads tmux configuration and runs `TmuxReconciler.run_forever()`. |
| `telegram_bot.py` | `clients.telegram.bot.TelegramBot` classic polling client (`TELEGRAM_MODE=classic`/unset) |
| `telegram_headless.py` | `clients.telegram_headless` AG-UI streaming polling client (`TELEGRAM_MODE=headless`) |
| `telegram_hui.py` | Isolated `os.execve` launcher for `h_ui.surfaces.telegram_office` (`TELEGRAM_MODE=hui`, positive private chats only, allowlisted env) |
| `telegram_pairing.py` | One-link `/start <nonce>` (or direct positive `--chat-id`) pairing helper for `TELEGRAM_MODE=hui`; refuses to run while any `telegram_*` poller is active and persists `0600` tenant env |
| `web_console.py` | `clients.web.server.WebConsoleServer` HTTP/WS proxy server |
| `interoffice_relay.py` | Always-on idle supervisor for recorded offices' reply SSE streams; see `modules/interoffice/README.md`. |
| `session.py` | `modules.session.app` WebSocket daemon (tmux control-mode session door) |
| `watchdog.py` | `modules.watchdog.service` delivery and presence watchdog daemon |
