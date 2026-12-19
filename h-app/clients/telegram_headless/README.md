# Headless-First Telegram Client (`clients/telegram_headless`)

A zero-extra-dependency Telegram Bot client built strictly on **h-mesh REST API v2** and **AG-UI 1.0** (`POST /agents/{agent}/ag-ui`).

- **Zero Redis**, **zero tmux**, **zero voice** in v1 — talks only over HTTP/HTTPS to the h-mesh API door and Telegram Bot API.
- Targets **`headless`** and **`openshell`** agents with live-streamed replies, tool-call progress indicators, and an inline **Stop** button.
- Legacy `h-app/clients/telegram/` remains completely separate and untouched.

## Quick Start

```bash
export API_URL="https://mesh.example:8443"
export API_TOKEN="<operator-api-token>"
export TELEGRAM_BOT_TOKEN="<telegram-bot-token>"
export TELEGRAM_ALLOWED_CHAT_IDS="123456789,-1009876543210"

# Via installed console script:
h-mesh-telegram-headless

# Or directly as a module:
python3 -m clients.telegram_headless
```

## Managed Setup (`setup.sh` / `h-mesh` daemons)

You can also run the headless Telegram client as a managed h-mesh daemon by
choosing headless mode during `./setup.sh` (or setting `TELEGRAM_MODE=headless`
alongside `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` for non-interactive runs):

```bash
TELEGRAM_BOT_TOKEN="<telegram-bot-token>" \
TELEGRAM_CHAT_ID="123456789" \
TELEGRAM_MODE="headless" \
./setup.sh --non-interactive
```

When `TELEGRAM_MODE=headless` is persisted in the tenant config, `services.daemons`
(`setup.sh`, `h-mesh start`, `h-mesh stop`, `h-mesh upgrade`) launches
`services.telegram_headless` alongside `api` instead of the classic `telegram_bot`
and `session` daemons, deriving `API_URL` automatically from `API_BIND`/`API_PORT`
(and `API_TLS_CERT`/`API_TLS_KEY`) and falling back to `TELEGRAM_CHAT_ID` for
`TELEGRAM_ALLOWED_CHAT_IDS`. Switching between `classic` and `headless` in
`./setup.sh` or `h-mesh start` automatically stops the previously active Telegram
daemon(s) first so only one poller uses the bot token at a time.

## Configuration

| Environment Variable | CLI Flag | Required | Default | Description |
|---|---|---|---|---|
| `API_URL` | `--api-url` | Yes | — | Base URL of the h-mesh REST API door (`https://` required for non-loopback hosts unless `H_MESH_ALLOW_PLAINTEXT=1`) |
| `API_TOKEN` | `--api-token` | Yes | — | Operator Bearer token for h-mesh API v2 |
| `TELEGRAM_BOT_TOKEN` | `--telegram-bot-token` | Yes | — | Telegram Bot API token (never logged or echoed) |
| `TELEGRAM_ALLOWED_CHAT_IDS` | `--allowed-chat-ids` | Yes | — | Comma-separated base-10 integer Telegram chat IDs; startup **fails closed** if missing, empty, or invalid |
| `API_CA_CERT` (fallback: `H_MESH_CA_CERT`) | `--api-ca-cert` | No | System CA | Optional PEM CA bundle for verifying `API_URL` (TLS verification is never disabled) |
| `H_MESH_ALLOW_PLAINTEXT` | `--allow-plaintext` | No | `0` | Opt in to plaintext `http://` for non-loopback lab hosts |
| `TELEGRAM_API_BASE` | `--telegram-api-base` | No | `https://api.telegram.org` | Telegram Bot API base URL (overridable for local testing) |
| `TELEGRAM_EDIT_INTERVAL_S` | `--edit-interval` | No | `0.8` | Minimum seconds between live `editMessageText` updates |
| `TELEGRAM_POLL_TIMEOUT_S` | `--poll-timeout` | No | `25` | Telegram `getUpdates` long-poll timeout in seconds |
| `TELEGRAM_ATTACHMENT_TIMEOUT_S` | `--attachment-timeout` | No | `120` | Seconds to wait for a correlated `api:inbox` reply after sending an attachment |

## Commands

| Command | Behavior |
|---|---|
| `/start`, `/help` | Show concise help and the chat's currently active agent |
| `/agents` | List enrolled `headless`/`openshell` agents with live `working`/`idle` presence and inline buttons to switch active agent per chat (auto-selects if only one exists) |
| `/new` (alias `/forget`) | Rotate the per-chat/agent AG-UI `threadId` generation and best-effort delete the prior ChatMemory context (`DELETE /agents/{agent}/contexts/agui-<sha256[:24]>`) |
| `/cancel` | Abort the active run in this chat (closes the AG-UI HTTP stream immediately and best-effort posts `/agents/{agent}/runs/{id}/cancel`) |
| `/board [all]` | Show the active agent's task board (`GET /agents/{agent}/board`) or the whole office board (`GET /board`) |
| `/usage` | Show the office token usage summary (`GET /usage`) |
| `/status` | Show `headless`/`openshell` agents, live presence, and active selection |

Plain text messages stream live through `POST /agents/{agent}/ag-ui` on background worker threads (never blocking `/cancel`, inline **Stop** buttons, or other chats), reconciling on `RUN_FINISHED` and splitting replies cleanly across `<=4,096`-character Telegram messages. Photos and documents (capped strictly at **10 MiB** / `10,485,760` bytes) are forwarded as `Attachment` envelopes and correlated against `GET /agents/api/messages` (`l2.source == agent` and `in_reply_to == stream_id`).

## Security Notes

- **Fail-closed allowlist:** `TELEGRAM_ALLOWED_CHAT_IDS` is mandatory at startup, and every incoming message and callback query is checked strictly by integer `chat.id` before any h-mesh API call or reply.
- **Secret redaction:** `TELEGRAM_BOT_TOKEN` (`/bot<token>/`) and `API_TOKEN` (`Bearer ...`) are scrubbed from all logs, error messages, and exception strings.
- **TLS enforcement:** Non-loopback endpoints require `https://` with full certificate and hostname verification (`lib/tls_context.py`) unless `H_MESH_ALLOW_PLAINTEXT=1` is explicitly set.
- **Attachment safety:** Telegram file downloads stream in chunks and abort immediately if declared or cumulative size exceeds `10,485,760` bytes; filenames are sanitized to safe basenames.
