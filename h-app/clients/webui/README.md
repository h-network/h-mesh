# H-MESH Web UI (`h-app/clients/webui/`)

A decoupled, headless-native, zero-build-step static SPA for operating one or
more H-MESH offices. Built with pure ES modules and modern CSS: no Node/npm
build pipeline, no tmux scraping, and no `xterm.js`.

## Modes of operation

### 1. Standalone static server (direct CORS or Tauri)

```sh
PYTHONPATH=h-app python3 -m clients.webui.server --bind 127.0.0.1 --port 8090
```

Open `http://127.0.0.1:8090`, click **+ Office**, and point it at your
`h-mesh-api` URL (e.g. `http://127.0.0.1:8080`) with your Bearer API token.
When connecting cross-origin from a browser directly to `h-mesh-api`, set both
`API_PUBLISHED=1` and `API_CORS_ORIGINS=http://127.0.0.1:8090` on `h-mesh-api`
(CORS middleware is only attached when `API_PUBLISHED=1`), or use the
same-origin `--api` reverse-proxy mode below.

### 2. Same-origin reverse-proxy mode (`--api`)

```sh
PYTHONPATH=h-app python3 -m clients.webui.server \
  --bind 127.0.0.1 --port 8090 --api http://127.0.0.1:8080
```

In the **Connect Office** modal, enter `/api` as the Base URL and your Bearer
API token. The server forwards `/api/*` requests (`GET`, `POST`, `DELETE`) and
caller `Authorization` headers to the configured `h-mesh-api` without storing
tokens server-side and streams SSE (`text/event-stream`) responses without
buffering. When `--api` is omitted, `/api/*` returns `404`.

### 3. Wrapping in Tauri (macOS / desktop)

Point Tauri's `frontendDist` directly at `h-app/clients/webui/` (zero build
step required). The SPA connects directly to any configured office URL via
`fetch()` + `Authorization: Bearer` headers, persists multi-office profiles in
`localStorage`, and aborts all active SSE `AbortController`s cleanly when
switching offices.

## Security guarantees

- **CSP-strict static shell:** `index.html` contains zero inline `<script>`
  blocks and zero `on*=` attributes. `server.py` sends
  `Content-Security-Policy`, `X-Content-Type-Options: nosniff`,
  `Referrer-Policy: no-referrer`, and `X-Frame-Options: DENY`.
- **Static asset isolation:** `server.py` serves only allowlisted static asset
  extensions inside `h-app/clients/webui/` and rejects `..` traversal, hidden
  files, symlinks, and Python/Markdown source files (`403`/`404`).
- **Bearer-only auth:** API tokens are sent strictly via
  `Authorization: Bearer <token>` headers — including SSE streams parsed over
  `fetch()` + `ReadableStream` (never `?token=` in URLs and never logged to
  the console).
- **XSS-safe Markdown:** `markdown.js` HTML-escapes all untrusted input before
  emitting tags and restricts `<a href>` links strictly to `http://` and
  `https://` schemes.

## Wave 1A API contract

| Feature | Endpoints |
|---|---|
| Connection verification | `GET /whoami` |
| Agent roster & lifecycle | `GET /agents`, `POST /agents`, `DELETE /agents/{agent}` |
| Local model providers | `GET /providers` |
| Context memory (`headless` / `openshell`) | `GET /agents/{agent}/contexts`, `GET /agents/{agent}/contexts/{context}`, `DELETE /agents/{agent}/contexts/{context}` |
| Agent chat & live replies | `POST /agents/{agent}/envelopes` (`{kind: "Message", payload: {text, context?}}`, omitting `as` for default API identity), `GET /agents/api/messages`, `GET /agents/api/messages/stream` |
| Office-wide traffic feed | `GET /messages`, `GET /messages/stream` |
| Task board | `GET /board` |
| Watchdog alerts | `GET /alerts`, `GET /alerts/stream` |
