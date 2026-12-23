# QR device pairing

A phone or desktop client (h-ui) pairs with an h-mesh office by scanning a QR code, then holds its own
**revocable bearer token**. The wire contract is the one h-agent's `serve-pair` defines
(`h-agent-dev/serve-pair`, `docs/pairing.md`), so one scanner pairs with either backend; what is h-mesh's own is
the **scope** a paired device gets (below) and the discovery value `backend: "mesh"`.

Implementation: `h-app/lib/device_pairing.py`, wired in `h-app/modules/api/server.py` and `h-app/services/api.py`.
A disposable client fixture is `h-app/tools/pair_mock.py`.

## 1. The flow

1. The API listens with TLS (`API_TLS_CERT` / `API_TLS_KEY`). At startup it hashes the **leaf** certificate and
   prints the bound origin and `cert_sha256` (public values, never a secret). It reads the certificate **once** into a
   private `0600` copy (in a `0700` temp directory, removed on shutdown) and both hashes and serves that copy, so the
   pinned hash and the served certificate are the same bytes even if certbot rotates the original in between. Without
   TLS, pairing is off: `POST /api/v1/pair` answers `503 pairing_unavailable`. With `API_TLS_CERT` set but **unusable**
   (unreadable, not a regular file, too large, not PEM, or a symlink to any of those) the API **refuses to start**
   (exit status 1, `refusing to start: API_TLS_CERT is not usable` in the log): it never serves the original path
   unpinned, and never pairs without the validated copy.
2. An operator on the host runs `h-mesh pair` (or `h-mesh-pair`, wrapping `PairingControlClient` over
   `$H_MESH_RUN_DIR/api-pair.sock`) to ask the running API for an **invitation**. The reply carries the QR payload
   (rendered directly in the terminal via `qrencode -t ANSIUTF8` on stdin when `qrencode` is installed) and the code
   for manual entry.
3. The client scans the QR code, **pins** `cert_sha256` (no CA is trusted), connects to `url` and sends
   `POST /api/v1/pair` with the code and a device name.
4. The reply carries `device_id` and the device's `token`, **once**. Every later call uses
   `Authorization: Bearer <token>`.

## 2. The QR payload (v1)

Exactly four keys, in this order, compact JSON, no `backend` key:

```json
{"v":1,"url":"https://office.example.com:8443","cert_sha256":"<64 lowercase hex>","code":"ABCD2345EF"}
```

* `url`: an HTTPS **origin**: a DNS hostname (lowercased) or a usable IPv4 address and an optional port without
  leading zeros (`:08443` is refused); no userinfo, path, query or fragment (IPv6 literals are not accepted).
  An unspecified (`0.0.0.0`), multicast or reserved (`240.0.0.0/4`, the limited broadcast included) IPv4 address is
  refused.
* `cert_sha256`: the SHA-256 of the DER of the first certificate in `API_TLS_CERT`, 64 lowercase hex characters.
  A symlink (Let's Encrypt's `live/` links) is followed; a file that is not a regular file (a FIFO is refused
  without blocking), is over 256 KiB or holds no PEM certificate is never pinned. **Such an unusable or unsafe
  certificate does not silently disable pairing: `services/api.py` exits `1` (fail closed) and serves nothing.** The private key is not copied: if the original pair is rotated between the copy
  and the bind, uvicorn refuses the mismatched pair and the API stops, rather than serving anything that differs from
  the pin.
* `code`: ten characters of `ABCDEFGHJKLMNPQRSTUVWXYZ23456789` (no `I`, `O`, `0`, `1`), drawn with `secrets`.
  Shown for manual entry as `XXXXX-XXXXX`. The API accepts upper or ASCII lower case, with or without that one
  middle hyphen.

## 3. `POST /api/v1/pair`

Unauthenticated: the code is the credential. `Content-Type: application/json`, at most **1024 bytes**, a JSON object
with **exactly** the keys `code` and `name`.

* `name`: 1-64 printable ASCII characters (`0x20`-`0x7e`) with no leading or trailing space. A name already in use
  (compared case-insensitively) gets ` (2)`, ` (3)`, ... appended, the base cut so the result stays within 64.

`201`, with `Cache-Control: no-store`:

```json
{"device_id": "0123456789abcdef", "name": "Alice's iPhone", "token": "<opaque bearer, shown once>"}
```

`name` is the name as stored (possibly suffixed). `device_id` is 16 lowercase hex characters.

Every refusal has the same shape and also carries `Cache-Control: no-store`:
`{"error": {"code": "...", "message": "..."}}`.

| status | `code` | when |
|---|---|---|
| 400 | `invalid_request` | wrong `Content-Type`, not JSON, over 1024 bytes, not exactly `{code, name}`, a malformed code or name. Never spends or counts against a code |
| 401 | `invalid_code` | the code matches nothing: wrong, or a spent code remembered for longer than 120 s. Only wrong codes **number 1-4** in a minute are `401`; the fifth is `429`. **Identical** whether or not an invitation is pending, so a probe learns nothing |
| 410 | `code_spent` | the code was used, was replaced by a newer invitation, expired, or was retired by the throttle, within the last 120 s (counted from that event; for an invitation nobody claimed before it expired, from the first claim after it) |
| 429 | `pairing_throttled` | miss **#5** in a minute (itself the `429`, not a `401`), and every request during the 60 s cooldown after it (below), whatever code is sent |
| 503 | `pairing_unavailable` | **TLS is not enabled** (no `API_TLS_CERT` / `API_TLS_KEY`: nothing was consumed, there is no invitation), **or** the 128-device limit is reached, **or** device storage is unavailable or failed ambiguously. In the last two the code **was consumed first**, so the next request with it answers `410`: ask for a new invitation |

### The invitation

* One **active** invitation per listener, **120 s**. Issuing another replaces it; the old code then answers `410`.
* It lives in the API process's memory and is bound to that process and its certificate. **Restarting the API
  discards it** (the old code is then `401`, not even remembered as spent); paired devices are untouched.
* Redeeming is **single-winner**: of any number of simultaneous requests carrying the live code exactly one pairs;
  the rest get `410`. The matching invitation is retired **before** the device is stored, so a full store, a Redis
  outage or a lost reply can never leave the same code usable a second time.
* A spent (used, replaced, expired or retired) code is remembered for one invitation lifetime (120 s) from the moment
  it was spent; after that it is just an unknown code again (`401`). An invitation that expired unclaimed is retired
  when it is first claimed, so two claims at 241 s are both `410`, and `401` only 120 s after that.
* **Throttle**: wrong codes 1-4 within a sliding 60 s (a miss ages out at exactly 60 s) are each `401`; the **fifth**
  retires the active invitation, starts a 60 s **listener-wide** cooldown and is itself the `429`, not a `401`. Every request until
  the cooldown ends is `429` (even with the right code, which by then answers `410` once the cooldown is over).
  **No invitation can be issued during the cooldown** (the control socket answers `error: "pairing_throttled"`, see
  section 5). Malformed requests (`400`) and spent codes (`410`) are not guesses.

## 4. Devices and tokens

Devices are in Redis under `prefix(pod, tenant, "api", "devices")` (hash `device_id -> JSON`). The token is
`secrets.token_urlsafe(32)`; only its **SHA-256** is stored, compared in constant time. The raw token exists in the
pairing response and nowhere else, so a Redis dump cannot be replayed.

* At most **128** devices. A row in Redis that is corrupt (bad key, JSON, name or digest, non-ASCII bytes) is skipped
  on its own: it is never listed, never authenticates and never stops another device working (it still counts toward
  the 128). A pairing writes one row under one `device_id` chosen together with the token, so even a lost reply can
  never leave two rows for one token. A row's name must pass the same check as a new one (1-64 printable ASCII
  characters, no leading or trailing space), so a valid digest on a row with a padded or blank name does not
  authenticate either.
* Rotating or changing `API_TOKEN` does **not** revoke a paired device, and revoking a device does not touch
  `API_TOKEN` or another device.
* Revoking deletes the record: the token is `401` on the next request, and that device's open SSE streams end
  (section 6). It also leaves a short-lived (5 minute) **tombstone** for that `device_id`, so a pairing whose reply
  was lost after its write landed cannot be retried back into existence once the operator has revoked it: the
  retry fails (`503`) and the token never works again. A registration also gives up (`503`) once a retry has been
  going for more than 30 s, safely inside the tombstone's life, rather than risk a write after it expired.

## 5. The local control socket

`$H_MESH_RUN_DIR/api-pair.sock` (`~/.h-mesh/run/<tenant>/` by default), mode `0600`, only same-UID peers
(`SO_PEERCRED`; where the platform cannot report the peer the socket serves nobody), refusing a symlinked path and replacing only a socket nobody listens on, exactly like the memory
indexer's. Started with the API when pairing is on, removed on shutdown (only the socket it created).
Newline-delimited JSON; `PairingControlClient` is the helper:

| method | params | result |
|---|---|---|
| `issue` | `url` (optional when the API binds one specific host, required for a wildcard bind) | `{url, cert_sha256, code, grouped_code, expires_in, qr_json}` |
| `devices` | | `[{device_id, name, created_at}]`, oldest first; never a token or digest |
| `revoke` | `device_id` | `{revoked: bool, device_id}`; also closes that device's open streams at once |

Every reply is `{"ok": true, "result": ...}` or `{"ok": false, "error": "<code>", "message": "..."}`; the `message` is
optional (`url_required` and `unknown_method`, for one, omit it). The `error` is the
**control socket's own code**, not an HTTP status: `pairing_throttled` (the cooldown), `pairing_unavailable` (the device
store failed), `url_required` (a wildcard bind and no `url`), `invalid_request`, `unknown_method`. `PairingControlClient`
raises `PairingControlError(code, message)`. The numbers in section 3 belong to `POST /api/v1/pair` only.

## 5a. Operator CLI (`h-mesh pair`)

The host-side `h-mesh pair` command (also installed as `h-mesh-pair`, implemented in `h-app/services/pair_cli.py`) wraps
the local control socket for day-to-day pairing and device management:

```sh
# Issue a 120 s invitation (renders QR via qrencode on stdin + prints manual fields)
h-mesh pair --tenant mytenant --url https://office.example.com:8443

# Issue using the API's non-wildcard bind address, or output structured JSON
h-mesh pair --tenant mytenant
h-mesh pair --tenant mytenant --url https://office.example.com:8443 --json

# List paired devices (human table or {"devices":[...]})
h-mesh pair --devices --tenant mytenant
h-mesh pair --devices --tenant mytenant --json

# Revoke one paired device by its 16-lowercase-hex device_id
h-mesh pair --revoke 0123456789abcdef --tenant mytenant
```

* **Socket resolution & verification:** `--socket PATH` and `--tenant` are mutually exclusive (passing both exits `2`).
  `--socket PATH` overrides `$TENANT` and `$H_MESH_RUN_DIR`. Without `--socket`, `$H_MESH_RUN_DIR/api-pair.sock` takes
  precedence over the tenant-derived path (`~/.h-mesh/run/<tenant>/api-pair.sock`) even when `--tenant` is given.
  Before sending any command, `PairingControlClient` refuses missing, non-socket, symlinked, or wrong-UID paths, pins
  the socket inode across `connect()`, and verifies the connected peer's effective UID via `SO_PEERCRED` (failing
  closed if unavailable or mismatched).
* **Mutual exclusion:** `--url`, `--devices`, and `--revoke` are mutually exclusive. `--url` (HTTPS origin) and
  `--revoke` (16 lowercase hex) are validated before any IPC call.
* **TTY guard, QR rendering & privacy:** human issue mode refuses to run when stdout is not a TTY (before contacting
  the API, so a redirected invocation neither leaks a pairing code into logs/pipes nor replaces an active invitation).
  Pass `--json` explicitly for non-TTY automation; treat its stdout as sensitive (it carries the live one-time `code`
  and `qr_json` and must never be written to logs or shared output). In interactive human mode, `h-mesh pair` prints a
  private-display warning, pipes the compact QR v1 JSON to `qrencode -t ANSIUTF8` via **stdin** (never in argv, no
  shell) when `qrencode` is on `PATH` (falling back gracefully with a hint when absent), and always prints `URL`,
  `SHA-256`, grouped `Code` (`XXXXX-XXXXX`), and `Expires in 120s`. No pairing codes or secrets are ever written to
  files or logs.
* **Exit codes:** `0` on success, `2` on invalid CLI arguments/flags, `1` on non-TTY human issue refusal,
  control-socket errors (`url_required`, `pairing_throttled`, `pairing_unavailable`, socket unreachable/unverified), or
  when `--revoke` does not find the device.

## 6. What a paired device may call

A device is a person's phone, not the operator. Anything not listed is `403` before any handler runs.

| allowed | |
|---|---|
| `GET /health`, `/whoami`, `/capabilities` | `/whoami` adds `kind: "device"`, `device_id`, `device_name` |
| `GET /agents` (with every target's `tuning.accounts` empty: a device never learns the host's account names), `/agents/{agent}`, `/agents/{agent}/activity`, `/activity/stream`, `/usage`, `/runs/stream` | |
| `GET /messages`, `/messages/stream`, `/agents/{agent}/messages`, `/messages/stream`, `/events/stream`, `/alerts`, `/alerts/stream`, `/usage`, `/deliveries/{stream_id}` | |
| `GET /board`, `GET`/`POST /agents/{agent}/board`, `PATCH`/`DELETE /agents/{agent}/board/{ticket}` | |
| `GET /agents/{agent}/contexts`, `GET`/`DELETE /agents/{agent}/contexts/{context}` | hot turns only |
| `POST /agents/{agent}/ag-ui`, `POST /agents/{agent}/runs/{run_id}/cancel` | |
| `GET /documents`, `/documents/{ref}`, `/documents/{ref}/raw` | read only |
| `GET /agents/{agent}/memory/search`, `GET /memory/search` | read only; not advertised as a grant |
| `POST /agents/{agent}/envelopes` | kinds `Message`, `AddTicket`, `Attachment` to a concrete agent; `PauseAgent`, `ResumeAgent` to `host` only |

Denied (`403`): hiring and retiring agents (`POST /agents`, `DELETE /agents/{agent}`), the live port swap (`POST /agents/{agent}/port` and a `SwitchPort` envelope), `StartAgent` / `StopAgent`,
any other envelope kind (`Command`, ...), a broadcast to `all`, a message to `host` / `api` / `relay`, an envelope
with `as`, `kid` or `sig`, `/providers`, `/coops`, `/offices`, `/agents/{agent}/audit`, `POST /documents`,
`POST` / `DELETE /memory`, `DELETE /agents/{agent}/memory`, `/agents/{agent}/dead`, and the API docs routes.

`GET /capabilities` for a device: `backend: "mesh"`, `api_version: "2.0"`, `session_scope: "target"`,
`caller: {role: "device", participant: null, kinds: [...]}`, the operator's per-target grants and
`office_grants` = `overview`, `agents_read`, `board_read`, `board_write`, `documents`, `usage`, `alerts`,
`messages_feed`, `events_stream`, `deliveries`, `terminal_watch`. It has **no** `agents_admin`, `providers`,
`broadcast`, `offices`, `coops`, `memory`, `agents_switch_port` or `clusters`, and **no** `accounts` or `memory` key.

**Streams.** Every SSE stream a device opens (`/events/stream`, `/messages/stream`, `/alerts/stream`,
`/agents/{agent}/messages/stream`, `.../activity/stream`, `.../runs/stream`, and an `ag-ui` run) is tied to its token.
On revocation, that device's streams end with `event: error` / `{"error": "token revoked"}` (an `ag-ui` stream ends
with one `RUN_ERROR`, code `token_revoked`) within a second, and **only** that device's: other devices' and the
operator's streams continue, and **no running job is cancelled** (a revoked device loses its stream, not the work
behind it; a client that merely disconnects from an `ag-ui` stream still cancels its run, as before). The revocation
is checked after every read and before every frame, so nothing that was already read or buffered is sent after it.
A revocation made by another process (straight in Redis) is noticed at the next recheck (about a second), also in the
middle of a long batch, a final drain or the wait for an `ag-ui` run's authoritative reply, and a check is always made
immediately before a read error or a timeout would cancel a job.

An `ag-ui` stream ends with **exactly one** terminal frame: if the device is revoked before `RUN_FINISHED` or
`RUN_ERROR` reached the client (even if the server had already produced it), the client gets one `RUN_ERROR` with
code `token_revoked`; if it had already received a terminal frame, nothing more is sent.

## 7. Discovery

A scanner can tell a mesh office from an h-agent one with `GET /capabilities` (`backend: "mesh"`). `pair_mock.py`
answers `GET /capabilities` with the real `capabilities_response` of a paired device (`office`, `instance_id`,
`caller`, `grants`, `limits`...) for client development:

```sh
python h-app/tools/pair_mock.py --scenario ok        # ok | expired | used | throttled
```

It prints the QR JSON, serves `POST /api/v1/pair` and `GET /capabilities` on a self-signed loopback certificate
(needs the `openssl` CLI) and keeps nothing.
