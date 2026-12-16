# lib

Shared code that's imported *between* modules, but doesn't belong in `core/`
(it's not wire format or switch mechanics) and doesn't own a port the way
everything in `modules/` does. If several modules need the same logic and
none of them should own it exclusively, it goes here.

| directory/file | what it holds |
|---|---|
| `agentlifecycle/` | start/stop/pause/resume desired-state logic for a participant, callback-driven, no port of its own |
| `ingress_snapshot.py` | the atomic "drain everything queued" primitive, used by any port's own delivery handler |
| `board_interaction.py` | centralized board/ticket operations -- `add_ticket` (write an incoming `AddTicket` to a board), `normalize_ticket`/`serialize_ticket` (the one ticket shape every reader/writer of a board entry uses, including `office`'s own board commands) |

| `attachment_schema.py` | attachment wire/schema limits (size, mime type, base64 validation), shared by any port that delivers attachments |
| `audit.py` | `build_record`/`append`/`read`/`redact` -- the action audit (#27): validates one submitted record, masks secrets in it (best-effort patterns), appends it to the agent's `audit` stream (5000/agent, optional `H_MESH_AUDIT_FILE` JSONL copy) and reads it back. Used by `POST/GET /agents/{agent}/audit` and `office audit`. Not tamper-evident; see `modules/api/README.md` |
| `coop_tokens.py` | `grant`/`revoke`/`list_tokens`/`verify` -- per-cooperation API tokens (`coop.<token-id>.<secret>`): one token lets one remote office act as one enrolled `api` participant, `Message` kind only. Only the SHA-256 of the secret is stored (`coop-tokens` hash); `modules/api/server.py`'s `authorize` resolves the bearer to a principal and enforces the scope. See `modules/api/README.md` |
| `tls_context.py` | `check_ca_file(path)` (readable PEM with a usable cert, else `TlsConfigError`), `resolve_ca_file(per_office, environ=None)` (per-office value, else `H_MESH_CA_CERT`, else None), `build_context(ca_file=None)` -> a verifying `ssl.SSLContext` (system store, or only the given CA). Verification is never off; no downgrade to http. Used by the office CLI and the relay |
| `reply_correlation.py` | `record_delivered`/`was_delivered` -- one `SET key source EX DELIVERED_TTL_SECONDS` per (recipient agent, stream_id) backing opt-in reply correlation, so a reply can't claim an id delivered by one API client while answering a different one, and provenance expires (1h) rather than being retained by count. Openers (`modules/tmux/port.py`, `modules/openshell/port.py`) record a delivery; `modules/api/port.py`'s `deliver_api` is the only reader, validating a claimed `in_reply_to` -- including the source it claims -- against it before that claim ever reaches a client |
| `chat_memory.py` | `ChatMemory` -- a hot-tier, TTL-evicted turn buffer per (pod, tenant, agent, chat_id), adapted from h-nat's `h-memory` design onto `core.keys.prefix()` and a synchronous Redis client. `chat_id` is always caller-named (e.g. a `Message` payload's `context`), never derived from envelope fields -- see `modules/claude_sdk/port.py`. `list_chat_ids` (SCAN-based) enumerates an agent's live contexts, backing both `modules/claude_sdk/port.py`'s `ListContexts` envelope kind and `modules/api/server.py`'s `/agents/{agent}/contexts`. `commit_exchange(chat_id, user_text, assistant_text, *, stream_id, ttl_seconds, hot_keep_count=None)` atomically (one Lua script) writes the raw user and assistant turns (`ts_ns`, `ts_ns+1`), index entries, TTLs and pruning, deduplicated by `stream_id` per (pod, tenant, agent, chat_id) via a `chat-dedup.c<chat>.s<stream>` marker: returns `True` when committed, `False` on a retry (nothing written); `ttl_seconds < 1` or an empty `stream_id` raises `ValueError`. `forget(chat_id)` deletes every turn key of the chat (indexed ones and any trimmed out of the index but not yet expired), the index key and the chat's dedup keys (SCAN, never KEYS), and returns the number of keys removed (`0` for an unknown chat, so it is idempotent). Forgetting clears the dedup markers, so a `stream_id` can be committed again afterwards; it is not atomic against a concurrent commit. `commit_exchange` and `forget` reject an empty or dotted `chat_id`/`stream_id` (`ValueError`), keeping key globs unambiguous. A wrong-typed index or bad script argument errors before any write. `write_turn` stays for `chat_cycle`. `TTL_SECONDS_MAX`/`HOT_KEEP_COUNT` are the shared fixed defaults every current caller uses. Long-term/semantic memory (what happens after a turn's TTL elapses) is deliberately out of scope; see the module docstring |
| `chat_cycle.py` | `run_chat_cycle` -- read a chat_id's prior turns from a `ChatMemory`, dispatch the assembled prompt through any `str -> str` callable, persist both turns. Reimplements the pattern of h-nat's h-orchestrator `h_chat_cycle` natively (no NAT plugin scaffolding here); dispatcher-agnostic, no Claude-specific knowledge. `modules/claude_sdk/port.py` is the first caller |
| `doc_store.py` | content-addressed document store behind `office doc` -- put/get/info/ls by SHA-256, hash prefix or name; tenant-scoped `docs`, `docs.meta`, `docs.names` hashes |
| `paths.py` | filesystem paths and agent workdir resolution (`get_workdir_root`, `get_agent_workdir`, `ensure_workdir_ownership`) |
| `profile_env.py` | account profile -> Claude/Codex config-dir and profile-scoped credential env, shared by tmux windows and the claude_sdk port |

`add_ticket` reports a positive `RPUSH` result as a confirmed board write. An
exception or impossible nonpositive result after the call is outcome-unknown,
not proof of rejection: the opener exception remains generic so receive
custody preserves the exact envelope in the tenant `unresolved` list. Only a
failure proven before an effect may use the explicit dead-letter path. After a
positive result proves creation, both success-log and task-audit observations
are independently best-effort: their failure cannot reclassify the created
ticket as unresolved, and one observer cannot prevent the other from running.
