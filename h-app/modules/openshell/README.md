# OpenShell module

This module provides the NVIDIA OpenShell SDK wrapper (`client.py`), sandbox
reconciler (`reconciler.py`), and one-shot `h-agent run` delivery port
(`port.py`) for agents whose `port_type` is `openshell`. The package
(`modules/openshell/__init__.py`) loads `port.py` lazily (PEP 562):
`from modules.openshell import SUPPORTED_CLIS, build_h_agent_run_command` still
works, but importing the package does not import the port, so
`python -m modules.openshell.port` starts without a runpy `RuntimeWarning`.

Each delivery runs one headless `h-agent run` turn inside the agent's
long-lived OpenShell sandbox via `ExecSandbox`:

```sh
h-agent run <cli> [--model M] [--effort E] [--input-format json] --stream -
```

Supported CLIs are `claude`, `codex`, `agy`, and `grok`. Native `--session`
is never passed, and `--model` is omitted whenever a local `provider` is
configured so `AGENT_PROVIDER_MODEL` governs model selection.

Run one delivery kick with `h-app` on `PYTHONPATH`:

```sh
python -m modules.openshell.port AGENT
```

The runner reads `POD`, `TENANT`, and optionally `REDIS_URL`, then uses the
shared delivery lock before consuming queued ingress envelopes. The runtime
needs `openshell>=0.0.116,<1` and `redis`.

## Sandbox base image requirements

`modules/openshell/port.py` invokes `h-agent run` inside the sandbox. The
sandbox base image configured via `OPENSHELL_SANDBOX_IMAGE` MUST have:

- `h-agent` installed on `PATH` (supporting `h-agent run <cli> --stream -` and
  `--input-format json`).
- The vendor CLIs you intend to run (`claude`, `codex`, `agy`, and/or `grok`)
  installed on `PATH`.
- Standard POSIX shell utilities (`/bin/sh`, `mkdir`, `base64`, `chmod`, `mv`,
  `rm`/`shred`) and a writable `/sandbox` home directory.

## Environment configuration

### Gateway connection

- `OPENSHELL_GATEWAY_ENDPOINT` (required to connect to the default gateway; it
  or any registered cluster enables the `openshell_reconciler` daemon in
  `services/daemons.py`). It is **bare `host:port`** (`172.16.1.29:17670`,
  `[::1]:17670`), never a URL: the gRPC SDK cannot resolve a `http://` or
  `https://` scheme (`errors resolving https://...`), so the client refuses one
  with a clear message before dialling.
- TLS and bearer authentication:
  - `OPENSHELL_GATEWAY_TLS_CA`
  - `OPENSHELL_GATEWAY_TLS_CERT`
  - `OPENSHELL_GATEWAY_TLS_KEY`
  - `OPENSHELL_GATEWAY_BEARER_TOKEN`

  The default gateway is held to the **same fail-closed policy as a registered
  cluster** (below): plaintext gRPC only for the literal loopback hosts
  `127.0.0.1`, `localhost` and `::1`; any other endpoint requires
  `OPENSHELL_GATEWAY_TLS_CA`; `OPENSHELL_GATEWAY_TLS_CERT` and `_KEY` are set
  together (mTLS); every TLS path is absolute, normalized and a regular file
  reached without a symlink, and the key has no group/other permission bits
  (`chmod 600`). `OpenShellClient` refuses to build a channel otherwise
  (`OpenShellUnavailable`), so a remote gateway is never reached in
  plaintext, and `GET /clusters` lists such a default as `valid: false` with
  the reason. An empty TLS variable counts as unset. (Upgrade note: an office
  that pointed a non-loopback endpoint at a plaintext gateway, used relative
  TLS paths or a group-readable key must fix the environment.)

**Exposing an OpenShell v0.1.12 gateway over a LAN or any remote link (mTLS):**
the gateway certificate must name the address clients dial. Start the gateway
with `--server-san <lan-ip>` (or the DNS name you use) for every address it is
reached on, otherwise the TLS handshake fails with a hostname mismatch even
though the CA is trusted. Point `tls_ca` / `OPENSHELL_GATEWAY_TLS_CA` at the CA
that signed it and give the client pair as `tls_cert` + `tls_key`.

### Named remote clusters (`lib/openshell_clusters.py`)

Besides the env-backed `default` gateway above, an office can register up to 32
named clusters (`POST /clusters`, operator only; see
`docs/telegram-office-api.md` section 11). They live in the Redis hash
`<pod>:<tenant>:openshell.clusters`, one JSON row per cluster, and an agent is
bound to one with `cluster` on `StartAgent` / `POST /agents` (only for
`port_type: openshell`; omitted means `default`). The binding is the key
`<agent>:openshell.cluster`, published in the same atomic step as the
registration and deleted by `StopAgent`.

A row holds `endpoint`, `tls_ca`, `tls_cert`, `tls_key`, `bearer_token_env`,
`image`, `policy_json`, `description`. **No secret is ever stored in Redis**:
the TLS fields are host file **paths** and `bearer_token_env` is the **name** of
an environment variable (`OPENSHELL_CLUSTER_TOKEN_[A-Z0-9_]+`) that is read from
the process environment only when a connection is built. Rules, enforced when a
cluster is written, when it is read back, and again at connect time:

- `endpoint` is bare `host:port`, port 1-65535; no scheme, userinfo, path,
  query, fragment or whitespace.
- TLS fails closed: plaintext is allowed only for the literal `127.0.0.1`,
  `localhost` and `::1`; every other endpoint needs `tls_ca`; `tls_cert` and
  `tls_key` are set together (mTLS).
- TLS files are absolute, normalized paths to regular files with no symlink in
  the path, opened with `O_NOFOLLOW | O_NONBLOCK` and checked with `fstat` (a
  FIFO, socket or device is refused without blocking); `tls_key` must have no
  group or other permission bits (`chmod 600`). `OpenShellClient.from_cluster`
  repeats the check right before it hands the paths to the SDK. (The SDK
  reads the files itself, so a swap between that check and its read by a user
  who can already write the key's directory is not closed.)
- A configured `bearer_token_env` whose variable is unset or empty is an error,
  never a silent downgrade to an unauthenticated connection.
- `image` and `policy_json` (validated with `parse_policy_json`) override
  `OPENSHELL_SANDBOX_IMAGE` / `OPENSHELL_SANDBOX_POLICY_JSON` for that cluster
  only; a cluster that sets neither uses the env defaults.

A row that no longer validates is isolated: it is reported (API listing, reconciler
log and summary) and its agents are left alone, while every other cluster keeps
working. `remove_cluster` refuses while any enrolled `openshell` agent is bound
to the cluster; after `StopAgent`, wait one reconcile interval for the retired
sandbox to be deleted from that cluster before removing the cluster itself,
otherwise the sandbox is left behind on a gateway the office no longer knows.

### Sandbox reconciler (`services/openshell_reconciler.py`)

`services/daemons.py` supervises `openshell_reconciler` when
`OPENSHELL_GATEWAY_ENDPOINT` is non-empty or at least one named cluster is
registered, so offices that do not use OpenShell are completely unaffected. The
registry is probed when the daemons start (Redis, 2 s timeout, any failure is
"no"): registering the first cluster of an office that has no default gateway
takes effect at the next `h-mesh start`; later clusters are picked up by the
running reconciler on its next pass.

- `OPENSHELL_SANDBOX_IMAGE`: container image reference passed as
  `SandboxTemplate(image=...)` when creating missing sandboxes. If unset, the
  gateway uses its configured default template.
- `OPENSHELL_SANDBOX_POLICY_JSON`: optional JSON object passed as policy kwargs
  to `OpenShellClient.create_sandbox()` (`filesystem_read_only`,
  `filesystem_read_write`, `include_workdir`, `run_as_user`, `run_as_group`,
  `network_allow`).
- `OPENSHELL_POLL_SECONDS`: reconcile interval in seconds (falls back to
  `REGISTRY_POLL_SECONDS`, default `5`).

### Default network policy guidance

When `OPENSHELL_SANDBOX_POLICY_JSON` is omitted, `create_sandbox()` omits
`SandboxSpec.policy` entirely so the sandbox inherits the base image's baked-in
default policy.

If you supply any filesystem or process override in
`OPENSHELL_SANDBOX_POLICY_JSON`, OpenShell replaces the entire baked-in default
policy -- including outbound network access -- and containers without an
explicit `network_allow` rule exit immediately on creation. Always include
explicit `network_allow` endpoints covering the model/vendor API hosts (or your
local provider endpoint) whenever setting a custom policy, for example:

```json
{
  "run_as_user": "sandbox",
  "run_as_group": "sandbox",
  "network_allow": {
    "inference": {
      "endpoints": [
        {"host": "api.anthropic.com", "port": 443}
      ],
      "binaries": ["/**"]
    }
  }
}
```

Omit `protocol` on port-443 HTTPS endpoints for L4 TLS passthrough (OpenShell
v0.1.12 rejects `protocol: "https"` as unknown; use `protocol: "rest"` only
when L7 HTTP/REST inspection is intended). Each entry in `network_allow`
accepts either the legacy list of endpoint dicts or a rule object
`{"endpoints": [...], "binaries": [...]}` (where each binary entry is a path
string like `"/usr/bin/curl"` or `"/**"`, or `{"path": "..."}`). On
**OpenShell v0.1.12+**, Landlock/netfilter rejects outbound connections with
`EACCES` unless `binaries` is populated on the matching `NetworkPolicyRule`.
For a plaintext **local HTTP provider** on v0.1.12 (with the OpenShell `0.1.x`
SDK, which exposes the `NETWORK_TLS_MODE_SKIP` enum value on `NetworkEndpoint.tls`),
specify a hostname together with `protocol: "rest"`,
`tls: "NETWORK_TLS_MODE_SKIP"`, `allowed_ips`, and `binaries`:

```json
{
  "network_allow": {
    "local_llm": {
      "endpoints": [
        {
          "host": "local-llm",
          "port": 8000,
          "protocol": "rest",
          "tls": "NETWORK_TLS_MODE_SKIP",
          "allowed_ips": ["172.16.0.11"]
        }
      ],
      "binaries": ["/**"]
    }
  }
}
```

### Reconciler ownership and lifecycle

`OpenShellReconciler` converges sandboxes in `workspace_name(pod, tenant)` to
the Redis registry (`core.registry.member_types`):

- Ensures the workspace exists idempotently via `ensure_workspace()`.
- Tags every sandbox it creates with ownership labels carrying the full names
  (avoiding truncation ambiguity from the 19-character sandbox name limit):
  - `h-mesh.managed-by=openshell-reconciler`
  - `h-mesh.pod=<pod>`
  - `h-mesh.tenant=<tenant>`
  - `h-mesh.agent=<agent>`
- Creates missing sandboxes for enrolled `port_type == "openshell"` agents
  without persisting any credentials in the sandbox creation environment, and
  seeds `/sandbox/.h-mesh/git/<agent>.gitconfig` inside each managed sandbox
  (atomic `0644` write, once per sandbox id) with a lowest-precedence fallback
  Git identity (`<agent>` / `116771890+h-network@users.noreply.github.com` before
  `[include] path = /etc/gitconfig`).
- Starts stopped/suspended sandboxes for enrolled non-paused agents.
- **Self-heals failed sandboxes.** A sandbox in `SANDBOX_PHASE_ERROR` (or
  `SANDBOX_PHASE_FAILED`, when the installed proto has it; the phase as an int or
  its string form) is deleted and created again from the same ownership labels, the
  cluster's image and policy, and its git identity is seeded anew; the agent is
  listed in the pass summary's `recreated`. The typical cause is an unclean kill of
  a remote gateway: on restart it cannot reattach (`sandbox runtime is already
  bound to another supervisor process`) and leaves the sandboxes in `ERROR`
  (`Ready=False, reason=StartFailed`) for good. Everything h-mesh keeps for the
  agent is in Redis on the office host, so recreating loses nothing there; the
  old sandbox's own filesystem is gone. Transitional phases (`PROVISIONING`,
  `STARTING`, `STOPPING`, `DELETING`), `UNKNOWN`/`UNSPECIFIED` and anything not
  owned by this `(pod, tenant, agent)` are never touched, and a **paused** agent's
  failed sandbox is left alone (no compute is started for it).
  Recreation is rate-limited per `(cluster, agent)` so a broken image or policy
  cannot thrash a gateway every poll: the first attempt is immediate, then the
  wait doubles, 10 s, 20 s, 40 s, 80 s, 160 s, capped at 300 s. A `READY` sandbox
  clears the backoff only once it has stayed `READY` past the wait it earned (a sandbox still `PROVISIONING`/`STARTING`, or in any unknown phase, never does) (an
  image that starts `READY` and dies seconds later keeps its backoff), and the
  state of an agent that is retired or moved is dropped. A delete that finds the
  sandbox already gone goes on to create; a delete or create the gateway fails is
  logged (`sandbox_recreate_failed`), added to the summary's `errors`, and retried
  after the backoff. If the create fails after the delete, the sandbox is absent and
  the ordinary missing-sandbox create takes over, but it obeys the same backoff:
  it waits until the wait is over and each failed create there doubles it.
- **Watches a failed sandbox for 10 s before deleting it** (`FAILED_GRACE_SECONDS`,
  per `(cluster, agent)` and sandbox id). Right after a gateway restart the gateway is
  still starting and its sandboxes read `ERROR` at once; on v0.1.12 a `DeleteSandbox`
  that lands before the gateway's driver watch is subscribed is lost and wedges the
  sandbox in `DELETING` until the gateway's own 5-minute reaper (measured: a delete
  339 ms after the restart took 319 s to heal, one 2 s after startup took 22 s). So the
  first pass that sees a failed sandbox only records it; a pass at least 10 s later
  deletes it (and the backoff above applies from then on). A different sandbox id
  restarts the grace; the record is dropped when the sandbox is no longer failed, is
  gone, or its delete was sent (the next failure gets a fresh grace), and for retired
  agents and unregistered clusters. A paused agent's failed sandbox is left alone and
  starts no timer. Healing therefore takes about 10 s longer than the poll interval.
- **Waits for an asynchronous delete before it creates.** `DeleteSandbox` on
  openshell-gateway v0.1.12 can merely accept the request (`reason: accepted`) and
  move the sandbox to `SANDBOX_PHASE_DELETING`; creating the same name at once is
  `ALREADY_EXISTS`. After the delete, a recreate polls `get_sandbox` every 0.25 s
  for up to 5 s (`DELETE_POLL_SECONDS`, `DELETE_WAIT_SECONDS`; no sleep at all when
  the delete was synchronous, and the sleep is the reconciler's stop event, so
  SIGTERM ends it at once) and creates only once the sandbox is gone. A sandbox that
  is still there after 5 s (`sandbox_recreate_delete_pending`, listed in `errors`),
  a gateway that fails, or a sandbox that is no longer the one that was deleted
  (another id or owner: never clobbered) aborts the recreate without calling
  `create_sandbox`; the backoff above governs the retry.
- **Recovers a sandbox stuck in `SANDBOX_PHASE_DELETING`.** v0.1.12 can leave a
  sandbox in `DELETING` until the delete is sent again. A sandbox this agent owns that
  is seen in `DELETING` (per `(cluster, agent)` and sandbox id) is left alone for
  `STUCK_DELETING_GRACE_SECONDS` (10 s, counted from the delete this reconciler sent,
  or from when it was first seen); after that, unless the agent is paused, it is
  replaced like a failed one: delete again, wait for it to be gone, create, all under
  the same backoff. The bookkeeping is cleared as soon as the sandbox is anything but
  `DELETING` (or absent) and pruned for retired agents and unregistered clusters.
- **Seeds the git identity only into a `READY` sandbox.** A sandbox that is
  `PROVISIONING`, `STARTING`, `DELETING`, `UNKNOWN` or in any other phase is never
  exec'd into (the gateway answers `FAILED_PRECONDITION: sandbox is not ready`), so
  there is no failed exec on every poll; the seed happens on the first pass that sees
  it `READY`.
- Deletes sandboxes ONLY when they carry this `(pod, tenant)`'s exact ownership
  labels and their agent is no longer enrolled with `port_type == "openshell"`.
  Sandboxes from other pods/tenants or without ownership labels are never
  deleted. (`OpenShellClient.list_sandboxes()` flattens the `Page(items=[...],
  next_page_token)` objects the 0.1.x SDK's pager yields and treats a workspace
  that does not exist yet as empty, so retired sandboxes are found and the very
  first reconcile of a new tenant works.)

With named clusters one pass covers the default gateway (when configured) and
every registered cluster, each with its own client, workspace and error
isolation: an unreachable or misconfigured cluster is reported in the summary
(`clusters[name].errors`, top-level `errors`) and retried next pass without
touching the others. Each agent is only reconciled on its bound cluster (or the
default when unbound), using that cluster's `image` and `policy`; an agent
bound to a missing, corrupt or unreadable cluster is reported and never created
or deleted elsewhere, and a sandbox for an agent that is bound to a *different*
cluster is retired from the one it should not be on.

### Delivery routing (`port.py`)

`deliver_openshell` resolves the agent's cluster strictly from Redis at the
moment of delivery. An unbound agent uses the default gateway; a bound agent
uses `OpenShellClient.from_cluster` for exactly that cluster and the default
gateway client is never built for it. A binding or cluster that is missing,
corrupt, or whose TLS files / token variable fail validation dead-letters the
message (`gateway_unavailable`) rather than routing it to another cluster.

### Agent lifecycle (`StartAgent` / `StopAgent`)

The first enrolled colleague of any colleague port type, `openshell` included, claims the
office lead when none is set (see `lib/agentlifecycle/README.md`): an `openshell` lead is what
`GET /agents` reports as `lead` and what the Watchdog escalates to. The claim happens in the same
atomic step as the registry row and the cluster binding, so an `openshell` start that is rejected
because its named cluster is not registered claims nothing, and `StopAgent` of the lead clears it.

`lib/agentlifecycle/lifecycle.py` accepts `port_type="openshell"` with `cli`
in `claude`, `codex`, `agy`, `grok`, plus `profile`, `provider`, `model`,
`effort`, `skip_permissions`, and `claude_tools`. Tmux-only `resume` and
host-local `cwd` are rejected pre-mutation. An optional `cluster` (a registered
cluster name; `default` and unknown or corrupt names are refused) is accepted
only for `openshell`, re-checked inside the publish script so a cluster removed
a moment earlier cannot be bound, and published atomically with the
registration. `StopAgent` atomically clears all Redis configuration resources
(including the cluster binding) without invoking tmux window callbacks, after
which `openshell_reconciler` deletes the retired sandbox from its cluster.

## Per-exec credential isolation and environment

Credentials are never placed in `create_sandbox(..., environment=...)`; they
are scoped strictly to one `ExecSandbox` call:

- Profile suffix rule: `(profile or "default").upper().replace("-", "_")`.
- **Credential precedence** (highest to lowest):
  1. **Local provider**: when Redis `provider` is set, it is resolved by
     `lib/provider_config.py` on every exec (runtime `provider-add` /
     `provider-rm` are live; otherwise host `PROVIDER_<UPPER>_URL` -- required,
     a missing one dead-letters pre-exec rather than falling back to vendor
     billing -- `_TOKEN`, `_MODEL`, and `_SMALL_MODEL`) and forwarded as
     `AGENT_PROVIDER_*`; vendor credentials and `AGENT_ACCOUNT` are never
     injected, and `--model` is omitted. For `claude`, `codex`, and `grok`,
     the exec also receives the sandbox-local config home
     (`CLAUDE_CONFIG_DIR=/sandbox/.claude`, `CODEX_HOME=/sandbox/.codex`, or
     `GROK_HOME=/sandbox/.grok` -- never a host path) so upstream `h-agent`
     skips `h_agent_account.py prepare` under OpenShell's Landlock sandbox.
  2. **Explicit staged credentials** (when no local `provider` is configured):
     - **Claude**: reads `CLAUDE_OAUTH_TOKEN_<SUFFIX>` and injects
       `CLAUDE_CODE_OAUTH_TOKEN` into the single exec environment (omitting
       `AGENT_ACCOUNT`).
     - **Codex**, **agy**, and **grok**: read `CODEX_AUTH_JSON_<SUFFIX>`,
       `AGY_AUTH_JSON_<SUFFIX>`, or `GROK_AUTH_JSON_<SUFFIX>`, write the
       credential file with `0600` permissions immediately before exec
       (`/sandbox/.codex/auth.json`,
       `/sandbox/.gemini/antigravity-cli/antigravity-oauth-token`, or
       `/sandbox/.grok/auth.json`), set `CODEX_HOME=/sandbox/.codex` or
       `GROK_HOME=/sandbox/.grok` (omitting `AGENT_ACCOUNT` so `h-agent` reads
       the staged `auth.json` instead of its private default directory), and
       wipe the file in a `finally` block afterward.
  3. **Named unstaged `AGENT_ACCOUNT`**: when neither a local `provider` nor an
     explicit staged credential applies and the agent's named `profile` resolves
     to a validated `h-agent` private account, the exec receives
     `AGENT_ACCOUNT=<profile>` (with conflicting vendor credential/endpoint vars
     scrubbed and no host config paths leaked). Because `h-agent` executes
     inside the OpenShell sandbox, using an unstaged named `AGENT_ACCOUNT`
     requires a matching private account directory to exist inside the sandbox
     itself (not merely on the host).
- Every exec receives `AGENT_NAME=<agent>`, plus `GIT_CONFIG_SYSTEM=/sandbox/.h-mesh/git/<agent>.gitconfig`
  only after confirming the file exists and is readable inside the sandbox
  (seeding it atomically if absent and omitting `GIT_CONFIG_SYSTEM` on seed
  failure so `/etc/gitconfig` is never masked; `/etc/gitconfig`,
  `/sandbox/.gitconfig`, repo `.git/config`, and `GIT_AUTHOR_*`/`GIT_COMMITTER_*`
  still override it), plus `AGENT_SKIP_PERMISSIONS` and `AGENT_CLAUDE_TOOLS`
  when configured in Redis.

## Live runs: `--stream`, presence and cancellation

Every turn (`Message`, `Command`, `Attachment`) runs `h-agent run --stream` and
is driven over the gateway's server-streaming `ExecSandbox` RPC through
`OpenShellClient.exec_sandbox_stream()`, which returns a cancellable
`ExecStream` (the raw gRPC call; `exec_sandbox()` stays buffered for the small
setup/credential/wipe execs). stdout is split into
JSON Lines and folded by the shared `lib.h_agent_contract.StreamAccumulator`,
so a `--stream` run is judged by the same rules as the headless port: only
a terminal event whose declared `status` matches its type counts (a missing,
null or contradictory status, a non-zero exit, a wrong provider or a stream
with no terminal event is a failed run), partial drafts are never promoted, and
`usage` is kept on failure and cancel.

- **Live events:** accepted events are reduced with `live_event()` and published
  to `runs.stream` (per agent) and the tenant `events` stream, the same as the
  headless port, so `/agents/{agent}/runs/stream`, `/events/stream` and
  `/agents/{agent}/ag-ui` work for `openshell` agents. The terminal event is held
  until the final validation: `run.completed` is never emitted for a run that
  later fails validation or is cancelled.
- **Presence:** the agent's `presence` hash is `working` from just before the
  stream opens and `idle` afterwards, on every outcome, and state transitions
  publish one best-effort `event: presence` entry onto the tenant `events`
  stream (`lib/presence_events.py`).
- **Cancellation:** `POST /agents/{agent}/runs/{id}/cancel` sets the
  `lib.run_control.cancel_key` marker (by `stream_id` or h-agent `run_id`). It is
  checked before anything is written or executed (an `Attachment` is not even
  written into the sandbox), again right before the RPC is dispatched (git
  seeding and credential writes take time; the credential file is still wiped),
  polled every 0.5s while the stream is read, and checked once more after the
  stream ends and before `ChatMemory` is committed or a reply is sent. On cancel the `ExecSandbox` RPC is cancelled;
  the message is dead-lettered as cancelled and nothing is committed or sent.
  **Boundary:** cancelling the RPC does not by itself signal the process inside
  the sandbox (unlike headless, no `SIGTERM` reaches `h-agent`, so no
  `run.cancelled` with usage arrives from it); what the gateway does to the
  remote process is the gateway's behaviour.
- **Failure model:** the prompt is UTF-8 encoded before any sandbox call, so a
  lone surrogate is a clean pre-effect `DeadLetter`. A transport failure after
  the stream opened (or a malformed stream: a second `exit` record, or any
  event after the first, payload-less ones included) publishes `run.failed` (`gateway_unavailable`) and
  stays an unresolved delivery, since the command may have run. Usage a
  terminal line had already reported before the failure is kept: it is in that
  `run.failed` and in `headless.usage`.
- **Bounded memory:** empty stdout/stderr chunks are dropped at the source (and
  again before the buffer), and the reader thread hands output to the consumer
  through a buffer bounded by 1 MiB AND 1024 items, so a slow consumer stalls
  the RPC (gRPC flow control pushes back) instead of buffering the run; the buffer is closed on
  every exit so the reader can never be stranded on it when a run is
  cancelled. `ExecStream` retains no stdout and `STDERR_KEEP_BYTES` (64 KiB) of
  stderr; `exec_sandbox_stream` is not pinned to the sandbox's owner replica
  (the SDK documents that a non-owner replica relays the call).
- **SDK layouts:** both openshell 0.0.116 (exec addressed by sandbox *id*, no
  workspace; request fields `sandbox_id` + `timeout_seconds`) and 0.1.x (sandbox
  *name* + keyword-only `workspace`; `workspace_scope`, `sandbox`,
  `execution_timeout`) are supported. `exec_sandbox` picks by the SDK `exec`
  signature and `exec_sandbox_stream` by the proto descriptor; the client
  remembers the id -> name of every sandbox it hands out so callers keep
  passing ids.
- **Timeout:** the gateway is asked for a 3600s execution timeout; the local
  deadline adds 15s of headroom, then the RPC is cancelled.

## Conversation memory (`ChatMemory`), usage, and envelopes

- **`Message` without `context`**: runs in the default rolling `"office"`
  context (below), with the prompt `[from <source>] <text>`; only an envelope with
  no usable `stream_id` falls back to plain-text stdin to `h-agent run <cli>
  --stream -` with no memory read or write. A message from `watchdog` is run the
  same way and gets no reply (`watchdog_alert_handled` is logged): it is not an
  enrolled mailbox.
- **`Message` with `context`** (every explicit client context stays separate from the default one; a client that names `"office"` itself joins the default `office` context): validates `context` (`1..62` chars, no
  dots, `validate_segment(f"c{context}")`) and `stream_id` pre-exec, reads
  oldest-first turns from plain-Redis `ChatMemory`, formats strict complete
  `(user, assistant)` pairs via `lib/h_agent_contract.py` (converting finite
  numeric assistant `ts` to UTC `completed_at` and dropping unknown fields or
  orphan turns), pipes `{"prompt": ..., "history": [...]}` with
  `--input-format json --stream -`, and commits raw `(text, response)` via
  `ChatMemory.commit_exchange(..., stream_id=...)` ONLY on validated
  `completed` success (`HeadlessResult.ok`). Failed, cancelled, malformed, or
  contradictory runs preserve raw `usage` and dead-letter cleanly without
  committing, recording delivery provenance, or sending a reply.
- **Long-term memory (vector memory)**: for a turn in a context (the default `office` one included) the port, on the
  office host (nothing is added to the sandbox, its image or `network_allow`),
  (1) asks the shared memory indexer (`lib/port_memory.py`) for the agent's older
  exchanges of THIS `context` that the hot buffer no longer holds and prepends
  them to the prompt as one quoted, untrusted `[Recalled memory ...]` block
  (top 3, at most 4 KiB, scoped strictly to this agent and context, 0.15 s
  connect / 1 s read / 1.2 s for the whole call, skipped silently when the daemon is down; never part of
  `history`, and the raw `text` is what `ChatMemory` commits);
  (2) after the commit, queues the exchange on `mem.queue` for indexing
  (`source_id` = `s<stream_id>`, only for a newly committed exchange); (3) opt-in rollover: with
  `HEADLESS_ROLLOVER_TOKENS=N` (`context_tokens >= N`) or
  `HEADLESS_ROLLOVER_BYTES=N` (`history_bytes_included`, else
  `rendered_prompt_bytes`, both optional h-agent `658f5537` metrics) the hot
  buffer is trimmed to the newest 2 exchanges, only after the exchange was
  committed and queued. A turn with no usable `stream_id` (plain text, no context) does none of this.
  `H_MESH_MEMORY_ENABLED=0` disables all three; `H_MESH_PORT_MEMORY_RECALL=0`
  disables recall only. Rollover is not an instant-recovery guarantee: the exchange is queued with `XADD`, which succeeds on Redis 8 even when `memory_indexer` is not running (jobs wait in `mem.queue`, capped at 10,000 entries, and are indexed once the daemon runs), so a turn trimmed from the hot buffer is recallable only after the indexer has drained its job. Retention and deletion: hot `ChatMemory` turns expire on their TTL (at most 24 h) and `DELETE /agents/{agent}/contexts/{context}` clears hot turns ONLY; the long-term vector memory of a context is removed with `DELETE /agents/{agent}/memory?context=...`, and a job still pending in `mem.queue` is indexed after such a delete, so let the queue drain first (or repeat the delete).
- **`ListContexts`**: replies with `{"contexts": [...]}` from
  `ChatMemory.list_chat_ids()`.
- **`Command`**, **`Attachment`**, and **`AddTicket`**: `Command` sends raw
  text without the `[from ...]` prefix; `Attachment` writes atomically
  under `/sandbox/attachments/<stream_id>/<filename>` before running `h-agent`;
  `AddTicket` delegates to `lib.board_interaction.add_ticket`.
- **Usage accounting**: whenever `h-agent run --stream -` reports a `usage`
  object (on completed, failed, or cancelled runs), the raw unmodified `usage`
  payload with ISO-8601 UTC `ts` is prepended (newest first, `LPUSH` + `LTRIM`)
  to `prefix(pod, tenant, agent=agent, resource="headless.usage")` capped at
  500 entries, matching `modules/headless/port.py` and `office usage`.
- **Memory source id**: the exchange committed to `ChatMemory` carries the same `source_id`
  (`s<stream_id>`) it is indexed under, so a later swap to tmux never indexes it a second time.
- **Reply correlation**: `record_delivered()` runs before sending the
  correlated `Message` reply, so `deliver_api` validates OpenShell replies with
  the same provenance check as tmux. The reply sets `in_reply_to` to the incoming
  `stream_id`, keeps the delivered envelope's `correlation_id`, and carries its
  remaining `ttl`/`hops`. It goes through the same gate as the headless port
  (`lib/reply_policy.should_auto_reply`): no reply to `watchdog`, to an envelope
  delivered with `ttl <= 1` (a one-way `[board]` notice), or to an envelope that is
  itself a reply (valid `in_reply_to`) unless it came from a direct `api` client --
  logged as `auto_reply_suppressed` with the reason. See "Reply budget and the reply
  gate" in `modules/headless/README.md`.
