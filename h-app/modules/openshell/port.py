"""One-shot `h-agent run` delivery against a long-lived OpenShell sandbox.

OpenShell exec starts a fresh process and returns when it exits; unlike tmux,
there is no persistent pane into which a message can be pasted. Each delivery
executes `h-agent run <cli> ... --stream -` inside the agent's sandbox (assuming
`h-agent` is baked into the sandbox image), sharing the pure contract helpers
in `lib/h_agent_contract.py` with `modules/headless/port.py`.

The run is driven over the gateway's server-streaming `ExecSandbox` RPC
(`OpenShellClient.exec_sandbox_stream`): stdout is split into `--stream` JSON
Lines, folded by the shared `StreamAccumulator` into the one trustworthy
`HeadlessResult`, and republished live (`runs.stream` + tenant `events`) with
`working`/`idle` presence, exactly like the headless port. A cancel marker
(`lib.run_control.cancel_key`) is polled while the stream is read and once
more before anything is committed; on cancel the RPC is cancelled. Nothing is
committed to `ChatMemory`, replied, or announced `run.completed` before the
final post-exit validation.

Conversation continuity is owned by h-mesh via plain-Redis `ChatMemory`
(`lib/chat_memory.py`):
- When a `Message` payload omits `context` (or `context` is null), it is bound
  to the agent's default rolling `"office"` context (the same memory handling
  as an explicit context, below); only an envelope with no usable `stream_id`
  (nothing to dedup the exchange on) runs as plain-text stdin to
  `h-agent run <cli> --stream -` with no memory read or write. A client's own
  explicit `context` stays a separate context.
- When `context` is provided, recent turns are read from `ChatMemory`,
  formatted as oldest-first complete `(user, assistant)` pairs, and piped via
  `--input-format json --stream -`. Raw `(text, response)` is committed via
  `ChatMemory.commit_exchange(..., stream_id=...)` ONLY on validated
  `completed` success (`HeadlessResult.ok`).
- Native `--session` is never passed.
"""

from __future__ import annotations

import base64
import collections
from dataclasses import replace
from datetime import datetime, timezone
import json
import os
import queue
import signal
import sys
import threading
import time

import redis
from openshell import ExecChunk, ExecResult

from core.channels import DeadLetter, receive, send
from core.dispatch import delivery_lock
from core.keys import prefix, validate_segment
from core.logging import configure_logging, log_record
from lib.attachment_schema import validate_attachment_payload
from lib.board_interaction import add_ticket
from lib.chat_memory import HOT_KEEP_COUNT as CHAT_MEMORY_HOT_KEEP_COUNT
from lib.chat_memory import TTL_SECONDS_MAX as CHAT_MEMORY_TTL_SECONDS
from lib.chat_memory import ChatMemory
from lib.git_identity import sandbox_git_config_path, sandbox_git_identity_seed_command
from lib.h_agent_contract import (
    HEADLESS_CLIS as SUPPORTED_CLIS,
    STREAM_LINE_MAX_BYTES,
    HeadlessResult,
    StreamAccumulator,
    build_headless_command,
    build_json_stdin,
    live_event,
    parse_json_result,
    safe_error,
)
from lib.port_memory import (
    enqueue_exchange_memory,
    exchange_source_id,
    maybe_rollover_hot_memory,
    recall_for_turn,
    with_recalled_context,
)
from lib.profile_env import agent_account_conflict_vars, resolve_claude_profile_env
from lib.openshell_clusters import ClusterError, bound_cluster, get_cluster
from lib.presence_events import decode_presence_state, publish_presence_transition
from lib.provider_config import ProviderConfigError, env_key, resolve_provider
from lib.reply_correlation import record_delivered
from lib.reply_policy import reply_fields, should_auto_reply
from lib.run_control import cancel_key

from .client import OpenShellClient, OpenShellUnavailable
from .naming import sandbox_name, workspace_name

MODULE = "openshell"
USAGE_RESOURCE = "headless.usage"
USAGE_MAX_ENTRIES = 500

# A hung run must not hold the delivery lock forever. The gateway is asked to
# enforce RUN_TIMEOUT_SECONDS itself; the local deadline adds headroom so the
# gateway's own verdict normally arrives first.
RUN_TIMEOUT_SECONDS = 3600
LOCAL_DEADLINE_HEADROOM_SECONDS = 15.0
# Live run events, shared with modules/headless/port.py (see /events/stream).
RUNS_STREAM_RESOURCE = "runs.stream"
EVENTS_RESOURCE = "events"
EVENTS_MAXLEN = 1000
CANCEL_POLL_SECONDS = 0.5
CANCEL_GRACE_SECONDS = 5.0
# Backpressure and retention bounds: the reader may hold this many bytes of
# stream output ahead of the consumer, and a run keeps this much stderr.
QUEUE_MAX_BYTES = 1 << 20
# ... and this many items, so a burst of empty (zero-byte) chunks cannot grow it either.
QUEUE_MAX_ITEMS = 1024
STDERR_KEEP_BYTES = 65536

_CODEX_AUTH_PATH = "/sandbox/.codex/auth.json"
_AGY_AUTH_PATH = "/sandbox/.gemini/antigravity-cli/antigravity-oauth-token"
_GROK_AUTH_PATH = "/sandbox/.grok/auth.json"
_CREDENTIAL_FILE_PATHS = {
    "codex": _CODEX_AUTH_PATH,
    "agy": _AGY_AUTH_PATH,
    "grok": _GROK_AUTH_PATH,
}
_CREDENTIAL_ENV_VARS = {
    "codex": "CODEX_AUTH_JSON",
    "agy": "AGY_AUTH_JSON",
    "grok": "GROK_AUTH_JSON",
}
_SANDBOX_CONFIG_HOME_ENV = {
    "claude": ("CLAUDE_CONFIG_DIR", "/sandbox/.claude"),
    "codex": ("CODEX_HOME", "/sandbox/.codex"),
    "grok": ("GROK_HOME", "/sandbox/.grok"),
}


def build_h_agent_run_command(
    cli: str,
    *,
    model: str | None = None,
    effort: str | None = None,
    input_format: str | None = None,
    provider: object | None = None,
    stream: bool = True,
) -> list[str]:
    """Build the `h-agent run` argv for one OpenShell ExecSandbox turn.

    ``--stream`` (JSON Lines events) by default; ``stream=False`` yields the
    single-object ``--json`` form.
    """
    return build_headless_command(
        cli,
        input_json=(input_format == "json"),
        model=model,
        effort=effort,
        provider=provider,
        stream=stream,
    )


def _read_resource(r, pod: str, tenant: str, agent: str, resource: str) -> str | None:
    raw = r.get(prefix(pod, tenant, agent=agent, resource=resource))
    if raw is None:
        return None
    return raw.decode() if isinstance(raw, bytes) else str(raw)


def _agent_cli(r, pod: str, tenant: str, agent: str) -> str:
    cli = _read_resource(r, pod, tenant, agent, "launch")
    return cli or "claude"


def _agent_profile(r, pod: str, tenant: str, agent: str) -> str | None:
    profile = _read_resource(r, pod, tenant, agent, "profile")
    return profile or None


def _agent_provider_name(r, pod: str, tenant: str, agent: str) -> str | None:
    provider = _read_resource(r, pod, tenant, agent, "provider")
    if not provider:
        return None
    stripped = provider.strip()
    return stripped or None


def _agent_model(r, pod: str, tenant: str, agent: str) -> str | None:
    model = _read_resource(r, pod, tenant, agent, "model")
    if not model:
        return None
    stripped = model.strip()
    return stripped or None


def _agent_effort(r, pod: str, tenant: str, agent: str) -> str | None:
    effort = _read_resource(r, pod, tenant, agent, "effort")
    if not effort:
        return None
    stripped = effort.strip()
    return stripped or None


def _agent_skip_permissions(r, pod: str, tenant: str, agent: str) -> bool | None:
    raw = _read_resource(r, pod, tenant, agent, "skip-permissions")
    if raw is None:
        return None
    return raw == "1"


def _agent_claude_tools(r, pod: str, tenant: str, agent: str) -> str | None:
    # Presence, not truthiness: "" (published, unrestricted) differs from absent.
    return _read_resource(r, pod, tenant, agent, "claude-tools")


def _profile_env_suffix(profile: str | None) -> str:
    return (profile or "default").upper().replace("-", "_")


def _resolve_provider_env(tenant: str | None, provider_name: str | None) -> dict[str, str] | None:
    """Resolve a named provider into sandbox AGENT_PROVIDER_* vars.

    Resolved per call through ``lib.provider_config`` (runtime ``provider-add``
    and ``provider-rm`` are live). A provider name that resolves to nothing
    fails pre-exec with DeadLetter rather than silently falling back to vendor
    billing.
    """
    if not provider_name:
        return None
    try:
        provider = resolve_provider(tenant or os.environ.get("TENANT", "default"), provider_name)
    except ProviderConfigError as exc:
        raise DeadLetter(f"provider {provider_name!r} cannot be resolved: {exc}") from None
    if provider is None:
        raise DeadLetter(
            f"provider {provider_name!r} has no {env_key(provider_name)}_URL configured"
        )
    env: dict[str, str] = {"AGENT_PROVIDER_URL": provider["url"].rstrip("/")}
    if provider["token"]:
        env["AGENT_PROVIDER_TOKEN"] = provider["token"]
    if provider["model"]:
        env["AGENT_PROVIDER_MODEL"] = provider["model"]
        if provider["small_model"]:
            env["AGENT_PROVIDER_SMALL_MODEL"] = provider["small_model"]
    return env


# The rolling context a Message that names none is bound to (see the module docstring). Kept equal to
# modules/headless/port.py's (a test pins that).
DEFAULT_CONTEXT = "office"
# Fire-and-forget: the watchdog's escalations run a turn but are never answered (`watchdog` is not an enrolled
# mailbox, so a reply would only dead-letter).
WATCHDOG_SOURCE = "watchdog"


def _validate_context_id(raw_context: object) -> str | None:
    """Validate an optional Message payload `context` identifier pre-exec.

    Matches `ChatMemory` (`c<context>` resource segment, 1-62 chars, no dots,
    allowing all-digit IDs like "42" and names like "all").
    """
    if raw_context is None:
        return None
    try:
        if not isinstance(raw_context, str) or not raw_context or "." in raw_context:
            raise KeyError(raw_context)
        validate_segment(f"c{raw_context}")
        return raw_context
    except KeyError:
        raise DeadLetter(f"invalid context: {raw_context!r}") from None


def _has_usable_stream_id(stream_id: object) -> bool:
    try:
        _validate_memory_stream_id(stream_id)
    except DeadLetter:
        return False
    return True


def _validate_memory_stream_id(stream_id: object) -> str:
    """Require a valid deterministic stream_id before executing a context turn.

    Never mint a random fallback dedup ID: retries of the same message would
    otherwise duplicate turns in ChatMemory.
    """
    try:
        if not isinstance(stream_id, str) or not stream_id or "." in stream_id:
            raise KeyError(stream_id)
        validate_segment(f"s{stream_id}")
        return stream_id
    except KeyError:
        raise DeadLetter(
            f"remembered message has invalid or missing stream_id: {stream_id!r}"
        ) from None


def _record_usage(
    r,
    pod: str,
    tenant: str,
    agent: str,
    *,
    cli: str,
    stream_id: str | None,
    result: HeadlessResult,
) -> None:
    """Prepend raw unmodified `usage` to the agent's bounded `headless.usage` list.

    Newest first (LPUSH + LTRIM 0..499) with UTC ISO-8601 `ts`, matching
    `modules/headless/port.py` and `office usage --since`.
    """
    if result.usage is None:
        return
    row = {
        "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "agent": agent,
        "cli": cli,
        "stream_id": stream_id,
        "run_id": result.run_id,
        "provider": result.provider,
        "model": result.model,
        "requested_model": result.requested_model,
        "duration_ms": result.duration_ms,
        "status": result.status,
        "usage": result.usage,
        "usage_is_incomplete": result.usage_is_incomplete,
    }
    raw_row = json.dumps(row, separators=(",", ":"))
    key = prefix(pod, tenant, agent=agent, resource=USAGE_RESOURCE)
    try:
        if hasattr(r, "pipeline"):
            pipe = r.pipeline(transaction=True)
            pipe.lpush(key, raw_row)
            pipe.ltrim(key, 0, USAGE_MAX_ENTRIES - 1)
            pipe.execute()
        elif hasattr(r, "lpush"):
            r.lpush(key, raw_row)
            if hasattr(r, "ltrim"):
                r.ltrim(key, 0, USAGE_MAX_ENTRIES - 1)
        else:
            r.rpush(key, raw_row)
    except Exception as exc:
        log_record(
            MODULE,
            "openshell_usage_record_failed",
            destination=agent,
            stream_id=stream_id,
            reason=type(exc).__name__,
        )


def _sandbox_before_effect(client: OpenShellClient, sbx_name: str):
    """Resolve the sandbox before submission; failure here proves no effect began."""
    try:
        return client.get_sandbox(sbx_name)
    except OpenShellUnavailable as exc:
        raise DeadLetter(f"gateway_unavailable_before_submission: {exc}") from exc


def _write_credential_file(
    client: OpenShellClient, sandbox_id: str, path: str, content: bytes
) -> None:
    directory = path.rsplit("/", 1)[0]
    encoded = base64.b64encode(content)
    script = 'mkdir -p "$1" && umask 077 && base64 -d > "$2" && chmod 600 "$2"'
    result = client.exec_sandbox(
        sandbox_id,
        ["/bin/sh", "-c", script, "sh", directory, path],
        stdin=encoded,
    )
    if result.exit_code != 0:
        raise OpenShellUnavailable(
            f"failed to write credential file {path!r}: {result.stderr or result.stdout}"
        )


def _wipe_credential_file(client: OpenShellClient, sandbox_id: str, path: str) -> None:
    """Best-effort removal, attempted even when the headless exec fails."""
    script = 'shred -u "$1" 2>/dev/null || rm -f "$1" 2>/dev/null || true'
    try:
        client.exec_sandbox(sandbox_id, ["/bin/sh", "-c", script, "sh", path])
    except OpenShellUnavailable:
        pass


def _ensure_sandbox_git_identity(
    client: OpenShellClient, sandbox_id: str, agent: str
) -> bool:
    """Verify or seed the sandbox fallback gitconfig before exec.

    Returns True only when the file is confirmed readable inside the sandbox.
    On failure, logs a warning and returns False so the caller omits
    ``GIT_CONFIG_SYSTEM`` rather than pointing Git at a missing file that would
    mask ``/etc/gitconfig``.
    """
    try:
        cmd, encoded = sandbox_git_identity_seed_command(agent)
        result = client.exec_sandbox(sandbox_id, cmd, stdin=encoded)
    except (OpenShellUnavailable, ValueError) as exc:
        log_record(
            MODULE,
            "openshell_git_identity_seed_failed",
            destination=agent,
            reason=str(exc),
        )
        return False
    if getattr(result, "exit_code", 1) != 0:
        detail = getattr(result, "stderr", "") or getattr(result, "stdout", "")
        log_record(
            MODULE,
            "openshell_git_identity_seed_failed",
            destination=agent,
            reason=f"exit={getattr(result, 'exit_code', '?')} {detail}".strip(),
        )
        return False
    return True


def _build_exec_env(
    *,
    agent: str,
    cli: str,
    profile: str | None,
    provider_env: dict[str, str] | None,
    skip_permissions: bool | None,
    claude_tools: str | None,
    git_config_system: str | None = None,
) -> dict[str, str]:
    env: dict[str, str] = {"AGENT_NAME": agent}
    if git_config_system:
        env["GIT_CONFIG_SYSTEM"] = git_config_system
    if provider_env:
        env.update(provider_env)
    if skip_permissions is not None:
        env["AGENT_SKIP_PERMISSIONS"] = "1" if skip_permissions else "0"
    if claude_tools is not None:
        env["AGENT_CLAUDE_TOOLS"] = claude_tools
    cred_env_name = _CREDENTIAL_ENV_VARS.get(cli)
    has_staged_cred = bool(
        provider_env is None
        and cred_env_name
        and os.environ.get(f"{cred_env_name}_{_profile_env_suffix(profile)}")
    )
    if has_staged_cred:
        # Explicitly direct upstream h-agent to the staged sandbox config home
        # so it reads the staged auth.json instead of its private default dir.
        staged_home = _SANDBOX_CONFIG_HOME_ENV.get(cli)
        if staged_home is not None:
            env[staged_home[0]] = staged_home[1]
        return env
    profile_env = resolve_claude_profile_env(
        profile, cli=cli, has_local_provider=bool(provider_env),
    )
    if "AGENT_ACCOUNT" in profile_env:
        for conflict_var in agent_account_conflict_vars(cli):
            env.pop(conflict_var, None)
        env["AGENT_ACCOUNT"] = profile_env["AGENT_ACCOUNT"]
    elif provider_env:
        # OpenShell Landlock sandboxes forbid walking/creating `/`: setting the
        # sandbox-local config home makes upstream h-agent skip
        # `h_agent_account.py prepare <cli> default` for local-provider runs.
        sandbox_home = _SANDBOX_CONFIG_HOME_ENV.get(cli)
        if sandbox_home is not None:
            env[sandbox_home[0]] = sandbox_home[1]
    elif cli == "claude" and provider_env is None and "CLAUDE_CODE_OAUTH_TOKEN" in profile_env:
        env["CLAUDE_CODE_OAUTH_TOKEN"] = profile_env["CLAUDE_CODE_OAUTH_TOKEN"]
    return env


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _set_presence(r, pod: str, tenant: str, agent: str, state: str) -> None:
    """Best-effort live presence: ``working`` while a run is in flight, else ``idle``."""
    now = _now_iso()
    key = prefix(pod, tenant, agent=agent, resource="presence")
    previous_state: str | None = None
    previous_known = False
    try:
        previous_state = decode_presence_state(r.hget(key, "state"))
        previous_known = True
    except Exception as exc:  # read failure must not block updating presence hash
        log_record(
            MODULE, "warning", destination=agent,
            reason=f"presence read failed: {type(exc).__name__}",
        )
    try:
        r.hset(
            key,
            mapping={"state": state, "since": now, "last_activity": now},
        )
    except Exception as exc:  # presence is advisory; it must never fail a delivery
        log_record(
            MODULE, "warning", destination=agent,
            reason=f"presence write failed: {type(exc).__name__}",
        )
        return
    if previous_known:
        publish_presence_transition(
            r,
            pod=pod,
            tenant=tenant,
            agent=agent,
            state=state,
            previous_state=previous_state,
            since=now,
            last_activity=now,
            ts=now,
        )


class _RunEvents:
    """Publishes a run's privacy-reduced events, best effort, to both live streams.

    Same shape as the headless port's publisher. Non-terminal events go out as
    they arrive; the terminal one is HELD, because a ``run.completed`` line can
    still turn out wrong (non-zero exit, a result that does not validate, a
    timeout, a cancel). ``finish`` publishes exactly one terminal event, built
    from the final ``HeadlessResult``.
    """

    TERMINAL = ("run.completed", "run.failed", "run.cancelled")

    def __init__(self, r, pod: str, tenant: str, agent: str, *, stream_id, correlation_id, context):
        self.r, self.agent = r, agent
        self.runs_key = prefix(pod, tenant, agent=agent, resource=RUNS_STREAM_RESOURCE)
        self.events_key = prefix(pod, tenant, resource=EVENTS_RESOURCE)
        self.base = {
            "agent": agent, "stream_id": stream_id,
            "correlation_id": correlation_id, "context": context,
        }
        self.last_sequence = 0
        self.run_id: str | None = None
        self.provider: str | None = None
        self.held: dict | None = None
        self.finished = False

    def publish(self, event: dict) -> None:
        """`event` is already `live_event`-reduced."""
        self.last_sequence = max(self.last_sequence, event.get("sequence", 0))
        self.run_id = self.run_id or event.get("run_id")
        self.provider = self.provider or event.get("provider")
        if event.get("type") in self.TERMINAL:
            self.held = event
            return
        self._send(event)

    def _send(self, event: dict) -> None:
        record = {"ts": _now_iso(), **self.base, **event}
        try:
            pipe = self.r.pipeline(transaction=False)
            pipe.xadd(
                self.runs_key, {"event": json.dumps(record, separators=(",", ":"))},
                maxlen=EVENTS_MAXLEN, approximate=True,
            )
            pipe.xadd(
                self.events_key, {"data": json.dumps({"event": "run", **record}, separators=(",", ":"))},
                maxlen=EVENTS_MAXLEN, approximate=True,
            )
            pipe.execute()
        except Exception as exc:
            log_record(
                MODULE, "warning", destination=self.agent,
                reason=f"run event publish failed: {type(exc).__name__}",
            )

    def finish(self, result: HeadlessResult) -> None:
        """Publish the one terminal event that matches the final outcome."""
        if self.finished:
            return
        self.finished = True
        if result.ok:
            kind = "run.completed"
        elif result.status == "cancelled":
            kind = "run.cancelled"
        else:
            kind = "run.failed"
        held = self.held or {}
        event = {
            "run_id": result.run_id or self.run_id or "unknown",
            "provider": result.provider or self.provider or "h-mesh",
            "sequence": held.get("sequence", self.last_sequence + 1),
            "type": kind, "status": kind.split(".", 1)[1],
        }
        duration = result.duration_ms
        if isinstance(duration, int) and not isinstance(duration, bool) and duration >= 0:
            event["duration_ms"] = duration
        if isinstance(result.usage, dict):
            event["usage"] = result.usage
        if kind == "run.failed":
            # result.error was already reduced to typed, bounded fields by safe_error.
            event["error"] = safe_error(result.error) or {"code": "run_failed"}
        self._send(event)


def _encode_stdin(stdin_text: str) -> bytes:
    """The prompt as UTF-8 bytes. A message may carry a JSON-escaped lone surrogate that
    cannot be encoded: refuse it before anything is executed (a clean, pre-effect dead letter)."""
    try:
        return stdin_text.encode("utf-8")
    except UnicodeEncodeError:
        raise DeadLetter("message text is not valid Unicode and cannot be sent to h-agent") from None


def _cancelled_result(acc: StreamAccumulator | None, returncode: int, stderr: str) -> HeadlessResult:
    result = HeadlessResult(
        returncode=returncode, status="cancelled",
        run_id=acc.run_id if acc else None, provider=acc.provider if acc else None,
        error={"code": "cancelled", "message": "cancelled by request"}, stderr=stderr,
    )
    return acc.keep_reported(result) if acc else result


class _UnresolvedRun(OpenShellUnavailable):
    """The exec stream failed after the run may have started; carries what was reported.

    ``result`` is the failed ``HeadlessResult`` (with any usage / duration a
    terminal line had already reported) so the caller can still publish
    ``run.failed`` and record usage while re-raising: the delivery stays
    unresolved, not dead.
    """

    def __init__(self, message: str, result: HeadlessResult):
        super().__init__(message)
        self.result = result


class _BoundedItems:
    """Hand-off between the RPC reader thread and the consumer, bounded by BYTES and ITEMS.

    ``put`` blocks while the buffer holds ``QUEUE_MAX_BYTES`` or ``QUEUE_MAX_ITEMS``
    (an item is always admitted into an empty buffer, so one oversized chunk
    cannot deadlock) --
    that stalls the reader, which stops pulling from the gRPC stream and lets
    its flow control push back on the sandbox. ``close`` wakes a blocked
    ``put`` and makes it (and every later one) return False, so the reader
    thread can never be stranded on a full buffer when the consumer is gone.
    """

    def __init__(self, max_bytes: int, max_items: int = QUEUE_MAX_ITEMS):
        self._max = max_bytes
        self._max_items = max_items
        self._items: collections.deque = collections.deque()
        self._bytes = 0
        self._closed = False
        self._cond = threading.Condition()

    def put(self, kind: str, value=None) -> bool:
        size = len(value.data) if isinstance(value, ExecChunk) else 0
        with self._cond:
            while (
                self._items
                and (self._bytes + size > self._max or len(self._items) >= self._max_items)
                and not self._closed
            ):
                self._cond.wait(0.2)
            if self._closed:
                return False
            self._items.append((kind, value, size))
            self._bytes += size
            self._cond.notify_all()
            return True

    def get(self, timeout: float):
        with self._cond:
            if not self._items:
                self._cond.wait(timeout)
            if not self._items:
                raise queue.Empty
            kind, value, size = self._items.popleft()
            self._bytes -= size
            self._cond.notify_all()
            return kind, value

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._items.clear()
            self._bytes = 0
            self._cond.notify_all()


def _consume_stream(stream, cli: str, on_event, cancelled) -> HeadlessResult:
    """Read one ``ExecSandbox`` stream to the end; the outcome is always a HeadlessResult.

    A reader thread blocks on the RPC and feeds a byte-bounded buffer
    (``_BoundedItems``); this thread splits stdout into ``--stream`` lines for
    the shared ``StreamAccumulator`` (each accepted event goes to ``on_event``)
    and polls ``cancelled(run_id)`` while it waits. Stderr is drained but only
    ``STDERR_KEEP_BYTES`` of it are kept. On cancel or timeout the RPC itself
    is cancelled and the stream gets ``CANCEL_GRACE_SECONDS`` to wind down; on
    every exit the buffer is closed and the RPC cancelled, so the reader thread
    never outlives the run. A transport failure with no cancel in progress is
    raised as ``_UnresolvedRun``: the process may have run, so it is unresolved.
    A cancel marker that arrives after the stream ended still wins.
    """
    items = _BoundedItems(QUEUE_MAX_BYTES)

    def reader() -> None:
        try:
            for item in stream:
                if isinstance(item, ExecChunk) and not item.data:
                    continue  # an empty chunk carries nothing
                if not items.put("item", item):
                    return
            items.put("end")
        except BaseException as exc:  # handed to the consuming thread
            items.put("error", exc)

    acc = StreamAccumulator(expected_provider=cli)
    stderr_parts: list[bytes] = []
    stderr_kept = 0
    exec_result = None
    failure: BaseException | None = None
    outcome = None  # "timeout" | "cancelled"
    buf, skipping = b"", False
    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS + LOCAL_DEADLINE_HEADROOM_SECONDS
    grace_deadline = None
    last_cancel_check = 0.0
    ended = False

    def handle(line: bytes) -> None:
        event = acc.feed(line)
        if event is not None and on_event is not None:
            try:
                on_event(event)
            except Exception as exc:  # live view is advisory
                log_record(MODULE, "warning", reason=f"run event handler failed: {type(exc).__name__}")

    def check_cancel() -> bool:
        if cancelled is None:
            return False
        try:
            return bool(cancelled(acc.run_id))
        except Exception:
            return False

    def feed_stdout(chunk: bytes) -> None:
        nonlocal buf, skipping
        buf += chunk
        while True:
            newline = buf.find(b"\n")
            if newline < 0:
                break
            line, buf = buf[:newline], buf[newline + 1:]
            if skipping:
                skipping = False  # the tail of an oversized line
            else:
                handle(line)
        if len(buf) > STREAM_LINE_MAX_BYTES:
            buf, skipping = b"", True

    threading.Thread(target=reader, daemon=True, name="openshell-exec-reader").start()
    try:
        while True:
            now = time.monotonic()
            if outcome is None:
                if now >= deadline:
                    outcome, grace_deadline = "timeout", now + CANCEL_GRACE_SECONDS
                    stream.cancel()
                elif cancelled is not None and now - last_cancel_check >= CANCEL_POLL_SECONDS:
                    last_cancel_check = now
                    if check_cancel():
                        outcome, grace_deadline = "cancelled", now + CANCEL_GRACE_SECONDS
                        stream.cancel()
            elif now >= grace_deadline:
                break
            try:
                kind, value = items.get(0.2)
            except queue.Empty:
                continue
            if kind == "end":
                ended = True
                break
            if kind == "error":
                failure = value
                break
            if isinstance(value, ExecResult):
                exec_result = value
            elif value.stream == "stdout":
                feed_stdout(value.data)
            elif stderr_kept < STDERR_KEEP_BYTES:  # always drained, only a bounded part is kept
                stderr_parts.append(value.data[: STDERR_KEEP_BYTES - stderr_kept])
                stderr_kept += len(value.data)
    finally:
        # Every exit (grace over, an unexpected error): release a reader blocked on a
        # full buffer and abort the RPC if the stream did not end by itself.
        items.close()
        if not ended:
            stream.cancel()
    if buf and not skipping:
        handle(buf)
    if outcome is None and failure is None and exec_result is not None and check_cancel():
        outcome = "cancelled"  # a marker that arrived between polls still wins

    stderr = exec_result.stderr if exec_result is not None and exec_result.stderr else b"".join(stderr_parts).decode("utf-8", "replace")
    stderr = stderr[:STDERR_KEEP_BYTES]
    returncode = exec_result.exit_code if exec_result is not None else 1
    if outcome is None and (failure is not None or exec_result is None):
        # The process may have run: unresolved. Whatever a terminal line already
        # reported (usage, duration, ids) is kept for the caller to publish and record.
        partial = acc.keep_reported(HeadlessResult(
            returncode=1, status="failed", run_id=acc.run_id, provider=acc.provider, stderr=stderr,
            error={"code": "gateway_unavailable", "message": "the exec stream failed"},
        ))
        if isinstance(failure, OpenShellUnavailable) or failure is None:
            raise _UnresolvedRun(str(failure or "exec stream ended without an exit event"), partial) from failure
        raise failure
    if outcome == "timeout":
        return acc.keep_reported(parse_json_result("", 124, "timed out"))
    if outcome == "cancelled":
        return _cancelled_result(acc, returncode, stderr)
    return acc.finalize(returncode, stderr)


def _exec_headless(
    client: OpenShellClient,
    sbx_name: str,
    cli: str,
    stdin_text: str,
    profile: str | None = None,
    *,
    agent: str | None = None,
    provider_name: str | None = None,
    tenant: str | None = None,
    model: str | None = None,
    effort: str | None = None,
    skip_permissions: bool | None = None,
    claude_tools: str | None = None,
    input_format: str | None = None,
    on_start=None,
    on_event=None,
    cancelled=None,
) -> HeadlessResult:
    """Run one `h-agent run --stream` invocation with credentials scoped to that exec.

    Claude's token exists only in the process environment. Codex, agy, and
    grok have no per-invocation environment auth path, so their credential
    file is written immediately before exec and wiped in a `finally` block
    immediately after. Credentials must never be persisted in the sandbox
    creation environment.

    Everything up to ``on_start`` is pre-effect and fails as a clean
    ``DeadLetter``: stdin is UTF-8 encoded before the sandbox is touched at
    all, and a cancel marker is honoured before git seeding and again right
    before the RPC is dispatched. ``on_start`` is called right before the
    stream is opened (the run is now in flight); ``on_event`` receives each accepted ``--stream`` event and
    ``cancelled(run_id)`` is the cancel poll (see ``_consume_stream``).
    """
    stdin = _encode_stdin(stdin_text)
    provider_env = _resolve_provider_env(tenant, provider_name)
    try:
        command = build_h_agent_run_command(
            cli,
            model=model,
            effort=effort,
            input_format=input_format,
            provider=provider_env,
        )
    except ValueError as exc:
        raise DeadLetter(str(exc)) from exc
    ref = _sandbox_before_effect(client, sbx_name)
    if cancelled is not None and cancelled(None):
        return _cancelled_result(None, 1, "")
    effective_agent = agent or sbx_name
    git_seeded = _ensure_sandbox_git_identity(client, ref.id, effective_agent)
    env = _build_exec_env(
        agent=effective_agent,
        cli=cli,
        profile=profile,
        provider_env=provider_env,
        skip_permissions=skip_permissions,
        claude_tools=claude_tools,
        git_config_system=sandbox_git_config_path(effective_agent) if git_seeded else None,
    )

    def run() -> HeadlessResult:
        # Git seeding and credential writes above took time: a cancel that landed
        # meanwhile must stop the run BEFORE the RPC is dispatched.
        if cancelled is not None and cancelled(None):
            return _cancelled_result(None, 1, "")
        if on_start is not None:
            on_start()
        stream = client.exec_sandbox_stream(
            ref.id, command, stdin=stdin, env=env, timeout_seconds=RUN_TIMEOUT_SECONDS
        )
        return _consume_stream(stream, cli, on_event, cancelled)

    if provider_env is not None or cli == "claude":
        return run()

    path = _CREDENTIAL_FILE_PATHS.get(cli)
    env_name = _CREDENTIAL_ENV_VARS.get(cli)
    if path is None or env_name is None:
        return run()

    credential = os.environ.get(f"{env_name}_{_profile_env_suffix(profile)}")
    if not credential:
        return run()

    try:
        _write_credential_file(client, ref.id, path, credential.encode("utf-8"))
        return run()
    finally:
        _wipe_credential_file(client, ref.id, path)


def _run_turn(
    r,
    pod: str,
    tenant: str,
    agent: str,
    envelope: dict,
    client: OpenShellClient,
    sbx_name: str,
    config: dict,
    stdin_text,
    *,
    context: str | None = None,
    input_format: str | None = None,
) -> HeadlessResult:
    """One live run: `_exec_headless` plus run events, presence and cancellation.

    ``stdin_text`` is the prompt, or a callable returning it that runs only
    after the first cancel check (an attachment's sandbox write lives there).
    Returns the final validated ``HeadlessResult`` (usage recorded, terminal
    event published, presence back to ``idle``). A pre-effect failure raises
    ``DeadLetter`` with nothing published; a transport failure after the run
    started publishes ``run.failed`` (keeping any usage a terminal line had
    already reported, and recording it) and re-raises (unresolved, not dead).
    """
    stream_id = envelope.get("stream_id")
    correlation_id = envelope.get("correlation_id")
    source = envelope.get("l2", {}).get("source", "unknown")
    cli = config["cli"]
    events = _RunEvents(
        r, pod, tenant, agent, stream_id=stream_id, correlation_id=correlation_id, context=context
    )

    def cancel_requested(run_id) -> bool:
        # Advisory like the live view: a Redis fault never fails (or cancels) a run.
        for ident in (stream_id, run_id):
            if not isinstance(ident, str) or not ident:
                continue
            try:
                if r.exists(cancel_key(pod, tenant, agent, ident)):
                    return True
            except Exception:
                continue
        return False

    started = False

    def on_start() -> None:
        nonlocal started
        started = True
        _set_presence(r, pod, tenant, agent, "working")

    try:
        try:
            if cancel_requested(None):
                result = _cancelled_result(None, 1, "")  # before anything, attachment write included
            else:
                result = _exec_headless(
                    client,
                    sbx_name,
                    cli,
                    stdin_text() if callable(stdin_text) else stdin_text,
                    profile=config["profile"],
                    agent=agent,
                    provider_name=config["provider"],
                    tenant=tenant,
                    model=config["model"],
                    effort=config["effort"],
                    skip_permissions=config["skip_permissions"],
                    claude_tools=config["claude_tools"],
                    input_format=input_format,
                    on_start=on_start,
                    on_event=lambda event: events.publish(live_event(event)),
                    cancelled=cancel_requested,
                )
        except OpenShellUnavailable as exc:
            if started:
                partial = getattr(exc, "result", None) or HeadlessResult(
                    returncode=1, status="failed", run_id=events.run_id, provider=events.provider,
                    error={"code": "gateway_unavailable", "message": "the exec stream failed"},
                )
                events.finish(partial)
                _record_usage(r, pod, tenant, agent, cli=cli, stream_id=stream_id, result=partial)
                log_record(MODULE, "openshell_run_unresolved", stream_id=stream_id, destination=agent, reason=type(exc).__name__)
            raise
        if result.ok and cancel_requested(result.run_id):
            # Final post-exit re-check: a cancel that raced the completion wins,
            # so nothing below commits or announces a run the caller cancelled.
            result = replace(
                result, status="cancelled", response=None,
                error={"code": "cancelled", "message": "cancelled by request"},
            )
        events.finish(result)
    finally:
        if started:
            _set_presence(r, pod, tenant, agent, "idle")
    _record_usage(r, pod, tenant, agent, cli=cli, stream_id=stream_id, result=result)
    log_record(
        MODULE,
        "openshell_run_finished",
        stream_id=stream_id,
        correlation_id=correlation_id,
        source=source,
        destination=agent,
        evidence=result.status,
        reason=f"exit={result.returncode} run_id={result.run_id}"
        + (f" error={result.error.get('code')}" if result.error else ""),
    )
    return result


def _reply(
    r,
    pod: str,
    tenant: str,
    agent: str,
    destination: str,
    envelope: dict,
    text: str,
) -> None:
    # Unlike a tmux agent, this reply is generated mechanically in the same
    # call that received the envelope -- no human or CLI chooses to
    # correlate it, so in_reply_to is set directly from what was just
    # delivered rather than exposed for an agent to name back. record_delivered
    # still runs first: deliver_api validates every in_reply_to against real
    # provenance regardless of how it was produced, and this path is no
    # exception.
    stream_id = envelope.get("stream_id")
    if stream_id:
        origin = envelope.get("l2", {}).get("source")
        record_delivered(
            r, pod=pod, tenant=tenant, agent=agent, stream_id=stream_id, source=origin
        )
    if not text.strip():
        return
    if destination == WATCHDOG_SOURCE:
        log_record(
            MODULE, "watchdog_alert_handled", stream_id=stream_id, destination=agent,
            reason="no reply is sent to the watchdog",
        )
        return
    reply, reason = should_auto_reply(r, pod=pod, tenant=tenant, envelope=envelope, source=destination)
    if not reply:
        log_record(
            MODULE, "auto_reply_suppressed", stream_id=stream_id,
            correlation_id=envelope.get("correlation_id"), source=destination, destination=agent, reason=reason,
        )
        return
    send(
        r,
        pod=pod,
        tenant=tenant,
        source=agent,
        destination=destination,
        payload={"text": text},
        kind="Message",
        module=MODULE,
        **reply_fields(envelope, stream_id),
    )


def _finish_delivery(
    r,
    pod: str,
    tenant: str,
    agent: str,
    destination: str,
    envelope: dict,
    *,
    result: HeadlessResult,
    context: str | None = None,
    raw_text: str | None = None,
    memory: ChatMemory | None = None,
    cli: str | None = None,
) -> None:
    """Commit and reply for a finished run; only a validated ``completed`` run gets here intact."""
    if result.status == "cancelled":
        raise DeadLetter("h-agent run cancelled by request; no reply was produced")
    if not result.ok:
        code = (result.error or {}).get("code", "run_failed")
        raise DeadLetter(
            f"h-agent run did not complete: status={result.status} "
            f"exit={result.returncode} code={code}"
        )

    if context is not None and memory is not None and raw_text is not None:
        committed = memory.commit_exchange(
            context,
            raw_text,
            result.response,
            stream_id=envelope.get("stream_id"),
            ttl_seconds=CHAT_MEMORY_TTL_SECONDS,
            hot_keep_count=CHAT_MEMORY_HOT_KEEP_COUNT,
            source_id=exchange_source_id(envelope.get("stream_id")),
        )
        # Only a NEW exchange is indexed (a replayed stream_id wrote nothing, so its reply is not the one in
        # ChatMemory). Best effort, on the office host: index it, and only once it is queued may the opt-in
        # rollover trim the hot buffer.
        if committed is True and enqueue_exchange_memory(
            r, pod, tenant, agent, context=context, stream_id=envelope.get("stream_id"), user_text=raw_text,
            assistant_text=result.response, cli=cli, source=MODULE,
        ):
            maybe_rollover_hot_memory(memory, context, result)

    _reply(r, pod, tenant, agent, destination, envelope, result.response)


def _deliver_text(
    r,
    pod: str,
    tenant: str,
    agent: str,
    envelope: dict,
    client: OpenShellClient,
    sbx_name: str,
    config: dict,
    *,
    is_message: bool,
) -> None:
    source = envelope.get("l2", {}).get("source", "unknown")
    payload = envelope.get("payload", {})
    text = payload.get("text", "") if isinstance(payload, dict) else str(payload)
    if not isinstance(text, str) or not text.strip():
        raise DeadLetter("empty message text" if is_message else "empty command text")

    context = None
    if is_message:
        raw_context = payload.get("context") if isinstance(payload, dict) else None
        context = _validate_context_id(raw_context)
        if context is None and _has_usable_stream_id(envelope.get("stream_id")):
            context = DEFAULT_CONTEXT
        if context is not None:
            _validate_memory_stream_id(envelope.get("stream_id"))

    prompt = f"[from {source}] {text}" if is_message else text
    memory: ChatMemory | None = None
    input_format: str | None = None
    stdin_text = prompt
    if context is not None:
        memory = ChatMemory(
            r, pod, tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS
        )
        hot_turns = memory.read_turns(context)
        # Older exchanges of this (agent, context) that the hot buffer no longer holds, as ONE quoted
        # untrusted block in front of the prompt (never as history, never stored: `text` is committed).
        # Asked of the memory indexer on the office host: nothing here reaches into the sandbox.
        _, recalled = recall_for_turn(text, agent=agent, context=context, hot_turns=hot_turns, tenant=tenant)
        stdin_text = build_json_stdin(with_recalled_context(prompt, recalled), hot_turns)
        input_format = "json"

    log_record(
        MODULE,
        "openshell_run_started",
        stream_id=envelope.get("stream_id"),
        correlation_id=envelope.get("correlation_id"),
        source=source,
        destination=agent,
        evidence=config["cli"],
    )
    result = _run_turn(
        r, pod, tenant, agent, envelope, client, sbx_name, config, stdin_text,
        context=context, input_format=input_format,
    )
    _finish_delivery(
        r,
        pod,
        tenant,
        agent,
        source,
        envelope,
        result=result,
        context=context,
        raw_text=text,
        memory=memory,
        cli=config["cli"],
    )


def _write_attachment(
    client: OpenShellClient,
    sbx_name: str,
    stream_id: str,
    filename: str,
    content: bytes,
) -> str:
    """Write through a temporary path then atomically rename inside sandbox.

    Paths are shell positional arguments, never interpolated into script text.
    `/sandbox` is the sandbox home; a host-side agent workdir (see
    lib.paths.get_agent_workdir) does not exist there and may not be
    writable.
    """
    ref = _sandbox_before_effect(client, sbx_name)
    target_dir = f"/sandbox/attachments/{stream_id}"
    final_path = f"{target_dir}/{filename}"
    temp_path = f"{target_dir}/.tmp.{os.urandom(8).hex()}"
    script = 'mkdir -p "$1" && base64 -d > "$2" && mv -f "$2" "$3"'
    result = client.exec_sandbox(
        ref.id,
        ["/bin/sh", "-c", script, "sh", target_dir, temp_path, final_path],
        stdin=base64.b64encode(content),
    )
    if result.exit_code != 0:
        raise DeadLetter(
            f"attachment write failed: {result.stderr or result.stdout}"
        )
    return final_path


def _deliver_attachment(
    r,
    pod: str,
    tenant: str,
    agent: str,
    envelope: dict,
    client: OpenShellClient,
    sbx_name: str,
    config: dict,
) -> None:
    validated = validate_attachment_payload(envelope.get("payload"))
    stream_id = envelope.get("stream_id") or envelope.get("l2", {}).get("stream_id")
    if not stream_id or not isinstance(stream_id, str):
        raise DeadLetter("missing stream_id for attachment delivery")

    source = envelope.get("l2", {}).get("source", "unknown")

    def write_and_notify() -> str:
        # Runs only after `_run_turn`'s first cancel check: a cancelled
        # attachment never reaches the sandbox.
        final_path = _write_attachment(
            client, sbx_name, stream_id, validated.filename, validated.data
        )
        notice = (
            f"[attachment from {source}] saved to {final_path} "
            f"({validated.mime_type}, {len(validated.data)} bytes)"
        )
        if validated.caption:
            notice += f"\n[attachment caption] {validated.caption}"
        return notice

    log_record(
        MODULE,
        "openshell_run_started",
        stream_id=envelope.get("stream_id"),
        correlation_id=envelope.get("correlation_id"),
        source=source,
        destination=agent,
        evidence=config["cli"],
    )
    result = _run_turn(r, pod, tenant, agent, envelope, client, sbx_name, config, write_and_notify)
    _finish_delivery(r, pod, tenant, agent, source, envelope, result=result)


def _deliver_list_contexts(
    r, pod: str, tenant: str, agent: str, envelope: dict
) -> None:
    """Reply to a `ListContexts` envelope with live `ChatMemory` contexts."""
    source = envelope.get("l2", {}).get("source", "unknown")
    stream_id = envelope.get("stream_id")

    memory = ChatMemory(r, pod, tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS)
    contexts = memory.list_chat_ids()

    if stream_id:
        record_delivered(
            r, pod=pod, tenant=tenant, agent=agent, stream_id=stream_id, source=source
        )
    send(
        r,
        pod=pod,
        tenant=tenant,
        source=agent,
        destination=source,
        payload={"contexts": contexts},
        kind="Message",
        correlation_id=stream_id,
        module=MODULE,
        in_reply_to=stream_id,
    )


def _agent_config(r, pod: str, tenant: str, agent: str) -> dict:
    return {
        "cli": _agent_cli(r, pod, tenant, agent),
        "profile": _agent_profile(r, pod, tenant, agent),
        "provider": _agent_provider_name(r, pod, tenant, agent),
        "model": _agent_model(r, pod, tenant, agent),
        "effort": _agent_effort(r, pod, tenant, agent),
        "skip_permissions": _agent_skip_permissions(r, pod, tenant, agent),
        "claude_tools": _agent_claude_tools(r, pod, tenant, agent),
    }


def _cluster_client(
    r, pod: str, tenant: str, workspace: str, agent: str, binding: "str | ClusterError",
) -> OpenShellClient:
    """The client of the agent's bound cluster, or a DeadLetter (`gateway_unavailable`) before any effect."""
    if isinstance(binding, ClusterError):
        raise DeadLetter(f"gateway_unavailable: the cluster binding of {agent!r} is unreadable; not routing it elsewhere")
    try:
        config = get_cluster(r, pod, tenant, binding)
    except ClusterError as exc:
        raise DeadLetter(f"gateway_unavailable: cluster {binding!r} for {agent!r}: {exc}") from exc
    try:
        return OpenShellClient.from_cluster(workspace, config)
    except OpenShellUnavailable as exc:
        raise DeadLetter(f"gateway_unavailable: {exc}") from exc


def deliver_openshell(
    r,
    pod: str,
    tenant: str,
    agent: str,
    timeout: int = 0,
    blocking: bool = False,
    client: OpenShellClient | None = None,
    **kwargs,
) -> None:
    """Deliver one queued envelope using an injected or real client."""
    config = _agent_config(r, pod, tenant, agent)
    sbx_name = sandbox_name(agent)
    owns_client = client is None
    workspace = workspace_name(pod, tenant)
    # Strict binding: the agent's sandbox lives on exactly the cluster named by `<agent>:openshell.cluster` (none =
    # the env-backed default gateway). A binding or cluster that is missing, corrupt or unusable is a dead letter
    # for the turn that needs the sandbox, never a silent route to another cluster. Resolved lazily, so a message
    # that needs no sandbox (AddTicket, ListContexts) is unaffected by a broken cluster.
    binding: str | None | ClusterError
    try:
        binding = bound_cluster(r, pod, tenant, agent)
    except ClusterError as exc:
        binding = exc
    resolved: dict[str, OpenShellClient] = {}
    if client is None and binding is None:
        client = OpenShellClient(workspace)  # the default gateway: as before, a missing endpoint fails here

    def sandbox_client() -> OpenShellClient:
        if client is not None:
            return client
        if "client" not in resolved:
            resolved["client"] = _cluster_client(r, pod, tenant, workspace, agent, binding)
        return resolved["client"]

    openers = {
        "Message": lambda env: _deliver_text(
            r, pod, tenant, agent, env, sandbox_client(), sbx_name, config, is_message=True
        ),
        "Command": lambda env: _deliver_text(
            r, pod, tenant, agent, env, sandbox_client(), sbx_name, config, is_message=False
        ),
        "AddTicket": lambda env: add_ticket(
            r=r, pod=pod, tenant=tenant, agent=agent, envelope=env
        ),
        "Attachment": lambda env: _deliver_attachment(
            r, pod, tenant, agent, env, sandbox_client(), sbx_name, config
        ),
        "ListContexts": lambda env: _deliver_list_contexts(
            r, pod, tenant, agent, env
        ),
    }
    try:
        receive(
            r,
            pod=pod,
            tenant=tenant,
            agent=agent,
            openers=openers,
            timeout=timeout,
            blocking=blocking,
            module=MODULE,
        )
    finally:
        if owns_client:
            for opened in ([client] if client is not None else []) + list(resolved.values()):
                opened.close()


def main(argv: list[str] | None = None) -> None:
    # First thing in the process, and only in the process: this is the entry
    # point, so it is the one place allowed to set the root logger's level.
    configure_logging()
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    args = sys.argv[1:] if argv is None else argv
    if not args:
        print("usage: python -m modules.openshell.port <agent>", file=sys.stderr)
        sys.exit(1)
    agent = args[0]
    pod = os.environ["POD"]
    tenant = os.environ["TENANT"]
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")

    r = redis.Redis.from_url(redis_url)
    with delivery_lock(r, pod=pod, tenant=tenant, agent=agent):
        paused_key = prefix(pod, tenant, agent=agent, resource="paused")
        if r.get(paused_key):
            return
        deliver_openshell(r, pod=pod, tenant=tenant, agent=agent)


if __name__ == "__main__":
    main()
