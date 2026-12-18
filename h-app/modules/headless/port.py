"""Headless port: one ``h-agent run`` process per delivered Message.

For agents whose ``port_type`` is ``headless``. Nothing persistent stays on
the other end -- no pane, no sandbox -- so the opener runs the vendor CLI
through ``h-agent run`` (contract pinned in ``lib/h_agent_contract.py``) and
sends the reply itself, the same reply-inside-the-opener shape
``modules/openshell/port.py`` uses.

Memory is h-mesh's, not h-agent's and not the vendor's: a ``Message`` whose
payload names a ``context`` gets that context's recent turns from
``lib/chat_memory.py`` handed to ``h-agent run --input-format json`` as
structured history, and the raw ``(text, response)`` exchange is committed
back with ``ChatMemory.commit_exchange`` (deduplicated by ``stream_id``) only
after a ``completed`` run. A ``Message`` with no ``context`` is a genuine
one-off: plain-text stdin, no memory read, no memory write. The port never
passes ``--session`` and never resumes a vendor session.

Any envelope kind other than ``Message``/``ListContexts`` is dead-lettered by
``core.channels``' own unknown-kind handling.
"""

from __future__ import annotations

import json
import os
import select
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

import redis

from core.channels import DeadLetter, receive, send
from core.dispatch import delivery_lock
from core.keys import prefix, validate_segment
from core.logging import configure_logging, log_record
from core.registry import members
from lib.chat_memory import HOT_KEEP_COUNT as CHAT_MEMORY_HOT_KEEP_COUNT
from lib.chat_memory import TTL_SECONDS_MAX as CHAT_MEMORY_TTL_SECONDS
from lib.chat_memory import ChatMemory
from lib.git_identity import git_identity_env, restore_unmanaged_git_config_system
from lib.h_agent_contract import (
    STREAM_LINE_MAX_BYTES,
    HeadlessResult,
    StreamAccumulator,
    build_headless_command,
    build_json_stdin,
    live_event,
    parse_json_result,
)
from lib.paths import build_pane_path, ensure_workdir_ownership, get_agent_workdir
from lib.provider_config import ProviderConfigError, env_key, resolve_provider
from lib.profile_env import resolve_claude_profile_env
from lib.reply_correlation import record_delivered
from modules.tmux.ops import write_agent_guide

MODULE = "headless"

# Raw per-run usage rows kept per agent (newest first); `office usage` reads
# them. Bounded by count, not age, like every other capped list here.
USAGE_RESOURCE = "headless.usage"
USAGE_MAX_ENTRIES = 500

# A hung vendor CLI must not hold the delivery lock forever.
RUN_TIMEOUT_SECONDS = 3600

# Live run events: a bounded stream per agent and one office-wide stream that
# also carries message and alert events (see modules/api/server.py /events/stream).
RUNS_STREAM_RESOURCE = "runs.stream"
EVENTS_RESOURCE = "events"
EVENTS_MAXLEN = 1000
# `POST /agents/{agent}/runs/{id}/cancel` sets `run.cancel.<stream_id|run_id>`.
CANCEL_KEY_PREFIX = "run.cancel."
CANCEL_POLL_SECONDS = 0.5
KILL_GRACE_SECONDS = 5.0
STDERR_KEEP_BYTES = 65536


def _text(raw) -> str | None:
    return raw.decode() if isinstance(raw, bytes) else raw


def _agent_setting(r, pod: str, tenant: str, agent: str, resource: str) -> str | None:
    return _text(r.get(prefix(pod, tenant, agent=agent, resource=resource)))


def _agent_provider(r, pod: str, tenant: str, agent: str) -> dict | None:
    """The agent's local model provider, or None for the vendor's.

    The NAME lives per agent in Redis; the address lives outside it, resolved
    on every call by ``lib.provider_config`` so ``provider-add`` / ``provider-rm``
    take effect without a restart. A named provider that resolves to nothing
    is refused before spawning, unlike the reconciler's old fall-through: an
    agent that believes it is local must never silently bill and talk to the
    vendor.
    """
    name = (_agent_setting(r, pod, tenant, agent, "provider") or "").strip()
    if not name:
        return None
    try:
        provider = resolve_provider(tenant, name)
    except ProviderConfigError as exc:
        raise DeadLetter(f"provider '{name}' cannot be resolved: {exc}") from None
    if provider is None:
        raise DeadLetter(f"provider '{name}' has no {env_key(name)}_URL")
    return provider


def _build_env(
    r, pod: str, tenant: str, agent: str, profile: str | None, provider: dict | None,
    venv_bin: str | None = None,
) -> dict[str, str]:
    """Subprocess environment; this process's own ``os.environ`` is never touched.

    The port is started by the switch/daemons from a minimal environment, so
    the child's PATH is rebuilt (venv bin, user bin dirs, the caller's own
    entries, system dirs) rather than inherited as-is: ``h-agent`` and
    ``h-mesh-office`` must resolve without any shell startup file. POD/TENANT
    and AGENT_NAME address the child's own office commands at this exact
    agent, and OFFICE_TOOLS names the command it should use to reach the
    office (an explicit caller value that is not blank wins).
    """
    env = dict(os.environ)
    env["PATH"] = build_pane_path(venv_bin=venv_bin)
    env["OFFICE_TOOLS"] = (os.environ.get("OFFICE_TOOLS") or "").strip() or "h-mesh-office"
    env["POD"] = pod
    env["TENANT"] = tenant
    env["AGENT_NAME"] = agent
    env.update(resolve_claude_profile_env(profile))
    if provider:
        env["AGENT_PROVIDER_URL"] = provider["url"]
        if provider.get("token"):
            env["AGENT_PROVIDER_TOKEN"] = provider["token"]
        if provider.get("model"):
            env["AGENT_PROVIDER_MODEL"] = provider["model"]
            if provider.get("small_model"):
                env["AGENT_PROVIDER_SMALL_MODEL"] = provider["small_model"]
    skip = _agent_setting(r, pod, tenant, agent, "skip-permissions")
    if skip is not None:
        env["AGENT_SKIP_PERMISSIONS"] = "1" if skip == "1" else "0"
    # ⚠ "" (published, unrestricted) differs from absent (h-agent's limited
    # default): only a configured key sets the variable.
    tools = _agent_setting(r, pod, tenant, agent, "claude-tools")
    if tools is not None:
        env["AGENT_CLAUDE_TOOLS"] = tools
    try:
        env.update(git_identity_env(tenant, agent, base_env=env))
    except OSError as exc:
        log_record(
            MODULE,
            "git_identity_config_failed",
            destination=agent,
            reason=str(exc),
        )
        scrub, restored = restore_unmanaged_git_config_system(env)
        if scrub:
            if restored is None:
                env.pop("GIT_CONFIG_SYSTEM", None)
            else:
                env["GIT_CONFIG_SYSTEM"] = restored
    return env


def _agent_cwd(r, pod: str, tenant: str, agent: str) -> tuple[str, bool]:
    """The workspace and whether the operator chose it, from ONE read of ``cwd``."""
    custom = _agent_setting(r, pod, tenant, agent, "cwd") or None
    workdir = get_agent_workdir(agent, custom)
    os.makedirs(workdir, exist_ok=True)
    ensure_workdir_ownership(workdir)
    return workdir, custom is not None


def _seed_guide(
    r, pod: str, tenant: str, agent: str, cwd: str, custom: bool, profile: str | None, cli: str,
) -> None:
    """Write the headless AGENTS.md into the agent's workspace; never fails a delivery.

    A custom ``--cwd`` is the operator's own project: ``write_agent_guide(managed=False)``
    leaves any AGENTS.md or CLAUDE.md there that h-mesh did not generate.
    """
    try:
        lead = _text(r.get(prefix(pod, tenant, resource="lead"))) or None
        try:
            enrolled = {m.decode() if isinstance(m, bytes) else m for m in members(r, pod=pod, tenant=tenant)}
        except Exception:
            enrolled = None
        write_agent_guide(
            cwd, agent, tenant, lead=lead, profile=profile, cli=cli,
            enrolled_entrances=enrolled, port_type="headless", managed=not custom,
        )
    except Exception as exc:
        log_record(MODULE, "warning", destination=agent, reason=f"guide seeding failed: {exc}")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _set_presence(r, pod: str, tenant: str, agent: str, state: str) -> None:
    """Best-effort live presence: ``working`` while a run is in flight, else ``idle``."""
    now = _now_iso()
    try:
        r.hset(prefix(pod, tenant, agent=agent, resource="presence"),
               mapping={"state": state, "since": now, "last_activity": now})
    except Exception as exc:  # presence is advisory; it must never fail a delivery
        log_record(MODULE, "warning", destination=agent, reason=f"presence write failed: {type(exc).__name__}")


class _RunEvents:
    """Publishes a run's privacy-reduced events, best effort, to both live streams."""

    def __init__(self, r, pod: str, tenant: str, agent: str, *, stream_id, correlation_id, context):
        self.r, self.agent = r, agent
        self.runs_key = prefix(pod, tenant, agent=agent, resource=RUNS_STREAM_RESOURCE)
        self.events_key = prefix(pod, tenant, resource=EVENTS_RESOURCE)
        self.base = {"agent": agent, "stream_id": stream_id, "correlation_id": correlation_id, "context": context}
        self.last_sequence = 0
        self.run_id: str | None = None
        self.terminal_sent = False

    def publish(self, event: dict) -> None:
        """`event` is already `live_event`-reduced."""
        self.last_sequence = max(self.last_sequence, event.get("sequence", 0))
        self.run_id = self.run_id or event.get("run_id")
        if event.get("type") in ("run.completed", "run.failed", "run.cancelled"):
            self.terminal_sent = True
        record = {"ts": _now_iso(), **self.base, **event}
        try:
            pipe = self.r.pipeline(transaction=False)
            pipe.xadd(self.runs_key, {"event": json.dumps(record, separators=(",", ":"))},
                      maxlen=EVENTS_MAXLEN, approximate=True)
            pipe.xadd(self.events_key, {"data": json.dumps({"event": "run", **record}, separators=(",", ":"))},
                      maxlen=EVENTS_MAXLEN, approximate=True)
            pipe.execute()
        except Exception as exc:
            log_record(MODULE, "warning", destination=self.agent, reason=f"run event publish failed: {type(exc).__name__}")

    def synthesize_terminal(self, kind: str, *, code: str | None = None, message: str | None = None) -> None:
        """The run ended without its own terminal event (killed, timed out, cut off)."""
        if self.terminal_sent:
            return
        event = {
            "run_id": self.run_id or "unknown", "provider": "h-mesh",
            "sequence": self.last_sequence + 1, "type": kind,
            "status": kind.split(".", 1)[1],
        }
        if code:
            event["error"] = {"code": code, **({"message": message} if message else {})}
        self.publish(event)


def _terminate(proc: subprocess.Popen) -> None:
    """SIGTERM the child's whole process group, then SIGKILL if it lingers."""
    for sig, wait in ((signal.SIGTERM, KILL_GRACE_SECONDS), (signal.SIGKILL, KILL_GRACE_SECONDS)):
        try:
            os.killpg(proc.pid, sig)
        except (ProcessLookupError, PermissionError):
            pass
        try:
            proc.wait(timeout=wait)
            break
        except subprocess.TimeoutExpired:
            continue
    # Anything left in the group after the leader exited is still ours to stop.
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def _run_h_agent(
    command: list[str], stdin: str, env: dict[str, str], cwd: str, cli: str,
    *, on_event=None, cancelled=None,
) -> HeadlessResult:
    """Spawn ``h-agent run --stream`` in its own process group; the outcome is always a HeadlessResult.

    Each accepted event goes to ``on_event`` (live view). ``cancelled(run_id)``
    is polled while output is read; when true the whole process group is
    terminated and the result is ``cancelled`` with nothing salvaged from the
    partial answer. ``RUN_TIMEOUT_SECONDS`` bounds the run the same way.
    """
    try:
        proc = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=env, cwd=cwd, start_new_session=True,
        )
    except FileNotFoundError as exc:
        # Nothing was spawned: provably no effect.
        raise DeadLetter(f"h-agent not found: {exc}") from exc

    stderr_parts: list[bytes] = []

    def pump_stderr() -> None:
        kept = 0
        for chunk in iter(lambda: proc.stderr.read(4096), b""):
            if kept < STDERR_KEEP_BYTES:
                stderr_parts.append(chunk[: STDERR_KEEP_BYTES - kept])
                kept += len(chunk)

    def push_stdin() -> None:
        try:
            proc.stdin.write(stdin.encode("utf-8"))
        except (BrokenPipeError, OSError):
            pass
        finally:
            try:
                proc.stdin.close()
            except OSError:
                pass

    workers = [threading.Thread(target=pump_stderr, daemon=True), threading.Thread(target=push_stdin, daemon=True)]
    for worker in workers:
        worker.start()

    acc = StreamAccumulator(expected_provider=cli)
    outcome = None  # "timeout" | "cancelled"
    buf = b""
    skipping = False
    fd = proc.stdout.fileno()
    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
    last_cancel_check = 0.0

    def handle(line: bytes) -> None:
        event = acc.feed(line)
        if event is not None and on_event is not None:
            try:
                on_event(event)
            except Exception as exc:  # live view is advisory
                log_record(MODULE, "warning", reason=f"run event handler failed: {type(exc).__name__}")

    try:
        while True:
            now = time.monotonic()
            if now >= deadline:
                outcome = "timeout"
                break
            if cancelled is not None and now - last_cancel_check >= CANCEL_POLL_SECONDS:
                last_cancel_check = now
                try:
                    if cancelled(acc.run_id):
                        outcome = "cancelled"
                        break
                except Exception:
                    pass
            ready, _, _ = select.select([fd], [], [], min(0.2, max(0.0, deadline - now)))
            if not ready:
                if proc.poll() is not None:
                    break  # exited without closing the pipe (a grandchild holds it)
                continue
            chunk = os.read(fd, 65536)
            if not chunk:
                break  # EOF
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
        if outcome is None and buf and not skipping:
            handle(buf)
    except BaseException:
        _terminate(proc)
        raise

    if outcome is not None:
        _terminate(proc)
    else:
        try:
            proc.wait(timeout=KILL_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            _terminate(proc)
    for worker in workers:
        worker.join(timeout=2)
    for pipe in (proc.stdout, proc.stderr):
        try:
            pipe.close()
        except OSError:
            pass
    stderr = b"".join(stderr_parts).decode("utf-8", "replace")
    if outcome == "timeout":
        return parse_json_result("", 124, "timed out")
    if outcome == "cancelled":
        return HeadlessResult(
            returncode=130, status="cancelled", run_id=acc.run_id, provider=acc.provider,
            error={"code": "cancelled", "message": "cancelled by request"}, stderr=stderr,
        )
    return acc.finalize(proc.returncode if proc.returncode is not None else 1, stderr)


def _record_usage(r, pod: str, tenant: str, agent: str, cli: str, stream_id, result: HeadlessResult) -> None:
    """Append the run's raw, unmodified usage to a bounded per-agent list.

    Recorded on every outcome that reports usage; nothing is translated,
    zero-filled or priced. Best effort -- a Redis fault here must not
    reclassify a delivery whose run already happened.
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
    key = prefix(pod, tenant, agent=agent, resource=USAGE_RESOURCE)
    try:
        pipe = r.pipeline(transaction=True)
        pipe.lpush(key, json.dumps(row, separators=(",", ":")))
        pipe.ltrim(key, 0, USAGE_MAX_ENTRIES - 1)
        pipe.execute()
    except redis.RedisError as exc:
        log_record(MODULE, "headless_usage_record_failed", stream_id=stream_id, reason=type(exc).__name__)


def _valid_context(payload) -> str | None:
    raw_context = payload.get("context") if isinstance(payload, dict) else None
    if raw_context is None:
        return None
    try:
        if not isinstance(raw_context, str) or not raw_context or "." in raw_context:
            raise KeyError(raw_context)
        validate_segment(f"c{raw_context}")
    except KeyError:
        raise DeadLetter(f"invalid context: {raw_context!r}")
    return raw_context


def _deliver_message(r, pod: str, tenant: str, agent: str, envelope: dict) -> None:
    source = envelope.get("l2", {}).get("source", "unknown")
    payload = envelope.get("payload", {})
    text = payload.get("text", "") if isinstance(payload, dict) else str(payload)
    if not text:
        raise DeadLetter("empty message text")
    # Everything below up to the spawn is provably pre-effect: a clean
    # DeadLetter, not an unresolved delivery.
    context = _valid_context(payload)
    stream_id = envelope.get("stream_id")
    correlation_id = envelope.get("correlation_id")
    if context is not None and not stream_id:
        raise DeadLetter("remembered message has no stream_id")

    cli = _agent_setting(r, pod, tenant, agent, "launch") or "claude"
    profile = _agent_setting(r, pod, tenant, agent, "profile")
    model = _agent_setting(r, pod, tenant, agent, "model") or None
    effort = _agent_setting(r, pod, tenant, agent, "effort") or None
    provider = _agent_provider(r, pod, tenant, agent)
    try:
        command = build_headless_command(
            cli, input_json=context is not None, model=model, effort=effort, provider=provider,
            stream=True,
        )
    except ValueError as exc:
        raise DeadLetter(str(exc)) from exc

    prompt = f"[message from {source}] {text}"
    memory = None
    if context is not None:
        memory = ChatMemory(r, pod, tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS)
        stdin = build_json_stdin(prompt, memory.read_turns(context))
    else:
        stdin = prompt

    env = _build_env(r, pod, tenant, agent, profile, provider)
    cwd, custom_cwd = _agent_cwd(r, pod, tenant, agent)
    _seed_guide(r, pod, tenant, agent, cwd, custom_cwd, profile, cli)

    log_record(
        MODULE, "headless_run_started", stream_id=stream_id, correlation_id=correlation_id,
        source=source, destination=agent, evidence=cli,
    )
    events = _RunEvents(r, pod, tenant, agent, stream_id=stream_id, correlation_id=correlation_id, context=context)

    def cancel_requested(run_id) -> bool:
        keys = [stream_id, run_id]
        for ident in keys:
            if isinstance(ident, str) and ident:
                try:
                    validate_segment(ident)
                except KeyError:
                    continue
                if r.exists(prefix(pod, tenant, agent=agent, resource=f"{CANCEL_KEY_PREFIX}{ident}")):
                    return True
        return False

    _set_presence(r, pod, tenant, agent, "working")
    try:
        result = _run_h_agent(
            command, stdin, env, cwd, cli,
            on_event=lambda event: events.publish(live_event(event)), cancelled=cancel_requested,
        )
        if result.status == "cancelled":
            events.synthesize_terminal("run.cancelled")
        elif not events.terminal_sent:
            events.synthesize_terminal(
                "run.failed", code=(result.error or {}).get("code", "run_failed"),
                message=(result.error or {}).get("message"),
            )
    finally:
        _set_presence(r, pod, tenant, agent, "idle")
    _record_usage(r, pod, tenant, agent, cli, stream_id, result)
    log_record(
        MODULE, "headless_run_finished", stream_id=stream_id, correlation_id=correlation_id,
        source=source, destination=agent, evidence=result.status,
        reason=f"exit={result.returncode} run_id={result.run_id}"
        + (f" error={result.error.get('code')}" if result.error else ""),
    )
    if result.status == "cancelled":
        raise DeadLetter("h-agent run cancelled by request; no reply was produced")
    if not result.ok:
        code = (result.error or {}).get("code", "run_failed")
        raise DeadLetter(f"h-agent run did not complete: status={result.status} exit={result.returncode} code={code}")

    if memory is not None:
        memory.commit_exchange(
            context, text, result.response,
            stream_id=stream_id,
            ttl_seconds=CHAT_MEMORY_TTL_SECONDS,
            hot_keep_count=CHAT_MEMORY_HOT_KEEP_COUNT,
        )

    # Only after a completed run: an in_reply_to claim must not validate for
    # a delivery whose model call never finished.
    if stream_id:
        record_delivered(r, pod=pod, tenant=tenant, agent=agent, stream_id=stream_id, source=source)
    if not result.response.strip():
        return
    send(
        r, pod=pod, tenant=tenant, source=agent, destination=source,
        payload={"text": result.response}, kind="Message",
        correlation_id=stream_id, module=MODULE, in_reply_to=stream_id,
    )


def _deliver_list_contexts(r, pod: str, tenant: str, agent: str, envelope: dict) -> None:
    """Reply with the contexts `agent` currently has live memory for."""
    source = envelope.get("l2", {}).get("source", "unknown")
    stream_id = envelope.get("stream_id")
    memory = ChatMemory(r, pod, tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS)
    # Provenance for the reply's in_reply_to: without it the api port strips
    # the correlation from a reply to an api client.
    if stream_id:
        record_delivered(r, pod=pod, tenant=tenant, agent=agent, stream_id=stream_id, source=source)
    send(
        r, pod=pod, tenant=tenant, source=agent, destination=source,
        payload={"contexts": memory.list_chat_ids()}, kind="Message",
        correlation_id=stream_id, module=MODULE, in_reply_to=stream_id,
    )


def deliver_headless(
    r, pod: str, tenant: str, agent: str, timeout: int = 0, blocking: bool = False, **kwargs
) -> None:
    """Drain one agent's ingress, running one ``h-agent run`` per Message."""
    openers = {
        "Message": lambda env: _deliver_message(r, pod, tenant, agent, env),
        "ListContexts": lambda env: _deliver_list_contexts(r, pod, tenant, agent, env),
    }
    receive(
        r, pod=pod, tenant=tenant, agent=agent, openers=openers,
        timeout=timeout, blocking=blocking, module=MODULE,
    )


def main(argv: list[str] | None = None) -> None:
    configure_logging()
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    args = sys.argv[1:] if argv is None else argv
    if not args:
        print("usage: python -m modules.headless.port <agent>", file=sys.stderr)
        sys.exit(1)
    agent = args[0]
    pod = os.environ["POD"]
    tenant = os.environ["TENANT"]
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")

    r = redis.Redis.from_url(redis_url)
    with delivery_lock(r, pod=pod, tenant=tenant, agent=agent):
        if r.get(prefix(pod, tenant, agent=agent, resource="paused")):
            return
        deliver_headless(r, pod=pod, tenant=tenant, agent=agent)


if __name__ == "__main__":
    main()
