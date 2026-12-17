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
import signal
import subprocess
import sys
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
    HeadlessResult,
    build_headless_command,
    build_json_stdin,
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


def _run_h_agent(
    command: list[str], stdin: str, env: dict[str, str], cwd: str, cli: str
) -> HeadlessResult:
    """Spawn ``h-agent run``; the outcome is always a HeadlessResult."""
    try:
        proc = subprocess.run(
            command, input=stdin, capture_output=True, text=True,
            env=env, cwd=cwd, timeout=RUN_TIMEOUT_SECONDS, check=False,
        )
    except FileNotFoundError as exc:
        # Nothing was spawned: provably no effect.
        raise DeadLetter(f"h-agent not found: {exc}") from exc
    except subprocess.TimeoutExpired:
        return parse_json_result("", 124, "timed out")
    return parse_json_result(proc.stdout, proc.returncode, proc.stderr, expected_provider=cli)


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
    result = _run_h_agent(command, stdin, env, cwd, cli)
    _record_usage(r, pod, tenant, agent, cli, stream_id, result)
    log_record(
        MODULE, "headless_run_finished", stream_id=stream_id, correlation_id=correlation_id,
        source=source, destination=agent, evidence=result.status,
        reason=f"exit={result.returncode} run_id={result.run_id}"
        + (f" error={result.error.get('code')}" if result.error else ""),
    )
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
