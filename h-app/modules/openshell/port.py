"""One-shot `h-agent run` delivery against a long-lived OpenShell sandbox.

OpenShell exec starts a fresh process and returns when it exits; unlike tmux,
there is no persistent pane into which a message can be pasted. Each delivery
executes `h-agent run <cli> ... --json -` inside the agent's sandbox (assuming
`h-agent` is baked into the sandbox image).

Conversation continuity is owned by h-mesh via plain-Redis `ChatMemory`
(`lib/chat_memory.py`):
- When a `Message` payload omits `context` (or `context` is null), the prompt
  is sent as plain-text stdin to `h-agent run <cli> --json -` with no memory
  read or write.
- When `context` is provided, recent turns are read from `ChatMemory`,
  formatted as oldest-first complete `(user, assistant)` pairs, and piped via
  `--input-format json --json -`. Raw `(prompt, response)` is committed via
  `ChatMemory.commit_exchange(..., stream_id=...)` ONLY on `exit_code == 0`
  and `status == "completed"`.
- Native `--session` is never passed.
"""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import json
import math
import os
import signal
import sys
import time
from uuid import uuid4

import redis

from core.channels import DeadLetter, receive, send
from core.dispatch import delivery_lock
from core.keys import prefix, validate_segment
from core.logging import configure_logging, log_record
from lib.attachment_schema import validate_attachment_payload
from lib.board_interaction import add_ticket
from lib.chat_memory import HOT_KEEP_COUNT as CHAT_MEMORY_HOT_KEEP_COUNT
from lib.chat_memory import TTL_SECONDS_MAX as CHAT_MEMORY_TTL_SECONDS
from lib.chat_memory import ChatMemory
from lib.reply_correlation import record_delivered

from .client import OpenShellClient, OpenShellUnavailable
from .naming import sandbox_name, workspace_name

SUPPORTED_CLIS = frozenset({"claude", "codex", "agy", "grok"})
USAGE_MAX_ENTRIES = 500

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


def build_h_agent_run_command(
    cli: str,
    *,
    model: str | None = None,
    effort: str | None = None,
    input_format: str | None = None,
) -> list[str]:
    """Build the `h-agent run` argv for one OpenShell ExecSandbox turn.

    Never passes `--session`. Callers must omit `model` when a local
    `provider` is configured so `AGENT_PROVIDER_MODEL` governs model selection.
    """
    if cli not in SUPPORTED_CLIS:
        raise ValueError(f"unsupported openshell cli: {cli!r}")
    command = ["h-agent", "run", cli]
    if model:
        command.extend(["--model", model])
    if effort:
        command.extend(["--effort", effort])
    if input_format:
        command.extend(["--input-format", input_format])
    command.extend(["--json", "-"])
    return command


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
    # Presence, not truthiness: "" (unrestricted tools) is distinct from absent.
    return _read_resource(r, pod, tenant, agent, "claude-tools")


def _profile_env_suffix(profile: str | None) -> str:
    return (profile or "default").upper().replace("-", "_")


def _resolve_provider_env(provider_name: str | None) -> dict[str, str] | None:
    """Resolve host PROVIDER_<UPPER>_* vars into sandbox AGENT_PROVIDER_* vars.

    If a provider name is configured in Redis but PROVIDER_<UPPER>_URL is
    missing from the host environment, fail pre-exec with DeadLetter rather
    than silently falling back to vendor billing.
    """
    if not provider_name:
        return None
    upper = provider_name.upper().replace("-", "_")
    url = (os.environ.get(f"PROVIDER_{upper}_URL") or "").strip()
    if not url:
        raise DeadLetter(
            f"provider {provider_name!r} has no PROVIDER_{upper}_URL configured"
        )
    env: dict[str, str] = {"AGENT_PROVIDER_URL": url.rstrip("/")}
    token = os.environ.get(f"PROVIDER_{upper}_TOKEN")
    if token:
        env["AGENT_PROVIDER_TOKEN"] = token
    model = os.environ.get(f"PROVIDER_{upper}_MODEL")
    if model:
        env["AGENT_PROVIDER_MODEL"] = model
    small_model = os.environ.get(f"PROVIDER_{upper}_SMALL_MODEL")
    if small_model:
        env["AGENT_PROVIDER_SMALL_MODEL"] = small_model
    return env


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


def _format_completed_at(ts: object) -> str | None:
    if isinstance(ts, bool) or not isinstance(ts, (int, float)):
        return None
    if not math.isfinite(ts):
        return None
    try:
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OSError, OverflowError, ValueError):
        return None


def _format_h_agent_history(turns: list[dict]) -> list[dict[str, str]]:
    """Format ChatMemory turns as strict complete (user, assistant) pairs.

    Strips unknown fields (such as raw `ts`), converts valid numeric `ts` on
    assistant turns to UTC `completed_at` (`YYYY-MM-DDTHH:MM:SSZ`), and
    defensively drops orphan/unpaired turns so `h-agent run --input-format json`
    never rejects external history.
    """
    history: list[dict[str, str]] = []
    pending_user: dict[str, str] | None = None
    for turn in turns:
        if not isinstance(turn, dict):
            continue
        role = turn.get("role")
        content = turn.get("content")
        if not isinstance(content, str):
            continue
        if role == "user":
            pending_user = {"role": "user", "content": content}
        elif role == "assistant":
            if pending_user is None:
                continue
            assistant_turn: dict[str, str] = {"role": "assistant", "content": content}
            completed_at = _format_completed_at(turn.get("ts"))
            if completed_at is not None:
                assistant_turn["completed_at"] = completed_at
            history.append(pending_user)
            history.append(assistant_turn)
            pending_user = None
    return history


def _parse_h_agent_json(stdout: str) -> dict | None:
    if not stdout or not stdout.strip():
        return None
    try:
        data = json.loads(stdout)
    except (ValueError, TypeError):
        return None
    return data if isinstance(data, dict) else None


def _record_usage(
    r,
    pod: str,
    tenant: str,
    agent: str,
    *,
    cli: str,
    parsed: dict | None,
    stream_id: str | None,
    exit_code: int,
) -> None:
    """Append raw unmodified `usage` to the agent's bounded `headless.usage` list."""
    if not isinstance(parsed, dict) or parsed.get("usage") is None:
        return
    entry: dict[str, object] = {
        "ts": time.time(),
        "cli": cli,
        "exit_code": exit_code,
        "usage": parsed["usage"],
    }
    if parsed.get("run_id") is not None:
        entry["run_id"] = parsed["run_id"]
    if parsed.get("status") is not None:
        entry["status"] = parsed["status"]
    if parsed.get("model") is not None:
        entry["model"] = parsed["model"]
    if parsed.get("vendor_session_id") is not None:
        entry["vendor_session_id"] = parsed["vendor_session_id"]
    if "usage_is_incomplete" in parsed:
        entry["usage_is_incomplete"] = parsed["usage_is_incomplete"]
    if stream_id:
        entry["stream_id"] = stream_id
    key = prefix(pod, tenant, agent=agent, resource="headless.usage")
    try:
        r.rpush(key, json.dumps(entry, separators=(",", ":")))
        if hasattr(r, "ltrim"):
            r.ltrim(key, -USAGE_MAX_ENTRIES, -1)
    except Exception as exc:
        log_record(
            "openshell",
            "usage_record_failed",
            destination=agent,
            stream_id=stream_id,
            reason=str(exc),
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


def _build_exec_env(
    *,
    agent: str,
    cli: str,
    profile: str | None,
    provider_env: dict[str, str] | None,
    skip_permissions: bool | None,
    claude_tools: str | None,
) -> dict[str, str]:
    env: dict[str, str] = {"AGENT_NAME": agent}
    if provider_env:
        env.update(provider_env)
    if skip_permissions is not None:
        env["AGENT_SKIP_PERMISSIONS"] = "1" if skip_permissions else "0"
    if claude_tools is not None:
        env["AGENT_CLAUDE_TOOLS"] = claude_tools
    if cli == "claude" and provider_env is None:
        token = os.environ.get(f"CLAUDE_OAUTH_TOKEN_{_profile_env_suffix(profile)}")
        if token:
            env["CLAUDE_CODE_OAUTH_TOKEN"] = token
    return env


def _exec_headless(
    client: OpenShellClient,
    sbx_name: str,
    cli: str,
    stdin_text: str,
    profile: str | None = None,
    *,
    agent: str | None = None,
    provider_name: str | None = None,
    model: str | None = None,
    effort: str | None = None,
    skip_permissions: bool | None = None,
    claude_tools: str | None = None,
    input_format: str | None = None,
):
    """Run one `h-agent run` invocation with credentials scoped to that exec.

    Claude's token exists only in the process environment. Codex, agy, and
    grok have no per-invocation environment auth path, so their credential
    file is written immediately before exec and wiped in a `finally` block
    immediately after. Credentials must never be persisted in the sandbox
    creation environment.
    """
    provider_env = _resolve_provider_env(provider_name)
    effective_model = None if provider_env is not None else model
    try:
        command = build_h_agent_run_command(
            cli,
            model=effective_model,
            effort=effort,
            input_format=input_format,
        )
    except ValueError as exc:
        raise DeadLetter(str(exc)) from exc
    ref = _sandbox_before_effect(client, sbx_name)
    stdin = stdin_text.encode("utf-8")
    env = _build_exec_env(
        agent=agent or sbx_name,
        cli=cli,
        profile=profile,
        provider_env=provider_env,
        skip_permissions=skip_permissions,
        claude_tools=claude_tools,
    )

    if provider_env is not None or cli == "claude":
        return client.exec_sandbox(ref.id, command, stdin=stdin, env=env)

    path = _CREDENTIAL_FILE_PATHS.get(cli)
    env_name = _CREDENTIAL_ENV_VARS.get(cli)
    if path is None or env_name is None:
        return client.exec_sandbox(ref.id, command, stdin=stdin, env=env)

    credential = os.environ.get(f"{env_name}_{_profile_env_suffix(profile)}")
    if not credential:
        return client.exec_sandbox(ref.id, command, stdin=stdin, env=env)

    try:
        _write_credential_file(client, ref.id, path, credential.encode("utf-8"))
        return client.exec_sandbox(ref.id, command, stdin=stdin, env=env)
    finally:
        _wipe_credential_file(client, ref.id, path)


def _extract_reply_text(result, parsed: dict | None) -> str:
    if parsed is not None:
        status = parsed.get("status")
        response = parsed.get("response")
        if result.exit_code == 0 and status == "completed":
            return response if isinstance(response, str) else ""
        error = parsed.get("error")
        if isinstance(error, dict):
            code = error.get("code")
            message = error.get("message")
            if code and message:
                return f"[{code}] {message}"
            if message:
                return str(message)
            if code:
                return f"[{code}]"
        if status == "cancelled":
            return "h-agent run cancelled"
        if isinstance(response, str) and response.strip():
            return response
        if result.stderr and result.stderr.strip():
            return result.stderr
        return f"h-agent run {status or 'failed'} (exit {result.exit_code})"
    if result.exit_code == 0:
        return result.stdout
    return result.stdout + result.stderr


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
    send(
        r,
        pod=pod,
        tenant=tenant,
        source=agent,
        destination=destination,
        payload={"text": text},
        kind="Message",
        correlation_id=stream_id,
        module="openshell",
        in_reply_to=stream_id,
    )


def _finish_delivery(
    r,
    pod: str,
    tenant: str,
    agent: str,
    destination: str,
    envelope: dict,
    *,
    cli: str,
    result,
    context: str | None = None,
    prompt: str | None = None,
    memory: ChatMemory | None = None,
) -> None:
    parsed = _parse_h_agent_json(result.stdout)
    stream_id = envelope.get("stream_id")
    _record_usage(
        r,
        pod,
        tenant,
        agent,
        cli=cli,
        parsed=parsed,
        stream_id=stream_id,
        exit_code=result.exit_code,
    )
    if (
        context is not None
        and memory is not None
        and prompt is not None
        and parsed is not None
        and result.exit_code == 0
        and parsed.get("status") == "completed"
        and isinstance(parsed.get("response"), str)
    ):
        commit_stream_id = (
            stream_id if isinstance(stream_id, str) and stream_id and "." not in stream_id else uuid4().hex
        )
        memory.commit_exchange(
            context,
            prompt,
            parsed["response"],
            stream_id=commit_stream_id,
            ttl_seconds=CHAT_MEMORY_TTL_SECONDS,
            hot_keep_count=CHAT_MEMORY_HOT_KEEP_COUNT,
        )
    reply_text = _extract_reply_text(result, parsed)
    _reply(r, pod, tenant, agent, destination, envelope, reply_text)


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

    prompt = f"[message from {source}] {text}" if is_message else text
    memory: ChatMemory | None = None
    input_format: str | None = None
    stdin_text = prompt
    if context is not None:
        memory = ChatMemory(
            r, pod, tenant, agent, ttl_seconds_max=CHAT_MEMORY_TTL_SECONDS
        )
        history = _format_h_agent_history(memory.read_turns(context))
        stdin_text = json.dumps(
            {"prompt": prompt, "history": history},
            separators=(",", ":"),
        )
        input_format = "json"

    result = _exec_headless(
        client,
        sbx_name,
        config["cli"],
        stdin_text,
        profile=config["profile"],
        agent=agent,
        provider_name=config["provider"],
        model=config["model"],
        effort=config["effort"],
        skip_permissions=config["skip_permissions"],
        claude_tools=config["claude_tools"],
        input_format=input_format,
    )
    _finish_delivery(
        r,
        pod,
        tenant,
        agent,
        source,
        envelope,
        cli=config["cli"],
        result=result,
        context=context,
        prompt=prompt,
        memory=memory,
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
    final_path = _write_attachment(
        client, sbx_name, stream_id, validated.filename, validated.data
    )
    notice = (
        f"[attachment from {source}] saved to {final_path} "
        f"({validated.mime_type}, {len(validated.data)} bytes)"
    )
    if validated.caption:
        notice += f"\n[attachment caption] {validated.caption}"
    result = _exec_headless(
        client,
        sbx_name,
        config["cli"],
        notice,
        profile=config["profile"],
        agent=agent,
        provider_name=config["provider"],
        model=config["model"],
        effort=config["effort"],
        skip_permissions=config["skip_permissions"],
        claude_tools=config["claude_tools"],
    )
    _finish_delivery(
        r,
        pod,
        tenant,
        agent,
        source,
        envelope,
        cli=config["cli"],
        result=result,
    )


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
        module="openshell",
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
    client = client or OpenShellClient(workspace_name(pod, tenant))

    openers = {
        "Message": lambda env: _deliver_text(
            r, pod, tenant, agent, env, client, sbx_name, config, is_message=True
        ),
        "Command": lambda env: _deliver_text(
            r, pod, tenant, agent, env, client, sbx_name, config, is_message=False
        ),
        "AddTicket": lambda env: add_ticket(
            r=r, pod=pod, tenant=tenant, agent=agent, envelope=env
        ),
        "Attachment": lambda env: _deliver_attachment(
            r, pod, tenant, agent, env, client, sbx_name, config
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
            module="openshell",
        )
    finally:
        if owns_client:
            client.close()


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
