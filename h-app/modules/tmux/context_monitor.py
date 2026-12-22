"""Interactive tmux context monitor (`h-agent session info`) and opt-in clean rollover.

This module provides:
1. Read-only `h-agent session info` probing (`probe_session_context`) with strict
   output validation and zero mutation of CLI configs or Claude's `statusLine`.
2. Redis context snapshot storage (`write_agent_context`, `read_agent_context`)
   under `prefix(pod, tenant, agent, "context")` with poll deduplication.
3. Symlink-safe, bounded transcript extraction (`extract_session_exchanges`) for
   Claude, Codex, and `agy` (`grok` returns `[]`).
4. Opt-in two-stage session rollover (`evaluate_rollover`, `perform_rollover`)
   gated by `TMUX_ROLLOVER_TOKENS`: archives exchanges into Redis 8 vector
   memory via `memory_indexer`, marks `tmux.fresh-session`, respawns the pane
   with `resume=False`, and sends a compact structured handoff message.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import subprocess
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis

from core.dispatch import delivery_lock
from core.envelope import build as build_envelope, encode as encode_envelope
from core.keys import prefix
from core.logging import log_record
from core.queues import admit_ingress
from core.registry import TUI_PORT_TYPES, is_member, members, port_type
from lib.board_interaction import BoardError, normalize_ticket
from lib.paths import get_agent_workdir
from lib.profile_env import cli_config_dir, has_symlink_component
from lib.provider_config import ProviderConfigError, resolve_provider
from lib.vector_memory import (
    MAX_REQUEST_BYTES,
    MAX_TEXT_CHARS,
    MemoryClient,
    now_iso,
)
from modules.tmux import ops as tmux_ops
from services.memory_indexer import default_run_dir

SUPPORTED_CLIS = frozenset(("claude", "codex", "agy", "grok"))

CONTEXT_RESOURCE = "context"
FRESH_SESSION_RESOURCE = "tmux.fresh-session"
ROLLED_SESSION_RESOURCE = "tmux.rolled-session"

CONTEXT_TTL_SECONDS = 86_400
FRESH_SESSION_TTL_SECONDS = 3_600
ROLLED_SESSION_TTL_SECONDS = 86_400

DEFAULT_POLL_SECONDS = 30.0
DEFAULT_SOFT_IDLE_SECONDS = 120.0
MIN_ROLLOVER_TOKENS = 1000
DEFAULT_MAX_TRANSCRIPT_BYTES = 8 * 1024 * 1024
MAX_PROBE_STDOUT_BYTES = 256 * 1024
MAX_SESSION_ID_CHARS = 128

_REJECTED_PROBE_REASONS = frozenset(("not_found", "ambiguous", "unavailable"))
_SAFE_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SOURCE_SLUG_RE = re.compile(r"[^a-z0-9-]+")
_HANDOFF_NOTES_LIMIT = 3

# Atomic compare-and-delete for tmux.fresh-session when a new session_id is observed.
_CLEAR_IF_MATCH_LUA = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0"
)


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _has_control(value: str) -> bool:
    return any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in value)


def _valid_utf8(value: str) -> bool:
    try:
        value.encode("utf-8")
        return True
    except UnicodeEncodeError:
        return False


def _is_safe_session_id(session_id: Any) -> bool:
    return (
        isinstance(session_id, str)
        and bool(_SAFE_SESSION_ID_RE.fullmatch(session_id))
        and ".." not in session_id
    )


def _parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def parse_rollover_tokens(raw: str | None) -> int | None:
    """Parse ``TMUX_ROLLOVER_TOKENS``; returns None (disabled) unless integer >= 1000."""
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        value = int(cleaned)
    except ValueError:
        return None
    if value < MIN_ROLLOVER_TOKENS:
        return None
    return value


def parse_soft_idle_seconds(raw: str | None) -> float:
    """Parse ``TMUX_ROLLOVER_SOFT_IDLE_SECONDS`` (default 120s)."""
    if raw is None or not raw.strip():
        return DEFAULT_SOFT_IDLE_SECONDS
    try:
        value = float(raw.strip())
    except ValueError:
        return DEFAULT_SOFT_IDLE_SECONDS
    if not math.isfinite(value) or value < 0:
        return DEFAULT_SOFT_IDLE_SECONDS
    return value


def parse_poll_seconds(raw: str | None) -> float:
    """Parse ``TMUX_CONTEXT_POLL_SECONDS`` (default 30s)."""
    if raw is None or not raw.strip():
        return DEFAULT_POLL_SECONDS
    try:
        value = float(raw.strip())
    except ValueError:
        return DEFAULT_POLL_SECONDS
    if not math.isfinite(value) or value <= 0:
        return DEFAULT_POLL_SECONDS
    return value


# ---------------------------------------------------------------------------
# 1. Read-only `h-agent session info` probe & validation
# ---------------------------------------------------------------------------


def _validate_context_payload(data: Any) -> dict[str, Any] | None:
    """Strictly validate one `h-agent session info` or stored context dict."""
    if not isinstance(data, Mapping):
        return None
    if data.get("reason") in _REJECTED_PROBE_REASONS:
        return None

    session_id = data.get("session_id")
    if (
        not isinstance(session_id, str)
        or not session_id
        or len(session_id) > MAX_SESSION_ID_CHARS
        or _has_control(session_id)
        or not _valid_utf8(session_id)
    ):
        return None

    context_tokens = data.get("context_tokens")
    if type(context_tokens) is not int or context_tokens <= 0:
        return None

    estimated = data.get("estimated")
    if type(estimated) is not bool:
        return None

    observed_at = data.get("observed_at")
    if (
        not isinstance(observed_at, str)
        or not observed_at
        or len(observed_at) > 64
        or _has_control(observed_at)
        or not _valid_utf8(observed_at)
    ):
        return None

    step_index = data.get("step_index")
    if step_index is not None and (type(step_index) is not int or step_index < 0):
        return None

    result: dict[str, Any] = {
        "session_id": session_id,
        "context_tokens": context_tokens,
        "estimated": estimated,
        "observed_at": observed_at,
    }
    if step_index is not None:
        result["step_index"] = step_index
    return result


def probe_session_context(
    cli: str,
    cwd: str,
    *,
    account: str | None = None,
    pid: int | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float = 5.0,
) -> dict[str, Any] | None:
    """Run read-only ``h-agent session info`` and return validated context telemetry or None."""
    if cli not in SUPPORTED_CLIS:
        return None
    if not isinstance(cwd, str) or not cwd or _has_control(cwd) or not _valid_utf8(cwd):
        return None
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or not math.isfinite(timeout) or timeout <= 0:
        return None

    argv = ["h-agent", "session", "info", cli, "--cwd", cwd]
    if account is not None:
        if (
            not isinstance(account, str)
            or not account
            or account.startswith("-")
            or _has_control(account)
            or not _valid_utf8(account)
        ):
            return None
        argv.extend(["--account", account])
    if pid is not None:
        if type(pid) is not int or pid <= 0:
            return None
        argv.extend(["--pid", str(pid)])
    argv.append("--json")

    run_env = dict(env) if env is not None else dict(os.environ)
    try:
        proc = subprocess.run(
            argv,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            text=True,
            timeout=timeout,
            env=run_env,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired, ValueError):
        return None

    if proc.returncode != 0 or not proc.stdout:
        return None
    if len(proc.stdout.encode("utf-8", errors="ignore")) > MAX_PROBE_STDOUT_BYTES:
        return None
    try:
        parsed = json.loads(proc.stdout)
    except (ValueError, RecursionError):
        return None
    return _validate_context_payload(parsed)


# ---------------------------------------------------------------------------
# 2. Redis context snapshot persistence & fresh-session marker helpers
# ---------------------------------------------------------------------------


def read_agent_context(r, pod: str, tenant: str, agent: str) -> dict[str, Any] | None:
    """Best-effort read of an agent's latest context telemetry for REST/status surfaces.

    Never raises; returns ``None`` if absent, unreadable, or malformed.
    """
    try:
        key = prefix(pod, tenant, agent, CONTEXT_RESOURCE)
        raw = r.get(key)
        if raw is None:
            return None
        text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
        parsed = json.loads(text)
    except Exception:
        return None
    return _validate_context_payload(parsed)


def write_agent_context(
    r,
    pod: str,
    tenant: str,
    agent: str,
    reading: Mapping[str, Any],
    *,
    ttl_seconds: int = CONTEXT_TTL_SECONDS,
) -> bool:
    """Persist one validated reading under ``prefix(pod, tenant, agent, 'context')``.

    Deduplicates unchanged ``(session_id, observed_at, step_index)`` polls (still
    refreshing the TTL) and returns True when a new snapshot was written.
    """
    valid = _validate_context_payload(reading)
    if valid is None:
        return False
    key = prefix(pod, tenant, agent, CONTEXT_RESOURCE)
    existing = read_agent_context(r, pod, tenant, agent)
    if existing is not None and (
        existing["session_id"] == valid["session_id"]
        and existing["observed_at"] == valid["observed_at"]
        and existing.get("step_index") == valid.get("step_index")
        and existing["context_tokens"] == valid["context_tokens"]
        and existing["estimated"] == valid["estimated"]
    ):
        try:
            r.expire(key, ttl_seconds)
        except redis.RedisError:
            pass
        return False

    record = {**valid, "updated_at": now_iso()}
    r.set(key, json.dumps(record, separators=(",", ":")), ex=ttl_seconds)
    return True


def clear_fresh_session_if_rotated(
    r,
    pod: str,
    tenant: str,
    agent: str,
    current_session_id: str,
) -> bool:
    """Delete ``tmux.fresh-session`` once a session_id different from the rolled-over one is observed."""
    if not current_session_id:
        return False
    key = prefix(pod, tenant, agent, FRESH_SESSION_RESOURCE)
    try:
        raw = r.get(key)
        if raw is None:
            return False
        rolled_id = _text(raw)
        if not rolled_id or rolled_id == current_session_id:
            return False
        deleted = r.eval(_CLEAR_IF_MATCH_LUA, 1, key, rolled_id)
        return bool(deleted)
    except Exception:
        return False


# ---------------------------------------------------------------------------
# 3. Symlink-safe bounded transcript extraction
# ---------------------------------------------------------------------------


def _read_regular_file_bounded(
    path: Path,
    *,
    max_bytes: int,
    root: Path | None = None,
) -> bytes | None:
    """Open ``path`` without following symlinks or blocking on FIFOs and read at most ``max_bytes``.

    When a regular file exceeds ``max_bytes``, reads the trailing ``max_bytes``
    and trims any leading partial line so the most recent JSONL entries stay intact.
    """
    if max_bytes < 1:
        return None
    try:
        if has_symlink_component(path):
            return None
        if root is not None:
            if has_symlink_component(root):
                return None
            path.resolve().relative_to(root.resolve())
    except (OSError, ValueError):
        return None

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        truncated = False
        if st.st_size > max_bytes:
            os.lseek(fd, st.st_size - max_bytes, os.SEEK_SET)
            truncated = True
        chunks: list[bytes] = []
        remaining = max_bytes
        while remaining > 0:
            chunk = os.read(fd, min(65536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
    except OSError:
        return None
    finally:
        try:
            os.close(fd)
        except OSError:
            pass

    data = b"".join(chunks)
    if truncated:
        nl = data.find(b"\n")
        if nl == -1:
            return b""
        data = data[nl + 1 :]
    return data


def _iter_jsonl(data: bytes):
    for raw_line in data.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            continue
        if isinstance(parsed, dict):
            yield parsed


def _extract_claude_turns(data: bytes) -> list[tuple[str, str, str | None]]:
    turns: list[tuple[str, str, str | None]] = []
    for record in _iter_jsonl(data):
        if record.get("isSidechain") is True or record.get("isApiErrorMessage") is True or record.get("isSynthetic") is True:
            continue
        rec_type = record.get("type")
        if rec_type not in ("user", "assistant"):
            continue
        message = record.get("message")
        if not isinstance(message, dict):
            continue
        if rec_type == "assistant" and message.get("model") == "<synthetic>":
            continue
        content = message.get("content")
        parts: list[str] = []
        if isinstance(content, str):
            stripped = content.strip()
            if stripped:
                parts.append(stripped)
        elif isinstance(content, list):
            for block in content:
                if not isinstance(block, dict):
                    continue
                if block.get("type") == "text" and isinstance(block.get("text"), str):
                    stripped = block["text"].strip()
                    if stripped:
                        parts.append(stripped)
        if not parts:
            continue
        ts = record.get("timestamp") if isinstance(record.get("timestamp"), str) else None
        turns.append((rec_type, "\n".join(parts), ts))
    return turns


def _is_codex_bootstrap_prompt(text: str) -> bool:
    stripped = text.lstrip()
    return (
        stripped.startswith("# AGENTS.md")
        or stripped.startswith("<environment_context>")
        or stripped.startswith("<INSTRUCTIONS>")
        or stripped.startswith("<permissions instructions>")
    )


def _extract_codex_turns(data: bytes, *, expected_cwd: str) -> list[tuple[str, str, str | None]]:
    turns: list[tuple[str, str, str | None]] = []
    saw_real_user = False
    for record in _iter_jsonl(data):
        rec_type = record.get("type")
        payload = record.get("payload")
        if not isinstance(payload, dict):
            continue
        if rec_type == "session_meta":
            meta_cwd = payload.get("cwd")
            if isinstance(meta_cwd, str) and meta_cwd and meta_cwd != expected_cwd:
                return []
            continue
        if rec_type != "response_item" or payload.get("type") != "message":
            continue
        role = payload.get("role")
        if role not in ("user", "assistant"):
            continue
        content = payload.get("content")
        parts: list[str] = []
        if isinstance(content, str):
            stripped = content.strip()
            if stripped:
                parts.append(stripped)
        elif isinstance(content, list):
            for item in content:
                if isinstance(item, dict) and isinstance(item.get("text"), str):
                    stripped = item["text"].strip()
                    if stripped:
                        parts.append(stripped)
        if not parts:
            continue
        text = "\n".join(parts)
        if role == "user" and not saw_real_user and _is_codex_bootstrap_prompt(text):
            continue
        if role == "user":
            saw_real_user = True
        ts = record.get("timestamp") if isinstance(record.get("timestamp"), str) else None
        turns.append((role, text, ts))
    return turns


def _extract_agy_text(obj: Any) -> str:
    if isinstance(obj, str):
        return obj.strip()
    if isinstance(obj, list):
        parts = [_extract_agy_text(item) for item in obj]
        return "\n".join(p for p in parts if p)
    if isinstance(obj, dict):
        for key in ("modifiedResponse", "response", "userResponse", "text", "content"):
            val = obj.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        items = obj.get("items")
        if isinstance(items, list):
            return _extract_agy_text(items)
        message = obj.get("message")
        if isinstance(message, (dict, str, list)):
            return _extract_agy_text(message)
    return ""


def _extract_agy_turns(data: bytes) -> list[tuple[str, str, str | None]]:
    turns: list[tuple[str, str, str | None]] = []
    for record in _iter_jsonl(data):
        kind = str(record.get("type") or record.get("stepType") or record.get("step_type") or "")
        role = record.get("role")
        ts = (
            record.get("timestamp")
            if isinstance(record.get("timestamp"), str)
            else (record.get("ts") if isinstance(record.get("ts"), str) else None)
        )
        if (
            kind in ("USER_INPUT", "CORTEX_STEP_TYPE_USER_INPUT", "user")
            or role == "user"
            or isinstance(record.get("userInput"), dict)
        ):
            source_obj = record.get("userInput") if isinstance(record.get("userInput"), dict) else record
            text = _extract_agy_text(source_obj)
            if text:
                turns.append(("user", text, ts))
        elif (
            kind in ("PLANNER_RESPONSE", "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "assistant")
            or role == "assistant"
            or isinstance(record.get("plannerResponse"), dict)
        ):
            source_obj = record.get("plannerResponse") if isinstance(record.get("plannerResponse"), dict) else record
            text = _extract_agy_text(source_obj)
            if text:
                turns.append(("assistant", text, ts))
    return turns


def _find_codex_rollout(sessions_dir: Path, session_id: str) -> Path | None:
    try:
        if has_symlink_component(sessions_dir) or not sessions_dir.is_dir():
            return None
    except OSError:
        return None
    suffix = f"-{session_id}.jsonl"
    matches: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(sessions_dir, followlinks=False):
        current = Path(dirpath)
        # Prune any symlinked subdirectories before descending.
        dirnames[:] = sorted(d for d in dirnames if not (current / d).is_symlink())
        for filename in sorted(filenames):
            if filename.startswith("rollout-") and filename.endswith(suffix):
                candidate = current / filename
                if not candidate.is_symlink():
                    matches.append(candidate)
    if not matches:
        return None
    # Deterministic newest-path order (rollout-YYYY-MM-DD... sorts chronologically).
    return matches[-1]


def _source_id_slug(session_id: str) -> str:
    cleaned = _SOURCE_SLUG_RE.sub("-", session_id[:12].lower()).strip("-")
    if cleaned and not cleaned.isdigit():
        return cleaned
    return hashlib.sha256(session_id.encode("utf-8")).hexdigest()[:12]


def _pair_turns(session_id: str, turns: list[tuple[str, str, str | None]]) -> list[dict[str, Any]]:
    """Group chronological (role, text, ts) turns into bounded indexable exchange dicts."""
    if not turns:
        return []
    grouped: list[tuple[list[tuple[str, str | None]], list[tuple[str, str | None]]]] = []
    cur_user: list[tuple[str, str | None]] = []
    cur_asst: list[tuple[str, str | None]] = []

    for role, text, ts in turns:
        if role == "user":
            if cur_asst:
                grouped.append((cur_user, cur_asst))
                cur_user, cur_asst = [], []
            cur_user.append((text, ts))
        else:
            cur_asst.append((text, ts))
    if cur_user or cur_asst:
        grouped.append((cur_user, cur_asst))

    slug = _source_id_slug(session_id)
    exchanges: list[dict[str, Any]] = []
    # Leave headroom below MAX_TEXT_CHARS and MAX_REQUEST_BYTES for JSON metadata + pairs.
    max_side_chars = min(MAX_TEXT_CHARS // 3, 20_000)
    for idx, (u_parts, a_parts) in enumerate(grouped):
        u_text = "\n\n".join(t for t, _ in u_parts).strip()[:max_side_chars]
        a_text = "\n\n".join(t for t, _ in a_parts).strip()[:max_side_chars]
        if not u_text and not a_text:
            continue
        pairs: list[dict[str, str]] = []
        if u_text:
            entry = {"role": "user", "content": u_text}
            if u_parts[0][1]:
                entry["ts"] = u_parts[0][1]
            pairs.append(entry)
        if a_text:
            entry = {"role": "assistant", "content": a_text}
            if a_parts[-1][1]:
                entry["ts"] = a_parts[-1][1]
            pairs.append(entry)
        if u_text and a_text:
            combined = f"User: {u_text}\nAssistant: {a_text}"
        else:
            combined = u_text or a_text
        combined = combined[:MAX_TEXT_CHARS]
        ts = (
            (a_parts[-1][1] if a_parts else None)
            or (u_parts[0][1] if u_parts else None)
            or now_iso()
        )
        exchanges.append({
            "source_id": f"tmux-{slug}-{idx}",
            "text": combined,
            "pairs": pairs,
            "ts": ts,
        })
    return exchanges


def extract_session_exchanges(
    cli: str,
    cwd: str,
    session_id: str,
    *,
    profile: str | None = None,
    home_dir: str | Path | None = None,
    max_bytes: int = DEFAULT_MAX_TRANSCRIPT_BYTES,
) -> list[dict[str, Any]]:
    """Extract chronological (user, assistant) exchange dicts from a CLI's local transcript.

    Symlink-safe (``O_NOFOLLOW``, regular-file ``fstat``, bounded read). Returns ``[]``
    for ``grok`` or when the transcript is missing, unsafe, or unreadable.
    """
    if cli not in SUPPORTED_CLIS or cli == "grok":
        return []
    if not isinstance(cwd, str) or not cwd or _has_control(cwd):
        return []
    if not _is_safe_session_id(session_id):
        return []

    if cli == "claude":
        base = cli_config_dir("claude", profile, home_dir=home_dir)
        project_dir = base / "projects" / cwd.replace("/", "-")
        transcript = project_dir / f"{session_id}.jsonl"
        data = _read_regular_file_bounded(transcript, max_bytes=max_bytes, root=project_dir)
        if not data:
            return []
        turns = _extract_claude_turns(data)
        return _pair_turns(session_id, turns)

    if cli == "codex":
        sessions_dir = cli_config_dir("codex", profile, home_dir=home_dir) / "sessions"
        transcript = _find_codex_rollout(sessions_dir, session_id)
        if transcript is None:
            return []
        data = _read_regular_file_bounded(transcript, max_bytes=max_bytes, root=sessions_dir)
        if not data:
            return []
        turns = _extract_codex_turns(data, expected_cwd=cwd)
        return _pair_turns(session_id, turns)

    if cli == "agy":
        home = Path(home_dir) if home_dir is not None else Path.home()
        brain_root = home / ".gemini" / "antigravity-cli" / "brain"
        transcript = brain_root / session_id / ".system_generated" / "logs" / "transcript.jsonl"
        data = _read_regular_file_bounded(transcript, max_bytes=max_bytes, root=brain_root)
        if not data:
            return []
        turns = _extract_agy_turns(data)
        return _pair_turns(session_id, turns)

    return []


# ---------------------------------------------------------------------------
# 4. Opt-in two-stage rollover policy & safe execution
# ---------------------------------------------------------------------------


def evaluate_rollover(
    *,
    context_tokens: int,
    rollover_tokens: int | None,
    presence_state: str,
    presence_since: datetime | None,
    ingress_depth: int,
    paused: bool,
    has_doing_ticket: bool,
    now: datetime | None = None,
    soft_idle_seconds: float = DEFAULT_SOFT_IDLE_SECONDS,
) -> str | None:
    """Return ``'hard'``, ``'soft'``, or ``None`` for rollover eligibility.

    Disabled unless ``rollover_tokens >= 1000``. Never eligible while paused,
    non-idle (``working``/``unknown``), or when ingress messages are queued.
    """
    if rollover_tokens is None or rollover_tokens < MIN_ROLLOVER_TOKENS:
        return None
    if paused or presence_state != "idle" or ingress_depth > 0:
        return None
    if context_tokens >= rollover_tokens:
        return "hard"
    soft_watermark = int(rollover_tokens * 0.75)
    if context_tokens >= soft_watermark:
        if not has_doing_ticket:
            return "soft"
        if presence_since is not None:
            current_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
            if (current_now - presence_since.astimezone(timezone.utc)).total_seconds() >= soft_idle_seconds:
                return "soft"
    return None


def _build_handoff_message(
    r,
    *,
    pod: str,
    tenant: str,
    agent: str,
    session_id: str,
    office_cmd: str | None = None,
) -> str:
    cmd = office_cmd or os.environ.get("OFFICE_TOOLS", "h-mesh-office")
    lines = [
        f"[session rollover] Started a fresh session after archiving session {session_id[:12]} to long-term memory.",
    ]
    try:
        raw = r.lindex(prefix(pod, tenant, agent, "tasks.doing"), 0)
    except Exception:
        raw = None
    if raw is not None:
        try:
            ticket = normalize_ticket(raw, state="doing")
        except BoardError:
            ticket = None
        if isinstance(ticket, dict):
            short_id = str(ticket.get("id", ""))[:8]
            title = str(ticket.get("title", "")).strip()
            lines.append(f"Open doing ticket: {short_id} — {title}")
            notes = ticket.get("notes") or []
            recent_notes = notes[-_HANDOFF_NOTES_LIMIT:]
            if recent_notes:
                lines.append("Recent ticket notes:")
                for note in recent_notes:
                    if isinstance(note, dict):
                        note_text = str(note.get("text", "")).strip()
                        if note_text:
                            lines.append(f"- {note_text}")
    lines.append(f'Prior session context is searchable via: {cmd} recall "<query>"')
    return "\n".join(lines)


def _index_exchanges(
    client: MemoryClient,
    *,
    agent: str,
    session_id: str,
    cli: str,
    exchanges: list[dict[str, Any]],
) -> tuple[bool, str]:
    for exchange in exchanges:
        job: dict[str, Any] = {
            "scope": "agent",
            "agent": agent,
            "source_id": exchange["source_id"],
            "text": exchange["text"],
            "pairs": exchange["pairs"],
            "ts": exchange["ts"],
            "session_id": session_id,
            "source": "tmux-rollover",
            "cli": cli,
        }
        # Guard against wire-size overrun if JSON escaping inflates a single exchange.
        wire = json.dumps({"method": "index", "params": job}, separators=(",", ":")).encode("utf-8") + b"\n"
        if len(wire) > MAX_REQUEST_BYTES:
            job.pop("pairs", None)
            wire = json.dumps({"method": "index", "params": job}, separators=(",", ":")).encode("utf-8") + b"\n"
            if len(wire) > MAX_REQUEST_BYTES:
                return False, "request_too_large"
        reply = client.call("index", **job)
        if not isinstance(reply, dict) or reply.get("ok") is not True:
            detail = (
                reply.get("detail") or reply.get("error") or "unavailable"
                if isinstance(reply, dict)
                else "malformed_reply"
            )
            return False, str(detail)
        result = reply.get("result")
        if not isinstance(result, dict):
            return False, "malformed_result"
        if result.get("indexed") is True or result.get("reason") == "duplicate":
            continue
        return False, str(result.get("reason") or "index_failed")
    return True, "ok"


def _agent_model_for_rollover(agent: str, provider: dict | None) -> str | None:
    if provider is not None:
        return None
    model = os.environ.get("DEFAULT_MODEL", "")
    for pair in os.environ.get("AGENT_MODELS", "").split(","):
        name, sep, value = pair.partition("=")
        if sep and name == agent:
            model = value
    return model or None


def perform_rollover(
    r,
    *,
    pod: str,
    tenant: str,
    agent: str,
    session_name: str,
    reading: Mapping[str, Any],
    cli: str,
    cwd: str,
    profile: str | None = None,
    provider: dict | None = None,
    model: str | None = None,
    skip_permissions: bool | None = None,
    claude_tools: str | None = None,
    socket: str | None = None,
    home_dir: str | Path | None = None,
    run_dir: str | Path | None = None,
    log_file: str | Path | None = None,
    memory_client: MemoryClient | None = None,
    office_cmd: str | None = None,
) -> dict[str, Any]:
    """Archive the completed transcript into vector memory, respawn fresh, and send handoff.

    Aborts cleanly without respawning if the session was already rolled over,
    no transcript exchanges can be extracted, or `memory_indexer` fails/is unavailable.
    """
    valid = _validate_context_payload(reading)
    if valid is None:
        return {"rolled": False, "reason": "invalid_reading"}
    session_id = valid["session_id"]

    rolled_key = prefix(pod, tenant, agent, ROLLED_SESSION_RESOURCE)
    fresh_key = prefix(pod, tenant, agent, FRESH_SESSION_RESOURCE)

    if _text(r.get(rolled_key)) == session_id:
        return {"rolled": False, "reason": "already_rolled"}

    exchanges = extract_session_exchanges(cli, cwd, session_id, profile=profile, home_dir=home_dir)
    if not exchanges:
        log_record(
            "tmux", "warning", destination=agent,
            reason=f"rollover aborted for session {session_id[:12]}: no transcript exchanges extracted",
        )
        return {"rolled": False, "reason": "empty_transcript"}

    client = memory_client or MemoryClient.from_run_dir(run_dir or default_run_dir(tenant))
    indexed_ok, detail = _index_exchanges(
        client, agent=agent, session_id=session_id, cli=cli, exchanges=exchanges,
    )
    if not indexed_ok:
        log_record(
            "tmux", "warning", destination=agent,
            reason=f"rollover aborted for session {session_id[:12]}: indexing failed ({detail})",
        )
        return {"rolled": False, "reason": "index_failed", "detail": detail}

    with delivery_lock(r, pod=pod, tenant=tenant, agent=agent, acquire_timeout=5.0):
        # Re-check safety conditions under the agent's delivery lock before killing the pane.
        if not is_member(r, pod=pod, tenant=tenant, agent=agent):
            return {"rolled": False, "reason": "not_enrolled"}
        if r.get(prefix(pod, tenant, agent, "paused")):
            return {"rolled": False, "reason": "paused"}
        if int(r.llen(prefix(pod, tenant, agent, "ingress")) or 0) > 0:
            return {"rolled": False, "reason": "ingress_non_empty"}
        raw_presence = r.hgetall(prefix(pod, tenant, agent, "presence")) or {}
        presence_state = _text(raw_presence.get(b"state") or raw_presence.get("state")) or "unknown"
        if presence_state != "idle":
            return {"rolled": False, "reason": "not_idle"}
        if _text(r.get(rolled_key)) == session_id:
            return {"rolled": False, "reason": "already_rolled"}

        r.set(fresh_key, session_id, ex=FRESH_SESSION_TTL_SECONDS)
        r.set(rolled_key, session_id, ex=ROLLED_SESSION_TTL_SECONDS)

        cmd = (
            tmux_ops.window_env(
                agent,
                tenant=tenant,
                cwd=cwd,
                cli=cli,
                profile=profile,
                provider=provider,
                skip_permissions=skip_permissions,
                claude_tools=claude_tools,
                log_file=log_file,
            )
            + tmux_ops.start_agent_command(cli, resume=False, model=model)
        )
        rc, _out, err = tmux_ops.run_tmux(
            "respawn-pane", "-k", "-t", f"{session_name}:{agent}", "-c", cwd, *cmd,
            socket=socket,
        )
        if rc != 0:
            # Pane was not respawned: remove the markers so a later pass can retry.
            try:
                r.delete(fresh_key, rolled_key)
            except redis.RedisError:
                pass
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover respawn-pane failed for session {session_id[:12]}: {err}",
            )
            return {"rolled": False, "reason": "respawn_failed", "detail": err}

    handoff_text = _build_handoff_message(
        r, pod=pod, tenant=tenant, agent=agent, session_id=session_id, office_cmd=office_cmd,
    )
    handoff_sent = False
    try:
        envelope = build_envelope(
            kind="Message",
            source="watchdog",
            destination=agent,
            payload={"text": handoff_text},
            pod=pod,
            tenant=tenant,
        )
        admitted, _, _ = admit_ingress(
            r,
            pod=pod,
            tenant=tenant,
            destinations=[agent],
            raw=encode_envelope(envelope),
            limit=300,
        )
        handoff_sent = bool(admitted)
    except Exception as exc:
        log_record(
            "tmux", "warning", destination=agent,
            reason=f"rollover handoff send failed for session {session_id[:12]}: {type(exc).__name__}",
        )

    log_record(
        "tmux", "session_rolled_over", destination=agent,
        reason=(
            f"session={session_id} tokens={valid['context_tokens']} "
            f"exchanges={len(exchanges)} handoff={handoff_sent}"
        ),
    )
    return {
        "rolled": True,
        "session_id": session_id,
        "exchanges": len(exchanges),
        "handoff_sent": handoff_sent,
    }


# ---------------------------------------------------------------------------
# 5. Periodic monitor driver (invoked by Watchdog)
# ---------------------------------------------------------------------------


class ContextMonitor:
    """Poll interactive tmux agents with `h-agent session info` and perform opt-in rollover."""

    def __init__(
        self,
        r,
        *,
        pod: str,
        tenant: str,
        session_name: str,
        socket: str | None = None,
        home_dir: str | Path | None = None,
        run_dir: str | Path | None = None,
        rollover_tokens: int | None = None,
        soft_idle_seconds: float | None = None,
        probe_timeout: float = 5.0,
        log_file: str | Path | None = None,
        memory_client: MemoryClient | None = None,
    ):
        self.r = r
        self.pod = pod
        self.tenant = tenant
        self.session_name = session_name
        self.socket = socket
        self.home_dir = Path(home_dir) if home_dir is not None else None
        self.run_dir = Path(run_dir) if run_dir is not None else None
        self._explicit_rollover_tokens = rollover_tokens
        self._explicit_soft_idle_seconds = soft_idle_seconds
        self.probe_timeout = probe_timeout
        self.log_file = log_file
        self.memory_client = memory_client

    def _rollover_tokens(self) -> int | None:
        if self._explicit_rollover_tokens is not None:
            return self._explicit_rollover_tokens if self._explicit_rollover_tokens >= MIN_ROLLOVER_TOKENS else None
        return parse_rollover_tokens(os.environ.get("TMUX_ROLLOVER_TOKENS"))

    def _soft_idle_seconds(self) -> float:
        if self._explicit_soft_idle_seconds is not None:
            return self._explicit_soft_idle_seconds
        return parse_soft_idle_seconds(os.environ.get("TMUX_ROLLOVER_SOFT_IDLE_SECONDS"))

    def _window_pids(self) -> dict[str, int]:
        try:
            rc, output, _ = tmux_ops.run_tmux(
                "list-panes", "-s", "-t", self.session_name,
                "-F", "#{window_name}\t#{pane_pid}",
                socket=self.socket,
            )
        except Exception:
            return {}
        if rc != 0:
            return {}
        pids: dict[str, int] = {}
        for line in output.splitlines():
            try:
                name, raw_pid = line.rsplit("\t", 1)
                pid = int(raw_pid)
                if pid > 0 and name not in pids:
                    pids[name] = pid
            except ValueError:
                continue
        return pids

    def _resolve_provider(self, agent: str) -> tuple[bool, dict | None]:
        """Return (ok, provider_or_None). ``ok=False`` means a bound provider is missing."""
        raw = self.r.get(prefix(self.pod, self.tenant, agent, "provider"))
        if not raw:
            return True, None
        name = (_text(raw) or "").strip()
        if not name:
            return True, None
        try:
            provider = resolve_provider(self.tenant, name)
        except ProviderConfigError:
            return False, None
        if provider is None:
            return False, None
        return True, provider

    def poll_agent(
        self,
        agent: str,
        *,
        pid: int | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        cli = _text(self.r.get(prefix(self.pod, self.tenant, agent, "launch")))
        if cli not in SUPPORTED_CLIS:
            return None
        profile = _text(self.r.get(prefix(self.pod, self.tenant, agent, "profile"))) or None
        cwd = get_agent_workdir(agent)
        account = None if cli == "agy" else profile

        reading = probe_session_context(
            cli, cwd, account=account, pid=pid, timeout=self.probe_timeout,
        )
        if reading is None:
            return None

        write_agent_context(self.r, self.pod, self.tenant, agent, reading)
        clear_fresh_session_if_rotated(self.r, self.pod, self.tenant, agent, reading["session_id"])

        cap = self._rollover_tokens()
        if cap is None:
            return reading

        raw_presence = self.r.hgetall(prefix(self.pod, self.tenant, agent, "presence")) or {}
        presence_state = _text(raw_presence.get(b"state") or raw_presence.get("state")) or "unknown"
        presence_since = _parse_timestamp(_text(raw_presence.get(b"since") or raw_presence.get("since")))
        ingress_depth = int(self.r.llen(prefix(self.pod, self.tenant, agent, "ingress")) or 0)
        paused = bool(self.r.get(prefix(self.pod, self.tenant, agent, "paused")))
        has_doing = self.r.lindex(prefix(self.pod, self.tenant, agent, "tasks.doing"), 0) is not None

        trigger = evaluate_rollover(
            context_tokens=reading["context_tokens"],
            rollover_tokens=cap,
            presence_state=presence_state,
            presence_since=presence_since,
            ingress_depth=ingress_depth,
            paused=paused,
            has_doing_ticket=has_doing,
            now=now,
            soft_idle_seconds=self._soft_idle_seconds(),
        )
        if trigger is None:
            return reading

        provider_ok, provider = self._resolve_provider(agent)
        if not provider_ok:
            log_record(
                "tmux", "warning", destination=agent,
                reason="rollover aborted: bound local provider is missing or invalid",
            )
            return reading

        raw_skip = self.r.get(prefix(self.pod, self.tenant, agent, "skip-permissions"))
        skip_permissions = None if raw_skip is None else (_text(raw_skip) == "1")
        raw_tools = self.r.get(prefix(self.pod, self.tenant, agent, "claude-tools"))
        claude_tools = None if raw_tools is None else (_text(raw_tools) or "")

        perform_rollover(
            self.r,
            pod=self.pod,
            tenant=self.tenant,
            agent=agent,
            session_name=self.session_name,
            reading=reading,
            cli=cli,
            cwd=cwd,
            profile=profile,
            provider=provider,
            model=_agent_model_for_rollover(agent, provider),
            skip_permissions=skip_permissions,
            claude_tools=claude_tools,
            socket=self.socket,
            home_dir=self.home_dir,
            run_dir=self.run_dir,
            log_file=self.log_file,
            memory_client=self.memory_client,
        )
        return reading

    def tick(self, *, now: datetime | None = None) -> dict[str, dict[str, Any]]:
        """Poll every enrolled TUI agent once; per-agent failures are isolated."""
        results: dict[str, dict[str, Any]] = {}
        tui_agents = sorted(
            agent
            for agent in members(self.r, pod=self.pod, tenant=self.tenant)
            if port_type(self.r, pod=self.pod, tenant=self.tenant, agent=agent) in TUI_PORT_TYPES
        )
        if not tui_agents:
            return results
        pids = self._window_pids()
        for agent in tui_agents:
            try:
                reading = self.poll_agent(agent, pid=pids.get(agent), now=now)
                if reading is not None:
                    results[agent] = reading
            except Exception as exc:
                try:
                    log_record(
                        "tmux", "warning", destination=agent,
                        reason=f"context monitor failed: {type(exc).__name__}",
                    )
                except Exception:
                    pass
        return results
