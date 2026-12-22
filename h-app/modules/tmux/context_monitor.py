"""Interactive tmux context monitor (`h-agent session info`) and opt-in clean rollover.

This module provides:
1. Read-only `h-agent session info` probing (`probe_session_context`) with strict
   output validation and zero mutation of CLI configs or Claude's `statusLine`.
2. Redis context snapshot storage (`write_agent_context`, `read_agent_context`)
   under `prefix(pod, tenant, agent, "context")` with poll deduplication and
   incarnation/pane fencing.
3. Directory-fd symlink-pinned, bounded transcript extraction
   (`extract_session_exchanges`) for Claude, Codex, and `agy` (`grok` returns `[]`).
4. Opt-in two-stage session rollover (`evaluate_rollover`, `perform_rollover`)
   gated by `TMUX_ROLLOVER_TOKENS`: archives exchanges into Redis 8 vector
   memory via `memory_indexer`, atomically marks `tmux.fresh-session` /
   `tmux.rolled-session`, respawns the exact pane with `resume=False`, and
   admits a compact structured handoff message under the same `delivery_lock`.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import subprocess
import threading
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis

from core.dispatch import delivery_lock
from core.envelope import build as build_envelope, encode as encode_envelope
from core.keys import incarnation_key, prefix, validate_segment
from core.logging import log_record
from core.queues import admit_ingress
from core.registry import TUI_PORT_TYPES, is_member, port_type
from lib.board_interaction import normalize_ticket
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
DEFAULT_INGRESS_MAX = 300
MIN_ROLLOVER_TOKENS = 1000
DEFAULT_MAX_TRANSCRIPT_BYTES = 8 * 1024 * 1024
MAX_HEADER_BYTES = 64 * 1024
MAX_PROBE_STDOUT_BYTES = 256 * 1024
MAX_SESSION_ID_CHARS = 128
MAX_HANDOFF_CHARS = 4096

_REJECTED_PROBE_REASONS = frozenset(("not_found", "ambiguous", "unavailable"))
_SAFE_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SAFE_PROFILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$")
_CLAUDE_SLUG_RE = re.compile(r"[^A-Za-z0-9]")
_PANE_ID_RE = re.compile(r"^%[0-9]+$")
_HANDOFF_NOTES_LIMIT = 3

# Atomic compare-and-delete so we only ever unwind or clear our own marker value.
_CLEAR_IF_MATCH_LUA = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0"
)

# Atomic rollover precondition check + marker publication.
# Verifies every mutable Redis guard at the exact instant markers are published
# (AFTER the up-to-5s re-probe and command/handoff build), so a concurrent pause,
# ingress message, presence flip, config change, or StopAgent retirement can
# never be overwritten or slip through to respawn-pane.
# KEYS[1]  = registry hash
# KEYS[2]  = incarnation key
# KEYS[3]  = launch key
# KEYS[4]  = profile key
# KEYS[5]  = paused key
# KEYS[6]  = ingress list
# KEYS[7]  = presence hash
# KEYS[8]  = tasks.doing list
# KEYS[9]  = tmux.fresh-session key
# KEYS[10] = tmux.rolled-session key
# ARGV[1]  = agent name
# ARGV[2]  = expected_incarnation_present ("1" or "0")
# ARGV[3]  = expected_incarnation ("" when absent)
# ARGV[4]  = expected_cli
# ARGV[5]  = expected_profile ("" when None)
# ARGV[6]  = session_id
# ARGV[7]  = fresh_ttl_seconds
# ARGV[8]  = rolled_ttl_seconds
# ARGV[9]  = soft_mode ("1" when soft watermark applies, "0" otherwise)
# ARGV[10] = allowed_since (exact presence.since that satisfied soft_idle_seconds, or "")
_PUBLISH_ROLLOVER_MARKERS_LUA = """
local pt = redis.call('HGET', KEYS[1], ARGV[1])
if not pt then
    return 'not_enrolled'
end
if pt ~= 'tmux' then
    return 'port_changed'
end
local cur_inc = redis.call('GET', KEYS[2])
if ARGV[2] == '1' then
    if not cur_inc or cur_inc ~= ARGV[3] then
        return 'incarnation_changed'
    end
else
    if cur_inc then
        return 'incarnation_changed'
    end
end
local cur_cli = redis.call('GET', KEYS[3])
local cur_prof = redis.call('GET', KEYS[4]) or ''
if cur_cli ~= ARGV[4] or cur_prof ~= ARGV[5] then
    return 'config_changed'
end
local paused = redis.call('GET', KEYS[5])
if paused and paused ~= '' then
    return 'paused'
end
if redis.call('LLEN', KEYS[6]) > 0 then
    return 'ingress_non_empty'
end
local pstate = redis.call('HGET', KEYS[7], 'state')
if pstate ~= 'idle' then
    return 'not_idle'
end
if ARGV[9] == '1' then
    if redis.call('LLEN', KEYS[8]) > 0 then
        local psince = redis.call('HGET', KEYS[7], 'since')
        if ARGV[10] == '' or not psince or psince ~= ARGV[10] then
            return 'no_longer_eligible'
        end
    end
end
if redis.call('GET', KEYS[10]) == ARGV[6] then
    return 'already_rolled'
end
redis.call('SET', KEYS[9], ARGV[6], 'EX', tonumber(ARGV[7]))
redis.call('SET', KEYS[10], ARGV[6], 'EX', tonumber(ARGV[8]))
return 'ok'
"""

# Atomic fenced context write + TTL + conditional fresh-session clear.
# Prevents a stale background poll from resurrecting context or clearing a
# rehired agent's fresh-session marker across a concurrent StopAgent retirement.
# KEYS[1] = registry hash
# KEYS[2] = incarnation key
# KEYS[3] = context key
# KEYS[4] = tmux.fresh-session key
# ARGV[1] = agent name
# ARGV[2] = expected_incarnation_present ("1" or "0")
# ARGV[3] = expected_incarnation ("" when absent)
# ARGV[4] = payload_json (serialized reading with updated_at)
# ARGV[5] = ttl_seconds
# ARGV[6] = session_id
# ARGV[7] = observed_at
# ARGV[8] = step_index_str ("" when absent, else integer string)
# ARGV[9] = context_tokens_str
# ARGV[10] = estimated_str ("1" or "0")
# Returns: 0 = fenced/rejected, 1 = written, 2 = deduplicated (TTL refreshed)
_WRITE_CONTEXT_FENCED_LUA = """
local pt = redis.call('HGET', KEYS[1], ARGV[1])
if not pt or pt ~= 'tmux' then
    return 0
end
local cur_inc = redis.call('GET', KEYS[2])
if ARGV[2] == '1' then
    if not cur_inc or cur_inc ~= ARGV[3] then
        return 0
    end
else
    if cur_inc then
        return 0
    end
end
local ttl = tonumber(ARGV[5])
local existing_raw = redis.call('GET', KEYS[3])
local outcome = 1
if existing_raw then
    local ok, ex = pcall(cjson.decode, existing_raw)
    if ok and type(ex) == 'table' then
        local canonical = true
        for k, _ in pairs(ex) do
            if (
                k ~= 'session_id'
                and k ~= 'observed_at'
                and k ~= 'context_tokens'
                and k ~= 'estimated'
                and k ~= 'updated_at'
                and not (k == 'step_index' and ARGV[8] ~= '')
            ) then
                canonical = false
                break
            end
        end
        local step_match = false
        if ARGV[8] == '' then
            step_match = (ex['step_index'] == nil)
        else
            step_match = (type(ex['step_index']) == 'number' and ex['step_index'] == tonumber(ARGV[8]))
        end
        local ex_est = (type(ex['estimated']) == 'boolean') and (ex['estimated'] and '1' or '0') or ''
        if (
            canonical
            and type(ex['updated_at']) == 'string'
            and type(ex['session_id']) == 'string' and ex['session_id'] == ARGV[6]
            and type(ex['observed_at']) == 'string' and ex['observed_at'] == ARGV[7]
            and step_match
            and type(ex['context_tokens']) == 'number' and ex['context_tokens'] == tonumber(ARGV[9])
            and ex_est == ARGV[10]
        ) then
            redis.call('EXPIRE', KEYS[3], ttl)
            outcome = 2
        end
    end
end
if outcome == 1 then
    redis.call('SET', KEYS[3], ARGV[4], 'EX', ttl)
end
local rolled = redis.call('GET', KEYS[4])
if rolled and rolled ~= '' and rolled ~= ARGV[6] then
    redis.call('DEL', KEYS[4])
end
return outcome
"""

_UNSET: Any = object()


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


def _is_safe_profile(profile: Any) -> bool:
    if profile is None:
        return True
    return (
        isinstance(profile, str)
        and bool(_SAFE_PROFILE_RE.fullmatch(profile))
        and ".." not in profile
    )


def _normalize_abs_cwd(cwd: Any) -> str | None:
    if not isinstance(cwd, str) or not cwd or _has_control(cwd) or not _valid_utf8(cwd):
        return None
    if not os.path.isabs(cwd):
        return None
    if ".." in Path(cwd).parts:
        return None
    return os.path.normpath(cwd)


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


def _parse_ingress_max(raw: str | None = None) -> int:
    val = raw if raw is not None else os.environ.get("INGRESS_MAX")
    if val is None or not val.strip():
        return DEFAULT_INGRESS_MAX
    try:
        parsed = int(val.strip())
    except ValueError:
        return DEFAULT_INGRESS_MAX
    return parsed if parsed > 0 else DEFAULT_INGRESS_MAX


# ---------------------------------------------------------------------------
# 1. Read-only `h-agent session info` probe & validation
# ---------------------------------------------------------------------------


def _validate_context_payload(data: Any) -> dict[str, Any] | None:
    """Strictly validate one `h-agent session info` or stored context dict."""
    if not isinstance(data, Mapping):
        return None
    reason = data.get("reason")
    if reason is not None:
        if not isinstance(reason, str) or reason in _REJECTED_PROBE_REASONS:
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
    norm_cwd = _normalize_abs_cwd(cwd)
    if norm_cwd is None:
        return None
    if not isinstance(timeout, (int, float)) or isinstance(timeout, bool) or not math.isfinite(timeout) or timeout <= 0:
        return None

    argv = ["h-agent", "session", "info", cli, "--cwd", norm_cwd]
    if account is not None:
        if not _is_safe_profile(account):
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
# 2. Redis context snapshot persistence & lifecycle cleanup helpers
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


def write_agent_context_fenced(
    r,
    pod: str,
    tenant: str,
    agent: str,
    reading: Mapping[str, Any],
    *,
    expected_incarnation: str | None,
    ttl_seconds: int = CONTEXT_TTL_SECONDS,
) -> bool:
    """Atomically verify enrollment/tmux/incarnation, persist context with TTL, and clear rotated fresh-session.

    Executes all checks and mutations in ONE Redis Lua script so concurrent
    ``StopAgent`` retirement cannot be overwritten by a stale background poll.
    Returns ``True`` when accepted (written or deduplicated), ``False`` when
    fenced out or invalid. Propagates ``redis.RedisError`` so callers fail closed.
    """
    valid = _validate_context_payload(reading)
    if valid is None:
        return False
    record = {**valid, "updated_at": now_iso()}
    payload_json = json.dumps(record, separators=(",", ":"))
    step_str = "" if "step_index" not in valid else str(valid["step_index"])
    est_str = "1" if valid["estimated"] else "0"
    res = r.eval(
        _WRITE_CONTEXT_FENCED_LUA,
        4,
        prefix(pod, tenant, resource="registry"),
        incarnation_key(pod, tenant, agent),
        prefix(pod, tenant, agent, CONTEXT_RESOURCE),
        prefix(pod, tenant, agent, FRESH_SESSION_RESOURCE),
        agent,
        "1" if expected_incarnation is not None else "0",
        "" if expected_incarnation is None else expected_incarnation,
        payload_json,
        str(int(ttl_seconds)),
        valid["session_id"],
        valid["observed_at"],
        step_str,
        str(valid["context_tokens"]),
        est_str,
    )
    return bool(res)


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


def clear_agent_context_state(r, *, pod: str, tenant: str, agent: str) -> None:
    """Best-effort cleanup of ``context``, ``tmux.fresh-session``, and ``tmux.rolled-session`` on retire.

    Never raises so agent retirement never fails on Redis hiccups or mock clients.
    """
    try:
        keys = (
            prefix(pod, tenant, agent, CONTEXT_RESOURCE),
            prefix(pod, tenant, agent, FRESH_SESSION_RESOURCE),
            prefix(pod, tenant, agent, ROLLED_SESSION_RESOURCE),
        )
        r.delete(*keys)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# 3. Directory-fd symlink-pinned, bounded transcript extraction
# ---------------------------------------------------------------------------


def _open_dir_chain(path: Path) -> int | None:
    """Open an absolute directory by walking every component with ``O_DIRECTORY | O_NOFOLLOW``."""
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    if not path.is_absolute():
        return None
    parts = path.parts
    if not parts or parts[0] != os.sep or ".." in parts:
        return None
    try:
        fd = os.open(os.sep, dir_flags)
    except OSError:
        return None
    for part in parts[1:]:
        if not part or part == ".":
            continue
        try:
            next_fd = os.open(part, dir_flags, dir_fd=fd)
        except OSError:
            os.close(fd)
            return None
        os.close(fd)
        fd = next_fd
    return fd


def _open_regular_via_dirfd(root: Path, rel_parts: Sequence[str]) -> int | None:
    """Open ``root / rel_parts`` with every directory component pinned via ``O_DIRECTORY | O_NOFOLLOW``."""
    if not rel_parts:
        return None
    for part in rel_parts:
        if not part or part in (".", "..") or os.sep in part or "/" in part or "\\" in part:
            return None
    try:
        if has_symlink_component(root):
            return None
    except OSError:
        return None

    dir_fd = _open_dir_chain(root)
    if dir_fd is None:
        return None
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        for part in rel_parts[:-1]:
            next_fd = os.open(part, dir_flags, dir_fd=dir_fd)
            os.close(dir_fd)
            dir_fd = next_fd
        file_flags = (
            os.O_RDONLY
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0)
            | getattr(os, "O_CLOEXEC", 0)
        )
        file_fd = os.open(rel_parts[-1], file_flags, dir_fd=dir_fd)
    except OSError:
        os.close(dir_fd)
        return None
    os.close(dir_fd)

    try:
        st = os.fstat(file_fd)
        if not stat.S_ISREG(st.st_mode):
            os.close(file_fd)
            return None
    except OSError:
        os.close(file_fd)
        return None
    return file_fd


def _read_exact_bound(fd: int, max_bytes: int) -> bytes:
    chunks: list[bytes] = []
    remaining = max_bytes
    while remaining > 0:
        chunk = os.read(fd, min(65536, remaining))
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _read_fd_head_and_tail(
    fd: int,
    *,
    head_bytes: int = MAX_HEADER_BYTES,
    max_bytes: int = DEFAULT_MAX_TRANSCRIPT_BYTES,
) -> tuple[bytes, bytes, int] | None:
    """From one opened regular ``fd``, read bounded first line, bounded tail, and tail's file byte offset."""
    if max_bytes < 1 or head_bytes < 1:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        os.lseek(fd, 0, os.SEEK_SET)
        if st.st_size <= max_bytes:
            full = _read_exact_bound(fd, max_bytes)
            nl = full.find(b"\n")
            first_line = full if nl == -1 else full[:nl]
            return first_line, full, 0
        head_buf = _read_exact_bound(fd, head_bytes)
        nl = head_buf.find(b"\n")
        first_line = head_buf if nl == -1 else head_buf[:nl]
        seek_start = st.st_size - max_bytes
        os.lseek(fd, seek_start, os.SEEK_SET)
        tail = _read_exact_bound(fd, max_bytes)
    except OSError:
        return None

    tail_nl = tail.find(b"\n")
    if tail_nl == -1:
        return first_line, b"", seek_start
    return first_line, tail[tail_nl + 1 :], seek_start + tail_nl + 1


def _read_regular_via_dirfd_bounded(
    root: Path,
    rel_parts: Sequence[str],
    *,
    max_bytes: int,
) -> tuple[bytes, bytes, int] | None:
    fd = _open_regular_via_dirfd(root, rel_parts)
    if fd is None:
        return None
    try:
        return _read_fd_head_and_tail(fd, max_bytes=max_bytes)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def _iter_jsonl_with_offsets(data: bytes, base_offset: int = 0):
    pos = 0
    for raw_line in data.splitlines(keepends=True):
        line_offset = base_offset + pos
        pos += len(raw_line)
        line = raw_line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            continue
        if isinstance(parsed, dict):
            yield line_offset, parsed


def _resolve_claude_project_dir_rel(projects_root: Path, norm_cwd: str) -> str | None:
    """Resolve Claude's project subdir matching upstream `h-agent` slugging (rejecting ambiguity)."""
    slug = _CLAUDE_SLUG_RE.sub("-", norm_cwd)
    if len(slug) <= 200:
        return slug
    dir_fd = _open_dir_chain(projects_root)
    if dir_fd is None:
        return None
    try:
        entries = sorted(os.listdir(dir_fd))
        prefix_200 = slug[:200]
        matches: list[str] = []
        for entry in entries:
            if entry.startswith(prefix_200):
                try:
                    st = os.lstat(entry, dir_fd=dir_fd)
                except OSError:
                    continue
                if stat.S_ISDIR(st.st_mode):
                    matches.append(entry)
    except OSError:
        return None
    finally:
        os.close(dir_fd)
    if len(matches) != 1:
        return None
    return matches[0]


def resolve_claude_project_dir(projects_root: Path, cwd: str) -> Path | None:
    """Resolve Claude's project dir for `cwd` using upstream `[^A-Za-z0-9]` -> `-` & >200-char prefix rules."""
    norm_cwd = _normalize_abs_cwd(cwd)
    if norm_cwd is None:
        return None
    rel = _resolve_claude_project_dir_rel(projects_root, norm_cwd)
    if rel is None:
        return None
    return projects_root / rel


def _extract_claude_turns(
    data: bytes,
    *,
    expected_cwd: str,
    expected_session_id: str,
    base_offset: int = 0,
) -> list[tuple[str, str, str | None, int]]:
    turns: list[tuple[str, str, str | None, int]] = []
    saw_paired_identity = False
    for line_offset, record in _iter_jsonl_with_offsets(data, base_offset=base_offset):
        rec_cwd = record.get("cwd")
        row_cwd_ok = False
        if isinstance(rec_cwd, str) and rec_cwd:
            norm_rec_cwd = _normalize_abs_cwd(rec_cwd)
            if norm_rec_cwd != expected_cwd:
                return []
            row_cwd_ok = True
        rec_sid = record.get("sessionId")
        row_sid_ok = False
        if isinstance(rec_sid, str) and rec_sid:
            if rec_sid != expected_session_id:
                return []
            row_sid_ok = True
        if row_cwd_ok and row_sid_ok:
            saw_paired_identity = True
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
        turns.append((rec_type, "\n".join(parts), ts, line_offset))
    if not saw_paired_identity:
        return []
    return turns


def _is_codex_bootstrap_prompt(text: str) -> bool:
    stripped = text.lstrip()
    return (
        stripped.startswith("# AGENTS.md")
        or stripped.startswith("<environment_context>")
        or stripped.startswith("<INSTRUCTIONS>")
        or stripped.startswith("<permissions instructions>")
    )


def _validate_codex_session_meta(
    first_line: bytes,
    *,
    expected_cwd: str,
    expected_session_id: str,
) -> bool:
    if not first_line:
        return False
    try:
        header = json.loads(first_line.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        return False
    if not isinstance(header, dict) or header.get("type") != "session_meta":
        return False
    payload = header.get("payload")
    if not isinstance(payload, dict):
        return False
    if payload.get("id") != expected_session_id:
        return False
    if payload.get("source") != "cli":
        return False
    meta_cwd = _normalize_abs_cwd(payload.get("cwd"))
    return meta_cwd == expected_cwd


def _extract_codex_turns(data: bytes, *, base_offset: int = 0) -> list[tuple[str, str, str | None, int]]:
    turns: list[tuple[str, str, str | None, int]] = []
    saw_real_user = False
    for line_offset, record in _iter_jsonl_with_offsets(data, base_offset=base_offset):
        rec_type = record.get("type")
        payload = record.get("payload")
        if not isinstance(payload, dict):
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
        turns.append((role, text, ts, line_offset))
    return turns


def _find_codex_rollout_rel(sessions_dir: Path, session_id: str) -> tuple[str, ...] | None:
    """Walk ``sessions_dir`` via pinned ``dir_fd``s; return unique rel path or None if absent/ambiguous."""
    try:
        if has_symlink_component(sessions_dir):
            return None
    except OSError:
        return None
    root_fd = _open_dir_chain(sessions_dir)
    if root_fd is None:
        return None

    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    suffix = f"-{session_id}.jsonl"
    matches: list[tuple[str, ...]] = []

    def _walk(cur_fd: int, rel: tuple[str, ...], depth: int) -> None:
        if depth > 6 or len(matches) > 1:
            return
        try:
            entries = sorted(os.listdir(cur_fd))
        except OSError:
            return
        for entry in entries:
            if len(matches) > 1:
                return
            try:
                st = os.lstat(entry, dir_fd=cur_fd)
            except OSError:
                continue
            if stat.S_ISDIR(st.st_mode):
                try:
                    child_fd = os.open(entry, dir_flags, dir_fd=cur_fd)
                except OSError:
                    continue
                try:
                    _walk(child_fd, rel + (entry,), depth + 1)
                finally:
                    os.close(child_fd)
            elif stat.S_ISREG(st.st_mode) and entry.startswith("rollout-") and entry.endswith(suffix):
                matches.append(rel + (entry,))

    try:
        _walk(root_fd, (), 0)
    finally:
        os.close(root_fd)

    if len(matches) != 1:
        return None
    return matches[0]


def resolve_claude_project_dir(projects_root: Path, cwd: str) -> Path | None:
    """Resolve Claude's project dir for `cwd` using upstream `[^A-Za-z0-9]` -> `-` & >200-char prefix rules."""
    norm_cwd = _normalize_abs_cwd(cwd)
    if norm_cwd is None:
        return None
    rel = _resolve_claude_project_dir_rel(projects_root, norm_cwd)
    if rel is None:
        return None
    return projects_root / rel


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


def _extract_agy_timestamp(record: Mapping[str, Any]) -> str | None:
    for key in ("created_at", "createdAt", "timestamp", "ts"):
        val = record.get(key)
        if isinstance(val, str) and val:
            return val
    return None


def _extract_agy_turns(data: bytes, *, base_offset: int = 0) -> list[tuple[str, str, str | None, int]]:
    turns: list[tuple[str, str, str | None, int]] = []
    for line_offset, record in _iter_jsonl_with_offsets(data, base_offset=base_offset):
        kind = str(record.get("type") or record.get("stepType") or record.get("step_type") or "")
        role = record.get("role")
        ts = _extract_agy_timestamp(record)
        if (
            kind in ("USER_INPUT", "CORTEX_STEP_TYPE_USER_INPUT", "user")
            or role == "user"
            or isinstance(record.get("userInput"), dict)
        ):
            source_obj = record.get("userInput") if isinstance(record.get("userInput"), dict) else record
            text = _extract_agy_text(source_obj)
            if text:
                turns.append(("user", text, ts, line_offset))
        elif (
            kind in ("PLANNER_RESPONSE", "CORTEX_STEP_TYPE_PLANNER_RESPONSE", "assistant")
            or role == "assistant"
            or isinstance(record.get("plannerResponse"), dict)
        ):
            source_obj = record.get("plannerResponse") if isinstance(record.get("plannerResponse"), dict) else record
            text = _extract_agy_text(source_obj)
            if text:
                turns.append(("assistant", text, ts, line_offset))
    return turns


def _exchange_source_id(
    session_id: str,
    full_user_text: str,
    full_assistant_text: str,
    byte_offsets: Sequence[int],
) -> str:
    """Tail-invariant, collision-free `source_id` derived from full session_id + absolute file byte offsets + full text."""
    payload = json.dumps(
        [session_id, list(byte_offsets), full_user_text, full_assistant_text],
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8", errors="surrogatepass")
    return f"tx-{hashlib.sha256(payload).hexdigest()[:24]}"


def _pair_turns(session_id: str, turns: list[tuple[str, str, str | None, int]]) -> list[dict[str, Any]]:
    """Group chronological (role, text, ts, file_offset) turns into bounded indexable exchange dicts."""
    if not turns:
        return []
    grouped: list[tuple[list[tuple[str, str | None, int]], list[tuple[str, str | None, int]]]] = []
    cur_user: list[tuple[str, str | None, int]] = []
    cur_asst: list[tuple[str, str | None, int]] = []

    for role, text, ts, line_offset in turns:
        if role == "user":
            if cur_asst:
                grouped.append((cur_user, cur_asst))
                cur_user, cur_asst = [], []
            cur_user.append((text, ts, line_offset))
        else:
            cur_asst.append((text, ts, line_offset))
    if cur_user or cur_asst:
        grouped.append((cur_user, cur_asst))

    exchanges: list[dict[str, Any]] = []
    # Leave headroom below MAX_TEXT_CHARS and MAX_REQUEST_BYTES for JSON metadata + pairs.
    max_side_chars = min(MAX_TEXT_CHARS // 3, 20_000)
    for u_parts, a_parts in grouped:
        full_u = "\n\n".join(t for t, _, _ in u_parts).strip()
        full_a = "\n\n".join(t for t, _, _ in a_parts).strip()
        if not full_u and not full_a:
            continue
        offsets = [off for _, _, off in u_parts] + [off for _, _, off in a_parts]
        u_text = full_u[:max_side_chars]
        a_text = full_a[:max_side_chars]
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
            "source_id": _exchange_source_id(session_id, full_u, full_a, offsets),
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

    Directory-fd symlink-pinned (``O_DIRECTORY | O_NOFOLLOW``, ``O_NONBLOCK``,
    ``S_ISREG``, bounded read). Returns ``[]`` for ``grok`` or when the
    transcript is missing, ambiguous, unsafe, or fails metadata validation.
    """
    if cli not in SUPPORTED_CLIS or cli == "grok":
        return []
    norm_cwd = _normalize_abs_cwd(cwd)
    if norm_cwd is None:
        return []
    if not _is_safe_session_id(session_id) or not _is_safe_profile(profile):
        return []

    if cli == "claude":
        base = cli_config_dir("claude", profile, home_dir=home_dir)
        projects_root = base / "projects"
        slug_dir = _resolve_claude_project_dir_rel(projects_root, norm_cwd)
        if slug_dir is None:
            return []
        loaded = _read_regular_via_dirfd_bounded(
            projects_root, (slug_dir, f"{session_id}.jsonl"), max_bytes=max_bytes,
        )
        if loaded is None:
            return []
        _head, tail, tail_offset = loaded
        if not tail:
            return []
        turns = _extract_claude_turns(
            tail, expected_cwd=norm_cwd, expected_session_id=session_id, base_offset=tail_offset,
        )
        return _pair_turns(session_id, turns)

    if cli == "codex":
        sessions_dir = cli_config_dir("codex", profile, home_dir=home_dir) / "sessions"
        rel = _find_codex_rollout_rel(sessions_dir, session_id)
        if rel is None:
            return []
        loaded = _read_regular_via_dirfd_bounded(sessions_dir, rel, max_bytes=max_bytes)
        if loaded is None:
            return []
        first_line, tail, tail_offset = loaded
        if not _validate_codex_session_meta(first_line, expected_cwd=norm_cwd, expected_session_id=session_id):
            return []
        if not tail:
            return []
        turns = _extract_codex_turns(tail, base_offset=tail_offset)
        return _pair_turns(session_id, turns)

    if cli == "agy":
        home = Path(home_dir) if home_dir is not None else Path.home()
        brain_root = home / ".gemini" / "antigravity-cli" / "brain"
        loaded = _read_regular_via_dirfd_bounded(
            brain_root, (session_id, ".system_generated", "logs", "transcript.jsonl"), max_bytes=max_bytes,
        )
        if loaded is None:
            return []
        _head, tail, tail_offset = loaded
        if not tail:
            return []
        turns = _extract_agy_turns(tail, base_offset=tail_offset)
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
    """Build bounded, valid-UTF-8 rollover handoff text; never raises on corrupt board JSON or Redis error."""
    raw_cmd = office_cmd if office_cmd is not None else os.environ.get("OFFICE_TOOLS", "h-mesh-office")
    if (
        not isinstance(raw_cmd, str)
        or not raw_cmd.strip()
        or _has_control(raw_cmd)
        or not _valid_utf8(raw_cmd)
    ):
        cmd = "h-mesh-office"
    else:
        cmd = raw_cmd.strip()[:128]
    header = f"[session rollover] Started a fresh session after archiving session {session_id[:12]} to long-term memory."
    footer = f'Prior session context is searchable via: {cmd} recall "<query>"'
    lines = [header]
    try:
        raw = r.lindex(prefix(pod, tenant, agent, "tasks.doing"), 0)
        if raw is not None:
            ticket = normalize_ticket(raw, state="doing")
            if isinstance(ticket, dict):
                short_id = str(ticket.get("id", ""))[:8]
                title = str(ticket.get("title", "")).strip()[:200]
                lines.append(f"Open doing ticket: {short_id} — {title}")
                notes = ticket.get("notes") or []
                recent_notes = notes[-_HANDOFF_NOTES_LIMIT:]
                if recent_notes:
                    lines.append("Recent ticket notes:")
                    for note in recent_notes:
                        if isinstance(note, dict):
                            note_text = str(note.get("text", "")).strip()[:400]
                            if note_text:
                                lines.append(f"- {note_text}")
        candidate = "\n".join(lines + [footer])
        candidate.encode("utf-8")
    except Exception:
        lines = [header]
    text = "\n".join(lines + [footer])
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        text = "\n".join([header, footer])
    if len(text) > MAX_HANDOFF_CHARS:
        suffix = "...\n" + footer
        if len(suffix) >= MAX_HANDOFF_CHARS:
            text = text[:MAX_HANDOFF_CHARS]
        else:
            room = MAX_HANDOFF_CHARS - len(suffix)
            text = text[:room].rstrip() + suffix
    return text


def _list_unique_window_panes(
    session_name: str, *, socket: str | None = None,
) -> dict[str, tuple[str, int] | None]:
    """Map exact `window_name` -> ``(pane_id, pane_pid)`` when unique and valid, else ``None``.

    Targets ``={session_name}:`` to disable tmux session-name prefix matching
    and window-name fallback (`cmd-find.c`), and verifies ``#{session_name} == session_name``
    on every returned row.
    """
    if not isinstance(session_name, str) or not session_name:
        return {}
    try:
        rc, output, _ = tmux_ops.run_tmux(
            "list-panes", "-s", "-t", f"={session_name}:",
            "-F", "#{session_name}\t#{window_name}\t#{pane_id}\t#{pane_pid}",
            socket=socket,
        )
    except Exception:
        return {}
    if rc != 0:
        return {}
    panes: dict[str, tuple[str, int] | None] = {}
    for line in output.splitlines():
        parts = line.split("\t")
        if len(parts) != 4:
            continue
        sess, name, pane_id, raw_pid = parts
        if sess != session_name or not name:
            continue
        if name in panes:
            # Duplicate window or multi-pane window: ambiguous target.
            panes[name] = None
            continue
        if not _PANE_ID_RE.fullmatch(pane_id):
            panes[name] = None
            continue
        try:
            pane_pid = int(raw_pid)
        except ValueError:
            panes[name] = None
            continue
        panes[name] = (pane_id, pane_pid) if pane_pid > 0 else None
    return panes


def resolve_unique_agent_pane(
    session_name: str, agent: str, *, socket: str | None = None,
) -> tuple[str, int] | None:
    """Return ``(pane_id, pane_pid)`` iff `agent` has one unambiguous pane with positive PID."""
    return _list_unique_window_panes(session_name, socket=socket).get(agent)


def _index_exchanges(
    client: MemoryClient,
    *,
    agent: str,
    session_id: str,
    cli: str,
    exchanges: list[dict[str, Any]],
    stop_event: threading.Event | None = None,
    r: Any = None,
    pod: str | None = None,
    tenant: str | None = None,
    expected_incarnation: Any = _UNSET,
) -> tuple[bool, str]:
    for exchange in exchanges:
        if stop_event is not None and stop_event.is_set():
            return False, "stopping"
        if r is not None and pod is not None and tenant is not None and expected_incarnation is not _UNSET:
            try:
                if (
                    not is_member(r, pod=pod, tenant=tenant, agent=agent)
                    or port_type(r, pod=pod, tenant=tenant, agent=agent) not in TUI_PORT_TYPES
                    or _read_incarnation(r, pod, tenant, agent) != expected_incarnation
                ):
                    return False, "incarnation_changed"
            except Exception:
                return False, "redis_error"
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
        if expected_incarnation is not _UNSET:
            job["expected_incarnation"] = expected_incarnation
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
        retryable = result.get("retryable")
        if retryable is not None and retryable is not False:
            return False, str(result.get("reason") or "retryable")
        indexed = result.get("indexed")
        reason = result.get("reason")
        if indexed is True:
            if reason is not None and reason != "":
                return False, str(reason)
            continue
        if indexed is False and reason == "duplicate":
            continue
        return False, str(reason or "index_failed")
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


def _read_incarnation(r, pod: str, tenant: str, agent: str) -> str | None:
    """Read the agent's current incarnation token without conflating Redis errors with absence."""
    return _text(r.get(incarnation_key(pod, tenant, agent)))


def _unwind_owned_markers(r, fresh_key: str, rolled_key: str, session_id: str) -> None:
    for key in (fresh_key, rolled_key):
        try:
            r.eval(_CLEAR_IF_MATCH_LUA, 1, key, session_id)
        except Exception:
            pass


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
    pane_id: str | None = None,
    pane_pid: int | None = None,
    rollover_tokens: int | None = None,
    soft_idle_seconds: float = DEFAULT_SOFT_IDLE_SECONDS,
    now: datetime | None = None,
    ingress_max: int | None = None,
    expected_incarnation: Any = _UNSET,
    stop_event: threading.Event | None = None,
    probe_timeout: float = 5.0,
    presence_fresh: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Archive the completed transcript into vector memory, respawn fresh, and admit handoff.

    Aborts cleanly without respawning if shutdown is requested, presence
    observers are stale, the session was already rolled over, the agent's pane
    is missing/ambiguous, no transcript exchanges can be extracted,
    `memory_indexer` fails/is unavailable, or any precondition or live session
    reading changes while indexing.
    """
    if stop_event is not None and stop_event.is_set():
        return {"rolled": False, "reason": "stopping"}
    if presence_fresh is not None and not presence_fresh():
        return {"rolled": False, "reason": "stale_presence"}
    valid = _validate_context_payload(reading)
    if valid is None:
        return {"rolled": False, "reason": "invalid_reading"}
    norm_cwd = _normalize_abs_cwd(cwd)
    if norm_cwd is None:
        return {"rolled": False, "reason": "invalid_cwd"}
    session_id = valid["session_id"]

    rolled_key = prefix(pod, tenant, agent, ROLLED_SESSION_RESOURCE)
    fresh_key = prefix(pod, tenant, agent, FRESH_SESSION_RESOURCE)

    if _text(r.get(rolled_key)) == session_id:
        return {"rolled": False, "reason": "already_rolled"}

    if expected_incarnation is _UNSET:
        try:
            expected_incarnation = _read_incarnation(r, pod, tenant, agent)
        except Exception:
            return {"rolled": False, "reason": "redis_error"}

    if pane_id is not None or pane_pid is not None:
        if not isinstance(pane_id, str) or not _PANE_ID_RE.fullmatch(pane_id) or type(pane_pid) is not int or pane_pid <= 0:
            return {"rolled": False, "reason": "pane_unavailable"}
        expected_pane = (pane_id, pane_pid)
    else:
        resolved = resolve_unique_agent_pane(session_name, agent, socket=socket)
        if resolved is None:
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover aborted for session {session_id[:12]}: agent pane missing or ambiguous",
            )
            return {"rolled": False, "reason": "pane_unavailable"}
        expected_pane = resolved

    exchanges = extract_session_exchanges(cli, norm_cwd, session_id, profile=profile, home_dir=home_dir)
    if not exchanges:
        log_record(
            "tmux", "warning", destination=agent,
            reason=f"rollover aborted for session {session_id[:12]}: no transcript exchanges extracted",
        )
        return {"rolled": False, "reason": "empty_transcript"}

    if stop_event is not None and stop_event.is_set():
        return {"rolled": False, "reason": "stopping"}

    client = memory_client or MemoryClient.from_run_dir(run_dir or default_run_dir(tenant))
    indexed_ok, detail = _index_exchanges(
        client,
        agent=agent,
        session_id=session_id,
        cli=cli,
        exchanges=exchanges,
        stop_event=stop_event,
        r=r,
        pod=pod,
        tenant=tenant,
        expected_incarnation=expected_incarnation,
    )
    if not indexed_ok:
        if detail == "stopping":
            return {"rolled": False, "reason": "stopping"}
        if detail == "incarnation_changed":
            return {"rolled": False, "reason": "incarnation_changed"}
        log_record(
            "tmux", "warning", destination=agent,
            reason=f"rollover aborted for session {session_id[:12]}: indexing failed ({detail})",
        )
        return {"rolled": False, "reason": "index_failed", "detail": detail}

    if stop_event is not None and stop_event.is_set():
        return {"rolled": False, "reason": "stopping"}

    queue_limit = ingress_max if (isinstance(ingress_max, int) and ingress_max > 0) else _parse_ingress_max()

    with delivery_lock(r, pod=pod, tenant=tenant, agent=agent, acquire_timeout=5.0):
        # 1. Run the up-to-5s re-probe and command/handoff build FIRST, BEFORE final mutable
        # guards and atomic marker publication, so mutations during the re-probe cannot slip through.
        if stop_event is not None and stop_event.is_set():
            return {"rolled": False, "reason": "stopping"}

        reprobed = probe_session_context(
            cli,
            norm_cwd,
            account=None if cli == "agy" else profile,
            pid=expected_pane[1],
            timeout=probe_timeout,
        )
        if reprobed is None or (
            reprobed["session_id"] != valid["session_id"]
            or reprobed["observed_at"] != valid["observed_at"]
            or reprobed.get("step_index") != valid.get("step_index")
        ):
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover aborted for session {session_id[:12]}: session changed during indexing",
            )
            return {"rolled": False, "reason": "session_changed"}

        if stop_event is not None and stop_event.is_set():
            return {"rolled": False, "reason": "stopping"}

        try:
            cmd = (
                tmux_ops.window_env(
                    agent,
                    tenant=tenant,
                    cwd=norm_cwd,
                    cli=cli,
                    profile=profile,
                    provider=provider,
                    skip_permissions=skip_permissions,
                    claude_tools=claude_tools,
                    log_file=log_file,
                )
                + tmux_ops.start_agent_command(cli, resume=False, model=model)
            )
        except Exception as exc:
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover aborted for session {session_id[:12]}: command build failed ({type(exc).__name__})",
            )
            return {"rolled": False, "reason": "command_build_failed"}

        handoff_text = _build_handoff_message(
            r, pod=pod, tenant=tenant, agent=agent, session_id=session_id, office_cmd=office_cmd,
        )

        # 2. Re-verify non-Redis guards (shutdown, fresh presence, cwd, exact pane) AFTER re-probe & build.
        if stop_event is not None and stop_event.is_set():
            return {"rolled": False, "reason": "stopping"}
        if presence_fresh is not None and not presence_fresh():
            return {"rolled": False, "reason": "stale_presence"}
        if _normalize_abs_cwd(get_agent_workdir(agent)) != norm_cwd:
            return {"rolled": False, "reason": "config_changed"}
        current_pane = resolve_unique_agent_pane(session_name, agent, socket=socket)
        if current_pane != expected_pane:
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover aborted for session {session_id[:12]}: pane changed before respawn",
            )
            return {"rolled": False, "reason": "pane_changed"}

        # Compute soft-watermark parameters for atomic verification inside Lua.
        soft_mode = "0"
        allowed_since = ""
        if rollover_tokens is not None:
            if rollover_tokens < MIN_ROLLOVER_TOKENS:
                return {"rolled": False, "reason": "no_longer_eligible"}
            if valid["context_tokens"] < rollover_tokens:
                if valid["context_tokens"] < int(rollover_tokens * 0.75):
                    return {"rolled": False, "reason": "no_longer_eligible"}
                soft_mode = "1"
                try:
                    raw_since = r.hget(prefix(pod, tenant, agent, "presence"), "since")
                except Exception:
                    return {"rolled": False, "reason": "redis_error"}
                since_text = _text(raw_since)
                since_dt = _parse_timestamp(since_text)
                if since_dt is not None and since_text:
                    current_now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
                    if (current_now - since_dt).total_seconds() >= soft_idle_seconds:
                        allowed_since = since_text

        # 3. Atomically verify every mutable Redis guard (enrollment, tmux port_type, incarnation,
        # launch/profile, not paused, empty ingress, idle presence, soft doing-ticket rule, not already
        # rolled) AND publish both markers in ONE Lua call. Unwind owned markers if EVAL applied
        # before its reply dropped.
        try:
            publish_res = _text(
                r.eval(
                    _PUBLISH_ROLLOVER_MARKERS_LUA,
                    10,
                    prefix(pod, tenant, resource="registry"),
                    incarnation_key(pod, tenant, agent),
                    prefix(pod, tenant, agent, "launch"),
                    prefix(pod, tenant, agent, "profile"),
                    prefix(pod, tenant, agent, "paused"),
                    prefix(pod, tenant, agent, "ingress"),
                    prefix(pod, tenant, agent, "presence"),
                    prefix(pod, tenant, agent, "tasks.doing"),
                    fresh_key,
                    rolled_key,
                    agent,
                    "1" if expected_incarnation is not None else "0",
                    "" if expected_incarnation is None else expected_incarnation,
                    cli,
                    "" if profile is None else profile,
                    session_id,
                    str(int(FRESH_SESSION_TTL_SECONDS)),
                    str(int(ROLLED_SESSION_TTL_SECONDS)),
                    soft_mode,
                    allowed_since,
                )
            )
        except Exception as exc:
            _unwind_owned_markers(r, fresh_key, rolled_key, session_id)
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover marker publish failed for session {session_id[:12]}: {type(exc).__name__}",
            )
            return {"rolled": False, "reason": "marker_publish_failed", "detail": type(exc).__name__}

        if publish_res != "ok":
            return {"rolled": False, "reason": publish_res or "marker_publish_rejected"}

        # 4. Final shutdown check immediately before respawn-pane; unwind owned markers if stopping.
        if stop_event is not None and stop_event.is_set():
            _unwind_owned_markers(r, fresh_key, rolled_key, session_id)
            return {"rolled": False, "reason": "stopping"}

        target_pane_id = expected_pane[0]
        try:
            rc, _out, err = tmux_ops.run_tmux(
                "respawn-pane", "-k", "-t", target_pane_id, "-c", norm_cwd, *cmd,
                socket=socket,
            )
        except Exception as exc:
            _unwind_owned_markers(r, fresh_key, rolled_key, session_id)
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover respawn-pane raised for session {session_id[:12]}: {type(exc).__name__}",
            )
            return {"rolled": False, "reason": "respawn_failed", "detail": type(exc).__name__}

        if rc != 0:
            _unwind_owned_markers(r, fresh_key, rolled_key, session_id)
            log_record(
                "tmux", "warning", destination=agent,
                reason=f"rollover respawn-pane failed for session {session_id[:12]}: {err}",
            )
            return {"rolled": False, "reason": "respawn_failed", "detail": err}

        # Admit handoff under the same delivery_lock while confirming the same incarnation.
        handoff_sent = False
        try:
            if (
                is_member(r, pod=pod, tenant=tenant, agent=agent)
                and _read_incarnation(r, pod, tenant, agent) == expected_incarnation
            ):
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
                    limit=queue_limit,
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
        stop_event: threading.Event | None = None,
        ingress_max: int | None = None,
        presence_fresh: Callable[[], bool] | None = None,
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
        self.stop_event = stop_event
        self.ingress_max = ingress_max
        self.presence_fresh = presence_fresh

    def _rollover_tokens(self) -> int | None:
        if self._explicit_rollover_tokens is not None:
            return self._explicit_rollover_tokens if self._explicit_rollover_tokens >= MIN_ROLLOVER_TOKENS else None
        return parse_rollover_tokens(os.environ.get("TMUX_ROLLOVER_TOKENS"))

    def _soft_idle_seconds(self) -> float:
        if self._explicit_soft_idle_seconds is not None:
            return self._explicit_soft_idle_seconds
        return parse_soft_idle_seconds(os.environ.get("TMUX_ROLLOVER_SOFT_IDLE_SECONDS"))

    def _window_panes(self) -> dict[str, tuple[str, int] | None]:
        return _list_unique_window_panes(self.session_name, socket=self.socket)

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

    def _tui_agents_isolated(self) -> list[str]:
        """Return enrolled TUI agent names, isolating any corrupt UTF-8 key/value per entry."""
        registry_key = prefix(self.pod, self.tenant, resource="registry")
        raw_keys = self.r.hkeys(registry_key) or []
        agents: list[str] = []
        for raw_key in raw_keys:
            try:
                name = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else str(raw_key)
                validate_segment(name)
                raw_pt = self.r.hget(registry_key, name)
                if raw_pt is None:
                    continue
                pt = raw_pt.decode("utf-8") if isinstance(raw_pt, bytes) else str(raw_pt)
                if pt in TUI_PORT_TYPES:
                    agents.append(name)
            except (UnicodeDecodeError, KeyError, ValueError, TypeError):
                continue
        return sorted(set(agents))

    def poll_agent(
        self,
        agent: str,
        *,
        pane_id: str | None = None,
        pid: int | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        if self.stop_event is not None and self.stop_event.is_set():
            return None
        if pane_id is None and pid is None:
            resolved = resolve_unique_agent_pane(self.session_name, agent, socket=self.socket)
            if resolved is None:
                return None
            pane_id, pid = resolved
        elif (
            not isinstance(pane_id, str)
            or not _PANE_ID_RE.fullmatch(pane_id)
            or type(pid) is not int
            or pid <= 0
        ):
            return None
        expected_pane = (pane_id, pid)

        cli = _text(self.r.get(prefix(self.pod, self.tenant, agent, "launch")))
        if cli not in SUPPORTED_CLIS:
            return None
        profile = _text(self.r.get(prefix(self.pod, self.tenant, agent, "profile"))) or None
        cwd = get_agent_workdir(agent)
        account = None if cli == "agy" else profile
        incarnation_before = _read_incarnation(self.r, self.pod, self.tenant, agent)

        reading = probe_session_context(
            cli, cwd, account=account, pid=pid, timeout=self.probe_timeout,
        )
        if reading is None:
            return None

        # Fence stale background polls: confirm pane identity, then atomically verify
        # enrollment + tmux port_type + incarnation and write context + clear fresh-session.
        if resolve_unique_agent_pane(self.session_name, agent, socket=self.socket) != expected_pane:
            return None

        if not write_agent_context_fenced(
            self.r,
            self.pod,
            self.tenant,
            agent,
            reading,
            expected_incarnation=incarnation_before,
        ):
            return None

        if self.stop_event is not None and self.stop_event.is_set():
            return reading

        cap = self._rollover_tokens()
        if cap is None:
            return reading

        if self.presence_fresh is not None and not self.presence_fresh():
            return reading

        soft_idle = self._soft_idle_seconds()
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
            soft_idle_seconds=soft_idle,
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
            pane_id=pane_id,
            pane_pid=pid,
            rollover_tokens=cap,
            soft_idle_seconds=soft_idle,
            now=now,
            ingress_max=self.ingress_max,
            expected_incarnation=incarnation_before,
            stop_event=self.stop_event,
            probe_timeout=self.probe_timeout,
            presence_fresh=self.presence_fresh,
        )
        return reading

    def tick(self, *, now: datetime | None = None) -> dict[str, dict[str, Any]]:
        """Poll every enrolled TUI agent with a unique pane; per-agent failures are isolated."""
        results: dict[str, dict[str, Any]] = {}
        tui_agents = self._tui_agents_isolated()
        if not tui_agents:
            return results
        panes = self._window_panes()
        for agent in tui_agents:
            if self.stop_event is not None and self.stop_event.is_set():
                break
            pane = panes.get(agent)
            if pane is None:
                continue
            pane_id, pane_pid = pane
            try:
                reading = self.poll_agent(agent, pane_id=pane_id, pid=pane_pid, now=now)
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
