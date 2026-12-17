"""Pure helpers for the ``h-agent run`` headless contract.

Pinned to h-network/h-agent ``h-agent-dev/middleware`` @ afec06a
(docs/run.md, docs/sessions.md). Nothing here touches Redis, the
environment or a subprocess, so any port that shells out to
``h-agent run`` (``modules/headless/port.py`` today, OpenShell later) can
share one implementation of the argv, the structured stdin and the JSON
result parsing.

The caller owns history: ``h-agent run --input-format json`` takes an
oldest-first array of *complete* ``{role: user}`` + ``{role: assistant}``
pairs, rejects unknown fields (so ChatMemory's own ``ts`` must never leak
through) and rejects anything unpaired before the vendor CLI starts.
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone

DEFAULT_H_AGENT_BIN = "h-agent"
HEADLESS_CLIS = frozenset({"claude", "codex", "agy", "grok"})


def build_headless_command(
    cli: str,
    *,
    input_json: bool = False,
    model: str | None = None,
    effort: str | None = None,
    provider: object | None = None,
    h_agent_bin: str | None = None,
) -> list[str]:
    """argv for one ``h-agent run``; the prompt always travels on stdin (``-``).

    ``--model`` is passed only when no local ``provider`` is configured: with
    a provider the local ``AGENT_PROVIDER_MODEL`` wins and a vendor model id
    would be wrong for it. ``--session`` is never passed -- continuity is the
    caller's own ChatMemory, supplied as structured stdin.
    """
    if cli not in HEADLESS_CLIS:
        raise ValueError(f"unsupported headless cli: {cli!r}")
    command = [h_agent_bin or DEFAULT_H_AGENT_BIN, "run", cli]
    if input_json:
        command += ["--input-format", "json"]
    if model and provider is None:
        command += ["--model", model]
    if effort:
        command += ["--effort", effort]
    command += ["--json", "-"]
    return command


def _completed_at(ts: object) -> str | None:
    if isinstance(ts, bool) or not isinstance(ts, (int, float)) or not math.isfinite(ts):
        return None
    try:
        return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OverflowError, OSError, ValueError):
        return None


def format_history_pairs(turns: list[dict]) -> list[dict]:
    """ChatMemory turns (oldest first) -> strict complete user/assistant pairs.

    Only an adjacent ``user`` then ``assistant`` turn, both with string
    content, becomes a pair; anything else (an orphan left by a mid-pair
    expiry or trim, a malformed turn) is dropped so ``h-agent`` never fails
    its pre-flight over history. The assistant message carries
    ``completed_at`` (UTC, ``YYYY-MM-DDTHH:MM:SSZ``) when the stored ``ts``
    is a valid number; no other stored field is forwarded.
    """
    pairs: list[dict] = []
    pending: dict | None = None
    for turn in turns:
        if not isinstance(turn, dict) or not isinstance(turn.get("content"), str):
            pending = None
            continue
        role = turn.get("role")
        if role == "user":
            pending = turn
        elif role == "assistant" and pending is not None:
            assistant = {"role": "assistant", "content": turn["content"]}
            completed_at = _completed_at(turn.get("ts"))
            if completed_at is not None:
                assistant["completed_at"] = completed_at
            pairs.append({"role": "user", "content": pending["content"]})
            pairs.append(assistant)
            pending = None
        else:
            pending = None
    return pairs


def build_json_stdin(
    prompt: str,
    turns: list[dict],
    *,
    history_turns: int | None = None,
    history_budget_bytes: int | None = None,
) -> str:
    """Compact JSON for ``--input-format json``: prompt, paired history, limits."""
    request: dict = {"prompt": prompt, "history": format_history_pairs(turns)}
    if history_turns is not None:
        request["history_turns"] = history_turns
    if history_budget_bytes is not None:
        request["history_budget_bytes"] = history_budget_bytes
    return json.dumps(request, separators=(",", ":"), ensure_ascii=False)


@dataclass(frozen=True)
class HeadlessResult:
    """Parsed ``h-agent run --json`` outcome. Optional fields stay None when absent."""

    returncode: int
    status: str
    response: str | None = None
    run_id: str | None = None
    provider: str | None = None
    duration_ms: int | None = None
    model: str | None = None
    requested_model: str | None = None
    vendor_session_id: str | None = None
    usage: object | None = None
    usage_is_incomplete: bool | None = None
    history_turns_included: int | None = None
    history_truncated: bool | None = None
    error: dict | None = None
    stderr: str = field(default="", repr=False)

    @property
    def ok(self) -> bool:
        """Safe to commit: exit 0, ``completed`` and a string response."""
        return self.returncode == 0 and self.status == "completed" and isinstance(self.response, str)


def _failure(returncode: int, stderr: str, code: str, message: str) -> HeadlessResult:
    return HeadlessResult(
        returncode=returncode, status="failed", stderr=stderr,
        error={"code": code, "message": message},
    )


def _opt(obj: dict, key: str, kind: type | tuple) -> object | None:
    value = obj.get(key)
    if isinstance(value, bool) and kind is not bool:
        return None
    return value if isinstance(value, kind) else None


def parse_json_result(stdout: str, returncode: int, stderr: str = "") -> HeadlessResult:
    """Parse the single JSON object ``h-agent run --json`` prints.

    Empty or malformed stdout, or a non-object, is a failed result (never an
    exception). A nonzero exit is never ``ok`` whatever the object says.
    """
    text = stdout.strip() if isinstance(stdout, str) else ""
    if not text:
        return _failure(returncode, stderr, "empty_output", "h-agent produced no output")
    try:
        obj = json.loads(text)
    except (json.JSONDecodeError, RecursionError):
        return _failure(returncode, stderr, "invalid_output", "h-agent output is not valid JSON")
    if not isinstance(obj, dict):
        return _failure(returncode, stderr, "invalid_output", "h-agent output is not a JSON object")
    error = obj.get("error")
    return HeadlessResult(
        returncode=returncode,
        status=_opt(obj, "status", str) or "failed",
        response=_opt(obj, "response", str),
        run_id=_opt(obj, "run_id", str),
        provider=_opt(obj, "provider", str),
        duration_ms=_opt(obj, "duration_ms", int),
        model=_opt(obj, "model", str),
        requested_model=_opt(obj, "requested_model", str),
        vendor_session_id=_opt(obj, "vendor_session_id", str),
        usage=obj.get("usage"),
        usage_is_incomplete=_opt(obj, "usage_is_incomplete", bool),
        history_turns_included=_opt(obj, "history_turns_included", int),
        history_truncated=_opt(obj, "history_truncated", bool),
        error=error if isinstance(error, dict) else None,
        stderr=stderr,
    )
