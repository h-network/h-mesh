"""Pure helpers for the ``h-agent run`` headless contract.

Pinned to h-network/h-agent ``h-agent-dev/middleware`` @ afec06a
(docs/run.md, docs/sessions.md), plus the three optional context metrics of
658f5537 (``history_bytes_included``, ``rendered_prompt_bytes``,
``context_tokens``), which an older h-agent simply omits. Nothing here touches Redis, the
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
from dataclasses import dataclass, field, replace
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
    stream: bool = False,
) -> list[str]:
    """argv for one ``h-agent run``; the prompt always travels on stdin (``-``).

    ``--model`` is passed only when no local ``provider`` is configured: with
    a provider the local ``AGENT_PROVIDER_MODEL`` wins and a vendor model id
    would be wrong for it. ``--session`` is never passed -- continuity is the
    caller's own ChatMemory, supplied as structured stdin. ``stream=True`` asks
    for the JSON Lines event stream (``--stream``) instead of the single
    terminal object (``--json``); see ``StreamAccumulator``.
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
    command += ["--stream" if stream else "--json", "-"]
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
    agent_name: str | None = None
    model: str | None = None
    requested_model: str | None = None
    vendor_session_id: str | None = None
    usage: object | None = None
    usage_is_incomplete: bool | None = None
    history_turns_included: int | None = None
    history_truncated: bool | None = None
    error: dict | None = None
    stderr: str = field(default="", repr=False)
    # h-agent 658f5537 (PR #46) context metrics; None for an older h-agent that omits them. Last, so the
    # positional order of every earlier field is unchanged.
    history_bytes_included: int | None = None
    rendered_prompt_bytes: int | None = None
    context_tokens: int | None = None

    @property
    def ok(self) -> bool:
        """Safe to commit: exit 0, ``completed`` and a string response."""
        return self.returncode == 0 and self.status == "completed" and isinstance(self.response, str)


_ERROR_TEXT_MAX = 500
_ERROR_CODE_MAX = 100


def safe_error(error: object) -> dict | None:
    """A reported ``error`` reduced to typed, bounded, printable fields, or None.

    ``code`` and ``message`` are kept only when they are strings (control
    characters stripped, cut), ``exit_code`` only when an integer; a missing or
    malformed code becomes ``run_failed``. Done once, where the result is built,
    so every later sink (logs, dead-letter notice, published events) is safe.
    """
    if not isinstance(error, dict):
        return None

    def text(value: object, limit: int) -> str | None:
        if not isinstance(value, str):
            return None
        cleaned = "".join(ch for ch in value if ch.isprintable())[:limit]
        return cleaned or None

    safe = {"code": text(error.get("code"), _ERROR_CODE_MAX) or "run_failed"}
    message = text(error.get("message"), _ERROR_TEXT_MAX)
    if message:
        safe["message"] = message
    if _is_type(error.get("exit_code"), int):
        safe["exit_code"] = error["exit_code"]
    return safe


def _failure(returncode: int, stderr: str, code: str, message: str) -> HeadlessResult:
    return HeadlessResult(
        returncode=returncode, status="failed", stderr=stderr,
        error={"code": code, "message": message},
    )


_STATUSES = frozenset({"completed", "failed", "cancelled"})
# optional terminal fields and the type each must have when present
_OPTIONAL_TYPES = {
    "agent_name": str, "model": str, "requested_model": str, "vendor_session_id": str,
    "usage_is_incomplete": bool, "history_truncated": bool, "history_turns_included": int,
}


def _is_type(value: object, kind: type) -> bool:
    return isinstance(value, kind) and (kind is bool or not isinstance(value, bool))


# h-agent 658f5537 context metrics: each is advisory, so a value that is not a non-negative
# integer (a bool, a float, a string, a negative) reads as absent and never fails the run.
_METRIC_KEYS = ("history_bytes_included", "rendered_prompt_bytes", "context_tokens")


def _metric(obj: dict, key: str) -> int | None:
    value = obj.get(key)
    return value if _is_type(value, int) and value >= 0 else None


def _metrics(obj: dict) -> dict[str, int | None]:
    return {key: _metric(obj, key) for key in _METRIC_KEYS}


def _opt(obj: dict, key: str, kind: type | tuple) -> object | None:
    value = obj.get(key)
    return value if isinstance(value, kind) and (kind is bool or not isinstance(value, bool)) else None


def _completion_problem(obj: dict, expected_provider: str | None) -> str | None:
    """Why a claimed completion is not trustworthy, or None.

    Pinned runner.py always supplies run_id, provider and duration_ms on the
    terminal object, and a completed run carries a string response and no
    error. Anything else is treated as a failed run so nothing is committed
    or replied.
    """
    if not isinstance(obj.get("response"), str):
        return "completed result has no string response"
    if "error" in obj:
        return "completed result also carries an error"
    run_id = obj.get("run_id")
    if not isinstance(run_id, str) or not run_id:
        return "missing or invalid run_id"
    provider = obj.get("provider")
    if not isinstance(provider, str) or not provider:
        return "missing or invalid provider"
    if expected_provider is not None and provider != expected_provider:
        return f"provider {provider!r} does not match the requested {expected_provider!r}"
    duration = obj.get("duration_ms")
    if not _is_type(duration, int) or duration < 0:
        return "missing or invalid duration_ms"
    for key, kind in _OPTIONAL_TYPES.items():
        if key in obj and not _is_type(obj[key], kind):
            return f"invalid {key}"
    if obj.get("usage") is not None and not isinstance(obj["usage"], dict):
        return "invalid usage"
    return None


def parse_json_result(
    stdout: str, returncode: int, stderr: str = "", *, expected_provider: str | None = None
) -> HeadlessResult:
    """Parse the single JSON object ``h-agent run --json`` prints.

    Empty or malformed stdout, or a non-object, is a failed result (never an
    exception). A nonzero exit is never ``ok`` whatever the object says, and a
    malformed or self-contradictory ``completed`` object (see
    ``_completion_problem``) becomes a failed ``invalid_result`` with its
    usage and other accounting preserved. ``expected_provider``, when given,
    must equal the reported provider.
    """
    text = stdout.strip() if isinstance(stdout, str) else ""
    if not text:
        return _failure(returncode, stderr, "empty_output", "h-agent produced no output")
    try:
        obj = json.loads(text)
    except (ValueError, RecursionError):  # JSONDecodeError, oversized ints
        return _failure(returncode, stderr, "invalid_output", "h-agent output is not valid JSON")
    if not isinstance(obj, dict):
        return _failure(returncode, stderr, "invalid_output", "h-agent output is not a JSON object")
    raw_status = obj.get("status")
    # Unhashable (list/dict) statuses must not reach a set membership test.
    known_status = isinstance(raw_status, str) and raw_status in _STATUSES
    status = raw_status if known_status else "failed"
    response = _opt(obj, "response", str)
    error = safe_error(obj.get("error"))
    if raw_status == "completed":
        problem = _completion_problem(obj, expected_provider)
        if problem is not None:
            status, response = "failed", None
            error = {"code": "invalid_result", "message": problem}
    elif not known_status:
        error = error or {"code": "invalid_result", "message": "missing or unknown status"}
    return HeadlessResult(
        returncode=returncode,
        status=status,
        response=response,
        run_id=_opt(obj, "run_id", str),
        provider=_opt(obj, "provider", str),
        duration_ms=_opt(obj, "duration_ms", int),
        agent_name=_opt(obj, "agent_name", str),
        model=_opt(obj, "model", str),
        requested_model=_opt(obj, "requested_model", str),
        vendor_session_id=_opt(obj, "vendor_session_id", str),
        usage=obj.get("usage"),
        usage_is_incomplete=_opt(obj, "usage_is_incomplete", bool),
        history_turns_included=_opt(obj, "history_turns_included", int),
        history_truncated=_opt(obj, "history_truncated", bool),
        **_metrics(obj),
        error=error,
        stderr=stderr,
    )


# --- ``--stream`` (JSON Lines) -------------------------------------------------
#
# Pinned to h-agent docs/run.md: every record has run_id, provider, sequence
# (from 1) and type. The answer is read ONLY from the single terminal event;
# assistant.delta / assistant.message are drafts for a live view and are never
# trusted as the response (a cancelled or failed run discards them).

STREAM_LINE_MAX_BYTES = 8 * 1024 * 1024
STREAM_TEXT_MAX_BYTES = 8 * 1024 * 1024
STREAM_TERMINAL_TYPES = frozenset({"run.completed", "run.failed", "run.cancelled"})
STREAM_EVENT_TYPES = frozenset(
    {"run.started", "assistant.delta", "assistant.message", "tool.started", "tool.completed"}
) | STREAM_TERMINAL_TYPES
_LIVE_TEXT_MAX = 8192
_LIVE_FIELD_MAX = 200


def parse_stream_event(line: str | bytes) -> dict | None:
    """One ``--stream`` line as an event object, or None when it is not a usable record.

    Usable means a JSON object with a non-empty string ``run_id`` and
    ``provider``, an integer ``sequence`` >= 1 and a known string ``type``.
    Oversized, undecodable, non-JSON or unknown-typed lines are ignored, never
    raised: a progress record is advisory.
    """
    try:
        if isinstance(line, bytes):
            if len(line) > STREAM_LINE_MAX_BYTES:
                return None
            line = line.decode("utf-8")
        elif len(line.encode("utf-8", "replace")) > STREAM_LINE_MAX_BYTES:
            return None
        obj = json.loads(line)
    except (ValueError, RecursionError):  # JSONDecodeError, UnicodeDecodeError, oversized ints
        return None
    if not isinstance(obj, dict):
        return None
    for key in ("run_id", "provider"):
        if not isinstance(obj.get(key), str) or not obj[key]:
            return None
    if not _is_type(obj.get("sequence"), int) or obj["sequence"] < 1:
        return None
    kind = obj.get("type")
    if not isinstance(kind, str) or kind not in STREAM_EVENT_TYPES:
        return None
    return obj


def _short(value: object, limit: int = _LIVE_FIELD_MAX) -> str | None:
    return value[:limit] if isinstance(value, str) and value else None


def live_event(event: dict) -> dict:
    """The privacy-reduced form of a parsed event, safe to publish.

    Only ``run_id``, ``provider``, ``sequence``, ``type`` and a whitelist of
    per-type fields survive: draft ``text`` (cut), ``tool`` / ``call_id``,
    terminal ``status`` / ``duration_ms`` / ``usage`` / the context metrics
    (``history_bytes_included``, ``rendered_prompt_bytes``, ``context_tokens``,
    each only when a non-negative integer) and a failure's
    ``error.code`` / ``message`` / ``exit_code``. Tool arguments, raw output,
    the terminal ``response`` and anything else are dropped.
    """
    out = {
        "run_id": event["run_id"], "provider": event["provider"],
        "sequence": event["sequence"], "type": event["type"],
    }
    kind = event["type"]
    if kind in ("assistant.delta", "assistant.message"):
        text = event.get("text")
        if isinstance(text, str):
            out["text"] = text[:_LIVE_TEXT_MAX]
    elif kind in ("tool.started", "tool.completed"):
        for key in ("tool", "call_id"):
            value = _short(event.get(key))
            if value is not None:
                out[key] = value
    elif kind in STREAM_TERMINAL_TYPES:
        status = _short(event.get("status"))
        if status is not None:
            out["status"] = status
        if _is_type(event.get("duration_ms"), int) and event["duration_ms"] >= 0:
            out["duration_ms"] = event["duration_ms"]
        if isinstance(event.get("usage"), dict):
            out["usage"] = event["usage"]
        out.update({key: value for key, value in _metrics(event).items() if value is not None})
        error = event.get("error")
        if isinstance(error, dict):
            safe = {"code": _short(error.get("code")), "message": _short(error.get("message"), 500)}
            if _is_type(error.get("exit_code"), int):
                safe["exit_code"] = error["exit_code"]
            out["error"] = {k: v for k, v in safe.items() if v is not None}
    return out


class StreamAccumulator:
    """Folds a ``--stream`` run's lines into the one trustworthy ``HeadlessResult``.

    ``feed(line)`` returns the accepted event (for live display) or None for a
    line that was ignored: unusable, from another run or provider, out of
    sequence, or arriving after the terminal event. ``finalize`` builds the
    result from the terminal event alone, through ``parse_json_result`` so a
    stream and a ``--json`` run are judged by identical rules. Partial
    deltas are never promoted: a cancelled or failed terminal carries no
    response, a ``run.completed`` with a non-zero exit is a failed
    ``invalid_result``, and a stream with no terminal event is a failed
    ``incomplete_stream``. Draft text over ``STREAM_TEXT_MAX_BYTES`` fails the
    run (``output_limit``) so an unbounded stream cannot grow without limit.
    """

    def __init__(self, *, expected_provider: str | None = None):
        self.expected_provider = expected_provider
        self.run_id: str | None = None
        self.provider: str | None = None
        self.last_sequence = 0
        self.terminal: dict | None = None
        self.draft_bytes = 0
        self.over_limit = False

    def feed(self, line: str | bytes) -> dict | None:
        if self.terminal is not None:
            return None
        event = parse_stream_event(line)
        if event is None:
            return None
        if self.run_id is None:
            self.run_id, self.provider = event["run_id"], event["provider"]
        elif (event["run_id"], event["provider"]) != (self.run_id, self.provider):
            return None
        if event["sequence"] <= self.last_sequence:
            return None
        self.last_sequence = event["sequence"]
        if event["type"] in ("assistant.delta", "assistant.message"):
            text = event.get("text")
            if isinstance(text, str):
                self.draft_bytes += len(text.encode("utf-8", "replace"))
                if self.draft_bytes > STREAM_TEXT_MAX_BYTES:
                    self.over_limit = True
        if event["type"] in STREAM_TERMINAL_TYPES:
            self.terminal = event
        return event

    def keep_reported(self, result: HeadlessResult) -> HeadlessResult:
        """``result`` with whatever accounting the terminal event reported (usage, duration, ids)."""
        terminal = self.terminal or {}
        usage = terminal.get("usage")
        duration = terminal.get("duration_ms")
        return replace(
            result,
            run_id=result.run_id or self.run_id,
            provider=result.provider or self.provider,
            usage=usage if isinstance(usage, dict) else result.usage,
            usage_is_incomplete=_opt(terminal, "usage_is_incomplete", bool) if terminal else result.usage_is_incomplete,
            duration_ms=duration if _is_type(duration, int) and duration >= 0 else result.duration_ms,
            **{key: getattr(result, key) if getattr(result, key) is not None else value
               for key, value in _metrics(terminal).items()},
        )

    def finalize(self, returncode: int, stderr: str = "") -> HeadlessResult:
        terminal = self.terminal
        if self.over_limit:
            failed = _failure(returncode, stderr, "output_limit", "stream text exceeded the limit")
            return self.keep_reported(failed)
        if terminal is None:
            return _failure(returncode, stderr, "incomplete_stream", "stream ended without a terminal event")
        status = terminal["type"].split(".", 1)[1]
        declared = terminal.get("status")
        if declared != status:  # absent and null included: the pinned runner always states it
            # e.g. run.completed claiming status "cancelled": the record contradicts
            # itself, so none of it is trusted -- but what it reported is kept.
            usage = terminal.get("usage")
            duration = terminal.get("duration_ms")
            return HeadlessResult(
                returncode=returncode, status="failed",
                run_id=terminal["run_id"], provider=terminal["provider"],
                duration_ms=duration if _is_type(duration, int) and duration >= 0 else None,
                usage=usage if isinstance(usage, dict) else None,
                usage_is_incomplete=_opt(terminal, "usage_is_incomplete", bool),
                stderr=stderr, **_metrics(terminal),
                # Fixed text: the declared value is arbitrary data and is not echoed.
                error={"code": "invalid_result", "message": "terminal status is missing or does not match its event type"},
            )
        body = {k: v for k, v in terminal.items() if k not in ("type", "sequence")}
        body["status"] = status
        if status != "completed":
            body.pop("response", None)  # partial answers are never trusted
        result = parse_json_result(json.dumps(body), returncode, stderr, expected_provider=self.expected_provider)
        if status == "completed" and result.status == "completed" and returncode != 0:
            return HeadlessResult(
                returncode=returncode, status="failed", run_id=result.run_id, provider=result.provider,
                duration_ms=result.duration_ms, usage=result.usage,
                usage_is_incomplete=result.usage_is_incomplete, stderr=stderr,
                history_bytes_included=result.history_bytes_included,
                rendered_prompt_bytes=result.rendered_prompt_bytes, context_tokens=result.context_tokens,
                error={"code": "invalid_result", "message": "run.completed with a non-zero exit"},
            )
        return result
