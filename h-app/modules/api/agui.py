"""Zero-dependency AG-UI 1.0 protocol adapter for headless h-mesh agents.

Maps an AG-UI 1.0 ``RunAgentInput`` request onto a headless agent's Redis
``ChatMemory`` context and translates live ``runs.stream`` events (reconciled
against the request-correlated authoritative final reply in ``api:inbox``)
into frozen AG-UI 1.0 Server-Sent Events (``data: <compact-json>\\n\\n``).

Zero third-party dependencies beyond Python's standard library and h-mesh's own
``lib.h_agent_contract.safe_error``.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Any

from lib.h_agent_contract import safe_error

AGUI_PROTOCOL_VERSION = "1.0"
MAX_ID_CHARS = 512
MAX_PROMPT_BYTES = 1_048_576
MAX_JSON_DEPTH = 64
VALID_MESSAGE_ROLES = frozenset(
    {"user", "assistant", "system", "developer", "tool", "activity", "reasoning"}
)
_MAX_TOOL_NAME_CHARS = 200
_MAX_CALL_ID_CHARS = 200
_MAX_ERR_MSG_CHARS = 500
_MAX_ERR_CODE_CHARS = 100


class AgUiInputError(ValueError):
    """Raised when an AG-UI 1.0 RunAgentInput payload is invalid (HTTP 400)."""


@dataclass(frozen=True)
class ParsedAgUiInput:
    thread_id: str
    run_id: str
    prompt: str
    context: str
    protocol_version: str = AGUI_PROTOCOL_VERSION


def _ensure_valid_utf8(value: str, field_name: str) -> str:
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise AgUiInputError(f"{field_name} contains invalid UTF-8 surrogates") from None
    return value


def _reject_surrogates(value: Any, depth: int = 0) -> None:
    """Reject lone UTF-8 surrogates anywhere in a decoded JSON structure."""
    if depth > MAX_JSON_DEPTH:
        raise AgUiInputError("request nesting exceeds maximum allowed depth")
    if isinstance(value, str):
        _ensure_valid_utf8(value, "request")
        return
    if isinstance(value, dict):
        for k, v in value.items():
            if isinstance(k, str):
                _ensure_valid_utf8(k, "request")
            _reject_surrogates(v, depth + 1)
        return
    if isinstance(value, list):
        for item in value:
            _reject_surrogates(item, depth + 1)


def _require_non_empty_id(body: dict[str, Any], field_name: str, label: str | None = None) -> str:
    name = label or field_name
    raw = body.get(field_name)
    if not isinstance(raw, str) or not raw.strip():
        raise AgUiInputError(f"{name} must be a non-empty string")
    if len(raw) > MAX_ID_CHARS:
        raise AgUiInputError(f"{name} exceeds maximum length")
    return _ensure_valid_utf8(raw, name)


def agui_thread_context(thread_id: str) -> str:
    """Deterministically map an arbitrary AG-UI ``threadId`` to a valid ChatMemory context.

    Returns ``agui-<24 hex chars>`` (29 chars, strictly ``[a-z0-9-]``), isolated
    from raw user context names and always accepted by ``core.keys.validate_segment``
    both directly and with ChatMemory's ``c`` prefix.
    """
    if not isinstance(thread_id, str) or not thread_id.strip():
        raise ValueError("thread_id must be a non-empty string")
    try:
        encoded = thread_id.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("thread_id contains invalid UTF-8 surrogates") from None
    digest = hashlib.sha256(encoded).hexdigest()[:24]
    return f"agui-{digest}"


def _extract_user_text(content: Any, *, require_non_empty: bool = True) -> str:
    if isinstance(content, str):
        _ensure_valid_utf8(content, "user message content")
        if require_non_empty and not content.strip():
            raise AgUiInputError("latest user message text must not be empty")
        return content

    if isinstance(content, list):
        if not content:
            raise AgUiInputError("user message content part list must not be empty")
        parts: list[str] = []
        for item in content:
            if not isinstance(item, dict):
                raise AgUiInputError("each user message content part must be an object")
            part_type = item.get("type")
            if not isinstance(part_type, str) or not part_type.strip():
                raise AgUiInputError("each user message content part must have a non-empty string type")
            if part_type == "text":
                text = item.get("text")
                if not isinstance(text, str):
                    raise AgUiInputError("text content part must have string text")
                _ensure_valid_utf8(text, "user message text part")
                if text:
                    parts.append(text)
        joined = "\n".join(parts)
        if require_non_empty and not joined.strip():
            raise AgUiInputError("latest user message must contain non-empty text content")
        return joined

    raise AgUiInputError("user message content must be a string or content-part list")


def parse_run_agent_input(body: Any) -> ParsedAgUiInput:
    """Validate an AG-UI 1.0 ``RunAgentInput`` JSON object and extract the prompt.

    Follows the frozen AG-UI 1.0 schema: requires ``threadId``, ``runId``, and
    non-empty ``messages`` where each entry carries a non-empty string ``id``
    and a valid AG-UI 1.0 ``role``. Tolerates optional AG-UI 1.0 fields
    (``protocolVersion``, ``parentRunId``, ``state``, ``tools``, ``context``,
    ``forwardedProps``, ``resume``), rejects lone UTF-8 surrogates across all
    request fields, and never echoes raw user values or secrets in errors.
    """
    if not isinstance(body, dict):
        raise AgUiInputError("request body must be a JSON object")

    _reject_surrogates(body)

    thread_id = _require_non_empty_id(body, "threadId")
    run_id = _require_non_empty_id(body, "runId")

    if "protocolVersion" in body and body["protocolVersion"] is not None:
        pv = body["protocolVersion"]
        if not isinstance(pv, str) or not pv.strip() or len(pv) > 64:
            raise AgUiInputError("protocolVersion must be a non-empty string")
    if "parentRunId" in body and body["parentRunId"] is not None:
        _require_non_empty_id(body, "parentRunId")

    messages = body.get("messages")
    if not isinstance(messages, list) or not messages:
        raise AgUiInputError("messages must be a non-empty list")

    for msg in messages:
        if not isinstance(msg, dict):
            raise AgUiInputError("each entry in messages must be an object")
        _require_non_empty_id(msg, "id", label="message id")
        role = msg.get("role")
        if not isinstance(role, str) or role not in VALID_MESSAGE_ROLES:
            raise AgUiInputError("each message must have a valid AG-UI 1.0 role")
        if role == "user":
            _extract_user_text(msg.get("content"), require_non_empty=False)

    last_msg = messages[-1]
    if last_msg.get("role") != "user":
        raise AgUiInputError(
            "the last message in messages must have role 'user'; tool and non-user continuations are not supported"
        )

    prompt = _extract_user_text(last_msg.get("content"), require_non_empty=True)
    if len(prompt.encode("utf-8")) > MAX_PROMPT_BYTES:
        raise AgUiInputError("user message exceeds maximum allowed size")

    return ParsedAgUiInput(
        thread_id=thread_id,
        run_id=run_id,
        prompt=prompt,
        context=agui_thread_context(thread_id),
        protocol_version=AGUI_PROTOCOL_VERSION,
    )


def _sanitize_utf8(text: str) -> str:
    """Ensure ``text`` is valid UTF-8 by replacing any lone surrogates with U+FFFD."""
    try:
        text.encode("utf-8")
        return text
    except UnicodeEncodeError:
        return "".join("\ufffd" if 0xD800 <= ord(ch) <= 0xDFFF else ch for ch in text)


def _clean_printable(value: Any, limit: int, default: str) -> str:
    if not isinstance(value, str):
        return default
    safe = _sanitize_utf8(value)
    cleaned = "".join(ch for ch in safe if ch.isprintable())[:limit].strip()
    return cleaned or default


def format_agui_sse(event: dict[str, Any]) -> str:
    """Encode one AG-UI 1.0 event as a UTF-8-safe compact SSE data frame."""
    raw = json.dumps(event, separators=(",", ":"), ensure_ascii=False)
    return f"data: {_sanitize_utf8(raw)}\n\n"


class AgUiEventTranslator:
    """Stateful translator from h-mesh headless ``runs.stream`` events to AG-UI 1.0 events."""

    def __init__(self, thread_id: str, run_id: str, agent: str) -> None:
        self.thread_id = thread_id
        self.run_id = run_id
        self.agent = agent

        self._started = False
        self._finished = False
        self._msg_seq = 0
        self._call_seq = 0

        self._open_message_id: str | None = None
        self._last_message_id: str | None = None
        self._open_message_text = ""
        self._last_closed_message_text: str | None = None
        self._emitted_messages: list[str] = []
        self._has_emitted_text = False

        # Ordered list of currently open toolCallIds so they close deterministically.
        self._open_tool_calls: list[str] = []

    @property
    def finished(self) -> bool:
        return self._finished

    @property
    def has_emitted_text(self) -> bool:
        return self._has_emitted_text

    def _next_message_id(self) -> str:
        self._msg_seq += 1
        return f"msg-{self.run_id}-{self._msg_seq}"

    def _next_call_id(self) -> str:
        self._call_seq += 1
        return f"call-{self.run_id}-{self._call_seq}"

    def _ensure_started(self, out: list[dict[str, Any]]) -> None:
        if not self._started:
            self._started = True
            out.append(
                {
                    "type": "RUN_STARTED",
                    "threadId": self.thread_id,
                    "runId": self.run_id,
                    "protocolVersion": AGUI_PROTOCOL_VERSION,
                }
            )

    def start_events(self) -> list[dict[str, Any]]:
        """Emit ``RUN_STARTED`` once if it has not been emitted yet."""
        if self._finished:
            return []
        out: list[dict[str, Any]] = []
        self._ensure_started(out)
        return out

    def _ensure_open_message(self, out: list[dict[str, Any]]) -> str:
        if self._open_message_id is None:
            msg_id = self._next_message_id()
            self._open_message_id = msg_id
            self._last_message_id = msg_id
            self._open_message_text = ""
            out.append(
                {
                    "type": "TEXT_MESSAGE_START",
                    "messageId": msg_id,
                    "role": "assistant",
                    "name": self.agent,
                }
            )
        return self._open_message_id

    def _append_open_text(self, delta: str, out: list[dict[str, Any]]) -> None:
        if not delta:
            return
        msg_id = self._ensure_open_message(out)
        self._open_message_text += delta
        self._has_emitted_text = True
        out.append({"type": "TEXT_MESSAGE_CONTENT", "messageId": msg_id, "delta": delta})

    def _close_open_message(self, out: list[dict[str, Any]]) -> None:
        if self._open_message_id is not None:
            msg_id = self._open_message_id
            closed_text = self._open_message_text
            self._last_closed_message_text = closed_text
            if closed_text:
                self._emitted_messages.append(closed_text)
            self._open_message_id = None
            self._open_message_text = ""
            out.append({"type": "TEXT_MESSAGE_END", "messageId": msg_id})

    def _close_all_tool_calls(self, out: list[dict[str, Any]], *, content: str = "interrupted") -> None:
        while self._open_tool_calls:
            call_id = self._open_tool_calls.pop(0)
            out.append({"type": "TOOL_CALL_END", "toolCallId": call_id})
            out.append(
                {
                    "type": "TOOL_CALL_RESULT",
                    "messageId": self._next_message_id(),
                    "toolCallId": call_id,
                    "content": content,
                    "role": "tool",
                }
            )

    def _emit_whole_message(self, text: str, out: list[dict[str, Any]]) -> None:
        if not text:
            return
        self._append_open_text(text, out)
        self._close_open_message(out)

    def error_events(self, message: str, code: str = "run_failed") -> list[dict[str, Any]]:
        """Close any open messages/tool calls and emit a terminal ``RUN_ERROR``."""
        if self._finished:
            return []
        out: list[dict[str, Any]] = []
        self._ensure_started(out)
        self._close_all_tool_calls(out)
        self._close_open_message(out)
        self._finished = True
        out.append(
            {
                "type": "RUN_ERROR",
                "message": _clean_printable(message, _MAX_ERR_MSG_CHARS, "run failed"),
                "code": _clean_printable(code, _MAX_ERR_CODE_CHARS, "run_failed"),
            }
        )
        return out

    def complete_run(
        self,
        *,
        final_reply: str | None = None,
        response_fallback: Any = None,
    ) -> list[dict[str, Any]]:
        """Finalize a completed run, reconciling any authoritative final reply before ``RUN_FINISHED``.

        Handles:
        - Terminal-only runs (no prior deltas/messages) by emitting ``final_reply``.
        - ``live_event``-truncated drafts (>8192 chars) by appending only the missing
          suffix on the same ``messageId`` before closing.
        - Exact repeats of streamed deltas/messages with zero duplication.
        """
        if self._finished:
            return []
        out: list[dict[str, Any]] = []
        self._ensure_started(out)
        self._close_all_tool_calls(out)

        authoritative: str | None = None
        if isinstance(final_reply, str) and final_reply:
            authoritative = final_reply
        elif isinstance(response_fallback, str) and response_fallback:
            authoritative = response_fallback

        if authoritative is not None:
            if self._open_message_id is not None:
                if authoritative == self._open_message_text or self._open_message_text.startswith(authoritative):
                    self._close_open_message(out)
                elif authoritative.startswith(self._open_message_text):
                    tail = authoritative[len(self._open_message_text) :]
                    self._append_open_text(tail, out)
                    self._close_open_message(out)
                else:
                    self._close_open_message(out)
                    if authoritative not in self._emitted_messages:
                        self._emit_whole_message(authoritative, out)
            else:
                if not self._has_emitted_text:
                    self._emit_whole_message(authoritative, out)
                elif (
                    self._last_closed_message_text is not None
                    and authoritative.startswith(self._last_closed_message_text)
                    and len(authoritative) > len(self._last_closed_message_text)
                ):
                    tail = authoritative[len(self._last_closed_message_text) :]
                    self._emit_whole_message(tail, out)
                elif authoritative != self._last_closed_message_text and authoritative not in self._emitted_messages:
                    self._emit_whole_message(authoritative, out)
        else:
            self._close_open_message(out)

        self._finished = True
        out.append(
            {
                "type": "RUN_FINISHED",
                "threadId": self.thread_id,
                "runId": self.run_id,
                "outcome": {"type": "success"},
            }
        )
        return out

    def translate(self, event: Any) -> list[dict[str, Any]]:
        """Translate one ``runs.stream`` record into zero or more AG-UI 1.0 events."""
        if self._finished or not isinstance(event, dict):
            return []

        kind = event.get("type")
        if not isinstance(kind, str):
            return []

        out: list[dict[str, Any]] = []

        if kind == "run.started":
            self._ensure_started(out)
            return out

        if kind == "assistant.delta":
            delta = event.get("text")
            if not isinstance(delta, str) or not delta:
                return []
            self._ensure_started(out)
            self._append_open_text(delta, out)
            return out

        if kind == "assistant.message":
            text = event.get("text")
            if not isinstance(text, str) or not text:
                return []
            self._ensure_started(out)
            if self._open_message_id is not None:
                if text == self._open_message_text or self._open_message_text.startswith(text):
                    # Exact repeat or live_event-truncated prefix of streamed deltas: no duplicate.
                    return out
                if text.startswith(self._open_message_text):
                    tail = text[len(self._open_message_text) :]
                    self._append_open_text(tail, out)
                    return out
                self._close_open_message(out)
                self._append_open_text(text, out)
                return out

            if self._last_closed_message_text is not None and (
                text == self._last_closed_message_text or self._last_closed_message_text.startswith(text)
            ):
                return out

            self._append_open_text(text, out)
            return out

        if kind == "tool.started":
            self._ensure_started(out)
            self._close_open_message(out)
            self._last_closed_message_text = None
            raw_call_id = event.get("call_id")
            call_id = (
                _clean_printable(raw_call_id, _MAX_CALL_ID_CHARS, "")
                if isinstance(raw_call_id, str)
                else ""
            )
            if not call_id:
                call_id = self._next_call_id()
            if call_id in self._open_tool_calls:
                return out
            tool_name = _clean_printable(event.get("tool"), _MAX_TOOL_NAME_CHARS, "tool")
            self._open_tool_calls.append(call_id)
            ev: dict[str, Any] = {
                "type": "TOOL_CALL_START",
                "toolCallId": call_id,
                "toolCallName": tool_name,
            }
            if self._last_message_id is not None:
                ev["parentMessageId"] = self._last_message_id
            out.append(ev)
            return out

        if kind == "tool.completed":
            raw_call_id = event.get("call_id")
            call_id = (
                _clean_printable(raw_call_id, _MAX_CALL_ID_CHARS, "")
                if isinstance(raw_call_id, str)
                else ""
            )
            if call_id:
                if call_id not in self._open_tool_calls:
                    return []
                self._open_tool_calls.remove(call_id)
            elif self._open_tool_calls:
                call_id = self._open_tool_calls.pop()
            else:
                return []
            self._ensure_started(out)
            out.append({"type": "TOOL_CALL_END", "toolCallId": call_id})
            out.append(
                {
                    "type": "TOOL_CALL_RESULT",
                    "messageId": self._next_message_id(),
                    "toolCallId": call_id,
                    "content": "completed",
                    "role": "tool",
                }
            )
            return out

        if kind == "run.completed":
            return self.complete_run(response_fallback=event.get("response"))

        if kind == "run.cancelled":
            self._ensure_started(out)
            self._close_all_tool_calls(out)
            self._close_open_message(out)
            self._finished = True
            out.append(
                {
                    "type": "RUN_FINISHED",
                    "threadId": self.thread_id,
                    "runId": self.run_id,
                    "outcome": {"type": "cancelled"},
                }
            )
            return out

        if kind == "run.failed":
            err = safe_error(event.get("error")) or {"code": "run_failed"}
            code = err.get("code", "run_failed")
            msg = err.get("message") or f"run failed ({code})"
            return self.error_events(msg, code)

        # Unknown event types are safely ignored.
        return []
