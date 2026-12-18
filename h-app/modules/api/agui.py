"""Zero-dependency AG-UI 1.0 protocol adapter for headless h-mesh agents.

Maps an AG-UI 1.0 ``RunAgentInput`` request onto a headless agent's Redis
``ChatMemory`` context and translates live ``runs.stream`` events into frozen
AG-UI 1.0 Server-Sent Events (``data: <compact-json>\\n\\n``).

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


def _require_non_empty_id(body: dict[str, Any], field_name: str) -> str:
    raw = body.get(field_name)
    if not isinstance(raw, str) or not raw.strip():
        raise AgUiInputError(f"{field_name} must be a non-empty string")
    if len(raw) > MAX_ID_CHARS:
        raise AgUiInputError(f"{field_name} exceeds maximum length")
    return _ensure_valid_utf8(raw, field_name)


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


def _extract_user_text(content: Any) -> str:
    if isinstance(content, str):
        _ensure_valid_utf8(content, "user message content")
        if not content.strip():
            raise AgUiInputError("latest user message text must not be empty")
        return content

    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if not isinstance(item, dict):
                continue
            if item.get("type") == "text":
                text = item.get("text")
                if not isinstance(text, str):
                    raise AgUiInputError("text content part must have string text")
                _ensure_valid_utf8(text, "user message text part")
                if text:
                    parts.append(text)
        joined = "\n".join(parts)
        if not joined.strip():
            raise AgUiInputError("latest user message must contain non-empty text content")
        return joined

    raise AgUiInputError("latest user message content must be a string or content-part list")


def parse_run_agent_input(body: Any) -> ParsedAgUiInput:
    """Validate an AG-UI 1.0 ``RunAgentInput`` JSON object and extract the prompt.

    Tolerates optional AG-UI 1.0 fields (``protocolVersion``, ``parentRunId``,
    ``state``, ``tools``, ``context``, ``forwardedProps``, ``resume``) and never
    echoes raw user values or secrets in error messages.
    """
    if not isinstance(body, dict):
        raise AgUiInputError("request body must be a JSON object")

    thread_id = _require_non_empty_id(body, "threadId")
    run_id = _require_non_empty_id(body, "runId")

    messages = body.get("messages")
    if not isinstance(messages, list) or not messages:
        raise AgUiInputError("messages must be a non-empty list")

    latest_user: dict[str, Any] | None = None
    for msg in messages:
        if not isinstance(msg, dict):
            raise AgUiInputError("each entry in messages must be an object")
        if msg.get("role") == "user":
            latest_user = msg

    if latest_user is None:
        raise AgUiInputError("messages must include at least one user message")

    prompt = _extract_user_text(latest_user.get("content"))
    if len(prompt.encode("utf-8")) > MAX_PROMPT_BYTES:
        raise AgUiInputError("user message exceeds maximum allowed size")

    return ParsedAgUiInput(
        thread_id=thread_id,
        run_id=run_id,
        prompt=prompt,
        context=agui_thread_context(thread_id),
        protocol_version=AGUI_PROTOCOL_VERSION,
    )


def _clean_printable(value: Any, limit: int, default: str) -> str:
    if not isinstance(value, str):
        return default
    cleaned = "".join(ch for ch in value if ch.isprintable())[:limit].strip()
    return cleaned or default


def format_agui_sse(event: dict[str, Any]) -> str:
    """Encode one AG-UI 1.0 event as a compact SSE data frame."""
    return f"data: {json.dumps(event, separators=(',', ':'), ensure_ascii=False)}\n\n"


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
        self._open_message_had_deltas = False
        self._last_closed_message_text: str | None = None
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
            self._open_message_had_deltas = False
            out.append(
                {
                    "type": "TEXT_MESSAGE_START",
                    "messageId": msg_id,
                    "role": "assistant",
                    "name": self.agent,
                }
            )
        return self._open_message_id

    def _close_open_message(self, out: list[dict[str, Any]]) -> None:
        if self._open_message_id is not None:
            msg_id = self._open_message_id
            self._last_closed_message_text = self._open_message_text
            self._open_message_id = None
            self._open_message_text = ""
            self._open_message_had_deltas = False
            out.append({"type": "TEXT_MESSAGE_END", "messageId": msg_id})

    def _close_all_tool_calls(self, out: list[dict[str, Any]]) -> None:
        while self._open_tool_calls:
            call_id = self._open_tool_calls.pop(0)
            out.append({"type": "TOOL_CALL_END", "toolCallId": call_id})

    def _emit_whole_message(self, text: str, out: list[dict[str, Any]]) -> None:
        if not text:
            return
        msg_id = self._ensure_open_message(out)
        self._open_message_text += text
        self._has_emitted_text = True
        out.append({"type": "TEXT_MESSAGE_CONTENT", "messageId": msg_id, "delta": text})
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
            msg_id = self._ensure_open_message(out)
            self._open_message_text += delta
            self._open_message_had_deltas = True
            self._has_emitted_text = True
            out.append({"type": "TEXT_MESSAGE_CONTENT", "messageId": msg_id, "delta": delta})
            return out

        if kind == "assistant.message":
            text = event.get("text")
            if not isinstance(text, str) or not text:
                return []
            self._ensure_started(out)
            if self._open_message_id is not None and self._open_message_had_deltas:
                if text == self._open_message_text:
                    # Exact repeat of already-streamed deltas: close without duplicating.
                    self._close_open_message(out)
                    return out
                if text.startswith(self._open_message_text):
                    tail = text[len(self._open_message_text) :]
                    if tail:
                        msg_id = self._open_message_id
                        self._open_message_text = text
                        self._has_emitted_text = True
                        out.append({"type": "TEXT_MESSAGE_CONTENT", "messageId": msg_id, "delta": tail})
                    self._close_open_message(out)
                    return out
                self._close_open_message(out)
                self._emit_whole_message(text, out)
                return out

            if self._open_message_id is None and self._last_closed_message_text == text:
                return out

            if self._open_message_id is not None:
                self._close_open_message(out)
            self._emit_whole_message(text, out)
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
            parent_id = self._last_message_id or f"msg-{self.run_id}-0"
            self._open_tool_calls.append(call_id)
            out.append(
                {
                    "type": "TOOL_CALL_START",
                    "toolCallId": call_id,
                    "toolCallName": tool_name,
                    "parentMessageId": parent_id,
                }
            )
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
            return out

        if kind == "run.completed":
            self._ensure_started(out)
            self._close_all_tool_calls(out)
            self._close_open_message(out)
            if not self._has_emitted_text:
                response = event.get("response")
                if isinstance(response, str) and response:
                    self._emit_whole_message(response, out)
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
