"""Live AG-UI 1.0 -> Telegram message stream renderer.

Consumes AG-UI 1.0 events from ``POST /agents/{agent}/ag-ui``, throttles
``editMessageText`` updates with active tool status and live text previews,
reconciles to the final authoritative assistant reply on ``RUN_FINISHED``,
splits long outputs across <=4,096-character Telegram messages, and removes
the inline Stop button when finished, errored, or cancelled.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable

from clients.telegram_headless.tg_api import (
    TELEGRAM_MAX_MESSAGE_LEN,
    TelegramApiClient,
    TelegramApiError,
)

# Matches lib.h_agent_contract._LIVE_TEXT_MAX so tail continuation messages
# emitted by modules/api/agui.py after an 8192-char live draft reassemble cleanly.
_LIVE_TEXT_MAX = 8192
_EMPTY_KEYBOARD: dict[str, Any] = {"inline_keyboard": []}


def stop_keyboard(cancel_token: str) -> dict[str, Any]:
    """Build the inline keyboard carrying the per-run Stop button."""
    return {
        "inline_keyboard": [
            [{"text": "Stop", "callback_data": f"cancel:{cancel_token}"}],
        ]
    }


def split_telegram_message(text: str, max_len: int = TELEGRAM_MAX_MESSAGE_LEN) -> list[str]:
    """Split ``text`` into non-empty chunks of at most ``max_len`` characters.

    Prefers splitting on paragraph boundaries (``\\n\\n``), then line breaks
    (``\\n``), then spaces, falling back to a hard split at ``max_len``.
    """
    limit = max(1, int(max_len))
    if not text:
        return ["(no response)"]
    if len(text) <= limit:
        return [text]

    chunks: list[str] = []
    remaining = text
    min_soft = max(1, limit // 2)
    while len(remaining) > limit:
        window = remaining[:limit]
        cut = -1
        for sep in ("\n\n", "\n", " "):
            idx = window.rfind(sep)
            if idx >= min_soft:
                cut = idx
                break
        if cut <= 0:
            chunks.append(remaining[:limit])
            remaining = remaining[limit:]
        else:
            chunk = remaining[:cut].rstrip()
            if not chunk:
                chunks.append(remaining[:limit])
                remaining = remaining[limit:]
            else:
                chunks.append(chunk)
                remaining = remaining[cut:].lstrip("\n ")
                if not remaining:
                    break
    if remaining:
        chunks.append(remaining)
    return chunks or ["(no response)"]


def _clean_diagnostic(text: Any, limit: int = 400) -> str:
    if not isinstance(text, str):
        return "run failed"
    cleaned = "".join(ch for ch in text if ch.isprintable() or ch in "\n\t").strip()
    if len(cleaned) > limit:
        cleaned = cleaned[: limit - 1] + "…"
    return cleaned or "run failed"


class AgUiStreamRenderer:
    """Renders one AG-UI 1.0 turn into a live-updating Telegram message."""

    def __init__(
        self,
        tg_api: TelegramApiClient,
        *,
        chat_id: int,
        agent: str,
        cancel_token: str,
        edit_interval_s: float = 0.8,
        reply_to_message_id: int | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._tg = tg_api
        self._chat_id = int(chat_id)
        self._agent = agent
        self._cancel_token = cancel_token
        self._edit_interval_s = max(0.0, float(edit_interval_s))
        self._reply_to_message_id = reply_to_message_id
        self._monotonic = monotonic

        self._lock = threading.Lock()
        self.message_id: int | None = None
        self.finished: bool = False
        self._last_rendered: str = ""
        self._last_edit_ts: float = 0.0

        # Active tool call tracking (insertion-ordered)
        self._active_tools: dict[str, str] = {}
        self._completed_tools: list[str] = []

        # Assistant message buffers in emission order: (msg_id, text, preceded_by_tool)
        self._messages: list[list[Any]] = []
        self._msg_index: dict[str, int] = {}
        self._saw_tool_since_last_msg: bool = False

    def start(self) -> int | None:
        """Send the initial status message with the inline Stop button."""
        initial = f"⏳ {self._agent} is thinking…"
        try:
            self._tg.send_chat_action(self._chat_id, "typing")
        except TelegramApiError:
            pass
        sent = self._tg.send_message(
            self._chat_id,
            initial,
            reply_markup=stop_keyboard(self._cancel_token),
            reply_to_message_id=self._reply_to_message_id,
        )
        msg_id = sent.get("message_id")
        with self._lock:
            self.message_id = msg_id if isinstance(msg_id, int) else None
            self._last_rendered = initial
            self._last_edit_ts = self._monotonic()
        return self.message_id

    def _current_preview_text(self) -> str:
        """Build the latest accumulated assistant text for live preview."""
        if not self._messages:
            return ""
        # Check if the latest message is an 8192-char continuation tail
        if (
            len(self._messages) >= 2
            and not self._messages[-1][2]
            and len(self._messages[-2][1]) == _LIVE_TEXT_MAX
        ):
            return self._messages[-2][1] + self._messages[-1][1]
        for entry in reversed(self._messages):
            if entry[1]:
                return entry[1]
        return ""

    def _format_live_preview(self) -> str:
        header_parts: list[str] = []
        if self._active_tools:
            names = ", ".join(self._active_tools.values())
            header_parts.append(f"🔧 {self._agent}: running {names}…")
        elif self._completed_tools and not self._current_preview_text():
            recent = ", ".join(self._completed_tools[-3:])
            header_parts.append(f"⏳ {self._agent}: finished {recent}…")

        body = self._current_preview_text()
        if not body:
            return header_parts[0] if header_parts else f"⏳ {self._agent} is thinking…"

        if header_parts:
            prefix = header_parts[0] + "\n\n"
            budget = TELEGRAM_MAX_MESSAGE_LEN - len(prefix)
            if len(body) <= budget:
                return prefix + body
            tail_budget = max(1, budget - 1)
            return prefix + "…" + body[-tail_budget:]

        if len(body) <= TELEGRAM_MAX_MESSAGE_LEN:
            return body
        return "…" + body[-(TELEGRAM_MAX_MESSAGE_LEN - 1) :]

    def _maybe_flush_live_edit(self) -> None:
        with self._lock:
            if self.finished or self.message_id is None:
                return
            now = self._monotonic()
            if (now - self._last_edit_ts) < self._edit_interval_s:
                return
            preview = self._format_live_preview()
            if preview == self._last_rendered:
                return
            msg_id = self.message_id
            self._last_rendered = preview
            self._last_edit_ts = now

        try:
            self._tg.edit_message_text(
                self._chat_id,
                msg_id,
                preview,
                reply_markup=stop_keyboard(self._cancel_token),
            )
        except TelegramApiError:
            pass

    def _reconcile_final_text(self) -> str:
        if not self._messages:
            return ""
        if (
            len(self._messages) >= 2
            and not self._messages[-1][2]
            and len(self._messages[-2][1]) == _LIVE_TEXT_MAX
        ):
            return (self._messages[-2][1] + self._messages[-1][1]).strip()
        for entry in reversed(self._messages):
            if entry[1] and entry[1].strip():
                return entry[1]
        return ""

    def _deliver_final_chunks(self, text: str) -> None:
        chunks = split_telegram_message(text, TELEGRAM_MAX_MESSAGE_LEN)
        with self._lock:
            msg_id = self.message_id
            self.finished = True
            self._last_rendered = chunks[0]

        if msg_id is not None:
            try:
                self._tg.edit_message_text(
                    self._chat_id,
                    msg_id,
                    chunks[0],
                    reply_markup=_EMPTY_KEYBOARD,
                )
            except TelegramApiError:
                self._tg.send_message(self._chat_id, chunks[0])
        else:
            self._tg.send_message(self._chat_id, chunks[0])

        for extra in chunks[1:]:
            self._tg.send_message(self._chat_id, extra)

    def handle_event(self, event: dict[str, Any]) -> bool:
        """Process one AG-UI 1.0 event. Returns True when the run reached a terminal event."""
        if not isinstance(event, dict):
            return False
        with self._lock:
            if self.finished:
                return True

        ev_type = event.get("type")
        if not isinstance(ev_type, str):
            return False

        if ev_type == "RUN_STARTED":
            self._maybe_flush_live_edit()
            return False

        if ev_type == "TOOL_CALL_START":
            call_id = str(event.get("toolCallId") or f"tool-{len(self._active_tools) + 1}")
            tool_name = _clean_diagnostic(event.get("toolCallName") or "tool", limit=80)
            with self._lock:
                self._active_tools[call_id] = tool_name
                self._saw_tool_since_last_msg = True
            self._maybe_flush_live_edit()
            return False

        if ev_type in ("TOOL_CALL_END", "TOOL_CALL_RESULT"):
            call_id = str(event.get("toolCallId") or "")
            with self._lock:
                finished_name = self._active_tools.pop(call_id, None)
                if finished_name:
                    self._completed_tools.append(finished_name)
            self._maybe_flush_live_edit()
            return False

        if ev_type == "TEXT_MESSAGE_START":
            msg_id = str(event.get("messageId") or f"msg-{len(self._messages) + 1}")
            with self._lock:
                if msg_id not in self._msg_index:
                    self._msg_index[msg_id] = len(self._messages)
                    self._messages.append([msg_id, "", self._saw_tool_since_last_msg])
                    self._saw_tool_since_last_msg = False
            return False

        if ev_type == "TEXT_MESSAGE_CONTENT":
            delta = event.get("delta")
            if isinstance(delta, str) and delta:
                msg_id = str(event.get("messageId") or "")
                with self._lock:
                    idx = self._msg_index.get(msg_id)
                    if idx is None:
                        if self._messages and not msg_id:
                            idx = len(self._messages) - 1
                        else:
                            key = msg_id or f"msg-{len(self._messages) + 1}"
                            idx = len(self._messages)
                            self._msg_index[key] = idx
                            self._messages.append([key, "", self._saw_tool_since_last_msg])
                            self._saw_tool_since_last_msg = False
                    self._messages[idx][1] += delta
                self._maybe_flush_live_edit()
            return False

        if ev_type == "TEXT_MESSAGE_END":
            self._maybe_flush_live_edit()
            return False

        if ev_type == "RUN_FINISHED":
            outcome = event.get("outcome")
            if isinstance(outcome, dict) and outcome.get("type") == "cancelled":
                self.finish_cancelled()
                return True
            with self._lock:
                self._active_tools.clear()
                final_text = self._reconcile_final_text()
            self._deliver_final_chunks(final_text or "(no response)")
            return True

        if ev_type == "RUN_ERROR":
            msg = _clean_diagnostic(event.get("message") or "run failed")
            self.finish_error(msg)
            return True

        return False

    def finish_cancelled(self) -> None:
        """Finalize the status message on cancellation and remove the Stop button."""
        with self._lock:
            if self.finished:
                return
            self.finished = True
            self._active_tools.clear()
            msg_id = self.message_id
            partial = self._current_preview_text().strip()
        suffix = "🛑 Run cancelled."
        if partial:
            budget = TELEGRAM_MAX_MESSAGE_LEN - len(suffix) - 2
            if len(partial) > budget:
                partial = partial[: max(1, budget - 1)] + "…"
            final_text = f"{partial}\n\n{suffix}"
        else:
            final_text = suffix
        if msg_id is not None:
            try:
                self._tg.edit_message_text(
                    self._chat_id,
                    msg_id,
                    final_text,
                    reply_markup=_EMPTY_KEYBOARD,
                )
                return
            except TelegramApiError:
                pass
        try:
            self._tg.send_message(self._chat_id, final_text)
        except TelegramApiError:
            pass

    def finish_error(self, message: str) -> None:
        """Finalize the status message with a redacted diagnostic and remove the Stop button."""
        with self._lock:
            if self.finished:
                return
            self.finished = True
            self._active_tools.clear()
            msg_id = self.message_id
        safe = _clean_diagnostic(message)
        final_text = f"❌ {safe}"
        if msg_id is not None:
            try:
                self._tg.edit_message_text(
                    self._chat_id,
                    msg_id,
                    final_text,
                    reply_markup=_EMPTY_KEYBOARD,
                )
                return
            except TelegramApiError:
                pass
        try:
            self._tg.send_message(self._chat_id, final_text)
        except TelegramApiError:
            pass
