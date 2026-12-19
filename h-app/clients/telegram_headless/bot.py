"""Headless-first Telegram long-poll bot router (REST API v2 + AG-UI 1.0).

Strictly talks to h-mesh over HTTP/HTTPS (zero Redis, zero tmux, zero voice).
Enforces a fail-closed numeric ``chat.id`` allowlist on both messages and
callback queries, and executes AG-UI streams and attachment turns on background
worker threads so inline Stop buttons, ``/cancel``, and separate chats remain
immediately responsive.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import hashlib
import logging
import math
import mimetypes
import os
import re
import secrets
import threading
import time
from typing import Any, Mapping
import uuid

from clients.telegram_headless.mesh_api import (
    ActiveAgUiStream,
    MeshApiClient,
    MeshApiError,
    agui_thread_context,
    has_lone_surrogate,
    scrub_api_token,
    validate_endpoint_url,
)
from clients.telegram_headless.streaming import (
    AgUiStreamRenderer,
    split_telegram_message,
    stop_keyboard,
)
from clients.telegram_headless.tg_api import (
    TELEGRAM_MAX_MESSAGE_LEN,
    TelegramApiClient,
    TelegramApiError,
    TelegramFileTooLargeError,
    scrub_bot_token,
)
from lib.attachment_schema import ATTACHMENT_MAX_BYTES, MIME_TYPE_REGEX
from lib.tls_context import TlsConfigError, check_ca_file, resolve_ca_file

DEFAULT_TELEGRAM_API_BASE = "https://api.telegram.org"
_CHAT_ID_INT_RE = re.compile(r"^-?[0-9]{1,20}$")
_SAFE_BASENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_EMPTY_KEYBOARD: dict[str, Any] = {"inline_keyboard": []}


class ConfigError(ValueError):
    """Startup configuration error (always fail-closed and secret-free)."""


@dataclass(frozen=True)
class Config:
    api_url: str
    api_token: str
    telegram_bot_token: str
    allowed_chat_ids: frozenset[int]
    api_ca_cert: str | None = None
    allow_plaintext: bool = False
    telegram_api_base: str = DEFAULT_TELEGRAM_API_BASE
    edit_interval_s: float = 0.8
    poll_timeout_s: int = 25
    attachment_timeout_s: float = 120.0
    attachment_poll_interval_s: float = 0.25


def parse_allowed_chat_ids(raw: str | None) -> frozenset[int]:
    """Parse ``TELEGRAM_ALLOWED_CHAT_IDS``; fail closed if empty, missing, or invalid."""
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(
            "TELEGRAM_ALLOWED_CHAT_IDS is required and must list one or more integer chat IDs"
        )
    if "\n" in raw or "\r" in raw:
        raise ConfigError("TELEGRAM_ALLOWED_CHAT_IDS must be single-line")
    parts = [part.strip() for part in raw.split(",")]
    if not parts or any(not p for p in parts):
        raise ConfigError("TELEGRAM_ALLOWED_CHAT_IDS contains an empty entry")
    ids: set[int] = set()
    for part in parts:
        if not _CHAT_ID_INT_RE.fullmatch(part):
            raise ConfigError("TELEGRAM_ALLOWED_CHAT_IDS must contain only base-10 integer chat IDs")
        try:
            ids.add(int(part, 10))
        except ValueError:
            raise ConfigError("TELEGRAM_ALLOWED_CHAT_IDS contains an out-of-range integer chat ID") from None
    if not ids:
        raise ConfigError("TELEGRAM_ALLOWED_CHAT_IDS must contain at least one chat ID")
    return frozenset(ids)


def _truthy(value: str | None) -> bool:
    return isinstance(value, str) and value.strip().lower() in ("1", "true", "yes")


def _parse_bounded_float(raw: Any, *, name: str, lo: float, hi: float, strict_lo: bool = False) -> float:
    try:
        val = float(raw)
    except (TypeError, ValueError):
        raise ConfigError(f"{name} must be a finite number") from None
    if not math.isfinite(val) or (val <= lo if strict_lo else val < lo) or val > hi:
        raise ConfigError(f"{name} must be between {lo} and {hi}")
    return val


def _parse_bounded_int(raw: Any, *, name: str, lo: int, hi: int) -> int:
    try:
        if isinstance(raw, bool):
            raise ValueError
        val = int(str(raw).strip(), 10)
    except (TypeError, ValueError):
        raise ConfigError(f"{name} must be an integer between {lo} and {hi}") from None
    if val < lo or val > hi:
        raise ConfigError(f"{name} must be an integer between {lo} and {hi}")
    return val


def load_config(
    argv: list[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> Config:
    """Parse CLI arguments and environment variables into a validated ``Config``."""
    env = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(
        prog="h-mesh-telegram-headless",
        description="Headless-first Telegram client for h-mesh (REST API v2 + AG-UI 1.0).",
    )
    parser.add_argument("--api-url", default=env.get("API_URL", ""), help="h-mesh REST API base URL")
    parser.add_argument("--api-token", default=env.get("API_TOKEN", ""), help="h-mesh operator API_TOKEN")
    parser.add_argument(
        "--telegram-bot-token",
        default=env.get("TELEGRAM_BOT_TOKEN", ""),
        help="Telegram Bot API token",
    )
    parser.add_argument(
        "--allowed-chat-ids",
        default=env.get("TELEGRAM_ALLOWED_CHAT_IDS", ""),
        help="Comma-separated allowlist of integer Telegram chat IDs (required)",
    )
    parser.add_argument(
        "--api-ca-cert",
        default=env.get("API_CA_CERT", ""),
        help="Optional PEM CA bundle for API_URL (falls back to H_MESH_CA_CERT)",
    )
    parser.add_argument(
        "--allow-plaintext",
        action="store_true",
        default=_truthy(env.get("H_MESH_ALLOW_PLAINTEXT")),
        help="Allow plaintext http:// to non-loopback hosts (lab test beds only)",
    )
    parser.add_argument(
        "--telegram-api-base",
        default=env.get("TELEGRAM_API_BASE", DEFAULT_TELEGRAM_API_BASE),
        help="Telegram Bot API base URL (default: https://api.telegram.org)",
    )
    parser.add_argument(
        "--edit-interval",
        default=env.get("TELEGRAM_EDIT_INTERVAL_S", "0.8"),
        help="Minimum seconds between live editMessageText updates (default: 0.8)",
    )
    parser.add_argument(
        "--poll-timeout",
        default=env.get("TELEGRAM_POLL_TIMEOUT_S", "25"),
        help="Telegram getUpdates long-poll timeout in seconds (default: 25)",
    )
    parser.add_argument(
        "--attachment-timeout",
        default=env.get("TELEGRAM_ATTACHMENT_TIMEOUT_S", "120"),
        help="Seconds to wait for a correlated reply after sending an attachment (default: 120)",
    )
    args = parser.parse_args(argv)

    allowed_chat_ids = parse_allowed_chat_ids(args.allowed_chat_ids)

    try:
        api_url = validate_endpoint_url(
            args.api_url,
            label="API_URL",
            allow_plaintext=bool(args.allow_plaintext),
        )
        telegram_api_base = validate_endpoint_url(
            args.telegram_api_base,
            label="TELEGRAM_API_BASE",
            allow_plaintext=bool(args.allow_plaintext),
        )
    except ValueError as exc:
        raise ConfigError(str(exc)) from None

    api_token = args.api_token
    if (
        not isinstance(api_token, str)
        or not api_token.strip()
        or has_lone_surrogate(api_token)
        or any(ord(c) < 32 or ord(c) == 127 for c in api_token)
    ):
        raise ConfigError("API_TOKEN is required and must be a valid single-line string")

    bot_token = args.telegram_bot_token
    if (
        not isinstance(bot_token, str)
        or not bot_token.strip()
        or has_lone_surrogate(bot_token)
        or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in bot_token)
    ):
        raise ConfigError("TELEGRAM_BOT_TOKEN is required and must be a valid single-line token")

    ca_cert = resolve_ca_file(args.api_ca_cert.strip() or None, environ=env)
    if ca_cert is not None:
        try:
            check_ca_file(ca_cert)
        except TlsConfigError as exc:
            raise ConfigError(str(exc)) from None

    edit_interval_s = _parse_bounded_float(args.edit_interval, name="TELEGRAM_EDIT_INTERVAL_S", lo=0.0, hi=30.0)
    poll_timeout_s = _parse_bounded_int(args.poll_timeout, name="TELEGRAM_POLL_TIMEOUT_S", lo=0, hi=60)
    attachment_timeout_s = _parse_bounded_float(
        args.attachment_timeout, name="TELEGRAM_ATTACHMENT_TIMEOUT_S", lo=0.0, hi=3600.0, strict_lo=True
    )

    return Config(
        api_url=api_url,
        api_token=api_token,
        telegram_bot_token=bot_token,
        allowed_chat_ids=allowed_chat_ids,
        api_ca_cert=ca_cert,
        allow_plaintext=bool(args.allow_plaintext),
        telegram_api_base=telegram_api_base,
        edit_interval_s=edit_interval_s,
        poll_timeout_s=poll_timeout_s,
        attachment_timeout_s=attachment_timeout_s,
    )


def _safe_filename(raw_name: str | None, *, default: str = "attachment.bin") -> str:
    """Return a validated UTF-8 basename <= 255 bytes with no path separators or control chars."""
    candidate = raw_name if isinstance(raw_name, str) else ""
    # Strip any directory portion first
    candidate = candidate.replace("\\", "/").rsplit("/", 1)[-1]
    candidate = _SAFE_BASENAME_RE.sub("_", candidate).strip(".")
    if not candidate or candidate in (".", ".."):
        candidate = default
    encoded = candidate.encode("utf-8")
    if len(encoded) > 255:
        root, dot, ext = candidate.rpartition(".")
        if dot and len(ext.encode("utf-8")) <= 32:
            keep = 255 - len(ext.encode("utf-8")) - 1
            candidate = root[:keep] + "." + ext
        else:
            candidate = candidate[:255]
    return candidate


def _safe_mime_type(raw_mime: str | None, filename: str, *, default: str = "application/octet-stream") -> str:
    if isinstance(raw_mime, str):
        base = raw_mime.split(";", 1)[0].strip()
        if base and len(base) <= 255 and MIME_TYPE_REGEX.fullmatch(base):
            return base
    guessed, _ = mimetypes.guess_type(filename)
    if guessed and MIME_TYPE_REGEX.fullmatch(guessed):
        return guessed
    return default


def _agent_callback_data(agent: str) -> str:
    """Compact deterministic callback_data (always 18 ASCII bytes <= Telegram's 64-byte cap)."""
    digest = hashlib.sha256(agent.encode("utf-8")).hexdigest()[:16]
    return f"a:{digest}"


@dataclass
class _ActiveRun:
    chat_id: int
    agent: str | None
    run_id: str
    cancel_token: str
    cancel_event: threading.Event = field(default_factory=threading.Event)
    stream: ActiveAgUiStream | None = None
    stream_id: str | None = None
    thread: threading.Thread | None = None


class HeadlessTelegramBot:
    """Headless-first Telegram bot routing chats to h-mesh headless/openshell agents."""

    def __init__(
        self,
        config: Config,
        tg_api: TelegramApiClient,
        mesh_api: MeshApiClient,
        *,
        logger: logging.Logger | None = None,
    ) -> None:
        self._config = config
        self._tg = tg_api
        self._mesh = mesh_api
        self._log = logger or logging.getLogger("h_mesh.telegram_headless")

        self._lock = threading.RLock()
        self._active_agent: dict[int, str] = {}
        self._thread_gen: dict[tuple[int, str], int] = {}
        self._active_runs: dict[int, _ActiveRun] = {}
        self._worker_threads: set[threading.Thread] = set()
        self._stop_event = threading.Event()
        self._offset: int | None = None

    def _scrub(self, text: str) -> str:
        return scrub_api_token(
            scrub_bot_token(text, self._config.telegram_bot_token),
            self._config.api_token,
        )

    def _is_allowed_chat(self, chat_id: Any) -> bool:
        return type(chat_id) is int and chat_id in self._config.allowed_chat_ids

    def _thread_id(self, chat_id: int, agent: str) -> str:
        with self._lock:
            gen = self._thread_gen.get((chat_id, agent), 1)
        return f"tg-{chat_id}-{agent}-g{gen}"

    def _send_chunks(self, chat_id: int, text: str, *, reply_markup: dict[str, Any] | None = None) -> None:
        chunks = split_telegram_message(text, TELEGRAM_MAX_MESSAGE_LEN)
        for idx, chunk in enumerate(chunks):
            markup = reply_markup if idx == len(chunks) - 1 else None
            self._tg.send_message(chat_id, chunk, reply_markup=markup)

    def _agents_keyboard(self, agents: list[dict[str, Any]], active: str | None) -> dict[str, Any]:
        rows: list[list[dict[str, str]]] = []
        for entry in agents:
            name = entry["agent"]
            presence = entry.get("presence") or "unknown"
            ptype = entry.get("port_type") or ""
            mark = "✓ " if name == active else ""
            label = f"{mark}{name} ({ptype}, {presence})"
            rows.append([{"text": label[:64], "callback_data": _agent_callback_data(name)}])
        return {"inline_keyboard": rows}

    def _reconcile_cached_agent(self, chat_id: int, agents: list[dict[str, Any]]) -> str | None:
        valid_names = {entry["agent"] for entry in agents}
        with self._lock:
            selected = self._active_agent.get(chat_id)
            if selected is not None and selected not in valid_names:
                del self._active_agent[chat_id]
                selected = None
            if selected is None and len(agents) == 1:
                selected = agents[0]["agent"]
                self._active_agent[chat_id] = selected
        return selected

    def _resolve_agent_for_chat(self, chat_id: int) -> tuple[str | None, list[dict[str, Any]]]:
        agents = self._mesh.list_headless_agents()
        selected = self._reconcile_cached_agent(chat_id, agents)
        return selected, agents

    def _resolve_turn_agent(
        self,
        chat_id: int,
        intended_agent: str | None,
    ) -> tuple[str | None, list[dict[str, Any]]]:
        """Validate a snapshotted ``intended_agent`` against the fresh roster with strict CAS."""
        agents = self._mesh.list_headless_agents()
        valid_names = {entry["agent"] for entry in agents}
        if intended_agent is not None:
            if intended_agent in valid_names:
                return intended_agent, agents
            sole = agents[0]["agent"] if len(agents) == 1 else None
            with self._lock:
                if self._active_agent.get(chat_id) == intended_agent:
                    if sole is not None:
                        self._active_agent[chat_id] = sole
                    else:
                        self._active_agent.pop(chat_id, None)
            return sole, agents

        sole = agents[0]["agent"] if len(agents) == 1 else None
        if sole is not None:
            with self._lock:
                if self._active_agent.get(chat_id) is None:
                    self._active_agent[chat_id] = sole
        return sole, agents

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    def _handle_start_help(self, chat_id: int) -> None:
        with self._lock:
            active = self._active_agent.get(chat_id)
        active_line = f"Active agent: {active}" if active else "Active agent: (none selected — use /agents)"
        text = (
            "h-mesh Headless Telegram Client\n"
            f"{active_line}\n\n"
            "Commands:\n"
            "/agents — list & select headless/openshell agents\n"
            "/new (or /forget) — start a fresh conversation thread\n"
            "/cancel — stop the active run in this chat\n"
            "/board [all] — view active agent's board or office board\n"
            "/usage — view office token usage summary\n"
            "/status — show headless/openshell agent presence\n"
            "/help — show this help\n\n"
            "Send any message, photo, or document to talk to the active agent."
        )
        self._tg.send_message(chat_id, text)

    def _handle_agents(self, chat_id: int) -> None:
        agents = self._mesh.list_headless_agents()
        if not agents:
            self._reconcile_cached_agent(chat_id, agents)
            self._tg.send_message(chat_id, "No headless or openshell agents are currently enrolled.")
            return
        active = self._reconcile_cached_agent(chat_id, agents)
        lines = ["Available headless/openshell agents:"]
        for entry in agents:
            name = entry["agent"]
            mark = "*" if name == active else " "
            lines.append(f"{mark} {name} [{entry['port_type']}] — {entry.get('presence', 'unknown')}")
        if len(agents) == 1:
            lines.append(f"\nAuto-selected: {agents[0]['agent']}")
        else:
            lines.append("\nTap a button below to switch:")
        self._tg.send_message(
            chat_id,
            "\n".join(lines),
            reply_markup=self._agents_keyboard(agents, active),
        )

    def _handle_status(self, chat_id: int) -> None:
        agents = self._mesh.list_headless_agents()
        active = self._reconcile_cached_agent(chat_id, agents)
        with self._lock:
            running = self._active_runs.get(chat_id)
        if not agents:
            self._tg.send_message(chat_id, "Status: no headless or openshell agents enrolled.")
            return
        lines = ["Headless/OpenShell status:"]
        for entry in agents:
            name = entry["agent"]
            marker = " (active)" if name == active else ""
            lines.append(f"- {name} [{entry['port_type']}]: {entry.get('presence', 'unknown')}{marker}")
        if running is not None:
            run_label = f"active on {running.agent}" if running.agent else "starting…"
            lines.append(f"\nCurrent chat run: {run_label}")
        self._tg.send_message(chat_id, "\n".join(lines))

    def _handle_new(self, chat_id: int) -> None:
        with self._lock:
            if chat_id in self._active_runs:
                self._tg.send_message(
                    chat_id,
                    "A run is currently active in this chat. Tap Stop or send /cancel first.",
                )
                return
        try:
            agent, agents = self._resolve_agent_for_chat(chat_id)
        except MeshApiError as exc:
            self._tg.send_message(chat_id, f"❌ {self._scrub(str(exc))}")
            return
        if agent is None:
            if not agents:
                self._tg.send_message(chat_id, "No headless or openshell agents are currently enrolled.")
            else:
                self._tg.send_message(
                    chat_id,
                    "Select an agent first with /agents:",
                    reply_markup=self._agents_keyboard(agents, None),
                )
            return

        with self._lock:
            old_gen = self._thread_gen.get((chat_id, agent), 1)
            old_thread_id = f"tg-{chat_id}-{agent}-g{old_gen}"
            new_gen = old_gen + 1
            self._thread_gen[(chat_id, agent)] = new_gen

        prior_context = agui_thread_context(old_thread_id)
        try:
            self._mesh.delete_context(agent, prior_context)
        except MeshApiError as exc:
            # Best-effort: 404 or transient context-delete failures never block thread rotation.
            self._log.debug("best-effort context delete for %s/%s failed: %s", agent, prior_context, self._scrub(str(exc)))

        self._tg.send_message(
            chat_id,
            f"Started a fresh conversation thread with {agent} (generation {new_gen}).",
        )

    def _trigger_cancel(self, chat_id: int, *, expected_token: str | None = None) -> tuple[bool, str]:
        with self._lock:
            run = self._active_runs.get(chat_id)
            if run is None:
                return False, "No active run in this chat."
            if expected_token is not None and not secrets.compare_digest(run.cancel_token, expected_token):
                return False, "That run has already finished."
            run.cancel_event.set()
            stream = run.stream
            agent = run.agent
            # Only POST /cancel with a real server-allocated stream_id (never a client UUID).
            cancel_target = run.stream_id

        # Non-blocking socket shutdown (triggers server-side cancel on disconnect without stalling poll loop).
        if stream is not None:
            stream.close()

        # Also best-effort POST /agents/{agent}/runs/{stream_id}/cancel asynchronously when stream_id is known.
        if cancel_target and agent:
            def _post_cancel() -> None:
                try:
                    self._mesh.cancel_run(agent, cancel_target)
                except MeshApiError as exc:
                    self._log.debug("best-effort cancel_run failed: %s", self._scrub(str(exc)))

            t = threading.Thread(target=_post_cancel, name=f"tg-cancel-{chat_id}", daemon=True)
            t.start()
        label = f" on {agent}" if agent else ""
        return True, f"Cancelling active run{label}…"

    def _handle_cancel_command(self, chat_id: int) -> None:
        _, msg = self._trigger_cancel(chat_id)
        self._tg.send_message(chat_id, msg)

    def _format_single_board(self, board: dict[str, Any]) -> str:
        agent = board.get("agent") or "unknown"
        lines = [f"Board: {agent}"]
        for state in ("doing", "todo", "hold"):
            items = board.get(state)
            if not isinstance(items, list) or not items:
                lines.append(f"  {state}: (empty)")
                continue
            lines.append(f"  {state} ({len(items)}):")
            for ticket in items[:10]:
                if isinstance(ticket, dict):
                    tid = str(ticket.get("id") or "")[:8]
                    title = str(ticket.get("title") or "(untitled)")
                    lines.append(f"    - {tid} {title}")
            if len(items) > 10:
                lines.append(f"    … (+{len(items) - 10} more)")
        done_items = board.get("done")
        done_count = len(done_items) if isinstance(done_items, list) else 0
        lines.append(f"  done: {done_count}")
        return "\n".join(lines)

    def _handle_board(self, chat_id: int, args_text: str) -> None:
        if args_text.strip().lower() == "all":
            data = self._mesh.get_office_board()
            boards = data.get("agents")
            if not isinstance(boards, list) or not boards:
                self._tg.send_message(chat_id, "Office board is empty.")
                return
            blocks = [self._format_single_board(b) for b in boards if isinstance(b, dict)]
            self._send_chunks(chat_id, "\n\n".join(blocks) if blocks else "Office board is empty.")
            return

        try:
            agent, agents = self._resolve_agent_for_chat(chat_id)
        except MeshApiError as exc:
            self._tg.send_message(chat_id, f"❌ {self._scrub(str(exc))}")
            return
        if agent is None:
            if not agents:
                self._tg.send_message(chat_id, "No headless or openshell agents are currently enrolled.")
            else:
                self._tg.send_message(
                    chat_id,
                    "Select an agent first with /agents (or run /board all):",
                    reply_markup=self._agents_keyboard(agents, None),
                )
            return
        board = self._mesh.get_agent_board(agent)
        self._send_chunks(chat_id, self._format_single_board(board))

    def _handle_usage(self, chat_id: int) -> None:
        data = self._mesh.get_usage()
        total_usd = data.get("total_usd", 0.0)
        by_agent = data.get("by_agent")
        lines = [f"Office usage — total: ${total_usd:.2f}" if isinstance(total_usd, (int, float)) else "Office usage:"]
        if isinstance(by_agent, list) and by_agent:
            for row in by_agent:
                if not isinstance(row, dict):
                    continue
                name = row.get("agent", "?")
                usd = row.get("usd", 0.0)
                runs = row.get("headless_runs", 0)
                usd_str = f"${usd:.4f}" if isinstance(usd, (int, float)) else "$?"
                lines.append(f"- {name}: {usd_str}, {runs} headless runs")
        else:
            lines.append("(no usage recorded)")
        self._send_chunks(chat_id, "\n".join(lines))

    # ------------------------------------------------------------------
    # Background runs (AG-UI text streaming + Attachment forwarding)
    # ------------------------------------------------------------------

    def _register_run(self, chat_id: int) -> tuple[_ActiveRun | None, str | None]:
        run_id = uuid.uuid4().hex
        cancel_token = secrets.token_hex(8)
        with self._lock:
            if chat_id in self._active_runs:
                return None, None
            intended_agent = self._active_agent.get(chat_id)
            run = _ActiveRun(
                chat_id=chat_id,
                agent=intended_agent,
                run_id=run_id,
                cancel_token=cancel_token,
            )
            self._active_runs[chat_id] = run
        return run, intended_agent

    def _clear_run(self, run: _ActiveRun) -> None:
        with self._lock:
            if self._active_runs.get(run.chat_id) is run:
                del self._active_runs[run.chat_id]

    def _spawn_worker(self, run: _ActiveRun, target) -> None:
        def _wrapped() -> None:
            try:
                target()
            finally:
                self._clear_run(run)
                with self._lock:
                    self._worker_threads.discard(threading.current_thread())

        worker = threading.Thread(
            target=_wrapped,
            name=f"tg-run-{run.chat_id}-{run.run_id[:8]}",
            daemon=True,
        )
        run.thread = worker
        with self._lock:
            self._worker_threads.add(worker)
        worker.start()

    def _start_text_turn(self, chat_id: int, text: str, *, reply_to_message_id: int | None) -> None:
        if has_lone_surrogate(text):
            self._tg.send_message(chat_id, "Message contains invalid Unicode and could not be sent.")
            return

        # Reserve the chat run slot synchronously (non-blocking) and snapshot
        # intended_agent before spawning the worker so concurrent inline switches
        # never hijack an already-submitted turn or get clobbered by it.
        run, intended_agent = self._register_run(chat_id)
        if run is None:
            self._tg.send_message(
                chat_id,
                "A run is already in progress in this chat. Tap Stop or send /cancel first.",
            )
            return

        def _worker() -> None:
            if run.cancel_event.is_set():
                return
            try:
                agent, agents = self._resolve_turn_agent(chat_id, intended_agent)
            except MeshApiError as exc:
                if not run.cancel_event.is_set():
                    try:
                        self._tg.send_message(chat_id, f"❌ {self._scrub(str(exc))}")
                    except TelegramApiError:
                        pass
                return
            if run.cancel_event.is_set():
                return
            if agent is None:
                try:
                    if not agents:
                        self._tg.send_message(chat_id, "No headless or openshell agents are currently enrolled.")
                    else:
                        self._tg.send_message(
                            chat_id,
                            "Please select an active agent first:",
                            reply_markup=self._agents_keyboard(agents, None),
                        )
                except TelegramApiError:
                    pass
                return

            with self._lock:
                run.agent = agent
                if run.cancel_event.is_set():
                    return
            thread_id = self._thread_id(chat_id, agent)

            renderer = AgUiStreamRenderer(
                self._tg,
                chat_id=chat_id,
                agent=agent,
                cancel_token=run.cancel_token,
                edit_interval_s=self._config.edit_interval_s,
                reply_to_message_id=reply_to_message_id,
            )
            try:
                renderer.start()
            except TelegramApiError as exc:
                self._log.warning("failed to send initial status message: %s", self._scrub(str(exc)))
                return

            if run.cancel_event.is_set():
                renderer.finish_cancelled()
                return

            stream: ActiveAgUiStream | None = None
            try:
                def _on_stream_created(handle: ActiveAgUiStream) -> None:
                    with self._lock:
                        run.stream = handle
                        early = run.cancel_event.is_set()
                    if early:
                        handle.close()

                stream = self._mesh.open_agui_stream(
                    agent,
                    thread_id=thread_id,
                    run_id=run.run_id,
                    text=text,
                    on_stream_created=_on_stream_created,
                )
                with self._lock:
                    run.stream = stream
                    if stream.stream_id:
                        run.stream_id = stream.stream_id
                    cancelled_early = run.cancel_event.is_set()
                if cancelled_early:
                    if stream.stream_id:
                        try:
                            self._mesh.cancel_run(agent, stream.stream_id)
                        except MeshApiError:
                            pass
                    stream.close()
                    renderer.finish_cancelled()
                    return

                for event in stream.iter_events():
                    if run.cancel_event.is_set():
                        stream.close()
                        renderer.finish_cancelled()
                        return
                    if renderer.handle_event(event):
                        return

                if run.cancel_event.is_set():
                    renderer.finish_cancelled()
                elif not renderer.finished:
                    renderer.finish_error("stream ended before completion")
            except MeshApiError as exc:
                if run.cancel_event.is_set():
                    renderer.finish_cancelled()
                else:
                    renderer.finish_error(self._scrub(exc.detail or str(exc)))
            except Exception as exc:
                if run.cancel_event.is_set():
                    renderer.finish_cancelled()
                else:
                    self._log.warning("AG-UI turn error: %s", self._scrub(str(exc)))
                    renderer.finish_error("unexpected streaming error")
            finally:
                if stream is not None:
                    stream._finalize()

        self._spawn_worker(run, _worker)

    def _extract_attachment_info(self, message: dict[str, Any]) -> dict[str, Any] | None:
        caption = message.get("caption")
        clean_caption = caption if isinstance(caption, str) and caption.strip() else None

        doc = message.get("document")
        if isinstance(doc, dict) and isinstance(doc.get("file_id"), str):
            raw_name = doc.get("file_name") if isinstance(doc.get("file_name"), str) else "document.bin"
            filename = _safe_filename(raw_name, default="document.bin")
            mime_type = _safe_mime_type(doc.get("mime_type"), filename, default="application/octet-stream")
            raw_size = doc.get("file_size")
            file_size = raw_size if isinstance(raw_size, int) and not isinstance(raw_size, bool) else None
            return {
                "file_id": doc["file_id"],
                "filename": filename,
                "mime_type": mime_type,
                "file_size": file_size,
                "caption": clean_caption,
            }

        photos = message.get("photo")
        if isinstance(photos, list) and photos:
            best = photos[-1]
            if isinstance(best, dict) and isinstance(best.get("file_id"), str):
                uid = str(best.get("file_unique_id") or best["file_id"])[:16]
                filename = _safe_filename(f"photo_{uid}.jpg", default="photo.jpg")
                raw_size = best.get("file_size")
                file_size = raw_size if isinstance(raw_size, int) and not isinstance(raw_size, bool) else None
                return {
                    "file_id": best["file_id"],
                    "filename": filename,
                    "mime_type": "image/jpeg",
                    "file_size": file_size,
                    "caption": clean_caption,
                }
        return None

    def _start_attachment_turn(
        self,
        chat_id: int,
        info: dict[str, Any],
        *,
        reply_to_message_id: int | None,
    ) -> None:
        if info["caption"] is not None and has_lone_surrogate(info["caption"]):
            self._tg.send_message(chat_id, "Attachment caption contains invalid Unicode and could not be sent.")
            return
        if info["file_size"] is not None and info["file_size"] > ATTACHMENT_MAX_BYTES:
            self._tg.send_message(chat_id, "Attachment exceeds the 10 MiB limit.")
            return

        # Reserve run slot synchronously (non-blocking) and snapshot intended_agent.
        run, intended_agent = self._register_run(chat_id)
        if run is None:
            self._tg.send_message(
                chat_id,
                "A run is already in progress in this chat. Tap Stop or send /cancel first.",
            )
            return

        def _worker() -> None:
            if run.cancel_event.is_set():
                return
            try:
                agent, agents = self._resolve_turn_agent(chat_id, intended_agent)
            except MeshApiError as exc:
                if not run.cancel_event.is_set():
                    try:
                        self._tg.send_message(chat_id, f"❌ {self._scrub(str(exc))}")
                    except TelegramApiError:
                        pass
                return
            if run.cancel_event.is_set():
                return
            if agent is None:
                try:
                    if not agents:
                        self._tg.send_message(chat_id, "No headless or openshell agents are currently enrolled.")
                    else:
                        self._tg.send_message(
                            chat_id,
                            "Please select an active agent first:",
                            reply_markup=self._agents_keyboard(agents, None),
                        )
                except TelegramApiError:
                    pass
                return

            with self._lock:
                run.agent = agent
                if run.cancel_event.is_set():
                    return

            try:
                status_msg = self._tg.send_message(
                    chat_id,
                    f"📎 Sending {info['filename']} to {agent}…",
                    reply_markup=stop_keyboard(run.cancel_token),
                    reply_to_message_id=reply_to_message_id,
                )
            except TelegramApiError as exc:
                self._log.warning("failed to send attachment status message: %s", self._scrub(str(exc)))
                return
            status_id = status_msg.get("message_id") if isinstance(status_msg.get("message_id"), int) else None

            def _finish_status(text: str) -> None:
                chunks = split_telegram_message(text, TELEGRAM_MAX_MESSAGE_LEN)
                if status_id is not None:
                    try:
                        self._tg.edit_message_text(
                            chat_id,
                            status_id,
                            chunks[0],
                            reply_markup=_EMPTY_KEYBOARD,
                        )
                    except TelegramApiError:
                        self._tg.send_message(chat_id, chunks[0])
                else:
                    self._tg.send_message(chat_id, chunks[0])
                for extra in chunks[1:]:
                    self._tg.send_message(chat_id, extra)

            try:
                if run.cancel_event.is_set():
                    _finish_status("🛑 Attachment turn cancelled.")
                    return

                file_meta = self._tg.get_file(info["file_id"], max_bytes=ATTACHMENT_MAX_BYTES)
                if run.cancel_event.is_set():
                    _finish_status("🛑 Attachment turn cancelled.")
                    return

                data = self._tg.download_file(file_meta["file_path"], max_bytes=ATTACHMENT_MAX_BYTES)
                if run.cancel_event.is_set():
                    _finish_status("🛑 Attachment turn cancelled.")
                    return

                after_cursor = self._mesh.snapshot_api_cursor(cancel_event=run.cancel_event)
                if run.cancel_event.is_set():
                    _finish_status("🛑 Attachment turn cancelled.")
                    return

                sent = self._mesh.send_attachment(
                    agent,
                    filename=info["filename"],
                    mime_type=info["mime_type"],
                    data=data,
                    caption=info["caption"],
                )
                stream_id = sent.get("stream_id")
                if not isinstance(stream_id, str) or not stream_id:
                    _finish_status("❌ Attachment delivery did not return a stream_id.")
                    return
                with self._lock:
                    run.stream_id = stream_id

                if run.cancel_event.is_set():
                    try:
                        self._mesh.cancel_run(agent, stream_id)
                    except MeshApiError:
                        pass
                    _finish_status("🛑 Attachment turn cancelled.")
                    return

                reply = self._mesh.wait_for_correlated_reply(
                    agent,
                    stream_id,
                    after=after_cursor,
                    timeout_s=self._config.attachment_timeout_s,
                    poll_interval_s=self._config.attachment_poll_interval_s,
                    cancel_event=run.cancel_event,
                )
                if run.cancel_event.is_set():
                    _finish_status("🛑 Attachment turn cancelled.")
                elif reply is None:
                    _finish_status(f"⏳ Delivered {info['filename']} to {agent}; no reply received before timeout.")
                else:
                    _finish_status(reply or "(no response)")
            except TelegramFileTooLargeError:
                _finish_status("❌ Attachment exceeds the 10 MiB limit.")
            except (TelegramApiError, MeshApiError) as exc:
                if run.cancel_event.is_set():
                    _finish_status("🛑 Attachment turn cancelled.")
                else:
                    _finish_status(f"❌ {self._scrub(str(exc))}")
            except Exception as exc:
                self._log.warning("attachment turn error: %s", self._scrub(str(exc)))
                _finish_status("❌ Failed to process attachment.")

        self._spawn_worker(run, _worker)

    # ------------------------------------------------------------------
    # Update routing
    # ------------------------------------------------------------------

    def _handle_callback_query(self, query: dict[str, Any]) -> None:
        qid = query.get("id")
        msg = query.get("message")
        chat = msg.get("chat") if isinstance(msg, dict) else None
        chat_id = chat.get("id") if isinstance(chat, dict) else None
        if not self._is_allowed_chat(chat_id):
            # Strict fail-closed: ignore unauthorized callback queries completely.
            return

        data = query.get("data")
        if not isinstance(data, str):
            return

        if data.startswith("cancel:"):
            token = data[len("cancel:") :]
            ok, feedback = self._trigger_cancel(chat_id, expected_token=token)
            if isinstance(qid, str):
                try:
                    self._tg.answer_callback_query(qid, text=feedback)
                except TelegramApiError:
                    pass
            return

        if data.startswith("a:") or data.startswith("agent:"):
            try:
                agents = self._mesh.list_headless_agents()
            except MeshApiError as exc:
                if isinstance(qid, str):
                    try:
                        self._tg.answer_callback_query(qid, text="Failed to fetch agents.", show_alert=True)
                    except TelegramApiError:
                        pass
                self._log.warning("callback /agents error: %s", self._scrub(str(exc)))
                return

            if data.startswith("a:"):
                matches = [entry["agent"] for entry in agents if _agent_callback_data(entry["agent"]) == data]
                target_agent = matches[0] if len(matches) == 1 else None
            else:
                raw_name = data[len("agent:") :].strip()
                valid_names = {entry["agent"] for entry in agents}
                target_agent = raw_name if raw_name in valid_names else None

            if target_agent is None:
                if isinstance(qid, str):
                    try:
                        self._tg.answer_callback_query(
                            qid, text="Agent is not an available headless/openshell agent.", show_alert=True
                        )
                    except TelegramApiError:
                        pass
                return

            with self._lock:
                self._active_agent[chat_id] = target_agent

            if isinstance(qid, str):
                try:
                    self._tg.answer_callback_query(qid, text=f"Active agent: {target_agent}")
                except TelegramApiError:
                    pass

            msg_id = msg.get("message_id") if isinstance(msg, dict) else None
            if isinstance(msg_id, int):
                lines = ["Available headless/openshell agents:"]
                for entry in agents:
                    name = entry["agent"]
                    mark = "*" if name == target_agent else " "
                    lines.append(f"{mark} {name} [{entry['port_type']}] — {entry.get('presence', 'unknown')}")
                lines.append(f"\nActive agent set to: {target_agent}")
                try:
                    self._tg.edit_message_text(
                        chat_id,
                        msg_id,
                        "\n".join(lines),
                        reply_markup=self._agents_keyboard(agents, target_agent),
                    )
                except TelegramApiError:
                    pass
            return

    def _handle_message(self, message: dict[str, Any]) -> None:
        chat = message.get("chat")
        chat_id = chat.get("id") if isinstance(chat, dict) else None
        if not self._is_allowed_chat(chat_id):
            # Strict fail-closed: ignore unauthorized chats completely.
            return

        msg_id = message.get("message_id") if isinstance(message.get("message_id"), int) else None

        attachment = self._extract_attachment_info(message)
        if attachment is not None:
            self._start_attachment_turn(chat_id, attachment, reply_to_message_id=msg_id)
            return

        text = message.get("text")
        if not isinstance(text, str) or not text.strip():
            return

        stripped = text.strip()
        if stripped.startswith("/"):
            head, _, rest = stripped.partition(" ")
            cmd = head.split("@", 1)[0].lower()
            try:
                if cmd in ("/start", "/help"):
                    self._handle_start_help(chat_id)
                elif cmd == "/agents":
                    self._handle_agents(chat_id)
                elif cmd in ("/new", "/forget"):
                    self._handle_new(chat_id)
                elif cmd == "/cancel":
                    self._handle_cancel_command(chat_id)
                elif cmd == "/board":
                    self._handle_board(chat_id, rest)
                elif cmd == "/usage":
                    self._handle_usage(chat_id)
                elif cmd == "/status":
                    self._handle_status(chat_id)
                else:
                    self._tg.send_message(chat_id, f"Unknown command: {cmd}. Send /help for available commands.")
            except (MeshApiError, TelegramApiError) as exc:
                self._log.warning("command %s error: %s", cmd, self._scrub(str(exc)))
                try:
                    self._tg.send_message(chat_id, f"❌ {self._scrub(str(exc))}")
                except TelegramApiError:
                    pass
            return

        self._start_text_turn(chat_id, stripped, reply_to_message_id=msg_id)

    def process_update(self, update: dict[str, Any]) -> None:
        """Route a single Telegram update dict."""
        if not isinstance(update, dict):
            return
        if isinstance(update.get("callback_query"), dict):
            self._handle_callback_query(update["callback_query"])
        elif isinstance(update.get("message"), dict):
            self._handle_message(update["message"])

    def poll_once(self, *, timeout: int | None = None) -> int:
        """Fetch one batch of updates via ``getUpdates`` and route each update."""
        if self._stop_event.is_set():
            return 0
        poll_timeout = self._config.poll_timeout_s if timeout is None else int(timeout)
        updates = self._tg.get_updates(offset=self._offset, timeout=poll_timeout)
        processed = 0
        for update in updates:
            if self._stop_event.is_set():
                break
            uid = update.get("update_id")
            if isinstance(uid, int) and not isinstance(uid, bool):
                if self._offset is None or uid >= self._offset:
                    self._offset = uid + 1
            self.process_update(update)
            processed += 1
        return processed

    def stop(self) -> None:
        """Signal the poll loop to exit, interrupt any in-flight poll, and cancel active runs."""
        self._stop_event.set()
        abort_poll = getattr(self._tg, "abort_poll", None)
        if callable(abort_poll):
            abort_poll()
        with self._lock:
            chat_ids = list(self._active_runs.keys())
        for cid in chat_ids:
            self._trigger_cancel(cid)

    def wait_idle(self, timeout: float = 10.0) -> bool:
        """Wait for all active background worker threads to finish."""
        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            with self._lock:
                threads = list(self._worker_threads)
            if not threads:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            threads[0].join(timeout=min(0.1, remaining))

    def run_forever(self) -> None:
        """Run the Telegram long-poll loop until ``stop()`` is called."""
        backoff = 1.0
        while not self._stop_event.is_set():
            try:
                self.poll_once()
                backoff = 1.0
            except (TelegramApiError, MeshApiError) as exc:
                if self._stop_event.is_set():
                    break
                self._log.warning("poll error: %s", self._scrub(str(exc)))
                self._stop_event.wait(backoff)
                backoff = min(backoff * 2.0, 15.0)
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                self._log.warning("unexpected poll error: %s", self._scrub(str(exc)))
                self._stop_event.wait(backoff)
                backoff = min(backoff * 2.0, 15.0)
