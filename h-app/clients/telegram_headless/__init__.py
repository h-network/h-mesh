"""Headless-first Telegram client for h-mesh (REST API v2 + AG-UI 1.0)."""
from __future__ import annotations

import logging
import signal
import sys

from clients.telegram_headless.bot import (
    Config,
    ConfigError,
    HeadlessTelegramBot,
    load_config,
    parse_allowed_chat_ids,
)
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

__all__ = [
    "ActiveAgUiStream",
    "AgUiStreamRenderer",
    "Config",
    "ConfigError",
    "HeadlessTelegramBot",
    "MeshApiClient",
    "MeshApiError",
    "TELEGRAM_MAX_MESSAGE_LEN",
    "TelegramApiClient",
    "TelegramApiError",
    "TelegramFileTooLargeError",
    "agui_thread_context",
    "has_lone_surrogate",
    "load_config",
    "main",
    "parse_allowed_chat_ids",
    "scrub_api_token",
    "scrub_bot_token",
    "split_telegram_message",
    "stop_keyboard",
    "validate_endpoint_url",
]


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``h-mesh-telegram-headless`` and ``python -m clients.telegram_headless``."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        config = load_config(argv=argv)
    except ConfigError as exc:
        print(f"h-mesh-telegram-headless: configuration error: {exc}", file=sys.stderr)
        return 2

    tg_api = TelegramApiClient(
        config.telegram_bot_token,
        api_base=config.telegram_api_base,
    )
    mesh_api = MeshApiClient(
        config.api_url,
        config.api_token,
        ca_cert=config.api_ca_cert,
        allow_plaintext=config.allow_plaintext,
    )
    bot = HeadlessTelegramBot(config, tg_api, mesh_api)

    def _handle_signal(_signum, _frame) -> None:
        bot.stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _handle_signal)
        except (ValueError, OSError):
            pass

    bot.run_forever()
    bot.wait_idle(timeout=5.0)
    return 0
