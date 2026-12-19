"""Thin daemon launcher for the headless-first Telegram client.

The actual bot logic lives in ``clients.telegram_headless``; this module only
validates daemon identity, configures logging, derives local API/chat settings
from the daemon environment (never passing secrets on argv), and delegates to
``clients.telegram_headless.main([])``.
"""
from __future__ import annotations

import ipaddress
import os
import sys
from typing import Mapping

from clients.telegram_headless import main as headless_main
from core.logging import configure_logging
from services.daemon_identity import require_daemon_identity


def derive_api_url(env: Mapping[str, str]) -> str:
    """Resolve the h-mesh REST API base URL from daemon environment variables.

    Preference order:
    1. Explicit ``API_URL``
    2. Explicit ``H_MESH_API_URL``
    3. Derived from ``API_BIND`` (wildcard ``0.0.0.0``/empty -> ``127.0.0.1``,
       ``::`` -> ``[::1]``, bare IPv6 bracketed), ``API_PORT`` (default ``8080``),
       and TLS (``https://`` when both ``API_TLS_CERT`` and ``API_TLS_KEY`` are
       non-empty, otherwise ``http://``).
    """
    explicit = (env.get("API_URL") or "").strip()
    if explicit:
        return explicit
    legacy = (env.get("H_MESH_API_URL") or "").strip()
    if legacy:
        return legacy

    tls_cert = (env.get("API_TLS_CERT") or "").strip()
    tls_key = (env.get("API_TLS_KEY") or "").strip()
    scheme = "https" if (tls_cert and tls_key) else "http"

    raw_bind = (env.get("API_BIND") or "").strip()
    if not raw_bind:
        host = "127.0.0.1"
    else:
        unwrapped = raw_bind[1:-1] if (raw_bind.startswith("[") and raw_bind.endswith("]")) else raw_bind
        try:
            addr = ipaddress.ip_address(unwrapped)
        except ValueError:
            host = raw_bind
        else:
            if addr.is_unspecified:
                host = "[::1]" if addr.version == 6 else "127.0.0.1"
            elif addr.version == 6:
                host = f"[{addr}]"
            else:
                host = str(addr)

    port = (env.get("API_PORT") or "").strip() or "8080"
    return f"{scheme}://{host}:{port}"


def build_headless_env(env: Mapping[str, str]) -> dict[str, str]:
    """Build the environment expected by ``clients.telegram_headless.load_config``."""
    resolved = dict(env)
    resolved["API_URL"] = derive_api_url(env)

    api_token = (env.get("API_TOKEN") or "").strip() or (env.get("H_MESH_API_TOKEN") or "").strip()
    if api_token:
        resolved["API_TOKEN"] = api_token

    allowed = (env.get("TELEGRAM_ALLOWED_CHAT_IDS") or "").strip() or (env.get("TELEGRAM_CHAT_ID") or "").strip()
    if allowed:
        resolved["TELEGRAM_ALLOWED_CHAT_IDS"] = allowed

    ca_cert = (env.get("API_CA_CERT") or "").strip()
    if ca_cert:
        resolved["API_CA_CERT"] = ca_cert

    return resolved


def main() -> None:
    require_daemon_identity()
    configure_logging()

    resolved = build_headless_env(os.environ)
    for key in ("API_URL", "API_TOKEN", "TELEGRAM_ALLOWED_CHAT_IDS", "API_CA_CERT"):
        if key in resolved:
            os.environ[key] = resolved[key]

    rc = headless_main([])
    if rc:
        sys.exit(rc)


if __name__ == "__main__":
    main()
