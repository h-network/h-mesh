"""Thin launcher for the API module's uvicorn server."""

import asyncio
import dataclasses
import logging
import os
import posixpath
import re
import signal
from collections.abc import Mapping
from urllib.parse import unquote

import uvicorn

from core.logging import configure_logging
from lib.device_pairing import (
    CertificateSnapshot,
    PairingControlServer,
    control_socket_path,
    snapshot_certificate,
    validate_origin,
)
from modules.api.server import ApiSettings, create_app

logger = logging.getLogger("api")
_WILDCARD_BINDS = frozenset({"", "0.0.0.0", "::", "[::]"})
_PORT_RE = re.compile(r"\A[1-9][0-9]{0,4}\Z")
_PAIR_UNAVAILABLE_BODY = b'{"detail":"pairing_unavailable"}'


def validate_internal_http_port(
    raw: str | None,
    *,
    api_port: int,
    web_bind_port: int | None = None,
) -> int | None:
    """Validate optional ``API_INTERNAL_HTTP_PORT`` (loopback-only ``127.0.0.1`` listener).

    Returns ``None`` when unset/empty. Rejects non-integer or out-of-range
    ports (must be ``1-65535``) and collisions with ``api_port`` or
    ``web_bind_port``.
    """
    if raw is None or raw == "":
        return None
    if not isinstance(raw, str) or not _PORT_RE.fullmatch(raw):
        raise ValueError("API_INTERNAL_HTTP_PORT must be an integer between 1 and 65535")
    port = int(raw, 10)
    if not (1 <= port <= 65535):
        raise ValueError("API_INTERNAL_HTTP_PORT must be an integer between 1 and 65535")
    if port == api_port:
        raise ValueError(f"API_INTERNAL_HTTP_PORT ({port}) must differ from API_PORT ({api_port})")
    if web_bind_port is not None and port == web_bind_port:
        raise ValueError(
            f"API_INTERNAL_HTTP_PORT ({port}) must differ from H_UI_WEB_BIND port ({web_bind_port})"
        )
    return port


def _configured_web_bind_port(environ: Mapping[str, str]) -> int | None:
    raw = environ.get("H_UI_WEB_BIND")
    if isinstance(raw, str) and raw:
        from services.web_hui import WebHuiConfigError, validate_web_bind

        try:
            _bind, _host, port = validate_web_bind(raw)
        except WebHuiConfigError:
            return None
        return port
    web_mode = environ.get("WEB_MODE")
    if isinstance(web_mode, str) and web_mode.strip().lower() == "hui":
        return 8787
    return None


def _norm_path(raw: str) -> str:
    return "/" + posixpath.normpath("/" + raw.lstrip("/")).lstrip("/").rstrip("/").lower()


def _is_pair_path(scope: Mapping[str, object]) -> bool:
    candidates: list[str] = []
    path = scope.get("path")
    if isinstance(path, str):
        candidates.append(path)
    raw_path = scope.get("raw_path")
    if isinstance(raw_path, (bytes, bytearray)):
        candidates.append(raw_path.decode("latin-1", errors="ignore"))

    root_path = scope.get("root_path")
    root_variants: list[str] = []
    if isinstance(root_path, str) and root_path:
        root_variants.append(root_path)
        norm_root = _norm_path(root_path)
        if norm_root != "/":
            root_variants.append(norm_root)

    expanded: list[str] = []
    for candidate in candidates:
        base = candidate.split("?", 1)[0]
        for variant in (base, unquote(base)):
            expanded.append(variant)
            norm_v = _norm_path(variant)
            expanded.append(norm_v)
            for rp in root_variants:
                if variant.startswith(rp):
                    stripped = variant[len(rp):]
                    if not stripped or stripped.startswith("/") or rp.endswith("/"):
                        expanded.append(stripped or "/")
                if norm_v.startswith(rp):
                    stripped_n = norm_v[len(rp):]
                    if not stripped_n or stripped_n.startswith("/") or rp.endswith("/"):
                        expanded.append(stripped_n or "/")

    for item in expanded:
        norm = _norm_path(item)
        if norm == "/api/v1/pair" or norm.startswith("/api/v1/pair/"):
            return True
    return False


class _InternalHttpApp:
    """ASGI wrapper for the internal loopback plain-HTTP listener.

    Forwards all API routes (with the same FastAPI app and auth, pinning
    ``scope["scheme"]`` to plain ``http``/``ws``) EXCEPT ``/api/v1/pair``,
    which stays strictly HTTPS-only and returns ``503 pairing_unavailable``
    on plain HTTP.
    """

    def __init__(self, app) -> None:
        self._app = app

    async def __call__(self, scope, receive, send) -> None:
        scope_type = scope.get("type")
        if scope_type == "http":
            if _is_pair_path(scope):
                await send({
                    "type": "http.response.start",
                    "status": 503,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(_PAIR_UNAVAILABLE_BODY)).encode("ascii")),
                    ],
                })
                await send({
                    "type": "http.response.body",
                    "body": _PAIR_UNAVAILABLE_BODY,
                    "more_body": False,
                })
                return
            forwarded_scope = dict(scope)
            forwarded_scope["scheme"] = "http"
            await self._app(forwarded_scope, receive, send)
            return
        if scope_type == "websocket":
            if _is_pair_path(scope):
                await send({"type": "websocket.close", "code": 1008})
                return
            forwarded_scope = dict(scope)
            forwarded_scope["scheme"] = "ws"
            await self._app(forwarded_scope, receive, send)
            return
        await self._app(scope, receive, send)


async def _serve_dual(primary: uvicorn.Server, internal: uvicorn.Server) -> None:
    """Run primary and loopback-only internal HTTP servers with coordinated shutdown."""
    primary.install_signal_handlers = lambda: None
    internal.install_signal_handlers = lambda: None

    loop = asyncio.get_running_loop()

    def _request_stop() -> None:
        primary.should_exit = True
        internal.should_exit = True

    installed_signals: list[int] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_stop)
            installed_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            pass

    t_primary = asyncio.create_task(primary.serve())
    t_internal = asyncio.create_task(internal.serve())
    try:
        done, pending = await asyncio.wait(
            {t_primary, t_internal}, return_when=asyncio.FIRST_COMPLETED
        )
        _request_stop()
        if pending:
            await asyncio.wait(pending)
        for task in (t_primary, t_internal):
            exc = task.exception()
            if exc is not None:
                raise exc
    finally:
        for sig in installed_signals:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):
                pass


def pairing_url(settings: ApiSettings) -> str | None:
    """The HTTPS origin a paired client should use, or None when the bind does not say (a wildcard,
    an IPv6 literal or anything that is not a DNS name or IPv4 address): the operator then names it."""
    if settings.api_bind in _WILDCARD_BINDS:
        return None
    try:
        return validate_origin(f"https://{settings.api_bind}:{settings.api_port}")
    except ValueError:
        return None


def main() -> None:
    # Before uvicorn.run: its own dictConfig sets disable_existing_loggers
    # False and never touches the root logger, so this threshold survives it.
    # ⚠ It does not reach uvicorn's own loggers -- those take their level from
    # uvicorn's `log_level` argument, not from root.
    configure_logging()
    settings = ApiSettings.from_env()
    settings.validate()
    try:
        internal_http_port = validate_internal_http_port(
            os.environ.get("API_INTERNAL_HTTP_PORT"),
            api_port=settings.api_port,
            web_bind_port=_configured_web_bind_port(os.environ),
        )
    except ValueError as exc:
        logger.error("refusing to start: %s", exc)
        raise SystemExit(2) from None
    kwargs = {}
    snapshot: CertificateSnapshot | None = None
    if settings.api_tls_cert and settings.api_tls_key:
        # One private copy of the certificate, made once: the hash a client pins and the certificate uvicorn
        # serves are the same bytes, whatever certbot does to the original in between. A certificate that
        # cannot be copied safely (unreadable, not a regular file, too large, not PEM) is NOT served from its
        # original path with pairing quietly off: the API refuses to start.
        try:
            snapshot = snapshot_certificate(settings.api_tls_cert)
        except ValueError as exc:
            logger.error("refusing to start: API_TLS_CERT is not usable: %s", exc)
            raise SystemExit(1) from None
        settings = dataclasses.replace(settings, api_tls_cert=str(snapshot.path))
        kwargs["ssl_certfile"] = settings.api_tls_cert
        kwargs["ssl_keyfile"] = settings.api_tls_key
    control = None
    try:
        app = create_app(settings=settings)
        pairing = app.state.pairing
        if snapshot is not None and pairing.cert_sha256 != snapshot.sha256:
            # Pairing is only ever on for the validated snapshot: anything else is a bug, never a fallback.
            logger.error("refusing to start: the pairing certificate hash differs from the served snapshot")
            raise SystemExit(1)
        if snapshot is None and pairing.enabled:
            logger.error("refusing to start: pairing is on without a validated certificate snapshot")
            raise SystemExit(1)
        if pairing.enabled:
            # Never a secret: the origin and the certificate hash a client pins are public.
            origin = pairing_url(settings) or f"https://<host>:{settings.api_port}"
            print(f"api: serving {origin} (device pairing on; certificate sha256 {pairing.cert_sha256})", flush=True)
            control = PairingControlServer(pairing, control_socket_path(settings.tenant), default_url=pairing_url(settings))
            try:
                control.start()
            except (OSError, RuntimeError) as exc:
                logger.error("pairing control socket not started: %s", exc)
                control = None
        if internal_http_port is None:
            uvicorn.run(app, host=settings.api_bind, port=settings.api_port, **kwargs)
        else:
            print(
                f"api: internal loopback HTTP listener on http://127.0.0.1:{internal_http_port} "
                "(/api/v1/pair disabled)",
                flush=True,
            )
            primary_cfg = uvicorn.Config(app, host=settings.api_bind, port=settings.api_port, **kwargs)
            internal_cfg = uvicorn.Config(
                _InternalHttpApp(app),
                host="127.0.0.1",
                port=internal_http_port,
                lifespan="off",
                proxy_headers=False,
            )
            asyncio.run(_serve_dual(uvicorn.Server(primary_cfg), uvicorn.Server(internal_cfg)))
    finally:
        if control is not None:
            control.shutdown()
        if snapshot is not None:
            snapshot.cleanup()


if __name__ == "__main__":
    main()
