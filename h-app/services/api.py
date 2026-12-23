"""Thin launcher for the API module's uvicorn server."""

import logging

import uvicorn

from core.logging import configure_logging
from lib.device_pairing import PairingControlServer, control_socket_path, validate_origin
from modules.api.server import ApiSettings, create_app

logger = logging.getLogger("api")
_WILDCARD_BINDS = frozenset({"", "0.0.0.0", "::", "[::]"})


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
    kwargs = {}
    if settings.api_tls_cert and settings.api_tls_key:
        kwargs["ssl_certfile"] = settings.api_tls_cert
        kwargs["ssl_keyfile"] = settings.api_tls_key
    app = create_app(settings=settings)
    control = None
    pairing = app.state.pairing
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
    try:
        uvicorn.run(app, host=settings.api_bind, port=settings.api_port, **kwargs)
    finally:
        if control is not None:
            control.shutdown()


if __name__ == "__main__":
    main()
