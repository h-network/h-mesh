"""Headless port: one ``h-agent run`` per delivered Message."""

_DELIVERY_EXPORTS = {"deliver_headless", "main"}


def __getattr__(name: str):
    """Load delivery code lazily, like the other port packages."""
    if name not in _DELIVERY_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from . import port

    return getattr(port, name)


__all__ = ["deliver_headless", "main"]
