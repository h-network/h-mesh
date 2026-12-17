"""Named local model providers for a tenant: one resolver, one runtime store.

A provider is a NAME bound per agent in Redis (``provider`` resource) and an
address that lives *outside* Redis, so an agent cannot read or redirect it.
Two places hold the address:

* the base config -- ``PROVIDER_<UPPER>_URL|_TOKEN|_MODEL|_SMALL_MODEL`` in the
  daemon's ``os.environ``, else the tenant's persisted ``env`` file
  (``services.tenant_config``), which callers whose shell carries no
  ``PROVIDER_*`` variables (``h-mesh-office providers``) still see;
* ``<state_dir>/<tenant>/providers.json`` -- changes made at runtime by the
  lead (``provider-add`` / ``provider-rm``). Every consumer re-reads it on each
  lookup, so a change is live without restarting any daemon.

Resolution of a name, first match wins:

1. ``providers.json["providers"]`` -- a runtime add or update.
2. ``providers.json["removed"]`` -- a runtime removal; hides an inherited
   provider even though the daemon's environment still carries it.
3. ``os.environ``, then the tenant ``env`` file.

Tokens are stored here, never printed: :func:`list_providers` reports only
``has_token``. An unreadable ``providers.json`` raises
:class:`ProviderConfigError` instead of reading as empty, because an empty read
would un-hide a removed provider; callers treat it as "no provider" (fail
closed).
"""

import argparse
import fcntl
import ipaddress
import json
import os
import re
import sys
import tempfile
import threading
from collections.abc import Sequence
from pathlib import Path
from urllib.parse import urlsplit

from core.config import state_dir
from core.keys import prefix
from services.tenant_config import read_tenant_env

_LOCK = threading.Lock()
_NAME_RE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_FIELDS = ("url", "model", "small_model", "token")


class ProviderConfigError(ValueError):
    """The runtime provider store cannot be trusted or written."""


def normalize_name(name: str) -> str:
    return (name or "").strip().lower()


def env_key(name: str) -> str:
    """The ``PROVIDER_<UPPER>`` prefix for a provider name."""
    return "PROVIDER_" + normalize_name(name).upper().replace("-", "_")


def validate_name(name: str) -> str:
    slug = normalize_name(name)
    # Same rule `hire --provider` applies (core.keys segment: no all-digit or
    # reserved names), so a provider can always be bound to an agent.
    try:
        if not _NAME_RE.fullmatch(slug):
            raise KeyError(slug)
        prefix("check", "check", agent=slug, resource="provider")
    except KeyError:
        raise ProviderConfigError(
            "invalid provider name: lowercase alphanumeric/hyphens, 1-63 chars, starting and "
            "ending with a letter or digit, not all digits, not a reserved word"
        ) from None
    return slug


_HOST_RE = re.compile(r"(?:[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?)(?:\.[A-Za-z0-9_](?:[A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?)*")


def normalize_url(raw) -> str:
    """The endpoint base URL, or ProviderConfigError.

    ``http(s)://host[:port][/path]`` with a trailing ``/`` and ``/v1`` removed.
    Refused: blank or slash-only, whitespace or control characters, userinfo,
    query, fragment, an invalid port, a malformed host. Errors never carry the
    input: it may hold a credential.
    """
    if not isinstance(raw, str):
        raise ProviderConfigError("the endpoint URL is not text")
    url = raw.strip()
    if not url or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in url):
        raise ProviderConfigError("the endpoint URL is blank or contains whitespace or control characters")
    url = url.rstrip("/")
    if url.endswith("/v1"):
        url = url[:-3].rstrip("/")
    try:
        parts = urlsplit(url)
        host = parts.hostname
        parts.port  # noqa: B018 -- raises ValueError for a non-numeric or out-of-range port
    except ValueError:
        raise ProviderConfigError("the endpoint URL is malformed (host or port)") from None
    if parts.scheme not in ("http", "https") or not host:
        raise ProviderConfigError("the endpoint URL must be http:// or https:// with a host")
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise ProviderConfigError("the endpoint URL must not contain credentials (user:pass@)")
    if parts.query or parts.fragment or "?" in url or "#" in url:
        raise ProviderConfigError("the endpoint URL must not contain a query or fragment")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        if not _HOST_RE.fullmatch(host):
            raise ProviderConfigError("the endpoint URL has a malformed host") from None
    return url


def store_path(tenant: str) -> Path:
    return state_dir() / tenant / "providers.json"


def _load(tenant: str) -> dict:
    path = store_path(tenant)
    try:
        raw = path.read_text()
    except FileNotFoundError:
        return {"providers": {}, "removed": []}
    except OSError as exc:
        raise ProviderConfigError(f"cannot read {path}: {exc}") from exc
    try:
        data = json.loads(raw)
        providers = data["providers"]
        removed = data["removed"]
        if not isinstance(providers, dict) or not isinstance(removed, list):
            raise TypeError
        for entry in providers.values():
            if not isinstance(entry, dict) or not isinstance(entry.get("url"), str):
                raise TypeError
            for field in ("model", "small_model", "token"):
                if field in entry and not isinstance(entry[field], str):
                    raise TypeError
    except (ValueError, KeyError, TypeError):
        raise ProviderConfigError(f"{path} is unreadable; fix or delete it") from None
    return {"providers": providers, "removed": [str(n) for n in removed]}


def _save(tenant: str, data: dict) -> None:
    """Atomic replace; the temp file is 0600 from creation, before any secret lands."""
    path = store_path(tenant)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix="providers.", suffix=".tmp", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w") as handle:
            json.dump(data, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


class _Locked:
    """Serialize writers across threads (mutex) and processes (lockf)."""

    def __init__(self, tenant: str):
        self.tenant = tenant

    def __enter__(self):
        _LOCK.acquire()
        try:
            lock = store_path(self.tenant).with_name("providers.lock")
            lock.parent.mkdir(parents=True, exist_ok=True)
            self._file = os.fdopen(os.open(lock, os.O_RDWR | os.O_CREAT, 0o600), "r+")
            os.fchmod(self._file.fileno(), 0o600)
            fcntl.lockf(self._file, fcntl.LOCK_EX)
        except BaseException:
            _LOCK.release()
            raise
        return self

    def __exit__(self, *exc):
        try:
            fcntl.lockf(self._file, fcntl.LOCK_UN)
            self._file.close()
        finally:
            _LOCK.release()


def _entry(url: str, model, small_model, token) -> dict:
    entry = {"url": url}
    if model:
        entry["model"] = model
    if small_model:
        entry["small_model"] = small_model
    if token:
        entry["token"] = token
    return entry


def _base_names(tenant: str) -> set[str]:
    """Names with a ``PROVIDER_<UPPER>_URL`` in the environment or tenant env."""
    names: set[str] = set()
    for source in (read_tenant_env(tenant), os.environ):
        for key, value in source.items():
            if key.startswith("PROVIDER_") and key.endswith("_URL") and str(value).strip():
                names.add(key[len("PROVIDER_"):-len("_URL")].lower().replace("_", "-"))
    return names


def _checked_url(raw, name: str) -> str:
    try:
        return normalize_url(raw)
    except ProviderConfigError as exc:
        raise ProviderConfigError(f"provider {normalize_name(name)!r}: {exc}") from None


def _base_provider(tenant: str, name: str) -> dict | None:
    prefix = env_key(name)
    for source in (os.environ, read_tenant_env(tenant)):
        url = (source.get(f"{prefix}_URL") or "").strip()
        if url:
            return {
                "name": normalize_name(name),
                "url": _checked_url(url, name),
                "token": source.get(f"{prefix}_TOKEN") or None,
                "model": source.get(f"{prefix}_MODEL") or None,
                "small_model": source.get(f"{prefix}_SMALL_MODEL") or None,
            }
    return None


def resolve_provider(tenant: str, name: str) -> dict | None:
    """The provider's ``name/url/token/model/small_model``, or None if absent."""
    slug = normalize_name(name)
    if not slug:
        return None
    data = _load(tenant)
    entry = data["providers"].get(slug)
    if entry is not None:
        return {
            "name": slug,
            "url": _checked_url(entry["url"], slug),
            "token": entry.get("token") or None,
            "model": entry.get("model") or None,
            "small_model": entry.get("small_model") or None,
        }
    if slug in data["removed"]:
        return None
    return _base_provider(tenant, slug)


def list_providers(tenant: str) -> list[dict]:
    """Every configured provider, sorted by name. Never carries a token value."""
    data = _load(tenant)
    names = (_base_names(tenant) - set(data["removed"])) | set(data["providers"])
    out = []
    for name in sorted(names):
        try:
            found = resolve_provider(tenant, name)
        except ProviderConfigError:
            # Listed, never echoed: the stored value may carry a credential.
            out.append({"name": name, "url": "(invalid)", "model": None,
                        "small_model": None, "has_token": False})
            continue
        if found is None:
            continue
        out.append({
            "name": name,
            "url": found["url"],
            "model": found["model"],
            "small_model": found["small_model"],
            "has_token": bool(found["token"]),
        })
    return out


def add_provider(
    tenant: str, name: str, url: str, model: str,
    small_model: str | None = None, token: str | None = None,
) -> bool:
    """Add or replace a runtime provider. Returns True if it already existed."""
    slug = validate_name(name)
    url = normalize_url(url)
    with _Locked(tenant):
        data = _load(tenant)
        existed = slug in {p["name"] for p in list_providers(tenant)}
        data["providers"][slug] = _entry(url, model, small_model, token)
        data["removed"] = [n for n in data["removed"] if n != slug]
        _save(tenant, data)
    return existed


def remove_provider(tenant: str, name: str) -> None:
    """Remove a provider, hiding an inherited one. KeyError if none is configured."""
    slug = normalize_name(name)
    with _Locked(tenant):
        data = _load(tenant)
        if slug not in {p["name"] for p in list_providers(tenant)}:
            raise KeyError(slug)
        data["providers"].pop(slug, None)
        # Always tombstone: a daemon started earlier may still hold
        # PROVIDER_<NAME>_URL that this caller's environment cannot see.
        if slug not in data["removed"]:
            data["removed"].append(slug)
        _save(tenant, data)


def clear_override(tenant: str, name: str) -> None:
    """Drop only NAME's runtime override and tombstone; other entries stay."""
    slug = normalize_name(name)
    with _Locked(tenant):
        if not store_path(tenant).exists():
            return
        data = _load(tenant)
        data["providers"].pop(slug, None)
        data["removed"] = [n for n in data["removed"] if n != slug]
        _save(tenant, data)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lib.provider_config")
    sub = parser.add_subparsers(dest="command", required=True)
    clear = sub.add_parser(
        "clear-override",
        help="drop the runtime override/tombstone for one provider, leaving the others",
    )
    clear.add_argument("tenant")
    clear.add_argument("name")
    args = parser.parse_args(argv)
    try:
        clear_override(args.tenant, args.name)
    except (ProviderConfigError, OSError) as exc:
        print(f"provider_config: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
