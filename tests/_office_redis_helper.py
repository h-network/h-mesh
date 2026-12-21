"""Shared isolated real-Redis helpers for Office CLI, board, doc, and inter-office tests."""

from __future__ import annotations

from collections import defaultdict
from contextlib import contextmanager
import json
import os
import sys
from pathlib import Path
from typing import Iterator

import redis

H_APP = Path(__file__).resolve().parents[1] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix

DEFAULT_POD = "acme"
DEFAULT_TENANT = "hq"


def connect_test_redis() -> redis.Redis:
    """Connect to the isolated test Redis configured via REDIS_URL."""
    r = redis.Redis.from_url(os.environ["REDIS_URL"])
    r.ping()
    return r


def cleanup_office_keys(r: redis.Redis, pod: str, tenant: str) -> None:
    """Delete every key under (pod, tenant) without calling flushdb()."""
    pattern = f"{prefix(pod, tenant)}:*"
    keys = list(r.scan_iter(match=pattern))
    if keys:
        r.delete(*keys)


class OfficeRedis:
    """Real isolated Redis connection scoped to one unique (pod, tenant) namespace."""

    def __init__(self, r: redis.Redis, pod: str, tenant: str):
        self.r = r
        self.pod = pod
        self.tenant = tenant

    def key(self, *parts: str, agent: str | None = None, resource: str | None = None) -> str:
        if parts:
            if len(parts) == 1:
                return prefix(self.pod, self.tenant, resource=parts[0])
            if len(parts) == 2:
                return prefix(self.pod, self.tenant, parts[0], parts[1])
            raise ValueError(f"unexpected key parts: {parts!r}")
        return prefix(self.pod, self.tenant, agent=agent, resource=resource)

    def seed_registry(self, registry: dict[str, str]) -> None:
        if registry:
            self.r.hset(self.key("registry"), mapping=registry)

    def set_lead(self, agent: str) -> None:
        self.r.set(self.key("lead"), agent)

    def cleanup(self) -> None:
        cleanup_office_keys(self.r, self.pod, self.tenant)


@contextmanager
def isolated_office_redis(
    *,
    pod: str = DEFAULT_POD,
    tenant_prefix: str = "hq",
    registry: dict[str, str] | None = None,
    lead: str | None = None,
) -> Iterator[OfficeRedis]:
    r = connect_test_redis()
    tenant = f"{tenant_prefix}-{os.urandom(6).hex()}"
    ctx = OfficeRedis(r, pod, tenant)
    try:
        if registry:
            ctx.seed_registry(registry)
        if lead is not None:
            ctx.set_lead(lead)
        yield ctx
    finally:
        try:
            ctx.cleanup()
        finally:
            r.close()


def decode_bytes(value: bytes | str | None) -> str | None:
    if value is None:
        return None
    return value.decode("utf-8") if isinstance(value, bytes) else value


def get_str(r: redis.Redis, key: str) -> str | None:
    return decode_bytes(r.get(key))


def lrange_str(r: redis.Redis, key: str) -> list[str]:
    return [item.decode("utf-8") if isinstance(item, bytes) else item for item in r.lrange(key, 0, -1)]


def lrange_json(r: redis.Redis, key: str) -> list[dict]:
    return [json.loads(item) for item in r.lrange(key, 0, -1)]


def hget_str(r: redis.Redis, key: str, field: str) -> str | None:
    return decode_bytes(r.hget(key, field))


def hgetall_str(r: redis.Redis, key: str) -> dict[str, str]:
    return {
        (k.decode("utf-8") if isinstance(k, bytes) else k): (v.decode("utf-8") if isinstance(v, bytes) else v)
        for k, v in r.hgetall(key).items()
    }


class LegacyFakeRedis:
    """Minimal Lua-free, list-free compatibility shim for untouched external tests.

    Wave 2B tests do NOT use this class; it remains re-exported solely so
    unmodified suites outside Wave 2B (`test_audit`, `test_office_providers`,
    `test_office_shell_mangle`, `test_office_link_verify`, `test_office_by_name`,
    `test_office_tls`) keep passing until they are migrated.
    """

    def __init__(self, *, registry=None, pod: str = DEFAULT_POD, tenant: str = DEFAULT_TENANT):
        self.values: dict[str, object] = {}
        self.hashes: dict[str, dict] = defaultdict(dict)
        self.streams: dict[str, list] = defaultdict(list)
        registry_key = prefix(pod, tenant, resource="registry")
        for agent, pt in (registry or {}).items():
            self.hashes[registry_key][agent] = pt

    def hkeys(self, key):
        return list(self.hashes[key].keys())

    def hexists(self, key, field):
        return field in self.hashes[key]

    def hget(self, key, field):
        return self.hashes[key].get(field)

    def hgetall(self, key):
        return dict(self.hashes[key])

    def hset(self, key, field=None, value=None, mapping=None):
        if mapping:
            self.hashes[key].update(mapping)
            return len(mapping)
        self.hashes[key][field] = value
        return 1

    def hdel(self, key, *fields):
        count = 0
        for field in fields:
            if field in self.hashes[key]:
                del self.hashes[key][field]
                count += 1
        return count

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, ex=None, nx=False):
        if nx and key in self.values:
            return None
        self.values[key] = value
        return True

    def xrange(self, key, min="-", max="+"):
        return list(self.streams[key])
