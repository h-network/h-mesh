"""Named remote OpenShell clusters: the registry, its strict validation and the redacted public view.

An office can run `openshell` agents on more than one OpenShell gateway (a "cluster"): the optional env-backed
default (``OPENSHELL_GATEWAY_*``) plus up to :data:`MAX_CLUSTERS` named ones kept in the Redis hash
``<pod>:<tenant>:openshell.clusters`` (field = cluster name, value = a JSON record). An agent is bound to one by
``<pod>:<tenant>:<agent>:openshell.cluster`` (absent = the env default).

Invariants this module owns (fail closed, on write AND on read):

* **No secret is ever stored in Redis.** A record holds host *paths* to the TLS files and the *name* of an
  environment variable that carries a bearer token; the value is read from the host process environment at
  connect time and is never returned by any view.
* **A non-loopback endpoint requires TLS** (``tls_ca``; ``tls_cert`` and ``tls_key`` only together). Plaintext
  gRPC is allowed for the literal loopback hosts only.
* **TLS files are checked at the moment they are used**: absolute, no symlink anywhere on the path, a regular
  file (opened ``O_NOFOLLOW | O_NONBLOCK`` through a directory-fd chain, so a FIFO or a swapped symlink is refused,
  never read), and a private key with no group/other permission bits.
* **One bad row never breaks its siblings**: :func:`read_all` reports each row on its own.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone

from core.keys import prefix, validate_segment
from core.registry import member_types

CLUSTERS_RESOURCE = "openshell.clusters"
BINDING_RESOURCE = "openshell.cluster"
DEFAULT_CLUSTER = "default"
MAX_CLUSTERS = 32

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
TOKEN_ENV_RE = re.compile(r"OPENSHELL_CLUSTER_TOKEN_[A-Z0-9_]+")
_HOSTNAME_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?")
_PATH_FIELDS = ("tls_ca", "tls_cert", "tls_key")
_RECORD_KEYS = frozenset(
    {"endpoint", "tls_ca", "tls_cert", "tls_key", "bearer_token_env", "image", "policy_json", "description", "created_at"}
)
_WRITABLE_KEYS = _RECORD_KEYS - {"created_at"}
MAX_PATH = 4096
MAX_IMAGE = 512
MAX_POLICY_JSON = 16 * 1024
MAX_DESCRIPTION = 200
MAX_RECORD_BYTES = 64 * 1024

_ADD_LUA = """
-- openshell cluster add v1. KEYS: 1 clusters hash. ARGV: 1 name, 2 record json, 3 max clusters.
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then return 'exists' end
if redis.call('HLEN', KEYS[1]) >= tonumber(ARGV[3]) then return 'limit' end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 'ok'
"""

# One script, so no StartAgent can bind an agent to the cluster between the check and the delete (the headless
# membership script checks the cluster exists in the same atomic step that publishes the binding).
_REMOVE_LUA = """
-- openshell cluster remove v1
-- KEYS: 1 clusters hash, 2 registry. ARGV: 1 name, 2 agent key prefix, 3 binding key suffix.
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then return 'unknown' end
local agents = redis.call('HGETALL', KEYS[2])
for i = 1, #agents, 2 do
    if agents[i + 1] == 'openshell' then
        if redis.call('GET', ARGV[2] .. agents[i] .. ARGV[3]) == ARGV[1] then
            return 'in_use'
        end
    end
end
redis.call('HDEL', KEYS[1], ARGV[1])
return 'ok'
"""


class ClusterError(ValueError):
    """A cluster that cannot be used. `code`: ``invalid``, ``exists``, ``limit``, ``unknown``, ``in_use``, ``corrupt``."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


@dataclass(frozen=True)
class ClusterConfig:
    name: str
    endpoint: str  # normalized `host:port`
    tls_ca: str | None = None
    tls_cert: str | None = None
    tls_key: str | None = None
    bearer_token_env: str | None = None
    image: str | None = None
    policy_json: str | None = None
    description: str | None = None

    @property
    def loopback(self) -> bool:
        return split_endpoint(self.endpoint)[0] in LOOPBACK_HOSTS

    @property
    def tls_mode(self) -> str:
        if self.tls_cert and self.tls_key:
            return "mtls"
        if self.tls_ca or self.tls_cert or self.tls_key:
            return "tls"
        return "plaintext-loopback"

    @property
    def policy(self) -> dict[str, object]:
        """The validated sandbox-policy kwargs (empty when none is configured)."""
        return _parse_policy(self.policy_json)


@dataclass(frozen=True)
class ClusterEntry:
    """One stored row, read on its own: either a usable `config` or the `error` that made it unusable."""

    name: str
    config: ClusterConfig | None
    error: str | None = None


# --- field validation -------------------------------------------------------------------------------------------

def _utf8(value: str) -> bool:
    try:
        value.encode("utf-8")
    except UnicodeError:
        return False
    return True


def _printable(value: str) -> bool:
    return all(32 <= ord(c) < 127 for c in value)


def split_endpoint(endpoint: str) -> tuple[str, int]:
    """`(host, port)` of a normalized `host:port` (IPv6 hosts without brackets)."""
    host, _, port = endpoint.rpartition(":")
    return host.strip("[]").lower(), int(port)


def normalize_endpoint(raw: object) -> str:
    """Validate and canonicalize a bare `host:port` (what the gRPC SDK dials), or raise ClusterError.

    Refused: whitespace or control characters, userinfo, a path, query or fragment, any URL scheme (the SDK needs bare host:port),
    a missing or out-of-range port, a host that is neither a hostname nor an IP literal.
    """
    if not isinstance(raw, str) or not raw:
        raise ClusterError("invalid", "endpoint must be a non-empty string")
    if len(raw) > 300 or not _printable(raw) or any(c.isspace() for c in raw):
        raise ClusterError("invalid", "endpoint must be printable text without whitespace")
    text = raw
    if "://" in text:
        raise ClusterError(
            "invalid", "endpoint must be bare host:port (e.g. 10.0.0.5:17670): the gRPC SDK cannot resolve an http:// or https:// scheme",
        )
    if any(c in text for c in "@/?#\\"):
        raise ClusterError("invalid", "endpoint must be host:port: no userinfo, path, query or fragment")
    host, sep, port = text.rpartition(":")
    if not sep or not port.isascii() or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ClusterError("invalid", "endpoint needs a port from 1 to 65535")
    if host.startswith("[") and host.endswith("]"):
        try:
            address = ipaddress.IPv6Address(host[1:-1])
        except ValueError:
            raise ClusterError("invalid", "endpoint has an invalid IPv6 address") from None
        return f"[{address.compressed}]:{int(port)}"
    if ":" in host or not _HOSTNAME_RE.fullmatch(host):
        raise ClusterError("invalid", "endpoint host must be a hostname, an IPv4 address or a bracketed IPv6 address")
    if host.replace(".", "").isdigit():
        try:
            ipaddress.IPv4Address(host)
        except ValueError:
            raise ClusterError("invalid", "endpoint has an invalid IPv4 address") from None
    return f"{host.lower()}:{int(port)}"


def _path(field: str, value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ClusterError("invalid", f"{field} must be a non-empty absolute path")
    if len(value) > MAX_PATH or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ClusterError("invalid", f"{field} must be a path without control characters")
    try:
        value.encode("utf-8")
    except UnicodeError:  # a lone surrogate (JSON "\ud800") has no file-system spelling
        raise ClusterError("invalid", f"{field} must be valid UTF-8 text") from None
    if not os.path.isabs(value) or os.path.normpath(value) != value or value == "/":
        raise ClusterError("invalid", f"{field} must be an absolute, normalized path to a file")
    return value


def _parse_policy(raw: str | None) -> dict[str, object]:
    from modules.openshell.reconciler import parse_policy_json  # lazy: pulls in the OpenShell SDK

    try:
        return parse_policy_json(raw)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ClusterError("invalid", f"policy_json: {exc}") from None


def parse_record(name: str, data: object) -> ClusterConfig:
    """Validate one cluster record (structure only, no filesystem access). Raises :class:`ClusterError`."""
    try:
        validate_segment(name)
    except KeyError:
        raise ClusterError("invalid", "name must be a lowercase name (letters, digits, hyphens; not all digits)") from None
    if name == DEFAULT_CLUSTER:
        raise ClusterError("invalid", f"{DEFAULT_CLUSTER!r} is the env-backed gateway and cannot be a registered name")
    if not isinstance(data, Mapping):
        raise ClusterError("invalid", "a cluster is an object")
    unknown = sorted(set(data) - _RECORD_KEYS)
    if unknown:
        raise ClusterError("invalid", f"unknown field {unknown[0]!r}")
    if "endpoint" not in data:
        raise ClusterError("invalid", "endpoint is required")
    values: dict[str, object] = {"name": name, "endpoint": normalize_endpoint(data["endpoint"])}
    for field in _PATH_FIELDS:
        if data.get(field) is not None:
            values[field] = _path(field, data[field])
    if (values.get("tls_cert") is None) != (values.get("tls_key") is None):
        raise ClusterError("invalid", "tls_cert and tls_key must be set together (mTLS), or neither")
    token_env = data.get("bearer_token_env")
    if token_env is not None:
        if not isinstance(token_env, str) or len(token_env) > 128 or not TOKEN_ENV_RE.fullmatch(token_env):
            raise ClusterError("invalid", "bearer_token_env must be the NAME of an env var matching OPENSHELL_CLUSTER_TOKEN_[A-Z0-9_]+")
        values["bearer_token_env"] = token_env
    image = data.get("image")
    if image is not None:
        if not isinstance(image, str) or not image or len(image) > MAX_IMAGE or not _printable(image) or any(c.isspace() for c in image):
            raise ClusterError("invalid", "image must be a printable image reference without whitespace")
        values["image"] = image
    policy = data.get("policy_json")
    if policy is not None:
        if (
            not isinstance(policy, str) or len(policy) > MAX_POLICY_JSON
            or any(ord(c) < 32 and c not in "\n\r\t" for c in policy) or not _utf8(policy)
        ):
            raise ClusterError("invalid", "policy_json must be a JSON object given as a string of valid UTF-8 text")
        _parse_policy(policy)
        values["policy_json"] = policy
    description = data.get("description")
    if description is not None:
        if not isinstance(description, str) or len(description) > MAX_DESCRIPTION or not _printable(description):
            raise ClusterError("invalid", f"description must be printable ASCII of at most {MAX_DESCRIPTION} characters")
        values["description"] = description
    config = ClusterConfig(**values)
    if not config.loopback and not config.tls_ca:
        raise ClusterError("invalid", "a non-loopback endpoint requires TLS: set tls_ca (and tls_cert + tls_key for mTLS)")
    return config


# --- the TLS files, at the moment of use -----------------------------------------------------------------------

def check_file(field: str, path: str, *, private: bool = False) -> None:
    """Refuse anything but a plain regular file reached without following a symlink; a private key must be 0600-ish.

    Opens `/` and then each component with ``O_NOFOLLOW`` relative to the previous directory fd (so a symlink
    anywhere on the path, or one swapped in while this runs, is an error rather than followed), and the file
    itself ``O_NOFOLLOW | O_NONBLOCK`` (a FIFO is opened without blocking and then refused by ``fstat``).
    """
    path = _path(field, path)
    flags = os.O_RDONLY | os.O_CLOEXEC
    fd = os.open("/", flags | os.O_DIRECTORY)
    try:
        *directories, leaf = path.split("/")[1:]
        for part in directories:
            child = os.open(part, flags | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        file_fd = os.open(leaf, flags | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    except (OSError, UnicodeError, ValueError) as exc:
        reason = exc.strerror if isinstance(exc, OSError) and exc.strerror else "error"
        raise ClusterError("invalid", f"{field} is not readable without following a symlink ({reason})") from None
    finally:
        os.close(fd)
    try:
        info = os.fstat(file_fd)
    finally:
        os.close(file_fd)
    if not stat.S_ISREG(info.st_mode):
        raise ClusterError("invalid", f"{field} must be a regular file")
    if private and info.st_mode & 0o077:
        raise ClusterError("invalid", f"{field} must not be readable by group or others (chmod 600)")


def verify_files(config: ClusterConfig) -> None:
    """Check every configured TLS file now. Raises :class:`ClusterError` (``invalid``)."""
    for field in _PATH_FIELDS:
        value = getattr(config, field)
        if value is not None:
            check_file(field, value, private=(field == "tls_key"))


def gateway_config(name: str, endpoint: object, environ: Mapping[str, str] | None = None) -> ClusterConfig:
    """The env-backed gateway as a ClusterConfig, under exactly the rules of a registered cluster.

    `endpoint` is bare `host:port`; the TLS files come from ``OPENSHELL_GATEWAY_TLS_CA`` / ``_CERT`` / ``_KEY``
    (an empty value is unset). Plaintext is for literal loopback only, anything else needs the CA, and the client
    pair comes together. The files themselves are checked by :func:`verify_files`. Raises :class:`ClusterError`.
    """
    env = environ if environ is not None else os.environ
    values: dict[str, object] = {"name": name, "endpoint": normalize_endpoint(endpoint)}
    for field, variable in zip(_PATH_FIELDS, ("CA", "CERT", "KEY")):
        raw = (env.get(f"OPENSHELL_GATEWAY_TLS_{variable}") or "").strip()
        if raw:
            values[field] = _path(f"OPENSHELL_GATEWAY_TLS_{variable}", raw)
    if (values.get("tls_cert") is None) != (values.get("tls_key") is None):
        raise ClusterError("invalid", "OPENSHELL_GATEWAY_TLS_CERT and OPENSHELL_GATEWAY_TLS_KEY must be set together (mTLS), or neither")
    config = ClusterConfig(**values)
    if not config.loopback and not config.tls_ca:
        raise ClusterError("invalid", "a non-loopback OPENSHELL_GATEWAY_ENDPOINT requires TLS: set OPENSHELL_GATEWAY_TLS_CA (and _CERT + _KEY for mTLS)")
    return config


def default_config(environ: Mapping[str, str] | None = None) -> ClusterConfig | None:
    """The env-backed `default` gateway, or None when `OPENSHELL_GATEWAY_ENDPOINT` is not set. ClusterError if unusable."""
    env = environ if environ is not None else os.environ
    raw = (env.get("OPENSHELL_GATEWAY_ENDPOINT") or "").strip()
    return gateway_config(DEFAULT_CLUSTER, raw, env) if raw else None


def bearer_token(config: ClusterConfig, environ: Mapping[str, str] | None = None) -> str | None:
    """The bearer token from the host environment, or None when none is configured. Never stored or returned.

    A configured variable that is unset or empty is an error: connecting without the credential the operator
    asked for would be a silent downgrade."""
    if config.bearer_token_env is None:
        return None
    value = (environ if environ is not None else os.environ).get(config.bearer_token_env, "")
    if not value.strip():
        raise ClusterError("invalid", f"bearer token variable {config.bearer_token_env} is not set on this host")
    return value


# --- Redis ------------------------------------------------------------------------------------------------------

def clusters_key(pod: str, tenant: str) -> str:
    return prefix(pod, tenant, resource=CLUSTERS_RESOURCE)


def binding_key(pod: str, tenant: str, agent: str) -> str:
    return prefix(pod, tenant, agent=agent, resource=BINDING_RESOURCE)


def _text(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return value if isinstance(value, str) else None


def _stored(name: str, raw: object) -> ClusterConfig:
    text = _text(raw)
    if text is None or len(text) > MAX_RECORD_BYTES:
        raise ClusterError("corrupt", "the stored record is unreadable")
    try:
        data = json.loads(text)
    except (ValueError, RecursionError):
        raise ClusterError("corrupt", "the stored record is not valid JSON") from None
    try:
        return parse_record(name, data)
    except ClusterError as exc:
        raise ClusterError("corrupt", f"the stored record is invalid: {exc}") from None


def add_cluster(
    r, pod: str, tenant: str, name: str, fields: Mapping[str, object], *, check_files: bool = True,
) -> ClusterConfig:
    """Validate and register a cluster. ``invalid``, ``exists`` (name taken) or ``limit`` (32 registered) on refusal."""
    if not isinstance(fields, Mapping):
        raise ClusterError("invalid", "a cluster is an object")
    unknown = sorted(set(fields) - _WRITABLE_KEYS)
    if unknown:
        raise ClusterError("invalid", f"unknown field {unknown[0]!r}")
    config = parse_record(name, fields)
    if check_files:
        verify_files(config)
    record = {key: getattr(config, key) for key in sorted(_WRITABLE_KEYS) if getattr(config, key) is not None}
    record["created_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    outcome = _text(r.eval(
        _ADD_LUA, 1, clusters_key(pod, tenant), name, json.dumps(record, separators=(",", ":"), sort_keys=True), str(MAX_CLUSTERS),
    ))
    if outcome == "exists":
        raise ClusterError("exists", f"cluster {name!r} already exists")
    if outcome == "limit":
        raise ClusterError("limit", f"at most {MAX_CLUSTERS} clusters can be registered")
    return config


def remove_cluster(r, pod: str, tenant: str, name: str) -> None:
    """Delete a cluster, unless an enrolled agent is bound to it (``in_use``) or it is unknown (``unknown``).

    Works on a corrupt row too, so an operator can clear it. The agent check and the delete are one atomic step."""
    outcome = _text(r.eval(
        _REMOVE_LUA, 2, clusters_key(pod, tenant), prefix(pod, tenant, resource="registry"),
        name, prefix(pod, tenant) + ":agent:", ":" + BINDING_RESOURCE,
    ))
    if outcome == "unknown":
        raise ClusterError("unknown", f"unknown cluster {name!r}")
    if outcome == "in_use":
        raise ClusterError("in_use", f"cluster {name!r} still has enrolled agents bound to it")


def read_all(r, pod: str, tenant: str) -> list[ClusterEntry]:
    """Every registered row, each judged on its own, sorted by name. A corrupt row is an entry with an `error`."""
    entries = []
    for raw_name, raw in (r.hgetall(clusters_key(pod, tenant)) or {}).items():
        name = _text(raw_name)
        if name is None:
            entries.append(ClusterEntry(name="(unreadable name)", config=None, error="the cluster name is unreadable"))
            continue
        try:
            entries.append(ClusterEntry(name=name, config=_stored(name, raw)))
        except ClusterError as exc:
            entries.append(ClusterEntry(name=name, config=None, error=str(exc)))
    return sorted(entries, key=lambda entry: entry.name)


def get_cluster(r, pod: str, tenant: str, name: str, *, check_files: bool = False) -> ClusterConfig:
    """One cluster for use. ``unknown`` if absent, ``corrupt`` if its row is bad, ``invalid`` if a TLS file fails."""
    raw = r.hget(clusters_key(pod, tenant), name)
    if raw is None:
        raise ClusterError("unknown", f"unknown cluster {name!r}")
    config = _stored(name, raw)
    if check_files:
        verify_files(config)
    return config


def has_clusters(r, pod: str, tenant: str) -> bool:
    return int(r.hlen(clusters_key(pod, tenant))) > 0


def bound_cluster(r, pod: str, tenant: str, agent: str) -> str | None:
    """The agent's bound cluster name, None when unbound (the env default). A binding that is not a valid name
    raises ``corrupt``: a caller must not treat an unreadable binding as "unbound"."""
    raw = r.get(binding_key(pod, tenant, agent))
    if raw is None:
        return None
    text = _text(raw)
    try:
        if text is None:
            raise KeyError(text)
        validate_segment(text)
    except KeyError:
        raise ClusterError("corrupt", f"the cluster binding of {agent!r} is unreadable") from None
    return text


def bindings(r, pod: str, tenant: str) -> dict[str, str | None | ClusterError]:
    """`{agent: cluster name | None | ClusterError}` for every enrolled `openshell` agent, in one pass."""
    agents = sorted(agent for agent, kind in member_types(r, pod=pod, tenant=tenant).items() if kind == "openshell")
    result: dict[str, str | None | ClusterError] = {}
    for agent in agents:
        try:
            result[agent] = bound_cluster(r, pod, tenant, agent)
        except ClusterError as exc:
            result[agent] = exc
    return result


# --- the redacted public view ---------------------------------------------------------------------------------

def cluster_summary(config: ClusterConfig, agent_count: int, environ: Mapping[str, str] | None = None) -> dict[str, object]:
    """What an API/CLI may show: never a path's contents, a key path, a token or a token variable's value."""
    env = environ if environ is not None else os.environ
    return {
        "name": config.name,
        "source": "registry",
        "endpoint": config.endpoint,
        "tls_mode": config.tls_mode,
        "has_bearer_token": bool(config.bearer_token_env and env.get(config.bearer_token_env, "").strip()),
        "image": config.image,
        "has_policy": bool(config.policy_json and config.policy_json.strip()),
        "description": config.description,
        "agent_count": agent_count,
    }


def default_summary(environ: Mapping[str, str] | None, agent_count: int) -> dict[str, object] | None:
    """The env-backed `default` gateway, or None when `OPENSHELL_GATEWAY_ENDPOINT` is not set.

    Judged by the same fail-closed rules as a registered cluster (TLS files included): a gateway that cannot be
    used is `{name, source, endpoint, agent_count, valid: false, error}`, never shown as healthy."""
    env = environ if environ is not None else os.environ
    raw = (env.get("OPENSHELL_GATEWAY_ENDPOINT") or "").strip()
    if not raw:
        return None
    try:
        config = default_config(env)
        verify_files(config)
    except ClusterError as exc:
        try:
            endpoint = normalize_endpoint(raw)
        except ClusterError:
            endpoint = "(invalid)"  # never echo a malformed value: it may carry credentials
        return {
            "name": DEFAULT_CLUSTER, "source": "env", "endpoint": endpoint, "agent_count": agent_count,
            "valid": False, "error": str(exc),
        }
    return {
        "name": DEFAULT_CLUSTER,
        "source": "env",
        "endpoint": config.endpoint,
        "tls_mode": config.tls_mode,
        "has_bearer_token": bool((env.get("OPENSHELL_GATEWAY_BEARER_TOKEN") or "").strip()),
        "image": (env.get("OPENSHELL_SANDBOX_IMAGE") or "").strip() or None,
        "has_policy": bool((env.get("OPENSHELL_SANDBOX_POLICY_JSON") or "").strip()),
        "description": None,
        "agent_count": agent_count,
    }
