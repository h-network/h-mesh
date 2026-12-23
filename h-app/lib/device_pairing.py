"""QR device pairing: the wire contract h-agent's ``serve-pair`` defines, on the h-mesh API.

A phone or desktop client scans a QR code that carries the office's HTTPS origin, the SHA-256 of its
leaf certificate (pinned by the client, so no CA is trusted) and a one-time ten-character code, then
``POST /api/v1/pair``s that code with a device name and receives a per-device bearer token, once.

* :func:`leaf_cert_sha256`, :func:`build_qr_payload` -- the QR v1 payload: exactly the four keys
  ``v``, ``url``, ``cert_sha256``, ``code`` (no ``backend`` key).
* :func:`normalize_code`, :func:`new_code`, :func:`validate_device_name`, :func:`unique_name` -- codes
  and device names.
* :class:`DeviceStore` -- Redis, digest only: a device's token is returned once and only its SHA-256 is
  kept (``prefix(pod, tenant, "api", "devices")``, a hash ``device_id -> JSON``). At most
  :data:`MAX_DEVICES` devices. Paired devices outlive the API process and the office-wide ``API_TOKEN``.
* :class:`PairingManager` -- the in-memory, single-instance invitation: bound to ONE running API
  process and its certificate, 120 s, one active code per listener, a thread-safe single winner, and a
  60 s listener-wide cooldown after five wrong codes in a minute. A restart discards it.
* :class:`PairingControlServer` / :class:`PairingControlClient` -- the local-only ``0600`` Unix socket
  (``$H_MESH_RUN_DIR/api-pair.sock``, same-UID peers only) through which an operator on the host issues
  an invitation, lists devices and revokes one. The invitation is never reachable over the network.

Errors carry h-agent's codes byte for byte: ``invalid_request`` 400, ``invalid_code`` 401,
``code_spent`` 410, ``pairing_throttled`` 429, ``pairing_unavailable`` 503. Scopes (what a paired device
may call) are enforced by ``modules/api/server.py``.
"""
from __future__ import annotations

import collections
import hashlib
import hmac
import ipaddress
import json
import logging
import os
import re
import secrets
import shutil
import socket
import ssl
import stat
import struct
import tempfile
import threading
import time
from collections.abc import Callable, Collection
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis

from core.keys import prefix
from lib.profile_env import has_symlink_component

logger = logging.getLogger("device_pairing")

PAIR_PATH = "/api/v1/pair"
QR_VERSION = 1
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
CODE_LENGTH = 10
CODE_TTL_SECONDS = 120
MAX_BODY_BYTES = 1024
MAX_DEVICES = 128
MAX_NAME_LENGTH = 64
FAILURE_LIMIT = 5
FAILURE_WINDOW_SECONDS = 60
COOLDOWN_SECONDS = 60
REVOCATION_TOMBSTONE_SECONDS = 300
ADD_RETRY_BUDGET_SECONDS = 30.0  # well inside the tombstone: a retry that outlives it could resurrect a revoked device
_monotonic = time.monotonic  # indirection so a test can move the clock
SPENT_CACHE_SIZE = 32
MAX_CERT_BYTES = 256 * 1024
SOCKET_NAME = "api-pair.sock"
CONTROL_MAX_REQUEST_BYTES = 4096
CONTROL_CLIENT_TIMEOUT_S = 5.0

_SHA256_RE = re.compile(r"[0-9a-f]{64}")
_DEVICE_ID_RE = re.compile(r"[0-9a-f]{16}")
_CERT_RE = re.compile(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", re.DOTALL)
_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
_ORIGIN_RE = re.compile(rf"https://(?P<host>{_LABEL}(?:\.{_LABEL})*)(?::(?P<port>[1-9][0-9]{{0,4}}))?")
_NUMERIC_HOST_RE = re.compile(r"[0-9.]+")


class PairingError(Exception):
    """A pairing refusal: the HTTP status and ``{"error": {"code", "message"}}`` h-agent defines."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message

    def body(self) -> dict[str, Any]:
        return {"error": {"code": self.code, "message": self.message}}


def invalid_request(message: str) -> PairingError:
    return PairingError(400, "invalid_request", message)


def unavailable(message: str = "device pairing is not available") -> PairingError:
    return PairingError(503, "pairing_unavailable", message)


# -- certificate and QR payload ----------------------------------------------------------------------


def _read_certificate(cert_path: str | os.PathLike[str]) -> bytes:
    """The bytes of a regular certificate file, read once from ONE open descriptor.

    A symlink is followed (Let's Encrypt's ``live/`` entries are links). ``O_NONBLOCK`` keeps a FIFO or
    device from blocking the open, and the descriptor, not the path, is checked: ``fstat`` must say regular
    file, at most :data:`MAX_CERT_BYTES`. Anything else is a ``ValueError``.
    """
    try:
        fd = os.open(cert_path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError as exc:
        raise ValueError(f"certificate is not readable ({type(exc).__name__})") from None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("certificate is not a regular file")
        if info.st_size > MAX_CERT_BYTES:
            raise ValueError("certificate file is too large")
        with os.fdopen(fd, "rb", closefd=False) as handle:
            data = handle.read(MAX_CERT_BYTES + 1)
    except OSError as exc:
        raise ValueError(f"certificate is not readable ({type(exc).__name__})") from None
    finally:
        os.close(fd)
    if len(data) > MAX_CERT_BYTES:
        raise ValueError("certificate file is too large")
    return data


def _leaf_sha256(data: bytes) -> str:
    try:
        match = _CERT_RE.search(data.decode("ascii"))
    except UnicodeDecodeError:
        match = None
    if match is None:
        raise ValueError("no PEM certificate found")
    try:
        der = ssl.PEM_cert_to_DER_cert(match.group(0))
    except ValueError:
        raise ValueError("the PEM certificate is malformed") from None
    if not der or der[0] != 0x30:  # an X.509 certificate is a DER SEQUENCE
        raise ValueError("the PEM certificate is malformed")
    return hashlib.sha256(der).hexdigest()


def leaf_cert_sha256(cert_path: str | os.PathLike[str]) -> str:
    """64 lowercase hex characters: the SHA-256 of the DER of the FIRST certificate in the PEM file.

    Fails closed (``ValueError``): a file that is unreadable, not a regular file (a FIFO, a directory), over
    256 KiB or without a well-formed PEM certificate. Symlinks are followed.
    """
    return _leaf_sha256(_read_certificate(cert_path))


@dataclass(frozen=True)
class CertificateSnapshot:
    """A private copy of the served certificate and the hash of exactly those bytes."""

    path: Path
    sha256: str

    def cleanup(self) -> None:
        shutil.rmtree(self.path.parent, ignore_errors=True)


def snapshot_certificate(cert_path: str | os.PathLike[str]) -> CertificateSnapshot:
    """Copy the validated certificate to a private ``0600`` file in a private ``0700`` directory.

    The bytes are read once; the hash is of those bytes and the copy holds those bytes, so serving the copy
    can never differ from what was pinned, even if the original is rotated (certbot) in between. The caller
    serves ``path`` and calls :meth:`CertificateSnapshot.cleanup` on shutdown.
    """
    data = _read_certificate(cert_path)
    digest = _leaf_sha256(data)
    directory = Path(tempfile.mkdtemp(prefix="h-mesh-cert-"))  # mkdtemp: mode 0700
    try:
        target = directory / "cert.pem"
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
    except BaseException:
        shutil.rmtree(directory, ignore_errors=True)
        raise
    return CertificateSnapshot(target, digest)


def validate_origin(url: object) -> str:
    """The canonical form of `url`, if it is an HTTPS origin: a DNS hostname (lowercased) or a usable IPv4
    address, an optional port without leading zeros, nothing else.

    An IPv4 address that is unspecified (``0.0.0.0``), multicast or reserved (``240.0.0.0/4``, which holds
    the limited broadcast) is no address a client can pair with, and is refused.
    """
    match = _ORIGIN_RE.fullmatch(url) if isinstance(url, str) and len(url) <= 300 else None
    if match is None:
        raise ValueError("url must be an https origin (host[:port]) with no userinfo, path, query or fragment")
    host, port = match.group("host").lower(), match.group("port")
    if len(host) > 253:
        raise ValueError("url host is too long")
    if _NUMERIC_HOST_RE.fullmatch(host):  # all digits and dots: it must be a real IPv4 address
        try:
            address = ipaddress.IPv4Address(host)
        except ValueError:
            raise ValueError("url host is not a valid IPv4 address") from None
        if address.is_unspecified or address.is_multicast or address.is_reserved:
            raise ValueError("url host is not a usable IPv4 address")
    if port is not None and not 1 <= int(port) <= 65535:
        raise ValueError("url port is out of range")
    return f"https://{host}" if port is None else f"https://{host}:{port}"


def build_qr_payload(url: str, cert_sha256: str, code: str) -> str:
    """The QR v1 JSON: exactly ``{"v":1,"url":...,"cert_sha256":...,"code":...}`` (compact, in that order)."""
    url = validate_origin(url)
    if not isinstance(cert_sha256, str) or not _SHA256_RE.fullmatch(cert_sha256):
        raise ValueError("cert_sha256 must be 64 lowercase hex characters")
    if not isinstance(code, str) or normalize_code(code) != code:
        raise ValueError(f"code must be {CODE_LENGTH} characters of {CODE_ALPHABET}")
    return json.dumps({"v": QR_VERSION, "url": url, "cert_sha256": cert_sha256, "code": code}, separators=(",", ":"))


# -- codes and names ----------------------------------------------------------------------------------


def new_code() -> str:
    return "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LENGTH))


def group_code(code: str) -> str:
    """The manual-entry display form ``XXXXX-XXXXX``."""
    return f"{code[:5]}-{code[5:]}"


def normalize_code(value: object) -> str | None:
    """The canonical (uppercase, no hyphen) code, or None if `value` is not one.

    Accepts ASCII upper or lower case, with or without ONE hyphen in the middle (``XXXXX-XXXXX``).
    """
    if not isinstance(value, str):
        return None
    if len(value) == CODE_LENGTH + 1 and value[CODE_LENGTH // 2] == "-":
        value = value[: CODE_LENGTH // 2] + value[CODE_LENGTH // 2 + 1:]
    if len(value) != CODE_LENGTH:
        return None
    code = "".join(chr(ord(c) - 32) if "a" <= c <= "z" else c for c in value)
    return code if all(c in CODE_ALPHABET for c in code) else None


def validate_device_name(value: object) -> str:
    """`value` if it is 1-64 printable ASCII characters with no leading or trailing whitespace."""
    if (
        not isinstance(value, str) or not 1 <= len(value) <= MAX_NAME_LENGTH
        or not all(0x20 <= ord(c) <= 0x7E for c in value) or value != value.strip()
    ):
        raise invalid_request("name must be 1-64 printable ASCII characters without leading or trailing spaces")
    return value


def unique_name(name: str, existing: Collection[str]) -> str:
    """`name`, or `name (2)`, `name (3)`... the first not taken (case-insensitively), always <= 64 characters."""
    taken = {n.lower() for n in existing}
    if name.lower() not in taken:
        return name
    for n in range(2, MAX_DEVICES + 3):
        suffix = f" ({n})"
        candidate = name[: MAX_NAME_LENGTH - len(suffix)].rstrip() + suffix
        if candidate.lower() not in taken:
            return candidate
    raise unavailable("could not find a free device name")


# -- the device store ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class PairedDevice:
    device_id: str
    name: str
    created_at: str


def _digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class DeviceLimitReached(Exception):
    """The store already holds :data:`MAX_DEVICES` devices."""


def _text(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else value


def _printable(value: str) -> bool:
    return all(0x20 <= ord(c) <= 0x7E for c in value)


class DeviceStore:
    """Paired devices in Redis; only the SHA-256 of a token is ever stored.

    A row that is corrupt in any way (a key that is not 16 hex characters, a value that is not JSON, a
    name or digest of the wrong shape, non-ASCII bytes) is skipped on its own: it is never listed, never
    matches a token and never stops another row from working.
    """

    def __init__(self, client: Any, pod: str, tenant: str) -> None:
        self._r = client
        self._pod, self._tenant = pod, tenant
        self._key = prefix(pod, tenant, "api", "devices")

    def _tombstone_key(self, device_id: str) -> str:
        return prefix(self._pod, self._tenant, "api", f"revoked-{device_id}")

    @staticmethod
    def _record(field: Any, value: Any) -> dict[str, Any] | None:
        """One validated row, or None. Never raises."""
        try:
            device_id = _text(field)
            if not isinstance(device_id, str) or not _DEVICE_ID_RE.fullmatch(device_id):
                return None
            record = json.loads(_text(value))
            if not isinstance(record, dict) or record.get("device_id") != device_id:
                return None
            name, digest, created = record.get("name"), record.get("token_sha256"), record.get("created_at")
            if (
                not isinstance(name, str) or not 1 <= len(name) <= MAX_NAME_LENGTH or not _printable(name)
                or name != name.strip()  # exactly validate_device_name: no space-only, no leading or trailing space
                or not isinstance(digest, str) or not _SHA256_RE.fullmatch(digest)
                or not isinstance(created, str) or len(created) > 40 or not _printable(created)
            ):
                return None
            return record
        except (ValueError, TypeError, UnicodeError, RecursionError, AttributeError):
            return None

    def _records(self, raw: dict[Any, Any]) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for field, value in raw.items():
            record = self._record(field, value)
            if record is not None:
                out[record["device_id"]] = record
        return out

    def add(self, name: str) -> tuple[PairedDevice, str]:
        """Register a device: ``(device, token)``. The token is returned here and nowhere else.

        The name is made unique (` (2)`, ` (3)`...) and the cap enforced in one optimistic transaction.
        The ``device_id`` is chosen ONCE, with the token: a retry after a lost ``EXEC`` reply first looks
        for that very device already stored with this token's digest and, finding it, returns it, so one
        token can never be registered under two ids (and revoking the returned id always ends it).
        Raises :class:`DeviceLimitReached` or a ``redis.RedisError``.
        """
        token = secrets.token_urlsafe(32)
        digest = _digest(token)
        device_id = secrets.token_hex(8)
        maybe_committed = False  # an EXEC was sent and its outcome is not known
        started = _monotonic()
        with self._r.pipeline() as pipe:
            for attempt in range(20):
                try:
                    tombstone = self._tombstone_key(device_id)
                    pipe.watch(self._key, tombstone)
                    raw = pipe.hgetall(self._key)
                    keys = {k if isinstance(k, bytes) else str(k).encode("utf-8", "replace") for k in raw}
                    ours = next((v for k, v in raw.items() if _text_or_none(k) == device_id), None)
                    revoked = bool(pipe.exists(tombstone))
                    if maybe_committed and revoked:
                        # The earlier EXEC may have landed and the operator has since revoked that very
                        # device: whatever happened to the reply, it must not come back.
                        raise redis.RedisError("the device was revoked while it was being registered")
                    if ours is not None:
                        landed = self._record(device_id, ours)
                        if landed is not None and landed["token_sha256"] == digest:
                            return PairedDevice(device_id, landed["name"], landed["created_at"]), token
                        device_id = secrets.token_hex(8)  # that id is another device's (or garbage): take a fresh one
                        while device_id.encode() in keys:
                            device_id = secrets.token_hex(8)
                        maybe_committed = False
                        continue
                    if len(raw) >= MAX_DEVICES:
                        raise DeviceLimitReached
                    records = self._records(raw)
                    final = unique_name(name, [r["name"] for r in records.values()])
                    record = {"device_id": device_id, "name": final, "token_sha256": digest, "created_at": _now_iso()}
                    if _monotonic() - started > ADD_RETRY_BUDGET_SECONDS:
                        # A stall this long (after the blocking reads, before any write) may have outlived the
                        # revocation tombstone, whose absence would then prove nothing: never write again.
                        raise redis.RedisError("device store is too slow to register a device safely")
                    pipe.multi()
                    pipe.hset(self._key, device_id, json.dumps(record, separators=(",", ":")))
                    maybe_committed = True
                    pipe.execute()
                    return PairedDevice(device_id, final, record["created_at"]), token
                except (redis.WatchError, redis.ConnectionError, redis.TimeoutError):
                    # Either the write never happened (a watched key changed) or it did and the reply was lost.
                    # The next pass tells them apart by looking for THIS id with THIS digest, and by the
                    # revocation tombstone, and never writes a row it may already have written.
                    if attempt:
                        time.sleep(0.01)
                    continue
        raise redis.RedisError("device store is busy")

    def list_devices(self) -> list[PairedDevice]:
        """Every device, oldest first; never a digest or a token."""
        records = self._records(self._r.hgetall(self._key))
        ordered = sorted(records.values(), key=lambda r: (r["created_at"], r["device_id"]))
        return [PairedDevice(r["device_id"], r["name"], r["created_at"]) for r in ordered]

    def authenticate(self, token: object) -> PairedDevice | None:
        """The device a bearer token belongs to (compared by digest, in constant time), or None."""
        if not isinstance(token, str) or not token or len(token) > 512:
            return None
        try:
            digest = _digest(token)
        except UnicodeError:  # a lone surrogate cannot be a token we issued
            return None
        found: PairedDevice | None = None
        for record in self._records(self._r.hgetall(self._key)).values():
            if hmac.compare_digest(digest, record["token_sha256"]) and found is None:
                found = PairedDevice(record["device_id"], record["name"], record["created_at"])
        return found

    def revoke(self, device_id: object) -> bool:
        if not isinstance(device_id, str) or not _DEVICE_ID_RE.fullmatch(device_id):
            return False
        # One transaction: the row goes and a short-lived tombstone says so, so a registration whose reply was
        # lost and is being retried (`add`) can tell "never landed" from "landed and was revoked".
        with self._r.pipeline() as pipe:
            pipe.hdel(self._key, device_id)
            pipe.set(self._tombstone_key(device_id), "1", ex=REVOCATION_TOMBSTONE_SECONDS)
            removed = pipe.execute()[0]
        return bool(removed)


def _text_or_none(value: Any) -> str | None:
    try:
        return _text(value)
    except UnicodeError:
        return None


# -- the invitation -----------------------------------------------------------------------------------


@dataclass
class _Invitation:
    code: str
    expires_at: float


def _throttled() -> PairingError:
    return PairingError(429, "pairing_throttled", "too many wrong codes; try again later")


class PairingManager:
    """One process's pairing state: the invitation, its rate limit and the revoked-device signal.

    `cert_sha256` is the certificate this listener serves; without it (no TLS, or an unreadable
    certificate) pairing is disabled and every call answers ``503 pairing_unavailable``. Nothing here
    survives a restart except the devices in Redis.

    Two locks, so a slow Redis write never holds up the other: `_lock` guards the invitation, the spent
    codes and the miss window (memory only, never held across I/O); `_revoked_lock` guards the revoked-id
    set the SSE streams read on the event loop.
    """

    def __init__(
        self, store: DeviceStore, *, cert_sha256: str | None = None, clock: Callable[[], float] = time.monotonic,
        ttl_seconds: float = CODE_TTL_SECONDS,
    ) -> None:
        if cert_sha256 is not None and not _SHA256_RE.fullmatch(cert_sha256):
            raise ValueError("cert_sha256 must be 64 lowercase hex characters")
        self.store = store
        self.cert_sha256 = cert_sha256
        self._clock = clock
        self._ttl = ttl_seconds
        self._lock = threading.Lock()
        self._active: _Invitation | None = None
        self._spent: collections.deque[tuple[str, float]] = collections.deque(maxlen=SPENT_CACHE_SIZE)
        self._failures: collections.deque[float] = collections.deque()
        self._cooldown_until = 0.0
        self._revoked_lock = threading.Lock()
        self._revoked: set[str] = set()

    @property
    def enabled(self) -> bool:
        return self.cert_sha256 is not None

    def _retire_active(self, at: float) -> None:
        """Move the active code to the spent cache, stamped `at` (call with `_lock` held)."""
        if self._active is not None:
            self._spent.append((self._active.code, at))
            self._active = None

    def _forget_old_spent(self, now: float) -> None:
        """A spent code is remembered for one invitation lifetime, then it is just an unknown code again."""
        keep = [(code, at) for code, at in self._spent if now - at < self._ttl]
        if len(keep) != len(self._spent):
            self._spent.clear()
            self._spent.extend(keep)

    def issue(self, url: str) -> dict[str, Any]:
        """A fresh invitation (replacing any active one, whose code then answers ``410 code_spent``).

        Refused (``429``) while the listener cools down after too many wrong codes.
        """
        if self.cert_sha256 is None:
            raise unavailable()
        url = validate_origin(url)
        with self._lock:
            now = self._clock()
            if now < self._cooldown_until:
                raise _throttled()
            self._forget_old_spent(now)
            self._retire_active(now)
            code = new_code()
            self._active = _Invitation(code, now + self._ttl)
        return {
            "url": url, "cert_sha256": self.cert_sha256, "code": code, "grouped_code": group_code(code),
            "expires_in": int(self._ttl), "qr_json": build_qr_payload(url, self.cert_sha256, code),
        }

    def claim(self, code: object, name: object) -> dict[str, str]:
        """Redeem a code: ``{"device_id", "name", "token"}`` for exactly one caller, else a PairingError.

        The matching invitation is retired BEFORE the device is stored, under the lock: of any number of
        simultaneous claims exactly one wins, and whatever then happens to the store (the device limit, an
        outage, a lost reply) the same code can never be used a second time.
        """
        if self.cert_sha256 is None:
            raise unavailable()
        normalized = normalize_code(code)
        if normalized is None:
            raise invalid_request("code must be 10 characters (letters and digits, optionally XXXXX-XXXXX)")
        device_name = validate_device_name(name)
        with self._lock:
            now = self._clock()
            self._forget_old_spent(now)
            if now < self._cooldown_until:
                raise _throttled()
            if self._active is not None and now >= self._active.expires_at:
                self._retire_active(now)  # expired: its code now answers code_spent, for one lifetime from NOW
            active = self._active
            live = active is not None and hmac.compare_digest(normalized, active.code)
            spent = any([hmac.compare_digest(normalized, old) for old, _ in self._spent])
            if live:
                self._retire_active(now)
            elif spent:
                raise PairingError(410, "code_spent", "that code has already been used, replaced or has expired")
            else:
                while self._failures and now - self._failures[0] >= FAILURE_WINDOW_SECONDS:
                    self._failures.popleft()
                self._failures.append(now)
                if len(self._failures) >= FAILURE_LIMIT:
                    self._retire_active(now)
                    self._failures.clear()
                    self._cooldown_until = now + COOLDOWN_SECONDS
                    raise _throttled()
                raise PairingError(401, "invalid_code", "that code is not valid")
        try:
            device, token = self.store.add(device_name)
        except DeviceLimitReached:
            raise unavailable("the device limit has been reached; revoke a device first") from None
        except redis.RedisError:
            raise unavailable("device storage is unavailable") from None
        return {"device_id": device.device_id, "name": device.name, "token": token}

    def devices(self) -> list[PairedDevice]:
        return self.store.list_devices()

    def revoke(self, device_id: str) -> bool:
        """Delete a device and signal its open streams at once (and only its)."""
        removed = self.store.revoke(device_id)
        if removed:
            with self._revoked_lock:
                self._revoked.add(device_id)
        return removed

    def is_revoked(self, device_id: str) -> bool:
        """Memory only, behind its own tiny lock: safe to call from the event loop while a claim writes Redis."""
        with self._revoked_lock:
            return device_id in self._revoked


def parse_pair_request(content_type: str | None, body: bytes) -> tuple[str, str]:
    """``(code, name)`` of a ``POST /api/v1/pair`` request, or a 400 ``invalid_request``.

    ``Content-Type: application/json`` (parameters allowed), at most 1024 bytes of a JSON object with
    exactly the keys ``code`` and ``name``, both strings.
    """
    media = (content_type or "").split(";", 1)[0].strip().lower()
    if media != "application/json":
        raise invalid_request("Content-Type must be application/json")
    if len(body) > MAX_BODY_BYTES:
        raise invalid_request("request body is larger than 1024 bytes")
    try:
        data = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError, RecursionError):
        raise invalid_request("request body must be a JSON object") from None
    if not isinstance(data, dict) or set(data) != {"code", "name"}:
        raise invalid_request('request body must be exactly {"code", "name"}')
    if not isinstance(data["code"], str) or not isinstance(data["name"], str):
        raise invalid_request("code and name must be strings")
    return data["code"], data["name"]


# -- the local control socket ---------------------------------------------------------------------------


def control_socket_path(tenant: str) -> Path:
    from services.memory_indexer import default_run_dir  # lazy: the run-dir rule lives with the daemons

    return default_run_dir(tenant) / SOCKET_NAME


class ControlSocketError(RuntimeError):
    """The control socket path is unsafe (a symlink, not a socket, or already served)."""


class PairingControlServer:
    """``issue`` / ``devices`` / ``revoke`` on a ``0600`` Unix socket for same-UID peers (newline-delimited JSON)."""

    def __init__(self, manager: PairingManager, socket_path: str | os.PathLike[str], *, default_url: str | None = None) -> None:
        self.manager = manager
        self.socket_path = Path(socket_path)
        self.default_url = default_url
        self._server: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._identity: tuple[int, int] | None = None
        self._pin: int | None = None

    # socket lifecycle -- the same discipline as services/memory_indexer.py
    def start(self) -> None:
        from services.memory_indexer import SocketPathError, _pin, _same_file  # noqa: F401  (shared, reviewed code)

        run_dir = self.socket_path.parent
        if has_symlink_component(run_dir):
            raise ControlSocketError(f"{run_dir} has a symlink in its path")
        run_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        if has_symlink_component(self.socket_path):
            raise ControlSocketError(f"{self.socket_path} is a symlink")
        try:
            existing = os.lstat(self.socket_path)
        except FileNotFoundError:
            existing = None
        if existing is not None:
            if not stat.S_ISSOCK(existing.st_mode):
                raise ControlSocketError(f"{self.socket_path} exists and is not a socket")
            self._replace_stale(existing, _pin, _same_file)
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            previous = os.umask(0o177)
            try:
                server.bind(str(self.socket_path))
            finally:
                os.umask(previous)
            os.chmod(self.socket_path, 0o600)
            pin = _pin(self.socket_path)
            bound = os.fstat(pin) if pin is not None else os.lstat(self.socket_path)
            self._identity, self._pin = (bound.st_dev, bound.st_ino), pin
            server.listen(8)
            server.settimeout(0.2)
        except BaseException:
            server.close()
            self._remove_own()
            raise
        self._server = server
        self._stop.clear()
        self._thread = threading.Thread(target=self._serve, name="api-pair-control", daemon=True)
        self._thread.start()

    def _replace_stale(self, existing: os.stat_result, pin_fn: Any, same_file: Any) -> None:
        path = self.socket_path
        pin = pin_fn(path)
        try:
            identity = (existing.st_dev, existing.st_ino)
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            probe.settimeout(0.5)
            try:
                probe.connect(str(path))
            except ConnectionRefusedError:
                if not same_file(path, pin, identity):
                    raise ControlSocketError(f"{path} changed while it was being checked") from None
                os.unlink(path)
            except OSError as exc:
                raise ControlSocketError(f"cannot tell whether {path} is in use ({type(exc).__name__})") from None
            else:
                raise ControlSocketError("another API process is already serving this pairing socket")
            finally:
                probe.close()
        finally:
            if pin is not None:
                os.close(pin)

    def _remove_own(self) -> None:
        from services.memory_indexer import _same_file

        identity, self._identity = self._identity, None
        pin, self._pin = self._pin, None
        try:
            if identity is not None and _same_file(self.socket_path, pin, identity):
                try:
                    os.unlink(self.socket_path)
                except OSError:
                    pass
        finally:
            if pin is not None:
                os.close(pin)

    def shutdown(self) -> None:
        self._stop.set()
        server, self._server = self._server, None
        if server is not None:
            try:
                server.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        self._remove_own()

    # serving
    @staticmethod
    def _same_user(conn: socket.socket) -> bool:
        option = getattr(socket, "SO_PEERCRED", None)
        if option is None:
            return False  # no way to see who is calling (not Linux): refuse rather than trust the file mode alone
        try:
            creds = conn.getsockopt(socket.SOL_SOCKET, option, struct.calcsize("3i"))
            _pid, uid, _gid = struct.unpack("3i", creds)
        except (OSError, struct.error, TypeError, ValueError):
            return False
        return uid == os.geteuid()

    def _serve(self) -> None:
        while not self._stop.is_set():
            server = self._server
            if server is None:
                return
            try:
                conn, _ = server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with conn:
                try:
                    conn.settimeout(2.0)
                    if not self._same_user(conn):
                        continue
                    conn.sendall(json.dumps(self.handle(self._read_line(conn)), separators=(",", ":")).encode("utf-8") + b"\n")
                except OSError:
                    pass

    @staticmethod
    def _read_line(conn: socket.socket) -> bytes:
        buffer = b""
        while not buffer.endswith(b"\n"):
            chunk = conn.recv(4096)
            if not chunk:
                break
            buffer += chunk
            if len(buffer) > CONTROL_MAX_REQUEST_BYTES:
                return b""
        return buffer

    def handle(self, line: bytes) -> dict[str, Any]:
        try:
            request = json.loads(line.decode("utf-8"))
            method, params = request["method"], request.get("params") or {}
            if not isinstance(method, str) or not isinstance(params, dict):
                raise ValueError
        except (ValueError, KeyError, TypeError, UnicodeDecodeError, RecursionError, AttributeError):
            return {"ok": False, "error": "invalid_request"}
        try:
            if method == "issue":
                url = params.get("url", self.default_url)
                if url is None:
                    return {"ok": False, "error": "url_required"}
                return {"ok": True, "result": self.manager.issue(url)}
            if method == "devices":
                return {"ok": True, "result": [
                    {"device_id": d.device_id, "name": d.name, "created_at": d.created_at} for d in self.manager.devices()
                ]}
            if method == "revoke":
                device_id = params.get("device_id")
                return {"ok": True, "result": {"revoked": self.manager.revoke(device_id), "device_id": device_id}}
        except PairingError as exc:
            return {"ok": False, "error": exc.code, "message": exc.message}
        except ValueError as exc:
            return {"ok": False, "error": "invalid_request", "message": str(exc)}
        except redis.RedisError:
            return {"ok": False, "error": "pairing_unavailable", "message": "device storage is unavailable"}
        return {"ok": False, "error": "unknown_method"}


class PairingControlClient:
    """The ``h-mesh pair`` CLI's view of :class:`PairingControlServer`; every call raises ``PairingControlError`` on failure."""

    def __init__(self, socket_path: str | os.PathLike[str], *, timeout: float = CONTROL_CLIENT_TIMEOUT_S) -> None:
        self.socket_path = str(socket_path)
        self.timeout = timeout

    @classmethod
    def for_tenant(cls, tenant: str, **kwargs: Any) -> "PairingControlClient":
        return cls(control_socket_path(tenant), **kwargs)

    @staticmethod
    def _peer_is_same_user(conn: socket.socket) -> bool:
        return PairingControlServer._same_user(conn)

    def _pin_and_validate_socket(self, check_path: Path) -> tuple[int | None, tuple[int, int]]:
        """Validate non-symlink path, Unix socket mode, and UID ownership, returning ``(pin_fd, (dev, ino))``."""
        from services.memory_indexer import _pin

        if not self.socket_path or ".." in Path(self.socket_path).parts:
            raise PairingControlError("unavailable", "invalid pairing socket path")
        try:
            if has_symlink_component(check_path):
                raise PairingControlError("unavailable", "refusing symlinked pairing socket path")
        except PairingControlError:
            raise
        except OSError as exc:
            raise PairingControlError("unavailable", f"cannot inspect pairing socket ({type(exc).__name__})") from None

        try:
            pin = _pin(check_path)
        except FileNotFoundError:
            raise PairingControlError("unavailable", "the API's pairing socket does not exist (FileNotFoundError)") from None
        except OSError as exc:
            raise PairingControlError("unavailable", f"cannot inspect pairing socket ({type(exc).__name__})") from None
        try:
            try:
                info = os.fstat(pin) if pin is not None else os.lstat(check_path)
            except FileNotFoundError:
                raise PairingControlError("unavailable", "the API's pairing socket does not exist (FileNotFoundError)") from None
            except OSError as exc:
                raise PairingControlError("unavailable", f"cannot inspect pairing socket ({type(exc).__name__})") from None
            if stat.S_ISLNK(info.st_mode):
                raise PairingControlError("unavailable", "refusing symlinked pairing socket path")
            if not stat.S_ISSOCK(info.st_mode):
                raise PairingControlError("unavailable", "pairing socket path is not a Unix socket")
            if info.st_uid != os.geteuid():
                raise PairingControlError("unavailable", "pairing socket is owned by another user")
            return pin, (info.st_dev, info.st_ino)
        except BaseException:
            if pin is not None:
                os.close(pin)
            raise

    @staticmethod
    def _verify_connected_socket(check_path: Path, pin: int | None, identity: tuple[int, int]) -> None:
        """Re-check path has no symlinks and still refers to the same pinned Unix socket inode."""
        from services.memory_indexer import _same_file

        try:
            if has_symlink_component(check_path):
                raise PairingControlError("unavailable", "pairing socket path became a symlink during connect")
            after = os.lstat(check_path)
        except PairingControlError:
            raise
        except OSError:
            raise PairingControlError("unavailable", "pairing socket changed during connect") from None
        if (
            not stat.S_ISSOCK(after.st_mode)
            or after.st_uid != os.geteuid()
            or not _same_file(check_path, pin, identity)
        ):
            raise PairingControlError("unavailable", "pairing socket changed during connect")

    def call(self, method: str, **params: Any) -> Any:
        payload = json.dumps({"method": method, "params": params}, separators=(",", ":")).encode("utf-8") + b"\n"
        raw_path = Path(self.socket_path)
        check_path = raw_path if raw_path.is_absolute() else (Path.cwd() / raw_path)
        pin, identity = self._pin_and_validate_socket(check_path)
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                conn.settimeout(self.timeout)
                conn.connect(str(check_path))
                if not self._peer_is_same_user(conn):
                    raise PairingControlError("unavailable", "pairing socket peer UID mismatch")
                self._verify_connected_socket(check_path, pin, identity)
                conn.sendall(payload)
                buffer = b""
                while not buffer.endswith(b"\n"):
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    buffer += chunk
                    if len(buffer) > 1_048_576:
                        raise PairingControlError("unavailable", "reply too large")
            reply = json.loads(buffer.decode("utf-8"))
        except PairingControlError:
            raise
        except (OSError, ValueError, UnicodeDecodeError, RecursionError) as exc:
            raise PairingControlError("unavailable", f"the API's pairing socket did not answer ({type(exc).__name__})") from None
        finally:
            if pin is not None:
                os.close(pin)
        if not isinstance(reply, dict):
            raise PairingControlError("unavailable", "bad reply")
        if reply.get("ok") is not True:
            if reply.get("ok") is False:
                raise PairingControlError(str(reply.get("error", "error")), str(reply.get("message", "")))
            raise PairingControlError("unavailable", "bad reply")
        return reply.get("result")

    def issue(self, url: str | None = None) -> dict[str, Any]:
        return self.call("issue", **({} if url is None else {"url": url}))

    def devices(self) -> list[dict[str, Any]]:
        return self.call("devices")

    def revoke(self, device_id: str) -> bool:
        return bool(self.call("revoke", device_id=device_id).get("revoked"))


class PairingControlError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code, self.message = code, message
