"""Read-only Redis 8 Vector Sets feature detection and local MiniLM ONNX model resolution.

Bare-host installs remain lean and gracefully compatible with external Redis 7:
nothing in this module imports ``numpy``, ``onnxruntime``, or ``tokenizers``,
and all Redis probes are strictly read-only.
"""

from __future__ import annotations

from collections.abc import Mapping
import hashlib
import hmac
import os
from pathlib import Path
import stat

import redis

from lib.profile_env import has_symlink_component

DEFAULT_MEMORY_MODEL_DIR = Path("/opt/h-mesh/models/all-MiniLM-L6-v2")
MEMORY_MODEL_SHA256: dict[str, str] = {
    "model.onnx": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "tokenizer.json": "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037",
}

_HASH_CHUNK_BYTES = 65536


def _as_str(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, str):
        return value
    return None


def _command_supported(client, command_name: str) -> bool:
    """Return True iff the connected Redis server advertises ``command_name``.

    Uses ``execute_command("COMMAND INFO", command_name)`` so ``redis-py`` sends
    the exact 3-token ``COMMAND INFO <name>`` frame while bypassing ``redis-py``'s
    ``COMMAND`` callback (which raises ``TypeError`` on ``[None]`` in 6.x when a
    command is absent, e.g. ``VADD`` on Redis 7).
    """
    target = command_name.lower()
    try:
        res = client.execute_command("COMMAND INFO", command_name)
    except (redis.RedisError, TypeError):
        return False

    if isinstance(res, dict):
        for key, val in res.items():
            name = _as_str(key)
            if name is not None and name.lower() == target and val is not None:
                return True
        return False

    if isinstance(res, (list, tuple)) and len(res) > 0:
        first = res[0]
        if first is None:
            return False
        if isinstance(first, (list, tuple)) and len(first) > 0:
            cmd_name = _as_str(first[0])
            return cmd_name is not None and cmd_name.lower() == target
        if isinstance(first, dict):
            cmd_name = _as_str(first.get("name") or first.get(b"name"))
            return cmd_name is not None and cmd_name.lower() == target
        if isinstance(first, (bytes, str)):
            cmd_name = _as_str(first)
            return cmd_name is not None and cmd_name.lower() == target

    return False


def supports_vector_sets(client) -> bool:
    """Return True iff the connected Redis server advertises the native ``VADD`` command.

    Uses the read-only ``COMMAND INFO VADD`` probe. Returns ``False`` on Redis 7
    (where ``VADD`` is absent), on ACL denial, or on any ``redis.RedisError``.
    """
    return _command_supported(client, "VADD")


def redis_server_version(client) -> str | None:
    """Return ``INFO server``'s ``redis_version`` string, or ``None`` on error/missing."""
    try:
        info = client.info("server")
    except redis.RedisError:
        return None
    if not isinstance(info, Mapping):
        return None
    raw = info.get("redis_version")
    if raw is None:
        raw = info.get(b"redis_version")
    text = _as_str(raw)
    if text is None:
        return None
    stripped = text.strip()
    return stripped or None


def _has_control_chars(raw: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw)


def _validate_model_file(path: Path, expected_sha256: str, *, verify_checksum: bool) -> bool:
    """Verify ``path`` is a readable, non-symlink regular file (and optionally SHA-256).

    Opens with ``O_RDONLY | O_NOFOLLOW | O_NONBLOCK`` and inspects/hashes the
    open file descriptor directly so symlinks and FIFOs are refused and the
    checksum validates the exact opened regular file (note: callers receive a
    ``Path``, so this does not prevent concurrent post-return path swaps).
    """
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    if hasattr(os, "O_NONBLOCK"):
        flags |= os.O_NONBLOCK
    fd: int | None = None
    try:
        fd = os.open(str(path), flags)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return False
        if verify_checksum:
            digest = hashlib.sha256()
            while True:
                chunk = os.read(fd, _HASH_CHUNK_BYTES)
                if not chunk:
                    break
                digest.update(chunk)
            if not hmac.compare_digest(digest.hexdigest(), expected_sha256):
                return False
        return True
    except (OSError, UnicodeEncodeError):
        return False
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass


def resolve_memory_model_dir(
    explicit: str | Path | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    verify_checksums: bool = False,
) -> Path | None:
    """Resolve and validate the local MiniLM ONNX model directory.

    Precedence:
    1. ``explicit`` (if provided and non-empty; an invalid explicit path fails closed).
    2. ``H_MESH_MEMORY_MODEL_DIR`` from ``environ`` (or ``os.environ``; if set and
       non-empty, an invalid env path fails closed rather than silently falling back).
    3. :data:`DEFAULT_MEMORY_MODEL_DIR`.

    Rejects control characters, symlinks on the directory or its parent components,
    non-directory targets, missing/symlinked/non-regular ``model.onnx`` or
    ``tokenizer.json``, and (when ``verify_checksums=True``) SHA-256 mismatches.
    """
    env_src = os.environ if environ is None else environ

    raw_candidate: str | None = None
    if explicit is not None:
        try:
            fspath = os.fspath(explicit)
        except TypeError:
            return None
        if not isinstance(fspath, str):
            return None
        if fspath:
            raw_candidate = fspath

    if raw_candidate is None and "H_MESH_MEMORY_MODEL_DIR" in env_src:
        env_val = env_src["H_MESH_MEMORY_MODEL_DIR"]
        if not isinstance(env_val, str):
            return None
        if env_val:
            raw_candidate = env_val

    if raw_candidate is not None:
        if _has_control_chars(raw_candidate):
            return None
        candidate = Path(raw_candidate)
    else:
        candidate = DEFAULT_MEMORY_MODEL_DIR

    try:
        if has_symlink_component(candidate):
            return None
        dir_stat = os.lstat(candidate)
    except (OSError, UnicodeEncodeError):
        return None
    if not stat.S_ISDIR(dir_stat.st_mode):
        return None

    for filename, expected_sha in MEMORY_MODEL_SHA256.items():
        if not _validate_model_file(
            candidate / filename, expected_sha, verify_checksum=verify_checksums
        ):
            return None

    return candidate
