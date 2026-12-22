"""The office's one shared vector-memory indexer.

One process holds the (single) encoder for the whole office, so memory costs about
one model's RAM no matter how many agents there are. It does two things:

* serves newline-delimited JSON over a local Unix socket,
  ``$H_MESH_RUN_DIR/memory.sock`` (mode ``0600``, same-uid peers only, requests
  capped at 256 KiB): ``ping``, ``stats``, ``index``, ``recall``, ``forget``;
* drains the ``office`` ``mem.queue`` Redis stream, indexing each job with the same
  store (jobs that can never succeed are dropped and logged; transient failures
  stay pending and are retried).

Start it with ``h-mesh-memory-indexer`` (``h-mesh start`` does so when Redis 8
Vector Sets, the ``[memory]`` extra and the model are all present). SIGTERM/SIGINT
close the socket, remove the socket file and join the workers.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
import stat
import struct
import threading
from pathlib import Path
from typing import Any

import redis

from lib.profile_env import has_symlink_component
from lib.vector_memory import (
    MAX_REQUEST_BYTES,
    SOCKET_NAME,
    Encoder,
    VectorMemoryStore,
    agent_scope,
    coerce_scope,
    queue_key,
)

logger = logging.getLogger("memory_indexer")

GROUP = "indexer"
CONNECTION_TIMEOUT = 5.0
MAX_CONNECTIONS = 16
QUEUE_BATCH = 10
QUEUE_BLOCK_MS = 1000
QUEUE_RETRY_SECONDS = 2.0
_INDEX_FIELDS = (
    "scope", "agent", "source_id", "text", "pairs", "ts", "session_id", "context", "source", "cli", "ttl_seconds",
)


class SocketPathError(RuntimeError):
    """The socket path is unsafe (a symlink, or another indexer already serves it)."""


def default_run_dir(tenant: str) -> Path:
    configured = os.environ.get("H_MESH_RUN_DIR")
    return Path(configured) if configured else Path.home() / ".h-mesh" / "run" / tenant


class MemoryIndexer:
    def __init__(
        self, r: redis.Redis, pod: str, tenant: str, run_dir: str | Path, *, encoder: Encoder | None = None,
        store: VectorMemoryStore | None = None,
    ):
        self.r = r
        self.pod, self.tenant = pod, tenant
        self.store = store or VectorMemoryStore(r, pod, tenant, encoder)
        self.run_dir = Path(run_dir)
        self.socket_path = self.run_dir / SOCKET_NAME
        self.stop = threading.Event()
        self._server: socket.socket | None = None
        self._threads: list[threading.Thread] = []
        self._slots = threading.BoundedSemaphore(MAX_CONNECTIONS)
        self._encode_lock = threading.Lock()  # one encoder, one inference at a time: flat RAM
        self.queue_key = queue_key(pod, tenant)
        self.dropped = 0

    # -- socket -------------------------------------------------------------

    def _bind(self) -> socket.socket:
        run_dir = self.run_dir
        if has_symlink_component(run_dir):
            raise SocketPathError(f"{run_dir} has a symlink in its path")
        run_dir.mkdir(parents=True, exist_ok=True)
        if has_symlink_component(self.socket_path):
            raise SocketPathError(f"{self.socket_path} is a symlink")
        try:
            existing = os.lstat(self.socket_path)
        except FileNotFoundError:
            existing = None
        if existing is not None:
            if not stat.S_ISSOCK(existing.st_mode):
                raise SocketPathError(f"{self.socket_path} exists and is not a socket")
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            probe.settimeout(0.5)
            try:
                probe.connect(str(self.socket_path))
            except OSError:
                os.unlink(self.socket_path)  # stale: nobody is listening
            else:
                raise SocketPathError("another memory indexer is already serving this socket")
            finally:
                probe.close()
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        # Mode 0600 from the first instant: bind() creates the file with the umask applied.
        previous = os.umask(0o177)
        try:
            server.bind(str(self.socket_path))
        finally:
            os.umask(previous)
        os.chmod(self.socket_path, 0o600)
        server.listen(MAX_CONNECTIONS)
        server.settimeout(0.5)
        return server

    def start(self) -> None:
        """Bind the socket and start the socket and queue workers (returns at once)."""
        self._server = self._bind()
        for name, target in (("memory-socket", self._serve), ("memory-queue", self._drain_queue)):
            thread = threading.Thread(target=target, name=name, daemon=True)
            thread.start()
            self._threads.append(thread)

    def shutdown(self) -> None:
        self.stop.set()
        server, self._server = self._server, None
        if server is not None:
            try:
                server.close()
            except OSError:
                pass
        for thread in self._threads:
            thread.join(timeout=10)
        self._threads.clear()
        try:
            if stat.S_ISSOCK(os.lstat(self.socket_path).st_mode):
                os.unlink(self.socket_path)
        except OSError:
            pass

    def run_forever(self) -> None:
        self.start()
        try:
            while not self.stop.wait(0.5):
                pass
        finally:
            self.shutdown()

    def _serve(self) -> None:
        server = self._server
        while not self.stop.is_set() and server is not None:
            try:
                conn, _ = server.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            if not self._slots.acquire(blocking=False):
                self._send(conn, {"ok": False, "error": "busy"})
                conn.close()
                continue
            threading.Thread(target=self._connection, args=(conn,), name="memory-conn", daemon=True).start()

    @staticmethod
    def _same_user(conn: socket.socket) -> bool:
        try:
            creds = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        except (OSError, AttributeError):
            return True  # no peer credentials on this platform: the 0600 socket is the guard
        _pid, uid, _gid = struct.unpack("3i", creds)
        return uid == os.geteuid()

    @staticmethod
    def _send(conn: socket.socket, reply: dict[str, Any]) -> None:
        try:
            conn.sendall(json.dumps(reply, separators=(",", ":")).encode("utf-8") + b"\n")
        except OSError:
            pass

    def _reject_oversized(self, conn: socket.socket) -> None:
        """Answer, then swallow what the client is still sending (bounded), so a close does not
        reset the connection and eat the answer."""
        self._send(conn, {"ok": False, "error": "request_too_large"})
        try:
            conn.shutdown(socket.SHUT_WR)
            conn.settimeout(1.0)
            drained = 0
            while drained < 4 * MAX_REQUEST_BYTES:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                drained += len(chunk)
        except OSError:
            pass

    def _connection(self, conn: socket.socket) -> None:
        try:
            conn.settimeout(CONNECTION_TIMEOUT)
            if not self._same_user(conn):
                self._send(conn, {"ok": False, "error": "forbidden"})
                return
            buffer = b""
            while b"\n" not in buffer:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                buffer += chunk
                if len(buffer) > MAX_REQUEST_BYTES + 1:
                    self._reject_oversized(conn)
                    return
            line = buffer.split(b"\n", 1)[0]
            if not line:
                return
            if len(line) > MAX_REQUEST_BYTES:
                self._reject_oversized(conn)
                return
            self._send(conn, self.handle(line))
        except socket.timeout:
            pass
        except OSError:
            pass
        finally:
            conn.close()
            self._slots.release()

    # -- requests -----------------------------------------------------------

    def handle(self, line: bytes) -> dict[str, Any]:
        """One request line to one reply; never raises."""
        try:
            request = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return {"ok": False, "error": "bad_json"}
        if not isinstance(request, dict) or not isinstance(request.get("method"), str):
            return {"ok": False, "error": "bad_request"}
        params = request.get("params", {})
        if not isinstance(params, dict):
            return {"ok": False, "error": "bad_request"}
        method = request["method"]
        try:
            if method == "ping":
                return {"ok": True, "result": {"pong": True, "pod": self.pod, "tenant": self.tenant}}
            if method == "stats":
                return {"ok": True, "result": self.store.stats(params.get("scope", "office"))}
            if method == "index":
                return {"ok": True, "result": self._index(params)}
            if method == "recall":
                return {"ok": True, "result": self._recall(params)}
            if method == "forget":
                return {"ok": True, "result": self._forget(params)}
            return {"ok": False, "error": "unknown_method"}
        except ValueError as exc:
            return {"ok": False, "error": "invalid", "detail": str(exc)[:200]}
        except redis.RedisError:
            return {"ok": False, "error": "redis_unavailable"}
        except Exception as exc:  # the daemon outlives any one bad request
            logger.warning("memory request failed: %s", type(exc).__name__)
            return {"ok": False, "error": "internal"}

    def _index(self, params: dict[str, Any]) -> dict[str, Any]:
        job = {k: params[k] for k in _INDEX_FIELDS if k in params}
        missing = [k for k in ("scope", "source_id", "text") if k not in job]
        if missing:
            raise ValueError(f"missing {', '.join(missing)}")
        with self._encode_lock:
            return self.store.index_record(**job)

    def _recall(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        scopes = params.get("scopes")
        if not isinstance(scopes, list) or not scopes:
            raise ValueError("scopes must be a non-empty list")
        options = {
            k: params[k] for k in (
                "limit", "min_score", "context", "expand_supersession", "supersession_min_score",
            ) if k in params
        }
        with self._encode_lock:
            return self.store.recall(params.get("query"), scopes=[coerce_scope(s) for s in scopes], **options)

    def _forget(self, params: dict[str, Any]) -> dict[str, Any]:
        agent, context, office = params.get("agent"), params.get("context"), params.get("office")
        if office:
            if agent is not None or context is not None:
                raise ValueError("forgetting the office takes no agent or context")
            return {"removed": self.store.forget_office()}
        if agent is None:
            raise ValueError("forget needs an agent or office")
        agent_scope(agent)  # validates (and refuses the shared name)
        if context is not None:
            return {"removed": self.store.forget_context(agent, context)}
        return {"removed": self.store.forget_agent(agent)}

    # -- queue --------------------------------------------------------------

    def _drain_queue(self) -> None:
        while not self.stop.is_set():
            try:
                self._ensure_group()
                self._drain_pending_then_new()
            except redis.RedisError as exc:
                logger.warning("memory queue unavailable: %s", type(exc).__name__)
                self.stop.wait(QUEUE_RETRY_SECONDS)

    def _ensure_group(self) -> None:
        try:
            self.r.xgroup_create(self.queue_key, GROUP, id="0", mkstream=True)
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def _drain_pending_then_new(self) -> None:
        consumer = f"indexer-{os.getpid()}"
        position = "0"  # first our own pending entries (a crash mid-job), then new ones
        while not self.stop.is_set():
            reply = self.r.xreadgroup(
                GROUP, consumer, {self.queue_key: position}, count=QUEUE_BATCH,
                block=QUEUE_BLOCK_MS if position == ">" else None,
            )
            entries = reply[0][1] if reply else []
            if position == "0" and not entries:
                position = ">"
                continue
            retry = False
            for entry_id, fields in entries:
                if self.stop.is_set():
                    return
                outcome = self._process(fields)
                if outcome == "retry":
                    retry = True  # left pending, read again from "0" after a pause
                else:
                    self.r.xack(self.queue_key, GROUP, entry_id)
                    self.r.xdel(self.queue_key, entry_id)
            if retry:
                position = "0"
                self.stop.wait(QUEUE_RETRY_SECONDS)

    def _process(self, fields: dict[Any, Any]) -> str:
        """'done', 'dropped' (can never succeed) or 'retry' (transient)."""
        raw = fields.get(b"job", fields.get("job"))
        try:
            job = json.loads(raw)
            if not isinstance(job, dict):
                raise ValueError("job is not an object")
            with self._encode_lock:
                self.store.index_record(**{k: job[k] for k in _INDEX_FIELDS if k in job})
            return "done"
        except (ValueError, TypeError, KeyError) as exc:
            # Malformed for good: retrying would loop forever on it.
            self.dropped += 1
            logger.warning("dropped a malformed memory job: %s", type(exc).__name__)
            return "dropped"
        except redis.RedisError as exc:
            logger.warning("memory job will be retried: %s", type(exc).__name__)
            return "retry"
        except Exception as exc:  # an encoder failure is transient until proven otherwise
            logger.warning("memory job will be retried: %s", type(exc).__name__)
            return "retry"


def main() -> None:
    from core.logging import configure_logging
    from services.daemon_identity import require_daemon_identity

    pod, tenant = require_daemon_identity()
    configure_logging()
    r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
    from lib.redis_features import supports_vector_sets
    from lib.vector_memory import MiniLMEncoder

    if not supports_vector_sets(r):
        raise SystemExit("memory indexer needs Redis 8 Vector Sets (VADD)")
    try:
        encoder = MiniLMEncoder()
    except RuntimeError as exc:
        raise SystemExit(f"memory indexer cannot start: {exc}") from exc
    indexer = MemoryIndexer(r, pod, tenant, default_run_dir(tenant), encoder=encoder)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: indexer.stop.set())
    try:
        indexer.run_forever()
    except SocketPathError as exc:
        raise SystemExit(f"memory indexer cannot start: {exc}") from exc
    finally:
        r.close()


if __name__ == "__main__":
    main()
