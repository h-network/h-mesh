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

import contextlib
import errno
import json
import logging
import os
import signal
import socket
import stat
import struct
import threading
import time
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
CONSUMER = "indexer"  # one daemon per office (the socket enforces it): a restart is the same consumer
CLAIM_MIN_IDLE_MS = 30_000  # entries a dead consumer left pending are taken over after this long
MAX_PENDING_PER_CYCLE = 100
SHUTDOWN_SECONDS = 10.0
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


class ShuttingDown(Exception):
    """The daemon is stopping: no new work may commit."""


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
        self._socket_id: tuple[int, int] | None = None  # (st_dev, st_ino) of the socket THIS instance bound
        self._threads: list[threading.Thread] = []
        self._conns: set[socket.socket] = set()
        self._conn_threads: set[threading.Thread] = set()
        self._track = threading.Lock()
        self._slots = threading.BoundedSemaphore(MAX_CONNECTIONS)
        # One lock for every operation that reads or changes memory (index, recall, forget, stats and
        # the queue's indexing): one encoder runs one inference at a time, and a forget can never
        # interleave with an index.
        self._lock = threading.Lock()
        self._last_retry: str | None = None
        self.queue_key = queue_key(pod, tenant)
        self.dropped = 0
        self.store.before_publish = self._check_running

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
            except ConnectionRefusedError:
                # Stale: the file is there and nobody listens. Anything else (a busy backlog, a timeout, a
                # permission error) does not prove that, so it is never grounds to remove a socket.
                current = os.lstat(self.socket_path)
                if (current.st_dev, current.st_ino) != (existing.st_dev, existing.st_ino) or not stat.S_ISSOCK(current.st_mode):
                    raise SocketPathError(f"{self.socket_path} changed while it was being checked") from None
                os.unlink(self.socket_path)
            except OSError as exc:
                raise SocketPathError(
                    f"cannot tell whether {self.socket_path} is in use ({errno.errorcode.get(exc.errno, type(exc).__name__)})"
                ) from None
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
        bound = os.lstat(self.socket_path)
        self._socket_id = (bound.st_dev, bound.st_ino)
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
        """Stop for good within SHUTDOWN_SECONDS: nothing commits once this has returned.

        Closes the listener and every client connection, joins the workers on one shared deadline,
        waits for any operation still holding the lock, and removes only the socket THIS instance
        created.
        """
        self.stop.set()
        deadline = time.monotonic() + SHUTDOWN_SECONDS
        server, self._server = self._server, None
        if server is not None:
            try:
                server.close()
            except OSError:
                pass
        with self._track:
            clients, workers = list(self._conns), list(self._conn_threads)
        for conn in clients:
            for action in (lambda c=conn: c.shutdown(socket.SHUT_RDWR), conn.close):
                try:
                    action()
                except OSError:
                    pass
        for thread in [*self._threads, *workers]:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        # An operation that began before `stop` was set finishes (or we give up at the deadline); one
        # that begins after sees `stop` under the lock and refuses, so none can commit past this point.
        if self._lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            self._lock.release()
        else:
            logger.warning("memory indexer: an operation was still running at the shutdown deadline")
        self._threads.clear()
        self._remove_own_socket()

    def _remove_own_socket(self) -> None:
        bound, self._socket_id = self._socket_id, None
        if bound is None:
            return  # this instance never bound one (a refused start): whatever is there is not ours
        try:
            current = os.lstat(self.socket_path)
            if stat.S_ISSOCK(current.st_mode) and (current.st_dev, current.st_ino) == bound:
                os.unlink(self.socket_path)
        except OSError:
            pass

    def _check_running(self) -> None:
        if self.stop.is_set():
            raise ShuttingDown()

    @contextlib.contextmanager
    def _operation(self):
        """Serialise memory operations; refuse once the daemon is stopping."""
        with self._lock:
            if self.stop.is_set():
                raise ShuttingDown()
            yield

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
            if self.stop.is_set() or not self._slots.acquire(blocking=False):
                self._send(conn, {"ok": False, "error": "shutting_down" if self.stop.is_set() else "busy"})
                conn.close()
                continue
            thread = threading.Thread(target=self._connection, args=(conn,), name="memory-conn", daemon=True)
            with self._track:
                self._conns.add(conn)
                self._conn_threads.add(thread)
            thread.start()

    @staticmethod
    def _same_user(conn: socket.socket) -> bool:
        """Only a peer running as our own user. Fails CLOSED wherever credentials exist but cannot be read."""
        option = getattr(socket, "SO_PEERCRED", None)
        if option is None:
            return True  # no peer credentials on this platform: the 0600 socket is the only guard
        try:
            creds = conn.getsockopt(socket.SOL_SOCKET, option, struct.calcsize("3i"))
            if len(creds) != struct.calcsize("3i"):
                return False
            _pid, uid, _gid = struct.unpack("3i", creds)
        except (OSError, struct.error, TypeError, ValueError):
            return False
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
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass
            with self._track:
                self._conns.discard(conn)
                self._conn_threads.discard(threading.current_thread())
            self._slots.release()

    # -- requests -----------------------------------------------------------

    def handle(self, line: bytes) -> dict[str, Any]:
        """One request line to one reply; never raises."""
        try:
            request = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):  # deeply nested JSON is RecursionError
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
            with self._operation():
                if method == "stats":
                    return {"ok": True, "result": self.store.stats(params.get("scope", "office"))}
                if method == "index":
                    return {"ok": True, "result": self._index(params)}
                if method == "recall":
                    return {"ok": True, "result": self._recall(params)}
                if method == "forget":
                    return {"ok": True, "result": self._forget(params)}
            return {"ok": False, "error": "unknown_method"}
        except ShuttingDown:
            return {"ok": False, "error": "shutting_down"}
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
        return self.store.recall(params.get("query"), scopes=[coerce_scope(s) for s in scopes], **options)

    def _forget(self, params: dict[str, Any]) -> dict[str, Any]:
        """Exactly one selector: `office` is the boolean true, or `agent` (optionally with `context`)."""
        unknown = set(params) - {"agent", "context", "office"}
        if unknown:
            raise ValueError(f"unknown forget selector {sorted(unknown)[0]!r}")
        office = params.get("office")
        if office is not None and type(office) is not bool:
            raise ValueError("office must be the boolean true or false")  # "false" the string is NOT false
        agent, context = params.get("agent"), params.get("context")
        if office:
            if agent is not None or context is not None:
                raise ValueError("forgetting the office takes no agent or context")
            return {"removed": self.store.forget_office()}
        if not isinstance(agent, str):
            raise ValueError("forget needs an agent (a name) or office=true")
        agent_scope(agent)  # validates (and refuses the shared name)
        if context is not None:
            if not isinstance(context, str):
                raise ValueError("context must be a string")
            return {"removed": self.store.forget_context(agent, context)}
        return {"removed": self.store.forget_agent(agent)}

    # -- queue --------------------------------------------------------------

    def _drain_queue(self) -> None:
        while not self.stop.is_set():
            try:
                self._ensure_group()
                self._cycle_forever()
            except redis.RedisError as exc:
                logger.warning("memory queue unavailable: %s", type(exc).__name__)
                self.stop.wait(QUEUE_RETRY_SECONDS)

    def _ensure_group(self) -> None:
        try:
            self.r.xgroup_create(self.queue_key, GROUP, id="0", mkstream=True)
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def _claim_orphans(self) -> None:
        """Take over what another (dead, or older-named) consumer left pending, once it has idled."""
        start = "0-0"
        for _ in range(MAX_PENDING_PER_CYCLE):
            reply = self.r.xautoclaim(
                self.queue_key, GROUP, CONSUMER, min_idle_time=CLAIM_MIN_IDLE_MS, start_id=start, count=QUEUE_BATCH,
            )
            if not reply:
                return
            start = reply[0].decode() if isinstance(reply[0], bytes) else str(reply[0])
            if start == "0-0":
                return

    def _cycle_forever(self) -> None:
        """Each cycle: retry what is pending once, THEN read new entries, THEN back off if anything
        had to be retried. A job that keeps failing therefore never starves the ones behind it."""
        while not self.stop.is_set():
            self._claim_orphans()
            retry = False
            position, handled = "0", 0
            while not self.stop.is_set() and handled < MAX_PENDING_PER_CYCLE:
                reply = self.r.xreadgroup(GROUP, CONSUMER, {self.queue_key: position}, count=QUEUE_BATCH)
                entries = reply[0][1] if reply else []
                if not entries:
                    break
                for entry_id, fields in entries:
                    position = entry_id.decode() if isinstance(entry_id, bytes) else str(entry_id)
                    handled += 1
                    retry |= self._settle(entry_id, fields)
            reply = self.r.xreadgroup(
                GROUP, CONSUMER, {self.queue_key: ">"}, count=QUEUE_BATCH, block=None if retry else QUEUE_BLOCK_MS,
            )
            for entry_id, fields in (reply[0][1] if reply else []):
                if self.stop.is_set():
                    return
                retry |= self._settle(entry_id, fields)
            if retry:
                self.stop.wait(QUEUE_RETRY_SECONDS)

    def _settle(self, entry_id: Any, fields: dict[Any, Any]) -> bool:
        """Process one entry; acknowledge and delete it unless it must be retried. True = retry."""
        outcome = self._process(fields)
        if outcome == "retry":
            return True
        self.r.xack(self.queue_key, GROUP, entry_id)
        self.r.xdel(self.queue_key, entry_id)
        return False

    def _retry(self, reason: str) -> str:
        if reason != self._last_retry:  # one line per change, not one per attempt
            self._last_retry = reason
            logger.warning("memory job left pending, will retry: %s", reason)
        return "retry"

    def _process(self, fields: dict[Any, Any]) -> str:
        """'done', 'dropped' (can never succeed) or 'retry' (left pending, nothing acknowledged)."""
        raw = fields.get(b"job", fields.get("job"))
        try:
            if isinstance(raw, str):
                raw = raw.encode("utf-8")
            if not isinstance(raw, bytes) or len(raw) > MAX_REQUEST_BYTES:
                raise ValueError("missing or oversized job")
            job = json.loads(raw)
            if not isinstance(job, dict):
                raise ValueError("job is not an object")
            with self._operation():
                result = self.store.index_record(**{k: job[k] for k in _INDEX_FIELDS if k in job})
        except ShuttingDown:
            return "retry"  # leave it pending for the next run
        except (ValueError, TypeError, KeyError, RecursionError, UnicodeDecodeError) as exc:
            # Malformed for good (bad JSON, too deep, wrong shape, invalid names): retrying would loop forever.
            self.dropped += 1
            logger.warning("dropped a malformed memory job: %s", type(exc).__name__)
            return "dropped"
        except redis.RedisError as exc:
            return self._retry(type(exc).__name__)
        except Exception as exc:  # an encoder failure is transient until proven otherwise
            return self._retry(type(exc).__name__)
        if result.get("indexed") or result.get("reason") in ("duplicate", "empty"):
            self._last_retry = None
            return "done"
        if result.get("reason") == "interrupted":
            self.dropped += 1  # forgotten while it was being indexed: the forget wins
            return "dropped"
        # in_progress, redis_unavailable, vector_sets_unsupported: nothing was indexed, so nothing may be acked.
        return self._retry(str(result.get("reason")))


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
