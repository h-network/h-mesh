"""Office port: drain lifecycle envelopes made available by each kick."""

import os
import signal
import subprocess
import sys

import redis

from core.channels import DeadLetter, receive
from core.dispatch import delivery_lock
from core.keys import prefix, validate_segment
from core.logging import configure_logging, log_record
from core.registry import COLLEAGUE_PORT_TYPES, port_type
from lib.agentlifecycle.lifecycle import (
    ProvableLifecycleRejection, pause_agent, resume_agent, start_agent, stop_agent, switch_port,
)
from lib.vector_memory import MemoryClient, VectorMemoryStore, agent_scope
from modules.office import swap_hooks
from modules.tmux.ops import kill_window, run_tmux
from services.memory_indexer import default_run_dir


def _ensure_tmux(command: str, result: tuple[int, str, str]) -> None:
    code, _, stderr = result
    if code != 0:
        raise RuntimeError(f"{command} failed: {stderr}")


def _kick_port_type(r, pod: str, tenant: str, agent: str) -> str:
    """The delivery port to kick for `agent`: its registered colleague type.

    Falls back to tmux (the historical behavior) when the registry value is
    missing, malformed or not a colleague port type.
    """
    try:
        value = port_type(r, pod=pod, tenant=tenant, agent=agent)
        if isinstance(value, str) and value in COLLEAGUE_PORT_TYPES:
            return validate_segment(value)
    except Exception:
        pass
    return "tmux"


def _kick(agent: str, port_type_name: str = "tmux") -> None:
    """Start one independent delivery attempt on `agent`'s own port module."""
    kwargs = {}
    custody_path = os.environ.get("H_MESH_LOG_FILE", "")
    fd_prefix = "/proc/self/fd/"
    if custody_path.startswith(fd_prefix):
        try:
            custody_fd = int(custody_path[len(fd_prefix):])
            os.fstat(custody_fd)
        except (OSError, ValueError):
            pass
        else:
            # The office port itself was kicked by the switch. Keep its
            # custody-only pipe alive through this nested port kick so
            # the child can write to the H_MESH_LOG_FILE it inherited.
            kwargs["pass_fds"] = (custody_fd,)
    subprocess.Popen([sys.executable, "-m", f"modules.{port_type_name}.port", agent], **kwargs)


def _memory_daemon_absent(reply: object) -> bool:
    """True only when ``MemoryClient`` proved connect-time absence (``absent: True``)."""
    return isinstance(reply, dict) and reply.get("absent") is True


def _memory_forget_removed(reply: object) -> int | None:
    """Return validated non-negative ``removed`` count from a successful forget reply, else None."""
    if not isinstance(reply, dict) or reply.get("ok") is not True:
        return None
    result = reply.get("result")
    if not isinstance(result, dict):
        return None
    removed = result.get("removed")
    if type(removed) is not int or removed < 0:
        return None
    return removed


def wipe_agent_vector_memory(r, *, pod: str, tenant: str, agent: str) -> None:
    """Best-effort wipe of ONE agent's private vector memory on retire/purge.

    Tries the running ``memory_indexer`` daemon first (so deletion serialises
    against any in-flight index) and falls back directly to
    :class:`VectorMemoryStore.forget_agent` over Redis ONLY when
    :class:`MemoryClient` proved connect-time absence (``absent: True``).
    Never races a live/busy/timed-out daemon, never touches shared ``office``
    memory, and never raises so retire and purge keep working on Redis 7 or
    when ``memory_indexer`` is stopped.
    """
    try:
        agent_scope(agent)  # validates segment and refuses "office"
    except ValueError:
        return
    try:
        reply = MemoryClient.from_run_dir(default_run_dir(tenant)).forget(agent=agent)
    except Exception as exc:
        try:
            log_record(
                "office", "warning",
                reason=f"memory_indexer forget failed for {agent!r}: {type(exc).__name__}",
            )
        except Exception:
            pass
        return
    if _memory_forget_removed(reply) is not None:
        return
    if not _memory_daemon_absent(reply):
        detail = (
            reply.get("detail") or reply.get("error") or "malformed reply"
            if isinstance(reply, dict)
            else "malformed reply"
        )
        try:
            log_record(
                "office", "warning",
                reason=(
                    f"memory_indexer forget did not complete for {agent!r} "
                    f"({detail}); skipping direct Redis fallback"
                ),
            )
        except Exception:
            pass
        return
    try:
        VectorMemoryStore(r, pod, tenant).forget_agent(agent)
    except Exception as exc:
        try:
            log_record(
                "office", "warning",
                reason=f"direct vector memory cleanup failed for {agent!r}: {type(exc).__name__}",
            )
        except Exception:
            pass


def _lifecycle_opener(operation, **kwargs):
    """Make only pre-mutation validation rejection explicit to receive().

    Lifecycle emits an explicit rejection only from its preflight boundary.
    Exception types observed outside that boundary do not prove whether a
    mutation began; every other exception retains its UNKNOWN semantics.
    """
    try:
        return operation(**kwargs)
    except ProvableLifecycleRejection as exc:
        raise DeadLetter(str(exc)) from exc


def deliver_office(
    r,
    pod: str,
    tenant: str,
    agent: str,
    session_name: str | None = None,
    socket: str | None = None,
    timeout: int = 0,
    blocking: bool = False,
    **kwargs,
) -> None:
    """Drain lifecycle envelopes addressed to the office port."""
    session_name = session_name or os.environ.get("TMUX_SESSION") or tenant
    socket = socket or os.environ.get("TMUX_SOCKET")

    def kill(target: str) -> None:
        _ensure_tmux("kill-window", kill_window(session_name, target, socket=socket))

    def interrupt(target: str) -> None:
        _ensure_tmux(
            "pause send-keys",
            run_tmux("send-keys", "-t", f"{session_name}:{target}", "C-c", socket=socket),
        )

    def resume(target: str) -> None:
        _ensure_tmux(
            "resume send-keys",
            run_tmux(
                "send-keys",
                "-t",
                f"{session_name}:{target}",
                "startAgent --resume",
                "Enter",
                socket=socket,
            ),
        )

    # Account discovery has not been ported to h-mesh. Returning None preserves
    # agentlifecycle's explicit "catalog unavailable" behavior while still
    # validating the profile as a safe key segment.
    def unavailable_profiles(_pod: str, _tenant: str) -> None:
        return None

    def stop(envelope: dict) -> None:
        _lifecycle_opener(
            stop_agent, r=r, pod=pod, tenant=tenant, envelope=envelope, kill_window=kill
        )
        payload = envelope.get("payload") if isinstance(envelope, dict) else None
        target = payload.get("agent") if isinstance(payload, dict) else None
        if isinstance(target, str):
            wipe_agent_vector_memory(r, pod=pod, tenant=tenant, agent=target)

    def kick(target: str) -> None:
        _kick(target, _kick_port_type(r, pod, tenant, target))

    swap = swap_hooks.build_hooks(
        r, pod, tenant, session_name=session_name, socket=socket, kill_window=kill, kick_agent=kick,
    )

    openers = {
        "StartAgent": lambda envelope: _lifecycle_opener(
            start_agent, r=r,
            pod=pod,
            tenant=tenant,
            envelope=envelope,
            replace_window=kill,
            available_profiles=unavailable_profiles,
        ),
        "StopAgent": stop,
        "PauseAgent": lambda envelope: _lifecycle_opener(
            pause_agent, r=r, pod=pod, tenant=tenant, envelope=envelope, interrupt_window=interrupt
        ),
        "ResumeAgent": lambda envelope: _lifecycle_opener(
            resume_agent, r=r,
            pod=pod,
            tenant=tenant,
            envelope=envelope,
            resume_window=resume,
            kick_agent=kick,
        ),
        "SwitchPort": lambda envelope: _lifecycle_opener(
            switch_port, r=r, pod=pod, tenant=tenant, envelope=envelope, hooks=swap
        ),
    }

    receive(
        r,
        pod=pod,
        tenant=tenant,
        agent=agent,
        openers=openers,
        timeout=timeout,
        blocking=blocking,
        module="office",
    )


def main(argv: list[str] | None = None) -> None:
    # First thing in the process, and only in the process: this is the entry
    # point, so it is the one place allowed to set the root logger's level.
    configure_logging()
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    args = sys.argv[1:] if argv is None else argv
    if not args:
        print("usage: python -m modules.office.port <agent>", file=sys.stderr)
        raise SystemExit(1)
    agent = args[0]
    pod = os.environ["POD"]
    tenant = os.environ["TENANT"]
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")

    r = redis.Redis.from_url(redis_url)
    with delivery_lock(r, pod=pod, tenant=tenant, agent=agent):
        if r.get(prefix(pod, tenant, agent=agent, resource="paused")):
            return
        deliver_office(r, pod=pod, tenant=tenant, agent=agent)


if __name__ == "__main__":
    main()
