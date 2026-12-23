"""Report tenant stalls and blocked deliveries without repairing either."""

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from pathlib import Path

import redis

from core.envelope import EnvelopeError, build, encode
from core.keys import prefix, validate_segment
from core.logging import log_record, mirror
from core.policy import require_allowed
from core.queues import admit_ingress
from core.registry import COLLEAGUE_PORT_TYPES, TUI_PORT_TYPES, is_interoffice, is_member, members, port_type
from lib import openshell_clusters
from lib.profile_env import cli_config_dir
from modules.openshell.naming import sandbox_name as openshell_sandbox_name
from modules.openshell.naming import workspace_name as openshell_workspace_name
from modules.tmux import deliver_tmux, run_tmux
from modules.tmux.context_monitor import ContextMonitor, parse_poll_seconds
from modules.watchdog.activity import ActivityTailer
from modules.watchdog.presence import PresenceSampler
from modules.watchdog.verification import DeliveryVerifier

# How long a lead-port child gets to exit on SIGTERM at shutdown before SIGKILL.
KICK_STOP_GRACE_SECONDS = 5.0
DEFAULT_SANDBOX_CHECK_INTERVAL_SECONDS = 30.0
DEFAULT_SANDBOX_RPC_TIMEOUT_SECONDS = 5.0
DEFAULT_SANDBOX_STARTUP_GRACE_SECONDS = 15.0
_SANDBOX_READY_STRINGS = frozenset({"ready", "sandbox_phase_ready"})


def _sandbox_ready_phase_int() -> int:
    try:
        from openshell._proto import openshell_pb2

        val = getattr(openshell_pb2, "SANDBOX_PHASE_READY", 2)
        return val if isinstance(val, int) and not isinstance(val, bool) else 2
    except Exception:
        return 2


def _sandbox_is_ready(sandbox: object) -> bool:
    """True iff `sandbox.status.phase` is explicitly READY (int or string enum)."""
    status = getattr(sandbox, "status", None)
    phase = getattr(status, "phase", None)
    if phase is None:
        return False
    if isinstance(phase, int) and not isinstance(phase, bool):
        return phase == _sandbox_ready_phase_int()
    if isinstance(phase, str):
        return phase.strip().lower() in _SANDBOX_READY_STRINGS
    return False


def _parse_sandbox_interval(raw: str | None) -> float:
    if raw is None or not str(raw).strip():
        return DEFAULT_SANDBOX_CHECK_INTERVAL_SECONDS
    try:
        value = float(str(raw).strip())
    except ValueError:
        return DEFAULT_SANDBOX_CHECK_INTERVAL_SECONDS
    if value <= 0 or value != value or value == float("inf"):
        return 0.0
    return max(1.0, value)


def _parse_finite_float_env(raw: str | None, default: float, *, minimum: float) -> float:
    if raw is None or not str(raw).strip():
        return default
    try:
        value = float(str(raw).strip())
    except ValueError:
        return default
    if value != value or value == float("inf") or value == float("-inf") or value < minimum:
        return default
    return value


def _safe_hget_text(r, key: str, field: str) -> str | None:
    raw = r.hget(key, field)
    if raw is None:
        return None
    if isinstance(raw, bytes):
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return str(raw)


def _text(value) -> str | None:
    if value is None:
        return None
    return value.decode() if isinstance(value, bytes) else str(value)


def _timestamp(value) -> datetime | None:
    value = _text(value)
    if not value:
        return None
    try:
        if value.replace(".", "", 1).isdigit():
            number = float(value)
            if number > 10_000_000_000:
                number /= 1000
            return datetime.fromtimestamp(number, tz=timezone.utc)
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, OSError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _fields(raw: dict) -> dict[str, str]:
    return {_text(key): _text(value) for key, value in raw.items()}


# ⚠ MODULE LEVEL, not class attributes, and _error_category is a bare
# function, not a Watchdog classmethod -- deliberately, even though it
# reads like it belongs on the class. `_error` is a @staticmethod that
# several tests borrow directly (`_error = staticmethod(Watchdog._error)`
# on a double that is NOT a Watchdog) after monkeypatching the module-
# level `Watchdog` name itself (`self._set(service, "Watchdog", Double)`).
# A reference to `Watchdog._error_category` inside `_error`'s own body
# would resolve through that same monkeypatched global at call time and
# raise AttributeError on the double, not on the real class -- found by
# running the existing suite, not by inspection. A bare module-level name
# has no such dependency: it always means this file's own function,
# regardless of what `service.Watchdog` currently points to.

# Watchdog's OWN coding mistakes -- Python's vocabulary, and by identity
# ours, never remote-caused. Deliberately excludes ValueError/RuntimeError
# even though both are builtins: libraries raise them constantly for
# malformed/remote-caused input (a JSON decode failure is a ValueError
# subclass; a Redis protocol failure can surface as RuntimeError), so
# treating either as "ours" would send an operator hunting a defect in
# this module's own code for someone else's bad data -- worse than not
# classifying it at all.
_INTERNAL_ERROR_TYPES: tuple[type[BaseException], ...] = (
    NameError, AttributeError, TypeError, KeyError, IndexError,
    UnboundLocalError, ZeroDivisionError, AssertionError, ImportError,
)

# Known-safe categories for exceptions that are NOT ours -- a small,
# closed, hardcoded set of literals this module owns, exactly like
# Watchdog._admission_error_category. A separate table from that one (not
# a shared function) because the two sinks see genuinely different
# exception surfaces: this one covers all 14 _error() call sites --
# Redis, subprocess/tmux, envelope building, JSON parsing -- not just one
# Lua-eval admission path. Forcing one classifier to cover both would
# mean either admission's categories leaking into unrelated jobs or this
# table's broader categories diluting admission's precise ones.
_EXTERNAL_ERROR_CATEGORIES: tuple[tuple[type[BaseException], str], ...] = (
    (redis.exceptions.RedisError, "redis-error"),
    (ConnectionError, "connection-error"),
    (TimeoutError, "timeout"),
    (OSError, "os-error"),  # covers subprocess.run failures (e.g. tmux binary missing)
)


def _error_category(exc: BaseException) -> str:
    """A wrapper-owned CATEGORY for _error()'s durable `reason` -- never
    str(exc), and never the exception's own class name unless its EXACT
    type (not merely isinstance) is one of ours.

    isinstance decides the BRANCH: a subclass of one of our own bug types
    is still our bug, so it still routes to the internal-error case. Exact
    type identity decides the NAME: a dynamically constructed subclass
    (`type(sentinel, (NameError,), {})`) is an instance of NameError and
    would pass isinstance, but its `__class__.__name__` can carry
    attacker-chosen text -- so the name is only emitted when `type(exc)`
    IS one of the hardcoded literals above, never merely `isinstance`.
    Anything merely derived reports "internal-error (derived)" instead of
    trusting that name. This loses one identifier in a rare case (a real
    subclass of our own bug types) and closes the whole class of attack.

    ⚠ "Exact type identity" means `is`, not `in`/`==`. A first version of
    this used `type(exc) in _INTERNAL_ERROR_TYPES` -- `in` on a tuple
    compares with `==`, and `type(exc) == some_builtin_type` invokes
    `type(exc)`'s own METACLASS `__eq__` (the metaclass of a CLASS object
    is what defines how that class compares, the same way an instance's
    class defines how the instance compares). A custom exception whose
    metaclass overrides `__eq__` to raise crashed this function entirely
    -- reviewer's exact finding. `is` performs no method dispatch at all
    (a pointer comparison at the interpreter level), so it cannot be
    hijacked by any override on either side, hostile or not. `isinstance`
    below is unaffected by this specific attack: it dispatches on the
    METACLASS OF THE TYPES BEING CHECKED AGAINST (our own hardcoded
    builtins, always plain `type`), not on `type(exc)`'s metaclass, so a
    hostile metaclass on `exc`'s own class has no hook to reach through it.

    Diagnostic value after this fix: `job` (already on every _error()
    record) says WHERE; this category says roughly WHAT KIND. That pair
    is deliberately all that's promised -- no free text, no exception
    args, no traceback. This is a logging-only distinction: it does not
    change retry/scheduling, every _error() call site's caller reruns on
    its own next scheduled cycle regardless of category.
    """
    if any(type(exc) is internal_type for internal_type in _INTERNAL_ERROR_TYPES):
        return f"internal-error ({type(exc).__name__})"
    if isinstance(exc, _INTERNAL_ERROR_TYPES):
        return "internal-error (derived)"
    for exc_type, category in _EXTERNAL_ERROR_CATEGORIES:
        if isinstance(exc, exc_type):
            return category
    return "external-error"


class Watchdog:
    def __init__(
        self,
        r,
        *,
        pod: str,
        tenant: str,
        session_name: str,
        socket: str | None = None,
        stall_seconds: float = 600,
        silence_seconds: float = 300,
        cooldown_seconds: int = 3600,
        credential_warn_days: int = 7,
        doing_alert_seconds: float = 900,
        todo_alert_seconds: float = 300,
        hold_alert_seconds: float = 3600,
        unreplied_alert_seconds: float = 60,
        ingress_max: int = 300,
        ack_loop_threshold: int = 3,
        ack_loop_window_seconds: float = 120,
        home_root: str | Path | None = None,
        context_monitor: ContextMonitor | None = None,
        sandbox_check_interval_seconds: float = DEFAULT_SANDBOX_CHECK_INTERVAL_SECONDS,
        sandbox_rpc_timeout_seconds: float = DEFAULT_SANDBOX_RPC_TIMEOUT_SECONDS,
        sandbox_startup_grace_seconds: float = DEFAULT_SANDBOX_STARTUP_GRACE_SECONDS,
        openshell_client_factory: Callable[..., object] | None = None,
    ):
        self.r = r
        self.pod = pod
        self.tenant = tenant
        self.session_name = session_name
        self.socket = socket
        self.stall_seconds = stall_seconds
        self.silence_seconds = silence_seconds
        self.cooldown_seconds = cooldown_seconds
        self.credential_warn_days = credential_warn_days
        self.doing_alert_seconds = doing_alert_seconds
        self.todo_alert_seconds = todo_alert_seconds
        self.hold_alert_seconds = hold_alert_seconds
        self.unreplied_alert_seconds = unreplied_alert_seconds
        self.ingress_max = ingress_max
        self.ack_loop_threshold = ack_loop_threshold
        self.ack_loop_window_seconds = ack_loop_window_seconds
        self._explicit_home_root = home_root is not None
        self.home_root = Path(home_root) if home_root is not None else Path.home()
        self._reported_blocks: set[tuple[str, str, str]] = set()
        self.context_monitor = context_monitor
        self._context_lock = threading.Lock()
        self._context_thread: threading.Thread | None = None
        self._context_stop = threading.Event()
        self.sandbox_check_interval_seconds = sandbox_check_interval_seconds
        self.sandbox_rpc_timeout_seconds = max(0.1, float(sandbox_rpc_timeout_seconds))
        self.sandbox_startup_grace_seconds = max(0.0, float(sandbox_startup_grace_seconds))
        self._openshell_client_factory = openshell_client_factory
        self._sandbox_lock = threading.Lock()
        self._sandbox_thread: threading.Thread | None = None
        self._sandbox_stop = threading.Event()
        self._sandbox_first_missing: dict[tuple[str, str], float] = {}
        self._last_presence_observed_at: float | None = None
        self._presence_stale_seconds: float = 15.0
        # In-flight lead-port kicks, one slot per (port_type, lead): see `_kick_port`.
        self._kick_lock = threading.Lock()
        self._kicks: dict[tuple[str, str], dict] = {}
        self._kicks_stopped = False

    def record_presence_observed(self, *, monotonic_now: float | None = None) -> None:
        """Record a clean ActivityTailer + PresenceSampler pass so rollover knows presence is fresh."""
        self._last_presence_observed_at = time.monotonic() if monotonic_now is None else monotonic_now

    def is_presence_fresh(self, *, max_age_seconds: float | None = None, monotonic_now: float | None = None) -> bool:
        """True iff presence observers completed cleanly within the staleness window."""
        ts = self._last_presence_observed_at
        if ts is None:
            return False
        limit = self._presence_stale_seconds if max_age_seconds is None else max_age_seconds
        now_m = time.monotonic() if monotonic_now is None else monotonic_now
        return (now_m - ts) <= limit

    def poll_context(self, *, now: datetime | None = None) -> dict:
        """Best-effort interactive tmux context monitor + opt-in rollover pass."""
        try:
            monitor = self.context_monitor
            if monitor is None:
                monitor = ContextMonitor(
                    self.r,
                    pod=self.pod,
                    tenant=self.tenant,
                    session_name=self.session_name,
                    socket=self.socket,
                    home_dir=self.home_root if self._explicit_home_root else None,
                    stop_event=self._context_stop,
                    ingress_max=self.ingress_max,
                    presence_fresh=self.is_presence_fresh,
                )
                self.context_monitor = monitor
            return monitor.tick(now=now)
        except Exception as exc:
            self._error("context_monitor", exc)
            return {}

    def trigger_context_poll(self) -> bool:
        """Start at most one non-blocking background context pass; skip if previous pass still runs."""
        if self._context_stop.is_set():
            return False
        with self._context_lock:
            if self._context_thread is not None and self._context_thread.is_alive():
                return False
            thread = threading.Thread(
                target=self.poll_context,
                name="watchdog-context-monitor",
                daemon=True,
            )
            self._context_thread = thread
            thread.start()
            return True

    def stop_context_monitor(self, timeout: float = 5.0) -> None:
        """Signal any in-flight context monitor pass to stop and wait up to `timeout` seconds."""
        self._context_stop.set()
        with self._context_lock:
            thread = self._context_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

    def trigger_sandbox_check(self) -> bool:
        """Start at most one non-blocking background OpenShell liveness pass; skip if already running."""
        if self._sandbox_stop.is_set():
            return False
        with self._sandbox_lock:
            if self._sandbox_thread is not None and self._sandbox_thread.is_alive():
                return False
            thread = threading.Thread(
                target=self._run_sandbox_check_safe,
                name="watchdog-sandbox-monitor",
                daemon=True,
            )
            self._sandbox_thread = thread
            thread.start()
            return True

    def _run_sandbox_check_safe(self) -> None:
        try:
            self.check_sandboxes()
        except Exception as exc:
            self._error("sandbox_monitor", exc)

    def stop_sandbox_monitor(self, timeout: float = 5.0) -> None:
        """Signal any in-flight OpenShell liveness pass to stop and wait up to `timeout` seconds."""
        self._sandbox_stop.set()
        with self._sandbox_lock:
            thread = self._sandbox_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

    def _registry_agents(self, allowed_port_types: frozenset[str]) -> list[str]:
        """Return enrolled agents matching `allowed_port_types`, isolating corrupt UTF-8/segment entries."""
        registry_key = prefix(self.pod, self.tenant, resource="registry")
        raw_keys = self.r.hkeys(registry_key) or []
        found: list[str] = []
        for raw_key in raw_keys:
            try:
                name = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else str(raw_key)
                validate_segment(name)
                raw_pt = self.r.hget(registry_key, name)
                if raw_pt is None:
                    continue
                pt = raw_pt.decode("utf-8") if isinstance(raw_pt, bytes) else str(raw_pt)
                if pt in allowed_port_types:
                    found.append(name)
            except (UnicodeDecodeError, KeyError, ValueError, TypeError):
                continue
        return sorted(set(found))

    def _agents(self) -> list[str]:
        return self._registry_agents(TUI_PORT_TYPES)

    def _colleagues(self) -> list[str]:
        return self._registry_agents(COLLEAGUE_PORT_TYPES)

    def _window_activity(self) -> dict[str, int]:
        rc, output, _ = run_tmux(
            "list-windows",
            "-t",
            self.session_name,
            "-F",
            "#{window_name}\t#{window_activity}",
            socket=self.socket,
        )
        if rc:
            return {}
        result = {}
        for line in output.splitlines():
            try:
                name, activity = line.rsplit("\t", 1)
                result[name] = int(activity)
            except ValueError:
                continue
        return result

    def _alert(self, record: dict) -> None:
        # alert_id is minted here, once, so the alerts stream and the office event
        # stream carry the same id for the same alert (a client dedups on it).
        record = {**record, "writer": "watchdog", "alert_id": uuid.uuid4().hex}
        raw = json.dumps(record, separators=(",", ":"))
        self.r.xadd(
            prefix(self.pod, self.tenant, resource="alerts"),
            {"alert": raw},
            maxlen=1000,
            approximate=True,
        )
        try:
            # The office-wide event stream (`GET /events/stream`) carries alerts too.
            self.r.xadd(
                prefix(self.pod, self.tenant, resource="events"),
                {"data": json.dumps({**record, "event": "alert"}, separators=(",", ":"))},
                maxlen=1000,
                approximate=True,
            )
        except Exception:
            pass
        print(raw, flush=True)
        # ⚠ Both `print` and `mirror` are required here. Container stdout and
        # the Redis stream both die with the container, so without the durable
        # mirror a credential or stall alert leaves no trace after teardown.
        mirror(raw)

    @staticmethod
    def _error(job: str, exc: BaseException) -> None:
        # ⚠ This is the LAST layer: every one of _error()'s 14 call sites is
        # itself inside a try/except reporting a failure THROUGH this
        # function, including main()'s own outermost per-phase catches --
        # nothing downstream catches a failure of the failure-reporter
        # itself. A rule adopted the same day this function was touched:
        # the last layer in a chain must be allowed to fail silently, or it
        # becomes the new hole. `except Exception`, deliberately not a
        # truly bare `except:` -- SystemExit/KeyboardInterrupt/
        # GeneratorExit are BaseException, not Exception, and must still
        # propagate rather than be swallowed by a failure-reporting sink.
        #
        # _error_category is total by construction (type()-identity via
        # `is` and isinstance, never equality/hashing on the exception's
        # own class -- see its own docstring for the metaclass-`__eq__`
        # crash reviewer found in an earlier version that used `in`,
        # proven fixed in test_error_category_never_raises_on_hostile_input,
        # not just claimed), so THIS guard is defense against something
        # outside _error_category's own control -- a full disk, a closed
        # stdout, a future change to this function that adds a real
        # failure mode.
        try:
            raw = json.dumps(
                {
                    "module": "watchdog",
                    "event": "error",
                    "writer": "watchdog",
                    "job": job,
                    "reason": _error_category(exc),
                },
                separators=(",", ":"),
            )
            print(raw, flush=True)
            mirror(raw)
        except Exception:
            pass

    def _ticket(self, agent: str) -> dict | None:
        raw = self.r.lindex(prefix(self.pod, self.tenant, agent, "tasks.doing"), 0)
        try:
            ticket = json.loads(_text(raw))
        except (TypeError, json.JSONDecodeError):
            return None
        return ticket if isinstance(ticket, dict) else None

    def _presence(self, agent: str) -> dict[str, str]:
        return _fields(self.r.hgetall(prefix(self.pod, self.tenant, agent, "presence")) or {})

    def _blocked(self, agent: str, now: datetime) -> dict | None:
        blocked = _fields(self.r.hgetall(prefix(self.pod, self.tenant, agent, "blocked")) or {})
        since = _timestamp(blocked.get("since"))
        if since is None:
            return None
        return {
            "since": blocked["since"],
            "stream_id": blocked.get("stream_id", ""),
            "unconsumed_s": max(0, int((now - since).total_seconds())),
        }

    def _check_blocked(self, agents: list[str], now: datetime) -> None:
        current = set()
        for agent in agents:
            blocked = self._blocked(agent, now)
            if blocked is None:
                continue
            identity = (agent, blocked["since"], blocked["stream_id"])
            current.add(identity)
            if identity in self._reported_blocks:
                continue
            self._alert({"v": 1, "ts": _iso(now), "kind": "blocked", "agent": agent, **blocked})
        self._reported_blocks.intersection_update(current)
        self._reported_blocks.update(current)

    def _last_activity_event(self, agent: str) -> dict | None:
        """The most recent activity event's `kind` (and `tool`, if any).

        ⚠ A best-effort signal for `_check_stalls`, not a verdict. An agent
        whose last recorded action was `output` most plausibly finished a
        turn and is waiting on a reply -- from the lead, from a client, from
        anything -- rather than being wedged mid-task; `input`/`tool` reads
        the opposite way. This does NOT distinguish "waiting on the lead"
        specifically (that needs a real signal, e.g. peer-to-peer unreplied
        tracking symmetric to `core.channels`' existing api-to-tmux one,
        which does not exist yet) — it is only ever attached to the alert as
        extra context for a human to weigh, never used to suppress it. See
        `_check_stalls`'s docstring for why suppressing outright was rejected.
        """
        entries = self.r.xrevrange(
            prefix(self.pod, self.tenant, agent, "activity"), max="+", min="-", count=1
        )
        for _, raw_fields in entries:
            raw = _fields(raw_fields).get("event")
            try:
                event = json.loads(raw)
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(event, dict) or event.get("kind") not in ("input", "output", "tool"):
                continue
            result = {"kind": event["kind"]}
            if event["kind"] == "tool" and isinstance(event.get("tool"), str):
                result["tool"] = event["tool"]
            return result
        return None

    def _port_type_of(self, agent: str) -> str:
        """The agent's port type for the stall check; anything unreadable counts as `tmux` (the original rule)."""
        try:
            return port_type(self.r, pod=self.pod, tenant=self.tenant, agent=agent) or "tmux"
        except Exception:
            return "tmux"

    def _check_stalls(self, agents: list[str], windows: dict[str, int], now: datetime) -> None:
        """Report an old, non-working, silent ticket as `stalled`; `agents` are colleagues of any port type.

        A `tmux` agent is judged by its window's silence as before. A `headless` / `openshell` one has no
        window: it is judged by `doing_age_s` and presence alone (see the port-type branch below), reports
        `no_output_s: null` and never `window_missing`.

        ⚠ This three-signal check cannot tell "genuinely stuck" from "idle
        because it's waiting on a reply" -- an agent that asked the lead a
        question and is legitimately waiting looks identical to a wedged one
        by ticket-age + non-working presence + silent window alone. The
        `blocked` mechanism (`verification.DeliveryVerifier`) answers a
        narrower, different question (was a SPECIFIC paste TO this agent
        confirmed), and `unreplied` only ever tracks api-client traffic, not
        peer tmux-to-tmux waiting -- there is no existing signal for "this
        agent is waiting on the lead specifically."

        Deliberately NOT inventing that signal here, and deliberately NOT
        suppressing the alert for this ambiguity either: an alert dismissed
        as noise once was in fact correct (an agent had taken a ticket and
        worked something else for 30 minutes) -- the goal is fewer FALSE
        alerts, not fewer alerts, and guessing wrong in the direction of
        silence is worse than an occasional alert a human discounts in two
        seconds. So the record below carries `last_activity_kind` (and
        `last_activity_tool`, for a tool call) as honest extra context — an
        agent whose last recorded action was `output` most plausibly ended a
        turn and could be waiting on someone, `input`/`tool` reads the
        opposite way — for the LEAD to weigh, not for the watchdog to decide.
        A real fix needs a real signal: peer-to-peer unreplied tracking in
        `core.channels.send()`, symmetric to its existing api-to-tmux one.
        That is out of this module's scope, the same way the ack-loop
        family's `acks` writer is (see `_check_ack_loop`).
        """
        now_s = now.timestamp()
        for agent in agents:
            ticket = self._ticket(agent)
            if not ticket or not isinstance(ticket.get("title"), str):
                continue
            started = _timestamp(ticket.get("started_ts"))
            if started is None:
                continue
            doing_age = int((now - started).total_seconds())
            if doing_age < self.stall_seconds:
                continue

            presence = self._presence(agent)
            if presence.get("state") == "working":
                continue
            unchecked = []
            last_activity = _timestamp(presence.get("last_activity"))
            if presence.get("state") == "unknown" or last_activity is None:
                no_activity = None
                unchecked.append("activity")
            else:
                no_activity = max(0, int((now - last_activity).total_seconds()))

            if self._port_type_of(agent) != "tmux":
                # A headless or openshell colleague has no terminal window, so there is no window-silence
                # signal: `no_output_s` is null and `window_missing` is never set. What it has is presence
                # (its port writes `working` / `idle` and `last_activity` around every run): an `idle`
                # agent whose last activity is at least `silence_seconds` old, or one with no readable
                # activity at all (`unchecked: ["activity"]`), is the same "old ticket, nothing happening".
                no_output = None
                window_missing = False
                if no_activity is not None and no_activity < self.silence_seconds:
                    continue
            else:
                window_activity = windows.get(agent)
                if window_activity is None:
                    no_output = None
                    window_missing = True
                else:
                    no_output = max(0, int(now_s - window_activity))
                    window_missing = False
                    if no_output < self.silence_seconds:
                        continue

            ticket_id = ticket.get("id")
            if not isinstance(ticket_id, str) or not ticket_id:
                continue
            alerted_key = prefix(self.pod, self.tenant, agent, "alerted")
            if _text(self.r.get(alerted_key)) == ticket_id:
                continue
            record = {
                "v": 1,
                "ts": _iso(now),
                "kind": "stalled",
                "agent": agent,
                "ticket": ticket["title"],
                "doing_age_s": doing_age,
                "no_activity_s": no_activity,
                "no_output_s": no_output,
                "unchecked": unchecked,
            }
            if window_missing:
                record["window_missing"] = True
            blocked = self._blocked(agent, now)
            if blocked is not None:
                record["blocked"] = blocked
            last_event = self._last_activity_event(agent)
            if last_event is not None:
                record["last_activity_kind"] = last_event["kind"]
                if "tool" in last_event:
                    record["last_activity_tool"] = last_event["tool"]
            self._alert(record)
            self.r.set(alerted_key, ticket_id, ex=self.cooldown_seconds)

    def _lead(self) -> str | None:
        return _text(self.r.get(prefix(self.pod, self.tenant, resource="lead")))

    # ⚠ The COMPLETE, closed vocabulary for every lead-alert record
    # _notify_lead can ever produce. `event`, `evidence`, and the `reason`
    # WORDING are all owned here -- a caller never supplies any of the
    # three as free text. This is the third narrowing of this same defect:
    # first a caller could contradict a correct `evidence` tag via
    # `outcome`/`title`/`old_title` (closed by not exposing those
    # parameters); then via an arbitrary `event` string or free `reason`
    # prose (reviewer's next counterexample: event="lead_alert_delivered"
    # with evidence="admitted" -- a delivery claim in the field naming the
    # record, which nothing was checking). Closing individual fields one at
    # a time kept relocating the same overclaim into whichever field was
    # still open. The actual fix: if a caller can pass a string that reaches
    # the record, the caller owns the vocabulary, not this module. So no
    # caller-supplied string reaches the record at all -- only a `kind` key
    # into this table, and structured values to fill each template's named
    # placeholders.
    #
    # ⚠ A fourth leak, found by reviewer AFTER the above closed event/
    # evidence/reason-wording: closing the SENTENCE FRAME is not the same
    # as closing its CONTENT. The "unknown" template used to interpolate
    # `{detail}` from a caller-supplied `detail=str(exc)` -- a fixed
    # template around free text is still free text reaching the record.
    # `str(exc)` is remote-influenced BY CONSTRUCTION: a Redis/proxy
    # exception's message can embed a connection string, a key name, or
    # arbitrary backend text nothing here can bound, the same content-leak
    # class the relay branch hit repeatedly the same day. The provenance
    # question, asked of every placeholder below, not just the one that
    # already failed it once: *could this value be influenced by anything
    # outside this process?*
    #   {lead}         -- a registered agent name, only ever set by an
    #                      authenticated `office` admin action. Already
    #                      carried by this same record's `destination`
    #                      field regardless, so this adds no new exposure.
    #   {category}     -- see _admission_error_category below: a small,
    #                      closed set of literals this module hardcodes by
    #                      isinstance, never the exception's own message or
    #                      even its own class name (that vocabulary would
    #                      belong to redis-py, not to this module).
    #   {depth}        -- a plain int, admit_ingress's own ingress-length
    #                      count. Never text.
    #   {ingress_max}  -- a plain int, this instance's own configured
    #                      constant. Never text.
    _LEAD_ALERT_TEMPLATES: dict[str, tuple[str, str, str | None]] = {
        # kind -> (event, evidence, reason template or None)
        "no_lead_unregistered": (
            "lead_alert_no_lead", "no_lead", "lead {lead!r} is not a registered agent",
        ),
        "no_lead_wrong_port_type": (
            "lead_alert_no_lead", "no_lead", "lead {lead!r} port_type is not a colleague type (tmux, headless or openshell)",
        ),
        "unknown": (
            "lead_alert_unknown", "unknown",
            "admission outcome UNKNOWN after a {category}",
        ),
        "capacity": (
            "lead_alert_capacity", "rejected",
            "lead ingress full: depth {depth} has reached INGRESS_MAX {ingress_max}",
        ),
        "admitted": ("lead_alert_admitted", "admitted", None),
    }

    # ⚠ A CLOSED, hardcoded mapping from exception type to a category THIS
    # MODULE names -- never `type(exc).__name__` (that name belongs to
    # whichever library raised it, and is not a vocabulary this module has
    # reviewed for safety to log durably) and never `str(exc)` (that
    # message can embed arbitrary backend/remote text; see the template
    # comment above). Checked most-specific-first; anything unrecognized
    # -- including a non-Redis exception admit_ingress was never expected
    # to raise -- falls through to "unexpected_error" rather than widening
    # what gets logged to cover it.
    _ADMISSION_ERROR_CATEGORIES: tuple[tuple[type[BaseException], str], ...] = (
        (redis.exceptions.RedisError, "redis_error"),
        (ConnectionError, "connection_error"),
        (TimeoutError, "timeout"),
    )

    @classmethod
    def _admission_error_category(cls, exc: BaseException) -> str:
        for exc_type, category in cls._ADMISSION_ERROR_CATEGORIES:
            if isinstance(exc, exc_type):
                return category
        return "unexpected_error"

    # ⚠ The ONLY way _notify_lead may log anything about a lead-alert
    # attempt. `kind` is required (no default) and must be a key in
    # _LEAD_ALERT_TEMPLATES -- an unrecognized or omitted `kind` is a
    # KeyError/TypeError at the call, immediately, not a malformed or
    # untagged record reaching the log. `**context` fills the chosen
    # template's named placeholders with structured values (a lead name, a
    # closed error CATEGORY, a queue depth) -- never a caller-composed
    # sentence, and never a value with unbounded provenance like an
    # exception's own message (see the provenance audit above
    # _LEAD_ALERT_TEMPLATES).
    #
    # This is checked two ways, not one, per the lesson that a guarantee
    # asserted at a boundary wider than the mechanism enforcing it is not a
    # guarantee: `evidence` used to be a keyword-only parameter with no
    # default, and the claim was "an omitted tag fails at the call, which
    # the AST test catches before it ships." The AST test only checked the
    # CALL TARGET's name, never its arguments -- a call missing `evidence=`
    # passed the static check and would only have raised in production, the
    # first time that path executed. Falsified before trusting it fixed:
    # see tests.test_watchdog's LeadAlertLoggingStructureTests, which
    # constructs a call missing the required argument and confirms the AST
    # check itself catches it, not just Python's own TypeError at runtime.
    def _log_lead_alert(self, kind: str, lead: str, stream_id: str, **context: object) -> None:
        event, evidence, reason_template = self._LEAD_ALERT_TEMPLATES[kind]
        reason = reason_template.format(lead=lead, **context) if reason_template else None
        log_record(
            "watchdog", event,
            stream_id=stream_id, destination=lead, reason=reason, evidence=evidence,
        )

    def _notify_lead(self, lead: str, text: str) -> None:
        """Deliver one message directly to the lead: a paste into a `tmux` lead's pane, or a started port process
        (`_kick_port`) for a `headless` / `openshell` lead, whose port runs it as a turn that is never answered.
        Everything below describes the `tmux` paste unless it says otherwise.

        ⚠ This is the one place the watchdog addresses a participant instead of
        the alerts stream. `core.channels.send` cannot be reused as-is: it
        enqueues onto the *sender's own* egress list for the switch to forward,
        and the watchdog is deliberately not a roster member with an egress
        queue anyone polls — it must not sit in the switch's pass. So this
        builds the same v4 envelope `core.channels.send` would and places it
        directly on the lead's ingress queue, then delivers it the same way the
        switch does after a normal forward — same envelope shape, same
        `message_opener` rendering, same delivery path (`modules.tmux.
        deliver_tmux`). Only the egress hop, which nothing was ever going to
        drain, is skipped.

        ⚠ This calls `deliver_tmux` in-process rather than spawning a
        subprocess: the switch's own `kick` callback already wires it the
        same way (see `modules.tmux.__all__` and every current caller of
        `Switch(..., kick=...)`), so this reuses that mechanism directly.

        ⚠ The ingress write goes through the same `admit_ingress` bound the
        switch uses for every other forward, not a plain `rpush`. Before this,
        a lead whose port stopped draining ingress had nothing capping how
        many nags the watchdog kept appending — the one unbounded write into
        a participant's ingress in an otherwise bounded system. Rejection here
        is not a delivery failure worth retaining: these are best-effort nags,
        not durable envelopes anyone is owed, and the board/`unreplied` state
        that triggered this one is untouched, so it re-fires on its own next
        threshold crossing once the lead's port recovers. So a full queue logs
        `lead_alert_capacity` and drops the alert — no dead-letter, no retry.
        A Redis/eval exception logs `lead_alert_unknown` instead, because the
        write may have committed before the error, mirroring `send_unknown`/
        `forward_unknown` elsewhere in core.

        ⚠ The envelope is built (and logged, on the not-a-member path below)
        BEFORE checking `lead` is a real tmux member, deliberately the same
        order the switch itself uses — parse/build first, then judge the
        destination — so an absent lead is never a silent no-op. A dangling
        `lead` key pointing at a retired agent is a reachable state (there is
        currently no way to transfer leadership at all), and this is the
        watchdog's own purpose: raising what nobody else noticed. Silently
        declining to raise its own delivery failure would be worse than
        dead-lettering it — a dead-letter at least leaves a record. So a miss
        here logs `lead_alert_no_lead` with a reason and the `stream_id` the
        alert would have carried, exactly the way the switch's own
        `dead_lettered`/"destination is not in tenant registry" record works
        for the analogous case in an ordinary forward.

        ⚠ If `lead` IS a member but its tmux window is merely missing right
        now (recreate in progress), the alert still gets durably admitted to
        ingress below, and the `deliver_tmux` call after that dead-letters it
        with a `window_missing` record when the pop finds no window — a real
        custody trail, already produced by `modules.tmux.port`'s normal
        `DeadLetter` handling. This is deliberately NOT replayed when the
        window comes back, the same choice already made for the analogous
        stuck-delivery case in `verification.DeliveryVerifier` — verification
        cannot distinguish "lost" from "will land once state catches up" any
        better here than it can there, and the board/`unreplied` state that
        triggered the alert is untouched, so it re-fires on its own next
        threshold crossing regardless.
        """
        try:
            require_allowed(self.r, pod=self.pod, tenant=self.tenant, source="watchdog", destination=lead)
            envelope = build(
                "Message", "watchdog", lead, {"text": text}, pod=self.pod, tenant=self.tenant
            )
            raw = encode(envelope)
        except EnvelopeError as exc:
            self._error("lead_alert", exc)
            return
        if not is_member(self.r, pod=self.pod, tenant=self.tenant, agent=lead):
            self._log_lead_alert("no_lead_unregistered", lead, envelope["stream_id"])
            return
        lead_type = port_type(self.r, pod=self.pod, tenant=self.tenant, agent=lead)
        if lead_type not in COLLEAGUE_PORT_TYPES:
            self._log_lead_alert("no_lead_wrong_port_type", lead, envelope["stream_id"])
            return
        try:
            admitted, _, depth = admit_ingress(
                self.r,
                pod=self.pod,
                tenant=self.tenant,
                destinations=[lead],
                raw=raw,
                limit=self.ingress_max,
            )
        except Exception as exc:
            # ⚠ `exc` itself never crosses into _log_lead_alert -- only the
            # closed category _admission_error_category derives from it.
            # str(exc) is never a legitimate context value; see the
            # provenance comment above _LEAD_ALERT_TEMPLATES.
            self._log_lead_alert(
                "unknown", lead, envelope["stream_id"],
                category=self._admission_error_category(exc),
            )
            return
        if not admitted:
            self._log_lead_alert(
                "capacity", lead, envelope["stream_id"],
                depth=depth, ingress_max=self.ingress_max,
            )
            return
        # ⚠ ADMITTED, not sent/delivered: this only proves the envelope was
        # durably written to the lead's ingress list. deliver_tmux has not
        # been called yet, let alone confirmed -- admission and delivery are
        # different facts, and this event must not be read as the second one.
        # kind="admitted" resolves via _LEAD_ALERT_TEMPLATES to event=
        # "lead_alert_admitted" and evidence="admitted" together, from one
        # owned entry -- there is no way to reach this call with an event
        # name that disagrees with its evidence tag.
        #
        # ⚠ No second "attempted"/"delivered" event is logged here on purpose.
        # deliver_tmux -> core.channels.receive() catches DeadLetter INSIDE
        # itself (window_missing, unknown kind, opener failure) and returns
        # normally either way -- a plain "no exception raised" cannot tell
        # "submit_text ran" apart from "never reached submit_text, dead-
        # lettered instead." Inventing an `attempted` claim on that signal
        # would be exactly the ADMITTED-reported-as-CREATED mistake this
        # rename exists to fix, just moved one line down. The real record of
        # what happened already exists: `received`/`dead_lettered`/`opened`,
        # logged by channels.receive() itself under module="tmux", each
        # backed by an actual distinguishing fact instead of an absence of
        # exception.
        self._log_lead_alert("admitted", lead, envelope["stream_id"])
        try:
            if lead_type in TUI_PORT_TYPES:
                deliver_tmux(
                    self.r, self.pod, self.tenant, lead,
                    session_name=self.session_name, socket=self.socket,
                )
            else:
                self._kick_port(lead, lead_type)
        except Exception as exc:
            self._error("lead_alert_kick", exc)

    def _kick_port(self, agent: str, port_type_name: str) -> None:
        """Start the lead's own port process (`modules.<port_type>.port <agent>`), the way the switch's kick does,
        with at most ONE such process per (port_type, lead) at a time.

        A headless or openshell lead takes the alert as a real turn, which can run for minutes, so it is NEVER
        run in this process (unlike `deliver_tmux`, a paste): the child drains the lead's ingress itself, under
        its delivery lock, and a thread reaps it. The alert is already durably admitted, so a kick that arrives
        while that child is still running is COALESCED into a single re-kick: the child may already have passed
        the new entry, so when it exits the thread starts one more only if the lead's ingress is not empty.
        However many alerts arrive meanwhile, they cost at most one extra process, never one each. The child
        inherits this process's environment (Redis URL, provider and profile roots) with the pod and tenant stated
        explicitly. Nothing is awaited by the poll, and a child that fails leaves the alert queued for the next
        kick or the switch's ingress recovery. After `stop_port_kicks` no further child is started and a running one is terminated.
        """
        key = (port_type_name, agent)
        with self._kick_lock:
            if self._kicks_stopped:
                return
            running = self._kicks.get(key)
            if running is not None:
                running["again"] = True
                return
            self._kicks[key] = {"again": False}
        try:
            threading.Thread(
                target=self._run_port_kicks, args=(key, agent, port_type_name),
                name=f"lead-alert-{agent}", daemon=True,
            ).start()
        except Exception:
            with self._kick_lock:
                self._kicks.pop(key, None)
            raise

    def _run_port_kicks(self, key: tuple[str, str], agent: str, port_type_name: str) -> None:
        """Run the lead's port process, and again for kicks that arrived while it ran; owns the slot `key`.

        The slot is released ONLY under the lock and only when no kick request is outstanding, so a
        `_kick_port` that lands at any moment before that (including while the ingress is being looked at
        outside the lock) is seen by the next lock-held check and never lost.
        """
        env = dict(os.environ)
        env.update({"POD": self.pod, "TENANT": self.tenant})
        released = False
        skipped_rekick = False  # a kick was requested but the ingress looked empty at the time
        try:
            while True:
                proc = subprocess.Popen(
                    [sys.executable, "-m", f"modules.{port_type_name}.port", agent],
                    env=env,
                    stdin=subprocess.DEVNULL,
                )
                with self._kick_lock:
                    stopped = self._kicks_stopped
                    if not stopped:
                        self._kicks[key]["proc"] = proc
                if stopped:  # shutdown began while it was being started: it never gets to run
                    self._terminate(proc)
                    return
                proc.wait()
                while True:
                    with self._kick_lock:
                        slot = self._kicks[key]
                        again = slot["again"] and not self._kicks_stopped
                        slot["again"] = False
                        if not again:
                            self._kicks.pop(key, None)  # nothing outstanding: the slot is released here, atomically
                            released = True
                    if released:
                        break
                    if self._ingress_pending(agent):
                        break  # a kick was requested and there is work: run the port again
                    skipped_rekick = True  # empty now: go round and look for a kick that arrived meanwhile
                if released:
                    break
        except Exception as exc:
            self._error("lead_alert_kick", exc)
        finally:
            if not released:
                with self._kick_lock:
                    slot = self._kicks.pop(key, None)
                # A kick that landed while `Popen` / `wait` was raising was coalesced into this slot and would be
                # lost with it: treat it like one that was waved off, so the look below can give it a fresh slot.
                if slot is not None and slot.get("again"):
                    skipped_rekick = True
        # One look after the release, only when a kick had been waved off as "ingress empty" or was outstanding when
        # the spawn failed: an envelope admitted in that gap gets its own fresh slot. Never unconditionally -- a paused
        # lead or a port that cannot drain would otherwise be respawned forever, and a `Popen` that keeps failing
        # re-arms only for a kick that arrived DURING the failed attempt, so each failure costs one retry per new kick.
        if skipped_rekick and not self._kicks_stopped and self._ingress_pending(agent):
            self._kick_port(agent, port_type_name)

    def _ingress_pending(self, agent: str) -> bool:
        try:
            return int(self.r.llen(prefix(self.pod, self.tenant, agent, "ingress"))) > 0
        except Exception:
            return False

    @staticmethod
    def _terminate(proc) -> None:
        """SIGTERM, a short grace, then SIGKILL; always reaped."""
        try:
            proc.terminate()
            try:
                proc.wait(timeout=KICK_STOP_GRACE_SECONDS)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        except Exception:
            pass  # already gone, or not ours to signal: shutdown goes on

    def stop_port_kicks(self) -> None:
        """Shutdown: refuse every new or re-kicked lead-port process, and stop the live ones.

        Sets the latch first (under the lock, so nothing can start behind it), then takes each tracked child
        down with SIGTERM, `KICK_STOP_GRACE_SECONDS` of grace and SIGKILL, and reaps it. A lead turn that was
        running is interrupted (an alert the port had already claimed follows `core.channels.receive`'s normal
        handling of an interrupted delivery; one still queued is restarted by the switch's ingress recovery),
        and no child outlives the watchdog. These are best-effort nags that re-fire on their own next threshold
        crossing. Safe to call twice.
        """
        with self._kick_lock:
            self._kicks_stopped = True
            live = [slot["proc"] for slot in self._kicks.values() if slot.get("proc") is not None]
        for proc in live:
            self._terminate(proc)

    def _check_doing_duration(self, agents: list[str], now: datetime) -> None:
        """Tell the lead directly when a ticket has sat in `doing` too long.

        Deliberately board-only: no presence, no window. §2's three-signal
        `stalled` rule exists to keep the passive /alerts stream from crying
        wolf at an ordinary long build; this is a narrower, louder nudge aimed
        only at the lead, whose job is to weigh it, not at a stream a human may
        not be watching. The two rules are independent and may both fire for
        the same ticket.
        """
        lead = self._lead()
        if not lead:
            return
        for agent in agents:
            ticket = self._ticket(agent)
            if not ticket or not isinstance(ticket.get("title"), str):
                continue
            started = _timestamp(ticket.get("started_ts"))
            if started is None:
                continue
            doing_age = int((now - started).total_seconds())
            if doing_age < self.doing_alert_seconds:
                continue
            ticket_id = ticket.get("id")
            if not isinstance(ticket_id, str) or not ticket_id:
                continue

            # Re-alert once per threshold crossing (15m, 30m, 45m, ...) rather
            # than once ever, so a ticket stuck for hours keeps nudging the
            # lead — and at most once per crossing, never once per 30s poll.
            multiple = int(doing_age // self.doing_alert_seconds)
            state_key = prefix(self.pod, self.tenant, agent, "doing.alerted")
            previous = _text(self.r.get(state_key)) or ""
            prev_id, _, prev_multiple = previous.partition(":")
            if prev_id == ticket_id and prev_multiple.isdigit() and int(prev_multiple) >= multiple:
                continue

            minutes = doing_age // 60
            text = (
                f'[alert from watchdog] {agent} has been working on '
                f'"{ticket["title"]}" for {minutes} min, request an update'
            )
            self._notify_lead(lead, text)
            self.r.set(state_key, f"{ticket_id}:{multiple}")

    def _check_todo_duration(self, agents: list[str], now: datetime) -> None:
        """Tell the lead directly when a ticket has sat unpicked in `todo`,
        for an agent who is actually free to have picked it up.

        Same family as `_check_doing_duration`, same delivery and dedup shape,
        independent job and state. Presence-independent for the same reason:
        an agent can be perfectly healthy and simply not have looked at its
        board yet, which is exactly the case this exists to surface.

        ⚠ Skips an agent outright while `tasks.doing` holds a ticket. One
        agent works one ticket at a time — anything queued behind it in
        `todo` cannot be started yet no matter how long it waits, so its age
        says nothing about whether the agent is neglecting its board. This
        was firing on tickets deliberately queued behind active work
        (confirmed live, not a hypothetical), which is a false alert in
        exactly the sense worth fixing: the age is real, the "neglect" it
        implies is not, and the agent has no way to act on it yet regardless.
        An agent with nothing in `doing` is genuinely free, and an old `todo`
        entry for THAT agent still means what this check was built to catch.

        Unlike `doing` (one ticket, enforced), `todo` can hold several at
        once, so the per-ticket crossing count is a HASH keyed by ticket id
        rather than the single STRING `doing.alerted` uses — more than one of
        an agent's queued tickets can independently be old.
        """
        lead = self._lead()
        if not lead:
            return
        for agent in agents:
            if self._ticket(agent) is not None:
                continue
            state_key = prefix(self.pod, self.tenant, agent, "todo.alerted")
            raw_tickets = self.r.lrange(prefix(self.pod, self.tenant, agent, "tasks.todo"), 0, -1)
            present_ids = set()
            for raw in raw_tickets:
                try:
                    ticket = json.loads(_text(raw))
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(ticket, dict) or not isinstance(ticket.get("title"), str):
                    continue
                ticket_id = ticket.get("id")
                if not isinstance(ticket_id, str) or not ticket_id:
                    continue
                present_ids.add(ticket_id)
                created = _timestamp(ticket.get("created_ts"))
                if created is None:
                    continue
                todo_age = int((now - created).total_seconds())
                if todo_age < self.todo_alert_seconds:
                    continue

                # Re-alert once per threshold crossing, same rule as doing.alerted.
                multiple = int(todo_age // self.todo_alert_seconds)
                previous = _text(self.r.hget(state_key, ticket_id))
                if previous is not None and previous.isdigit() and int(previous) >= multiple:
                    continue

                minutes = todo_age // 60
                text = (
                    f'[alert from watchdog] {agent} has an unpicked ticket '
                    f'"{ticket["title"]}" waiting {minutes} min'
                )
                self._notify_lead(lead, text)
                self.r.hset(state_key, ticket_id, str(multiple))

            # A ticket taken, cancelled or deleted leaves `todo` and its crossing
            # count is no longer meaningful; drop it rather than let the hash
            # grow with entries no board state will ever match again.
            stale = {_text(field) for field in (self.r.hkeys(state_key) or [])} - present_ids
            if stale:
                self.r.hdel(state_key, *stale)

    def _check_hold_duration(self, agents: list[str], now: datetime) -> None:
        """Tell the lead directly when a ticket has sat on `hold` too long.

        Third rule in the family, same delivery and dedup shape as
        `_check_todo_duration` — `hold`, like `todo`, is not a one-ticket slot,
        so `hold.alerted` is a HASH keyed by ticket id too.

        The threshold is deliberately longer than `doing`'s or `todo`'s: a
        hold is often a legitimate wait on something external, and the point
        is not to nag an agent for parking work sensibly. It exists to force
        a decision on a hold that has sat long enough to stop looking like a
        wait and start looking like abandonment — at which point the ticket
        probably belongs cancelled or deleted, not indefinitely held.

        ⚠ `office hold` now requires `--reason`, and this reads that
        `hold_reason` field (present, non-blank on anything held through the
        current CLI; absent on older entries — handled gracefully either
        way) into the alert text. Deliberately still fires on the same
        schedule rather than being silenced or delayed by having a reason:
        a stated reason explains why the wait STARTED, not that it is still
        justified now, and a long-forgotten hold with a good original reason
        is exactly the abandonment this check exists to surface — silencing
        it would make the watchdog quieter by being blind, not by being
        right, which is the one thing not to trade away here. What a reason
        SHOULD change is whether the alert reads as a repeat: without it,
        holding a ticket to stop one kind of nag just produced a different,
        differently-worded one 60 minutes later ("just reworded" -- not
        wrong to fire, but unhelpful about why). Carrying the reason makes
        each crossing actually informative instead of a templated re-ask.
        """
        lead = self._lead()
        if not lead:
            return
        for agent in agents:
            state_key = prefix(self.pod, self.tenant, agent, "hold.alerted")
            raw_tickets = self.r.lrange(prefix(self.pod, self.tenant, agent, "tasks.hold"), 0, -1)
            present_ids = set()
            for raw in raw_tickets:
                try:
                    ticket = json.loads(_text(raw))
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(ticket, dict) or not isinstance(ticket.get("title"), str):
                    continue
                ticket_id = ticket.get("id")
                if not isinstance(ticket_id, str) or not ticket_id:
                    continue
                present_ids.add(ticket_id)
                # A ticket held before `held_ts` existed (or by an older
                # client) has nothing there yet; `office list`'s own
                # `_ticket_age` falls back to `created_ts` for the same
                # reason — "how long has this sat" over showing nothing.
                held = _timestamp(ticket.get("held_ts")) or _timestamp(ticket.get("created_ts"))
                if held is None:
                    continue
                hold_age = int((now - held).total_seconds())
                if hold_age < self.hold_alert_seconds:
                    continue

                # Re-alert once per threshold crossing, same rule as the other two.
                multiple = int(hold_age // self.hold_alert_seconds)
                previous = _text(self.r.hget(state_key, ticket_id))
                if previous is not None and previous.isdigit() and int(previous) >= multiple:
                    continue

                minutes = hold_age // 60
                reason = ticket.get("hold_reason")
                # Collapse embedded whitespace/newlines the same way `office
                # list` already does for this field -- an unnormalized
                # multi-line reason would make one alert read like several.
                reason_text = " ".join(reason.split()) if isinstance(reason, str) else ""
                reason_suffix = f" (reason: {reason_text})" if reason_text else ""
                text = (
                    f'[alert from watchdog] {agent} has had '
                    f'"{ticket["title"]}" on hold for {minutes} min{reason_suffix}'
                )
                self._notify_lead(lead, text)
                self.r.hset(state_key, ticket_id, str(multiple))

            # A ticket taken off hold, cancelled or deleted leaves `hold` and
            # its crossing count is no longer meaningful.
            stale = {_text(field) for field in (self.r.hkeys(state_key) or [])} - present_ids
            if stale:
                self.r.hdel(state_key, *stale)

    def _check_unreplied_duration(self, agents: list[str], now: datetime) -> None:
        """Tell the lead directly when a client message has sat unanswered.

        Fourth in the doing/todo/hold family, same delivery and dedup shape,
        independent state. Unlike those three, the trigger is not the board —
        it is `unreplied`, a HASH `core.channels.send` itself writes: opened
        when a client (`api` port_type, e.g. `telegram`) sends a tmux agent a
        Message or Attachment, cleared the instant that agent sends anything
        back to the same client. `since` is the oldest still-unanswered
        message's timestamp; `count` how many have arrived since.

        Board-only-to-the-lead's reasoning (§4) still applies here: pasting the
        nag straight into the owing agent's own pane would risk nothing here
        (the evidence is `unreplied`, cleared only by an actual reply, not by
        window activity), but the family's one exception stays the lead only,
        not a second one for this rule alone.

        ⚠ **Re-alerts back off exponentially, unlike the other three.**
        `WATCHDOG_UNREPLIED_ALERT_SEC` defaults to 60s because a client message
        deserves a fast first nag — a fixed re-alert *period* that short would
        page the lead once a minute for the length of any genuinely long task,
        which is the wrong failure mode to optimize for. Instead the state
        value stored per client is the threshold that was just used, and the
        next one required is double it: 60s, 120s, 240s, ... A quick miss
        still surfaces within a minute; a five-minute task produces two nags,
        not five.
        """
        lead = self._lead()
        if not lead:
            return
        for agent in agents:
            state_key = prefix(self.pod, self.tenant, agent, "unreplied.alerted")
            raw_fields = _fields(self.r.hgetall(prefix(self.pod, self.tenant, agent, "unreplied")) or {})
            present_clients = set()
            for client, raw_value in raw_fields.items():
                # An inter-office participant is never a client owed a reply
                # (core.channels no longer opens these). Drop an entry written
                # before that fix instead of nagging the lead about it forever.
                if is_interoffice(self.r, pod=self.pod, tenant=self.tenant, agent=client):
                    self.r.hdel(prefix(self.pod, self.tenant, agent, "unreplied"), client)
                    continue
                try:
                    data = json.loads(raw_value)
                    count = int(data["count"])
                    since = _timestamp(data["since"])
                except (TypeError, ValueError, KeyError):
                    continue
                if since is None or count < 1:
                    continue
                present_clients.add(client)
                age = int((now - since).total_seconds())

                previous = _text(self.r.hget(state_key, client))
                if previous is not None and previous.isdigit():
                    next_threshold = int(previous) * 2
                else:
                    next_threshold = int(self.unreplied_alert_seconds)
                if age < next_threshold:
                    continue

                minutes = age // 60
                plural = "" if count == 1 else "s"
                text = (
                    f'[alert from watchdog] {agent} has {count} unanswered message{plural} from '
                    f'{client}, oldest {minutes} min old'
                )
                self._notify_lead(lead, text)
                self.r.hset(state_key, client, str(next_threshold))

            # A client the agent has since answered leaves `unreplied`; its
            # crossing count is no longer meaningful, same pruning as todo/hold.
            stale = {_text(field) for field in (self.r.hkeys(state_key) or [])} - present_clients
            if stale:
                self.r.hdel(state_key, *stale)

    def _ack_edge(self, source: str, destination: str) -> dict | None:
        raw = _text(self.r.hget(prefix(self.pod, self.tenant, source, "acks"), destination))
        if raw is None:
            return None
        try:
            data = json.loads(raw)
            streak = int(data["streak"])
            last_ts = _timestamp(data["last_ts"])
        except (TypeError, ValueError, KeyError, json.JSONDecodeError):
            return None
        if last_ts is None:
            return None
        return {"streak": streak, "last_ts": last_ts}

    def _check_ack_loop(self, agents: list[str], now: datetime) -> None:
        """Tell the lead directly when two peers are only exchanging closing acks.

        ⚠ As of this writing, `core.channels.send()` does not yet write the
        `acks` hash this reads — it is dormant, not broken: this method reads
        exactly what a writer would produce, but nothing populates it yet.
        Confirmed by reading `core.channels.send()` directly, not assumed.
        Do not read this family firing (or not firing) as evidence either way
        about ack-looping in a live tenant until that writer lands.

        Fifth in the family, and the first not driven by the board or a
        single agent's own state — it is `acks`, a HASH `core.channels.send()`
        itself writes on each directed tmux-to-tmux `Message` edge, counting a
        streak of closing-acknowledgment-shaped replies with no raw text ever
        stored. Detection here only reads that streak/timestamp pair; it never
        sees what either agent actually typed.

        **Both directions must cross the threshold, not just one.** A single
        chatty-but-terse agent replying "ok" three times to three different
        substantive messages is not a loop; two agents each only ever
        replying to the other's closing ack is. Requiring both directed
        edges to independently reach `ack_loop_threshold` is what tells those
        apart without reading either side's actual words.

        **Freshness matters because the streak never expires on its own.**
        `core.channels.send()` only touches an edge on a new message — it does
        not clear it when a conversation simply ends. A loop that stopped an
        hour ago must not still read as a loop, so an edge whose newer
        `last_ts` is older than `ack_loop_window_seconds` is treated as no
        longer live, the same 120s window `core.channels.send()` itself uses
        to decide whether an incoming ack continues or restarts a streak.

        Delivery is `_notify_lead`, unchanged, and the exponential re-alert
        backoff is the same shape `_check_unreplied_duration` uses — a loop
        that keeps going should nudge the lead again, but not on every poll.
        Unlike the other four, the state key names an unordered pair rather
        than one board entry, so it is stored once under whichever of the two
        agent names sorts first, keyed by the other's name.
        """
        lead = self._lead()
        if not lead:
            return
        agent_set = set(agents)
        seen_pairs = set()
        for agent in agents:
            raw_fields = _fields(self.r.hgetall(prefix(self.pod, self.tenant, agent, "acks")) or {})
            for peer in raw_fields:
                if peer == agent:
                    continue
                pair = tuple(sorted((agent, peer)))
                if pair in seen_pairs:
                    continue
                seen_pairs.add(pair)
                first, second = pair
                state_key = prefix(self.pod, self.tenant, first, "ack-loop.alerted")

                if peer not in agent_set:
                    # A retired peer leaves a stale field in `acks` (the same
                    # limitation `unreplied` already has for a retired
                    # client); at least don't keep alerting on it here.
                    if self.r.hexists(state_key, second):
                        self.r.hdel(state_key, second)
                    continue

                forward = self._ack_edge(first, second)
                backward = self._ack_edge(second, first)
                if forward is None or backward is None:
                    if self.r.hexists(state_key, second):
                        self.r.hdel(state_key, second)
                    continue
                most_recent = max(forward["last_ts"], backward["last_ts"])
                if (now - most_recent).total_seconds() > self.ack_loop_window_seconds:
                    if self.r.hexists(state_key, second):
                        self.r.hdel(state_key, second)
                    continue

                streak = min(forward["streak"], backward["streak"])
                if streak < self.ack_loop_threshold:
                    continue

                previous = _text(self.r.hget(state_key, second))
                if previous is not None and previous.isdigit():
                    next_required = int(previous) * 2
                else:
                    next_required = self.ack_loop_threshold
                if streak < next_required:
                    continue

                text = (
                    f'[alert from watchdog] {first} and {second} look like they are '
                    f'ack-looping ({streak} closing replies each way, nothing new) — '
                    f'check whether the thread is actually done'
                )
                self._notify_lead(lead, text)
                self.r.hset(state_key, second, str(next_required))

    def poll(self, *, now: datetime | None = None) -> None:
        now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        agents = self._agents()
        colleagues = self._colleagues()
        try:
            windows = self._window_activity()
        except Exception as exc:
            self._error("window_activity", exc)
            windows = {}
        try:
            self._check_stalls(colleagues, windows, now)
        except Exception as exc:
            self._error("stalls", exc)
        try:
            self._check_blocked(agents, now)
        except Exception as exc:
            self._error("blocked", exc)
        try:
            self._check_doing_duration(agents, now)
        except Exception as exc:
            self._error("doing_duration", exc)
        try:
            self._check_todo_duration(agents, now)
        except Exception as exc:
            self._error("todo_duration", exc)
        try:
            self._check_hold_duration(agents, now)
        except Exception as exc:
            self._error("hold_duration", exc)
        try:
            self._check_unreplied_duration(colleagues, now)
        except Exception as exc:
            self._error("unreplied_duration", exc)
        try:
            self._check_ack_loop(agents, now)
        except Exception as exc:
            self._error("ack_loop", exc)

    def _credential_accounts(self) -> list[tuple[str, str, Path]]:
        """Return each CLI account used by an enrolled terminal agent once."""
        result = set()
        for agent in self._agents():
            provider = _text(self.r.get(prefix(self.pod, self.tenant, agent, "provider")))
            if provider:
                # Local provider agents talk to the configured model server and
                # intentionally use no vendor account credential.
                continue
            cli = _text(self.r.get(prefix(self.pod, self.tenant, agent, "launch")))
            if cli not in {"agy", "claude", "codex"}:
                continue
            profile = _text(self.r.get(prefix(self.pod, self.tenant, agent, "profile")))
            account = profile or "default"
            home_arg = self.home_root if self._explicit_home_root else None
            if cli == "claude":
                token_name = f"CLAUDE_OAUTH_TOKEN_{account.upper().replace('-', '_')}"
                if os.environ.get(token_name):
                    # modules.tmux.ops injects this value into the matching
                    # window as CLAUDE_CODE_OAUTH_TOKEN. No credentials file is
                    # expected.
                    # Known limit: presence cannot detect an expired or revoked
                    # token; that requires a remote authentication probe.
                    continue
                path = cli_config_dir("claude", account, home_dir=home_arg) / ".credentials.json"
            elif cli == "codex":
                path = cli_config_dir("codex", account, home_dir=home_arg) / "auth.json"
            else:
                # agy has one non-relocatable account, regardless of profile.
                account = "default"
                path = self.home_root / ".gemini/antigravity-cli/antigravity-oauth-token"
            result.add((account, cli, path))
        return sorted(result, key=lambda item: (item[0], item[1]))

    def check_credentials(self, *, now: datetime | None = None) -> None:
        now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        warn_seconds = self.credential_warn_days * 86400
        alerted_key = prefix(self.pod, self.tenant, resource="credential.alerted")
        current_fields = set()
        for account, cli, path in self._credential_accounts():
            field = f"{account}:{cli}"
            current_fields.add(field)
            try:
                data = json.loads(path.read_text())
            except (OSError, json.JSONDecodeError):
                status, expiry = "absent", None
            else:
                if not isinstance(data, dict):
                    status, expiry = "absent", None
                elif cli != "claude":
                    status, expiry = "unknown", None
                # ⚠ Only claude records a REFRESH token expiry. agy's
                # `token.expiry` tracks its ACCESS token, which the CLI refreshes
                # by itself — measured: the same file read hours apart on two
                # machines showed the value moving forward while the login stayed
                # valid. Alerting on it fires constantly and correctly, which is
                # exactly the cry-wolf failure this check exists to avoid.
                #
                # So agy joins codex as unknown. Two of three CLIs cannot be
                # checked, and saying so is the honest answer.
                elif cli == "claude":
                    raw_expiry = data.get("claudeAiOauth", {}).get("refreshTokenExpiresAt")
                    expiry = _timestamp(raw_expiry)
                    if expiry is None:
                        status = "unknown"
                    elif (expiry - now).total_seconds() <= 0:
                        status = "expired"
                    elif (expiry - now).total_seconds() <= warn_seconds:
                        status = "expiring"
                    else:
                        status = "present"
            previous = _text(self.r.hget(alerted_key, field))
            if previous == status:
                continue
            if status == "present" and previous is None:
                continue
            record = {
                "v": 1,
                "ts": _iso(now),
                "kind": "credential",
                "account": account,
                "cli": cli,
                "status": status,
                "expires_ts": _iso(expiry) if expiry else None,
            }
            self._alert(record)
            if status == "present":
                self.r.hdel(alerted_key, field)
            else:
                self.r.hset(alerted_key, field, status)

        stale_fields = {
            _text(field) for field in self.r.hkeys(alerted_key)
        } - current_fields
        if stale_fields:
            self.r.hdel(alerted_key, *stale_fields)

    def _open_sandbox_client(
        self,
        cluster_name: str,
        config: openshell_clusters.ClusterConfig | None,
        env: Mapping[str, str],
    ) -> object:
        workspace = openshell_workspace_name(self.pod, self.tenant)
        if self._openshell_client_factory is not None:
            return self._openshell_client_factory(
                cluster_name, config, workspace, self.sandbox_rpc_timeout_seconds
            )
        from modules.openshell.client import OpenShellClient

        if config is None:
            return OpenShellClient(workspace, timeout=self.sandbox_rpc_timeout_seconds)
        return OpenShellClient.from_cluster(
            workspace, config, environ=env, timeout=self.sandbox_rpc_timeout_seconds
        )

    def check_sandboxes(
        self,
        *,
        now: datetime | None = None,
        monotonic_now: float | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        """Probe configured OpenShell clusters & bound agent sandboxes and emit deduplicated `sandbox` alerts.

        Observe-only: never repairs sandboxes. Per-cluster fault isolation ensures one
        unreachable remote cluster never prevents probing healthy clusters. Uses a closed
        static reason vocabulary (`gateway_unavailable`, `invalid_config`, `missing`,
        `not_ready`) so raw exception text, file paths, and token names never reach alerts.
        """
        now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        mono_now = time.monotonic() if monotonic_now is None else float(monotonic_now)
        env = os.environ if environ is None else environ
        alerted_key = prefix(self.pod, self.tenant, resource="sandbox.alerted")

        # 1. Gather enrolled openshell agents & their cluster bindings (per-agent error isolated).
        openshell_agents = self._registry_agents(frozenset({"openshell"}))
        agents_by_cluster: dict[str, list[str]] = {}
        active_agent_pairs: set[tuple[str, str]] = set()
        for agent in openshell_agents:
            try:
                bound = openshell_clusters.bound_cluster(self.r, self.pod, self.tenant, agent)
            except (openshell_clusters.ClusterError, redis.RedisError) as exc:
                self._error("sandbox_binding", exc)
                continue
            cname = bound or openshell_clusters.DEFAULT_CLUSTER
            agents_by_cluster.setdefault(cname, []).append(agent)
            active_agent_pairs.add((cname, agent))

        # 2. Gather configured clusters: registered clusters + active env-backed "default".
        targets: list[tuple[str, openshell_clusters.ClusterConfig | None, str | None]] = []
        raw_default_ep = (env.get("OPENSHELL_GATEWAY_ENDPOINT") or "").strip()
        default_agents = agents_by_cluster.get(openshell_clusters.DEFAULT_CLUSTER, [])
        if raw_default_ep or default_agents:
            if not raw_default_ep:
                targets.append((openshell_clusters.DEFAULT_CLUSTER, None, "invalid_config"))
            else:
                try:
                    default_cfg = openshell_clusters.default_config(env)
                    if default_cfg is None:
                        targets.append((openshell_clusters.DEFAULT_CLUSTER, None, "invalid_config"))
                    else:
                        openshell_clusters.verify_files(default_cfg)
                        targets.append((openshell_clusters.DEFAULT_CLUSTER, None, None))
                except openshell_clusters.ClusterError:
                    targets.append((openshell_clusters.DEFAULT_CLUSTER, None, "invalid_config"))

        for entry in openshell_clusters.read_all(self.r, self.pod, self.tenant):
            try:
                validate_segment(entry.name)
            except KeyError:
                continue
            if entry.config is None:
                targets.append((entry.name, None, "invalid_config"))
            else:
                targets.append((entry.name, entry.config, None))

        active_fields: set[str] = set()
        outcomes: dict[str, str] = {}
        completed_full_pass = True

        for cluster_name, config, static_invalid in targets:
            if self._sandbox_stop.is_set():
                completed_full_pass = False
                break
            cluster_field = f"cluster:{cluster_name}"
            active_fields.add(cluster_field)
            cluster_agents = sorted(agents_by_cluster.get(cluster_name, ()))

            # Helper to record cluster-level unreachable without spamming per-agent alerts.
            def _mark_cluster_unreachable(reason: str) -> None:
                state_val = f"unreachable:{reason}"
                previous = _safe_hget_text(self.r, alerted_key, cluster_field)
                if previous != state_val:
                    self._alert(
                        {
                            "v": 1,
                            "ts": _iso(now),
                            "kind": "sandbox",
                            "cluster": cluster_name,
                            "status": "unreachable",
                            "reason": reason,
                        }
                    )
                    self.r.hset(alerted_key, cluster_field, state_val)
                outcomes[cluster_name] = state_val
                for agent in cluster_agents:
                    active_fields.add(f"agent:{cluster_name}:{agent}")
                    self._sandbox_first_missing.pop((cluster_name, agent), None)

            if static_invalid is not None:
                _mark_cluster_unreachable(static_invalid)
                continue

            # Pre-check registered cluster files & bearer token env var before RPC.
            if config is not None:
                try:
                    openshell_clusters.verify_files(config)
                    openshell_clusters.bearer_token(config, env)
                except openshell_clusters.ClusterError:
                    _mark_cluster_unreachable("invalid_config")
                    continue

            client = None
            try:
                client = self._open_sandbox_client(cluster_name, config, env)
                sandboxes = client.list_sandboxes()
            except openshell_clusters.ClusterError:
                _mark_cluster_unreachable("invalid_config")
                continue
            except Exception:
                _mark_cluster_unreachable("gateway_unavailable")
                continue
            finally:
                if client is not None:
                    close_fn = getattr(client, "close", None)
                    if callable(close_fn):
                        try:
                            close_fn()
                        except Exception:
                            pass

            # Cluster is reachable: emit recovery ONLY if it was previously alerted.
            previous_cluster = _safe_hget_text(self.r, alerted_key, cluster_field)
            if previous_cluster:
                self._alert(
                    {
                        "v": 1,
                        "ts": _iso(now),
                        "kind": "sandbox",
                        "cluster": cluster_name,
                        "status": "ready",
                    }
                )
                self.r.hdel(alerted_key, cluster_field)
            outcomes[cluster_name] = "ready"

            by_name = {
                getattr(sbx, "name", None): sbx
                for sbx in (sandboxes or ())
                if isinstance(getattr(sbx, "name", None), str)
            }
            for agent in cluster_agents:
                agent_field = f"agent:{cluster_name}:{agent}"
                active_fields.add(agent_field)
                expected_name = openshell_sandbox_name(agent)
                previous_agent = _safe_hget_text(self.r, alerted_key, agent_field)
                sbx = by_name.get(expected_name)
                if sbx is None:
                    first_seen = self._sandbox_first_missing.get((cluster_name, agent))
                    if first_seen is None:
                        self._sandbox_first_missing[(cluster_name, agent)] = mono_now
                        first_seen = mono_now
                    if (
                        self.sandbox_startup_grace_seconds > 0.0
                        and not previous_agent
                        and (mono_now - first_seen) < self.sandbox_startup_grace_seconds
                    ):
                        continue
                    reason = "missing"
                else:
                    self._sandbox_first_missing.pop((cluster_name, agent), None)
                    if _sandbox_is_ready(sbx):
                        if previous_agent:
                            self._alert(
                                {
                                    "v": 1,
                                    "ts": _iso(now),
                                    "kind": "sandbox",
                                    "cluster": cluster_name,
                                    "agent": agent,
                                    "status": "ready",
                                }
                            )
                            self.r.hdel(alerted_key, agent_field)
                        continue
                    reason = "not_ready"

                state_val = f"unready:{reason}"
                if previous_agent != state_val:
                    self._alert(
                        {
                            "v": 1,
                            "ts": _iso(now),
                            "kind": "sandbox",
                            "cluster": cluster_name,
                            "agent": agent,
                            "status": "unready",
                            "reason": reason,
                        }
                    )
                    self.r.hset(alerted_key, agent_field, state_val)

        # Prune stale dedup fields & grace entries when the pass completed uninterrupted.
        if completed_full_pass:
            stale_missing = [pair for pair in self._sandbox_first_missing if pair not in active_agent_pairs]
            for pair in stale_missing:
                self._sandbox_first_missing.pop(pair, None)
            try:
                raw_keys = self.r.hkeys(alerted_key) or ()
                stale_raw = []
                for raw_field in raw_keys:
                    try:
                        decoded = raw_field.decode("utf-8") if isinstance(raw_field, bytes) else str(raw_field)
                    except UnicodeDecodeError:
                        stale_raw.append(raw_field)
                        continue
                    if decoded not in active_fields:
                        stale_raw.append(raw_field)
                if stale_raw:
                    self.r.hdel(alerted_key, *stale_raw)
            except redis.RedisError as exc:
                self._error("sandbox_alerted_prune", exc)
        return outcomes


def run_observers(watchdog, jobs, agents) -> list[str]:
    """Poll each observer under its OWN try, and report which failed.

    ⚠ In the switch all five shared one try, so a throw in the first silently
    skipped the rest of the pass and the record named only the exception class.
    Returns the names that raised, so this is testable rather than inspectable.
    """
    failed = []
    for name, job in jobs:
        try:
            job.poll(agents)
        except Exception as exc:
            watchdog._error(name, exc)
            failed.append(name)
    return failed


def main() -> None:
    from services.daemon_identity import require_daemon_identity

    require_daemon_identity()
    # ⚠ WATCHDOG_ENABLED silences ALERTING, not telemetry. Returning here would
    # also stop ActivityTailer, PresenceSampler and DeliveryVerifier — presence
    # would read `unknown` forever, the activity stream would stay empty, and
    # the Telegram bot would lose its progress indicator. The flag's name
    # promises alerts; three other clients depend on the rest still running.
    alerting = os.environ.get("WATCHDOG_ENABLED", "1") != "0"
    interval = float(os.environ.get("WATCHDOG_INTERVAL", "30"))
    r = redis.Redis.from_url(os.environ["REDIS_URL"])
    watchdog = Watchdog(
        r,
        pod=os.environ["POD"],
        tenant=os.environ["TENANT"],
        session_name=os.environ.get("TMUX_SESSION", os.environ["TENANT"]),
        socket=os.environ.get("TMUX_SOCKET"),
        stall_seconds=float(os.environ.get("WATCHDOG_STALL_SEC", "600")),
        silence_seconds=float(os.environ.get("WATCHDOG_SILENCE_SEC", "300")),
        cooldown_seconds=int(os.environ.get("WATCHDOG_COOLDOWN_SEC", "3600")),
        credential_warn_days=int(os.environ.get("WATCHDOG_CREDENTIAL_WARN_DAYS", "7")),
        doing_alert_seconds=float(os.environ.get("WATCHDOG_DOING_ALERT_SEC", "900")),
        todo_alert_seconds=float(os.environ.get("WATCHDOG_TODO_ALERT_SEC", "300")),
        hold_alert_seconds=float(os.environ.get("WATCHDOG_HOLD_ALERT_SEC", "3600")),
        unreplied_alert_seconds=float(os.environ.get("WATCHDOG_UNREPLIED_ALERT_SEC", "60")),
        ingress_max=int(os.environ.get("INGRESS_MAX", "300")),
        ack_loop_threshold=int(os.environ.get("WATCHDOG_ACK_LOOP_THRESHOLD", "3")),
        ack_loop_window_seconds=float(os.environ.get("WATCHDOG_ACK_LOOP_WINDOW_SEC", "120")),
        sandbox_check_interval_seconds=_parse_sandbox_interval(os.environ.get("WATCHDOG_SANDBOX_INTERVAL")),
        sandbox_rpc_timeout_seconds=_parse_finite_float_env(
            os.environ.get("WATCHDOG_SANDBOX_RPC_TIMEOUT"),
            DEFAULT_SANDBOX_RPC_TIMEOUT_SECONDS,
            minimum=0.1,
        ),
        sandbox_startup_grace_seconds=_parse_finite_float_env(
            os.environ.get("WATCHDOG_SANDBOX_GRACE_SEC"),
            DEFAULT_SANDBOX_STARTUP_GRACE_SECONDS,
            minimum=0.0,
        ),
    )
    # ⚠ These three stay off the switch's forwarding loop. They observe
    # agents — CLI transcripts, presence, whether a paste was followed by
    # input — and the watchdog is already their only consumer: it reads the
    # `presence` and `blocked` hashes they write. Sampling them here keeps
    # file I/O and stream scans off the thread that must not block (see
    # core/service.py's own note on the same boundary).
    pod, tenant = os.environ["POD"], os.environ["TENANT"]
    observers = (
        ("activity", ActivityTailer(r, pod=pod, tenant=tenant)),
        ("presence", PresenceSampler(
            r, pod=pod, tenant=tenant,
            working_seconds=float(os.environ.get("PRESENCE_WORKING_SECONDS", "30")))),
        ("verification", DeliveryVerifier(
            r, pod=pod, tenant=tenant,
            verify_after_seconds=float(os.environ.get("VERIFY_AFTER_SECONDS", "120")))),
    )
    # ⚠ Activity kept the switch's 2s cadence, not the watchdog's 30s. It feeds
    # verification, which only judges markers older than VERIFY_AFTER_SECONDS;
    # sampling it at 30s would make "the agent typed" observable up to 30s late
    # and turn healthy agents into unverified ones.
    observe_seconds = float(os.environ.get("ACTIVITY_POLL_SECONDS", "2"))
    context_poll_seconds = parse_poll_seconds(os.environ.get("TMUX_CONTEXT_POLL_SECONDS"))
    if hasattr(watchdog, "_presence_stale_seconds"):
        watchdog._presence_stale_seconds = max(15.0, observe_seconds * 5.0)
    next_observe = 0.0
    next_context = 0.0

    if not alerting:
        log_record("watchdog", "alerting_disabled",
                   reason="WATCHDOG_ENABLED=0; observers still running")

    next_poll = 0.0
    next_credentials = 0.0
    next_sandbox = 0.0
    sandbox_interval = getattr(watchdog, "sandbox_check_interval_seconds", DEFAULT_SANDBOX_CHECK_INTERVAL_SECONDS)
    record_observed = getattr(watchdog, "record_presence_observed", None)
    trigger_context = getattr(watchdog, "trigger_context_poll", None)
    stop_context = getattr(watchdog, "stop_context_monitor", None)
    trigger_sandbox = getattr(watchdog, "trigger_sandbox_check", None)
    stop_sandbox = getattr(watchdog, "stop_sandbox_monitor", None)
    stop_kicks = getattr(watchdog, "stop_port_kicks", None)
    try:
        while True:
            if time.monotonic() >= next_observe:
                try:
                    failed = run_observers(watchdog, observers, watchdog._agents())
                    if callable(record_observed) and "activity" not in failed and "presence" not in failed:
                        record_observed()
                except Exception as exc:
                    watchdog._error("observers", exc)
                next_observe = time.monotonic() + observe_seconds
            if callable(trigger_context) and time.monotonic() >= next_context:
                try:
                    trigger_context()
                except Exception as exc:
                    watchdog._error("context_monitor", exc)
                next_context = time.monotonic() + context_poll_seconds
            if alerting and callable(trigger_sandbox) and sandbox_interval > 0 and time.monotonic() >= next_sandbox:
                try:
                    trigger_sandbox()
                except Exception as exc:
                    watchdog._error("sandbox_monitor", exc)
                next_sandbox = time.monotonic() + sandbox_interval
            # ⚠ Gated separately from the observers. The loop now wakes every
            # observe_seconds (2s) to sample activity, and poll() is the expensive
            # one — it shells out to tmux and reads presence and a ticket per agent.
            # Ungated it would run 15x more often than WATCHDOG_INTERVAL asks for.
            if alerting and time.monotonic() >= next_poll:
                try:
                    watchdog.poll()
                except Exception as exc:
                    watchdog._error("observations", exc)
                next_poll = time.monotonic() + interval
            if alerting and time.monotonic() >= next_credentials:
                try:
                    watchdog.check_credentials()
                    next_credentials = time.monotonic() + 3600
                except Exception as exc:
                    watchdog._error("credentials", exc)
            sleep_candidates = [interval, observe_seconds, context_poll_seconds]
            if sandbox_interval > 0:
                sleep_candidates.append(sandbox_interval)
            time.sleep(min(sleep_candidates))
    finally:
        if callable(stop_kicks):
            stop_kicks()
        if callable(stop_context):
            stop_context()
        if callable(stop_sandbox):
            stop_sandbox()
