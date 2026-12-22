import json
import os
import time
from pathlib import Path
from typing import Set

import redis

from core.keys import prefix
from core.logging import log_record
from core.registry import members, port_type
from lib.paths import get_agent_workdir, get_workdir_root
from lib.provider_config import ProviderConfigError, env_key, resolve_provider
from . import ops as tmux_ops
from . import run_windows
from .context_monitor import FRESH_SESSION_RESOURCE
from .ops import write_agent_guide, window_env



class MissingProviderError(Exception):
    """An agent is bound to a provider that is not configured.

    Launching it anyway would run it against the vendor, billing and talking to
    an API the operator meant it never to touch. It waits, in backoff, until
    ``provider-add`` (or setup) configures the provider.
    """


class TmuxReconciler:
    def __init__(
        self,
        pod: str,
        tenant: str,
        redis_url: str,
        poll_seconds: float = 5.0,
        session_name: str | None = None,
        socket: str | None = None,
        log_file: str | Path | None = None,
        allow_empty_roster: bool | None = None,
    ):
        self.pod = pod
        self.tenant = tenant
        self.redis_url = redis_url
        self.poll_seconds = poll_seconds
        self.session_name = session_name or tenant
        self.socket = socket or os.environ.get("TMUX_SOCKET")
        self.log_file = log_file
        self.allow_empty_roster = (
            allow_empty_roster
            if allow_empty_roster is not None
            else os.environ.get("TMUX_ALLOW_EMPTY_ROSTER", "0").lower() in ("1", "true", "yes")
        )
        self._spawned_agents: dict[str, float] = {}
        self._known_windows: Set[str] = set()
        self._failure_counts: dict[str, int] = {}
        self._next_retry: dict[str, float] = {}
        self._guide_migrated: set[str] = set()
        self._guide_status: dict[str, str] = {}

    def get_agent_cli(self, r: redis.Redis, agent: str) -> str | None:
        launch_key = prefix(self.pod, self.tenant, agent=agent, resource="launch")
        raw_cli = r.get(launch_key)
        if not raw_cli:
            return None
        return raw_cli.decode() if isinstance(raw_cli, bytes) else raw_cli

    def get_agent_profile(self, r: redis.Redis, agent: str) -> str | None:
        profile_key = prefix(self.pod, self.tenant, agent=agent, resource="profile")
        raw_prof = r.get(profile_key)
        if not raw_prof:
            return None
        return raw_prof.decode() if isinstance(raw_prof, bytes) else raw_prof

    def get_agent_model(self, agent: str, provider: dict | None = None) -> str | None:
        """Vendor selection from the merged tenant env; local providers win."""
        if provider is not None:
            return None
        model = os.environ.get("DEFAULT_MODEL", "")
        for pair in os.environ.get("AGENT_MODELS", "").split(","):
            name, separator, value = pair.partition("=")
            if separator and name == agent:
                model = value
        return model or None

    def get_agent_provider(self, r: redis.Redis, agent: str) -> dict | None:
        """The model provider this agent runs against, or None for the vendor's.

        ⚠ The NAME lives per agent; the address lives outside Redis
        (``lib.provider_config``). A url in a Redis value would be a provider an
        agent could read and change, and the roster is a MAC table -- membership
        and port_type, nothing else.

        An agent with no provider name runs against the vendor. An agent whose
        name resolves to nothing raises ``MissingProviderError``: it must never
        fall through to the vendor.
        """
        key = prefix(self.pod, self.tenant, agent=agent, resource="provider")
        raw = r.get(key)
        if not raw:
            return None
        name = (raw.decode() if isinstance(raw, bytes) else raw).strip()
        if not name:
            return None
        try:
            provider = resolve_provider(self.tenant, name)
        except ProviderConfigError as exc:
            raise MissingProviderError(f"provider '{name}' cannot be resolved: {exc}") from None
        if provider is None:
            raise MissingProviderError(
                f"provider '{name}' is not configured ({env_key(name)}_URL is unset or removed); "
                f"the lead can add it with `h-mesh-office provider-add {name} --url URL --model MODEL`"
            )
        return provider

    def get_lead(self, r: redis.Redis) -> str | None:
        lead_key = prefix(self.pod, self.tenant, resource="lead")
        raw_lead = r.get(lead_key)
        if not raw_lead:
            return None
        return raw_lead.decode() if isinstance(raw_lead, bytes) else str(raw_lead)

    def consume_creation_correlation(self, r: redis.Redis, agent: str) -> str | None:
        """Consume the one-shot hire cause for a newly created window.

        Consumption before logging prefers an absent join over a stale, false
        join if tmux_reconciler dies between the Redis operation and stdout.
        """
        key = prefix(self.pod, self.tenant, agent=agent, resource="window.cause")
        raw = r.getdel(key)
        if not raw:
            return None
        return raw.decode() if isinstance(raw, bytes) else str(raw)

    def get_agent_resume(self, r: redis.Redis, agent: str) -> str | None:
        key = prefix(self.pod, self.tenant, agent=agent, resource="resume")
        val = r.get(key)
        return val.decode() if isinstance(val, bytes) else (str(val) if val is not None else None)

    def has_fresh_session_marker(self, r: redis.Redis, agent: str) -> bool:
        """True while a rollover ``tmux.fresh-session`` marker requests a fresh start.

        Fails closed (returns True -> forces ``resume=False``) on Redis errors so
        an unreadable marker never silently falls back to ``--continue``.
        """
        try:
            key = prefix(self.pod, self.tenant, agent=agent, resource=FRESH_SESSION_RESOURCE)
            return bool(r.get(key))
        except redis.RedisError as exc:
            try:
                log_record(
                    "tmux_reconciler", "warning", destination=agent,
                    reason=f"could not read tmux.fresh-session marker ({type(exc).__name__}); forcing resume=False",
                )
            except Exception:
                pass
            return True
        except Exception:
            return False

    def get_agent_skip_permissions(self, r: redis.Redis, agent: str) -> bool | None:
        key = prefix(self.pod, self.tenant, agent=agent, resource="skip-permissions")
        val = r.get(key)
        if val is None:
            return None
        val = val.decode() if isinstance(val, bytes) else val
        return val == "1"

    def get_agent_claude_tools(self, r: redis.Redis, agent: str) -> str | None:
        # ⚠ `None` (key absent) and `""` (published, unrestricted) are both
        # legitimate returns here and mean different things downstream --
        # do not coalesce them.
        key = prefix(self.pod, self.tenant, agent=agent, resource="claude-tools")
        val = r.get(key)
        if val is None:
            return None
        return val.decode() if isinstance(val, bytes) else val

    def log_window_created(self, r: redis.Redis, agent: str) -> None:
        log_record(
            "tmux_reconciler", "window_created", destination=agent,
            correlation_id=self.consume_creation_correlation(r, agent),
        )

    def ensure_server_and_session(
        self,
        r: redis.Redis,
        initial_window: str = "__init__",
        cli: str | None = None,
        profile: str | None = None,
        lead: str | None = None,
        provider: dict | None = None,
        resume: bool | None = None,
        skip_permissions: bool | None = None,
        claude_tools: str | None = None,
    ) -> None:
        ret, stdout, stderr = tmux_ops.run_tmux("has-session", "-t", self.session_name, socket=self.socket)
        if ret != 0:
            cwd = get_agent_workdir(initial_window) if initial_window != "__init__" else None
            cmd = [
                "new-session", "-d", "-s", self.session_name, "-n", initial_window, "-x", "120", "-y", "32"
            ]
            if cwd:
                try:
                    os.makedirs(cwd, exist_ok=True)
                except OSError:
                    pass
                cmd.extend(["-c", cwd])

            if initial_window != "__init__":
                try:
                    all_members = members(r, pod=self.pod, tenant=self.tenant)
                except Exception as exc:
                    try:
                        log_record("tmux_reconciler", "warning", reason=f"failed to read members from registry: {exc}")
                    except Exception:
                        pass
                    all_members = None
                write_agent_guide(
                    cwd, initial_window, self.tenant, lead=lead, profile=profile, cli=cli,
                    enrolled_entrances=all_members,
                )
                if cli:
                    if resume is None:
                        should_resume = tmux_ops.has_session_history(initial_window, cli, profile=profile, cwd=cwd)
                    else:
                        should_resume = resume
                    cmd_args = tmux_ops.start_agent_command(
                        cli, resume=should_resume, model=self.get_agent_model(initial_window, provider),
                    )
                else:
                    cmd_args = ["bash", "-il"]
                cmd.extend(
                    window_env(
                        initial_window, tenant=self.tenant, cwd=cwd, cli=cli, profile=profile, provider=provider,
                        skip_permissions=skip_permissions, claude_tools=claude_tools, log_file=self.log_file,
                    )
                    + cmd_args
                )

            code, out, err = tmux_ops.run_tmux(*cmd, socket=self.socket)
            if code != 0:
                log_record("tmux_reconciler", "error", reason=f"Failed to create tmux session: {err}")
            else:
                tmux_ops.run_tmux("set-window-option", "-t", f"{self.session_name}:{initial_window}", "automatic-rename", "off", socket=self.socket)
                tmux_ops.run_tmux("set-window-option", "-t", f"{self.session_name}:{initial_window}", "allow-rename", "off", socket=self.socket)
                if initial_window != "__init__":
                    self.log_window_created(r, initial_window)
                    self._spawned_agents[initial_window] = time.monotonic()
                    self._guide_migrated.discard(initial_window)

        # Set session & server options
        tmux_ops.run_tmux("set-option", "-g", "exit-empty", "off", socket=self.socket)
        tmux_ops.run_tmux("set-option", "-g", "default-size", "120x32", socket=self.socket)
        tmux_ops.run_tmux("set-option", "-g", "history-limit", "2000", socket=self.socket)
        tmux_ops.run_tmux("set-option", "-g", "automatic-rename", "off", socket=self.socket)
        tmux_ops.run_tmux("set-option", "-g", "allow-rename", "off", socket=self.socket)

    def get_windows(self) -> Set[str]:
        try:
            return tmux_ops.list_windows(self.session_name, socket=self.socket)
        except Exception:
            return set()

    def create_window(
        self,
        r: redis.Redis,
        agent_name: str,
        cli: str | None = None,
        profile: str | None = None,
        cwd: str | None = None,
        lead: str | None = None,
        provider: dict | None = None,
        resume: bool | None = None,
        skip_permissions: bool | None = None,
        claude_tools: str | None = None,
    ) -> bool:
        cwd = get_agent_workdir(agent_name, cwd)
        env_args = window_env(
            agent_name, tenant=self.tenant, cwd=cwd, cli=cli, profile=profile, provider=provider,
            skip_permissions=skip_permissions, claude_tools=claude_tools, log_file=self.log_file,
        )

        # ⚠ Not written here — tmux_ops.create_window below writes it for every
        # caller, and writing it twice is what dropped the lead sentence.
        if cli:
            if resume is None:
                should_resume = tmux_ops.has_session_history(agent_name, cli, profile=profile, cwd=cwd)
            else:
                should_resume = resume
            command = env_args + tmux_ops.start_agent_command(
                cli, resume=should_resume, model=self.get_agent_model(agent_name, provider),
            )
        else:
            command = env_args + ["bash", "-il"]

        try:
            all_members = members(r, pod=self.pod, tenant=self.tenant)
        except Exception as exc:
            try:
                log_record("tmux_reconciler", "warning", reason=f"failed to read members from registry: {exc}")
            except Exception:
                pass
            all_members = None

        ret, stdout, stderr = tmux_ops.create_window(
            self.session_name, agent_name, command=command, cwd=cwd, socket=self.socket,
            lead=lead, profile=profile, cli=cli, enrolled_entrances=all_members,
        )
        if ret == 0:
            try:
                self.log_window_created(r, agent_name)
            except Exception:
                pass
            self._spawned_agents[agent_name] = time.monotonic()
            # The guide was just rewritten (possibly as the dual-write, if claude
            # was not usable yet), so a window recreated for an agent the sweep
            # had already finished must be looked at again.
            self._guide_migrated.discard(agent_name)
            return True
        else:
            try:
                log_record("tmux_reconciler", "error", destination=agent_name, reason=f"new-window failed: {stderr}")
            except Exception:
                pass
            return False

    def kill_window(self, window_name: str) -> bool:
        ret, stdout, stderr = tmux_ops.kill_window(self.session_name, window_name, socket=self.socket)
        if ret == 0:
            self._spawned_agents.pop(window_name, None)
            self._known_windows.discard(window_name)
            return True
        else:
            log_record("tmux_reconciler", "error", destination=window_name, reason=f"kill-window failed: {stderr}")
            return False

    def _check_dead_windows(self, existing_windows: Set[str], roster_agents: Set[str], now: float) -> None:
        # Check recently spawned agents
        for agent in list(self._spawned_agents.keys()):
            spawn_time = self._spawned_agents[agent]
            if agent in existing_windows:
                if now - spawn_time >= self.poll_seconds:
                    self._failure_counts.pop(agent, None)
                    self._next_retry.pop(agent, None)
                    self._spawned_agents.pop(agent, None)
            else:
                self._spawned_agents.pop(agent, None)
                self._known_windows.discard(agent)
                if agent in roster_agents:
                    failures = self._failure_counts.get(agent, 0) + 1
                    self._failure_counts[agent] = failures
                    backoff = self._backoff(failures)
                    self._next_retry[agent] = now + backoff
                    log_record(
                        "tmux_reconciler",
                        "window_died",
                        destination=agent,
                        reason=f"window died immediately or exited; retry in {backoff:.0f}s (failure #{failures})",
                        count=failures,
                        waited=backoff,
                    )

        # Check agents that were known to be running previously, but are no longer in existing_windows
        for agent in list(self._known_windows):
            if agent not in existing_windows:
                self._known_windows.discard(agent)
                if agent in roster_agents and agent not in self._spawned_agents:
                    failures = self._failure_counts.get(agent, 0) + 1
                    self._failure_counts[agent] = failures
                    backoff = self._backoff(failures)
                    self._next_retry[agent] = now + backoff
                    log_record(
                        "tmux_reconciler",
                        "window_died",
                        destination=agent,
                        reason=f"window died or exited unexpectedly; retry in {backoff:.0f}s (failure #{failures})",
                        count=failures,
                        waited=backoff,
                    )

    def _backoff(self, failures: int) -> float:
        # Cap the exponent first: a counter that keeps growing (a provider
        # missing for hours) would overflow float before min() ever applied.
        return min(60.0, self.poll_seconds * (2 ** min(max(failures - 1, 0), 16)))

    def _provider_missing(self, agent: str, exc: Exception, now: float) -> None:
        """Hold an agent whose provider is not configured; never launch it."""
        failures = self._failure_counts.get(agent, 0) + 1
        self._failure_counts[agent] = failures
        backoff = self._backoff(failures)
        self._next_retry[agent] = now + backoff
        log_record(
            "tmux_reconciler", "error", destination=agent,
            reason=f"{exc}; not started, retry in {backoff:.0f}s (failure #{failures})",
            count=failures, waited=backoff,
        )

    def _migrate_guides(self, r: redis.Redis, agents: Set[str]) -> None:
        """Once per agent per process, except while claude's version blocks it.

        A sweep blocked only by an old/unknown claude (`kept: claude ...`) is
        retried on later passes: claude can self-update after the reconciler
        starts. Any other outcome is final. Never raises into the reconcile loop.
        """
        for agent in sorted(agents - self._guide_migrated):
            try:
                status = tmux_ops.migrate_agent_guide(
                    get_agent_workdir(agent), profile=self.get_agent_profile(r, agent),
                )
            except Exception as exc:
                self._guide_migrated.add(agent)
                try:
                    log_record("tmux_reconciler", "error", destination=agent,
                               reason=f"guide migration failed: {exc}")
                except Exception:
                    pass
                continue
            retry = status.startswith("kept: claude ")
            if not retry:
                self._guide_migrated.add(agent)
            if status != "absent" and self._guide_status.get(agent) != status:
                self._guide_status[agent] = status
                try:
                    log_record("tmux_reconciler", "guide_migrated", destination=agent, reason=status)
                except Exception:
                    pass

    def reconcile_once(self, r: redis.Redis) -> None:
        all_members = members(r, pod=self.pod, tenant=self.tenant)
        roster_agents = {
            a for a in all_members
            if port_type(r, pod=self.pod, tenant=self.tenant, agent=a) == "tmux"
        }
        now = time.monotonic()

        # Clean state for retired agents
        for agent in list(self._failure_counts.keys()):
            if agent not in roster_agents:
                self._failure_counts.pop(agent, None)
                self._next_retry.pop(agent, None)
                self._spawned_agents.pop(agent, None)

        # Check initial state of existing windows and detect dead windows
        existing_windows = self.get_windows()
        self._check_dead_windows(existing_windows, roster_agents, now)

        lead = self.get_lead(r)

        # Prefer an agent not currently in backoff as the initial session window
        ready_roster = [a for a in sorted(list(roster_agents)) if now >= self._next_retry.get(a, 0)]
        # The session's first window is a real launch, so it obeys the same
        # provider rule as every other: an agent whose provider is missing is
        # held in backoff and the next ready agent (or the placeholder) opens it.
        first_agent = "__init__"
        first_provider = None
        for candidate in ready_roster:
            try:
                first_provider = self.get_agent_provider(r, candidate)
            except MissingProviderError as exc:
                self._provider_missing(candidate, exc, now)
                continue
            first_agent = candidate
            break
        first_cli = self.get_agent_cli(r, first_agent) if first_agent != "__init__" else None
        first_profile = self.get_agent_profile(r, first_agent) if first_agent != "__init__" else None
        first_resume_raw = self.get_agent_resume(r, first_agent) if first_agent != "__init__" else None
        if first_agent != "__init__" and self.has_fresh_session_marker(r, first_agent):
            first_resume = False
        else:
            first_resume = True if first_resume_raw == "1" else (False if first_resume_raw == "0" else None)
        first_skip_permissions = (
            self.get_agent_skip_permissions(r, first_agent) if first_agent != "__init__" else None
        )
        first_claude_tools = (
            self.get_agent_claude_tools(r, first_agent) if first_agent != "__init__" else None
        )

        self.ensure_server_and_session(
            r,
            initial_window=first_agent,
            cli=first_cli,
            profile=first_profile,
            lead=lead,
            provider=first_provider,
            resume=first_resume,
            skip_permissions=first_skip_permissions,
            claude_tools=first_claude_tools,
        )

        existing_windows = self.get_windows()
        self._check_dead_windows(existing_windows, roster_agents, now)

        # Create missing agent windows first (respecting backoff)
        for agent in sorted(list(roster_agents)):
            if agent not in existing_windows:
                if now < self._next_retry.get(agent, 0):
                    continue
                cli = self.get_agent_cli(r, agent)
                profile = self.get_agent_profile(r, agent)
                try:
                    provider = self.get_agent_provider(r, agent)
                except MissingProviderError as exc:
                    self._provider_missing(agent, exc, now)
                    continue
                resume_raw = self.get_agent_resume(r, agent)
                if self.has_fresh_session_marker(r, agent):
                    resume = False
                else:
                    resume = True if resume_raw == "1" else (False if resume_raw == "0" else None)
                skip_permissions = self.get_agent_skip_permissions(r, agent)
                claude_tools = self.get_agent_claude_tools(r, agent)
                self.create_window(
                    r, agent, cli=cli, profile=profile, lead=lead, provider=provider, resume=resume,
                    skip_permissions=skip_permissions, claude_tools=claude_tools,
                )

        # Already-live agents never get their guide rewritten (their window is
        # not recreated), so a duplicate CLAUDE.md from an older dual-write
        # build would stay forever. Sweep each agent once per process.
        self._migrate_guides(r, roster_agents & set(self.get_windows()))

        # A cause marker beside an already-present window did not cause that
        # window. Consume it without attaching it to a later crash recovery.
        for agent in roster_agents & existing_windows:
            self.consume_creation_correlation(r, agent)

        # Re-fetch after creations to decide cleanup and dead window detection
        existing_windows = self.get_windows()
        self._check_dead_windows(existing_windows, roster_agents, now)

        # Remove windows that are no longer in roster.
        #
        # ⚠ The session must keep at least one window or tmux exits.
        # When the roster is empty, the placeholder __init__ must be preserved, and
        # any stale windows other than __init__ must be removed.
        # When the roster has active agents, any agent window not in
        # roster_agents (including __init__) is stale. Reserved __run__
        # windows are outside agent lifecycle and are always preserved.
        if not roster_agents:
            active_windows = {
                w for w in existing_windows
                if w != "__init__" and not tmux_ops.is_run_window(w)
            }
            if active_windows and not self.allow_empty_roster:
                msg = (
                    f"Refusing to reap {len(active_windows)} window(s) ({', '.join(sorted(active_windows))}) "
                    f"in session '{self.session_name}': roster is empty. "
                    f"Set allow_empty_roster=True or TMUX_ALLOW_EMPTY_ROSTER=1 to override."
                )
                log_record("tmux_reconciler", "error", reason=msg)
                raise tmux_ops.EmptyRosterError(msg)

            placeholder = "__init__"
            if placeholder not in existing_windows:
                ret, _, stderr = tmux_ops.create_window(
                    self.session_name, placeholder, command=["bash", "-il"], socket=self.socket
                )
                if ret == 0:
                    existing_windows.add(placeholder)
                else:
                    log_record("tmux_reconciler", "error", destination=placeholder,
                               reason=f"placeholder window failed, keeping stale window: {stderr}")
            stale = [w for w in sorted(existing_windows)
                     if w != placeholder and not tmux_ops.is_run_window(w)]
        else:
            stale = [w for w in sorted(existing_windows)
                     if w not in roster_agents and not tmux_ops.is_run_window(w)]

        for window in stale:
            if len(existing_windows) > 1:
                if self.kill_window(window):
                    existing_windows.remove(window)

        self._known_windows = {w for w in existing_windows if not tmux_ops.is_run_window(w)}

        self._sync_run_windows(r)

    def _sync_run_windows(self, r: redis.Redis) -> None:
        """Publish `office run` window state and honour `office run-rm` requests.

        Never raises into the reconcile loop: run windows are outside the
        roster, so a fault here must not stop agent windows being reconciled.
        """
        try:
            run_windows.process_removals(
                r, pod=self.pod, tenant=self.tenant, session=self.session_name, socket=self.socket,
            )
            run_windows.publish(
                r, pod=self.pod, tenant=self.tenant, session=self.session_name, socket=self.socket,
            )
        except Exception as exc:
            try:
                log_record("tmux_reconciler", "error", reason=f"run window sync failed: {exc}")
            except Exception:
                pass

    def run_forever(self) -> None:
        r = redis.Redis.from_url(self.redis_url)
        log_record("tmux_reconciler", "started", reason=f"session={self.session_name}")
        while True:
            try:
                self.reconcile_once(r)
            except Exception as e:
                log_record("tmux_reconciler", "error", reason=f"Reconciliation exception: {e}")
            time.sleep(self.poll_seconds)
