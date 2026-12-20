"""The tmux reconciler never launches an agent bound to a missing provider
against the vendor, and starts it once the provider is added (#66)."""

import os
import sys
from pathlib import Path

import pytest

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib import provider_config
from modules.tmux import reconciler as rec
from modules.tmux.reconciler import MissingProviderError, TmuxReconciler

POD, TENANT = "acme", "hq"


class Redis:
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def bind(self, agent, resource, value):
        self.values[prefix(POD, TENANT, agent=agent, resource=resource)] = value


class Harness:
    """A TmuxReconciler with tmux replaced by a set of window names."""

    def __init__(self, monkeypatch, agents):
        self.windows: set[str] = set()
        self.launches: list[tuple[str, object]] = []
        self.logs: list[tuple] = []
        self.r = Redis()
        monkeypatch.setattr(rec, "members", lambda r, pod, tenant: set(agents))
        monkeypatch.setattr(rec, "port_type", lambda r, pod, tenant, agent: "tmux")
        monkeypatch.setattr(rec, "log_record", lambda *a, **k: self.logs.append((a, k)))
        self.rec = TmuxReconciler(POD, TENANT, "redis://unused", poll_seconds=5.0)
        self.rec.get_windows = lambda: set(self.windows)
        self.rec._sync_run_windows = lambda r: None
        self.rec._migrate_guides = lambda r, a: None
        self.rec.consume_creation_correlation = lambda r, a: None
        self.rec.kill_window = lambda w: (self.windows.discard(w), True)[1]

        def ensure(r, initial_window, provider=None, **kw):
            self.launches.append((initial_window, provider))
            self.windows.add(initial_window)

        def create(r, agent, provider=None, **kw):
            self.launches.append((agent, provider))
            self.windows.add(agent)
            return True

        self.rec.ensure_server_and_session = ensure
        self.rec.create_window = create

    def launched(self):
        return [name for name, _ in self.launches]

    def errors(self, agent):
        return [k for a, k in self.logs if a[:2] == ("tmux_reconciler", "error") and k.get("destination") == agent]

    def expire_backoff(self):
        self.rec._next_retry.clear()


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    monkeypatch.setenv("H_MESH_STATE_DIR", str(tmp_path / "state"))
    for key in list(os.environ):
        if key.startswith("PROVIDER_"):
            monkeypatch.delenv(key)


def test_a_bound_agent_with_no_provider_raises_instead_of_returning_the_vendor(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    h.r.bind("bob", "provider", "gpu")
    with pytest.raises(MissingProviderError) as info:
        h.rec.get_agent_provider(h.r, "bob")
    assert "PROVIDER_GPU_URL" in str(info.value) and "provider-add" in str(info.value)


def test_an_unbound_agent_still_runs_against_the_vendor(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    assert h.rec.get_agent_provider(h.r, "bob") is None
    h.r.bind("bob", "provider", "  ")
    assert h.rec.get_agent_provider(h.r, "bob") is None


def test_a_configured_provider_resolves_from_the_environment(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    h.r.bind("bob", "provider", "gpu")
    monkeypatch.setenv("PROVIDER_GPU_URL", "http://h:8000/")
    assert h.rec.get_agent_provider(h.r, "bob")["url"] == "http://h:8000"


def test_a_missing_provider_never_creates_a_window_and_waits_in_backoff(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    h.r.bind("bob", "provider", "gpu")
    h.rec.reconcile_once(h.r)
    # the session opened on the placeholder, not on bob against the vendor
    assert h.launched() == ["__init__"] and h.launches[0][1] is None
    assert "bob" not in h.windows
    (err,) = h.errors("bob")
    assert "provider 'gpu' is not configured" in err["reason"]
    assert h.rec._failure_counts["bob"] == 1
    h.rec.reconcile_once(h.r)   # still in backoff: nothing new, no log spam
    assert "bob" not in h.launched() and len(h.errors("bob")) == 1


def test_the_first_window_skips_a_missing_provider_for_the_next_ready_agent(monkeypatch):
    h = Harness(monkeypatch, ["alice", "bob"])
    h.r.bind("alice", "provider", "gpu")          # alice sorts first, provider absent
    h.rec.reconcile_once(h.r)
    assert h.launched() == ["bob"]
    assert h.launches == [("bob", None)]
    assert "alice" not in h.windows


def test_a_later_missing_window_is_held_while_other_agents_start(monkeypatch):
    h = Harness(monkeypatch, ["alice", "bob", "carol"])
    h.r.bind("bob", "provider", "gpu")
    h.rec.reconcile_once(h.r)
    assert sorted(h.windows) == ["alice", "carol"]
    assert all(provider is None for _, provider in h.launches)


def test_the_agent_starts_automatically_after_provider_add(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    h.r.bind("bob", "provider", "gpu")
    h.rec.reconcile_once(h.r)
    assert "bob" not in h.windows
    provider_config.add_provider(TENANT, "gpu", "http://h:8000", "qwen", token="t")
    h.expire_backoff()
    h.rec.reconcile_once(h.r)
    assert "bob" in h.windows
    (name, provider) = h.launches[-1]
    assert name == "bob"
    assert provider["url"] == "http://h:8000" and provider["model"] == "qwen" and provider["token"] == "t"


def test_provider_rm_holds_a_new_launch_even_with_the_old_environment(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    h.r.bind("bob", "provider", "gpu")
    monkeypatch.setenv("PROVIDER_GPU_URL", "http://stale:8000")
    provider_config.remove_provider(TENANT, "gpu")
    h.rec.reconcile_once(h.r)
    assert "bob" not in h.windows and h.launched() == ["__init__"]


def test_an_unreadable_provider_store_fails_closed(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    h.r.bind("bob", "provider", "gpu")
    monkeypatch.setenv("PROVIDER_GPU_URL", "http://stale:8000")
    path = provider_config.store_path(TENANT)
    path.parent.mkdir(parents=True)
    path.write_text("nope")
    h.rec.reconcile_once(h.r)
    assert "bob" not in h.windows
    assert "cannot be resolved" in h.errors("bob")[0]["reason"]


def test_backoff_exponent_is_capped_so_a_long_outage_never_overflows(monkeypatch):
    h = Harness(monkeypatch, ["alice", "bob"])
    h.r.bind("bob", "provider", "gpu")
    for failures in (17, 1024, 10**6, 10**9):
        assert h.rec._backoff(failures) == 60.0
    assert h.rec._backoff(1) == 5.0 and h.rec._backoff(0) == 5.0
    h.rec._failure_counts["bob"] = 10**6          # missing for a very long time
    h.rec.reconcile_once(h.r)                     # must not raise, and alice still starts
    assert "alice" in h.windows and "bob" not in h.windows
    assert h.rec._next_retry["bob"] > 0


def test_a_provider_whose_url_normalizes_to_empty_is_never_launched(monkeypatch):
    h = Harness(monkeypatch, ["bob"])
    h.r.bind("bob", "provider", "gpu")
    monkeypatch.setenv("PROVIDER_GPU_URL", "/")
    h.rec.reconcile_once(h.r)
    assert "bob" not in h.windows
    assert "cannot be resolved" in h.errors("bob")[0]["reason"]
