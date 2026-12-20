"""lib/provider_config: one resolver for named local providers, plus the
runtime store behind `provider-add` / `provider-rm`."""

import json
import os
import stat
import sys
import threading
from pathlib import Path

import pytest

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from lib import provider_config as pc
from services.tenant_config import write_tenant_env

TENANT = "hq"


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    monkeypatch.setenv("H_MESH_STATE_DIR", str(tmp_path / "state"))
    for key in list(os.environ):
        if key.startswith("PROVIDER_"):
            monkeypatch.delenv(key)
    return tmp_path / "state"


def test_unknown_and_blank_names_resolve_to_none():
    assert pc.resolve_provider(TENANT, "nope") is None
    assert pc.resolve_provider(TENANT, "  ") is None


def test_environment_fallback_normalizes_the_name(monkeypatch):
    monkeypatch.setenv("PROVIDER_OFFICE_GPU_URL", "http://10.0.0.5:8000/")
    monkeypatch.setenv("PROVIDER_OFFICE_GPU_MODEL", "qwen")
    monkeypatch.setenv("PROVIDER_OFFICE_GPU_SMALL_MODEL", "qwen-s")
    monkeypatch.setenv("PROVIDER_OFFICE_GPU_TOKEN", "tok")
    found = pc.resolve_provider(TENANT, " Office-GPU ")
    assert found == {"name": "office-gpu", "url": "http://10.0.0.5:8000", "token": "tok",
                     "model": "qwen", "small_model": "qwen-s"}


def test_tenant_env_file_is_the_fallback_for_a_shell_without_provider_vars():
    write_tenant_env(TENANT, {"PROVIDER_LOCAL_URL": "http://persisted:8000",
                              "PROVIDER_LOCAL_MODEL": "m", "PROVIDER_LOCAL_KIND": "vllm"})
    found = pc.resolve_provider(TENANT, "local")
    assert found["url"] == "http://persisted:8000" and found["model"] == "m"
    assert [p["name"] for p in pc.list_providers(TENANT)] == ["local"]  # _KIND is not a provider


def test_live_environment_wins_over_the_tenant_env_file(monkeypatch):
    write_tenant_env(TENANT, {"PROVIDER_LOCAL_URL": "http://persisted:8000"})
    monkeypatch.setenv("PROVIDER_LOCAL_URL", "http://live:8000")
    assert pc.resolve_provider(TENANT, "local")["url"] == "http://live:8000"


def test_runtime_add_wins_over_a_stale_environment_without_a_restart(monkeypatch):
    monkeypatch.setenv("PROVIDER_LOCAL_URL", "http://old:8000")
    monkeypatch.setenv("PROVIDER_LOCAL_MODEL", "old-model")
    assert pc.add_provider(TENANT, "local", "http://new:9000", "new-model") is True
    found = pc.resolve_provider(TENANT, "local")
    assert found["url"] == "http://new:9000" and found["model"] == "new-model"
    assert found["token"] is None   # the old model/token do not leak into the override


def test_runtime_add_of_a_new_name_reports_it_did_not_exist():
    assert pc.add_provider(TENANT, "Gpu-2", "http://h:1", "m", small_model="s", token="t") is False
    assert pc.resolve_provider(TENANT, "gpu-2") == {
        "name": "gpu-2", "url": "http://h:1", "token": "t", "model": "m", "small_model": "s"}


def test_runtime_rm_hides_an_inherited_provider_immediately(monkeypatch):
    monkeypatch.setenv("PROVIDER_LOCAL_URL", "http://old:8000")
    pc.remove_provider(TENANT, "local")
    assert pc.resolve_provider(TENANT, "local") is None
    assert pc.list_providers(TENANT) == []
    # and a later add clears the tombstone
    pc.add_provider(TENANT, "local", "http://back:1", "m")
    assert pc.resolve_provider(TENANT, "local")["url"] == "http://back:1"
    assert json.loads(pc.store_path(TENANT).read_text())["removed"] == []


def test_rm_of_a_runtime_only_provider_still_tombstones_it():
    pc.add_provider(TENANT, "tmp", "http://h:1", "m")
    pc.remove_provider(TENANT, "tmp")
    assert pc.resolve_provider(TENANT, "tmp") is None
    assert json.loads(pc.store_path(TENANT).read_text()) == {"providers": {}, "removed": ["tmp"]}


def test_rm_of_an_unknown_provider_raises_and_writes_nothing():
    with pytest.raises(KeyError):
        pc.remove_provider(TENANT, "ghost")
    assert not pc.store_path(TENANT).exists()


def test_listing_merges_base_and_runtime_and_never_carries_a_token(monkeypatch):
    monkeypatch.setenv("PROVIDER_A_URL", "http://a:1")
    monkeypatch.setenv("PROVIDER_A_TOKEN", "super-secret")
    monkeypatch.setenv("PROVIDER_GONE_URL", "http://gone:1")
    pc.add_provider(TENANT, "b", "http://b:1", "bm", token="also-secret")
    pc.remove_provider(TENANT, "gone")
    listing = pc.list_providers(TENANT)
    assert [p["name"] for p in listing] == ["a", "b"]
    assert [p["has_token"] for p in listing] == [True, True]
    assert "secret" not in json.dumps(listing)


def test_store_is_private_from_creation_and_replaced_atomically(isolated):
    pc.add_provider(TENANT, "p", "http://h:1", "m", token="tok")
    for name in ("providers.json", "providers.lock"):
        mode = stat.S_IMODE((isolated / TENANT / name).stat().st_mode)
        assert mode == 0o600, name
    assert [p.name for p in (isolated / TENANT).glob("providers.*.tmp")] == []


def test_a_permissive_umask_cannot_expose_the_store(isolated):
    old = os.umask(0)
    try:
        pc.add_provider(TENANT, "p", "http://h:1", "m", token="tok")
    finally:
        os.umask(old)
    assert stat.S_IMODE((isolated / TENANT / "providers.json").stat().st_mode) == 0o600


def test_a_corrupt_store_fails_closed_instead_of_reading_as_empty(monkeypatch):
    monkeypatch.setenv("PROVIDER_LOCAL_URL", "http://old:8000")
    path = pc.store_path(TENANT)
    path.parent.mkdir(parents=True)
    path.write_text("{not json")
    with pytest.raises(pc.ProviderConfigError):
        pc.resolve_provider(TENANT, "local")   # would otherwise un-hide a removed provider
    with pytest.raises(pc.ProviderConfigError):
        pc.add_provider(TENANT, "x", "http://h:1", "m")
    assert path.read_text() == "{not json"


def test_invalid_names_are_refused():
    for bad in ("", "UP per", "-x", "x-", "a/b", "a" * 64, "12345", "x y"):
        with pytest.raises(pc.ProviderConfigError):
            pc.validate_name(bad)


def test_concurrent_adds_all_persist():
    def add(i):
        pc.add_provider(TENANT, f"p{i}", f"http://h:{i}", "m")
    threads = [threading.Thread(target=add, args=(i,)) for i in range(12)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(json.loads(pc.store_path(TENANT).read_text())["providers"]) == 12


def test_clear_override_drops_only_the_named_entry_and_tombstone(monkeypatch):
    monkeypatch.setenv("PROVIDER_LOCAL_URL", "http://base:1")
    monkeypatch.setenv("PROVIDER_OLD_URL", "http://old:1")
    pc.add_provider(TENANT, "local", "http://override:1", "m")
    pc.add_provider(TENANT, "other", "http://other:1", "m")
    pc.remove_provider(TENANT, "old")
    pc.clear_override(TENANT, "local")
    pc.clear_override(TENANT, "old")
    assert pc.resolve_provider(TENANT, "local")["url"] == "http://base:1"
    assert pc.resolve_provider(TENANT, "old")["url"] == "http://old:1"
    assert pc.resolve_provider(TENANT, "other")["url"] == "http://other:1"


def test_clear_override_without_a_store_creates_nothing():
    pc.clear_override(TENANT, "local")
    assert not pc.store_path(TENANT).exists()


def test_the_clear_override_entrypoint_keeps_other_runtime_providers(monkeypatch):
    pc.add_provider(TENANT, "local", "http://o:1", "m")
    pc.add_provider(TENANT, "keep", "http://k:1", "m")
    assert pc.main(["clear-override", TENANT, "local"]) == 0
    assert pc.resolve_provider(TENANT, "local") is None
    assert pc.resolve_provider(TENANT, "keep")["url"] == "http://k:1"


SECRET = "s3cr3t-pw"


@pytest.mark.parametrize("raw,expected", [
    ("http://h:8000", "http://h:8000"),
    (" https://gpu.example.com/ ", "https://gpu.example.com"),
    ("http://10.0.0.5:8000/v1/", "http://10.0.0.5:8000"),
    ("http://[::1]:8000", "http://[::1]:8000"),
    ("http://h/prefix/v1", "http://h/prefix"),
])
def test_normalize_url_accepts_endpoints(raw, expected):
    assert pc.normalize_url(raw) == expected


@pytest.mark.parametrize("raw", [
    "", "   ", "/", "///", "/v1", "http://", "http:///v1", "ftp://h", "h:8000", "http://h:99999",
    "http://h:abc", f"http://user:{SECRET}@h:8000", f"http://{SECRET}@h", f"http://h:8000?key={SECRET}",
    f"http://h:8000/#{SECRET}", f"http://h x/{SECRET}", f"http://h\n{SECRET}", "http://-bad-.host/", "http://[::1",
    "http://ho st", None, 5,
])
def test_normalize_url_refuses_everything_that_is_not_an_endpoint_without_echoing_it(raw):
    with pytest.raises(pc.ProviderConfigError) as info:
        pc.normalize_url(raw)
    assert SECRET not in str(info.value)


def test_add_provider_refuses_an_invalid_url_before_writing():
    with pytest.raises(pc.ProviderConfigError):
        pc.add_provider(TENANT, "p", "/", "m")
    assert not pc.store_path(TENANT).exists()


@pytest.mark.parametrize("value", ["/", "///", "http://", f"http://u:{SECRET}@h"])
def test_an_inherited_url_that_does_not_normalize_to_an_endpoint_fails_closed(monkeypatch, value):
    monkeypatch.setenv("PROVIDER_BAD_URL", value)
    with pytest.raises(pc.ProviderConfigError) as info:
        pc.resolve_provider(TENANT, "bad")        # never None-then-vendor, never an empty url
    assert SECRET not in str(info.value)
    (item,) = pc.list_providers(TENANT)
    assert item["url"] == "(invalid)" and SECRET not in json.dumps(item)


def test_a_blank_inherited_url_means_not_configured(monkeypatch):
    monkeypatch.setenv("PROVIDER_BAD_URL", "  ")
    assert pc.resolve_provider(TENANT, "bad") is None


def test_a_hand_written_runtime_entry_that_normalizes_to_empty_fails_closed():
    path = pc.store_path(TENANT)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"providers": {"bad": {"url": "/"}}, "removed": []}))
    with pytest.raises(pc.ProviderConfigError):
        pc.resolve_provider(TENANT, "bad")
    path.write_text(json.dumps({"providers": {"bad": {"url": "http://h", "model": 5}}, "removed": []}))
    with pytest.raises(pc.ProviderConfigError):
        pc.resolve_provider(TENANT, "bad")


def test_a_removal_made_in_a_clean_shell_still_hides_an_older_daemons_environment(monkeypatch):
    # clean shell: no PROVIDER_* anywhere, so the caller sees no base provider
    pc.add_provider(TENANT, "gpu", "http://runtime:1", "m")
    pc.remove_provider(TENANT, "gpu")
    assert json.loads(pc.store_path(TENANT).read_text())["removed"] == ["gpu"]
    # the daemon started earlier and still carries the old variable
    monkeypatch.setenv("PROVIDER_GPU_URL", "http://stale-daemon:1")
    assert pc.resolve_provider(TENANT, "gpu") is None
    assert pc.list_providers(TENANT) == []
    # re-adding clears the tombstone again
    pc.add_provider(TENANT, "gpu", "http://again:1", "m")
    assert pc.resolve_provider(TENANT, "gpu")["url"] == "http://again:1"


def test_names_agree_with_what_hire_provider_accepts():
    from core.keys import RESERVED, prefix
    candidates = ["gpu", "local", "gpu-2", "7", "0123", *sorted(RESERVED)]
    for name in candidates:
        try:
            prefix("check", "check", agent=name, resource="provider")
            hire_accepts = True
        except KeyError:
            hire_accepts = False
        try:
            pc.validate_name(name)
            add_accepts = True
        except pc.ProviderConfigError:
            add_accepts = False
        assert add_accepts == hire_accepts, name
