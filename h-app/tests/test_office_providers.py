"""`provider-add` / `providers` / `provider-rm` (lead-only writes, no secrets out)."""

import io
import json
import os
import stat
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from lib import provider_config as pc
from modules.office.cli import main as office_main
from test_office_cli import POD, TENANT, FakeRedis
from test_office_interoffice import LEAD

TOKEN = "tok-very-secret-123"


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    monkeypatch.setenv("H_MESH_STATE_DIR", str(tmp_path / "state"))
    for key in list(os.environ):
        if key.startswith("PROVIDER_"):
            monkeypatch.delenv(key)


def run(argv, monkeypatch, *, lead="architect", as_agent="architect", stdin=None):
    r = FakeRedis()
    if lead is not None:
        r.values[LEAD] = lead
    if stdin is not None:
        monkeypatch.setattr(sys, "stdin", io.StringIO(stdin))
    with patch("modules.office.cli._context", return_value=(r, POD, TENANT, as_agent)):
        office_main(argv)


def refused(argv, monkeypatch, **kw):
    with pytest.raises(SystemExit) as info:
        run(argv, monkeypatch, **kw)
    return info.value.code


ADD = ["provider-add", "gpu", "--url", "http://10.0.0.5:8000/v1/", "--model", "qwen"]


def test_add_is_lead_only(monkeypatch, capsys):
    assert refused(ADD, monkeypatch, lead=None) == 1
    assert "no lead" in capsys.readouterr().err
    assert refused(ADD, monkeypatch, lead="someone-else") == 1
    assert "lead-only" in capsys.readouterr().err
    assert pc.list_providers(TENANT) == []


def test_add_normalizes_and_is_visible_to_providers(monkeypatch, capsys):
    run([*ADD, "--small-model", "qwen-s"], monkeypatch)
    assert "added provider gpu -> http://10.0.0.5:8000 (model qwen)" in capsys.readouterr().out
    assert pc.resolve_provider(TENANT, "gpu")["url"] == "http://10.0.0.5:8000"
    run(["providers"], monkeypatch, as_agent="worker", lead="architect")   # any agent may list
    out = capsys.readouterr().out
    assert out.splitlines() == ["gpu\thttp://10.0.0.5:8000\tmodel qwen\tsmall model qwen-s\ttoken none"]


def test_update_says_updated(monkeypatch, capsys):
    run(ADD, monkeypatch)
    run([*ADD[:2], "--url", "https://h.example", "--model", "m2"], monkeypatch)
    assert "updated provider gpu -> https://h.example" in capsys.readouterr().out[-80:]


@pytest.mark.parametrize("bad", [
    ["--url", "ftp://h", "--model", "m"], ["--url", "http://", "--model", "m"],
    ["--url", "h:8000", "--model", "m"], ["--url", "http://h\nx", "--model", "m"],
    ["--url", "http://h", "--model", " "], ["--url", "http://h", "--model", "a\nb"],
    ["--url", "http://h", "--model", "m", "--small-model", ""],
])
def test_add_validates_url_and_models_before_saving(monkeypatch, capsys, bad):
    assert refused(["provider-add", "gpu", *bad], monkeypatch) == 1
    assert "office: error:" in capsys.readouterr().err
    assert pc.list_providers(TENANT) == []


def test_add_validates_the_name(monkeypatch):
    assert refused(["provider-add", "Bad Name", "--url", "http://h", "--model", "m"], monkeypatch) == 1


def test_token_from_stdin_is_saved_and_never_printed(monkeypatch, capsys, tmp_path):
    run([*ADD, "--token-stdin"], monkeypatch, stdin=TOKEN + "\n")
    run(["providers"], monkeypatch)
    out = capsys.readouterr()
    assert TOKEN not in out.out + out.err
    assert "token set" in out.out and "token saved" in out.out
    assert pc.resolve_provider(TENANT, "gpu")["token"] == TOKEN
    assert stat.S_IMODE(pc.store_path(TENANT).stat().st_mode) == 0o600


def test_token_from_file(monkeypatch, capsys, tmp_path):
    secret = tmp_path / "tok"
    secret.write_text(f"  {TOKEN}\n")
    run([*ADD, "--token-file", str(secret)], monkeypatch)
    assert TOKEN not in "".join(capsys.readouterr())
    assert pc.resolve_provider(TENANT, "gpu")["token"] == TOKEN


def test_token_sources_are_exclusive_and_must_be_one_line(monkeypatch, capsys, tmp_path):
    secret = tmp_path / "tok"
    secret.write_text("x")
    assert refused([*ADD, "--token-file", str(secret), "--token-stdin"], monkeypatch) == 2
    assert refused([*ADD, "--token-stdin"], monkeypatch, stdin="a\nb\n") == 1
    assert refused([*ADD, "--token-stdin"], monkeypatch, stdin="  \n") == 1
    assert refused([*ADD, "--token-file", str(tmp_path / "missing")], monkeypatch) == 1
    assert "a\nb" not in capsys.readouterr().err
    assert pc.list_providers(TENANT) == []


def test_a_token_is_not_accepted_as_an_argument(monkeypatch):
    assert refused([*ADD, "--token", TOKEN], monkeypatch) == 2


def test_providers_with_none_configured(monkeypatch, capsys):
    run(["providers"], monkeypatch)
    assert capsys.readouterr().out == "no providers configured\n"


def test_providers_lists_inherited_env_without_secrets(monkeypatch, capsys):
    monkeypatch.setenv("PROVIDER_LOCAL_URL", "http://base:8000")
    monkeypatch.setenv("PROVIDER_LOCAL_TOKEN", TOKEN)
    run(["providers"], monkeypatch)
    out = capsys.readouterr().out
    assert out == "local\thttp://base:8000\tmodel -\ttoken set\n"


def test_rm_is_lead_only_removes_and_hides_inherited(monkeypatch, capsys):
    monkeypatch.setenv("PROVIDER_LOCAL_URL", "http://base:8000")
    assert refused(["provider-rm", "local"], monkeypatch, lead="someone-else") == 1
    assert pc.resolve_provider(TENANT, "local") is not None
    run(["provider-rm", "local"], monkeypatch)
    assert "removed provider local" in capsys.readouterr().out
    assert pc.resolve_provider(TENANT, "local") is None
    run(["providers"], monkeypatch)
    assert capsys.readouterr().out == "no providers configured\n"


def test_rm_of_an_unknown_provider_errors(monkeypatch, capsys):
    assert refused(["provider-rm", "ghost"], monkeypatch) == 1
    assert "unknown provider 'ghost'" in capsys.readouterr().err


def test_commands_are_in_the_table_and_the_audit_log_has_no_token(monkeypatch):
    from modules.office import cli
    names = {n for names, _, _ in cli._COMMAND_TABLE for n in names}
    assert {"provider-add", "providers", "provider-rm"} <= names
    with patch("modules.office.cli.log_record") as log:
        run([*ADD, "--token-stdin"], monkeypatch, stdin=TOKEN)
    assert TOKEN not in json.dumps([c.kwargs for c in log.call_args_list])


@pytest.mark.parametrize("url", [
    "http://user:pw-secret@h:8000", "http://pw-secret@h", "http://h:8000?key=pw-secret",
    "http://h:8000/#pw-secret", "http://h:99999/pw-secret", "http://h:abc", "http://ho st/pw-secret",
    "/", "http://", "pw-secret",
])
def test_add_rejects_credentials_queries_ports_and_hosts_without_echoing_or_logging_them(monkeypatch, capsys, url):
    with patch("modules.office.cli.log_record") as log:
        assert refused(["provider-add", "gpu", "--url", url, "--model", "m"], monkeypatch) == 1
    out = capsys.readouterr()
    assert "pw-secret" not in out.out + out.err
    assert "invalid --url" in out.err
    assert "pw-secret" not in json.dumps([c.kwargs for c in log.call_args_list], default=str)
    assert pc.list_providers(TENANT) == []


def test_providers_never_prints_a_credential_bearing_inherited_url(monkeypatch, capsys):
    monkeypatch.setenv("PROVIDER_LEAKY_URL", "http://user:pw-secret@h:8000")
    monkeypatch.setenv("PROVIDER_FINE_URL", "http://ok:1")
    run(["providers"], monkeypatch)
    out = capsys.readouterr()
    assert "pw-secret" not in out.out + out.err
    assert out.out.splitlines() == ["fine\thttp://ok:1\tmodel -\ttoken none", "leaky\t(invalid)\tmodel -\ttoken none"]
