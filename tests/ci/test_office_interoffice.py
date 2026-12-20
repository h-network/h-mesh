"""Inter-office office CLI: send --office, address book, cooperation grants.

Runs against real isolated Redis, the real merged `lib.coop_tokens`, and a real
local loopback `ThreadingHTTPServer` so headers, redirects, refused connections,
timeouts, token hashing/revocation, and Redis TTLs are all genuine behaviour.
"""

import io
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import pytest

TESTS_DIR = Path(__file__).resolve().parents[1]
H_APP = TESTS_DIR.parent / "h-app"
for _p in (str(TESTS_DIR), str(H_APP)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from _office_redis_helper import (
    OfficeRedis,
    get_str,
    hget_str,
    hgetall_str,
    isolated_office_redis,
)
from core.keys import incarnation_key, prefix
from lib import coop_tokens
from modules.office import cli as office_cli
from modules.office.cli import main as office_main
from test_office_cli import POD, TENANT, FakeRedis, _env

SECRET = "S" * 43
TOKEN_ID = "ab12cd34ef567890"
TOKEN = f"coop.{TOKEN_ID}.{SECRET}"
STREAM_ID = "0123456789abcdef0123456789abcdef"
OFFICES = prefix(POD, TENANT, resource="offices")
OFFICE_TOKENS = prefix(POD, TENANT, resource="offices.tokens")
LEAD = prefix(POD, TENANT, resource="lead")


class Redis(FakeRedis):
    """Compatibility shim kept solely for untouched external callers
    (`test_office_by_name`, `test_office_link_verify`, `test_office_tls`).
    Zero tests in this file instantiate it.
    """

    def __init__(self, **kw):
        super().__init__(**kw)
        self.set_ttls = {}

    def set(self, key, value, ex=None, nx=False):
        self.set_ttls[key] = ex
        return super().set(key, value, ex=ex, nx=nx)


class Remote:
    """A throwaway remote office api door."""

    def __init__(self, handler, tls=None):
        self.requests = []
        remote = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                remote.requests.append({
                    "path": self.path, "auth": self.headers.get("Authorization"),
                    "body": json.loads(body),
                })
                handler(self)

            def do_GET(self):
                remote.requests.append({
                    "method": "GET", "path": self.path,
                    "auth": self.headers.get("Authorization"), "body": None,
                })
                handler(self)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        scheme = "http"
        if tls is not None:
            import ssl
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*tls)
            self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
            scheme = "https"
        self.url = f"{scheme}://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def reply(code, payload=None, raw=None, headers=()):
    def handler(h):
        data = raw if raw is not None else json.dumps(payload).encode()
        h.send_response(code)
        for k, v in headers:
            h.send_header(k, v)
        h.send_header("Content-Type", "application/json")
        h.send_header("Content-Length", str(len(data)))
        h.end_headers()
        h.wfile.write(data)
    return handler


@pytest.fixture
def remote():
    made = []

    def make(handler, tls=None):
        rem = Remote(handler, tls=tls)
        made.append(rem)
        return rem
    yield make
    for rem in made:
        rem.close()


@pytest.fixture
def office():
    with isolated_office_redis(tenant_prefix="interoffice") as ctx:
        yield ctx


def book(r, url, name="beta", participant="alpha-office", token=TOKEN):
    if isinstance(r, OfficeRedis):
        client, offices_key, tokens_key = r.r, r.key("offices"), r.key("offices.tokens")
    else:
        client, offices_key, tokens_key = r, OFFICES, OFFICE_TOKENS
    client.hset(offices_key, name, json.dumps({
        "url": url, "participant": participant, "added_by": "architect", "added_ts": "t",
    }))
    client.hset(tokens_key, name, token)


def run(r, argv, monkeypatch, stdin=None):
    if stdin is not None:
        monkeypatch.setattr(sys, "stdin", io.StringIO(stdin))
    if isinstance(r, OfficeRedis):
        ctx = (r.r, r.pod, r.tenant, "architect")
    else:
        ctx = (r, POD, TENANT, "architect")
    with patch("modules.office.cli._context", return_value=ctx):
        office_main(argv)


def exit_code(r, argv, monkeypatch, stdin=None):
    with pytest.raises(SystemExit) as info:
        run(r, argv, monkeypatch, stdin)
    return info.value.code


# --------------------------------------------------------------------- send

def test_send_office_posts_the_contract_and_records_the_sender(office, monkeypatch, capsys, remote):
    _env(monkeypatch)
    rem = remote(reply(202, {"stream_id": STREAM_ID, "correlation_id": "c" * 32}))
    office.seed_registry({"architect": "tmux"})
    office.r.set(incarnation_key(office.pod, office.tenant, "architect"), "inc-1")
    book(office, rem.url + "/")
    run(office, ["send", "--office", "beta", "-a", "scout", "hello there"], monkeypatch)

    assert rem.requests == [{
        "path": "/agents/scout/envelopes", "auth": f"Bearer {TOKEN}",
        "body": {"text": "hello there", "as": "alpha-office"},
    }]
    assert capsys.readouterr().out == f"sent to beta/scout: 11 bytes ({STREAM_ID})\n"
    key = office.key(f"xsent.s{STREAM_ID}")
    stored = json.loads(get_str(office.r, key))
    assert {k: stored[k] for k in ("sender", "sender_incarnation", "office", "agent")} == {
        "sender": "architect", "sender_incarnation": "inc-1", "office": "beta", "agent": "scout",
    }
    assert stored["ts"]
    assert stored["correlation_id"] == "c" * 32
    ttl = office.r.ttl(key)
    assert 86_000 <= ttl <= 86_400
    # Nothing went onto the local bus (no list-typed keys anywhere in this tenant).
    list_keys = [
        k for k in office.r.scan_iter(match=f"{prefix(office.pod, office.tenant)}:*")
        if office.r.type(k) == b"list"
    ]
    assert list_keys == []


def test_send_office_without_known_incarnation_records_null(office, monkeypatch, remote):
    _env(monkeypatch)
    rem = remote(reply(202, {"stream_id": STREAM_ID, "correlation_id": "c"}))
    book(office, rem.url)
    run(office, ["send", "--office", "beta", "-a", "scout", "hi"], monkeypatch)
    stored = json.loads(get_str(office.r, office.key(f"xsent.s{STREAM_ID}")))
    assert stored["sender_incarnation"] is None
    assert stored["correlation_id"] is None


@pytest.mark.parametrize("fields", [{}], ids=["missing"])
def test_send_office_invalid_or_missing_correlation_is_not_trusted(office, monkeypatch, remote, fields):
    _env(monkeypatch)
    rem = remote(reply(202, {"stream_id": STREAM_ID, **fields}))
    office.seed_registry({"architect": "tmux"})
    book(office, rem.url)
    run(office, ["send", "--office", "beta", "-a", "scout", "hi"], monkeypatch)
    stored = json.loads(get_str(office.r, office.key(f"xsent.s{STREAM_ID}")))
    assert stored["correlation_id"] is None
    assert stored["sender"] == "architect"


@pytest.mark.parametrize("argv, fragment", [
    (["--office", "beta", "-a", "all", "x"], "invalid agent name"),
    (["--office", "beta", "-a", "api", "x"], "not an agent"),
    (["--office", "Beta!", "-a", "scout", "x"], "invalid office name"),
    (["--office", "beta", "-a", "scout", "--reply-to", STREAM_ID, "x"], "cannot be combined"),
    (["--office", "beta", "-a", "scout", "--context", "c", "x"], "cannot be combined"),
])
def test_send_office_rejects_bad_arguments_before_any_io(office, argv, fragment, monkeypatch, capsys):
    _env(monkeypatch)
    with patch("modules.office.cli.urllib.request.OpenerDirector.open") as opened:
        assert exit_code(office, ["send", *argv], monkeypatch) == 1
    assert fragment in capsys.readouterr().err
    opened.assert_not_called()


def test_send_unknown_office_and_missing_token(office, monkeypatch, capsys):
    _env(monkeypatch)
    assert exit_code(office, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch) == 1
    assert "unknown office" in capsys.readouterr().err
    office.r.hset(office.key("offices"), "beta", json.dumps({"url": "http://127.0.0.1:1", "participant": "p"}))
    assert exit_code(office, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch) == 1
    assert "no token" in capsys.readouterr().err


@pytest.mark.parametrize("code, payload", [
    (401, {"detail": "invalid token"}), (403, {"detail": "as must be alpha-office"}),
    (404, {"detail": "unknown agent"}), (422, {"detail": "bad"}),
])
def test_send_refusals_exit_1_and_never_echo_the_token(office, code, payload, monkeypatch, capsys, remote):
    _env(monkeypatch)
    payload = dict(payload, detail=payload["detail"] + f" {TOKEN}")  # a hostile/careless server
    rem = remote(reply(code, payload))
    book(office, rem.url)
    assert exit_code(office, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch) == 1
    captured = capsys.readouterr()
    assert f"HTTP {code}" in captured.err
    assert TOKEN not in captured.err + captured.out and SECRET not in captured.err + captured.out
    assert not list(office.r.scan_iter(match=office.key("xsent") + "*"))


def test_send_connection_refused_is_a_provable_failure(office, monkeypatch, capsys):
    _env(monkeypatch)
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    book(office, f"http://127.0.0.1:{port}")
    assert exit_code(office, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch) == 1
    assert "cannot reach" in capsys.readouterr().err


@pytest.mark.parametrize("handler", [
    reply(500, {"detail": "boom"}),
    reply(200, {"stream_id": STREAM_ID}),            # not 202
    reply(202, raw=b"not json"),
    reply(202, {"stream_id": "short"}),
    reply(302, {}, headers=[("Location", "http://127.0.0.1:9/elsewhere")]),
])
def test_send_unknown_outcomes_exit_3(office, handler, monkeypatch, capsys, remote):
    _env(monkeypatch)
    rem = remote(handler)
    book(office, rem.url)
    assert exit_code(office, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch) == 3
    err = capsys.readouterr().err
    assert "do not blindly retry" in err and TOKEN not in err


def test_send_timeout_is_unknown_exit_3(office, monkeypatch, capsys, remote):
    _env(monkeypatch)
    monkeypatch.setattr(office_cli, "_OFFICE_HTTP_TIMEOUT_SECONDS", 0.3)
    release = threading.Event()
    rem = remote(lambda h: release.wait(3))
    book(office, rem.url)
    try:
        assert exit_code(office, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch) == 3
    finally:
        release.set()
    assert "do not blindly retry" in capsys.readouterr().err


def test_send_never_follows_a_redirect_with_the_token(office, monkeypatch, remote):
    _env(monkeypatch)
    elsewhere = remote(reply(202, {"stream_id": STREAM_ID}))
    rem = remote(reply(307, {}, headers=[("Location", elsewhere.url + "/steal")]))
    book(office, rem.url)
    assert exit_code(office, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch) == 3
    assert elsewhere.requests == []


def test_send_accepted_but_unrecordable_warns_and_still_succeeds(office, monkeypatch, capsys, remote):
    _env(monkeypatch)
    rem = remote(reply(202, {"stream_id": STREAM_ID}))
    book(office, rem.url)

    class _FailSetProxy:
        def __init__(self, inner):
            self._inner = inner

        def set(self, *a, **k):
            raise RuntimeError("redis went away")

        def __getattr__(self, name):
            return getattr(self._inner, name)

    broken = OfficeRedis(_FailSetProxy(office.r), office.pod, office.tenant)
    run(broken, ["send", "--office", "beta", "-a", "scout", "x"], monkeypatch)
    captured = capsys.readouterr()
    assert STREAM_ID in captured.out and "cannot be routed back" in captured.err


# ------------------------------------------------------------- address book

def test_office_add_is_lead_only_and_reads_the_token_from_stdin(office, monkeypatch, capsys):
    _env(monkeypatch)
    argv = ["office-add", "beta", "https://beta.example:8080/", "--participant", "alpha-office",
            "--token-stdin", "--no-verify"]
    assert exit_code(office, argv, monkeypatch, TOKEN + "\n") == 1       # no lead at all
    assert "no lead" in capsys.readouterr().err
    office.set_lead("someone-else")
    assert exit_code(office, argv, monkeypatch, TOKEN + "\n") == 1
    assert "lead-only" in capsys.readouterr().err
    assert not office.r.hgetall(office.key("offices")) and not office.r.hgetall(office.key("offices.tokens"))

    office.set_lead("architect")
    with patch("modules.office.cli.send") as send:
        run(office, argv, monkeypatch, TOKEN + "\n")
    out = capsys.readouterr()
    assert TOKEN not in out.out + out.err
    assert json.loads(hget_str(office.r, office.key("offices"), "beta"))["url"] == "https://beta.example:8080"
    assert hget_str(office.r, office.key("offices.tokens"), "beta") == TOKEN
    # the relay participant was enrolled as an api participant
    (call,) = send.call_args_list
    assert call.kwargs["kind"] == "StartAgent" and call.kwargs["destination"] == "host"
    assert call.kwargs["payload"] == {"agent": "relay", "port_type": "api"}


def test_office_add_does_not_reenrol_an_existing_relay(office, monkeypatch):
    _env(monkeypatch)
    office.seed_registry({"relay": "api"})
    office.set_lead("architect")
    with patch("modules.office.cli.send") as send:
        run(office, ["office-add", "beta", "https://b.example", "--participant", "p", "--token-stdin",
                     "--no-verify"], monkeypatch, TOKEN)
    send.assert_not_called()


def test_office_add_refuses_a_non_api_relay_before_writing(office, monkeypatch, capsys):
    _env(monkeypatch)
    office.seed_registry({"relay": "tmux"})
    office.set_lead("architect")
    assert exit_code(office, ["office-add", "beta", "https://b.example", "--participant", "p",
                              "--token-stdin"], monkeypatch, TOKEN) == 1
    assert not office.r.hgetall(office.key("offices")) and not office.r.hgetall(office.key("offices.tokens"))


def test_office_add_has_no_token_argument(office, monkeypatch, capsys):
    _env(monkeypatch)
    office.set_lead("architect")
    assert exit_code(office, ["office-add", "beta", "https://b.example", "--participant", "p",
                              "--token", TOKEN], monkeypatch) == 2
    assert exit_code(office, ["office-add", "beta", "https://b.example", "--participant", "p"],
                     monkeypatch) == 2          # --token-stdin is mandatory
    assert TOKEN not in capsys.readouterr().out


@pytest.mark.parametrize("url, stdin, fragment", [
    ("ftp://b.example", TOKEN, "http(s)"),
    ("https://u:pw@b.example", TOKEN, "credentials"),
    ("https://b.example/?x=1", TOKEN, "credentials"),
    ("http://b.example:8080", TOKEN, "plaintext"),
    ("https://b.example", "not-a-token", "cooperation token"),
])
def test_office_add_validation(office, url, stdin, fragment, monkeypatch, capsys):
    _env(monkeypatch)
    monkeypatch.delenv("H_MESH_ALLOW_PLAINTEXT", raising=False)
    office.set_lead("architect")
    assert exit_code(office, ["office-add", "beta", url, "--participant", "p", "--token-stdin"],
                     monkeypatch, stdin) == 1
    err = capsys.readouterr().err
    assert fragment in err and TOKEN not in err
    assert not office.r.hgetall(office.key("offices"))


def test_office_add_plaintext_needs_explicit_opt_in_and_warns(office, monkeypatch, capsys):
    _env(monkeypatch)
    monkeypatch.delenv("H_MESH_ALLOW_PLAINTEXT", raising=False)
    office.seed_registry({"relay": "api"})
    office.set_lead("architect")
    run(office, ["office-add", "beta", "http://10.0.0.5:8080", "--participant", "p", "--token-stdin",
                 "--allow-plaintext", "--no-verify"], monkeypatch, TOKEN)
    assert "plaintext" in capsys.readouterr().err
    run(office, ["office-add", "loop", "http://127.0.0.1:8080", "--participant", "p", "--token-stdin",
                 "--no-verify"], monkeypatch, TOKEN)                       # loopback needs no opt-in


def test_offices_lists_everyone_and_never_prints_a_token(office, monkeypatch, capsys):
    _env(monkeypatch, agent="not-the-lead")
    book(office, "https://beta.example")
    office.r.hset(office.key("offices"), "broken", "{not json")
    run(office, ["offices"], monkeypatch)
    out = capsys.readouterr()
    assert "beta\thttps://beta.example\tas alpha-office" in out.out
    assert "broken\t(unreadable entry)" in out.out
    assert TOKEN not in out.out + out.err and SECRET not in out.out + out.err
    assert "coop." not in out.out + out.err


def test_offices_empty(office, monkeypatch, capsys):
    _env(monkeypatch)
    run(office, ["offices"], monkeypatch)
    assert capsys.readouterr().out == "no offices configured\n"


def test_office_rm_is_lead_only_and_removes_record_and_token(office, monkeypatch, capsys):
    _env(monkeypatch)
    book(office, "https://beta.example")
    assert exit_code(office, ["office-rm", "beta"], monkeypatch) == 1       # no lead
    office.set_lead("other")
    assert exit_code(office, ["office-rm", "beta"], monkeypatch) == 1
    assert office.r.hexists(office.key("offices"), "beta")
    office.set_lead("architect")
    run(office, ["office-rm", "beta"], monkeypatch)
    assert not office.r.hexists(office.key("offices"), "beta")
    assert not office.r.hexists(office.key("offices.tokens"), "beta")
    assert exit_code(office, ["office-rm", "beta"], monkeypatch) == 1       # already gone


# ---------------------------------------------------------- cooperation grants (real lib.coop_tokens)

def test_coop_grant_enrols_then_mints_and_prints_the_token_once(office, monkeypatch, capsys):
    _env(monkeypatch)
    office.set_lead("architect")
    with patch("modules.office.cli.send") as send:
        run(office, ["coop-grant", "alpha-office"], monkeypatch)
    assert send.call_args.kwargs["payload"] == {"agent": "alpha-office", "port_type": "api"}
    assert send.call_args.kwargs["kind"] == "StartAgent"
    out = capsys.readouterr()
    lines = dict(line.split(": ", 1) for line in out.out.splitlines() if ": " in line)
    token_id = lines["token-id"]
    token = lines["token"]
    assert token.startswith(f"coop.{token_id}.")
    assert token not in out.err
    assert coop_tokens.verify(office.r, office.pod, office.tenant, token) == {
        "token_id": token_id, "participant": "alpha-office", "kinds": ["Message"],
    }
    raw_stored = hget_str(office.r, coop_tokens.coop_tokens_key(office.pod, office.tenant), token_id)
    assert token not in raw_stored and token.rsplit(".", 1)[1] not in raw_stored


@pytest.mark.parametrize("name", ["api", "host", "all", "Bad Name"])
def test_coop_grant_rejects_reserved_participants(office, name, monkeypatch, capsys):
    _env(monkeypatch)
    office.set_lead("architect")
    assert exit_code(office, ["coop-grant", name], monkeypatch) == 1
    assert coop_tokens.list_tokens(office.r, office.pod, office.tenant) == []


def test_coop_grant_refuses_non_lead_and_existing_non_api_agent(office, monkeypatch, capsys):
    _env(monkeypatch)
    office.seed_registry({"scout": "tmux"})
    assert exit_code(office, ["coop-grant", "alpha-office"], monkeypatch) == 1
    office.set_lead("architect")
    assert exit_code(office, ["coop-grant", "scout"], monkeypatch) == 1
    assert coop_tokens.list_tokens(office.r, office.pod, office.tenant) == []


def test_coop_grant_without_the_module_fails_cleanly(office, monkeypatch, capsys):
    _env(monkeypatch)
    monkeypatch.setitem(sys.modules, "lib.coop_tokens", None)    # forces ImportError
    office.set_lead("architect")
    assert exit_code(office, ["coop-grant", "alpha-office"], monkeypatch) == 1
    assert "not available" in capsys.readouterr().err


def test_coop_revoke_is_lead_only_and_takes_the_id_not_the_token(office, monkeypatch, capsys):
    _env(monkeypatch)
    token_id, token = coop_tokens.grant(office.r, office.pod, office.tenant, "alpha-office")
    secret = token.rsplit(".", 1)[1]
    assert exit_code(office, ["coop-revoke", token_id], monkeypatch) == 1
    assert coop_tokens.verify(office.r, office.pod, office.tenant, token) is not None
    office.set_lead("architect")
    assert exit_code(office, ["coop-revoke", token], monkeypatch) == 1      # a full token is refused
    err = capsys.readouterr().err
    assert token not in err and secret not in err                           # ...and never echoed
    assert coop_tokens.verify(office.r, office.pod, office.tenant, token) is not None
    run(office, ["coop-revoke", token_id], monkeypatch)
    assert coop_tokens.verify(office.r, office.pod, office.tenant, token) is None
    assert coop_tokens.diagnose(office.r, office.pod, office.tenant, token) == "revoked"


def test_coops_lists_only_whitelisted_fields(office, monkeypatch, capsys):
    _env(monkeypatch, agent="not-the-lead")
    token_id, token = coop_tokens.grant(office.r, office.pod, office.tenant, "alpha-office")
    key = coop_tokens.coop_tokens_key(office.pod, office.tenant)
    record = json.loads(hget_str(office.r, key, token_id))
    digest = record["sha256"]
    record["secret"] = SECRET  # extra unexpected field on disk must never be printed
    office.r.hset(key, token_id, json.dumps(record))

    run(office, ["coops"], monkeypatch)
    out = capsys.readouterr().out
    assert out == f"{token_id}\talpha-office\tMessage\tactive\t{record['created_ts']}\n"
    assert digest not in out and SECRET not in out and token not in out


# ------------------------------------------- inter-office participant marker

def test_office_add_marks_the_relay_whether_or_not_it_is_already_enrolled(monkeypatch):
    _env(monkeypatch)
    for registry in ({}, {"relay": "api"}):
        with isolated_office_redis(tenant_prefix="relay-mark", registry=registry, lead="architect") as office:
            with patch("modules.office.cli.send"):
                run(office, ["office-add", "beta", "https://b.example", "--participant", "p",
                             "--token-stdin", "--no-verify"], monkeypatch, TOKEN)
            assert hgetall_str(office.r, office.key("interoffice-participants")) == {"relay": "relay"}


def test_coop_grant_marks_the_participant_as_inter_office(office, monkeypatch):
    _env(monkeypatch)
    office.set_lead("architect")
    with patch("modules.office.cli.send"):
        run(office, ["coop-grant", "alpha-office"], monkeypatch)
    assert hgetall_str(office.r, office.key("interoffice-participants")) == {"alpha-office": "coop"}


def test_a_refused_coop_grant_marks_nobody(office, monkeypatch):
    _env(monkeypatch)
    office.seed_registry({"scout": "tmux"})
    office.set_lead("architect")
    assert exit_code(office, ["coop-grant", "scout"], monkeypatch) == 1
    assert exit_code(office, ["coop-grant", "api"], monkeypatch) == 1
    assert not office.r.hgetall(office.key("interoffice-participants"))
