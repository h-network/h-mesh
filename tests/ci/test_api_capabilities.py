"""GET /capabilities and the capability fields on GET /agents agent_details[]."""
import copy
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import redis as redis_module

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import prefix
from lib.coop_tokens import grant
from modules.api import capabilities
from modules.api import server as server_module
from modules.api.server import ApiSettings, create_app
from test_api import FakeRedis, request

POD, TENANT, TOKEN = "test", "office", "secret"
PROVIDER_URL = "http://10.9.8.7:8000"
PROVIDER_TOKEN = "provider-token-value"

# What the stubbed host directory listing answers; real directories are exercised separately below.
HOST_ACCOUNTS = {
    "claude": ["default", "work"], "codex": ["default"], "grok": ["default", "alt"], "agy": ["default"],
}


def host_accounts():
    return patch.object(server_module, "list_cli_accounts", side_effect=lambda cli: list(HOST_ACCOUNTS[cli]))


OPERATOR_OFFICE_GRANTS = [
    "overview", "agents_read", "agents_admin", "providers", "board_read", "board_write",
    "documents", "usage", "alerts", "messages_feed", "events_stream", "deliveries", "broadcast",
    "offices", "coops", "terminal_watch", "memory", "agents_switch_port", "clusters",
]
OPERATOR_TARGET_GRANTS = {
    "headless": ["submit", "cancel", "contexts", "attachments"],
    "openshell": ["submit", "cancel", "contexts", "attachments"],
    "tmux": ["submit", "attachments", "activity_stream", "terminal_watch"],
}
OPERATOR_LIMITS = {
    "prompt_bytes": 1048576,
    "envelope_bytes": 1048576,
    "attachment_bytes": 10485760,
    "document_bytes": 10485760,
    "history_turns": {"default": 10, "max": 10},
    "history_age_seconds": {"default": 86400, "max": 86400},
    "history_budget_bytes": None,
}


def stream_path(path_id, granularity, *, resume):
    return {
        "path_id": path_id,
        "supports_streaming": True,
        "text_granularity": granularity,
        "supports_activity": True,
        "supports_cancel": True,
        "supports_reattach": False,
        "supports_feed_resume": resume,
        "status_lookup": "delivery",
    }


def headless_capabilities(granularity, model, accounts=()):
    return {
        "paths": [stream_path("ag_ui", granularity, resume=False), stream_path("envelope", granularity, resume=True)],
        "selected_path": "ag_ui",
        "supports_history": True,
        "supports_named_sessions": False,
        "supports_new_session": True,
        "supports_attachments": True,
        "supports_attachment_context": False,
        "tuning": {
            "model": (
                {"mode": "fixed", "fixed": model, "choices": []} if model
                else {"mode": "none", "fixed": None, "choices": []}
            ),
            "efforts": [],
            "accounts": list(accounts),
            "profile_fixed": True,
            "profiles": [],
        },
    }


def tmux_capabilities(accounts=()):
    return {**TMUX_CAPABILITIES, "tuning": {**TMUX_CAPABILITIES["tuning"], "accounts": list(accounts)}}


TMUX_CAPABILITIES = {
    "paths": [{
        "path_id": "envelope",
        "supports_streaming": False,
        "text_granularity": "none",
        "supports_activity": True,
        "supports_cancel": False,
        "supports_reattach": False,
        "supports_feed_resume": True,
        "status_lookup": "delivery",
    }],
    "selected_path": "envelope",
    "supports_history": False,
    "supports_named_sessions": False,
    "supports_new_session": False,
    "supports_attachments": True,
    "supports_attachment_context": False,
    "tuning": {
        "model": {"mode": "none", "fixed": None, "choices": []},
        "efforts": [],
        "accounts": [],
        "profile_fixed": True,
        "profiles": [],
    },
}


class CapabilitiesRouteTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.app = create_app(
            settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=self.redis,
            memory_socket="/nonexistent/memory.sock",  # no indexer: `memory.available` is false, whatever this host runs
        )
        self.token_id, self.coop = grant(self.redis, POD, TENANT, "coop-a")
        self.redis.registry["coop-a"] = "api"
        self.listing = host_accounts()
        self.listed = self.listing.start()
        self.addCleanup(self.listing.stop)

    def get(self, token):
        return request(self.app, "GET", "/capabilities", token=token)

    def test_operator_gets_the_full_contract(self):
        status, body = self.get(TOKEN)
        self.assertEqual(status, 200)
        self.assertEqual(body, {
            "backend": "mesh",
            "api_version": "2.0",
            "office": "test/office",
            "instance_id": "test/office",
            "session_scope": "target",
            "caller": {"role": "operator", "participant": None, "kinds": ["*"]},
            "grants": {
                "office_grants": OPERATOR_OFFICE_GRANTS,
                "target_grants_by_port_type": OPERATOR_TARGET_GRANTS,
            },
            "limits": OPERATOR_LIMITS,
            "accounts": HOST_ACCOUNTS,
            "memory": {"available": False},
        })

    def test_cooperation_token_gets_a_narrowed_view(self):
        status, body = self.get(self.coop)
        self.listed.assert_not_called()  # the host is not even listed for it
        self.assertEqual(status, 200)
        self.assertEqual(body["caller"], {"role": "coop", "participant": "coop-a", "kinds": ["Message"]})
        self.assertEqual(body["grants"], {
            "office_grants": [],
            "target_grants_by_port_type": {"headless": ["submit"], "openshell": ["submit"], "tmux": ["submit"]},
        })
        self.assertEqual(body["limits"], {
            "prompt_bytes": None,
            "envelope_bytes": 1048576,
            "attachment_bytes": None,
            "document_bytes": None,
            "history_turns": None,
            "history_age_seconds": None,
            "history_budget_bytes": None,
        })
        for key in ("backend", "api_version", "office", "instance_id", "session_scope"):
            self.assertEqual(body[key], self.get(TOKEN)[1][key])
        self.assertNotIn(self.coop.rsplit(".", 1)[1], json.dumps(body))
        self.assertNotIn("accounts", body)  # the host's account inventory is the operator's alone
        self.assertNotIn("memory", body)  # as is the memory indexer's state, and no `memory` grant either
        self.assertNotIn("memory", body["grants"]["office_grants"])
        self.assertNotIn("work", json.dumps(body))
        # GET-only: other methods never reach a handler (the router answers 405 before any auth)
        for token in (self.coop, TOKEN):
            self.assertEqual(request(self.app, "POST", "/capabilities", token=token, body={})[0], 405)

    def test_it_has_no_side_effects(self):
        before = copy.deepcopy((self.redis.hashes, self.redis.lists, self.redis.streams, self.redis.kv, self.redis.registry))

        def refuse(*_args, **_kwargs):
            raise AssertionError("GET /capabilities must not do this")

        with patch("subprocess.Popen", side_effect=refuse), \
                patch.object(server_module.provider_config, "list_providers", side_effect=refuse), \
                patch.object(server_module.provider_config, "resolve_provider", side_effect=refuse):
            self.assertEqual(self.get(TOKEN)[0], 200)
            self.assertEqual(self.get(self.coop)[0], 200)
        after = (self.redis.hashes, self.redis.lists, self.redis.streams, self.redis.kv, self.redis.registry)
        self.assertEqual(before, copy.deepcopy(after))


class GrantsTests(unittest.TestCase):
    def test_operator_grants_are_the_frozen_vocabulary(self):
        self.assertEqual(capabilities.grants(None), {
            "office_grants": OPERATOR_OFFICE_GRANTS,
            "target_grants_by_port_type": OPERATOR_TARGET_GRANTS,
        })

    def test_operator_grants_are_a_fresh_copy(self):
        capabilities.grants(None)["office_grants"].append("x")
        capabilities.grants(None)["target_grants_by_port_type"]["tmux"].append("x")
        self.assertEqual(capabilities.grants(None)["office_grants"], OPERATOR_OFFICE_GRANTS)
        self.assertEqual(capabilities.grants(None)["target_grants_by_port_type"], OPERATOR_TARGET_GRANTS)

    def test_a_cooperation_token_may_only_submit_and_only_with_message(self):
        submit = {"office_grants": [], "target_grants_by_port_type": {p: ["submit"] for p in ("headless", "openshell", "tmux")}}
        none = {"office_grants": [], "target_grants_by_port_type": {p: [] for p in ("headless", "openshell", "tmux")}}
        self.assertEqual(capabilities.grants({"participant": "p", "kinds": ["Message"]}), submit)
        self.assertEqual(capabilities.grants({"participant": "p", "kinds": ("Message",)}), submit)
        for kinds in ([], ["Command"], ["Attachment"], None, "Message-ish", 3):
            self.assertEqual(capabilities.grants({"participant": "p", "kinds": kinds}), none, kinds)

    def test_text_granularity_comes_from_the_cli(self):
        for cli, expected in (("codex", "message"), ("agy", "delta"), ("claude", "both"), ("grok", "both"),
                              (None, "both"), ("something-new", "both"), ("", "both")):
            self.assertEqual(capabilities.text_granularity(cli), expected, cli)

    def test_target_capabilities_never_pairs_fixed_mode_with_a_null_model(self):
        for port in ("headless", "openshell"):
            for model in (None, "", "   ", 5):
                tuning = capabilities.target_capabilities(port, "claude", model)["tuning"]["model"]
                self.assertEqual(tuning, {"mode": "none", "fixed": None, "choices": []}, (port, model))
            fixed = capabilities.target_capabilities(port, "claude", "m-1")["tuning"]["model"]
            self.assertEqual(fixed, {"mode": "fixed", "fixed": "m-1", "choices": []})

    def test_unknown_port_types_have_no_capabilities(self):
        for port in (None, "", "api", "host", "relay", "office", "mystery"):
            self.assertIsNone(capabilities.target_capabilities(port, "claude", "m"), port)


class AgentDetailTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.redis.registry.update({
            "host": "host", "relay": "relay", "office": "office", "ghost": "mystery", "nulltype": None,
            "bob": "headless", "cody": "headless", "agent-agy": "headless", "grokker": "headless",
            "shell": "openshell", "bare": "headless",
        })
        self.app = create_app(
            settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=self.redis
        )
        for agent, cli in (("bob", "claude"), ("cody", "codex"), ("agent-agy", "agy"), ("grokker", "grok"),
                           ("shell", "claude"), ("alice", "claude")):
            self.setting(agent, "launch", cli)
        self.listing = host_accounts()
        self.listed = self.listing.start()
        self.addCleanup(self.listing.stop)

    def setting(self, agent, resource, value):
        self.redis.kv[prefix(POD, TENANT, agent, resource)] = value.encode()

    def providers(self, items=None, error=None):
        listed = items if items is not None else []
        kwargs = {"side_effect": error} if error else {"return_value": listed}
        return patch.object(server_module.provider_config, "list_providers", **kwargs)

    def details(self, **kwargs):
        with self.providers(**kwargs):
            status, body = request(self.app, "GET", "/agents", token=TOKEN)
        self.assertEqual(status, 200)
        return {item["agent"]: item for item in body["agent_details"]}

    def test_the_original_four_fields_are_unchanged(self):
        self.setting("bob", "provider", "local")
        details = self.details()
        bob = details["bob"]
        self.assertEqual((bob["agent"], bob["port_type"], bob["cli"], bob["provider"]), ("bob", "headless", "claude", "local"))
        self.assertEqual(sorted(bob), sorted([
            "agent", "port_type", "lead", "cli", "provider", "presence", "paused", "delivery_unverified", "model", "effort", "capabilities", "context",
            "switching", "cluster",
        ]))
        self.assertEqual(details["api"]["cli"], None)
        self.assertEqual(details["api"]["provider"], None)

    def test_capabilities_per_port_type_and_cli(self):
        details = self.details()
        for agent, granularity, accounts in (
            ("bob", "both", HOST_ACCOUNTS["claude"]), ("cody", "message", HOST_ACCOUNTS["codex"]),
            ("agent-agy", "delta", HOST_ACCOUNTS["agy"]), ("grokker", "both", HOST_ACCOUNTS["grok"]),
            ("shell", "both", HOST_ACCOUNTS["claude"]), ("bare", "both", ()),  # no launch CLI: nothing to list
        ):
            self.assertEqual(details[agent]["capabilities"], headless_capabilities(granularity, None, accounts), agent)
        self.assertEqual(details["alice"]["capabilities"], tmux_capabilities(HOST_ACCOUNTS["claude"]))
        self.assertEqual(details["shell"]["port_type"], "openshell")

    def test_infrastructure_and_unknown_participants_have_no_capabilities(self):
        details = self.details()
        for agent in ("api", "telegram", "host", "relay", "office", "ghost", "nulltype"):
            self.assertIsNone(details[agent]["capabilities"], agent)
            self.assertIsNone(details[agent]["model"], agent)
            self.assertIsNone(details[agent]["effort"], agent)
            self.assertIsNone(details[agent]["cli"], agent)

    def test_model_resolution_explicit_then_provider_then_none(self):
        self.setting("bob", "model", "explicit-model")
        self.setting("bob", "provider", "local")
        self.setting("cody", "provider", "local")
        self.setting("shell", "provider", "no-model")
        self.setting("agent-agy", "provider", "gone")
        listed = [
            {"name": "local", "url": PROVIDER_URL, "model": "provider-model", "small_model": None, "has_token": True},
            {"name": "no-model", "url": PROVIDER_URL, "model": None, "small_model": None, "has_token": False},
        ]
        details = self.details(items=listed)
        self.assertEqual(details["bob"]["model"], "explicit-model")
        self.assertEqual(details["cody"]["model"], "provider-model")
        self.assertEqual(details["bob"]["capabilities"]["tuning"]["model"],
                         {"mode": "fixed", "fixed": "explicit-model", "choices": []})
        self.assertEqual(details["cody"]["capabilities"]["tuning"]["model"],
                         {"mode": "fixed", "fixed": "provider-model", "choices": []})
        for agent in ("shell", "agent-agy", "grokker", "alice"):
            self.assertIsNone(details[agent]["model"], agent)
            self.assertEqual(details[agent]["capabilities"]["tuning"]["model"],
                             {"mode": "none", "fixed": None, "choices": []}, agent)

    def test_a_tmux_agent_reports_its_model_but_never_offers_model_tuning(self):
        self.setting("alice", "model", "m-tmux")
        alice = self.details()["alice"]
        self.assertEqual(alice["model"], "m-tmux")
        self.assertEqual(alice["capabilities"]["tuning"]["model"], {"mode": "none", "fixed": None, "choices": []})

    def test_fixed_mode_always_has_a_model_name(self):
        self.setting("bob", "model", "  ")
        self.setting("cody", "provider", "local")
        listed = [{"name": "local", "url": PROVIDER_URL, "model": "", "small_model": None, "has_token": False}]
        for item in self.details(items=listed).values():
            caps = item["capabilities"]
            if caps is None:
                continue
            model = caps["tuning"]["model"]
            if model["mode"] == "fixed":
                self.assertTrue(isinstance(model["fixed"], str) and model["fixed"].strip())
            else:
                self.assertEqual((model["mode"], model["fixed"]), ("none", None))

    def test_an_unreadable_provider_store_does_not_fail_the_roster(self):
        self.setting("cody", "provider", "local")
        details = self.details(error=server_module.provider_config.ProviderConfigError("broken"))
        self.assertIsNone(details["cody"]["model"])
        self.assertEqual(details["cody"]["capabilities"]["tuning"]["model"]["mode"], "none")
        self.assertEqual(details["bob"]["cli"], "claude")

    def test_effort_is_the_agents_own_setting(self):
        self.setting("bob", "effort", "high")
        details = self.details()
        self.assertEqual(details["bob"]["effort"], "high")
        self.assertIsNone(details["cody"]["effort"])
        self.assertEqual(details["bob"]["capabilities"]["tuning"]["efforts"], [])

    def test_provider_address_and_token_never_leave(self):
        self.setting("bob", "provider", "local")
        listed = [{"name": "local", "url": PROVIDER_URL, "model": "m", "small_model": None, "has_token": True}]
        with self.providers(items=listed):
            status, body = request(self.app, "GET", "/agents", token=TOKEN)
        self.assertEqual(status, 200)
        text = json.dumps(body)
        self.assertNotIn(PROVIDER_URL, text)
        self.assertNotIn("10.9.8.7", text)
        self.assertNotIn(PROVIDER_TOKEN, text)
        self.assertNotIn("has_token", text)

    def test_presence_is_exactly_working_idle_or_unknown(self):
        cases = {"bob": "working", "cody": "idle", "agent-agy": "unknown", "grokker": "offline", "shell": "blocked"}
        for agent, state in cases.items():
            self.redis.hashes[prefix(POD, TENANT, agent, "presence")] = {
                "state": state, "since": "2026-09-02T10:00:00Z", "last_activity": "2026-09-02T10:00:08Z",
            }
        # bytes fields, as a real Redis client returns them
        self.redis.hashes[prefix(POD, TENANT, "bare", "presence")] = {
            b"state": b"idle", b"since": b"s", b"last_activity": b"l",
        }
        self.redis.hashes[prefix(POD, TENANT, "alice", "presence")] = {"since": "only-since"}
        details = self.details()
        states = {agent: details[agent]["presence"]["state"] for agent in details}
        self.assertEqual(states["bob"], "working")
        self.assertEqual(states["cody"], "idle")
        self.assertEqual(states["agent-agy"], "unknown")
        self.assertEqual(states["grokker"], "unknown")   # never "offline"
        self.assertEqual(states["shell"], "unknown")     # unexpected value
        self.assertEqual(states["bare"], "idle")
        self.assertEqual(states["alice"], "unknown")     # state missing
        self.assertEqual(states["host"], "unknown")      # no presence at all
        self.assertNotIn("offline", set(states.values()))
        self.assertEqual(details["bob"]["presence"], {
            "state": "working", "since": "2026-09-02T10:00:00Z", "last_activity": "2026-09-02T10:00:08Z",
        })
        self.assertEqual(details["bare"]["presence"], {"state": "idle", "since": "s", "last_activity": "l"})
        self.assertEqual(details["alice"]["presence"], {"state": "unknown", "since": "only-since", "last_activity": ""})
        self.assertEqual(details["host"]["presence"], {"state": "unknown", "since": "", "last_activity": ""})

    def test_presence_matches_the_per_agent_status_route(self):
        self.redis.hashes[prefix(POD, TENANT, "bob", "presence")] = {
            "state": "working", "since": "2026-09-02T10:00:00Z", "last_activity": "2026-09-02T10:00:08Z",
        }
        status, single = request(self.app, "GET", "/agents/bob", token=TOKEN)
        self.assertEqual(status, 200)
        self.assertEqual(self.details()["bob"]["presence"], single["presence"])

    def test_delivery_unverified_is_a_boolean(self):
        self.redis.hashes[prefix(POD, TENANT, "bob", "blocked")] = {"since": "2026-09-02T06:00:00Z", "stream_id": "a" * 32}
        details = self.details()
        self.assertIs(details["bob"]["delivery_unverified"], True)
        for agent in ("cody", "alice", "api", "host"):
            self.assertIs(details[agent]["delivery_unverified"], False, agent)

    def test_unreadable_agent_state_degrades_to_defaults(self):
        class Flaky(FakeRedis):
            def hgetall(self, key):
                if key.endswith(":presence") or key.endswith(":blocked"):
                    raise ConnectionError("down")
                return super().hgetall(key)

        flaky = Flaky()
        flaky.registry.update(self.redis.registry)
        flaky.kv.update(self.redis.kv)
        app = create_app(settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=flaky)
        with self.providers():
            status, body = request(app, "GET", "/agents", token=TOKEN)
        self.assertEqual(status, 200)
        for item in body["agent_details"]:
            self.assertEqual(item["presence"], {"state": "unknown", "since": "", "last_activity": ""})
            self.assertIs(item["delivery_unverified"], False)

    def test_unreadable_stored_values_cost_only_their_own_field(self):
        """Non-UTF-8 bytes and lone surrogates in Redis must never turn the roster into a 500."""
        class BadRegistry(FakeRedis):
            def hkeys(self, key):
                keys = super().hkeys(key)
                return keys + [b"\xffbad-agent"] if key.endswith(":registry") else keys

            def hget(self, key, field):
                if key.endswith(":registry") and field == "bad-type":
                    return b"\xff"
                return super().hget(key, field)

        bad = BadRegistry()
        bad.registry.update(self.redis.registry)
        bad.registry["bad-type"] = "headless"      # replaced by b"\xff" in hget
        self.redis = bad
        self.app = create_app(settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=bad)
        for agent, cli in (("bob", "claude"), ("cody", "codex"), ("alice", "claude")):
            self.setting(agent, "launch", cli)
        # one healthy sibling with real values
        self.setting("cody", "model", "cody-model")
        self.setting("cody", "effort", "low")
        self.redis.hashes[prefix(POD, TENANT, "cody", "presence")] = {"state": "idle", "since": "s", "last_activity": "l"}
        # bob: every optional value is garbage
        bad.kv[prefix(POD, TENANT, "bob", "launch")] = b"\xff"
        bad.kv[prefix(POD, TENANT, "bob", "provider")] = b"\xfe"
        bad.kv[prefix(POD, TENANT, "bob", "model")] = b"\xff\xfe"
        bad.kv[prefix(POD, TENANT, "bob", "effort")] = b"\xc3\x28"
        bad.hashes[prefix(POD, TENANT, "bob", "presence")] = {b"state": b"\xff", b"since": b"\xff", b"last_activity": "\ud800"}
        # shell: a provider whose stored model has a lone surrogate
        self.setting("shell", "provider", "surrogate")
        bad.kv[prefix(POD, TENANT, "alice", "model")] = "lone\ud800".encode("utf-8", "surrogatepass")
        listed = [{"name": "surrogate", "url": PROVIDER_URL, "model": "m\ud800", "small_model": None, "has_token": False},
                  {"name": "good", "url": PROVIDER_URL, "model": "good-model", "small_model": None, "has_token": False}]
        self.setting("grokker", "provider", "good")
        details = self.details(items=listed)

        bob = details["bob"]
        self.assertEqual((bob["cli"], bob["provider"], bob["model"], bob["effort"]), (None, None, None, None))
        self.assertEqual(bob["presence"], {"state": "unknown", "since": "", "last_activity": ""})
        self.assertEqual(bob["capabilities"]["tuning"]["model"], {"mode": "none", "fixed": None, "choices": []})
        self.assertEqual(bob["capabilities"]["paths"][0]["text_granularity"], "both")
        self.assertIsNone(details["shell"]["model"])
        self.assertEqual(details["shell"]["capabilities"]["tuning"]["model"]["mode"], "none")
        self.assertIsNone(details["alice"]["model"])
        self.assertIsNone(details["bad-type"]["port_type"])
        self.assertIsNone(details["bad-type"]["capabilities"])
        self.assertNotIn("\xffbad-agent", details)
        self.assertEqual(sorted(k for k in details if "bad-agent" in k), [])
        # healthy siblings are intact
        cody = details["cody"]
        self.assertEqual((cody["cli"], cody["model"], cody["effort"]), ("codex", "cody-model", "low"))
        self.assertEqual(cody["presence"], {"state": "idle", "since": "s", "last_activity": "l"})
        self.assertEqual(cody["capabilities"], headless_capabilities("message", "cody-model", HOST_ACCOUNTS["codex"]))
        self.assertEqual(details["grokker"]["model"], "good-model")
        self.assertEqual(details["api"]["port_type"], "api")


class PausedFlagTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.redis.registry.update({"bob": "headless", "shell": "openshell", "cody": "headless"})
        self.app = create_app(
            settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=self.redis
        )

    def paused_key(self, agent):
        return prefix(POD, TENANT, agent=agent, resource="paused")

    def roster(self):
        with patch.object(server_module.provider_config, "list_providers", return_value=[]):
            status, body = request(self.app, "GET", "/agents", token=TOKEN)
        self.assertEqual(status, 200)
        return {item["agent"]: item for item in body["agent_details"]}

    def status(self, agent):
        status, body = request(self.app, "GET", f"/agents/{agent}", token=TOKEN)
        self.assertEqual(status, 200)
        return body

    def test_paused_is_false_by_default_on_both_routes(self):
        roster = self.roster()
        for agent, item in roster.items():
            self.assertIs(item["paused"], False, agent)
        for agent in ("bob", "alice", "shell", "api"):
            self.assertIs(self.status(agent)["paused"], False, agent)

    def test_the_marker_sets_paused_for_headless_and_tmux_and_clearing_resets_it(self):
        for agent in ("bob", "alice"):          # headless and tmux
            self.redis.kv[self.paused_key(agent)] = b"1"
        roster = self.roster()
        self.assertIs(roster["bob"]["paused"], True)
        self.assertIs(roster["alice"]["paused"], True)
        self.assertIs(roster["cody"]["paused"], False)
        self.assertIs(self.status("bob")["paused"], True)
        self.assertIs(self.status("alice")["paused"], True)
        self.assertIs(self.status("cody")["paused"], False)
        del self.redis.kv[self.paused_key("bob")]
        self.assertIs(self.roster()["bob"]["paused"], False)
        self.assertIs(self.status("bob")["paused"], False)
        self.assertIs(self.status("alice")["paused"], True)

    def test_round_trip_with_the_lifecycle_pause_and_resume(self):
        from lib.agentlifecycle.lifecycle import pause_agent, resume_agent

        class Store(FakeRedis):
            def delete(self, *keys):
                return sum(1 for key in keys if self.kv.pop(key, None) is not None)

        self.redis = Store()
        self.redis.registry.update({"bob": "headless", "alice": "tmux"})
        self.app = create_app(settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=self.redis)
        envelope = lambda agent: {"payload": {"agent": agent}, "correlation_id": "c" * 32}  # noqa: E731
        windows = []
        for agent in ("bob", "alice"):
            pause_agent(self.redis, pod=POD, tenant=TENANT, envelope=envelope(agent),
                        interrupt_window=windows.append)
            self.assertIs(self.status(agent)["paused"], True, agent)
            self.assertIs(self.roster()[agent]["paused"], True, agent)
        self.assertEqual(windows, ["alice"])    # only the terminal agent has a window
        for agent in ("bob", "alice"):
            resume_agent(self.redis, pod=POD, tenant=TENANT, envelope=envelope(agent),
                         resume_window=windows.append, kick_agent=windows.append)
            self.assertIs(self.status(agent)["paused"], False, agent)
            self.assertIs(self.roster()[agent]["paused"], False, agent)

    def test_a_bad_paused_key_only_affects_that_agent(self):
        class Flaky(FakeRedis):
            def get(self, key):
                if key.endswith("shell:paused") or ":shell:paused" in key:
                    raise redis_module.exceptions.ResponseError(
                        "WRONGTYPE Operation against a key holding the wrong kind of value")
                return super().get(key)

        flaky = Flaky()
        flaky.registry.update(self.redis.registry)
        flaky.kv[self.paused_key("bob")] = b"1"
        self.redis, self.app = flaky, create_app(
            settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=flaky)
        roster = self.roster()
        self.assertIs(roster["shell"]["paused"], False)
        self.assertIs(roster["bob"]["paused"], True)
        self.assertIs(roster["cody"]["paused"], False)
        self.assertIs(self.status("shell")["paused"], False)
        self.assertIs(self.status("bob")["paused"], True)

    def test_a_non_utf8_value_is_paused_not_a_500(self):
        self.redis.kv[self.paused_key("bob")] = b"\xff"
        self.redis.kv[self.paused_key("cody")] = "lone\ud800"
        self.assertIs(self.roster()["bob"]["paused"], True)
        self.assertIs(self.roster()["cody"]["paused"], True)
        self.assertIs(self.status("bob")["paused"], True)
        self.assertIs(self.status("cody")["paused"], True)
        self.assertIs(self.roster()["shell"]["paused"], False)

    def test_the_flag_has_no_side_effects(self):
        before = copy.deepcopy((self.redis.hashes, self.redis.lists, self.redis.streams, self.redis.kv))
        self.roster()
        self.status("bob")
        self.assertEqual(before, copy.deepcopy((self.redis.hashes, self.redis.lists, self.redis.streams, self.redis.kv)))


if __name__ == "__main__":
    unittest.main()


class AccountDiscoveryTests(unittest.TestCase):
    """GET /capabilities and GET /agents list h-agent account NAMES found on the host, for the operator."""

    def setUp(self):
        self.redis = FakeRedis()
        self.redis.registry.update({"bob": "headless", "cody": "headless", "dev": "headless", "tm": "tmux"})
        self.app = create_app(
            settings=ApiSettings(pod=POD, tenant=TENANT, api_token=TOKEN), redis_client=self.redis
        )
        self.token_id, self.coop = grant(self.redis, POD, TENANT, "coop-a")
        self.redis.registry["coop-a"] = "api"
        for agent, cli in (("bob", "claude"), ("cody", "codex"), ("dev", "claude"), ("tm", "grok")):
            self.redis.kv[prefix(POD, TENANT, agent, "launch")] = cli.encode()

    def home(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = os.path.join(tmp.name, "home")
        os.makedirs(home)
        env = patch.dict(os.environ, {"HOME": home}, clear=False)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("XDG_CONFIG_HOME", None)
        return home

    def private_account(self, home, cli, name, mode=0o700):
        root = os.path.join(home, ".config", "h-agent", "accounts", cli)
        os.makedirs(root, exist_ok=True)
        for directory in (os.path.join(home, ".config", "h-agent", "accounts"), root):
            os.chmod(directory, 0o700)  # h-agent's own layout; anything looser is not trusted
        path = os.path.join(root, name)
        os.makedirs(path)
        os.chmod(path, mode)
        with open(os.path.join(path, "credentials.json"), "w") as handle:
            handle.write("TOP-SECRET-LOGIN")
        return path

    def real_host(self):
        home = self.home()
        self.private_account(home, "claude", "work")
        self.private_account(home, "claude", "loose", mode=0o755)  # not private: not an account
        self.private_account(home, "grok", "alt")
        os.makedirs(os.path.join(home, ".codex-lab"))  # the legacy layout
        return home

    def test_operator_sees_private_and_legacy_account_names_and_nothing_else(self):
        home = self.real_host()
        status, body = request(self.app, "GET", "/capabilities", token=TOKEN)
        self.assertEqual(status, 200)
        self.assertEqual(body["accounts"], {
            "claude": ["default", "work"], "codex": ["default", "lab"],
            "grok": ["default", "alt"], "agy": ["default"],
        })
        text = json.dumps(body)
        for leaked in ("TOP-SECRET-LOGIN", "credentials.json", home, ".config", "loose"):
            self.assertNotIn(leaked, text)

    def test_a_cooperation_token_never_sees_host_accounts(self):
        self.real_host()
        status, body = request(self.app, "GET", "/capabilities", token=self.coop)
        self.assertEqual(status, 200)
        self.assertNotIn("accounts", body)
        for name in ("work", "lab", "alt"):
            self.assertNotIn(name, json.dumps(body))
        with patch.object(server_module, "list_cli_accounts", side_effect=AssertionError("coop must not list")):
            self.assertEqual(request(self.app, "GET", "/capabilities", token=self.coop)[0], 200)

    def test_agents_lists_the_accounts_of_each_agents_own_cli(self):
        self.real_host()
        status, body = request(self.app, "GET", "/agents", token=TOKEN)
        self.assertEqual(status, 200)
        details = {item["agent"]: item for item in body["agent_details"]}
        accounts = {name: item["capabilities"]["tuning"]["accounts"] for name, item in details.items() if item["capabilities"]}
        self.assertEqual(accounts, {
            "bob": ["default", "work"], "dev": ["default", "work"], "cody": ["default", "lab"], "tm": ["default", "alt"],
            "alice": [],  # the fixture's tmux agent has no launch CLI: nothing to list for it
        })
        for name in ("api", "host"):
            if name in details:
                self.assertIsNone(details[name]["capabilities"])
        self.assertNotIn("TOP-SECRET-LOGIN", json.dumps(body))

    def test_each_cli_is_listed_once_per_roster_read(self):
        with host_accounts() as listed:
            request(self.app, "GET", "/agents", token=TOKEN)
        self.assertEqual(sorted(call.args[0] for call in listed.call_args_list), ["claude", "codex", "grok"])

    def test_an_unreadable_host_falls_back_to_default_without_failing_a_route(self):
        broken = patch.object(server_module, "list_cli_accounts", side_effect=OSError("/secret/path unreadable"))
        with broken:
            status, caps = request(self.app, "GET", "/capabilities", token=TOKEN)
            agents_status, agents = request(self.app, "GET", "/agents", token=TOKEN)
        self.assertEqual(status, 200)
        self.assertEqual(caps["accounts"], {cli: ["default"] for cli in ("claude", "codex", "grok", "agy")})
        self.assertEqual(agents_status, 200)
        bob = next(item for item in agents["agent_details"] if item["agent"] == "bob")
        self.assertEqual(bob["capabilities"]["tuning"]["accounts"], ["default"])
        self.assertNotIn("/secret/path", json.dumps([caps, agents]))

    def test_one_failing_cli_costs_only_its_own_listing(self):
        def listing(cli):
            if cli == "codex":
                raise RuntimeError("boom")
            return ["default", "x"]

        with patch.object(server_module, "list_cli_accounts", side_effect=listing):
            body = request(self.app, "GET", "/capabilities", token=TOKEN)[1]
        self.assertEqual(body["accounts"]["codex"], ["default"])
        self.assertEqual(body["accounts"]["claude"], ["default", "x"])


class PureAccountBuilderTests(unittest.TestCase):
    OFFICE = dict(
        pod=POD, tenant=TENANT, participant=None, kinds=["*"], prompt_bytes=1, envelope_bytes=1,
        attachment_bytes=1, document_bytes=1,
    )

    def test_without_accounts_the_builders_behave_as_before(self):
        self.assertEqual(capabilities.target_capabilities("headless", "claude", None)["tuning"]["accounts"], [])
        self.assertEqual(capabilities.target_capabilities("tmux", "claude", None)["tuning"]["accounts"], [])
        self.assertIsNone(capabilities.target_capabilities("api", "claude", None, accounts=["default", "x"]))
        body = capabilities.capabilities_response(coop=None, **self.OFFICE)
        self.assertEqual(body["accounts"], {cli: ["default"] for cli in ("claude", "codex", "grok", "agy")})
        coop = capabilities.capabilities_response(
            coop={"kinds": ["Message"]}, accounts={"claude": ["default", "work"]}, **self.OFFICE,
        )
        self.assertNotIn("accounts", coop)

    def test_memory_availability_is_operator_only_and_absent_unless_given(self):
        self.assertNotIn("memory", capabilities.capabilities_response(coop=None, **self.OFFICE))  # as before
        self.assertEqual(capabilities.capabilities_response(coop=None, memory_available=True, **self.OFFICE)["memory"], {"available": True})
        self.assertEqual(capabilities.capabilities_response(coop=None, memory_available=False, **self.OFFICE)["memory"], {"available": False})
        for flag in (None, True, False):
            coop = capabilities.capabilities_response(coop={"kinds": ["Message"]}, memory_available=flag, **self.OFFICE)
            self.assertNotIn("memory", coop)
        self.assertIn("memory", capabilities.OPERATOR_OFFICE_GRANTS)
        self.assertNotIn("memory", capabilities.grants({"kinds": ["Message"]})["office_grants"])

    def test_names_are_sorted_deduplicated_and_default_first(self):
        body = capabilities.capabilities_response(
            coop=None, accounts={"claude": ["zed", "work", "default", "work", "", "alpha"], "extra": ["x"]}, **self.OFFICE,
        )
        self.assertEqual(body["accounts"]["claude"], ["default", "alpha", "work", "zed"])
        self.assertEqual(body["accounts"]["codex"], ["default"])
        self.assertNotIn("extra", body["accounts"])  # only the supported CLIs are ever listed

    def test_given_accounts_are_copied_into_tuning(self):
        given = ["default", "work"]
        tuning = capabilities.target_capabilities("headless", "claude", None, accounts=given)["tuning"]
        self.assertEqual(tuning["accounts"], ["default", "work"])
        tuning["accounts"].append("mutated")
        self.assertEqual(given, ["default", "work"])
