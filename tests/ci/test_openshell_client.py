"""SDK-level tests for `OpenShellClient` exec: both openshell layouts, bounded streaming.

openshell 0.0.116 addresses an exec by sandbox *id* (no workspace; request fields
`sandbox_id` + `timeout_seconds`); 0.1.x addresses it by sandbox *name* inside a
`workspace` (request fields `workspace_scope`, `sandbox`, `execution_timeout`).
The installed SDK is whichever the venv has (0.0.116 or 0.1.x), so BOTH layouts are
reproduced here as synthetic doubles built from those releases' published signatures
and proto descriptors; the tests that use the real installed SDK adapt to what it is
instead of skipping. Nothing here may assume which version is installed.
"""
import inspect
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec, patch

import grpc
from openshell import ExecChunk, ExecResult, SandboxClient
from openshell._proto import openshell_pb2

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.openshell import client as client_module
from modules.openshell.client import (
    EXEC_STDERR_KEEP_BYTES,
    ExecStream,
    OpenShellClient,
    OpenShellUnavailable,
)


class _Sdk0116:
    """`openshell.SandboxClient` as published in 0.0.116 (the parts exec touches)."""

    def get(self, sandbox_name, *, workspace):
        ...

    def exec(self, sandbox_id, command, *, stream_output=False, workdir=None, env=None, stdin=None,
             timeout_seconds=None):
        ...


class _Sdk01:
    """`openshell.SandboxClient` as published in 0.1.x: exec by sandbox NAME, keyword-only `workspace`."""

    def get(self, name, *, workspace):
        ...

    def exec(self, sandbox, command, *, workspace, stream_output=False, workdir=None, env=None, stdin=None,
             timeout_seconds=None, no_login_shell=False):
        ...


class _Request0116:
    """`ExecSandboxRequest` as in 0.0.116: `sandbox_id` and `timeout_seconds`, no workspace scope."""

    DESCRIPTOR = SimpleNamespace(fields_by_name={
        name: None for name in ("sandbox_id", "command", "workdir", "environment", "timeout_seconds", "stdin")
    })

    def __init__(self, **fields):
        unknown = set(fields) - set(self.DESCRIPTOR.fields_by_name)
        if unknown:
            raise ValueError(f"Protocol message ExecSandboxRequest has no {sorted(unknown)} field")
        self.fields = fields


class _Request01:
    """`ExecSandboxRequest` as in 0.1.x: `workspace_scope`, the sandbox NAME in `sandbox`, `execution_timeout`."""

    DESCRIPTOR = SimpleNamespace(fields_by_name={
        name: None for name in (
            "workspace_scope", "sandbox", "command", "workdir", "environment", "execution_timeout", "stdin",
        )
    })

    def __init__(self, **fields):
        unknown = set(fields) - set(self.DESCRIPTOR.fields_by_name)
        if unknown:
            raise ValueError(f"Protocol message ExecSandboxRequest has no {sorted(unknown)} field")
        self.fields = fields
        self.execution_timeout = SimpleNamespace(seconds=0)  # a nested message, set by assignment


_DATAMODEL_01 = SimpleNamespace(WorkspaceSelector=lambda workspace: SimpleNamespace(workspace=workspace))
_PB2_0116 = SimpleNamespace(ExecSandboxRequest=_Request0116)
_PB2_01 = SimpleNamespace(ExecSandboxRequest=_Request01)


def _event(kind, value=None):
    if kind == "empty":
        return openshell_pb2.ExecSandboxEvent()  # no payload set
    if kind == "stdout":
        return openshell_pb2.ExecSandboxEvent(stdout=openshell_pb2.ExecSandboxStdout(data=value))
    if kind == "stderr":
        return openshell_pb2.ExecSandboxEvent(stderr=openshell_pb2.ExecSandboxStderr(data=value))
    return openshell_pb2.ExecSandboxEvent(exit=openshell_pb2.ExecSandboxExit(exit_code=value))


class _Call:
    """A grpc server-streaming call double: iterable, cancellable."""

    def __init__(self, events):
        self.events = list(events)
        self.cancelled = False

    def __iter__(self):
        return iter(self.events)

    def cancel(self):
        self.cancelled = True


def _ref(ref_id="id-1", name="sbx-bob"):
    return SimpleNamespace(id=ref_id, name=name)


class ExecLayoutTests(unittest.TestCase):
    def test_exec_sandbox_on_the_0_1_layout_passes_workspace_and_the_sandbox_name(self):
        sdk = create_autospec(_Sdk01, instance=True)
        sdk.get.return_value = _ref()
        sdk.exec.return_value = ExecResult(0, "out", "")
        client = OpenShellClient("ws", sandbox_client=sdk)
        self.assertEqual(client.get_sandbox("sbx-bob").id, "id-1")

        result = client.exec_sandbox("id-1", ["echo", "hi"], stdin=b"in", env={"A": "1"}, timeout_seconds=9)

        self.assertEqual(result.stdout, "out")
        sdk.exec.assert_called_once_with(
            "sbx-bob", ["echo", "hi"], workspace="ws", env={"A": "1"}, stdin=b"in", timeout_seconds=9
        )

    def test_exec_sandbox_on_the_0_0_116_layout_passes_the_id_and_no_workspace(self):
        sdk = create_autospec(_Sdk0116, instance=True)
        sdk.get.return_value = _ref()
        sdk.exec.return_value = ExecResult(0, "out", "")
        client = OpenShellClient("ws", sandbox_client=sdk)
        client.get_sandbox("sbx-bob")

        client.exec_sandbox("id-1", ["echo", "hi"], stdin=b"in", env=None, timeout_seconds=None)

        sdk.exec.assert_called_once_with("id-1", ["echo", "hi"], env=None, stdin=b"in", timeout_seconds=None)

    def test_the_installed_sdk_is_driven_in_its_own_layout(self):
        """Whatever openshell is installed (0.0.116 or 0.1.x), its real `exec` signature picks the call shape."""
        sdk = create_autospec(SandboxClient, instance=True)
        sdk.get.return_value = _ref()
        sdk.exec.return_value = ExecResult(0, "", "")
        client = OpenShellClient("ws", sandbox_client=sdk)
        client.get_sandbox("sbx-bob")

        client.exec_sandbox("id-1", ["true"], timeout_seconds=5)

        by_name = "workspace" in inspect.signature(SandboxClient.exec).parameters
        if by_name:
            sdk.exec.assert_called_once_with("sbx-bob", ["true"], workspace="ws", env=None, stdin=None, timeout_seconds=5)
        else:
            sdk.exec.assert_called_once_with("id-1", ["true"], env=None, stdin=None, timeout_seconds=5)

    def test_an_id_the_client_never_handed_out_is_passed_through_unchanged(self):
        sdk = create_autospec(_Sdk01, instance=True)
        sdk.exec.return_value = ExecResult(0, "", "")
        OpenShellClient("ws", sandbox_client=sdk).exec_sandbox("unknown", ["true"])
        self.assertEqual(sdk.exec.call_args.args[0], "unknown")

    def test_exec_sandbox_wraps_sdk_errors_on_both_layouts(self):
        for spec in (_Sdk01, _Sdk0116):
            with self.subTest(spec=spec.__name__):
                sdk = create_autospec(spec, instance=True)
                sdk.exec.side_effect = client_module.SandboxError("boom")
                with self.assertRaises(OpenShellUnavailable):
                    OpenShellClient("ws", sandbox_client=sdk).exec_sandbox("id-1", ["true"])

    def _stream_client(self, spec, events=()):
        sdk = create_autospec(spec, instance=True)
        sdk._stub = MagicMock()
        call = _Call(events)
        sdk._stub.ExecSandbox.return_value = call
        sdk.get.return_value = _ref()
        client = OpenShellClient("ws", sandbox_client=sdk, timeout=30.0)
        client.get_sandbox("sbx-bob")
        return client, sdk._stub.ExecSandbox, call

    def _patched(self, pb2, datamodel=None):
        patches = [patch.object(client_module, "openshell_pb2", pb2)]
        if datamodel is not None:
            patches.append(patch.object(client_module, "datamodel_pb2", datamodel))
        for each in patches:
            each.start()
            self.addCleanup(each.stop)

    def test_exec_sandbox_stream_builds_the_0_1_request(self):
        client, stub, call = self._stream_client(_Sdk01)
        self._patched(_PB2_01, _DATAMODEL_01)
        stream = client.exec_sandbox_stream("id-1", ["h-agent", "run"], stdin=b"in", env={"A": "1"}, timeout_seconds=3600)

        request = stub.call_args.args[0]
        self.assertIsInstance(request, _Request01)
        self.assertEqual(request.fields["workspace_scope"].workspace, "ws")
        self.assertEqual(request.fields["sandbox"], "sbx-bob")  # the name, not the id
        self.assertEqual(request.fields["command"], ["h-agent", "run"])
        self.assertEqual(request.fields["environment"], {"A": "1"})
        self.assertEqual(request.fields["stdin"], b"in")
        self.assertEqual(request.execution_timeout.seconds, 3600)
        self.assertEqual(stub.call_args.kwargs, {"timeout": 3610})
        stream.cancel()
        self.assertTrue(call.cancelled)

    def test_exec_sandbox_stream_builds_the_0_0_116_request(self):
        client, stub, _ = self._stream_client(_Sdk0116)
        self._patched(_PB2_0116)
        client.exec_sandbox_stream("id-1", ["h-agent", "run"], stdin=b"in", env={"A": "1"}, timeout_seconds=3600)

        request = stub.call_args.args[0]
        self.assertIsInstance(request, _Request0116)
        self.assertEqual(request.fields, {
            "sandbox_id": "id-1", "command": ["h-agent", "run"], "environment": {"A": "1"},
            "timeout_seconds": 3600, "stdin": b"in",
        })

    def test_the_installed_proto_gets_a_request_in_its_own_shape(self):
        """The real `ExecSandboxRequest` of whichever openshell is installed accepts what we build."""
        client, stub, _ = self._stream_client(SandboxClient)
        client.exec_sandbox_stream("id-1", ["h-agent", "run"], stdin=b"in", env={"A": "1"}, timeout_seconds=3600)

        request = stub.call_args.args[0]
        self.assertIsInstance(request, openshell_pb2.ExecSandboxRequest)
        self.assertEqual(list(request.command), ["h-agent", "run"])
        self.assertEqual(dict(request.environment), {"A": "1"})
        self.assertEqual(request.stdin, b"in")
        if "workspace_scope" in openshell_pb2.ExecSandboxRequest.DESCRIPTOR.fields_by_name:
            self.assertEqual(request.workspace_scope.workspace, "ws")
            self.assertEqual(request.sandbox, "sbx-bob")
            self.assertEqual(request.execution_timeout.seconds, 3600)
        else:
            self.assertEqual(request.sandbox_id, "id-1")
            self.assertEqual(request.timeout_seconds, 3600)
        self.assertEqual(stub.call_args.kwargs, {"timeout": 3610})

    def test_exec_sandbox_stream_without_a_timeout_sets_none_on_either_layout(self):
        client, stub, _ = self._stream_client(_Sdk01)
        self._patched(_PB2_01, _DATAMODEL_01)
        client.exec_sandbox_stream("id-1", ["true"])
        self.assertEqual(stub.call_args.args[0].execution_timeout.seconds, 0)
        self.assertEqual(stub.call_args.kwargs, {"timeout": 30.0})
        client, stub, _ = self._stream_client(_Sdk0116)
        self._patched(_PB2_0116)
        client.exec_sandbox_stream("id-1", ["true"])
        self.assertEqual(stub.call_args.args[0].fields["timeout_seconds"], 0)

    def test_opening_the_rpc_failing_or_an_empty_command_is_refused_up_front(self):
        client, stub, _ = self._stream_client(_Sdk01)
        self._patched(_PB2_01, _DATAMODEL_01)
        with self.assertRaises(ValueError):
            client.exec_sandbox_stream("id-1", [])
        stub.side_effect = client_module.SandboxError("no route")
        with self.assertRaises(OpenShellUnavailable):
            client.exec_sandbox_stream("id-1", ["true"])


class ExecStreamTests(unittest.TestCase):
    def collect(self, events):
        return list(ExecStream(_Call(events), "id-1"))

    def test_chunks_then_one_result_and_stdout_is_not_retained(self):
        items = self.collect([_event("stdout", b"a" * 1000), _event("stderr", b"warn"), _event("stdout", b"b"), _event("exit", 3)])
        self.assertEqual([type(i).__name__ for i in items], ["ExecChunk", "ExecChunk", "ExecChunk", "ExecResult"])
        self.assertEqual((items[0].stream, items[1].stream), ("stdout", "stderr"))
        result = items[-1]
        self.assertEqual((result.exit_code, result.stdout, result.stderr), (3, "", "warn"))

    def test_stderr_kept_in_the_result_is_bounded_but_every_chunk_is_still_delivered(self):
        chunk = b"e" * 65536
        items = self.collect([_event("stderr", chunk)] * 40 + [_event("exit", 0)])
        self.assertEqual(sum(1 for i in items if isinstance(i, ExecChunk)), 40)  # drained
        self.assertEqual(len(items[-1].stderr), EXEC_STDERR_KEEP_BYTES)

    def test_a_duplicate_or_late_exit_record_is_a_stream_failure_not_a_completion(self):
        for events in (
            [_event("exit", 1), _event("exit", 0)],
            [_event("stdout", b"x"), _event("exit", 0), _event("exit", 0)],
            [_event("exit", 0), _event("stdout", b"late")],
            [_event("exit", 0), _event("stderr", b"late")],
        ):
            with self.subTest(events=[e.WhichOneof("payload") for e in events]):
                call = _Call(events)
                got = []
                with self.assertRaises(OpenShellUnavailable):
                    for item in ExecStream(call, "id-1"):
                        got.append(item)
                self.assertFalse(any(isinstance(i, ExecResult) for i in got))
                self.assertTrue(call.cancelled)

    def test_a_payload_less_event_after_the_exit_record_is_rejected_too(self):
        call = _Call([_event("stdout", b"x"), _event("exit", 0), _event("empty")])
        got = []
        with self.assertRaises(OpenShellUnavailable):
            for item in ExecStream(call, "id-1"):
                got.append(item)
        self.assertFalse(any(isinstance(i, ExecResult) for i in got))
        self.assertTrue(call.cancelled)
        # ... while a payload-less event BEFORE the exit record is harmless noise.
        items = self.collect([_event("empty"), _event("stdout", b"x"), _event("exit", 0)])
        self.assertEqual([type(i).__name__ for i in items], ["ExecChunk", "ExecResult"])

    def test_empty_stdout_and_stderr_chunks_are_dropped_not_retained_or_delivered(self):
        burst = [_event("stderr", b""), _event("stdout", b"")] * 50000  # 100k empty events
        items = self.collect(burst + [_event("stdout", b"real"), _event("exit", 0)])
        self.assertEqual([type(i).__name__ for i in items], ["ExecChunk", "ExecResult"])
        self.assertEqual(items[0].data, b"real")
        self.assertEqual(items[-1].stderr, "")

    def test_a_stream_without_an_exit_record_is_a_failure(self):
        with self.assertRaises(OpenShellUnavailable):
            self.collect([_event("stdout", b"x")])

    def test_transport_errors_are_wrapped(self):
        class Dying(_Call):
            def __iter__(self):
                yield _event("stdout", b"x")
                raise client_module.SandboxError("reset")

        with self.assertRaises(OpenShellUnavailable):
            list(ExecStream(Dying([]), "id-1"))

    def test_cancel_cancels_the_call_and_never_raises(self):
        call = _Call([])
        ExecStream(call).cancel()
        self.assertTrue(call.cancelled)

        class Gone:
            def cancel(self):
                raise grpc.RpcError()

        ExecStream(Gone()).cancel()


class PolicyBuildTests(unittest.TestCase):
    def test_network_allow_supports_legacy_list_and_dict_with_binaries(self):
        # 1. Legacy list form: backward-compatible, builds endpoints with empty binaries
        legacy_pol = OpenShellClient._build_policy(
            filesystem_read_only=(),
            filesystem_read_write=(),
            include_workdir=None,
            run_as_user="sandbox",
            run_as_group=None,
            network_allow={
                "inference": [{"host": "api.anthropic.com", "port": 443, "protocol": "https"}]
            },
        )
        self.assertIsNotNone(legacy_pol)
        rule = legacy_pol.network_policies["inference"]
        self.assertEqual(rule.name, "inference")
        self.assertEqual(len(rule.endpoints), 1)
        self.assertEqual(rule.endpoints[0].host, "api.anthropic.com")
        self.assertEqual(rule.endpoints[0].port, 443)
        self.assertEqual(list(rule.binaries), [])

        # 2. Dict form with string binaries + OpenShell v0.1.12 local HTTP endpoint pattern
        dict_pol = OpenShellClient._build_policy(
            filesystem_read_only=(),
            filesystem_read_write=(),
            include_workdir=None,
            run_as_user=None,
            run_as_group=None,
            network_allow={
                "local_llm": {
                    "endpoints": [
                        {
                            "host": "local-llm",
                            "port": 8000,
                            "protocol": "rest",
                            "tls": "NETWORK_TLS_MODE_SKIP",
                            "allowed_ips": ["172.16.0.11"],
                        }
                    ],
                    "binaries": ["/usr/bin/curl", "/**"],
                },
                "api_dict_bin": {
                    "endpoints": [{"host": "api.anthropic.com", "port": 443}],
                    "binaries": [{"path": "/usr/local/bin/claude"}],
                },
                "no_bin": {
                    "endpoints": [{"host": "example.com", "port": 443, "protocol": ""}],
                },
            },
        )
        self.assertIsNotNone(dict_pol)
        local_rule = dict_pol.network_policies["local_llm"]
        self.assertEqual(local_rule.endpoints[0].host, "local-llm")
        self.assertEqual(local_rule.endpoints[0].protocol, "rest")
        self.assertEqual(list(local_rule.endpoints[0].allowed_ips), ["172.16.0.11"])
        self.assertEqual([b.path for b in local_rule.binaries], ["/usr/bin/curl", "/**"])

        dict_bin_rule = dict_pol.network_policies["api_dict_bin"]
        self.assertEqual([b.path for b in dict_bin_rule.binaries], ["/usr/local/bin/claude"])
        self.assertEqual(list(dict_pol.network_policies["no_bin"].binaries), [])
        self.assertEqual(dict_pol.network_policies["no_bin"].endpoints[0].protocol, "")

        # 3. Older SDK without NetworkBinary raises clear ValueError when binaries are requested
        fake_pb2 = SimpleNamespace(
            FilesystemPolicy=client_module.sandbox_pb2.FilesystemPolicy,
            ProcessPolicy=client_module.sandbox_pb2.ProcessPolicy,
            NetworkEndpoint=client_module.sandbox_pb2.NetworkEndpoint,
            NetworkPolicyRule=SimpleNamespace(DESCRIPTOR=SimpleNamespace(fields_by_name={"name": None, "endpoints": None})),
            SandboxPolicy=client_module.sandbox_pb2.SandboxPolicy,
        )
        with patch.object(client_module, "sandbox_pb2", fake_pb2):
            with self.assertRaisesRegex(ValueError, "NetworkPolicyRule.binaries"):
                OpenShellClient._build_policy(
                    filesystem_read_only=(),
                    filesystem_read_write=(),
                    include_workdir=None,
                    run_as_user=None,
                    run_as_group=None,
                    network_allow={"r": {"endpoints": [{"host": "a"}], "binaries": ["/**"]}},
                )

    def test_network_allow_rejects_malformed_rules_with_value_error(self):
        bad_cases = [
            "not-a-mapping",
            "",
            [],
            {"": [{"host": "a"}]},
            {"rule\x85name": [{"host": "a"}]},
            {"rule\ud800name": [{"host": "a"}]},
            {"bad_scalar": 42},
            {"missing_ep": {"binaries": ["/**"]}},
            {"unknown_key": {"endpoints": [{"host": "a"}], "extra": 1}},
            {"ep_is_str": {"endpoints": "api.anthropic.com"}},
            {"ep_not_dict": ["api.anthropic.com"]},
            {"ep_bad_field": [{"no_such_proto_field": 123}]},
            {"ep_bad_type": [{"port": "not-an-int"}]},
            {"ep_port_null": [{"host": "a", "port": None}]},
            {"ep_port_bool": [{"host": "a", "port": True}]},
            {"ep_port_zero": [{"host": "a", "port": 0}]},
            {"ep_port_high": [{"host": "a", "port": 70000}]},
            {"ep_host_c1": [{"host": "api\x9b.example.com", "port": 443}]},
            {"ep_host_surrogate": [{"host": "api\ud800.example.com", "port": 443}]},
            {"ep_host_bytes": [{"host": b"a\nb", "port": 443}]},
            {"ep_host_clean_bytes": [{"host": b"api.example.com", "port": 443}]},
            {"ep_host_empty": [{"host": "", "port": 443}]},
            {"ep_proto_ctrl": [{"host": "a", "protocol": "https\x07"}]},
            {"ep_proto_ws": [{"host": "a", "protocol": "   "}]},
            {"ep_nested_deny_c1": [{"host": "a", "deny_rules": [{"method": "GET", "path": "/a\u0085b"}]}]},
            {"ep_nested_cred_nl": [{"host": "a", "credential_binding": {"provider": "alpha\nlog"}}]},
            {"ep_nested_bytes": [{"host": "a", "credential_binding": {"provider": b"alpha"}}]},
            {"ep_nested_null": [{"host": "a", "deny_rules": [{"method": None}]}]},
            {"ep_allowed_ips_str": [{"host": "a", "allowed_ips": "172.16.0.11"}]},
            {"ep_allowed_ips_null": [{"host": "a", "allowed_ips": None}]},
            {"ep_allowed_ips_empty": [{"host": "a", "allowed_ips": ["  "]}]},
            {"ep_allowed_ips_c1": [{"host": "a", "allowed_ips": ["172.16.0.11\x80"]}]},
            {"bin_null": {"endpoints": [{"host": "a"}], "binaries": None}},
            {"bin_is_str": {"endpoints": [{"host": "a"}], "binaries": "/**"}},
            {"bin_empty": {"endpoints": [{"host": "a"}], "binaries": ["   "]}},
            {"bin_ctrl": {"endpoints": [{"host": "a"}], "binaries": ["/usr/bin/curl\n"]}},
            {"bin_c1": {"endpoints": [{"host": "a"}], "binaries": ["/usr/bin/curl\x90"]}},
            {"bin_surrogate": {"endpoints": [{"host": "a"}], "binaries": ["/usr/bin/\ud800"]}},
            {"bin_bad_dict": {"endpoints": [{"host": "a"}], "binaries": [{"path": "/**", "extra": 1}]}},
            {"bin_null_path": {"endpoints": [{"host": "a"}], "binaries": [{"path": None}]}},
            {"bin_not_str": {"endpoints": [{"host": "a"}], "binaries": [123]}},
        ]
        for bad_network in bad_cases:
            with self.subTest(network_allow=bad_network):
                with self.assertRaises(ValueError):
                    OpenShellClient._build_policy(
                        filesystem_read_only=(),
                        filesystem_read_write=(),
                        include_workdir=None,
                        run_as_user=None,
                        run_as_group=None,
                        network_allow=bad_network,
                    )

    def test_local_provider_exec_env_sets_sandbox_config_home_and_preserves_precedence(self):
        import os
        import tempfile
        from modules.openshell.port import _build_exec_env

        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            xdg = home / ".config" / "h-agent" / "accounts"
            for cli in ("claude", "codex", "grok"):
                d = xdg / cli / "work"
                d.mkdir(parents=True, exist_ok=True)
                for p in (home / ".config", home / ".config" / "h-agent", xdg, xdg / cli, d):
                    p.chmod(0o700)

            env_patch = {
                "HOME": str(home),
                "CLAUDE_OAUTH_TOKEN_WORK": "sk-must-not-leak-under-local-provider",
                "CODEX_AUTH_JSON_WORK": "",
                "GROK_AUTH_JSON_WORK": "",
            }
            with patch.dict(os.environ, env_patch, clear=False):
                os.environ.pop("XDG_CONFIG_HOME", None)
                # 1. Local provider: sandbox-local config home for claude/codex/grok (never host paths)
                provider_env = {"AGENT_PROVIDER_URL": "http://local-llm:8000", "AGENT_PROVIDER_MODEL": "m"}
                for cli, (var_name, expected_dir) in (
                    ("claude", ("CLAUDE_CONFIG_DIR", "/sandbox/.claude")),
                    ("codex", ("CODEX_HOME", "/sandbox/.codex")),
                    ("grok", ("GROK_HOME", "/sandbox/.grok")),
                ):
                    for prof in (None, "default", "work"):
                        env = _build_exec_env(
                            agent="bob",
                            cli=cli,
                            profile=prof,
                            provider_env=provider_env,
                            skip_permissions=None,
                            claude_tools=None,
                        )
                        self.assertEqual(env[var_name], expected_dir)
                        self.assertNotIn("AGENT_ACCOUNT", env)
                        self.assertNotIn("CLAUDE_CODE_OAUTH_TOKEN", env)
                        for val in env.values():
                            self.assertNotIn(str(home), val)

                # agy under local provider: no config home override, no AGENT_ACCOUNT
                agy_env = _build_exec_env(
                    agent="bob",
                    cli="agy",
                    profile="work",
                    provider_env=provider_env,
                    skip_permissions=None,
                    claude_tools=None,
                )
                self.assertNotIn("AGENT_ACCOUNT", agy_env)
                self.assertNotIn("CLAUDE_CONFIG_DIR", agy_env)
                self.assertNotIn("CODEX_HOME", agy_env)
                self.assertNotIn("GROK_HOME", agy_env)

                # 2. Precedence preserved when provider_env is None:
                #    - unstaged named private account -> AGENT_ACCOUNT=work (no config home)
                env_aa = _build_exec_env(
                    agent="bob",
                    cli="codex",
                    profile="work",
                    provider_env=None,
                    skip_permissions=None,
                    claude_tools=None,
                )
                self.assertEqual(env_aa, {"AGENT_NAME": "bob", "AGENT_ACCOUNT": "work"})

                #    - explicit CLAUDE_OAUTH_TOKEN_WORK -> token only (no AGENT_ACCOUNT / CLAUDE_CONFIG_DIR)
                env_tok = _build_exec_env(
                    agent="bob",
                    cli="claude",
                    profile="work",
                    provider_env=None,
                    skip_permissions=None,
                    claude_tools=None,
                )
                self.assertEqual(
                    env_tok,
                    {"AGENT_NAME": "bob", "CLAUDE_CODE_OAUTH_TOKEN": "sk-must-not-leak-under-local-provider"},
                )

            # 3. Staged CODEX_AUTH_JSON_WORK -> CODEX_HOME=/sandbox/.codex, no AGENT_ACCOUNT
            with patch.dict(os.environ, {**env_patch, "CODEX_AUTH_JSON_WORK": '{"t":"1"}'}, clear=False):
                env_staged = _build_exec_env(
                    agent="bob",
                    cli="codex",
                    profile="work",
                    provider_env=None,
                    skip_permissions=None,
                    claude_tools=None,
                )
                self.assertEqual(env_staged, {"AGENT_NAME": "bob", "CODEX_HOME": "/sandbox/.codex"})

        # 4. README documents binaries, local HTTP v0.1.12 pattern, and Landlock sandbox config homes
        readme = (H_APP / "modules" / "openshell" / "README.md").read_text(encoding="utf-8")
        self.assertIn('"binaries"', readme)
        self.assertIn("NETWORK_TLS_MODE_SKIP", readme)
        self.assertIn("allowed_ips", readme)
        self.assertIn("CLAUDE_CONFIG_DIR=/sandbox/.claude", readme)
        self.assertIn("Landlock", readme)


if __name__ == "__main__":
    unittest.main()
