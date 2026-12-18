"""SDK-level tests for `OpenShellClient` exec: both openshell layouts, bounded streaming.

openshell 0.0.116 addresses an exec by sandbox *id* (no workspace; request fields
`sandbox_id` + `timeout_seconds`); 0.1.x addresses it by sandbox *name* inside a
`workspace` (request fields `workspace_scope`, `sandbox`, `execution_timeout`).
The installed SDK is whichever the venv has, so the 0.0.116 shape is reproduced
here from that release's published signatures and proto descriptor.
"""
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec, patch

import grpc
from openshell import ExecChunk, ExecResult, SandboxClient
from openshell._proto import openshell_pb2

H_APP = Path(__file__).resolve().parents[1]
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


def _event(kind, value):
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
        sdk = create_autospec(SandboxClient, instance=True)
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

    def test_an_id_the_client_never_handed_out_is_passed_through_unchanged(self):
        sdk = create_autospec(SandboxClient, instance=True)
        sdk.exec.return_value = ExecResult(0, "", "")
        OpenShellClient("ws", sandbox_client=sdk).exec_sandbox("unknown", ["true"])
        self.assertEqual(sdk.exec.call_args.args[0], "unknown")

    def test_exec_sandbox_wraps_sdk_errors_on_both_layouts(self):
        for spec in (SandboxClient, _Sdk0116):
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

    def test_exec_sandbox_stream_builds_the_0_1_request(self):
        client, stub, call = self._stream_client(SandboxClient)
        stream = client.exec_sandbox_stream("id-1", ["h-agent", "run"], stdin=b"in", env={"A": "1"}, timeout_seconds=3600)

        request = stub.call_args.args[0]
        self.assertIsInstance(request, openshell_pb2.ExecSandboxRequest)
        self.assertEqual(request.workspace_scope.workspace, "ws")
        self.assertEqual(request.sandbox, "sbx-bob")  # the name, not the id
        self.assertEqual(list(request.command), ["h-agent", "run"])
        self.assertEqual(dict(request.environment), {"A": "1"})
        self.assertEqual(request.stdin, b"in")
        self.assertEqual(request.execution_timeout.seconds, 3600)
        self.assertEqual(stub.call_args.kwargs, {"timeout": 3610})
        stream.cancel()
        self.assertTrue(call.cancelled)

    def test_exec_sandbox_stream_builds_the_0_0_116_request(self):
        client, stub, _ = self._stream_client(_Sdk0116)
        with patch.object(client_module, "openshell_pb2", SimpleNamespace(ExecSandboxRequest=_Request0116)):
            client.exec_sandbox_stream("id-1", ["h-agent", "run"], stdin=b"in", env={"A": "1"}, timeout_seconds=3600)

        request = stub.call_args.args[0]
        self.assertIsInstance(request, _Request0116)
        self.assertEqual(request.fields, {
            "sandbox_id": "id-1", "command": ["h-agent", "run"], "environment": {"A": "1"},
            "timeout_seconds": 3600, "stdin": b"in",
        })

    def test_exec_sandbox_stream_without_a_timeout_sets_none_on_either_layout(self):
        client, stub, _ = self._stream_client(SandboxClient)
        client.exec_sandbox_stream("id-1", ["true"])
        self.assertEqual(stub.call_args.args[0].execution_timeout.seconds, 0)
        self.assertEqual(stub.call_args.kwargs, {"timeout": 30.0})
        client, stub, _ = self._stream_client(_Sdk0116)
        with patch.object(client_module, "openshell_pb2", SimpleNamespace(ExecSandboxRequest=_Request0116)):
            client.exec_sandbox_stream("id-1", ["true"])
        self.assertEqual(stub.call_args.args[0].fields["timeout_seconds"], 0)

    def test_opening_the_rpc_failing_or_an_empty_command_is_refused_up_front(self):
        client, stub, _ = self._stream_client(SandboxClient)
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


if __name__ == "__main__":
    unittest.main()
