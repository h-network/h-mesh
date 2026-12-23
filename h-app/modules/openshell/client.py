"""Thin wrapper around the real NVIDIA OpenShell SDK (`openshell.SandboxClient`).

Verified against `openshell` 0.0.116 (`SandboxClient.create/get/delete/exec`,
`SandboxRef`, `ExecResult`) — see docs/LLD-port-openshell.md — and, for the exec
paths (`exec_sandbox`, `exec_sandbox_stream`), 0.1.10 as well: the two SDK
layouts address an exec differently (sandbox id vs. workspace + sandbox name)
and are told apart by signature / proto-descriptor inspection. There is
deliberately no fake-success fallback anywhere in this module: every method
either reaches the real gateway through the SDK or raises
`OpenShellUnavailable`. A prior attempt at this integration shipped a
default path that fabricated "running" / exit code 0 whenever the gateway
was unreachable, and its test suite only ever exercised an injected mock,
never that default path — this module and its tests are built specifically
not to repeat that.
"""

from __future__ import annotations

import inspect
import os
import pathlib
from typing import Iterator, Mapping, Sequence

import grpc
from openshell import ExecChunk, ExecResult, SandboxClient, SandboxError, SandboxRef, TlsConfig, WorkspaceClient

# `_proto` is underscore-private in the SDK's own naming, but it is the only
# way to build a `SandboxSpec` carrying providers/environment — the SDK's
# public surface has no non-proto spec builder, and `sandbox.py` reaches
# into the same module internally (`_default_spec`). Also used below for
# every RPC the SDK's own high-level wrappers don't cover at all (service
# exposure, provider CRUD, watch, logs) — those have no wrapper to call,
# only the raw stub (`self._client._stub`), which the SDK's own client
# object already carries.
from openshell._proto import datamodel_pb2, openshell_pb2, sandbox_pb2

from lib.openshell_clusters import (
    DEFAULT_CLUSTER, ClusterConfig, ClusterError, bearer_token, gateway_config, verify_files,
)

OPENSHELL_GATEWAY_ENDPOINT_ENV = "OPENSHELL_GATEWAY_ENDPOINT"
# mTLS material, all optional -- the real test gateway requires client-cert
# auth (confirmed directly: a plaintext/no-cert attempt gets a TLS
# "certificate required" alert), but a from-scratch OpenShellClient() had
# no way to supply any of this at all until this was found and fixed. See
# docs/LLD-port-openshell.md for what identity these paths should actually
# point to -- still an open question, unrelated to whether the mechanism
# itself works.
OPENSHELL_GATEWAY_TLS_CA_ENV = "OPENSHELL_GATEWAY_TLS_CA"
OPENSHELL_GATEWAY_TLS_CERT_ENV = "OPENSHELL_GATEWAY_TLS_CERT"
OPENSHELL_GATEWAY_TLS_KEY_ENV = "OPENSHELL_GATEWAY_TLS_KEY"
OPENSHELL_GATEWAY_BEARER_TOKEN_ENV = "OPENSHELL_GATEWAY_BEARER_TOKEN"
# `ExecStream` keeps at most this much of a run's stderr (a diagnostic tail for
# a failed run); stdout is never retained -- it is the live stream.
EXEC_STDERR_KEEP_BYTES = 65536
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_READY_TIMEOUT_SECONDS = 120.0


class OpenShellUnavailable(RuntimeError):
    """The gateway could not be reached, or an RPC failed.

    Wraps `grpc.RpcError` and `openshell.SandboxError` so callers in
    Mesh port/control code depends on one error type, not on grpc or
    openshell's own exception hierarchy.
    """


class OpenShellNotFound(OpenShellUnavailable):
    """The requested OpenShell resource does not exist on the gateway."""


def _is_not_found(exc: Exception) -> bool:
    if isinstance(exc, grpc.Call) and exc.code() == grpc.StatusCode.NOT_FOUND:
        return True
    grpc_status = getattr(exc, "grpc_status", None)
    if grpc_status == grpc.StatusCode.NOT_FOUND:
        return True
    code_attr = getattr(exc, "code", None)
    if callable(code_attr):
        try:
            if code_attr() == grpc.StatusCode.NOT_FOUND:
                return True
        except Exception:
            pass
    elif code_attr == grpc.StatusCode.NOT_FOUND:
        return True
    if isinstance(exc, SandboxError) and "not found" in str(exc).lower():
        return True
    return False


def _endpoint(explicit: str | None) -> str:
    endpoint = explicit or os.environ.get(OPENSHELL_GATEWAY_ENDPOINT_ENV)
    if not endpoint:
        raise OpenShellUnavailable(
            f"no OpenShell gateway endpoint: pass one explicitly or set {OPENSHELL_GATEWAY_ENDPOINT_ENV}"
        )
    if "://" in endpoint:
        raise OpenShellUnavailable(
            f"OpenShell gateway endpoint must be bare host:port (e.g. 10.0.0.5:17670 or [::1]:17670), "
            f"not a URL: the gRPC SDK cannot resolve a http:// or https:// scheme"
        )
    return endpoint


def _takes_workspace(function) -> bool:
    """Whether an SDK call takes the keyword-only ``workspace=`` (openshell >= 0.1).

    openshell 0.0.116 addresses an exec by sandbox *id* and has no
    ``workspace`` parameter; 0.1.x addresses it by sandbox *name* inside a
    ``workspace``. Decided from the callable's own signature so an
    autospecced or injected client is judged exactly like the real one.
    """
    try:
        return "workspace" in inspect.signature(function).parameters
    except (TypeError, ValueError):
        return False


def _exec_request_fields() -> frozenset[str]:
    """Field names of the installed ``ExecSandboxRequest`` proto (descriptor inspection)."""
    return frozenset(openshell_pb2.ExecSandboxRequest.DESCRIPTOR.fields_by_name)


class OpenShellClient:
    """Sandbox lifecycle and exec, scoped to one OpenShell workspace.

    One workspace per tenant (`pod:tenant`) — see docs/LLD-port-openshell.md
    §workspace for why. `sandbox_client` is accepted for tests: pass a
    fake that implements the same methods as `openshell.SandboxClient`. It
    is never used to fabricate success — a test double still has to raise
    to signal failure, exactly like the real one.
    """

    def __init__(
        self,
        workspace: str,
        *,
        endpoint: str | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        sandbox_client: SandboxClient | None = None,
        workspace_client: WorkspaceClient | None = None,
    ) -> None:
        if not workspace:
            raise ValueError("workspace must be a non-empty string")
        self.workspace = workspace
        self.timeout = timeout
        self._client = sandbox_client or self._gateway_client(endpoint, timeout)
        # Built lazily from `self._client` in the real case (needs its live
        # grpc channel); accepted directly here so tests can inject a fake
        # without needing a fake that also mimics `SandboxClient._channel`.
        self._workspace_client = workspace_client
        # sandbox id -> name, learned from every SandboxRef this client hands out:
        # the ids the port passes around address an exec on openshell 0.0.116,
        # the names address it on 0.1.x (see `_exec_target`).
        self._names: dict[str, str] = {}

    @staticmethod
    def _gateway_client(endpoint: str | None, timeout: float) -> SandboxClient:
        """The env-backed gateway's SDK client, under the same fail-closed rules as a registered cluster.

        Plaintext only for literal loopback; any other endpoint needs ``OPENSHELL_GATEWAY_TLS_CA`` (and the
        cert + key together for mTLS), every TLS file an absolute symlink-free regular file and the key
        private (0600). Anything less is `OpenShellUnavailable` before a channel is built."""
        try:
            config = gateway_config(DEFAULT_CLUSTER, _endpoint(endpoint), os.environ)
            verify_files(config)
        except ClusterError as exc:
            raise OpenShellUnavailable(f"OpenShell gateway cannot be used: {exc}") from exc
        tls = None
        if config.tls_ca or config.tls_cert or config.tls_key:
            tls = TlsConfig(
                ca_path=pathlib.Path(config.tls_ca) if config.tls_ca else None,
                cert_path=pathlib.Path(config.tls_cert) if config.tls_cert else None,
                key_path=pathlib.Path(config.tls_key) if config.tls_key else None,
            )
        return SandboxClient(
            config.endpoint, tls=tls, bearer_token=os.environ.get(OPENSHELL_GATEWAY_BEARER_TOKEN_ENV), timeout=timeout,
        )

    @classmethod
    def from_cluster(
        cls,
        workspace: str,
        config: ClusterConfig,
        *,
        environ: Mapping[str, str] | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> "OpenShellClient":
        """A client for one registered cluster (`lib.openshell_clusters`), refusing anything that is not safe.

        Everything is re-checked right before the channel is built, not trusted from when the cluster was
        registered: the TLS files (absolute, no symlink, regular, a private key with no group/other bits), the
        TLS policy (a non-loopback endpoint needs `tls_ca`) and the bearer-token variable (set when configured).
        Any failure is `OpenShellUnavailable`, never a downgrade to a weaker channel.
        """
        try:
            if not config.loopback and not config.tls_ca:
                raise ClusterError("invalid", "a non-loopback endpoint requires TLS (tls_ca)")
            verify_files(config)
            token = bearer_token(config, environ)
        except ClusterError as exc:
            raise OpenShellUnavailable(f"cluster {config.name!r} cannot be used: {exc}") from exc
        tls = None
        if config.tls_ca or config.tls_cert or config.tls_key:
            tls = TlsConfig(
                ca_path=pathlib.Path(config.tls_ca) if config.tls_ca else None,
                cert_path=pathlib.Path(config.tls_cert) if config.tls_cert else None,
                key_path=pathlib.Path(config.tls_key) if config.tls_key else None,
            )
        sandbox_client = SandboxClient(
            config.endpoint, tls=tls, bearer_token=token, timeout=timeout, cluster_name=config.name,
        )
        return cls(workspace, timeout=timeout, sandbox_client=sandbox_client)

    def _remember(self, ref):
        name = getattr(ref, "name", None)
        ref_id = getattr(ref, "id", None)
        if isinstance(name, str) and name and isinstance(ref_id, str) and ref_id:
            self._names[ref_id] = name
        return ref

    def _exec_target(self, sandbox_id: str, *, by_name: bool) -> str:
        """The identifier this SDK layout addresses an exec by, from the id callers hold."""
        return self._names.get(sandbox_id, sandbox_id) if by_name else sandbox_id

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "OpenShellClient":
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def ensure_workspace(self) -> None:
        """Create this client's workspace if it doesn't already exist.

        Real gateway behavior, confirmed directly: a sandbox `create()` in
        a workspace that was never explicitly created fails with
        `NOT_FOUND: workspace '<name>' not found` — there is no implicit,
        lazy workspace creation the way there might be for a namespace in
        some other systems. `create_sandbox` calls this itself, so callers
        never need to know about the two-step requirement.
        """
        if self._workspace_client is None:
            self._workspace_client = WorkspaceClient.from_sandbox_client(self._client)
        ws_client = self._workspace_client
        try:
            ws_client.get(self.workspace)
            return
        except (grpc.RpcError, SandboxError) as exc:
            if not _is_not_found(exc):
                raise OpenShellUnavailable(
                    f"ensure_workspace({self.workspace!r}) failed: {exc}"
                ) from exc
        try:
            ws_client.create(self.workspace)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(
                f"ensure_workspace({self.workspace!r}) failed: {exc}"
            ) from exc

    def create_sandbox(
        self,
        name: str,
        *,
        image: str | None = None,
        providers: Sequence[str] = (),
        environment: Mapping[str, str] | None = None,
        labels: Mapping[str, str] | None = None,
        ready_timeout: float = DEFAULT_READY_TIMEOUT_SECONDS,
        filesystem_read_only: Sequence[str] = (),
        filesystem_read_write: Sequence[str] = (),
        include_workdir: bool | None = None,
        run_as_user: str | None = None,
        run_as_group: str | None = None,
        network_allow: Mapping[str, object] | None = None,
    ) -> SandboxRef:
        """Create a sandbox named `name` in this client's workspace, and
        block until it is ready to accept `exec_sandbox`.

        Creation is asynchronous on the gateway side: a freshly created
        sandbox reports phase PROVISIONING, and calling `exec` before it
        reaches READY fails with `FAILED_PRECONDITION: sandbox is not
        ready` — observed directly against the real gateway, not assumed.
        So this method waits, the same way the SDK's own `Sandbox` context
        manager does internally, rather than handing back a ref that isn't
        actually usable yet.

        `providers` names OpenShell's own credential-bundle mechanism
        (`SandboxSpec.providers`) — unrelated to Mesh's own "provider"
        concept (a model backend selected for tmux agents). See
        docs/NAMING-openshell.md for the collision.

        The filesystem/process/network_allow parameters are a deliberately
        partial slice of the real `SandboxPolicy` — see
        docs/LLD-port-openshell.md for what's covered and what isn't.
        Omitting all of them (the default) omits `SandboxSpec.policy`
        entirely, unchanged from before this was added: the sandbox then
        discovers its policy from the image's own baked-in default, exactly
        as it always has. `network_allow` maps a rule name either to a list of
        endpoint dicts (legacy form) or to a rule dict
        ``{"endpoints": [...], "binaries": [...]}`` (where each binary entry is
        a path string or ``{"path": "..."}``, populating
        ``NetworkPolicyRule.binaries`` required by OpenShell v0.1.12+ Landlock).
        Each endpoint dict is passed through as ``NetworkEndpoint`` fields
        (`host`, `port`, `protocol`, `tls`, `allowed_ips`, ...).
        """
        self.ensure_workspace()
        try:
            spec_kwargs: dict[str, object] = {
                "environment": dict(environment or {}),
                "providers": list(providers),
            }
            if image:
                spec_kwargs["template"] = openshell_pb2.SandboxTemplate(image=image)
            policy = self._build_policy(
                filesystem_read_only=filesystem_read_only,
                filesystem_read_write=filesystem_read_write,
                include_workdir=include_workdir,
                run_as_user=run_as_user,
                run_as_group=run_as_group,
                network_allow=network_allow,
            )
            if policy is not None:
                spec_kwargs["policy"] = policy
            spec = openshell_pb2.SandboxSpec(**spec_kwargs)
            self._client.create(
                workspace=self.workspace, spec=spec, name=name, labels=labels
            )
            return self._remember(self._client.wait_ready(
                name, workspace=self.workspace, timeout_seconds=ready_timeout
            ))
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"create_sandbox({name!r}) failed: {exc}") from exc

    @staticmethod
    def _validate_clean_text(value: object, label: str, *, allow_empty: bool = False) -> str:
        if not isinstance(value, str):
            raise ValueError(f"{label} must be a string")
        if value == "":
            if allow_empty:
                return value
            raise ValueError(f"{label} must be a non-empty string")
        if not value.strip():
            raise ValueError(f"{label} must not be whitespace-only")
        if any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in value):
            raise ValueError(f"{label} must not contain control characters")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError(f"{label} must be valid UTF-8 text") from exc
        return value

    @staticmethod
    def _validate_nested_value(value: object, label: str, *, allow_empty_str: bool = False) -> None:
        if value is None:
            raise ValueError(f"{label} must not be null")
        if isinstance(value, (bytes, bytearray)):
            raise ValueError(f"{label} must be a UTF-8 string, not bytes")
        if isinstance(value, str):
            OpenShellClient._validate_clean_text(value, label, allow_empty=allow_empty_str)
            return
        if isinstance(value, Mapping):
            for sub_key, sub_val in value.items():
                clean_key = OpenShellClient._validate_clean_text(sub_key, f"{label} key")
                OpenShellClient._validate_nested_value(sub_val, f"{label}.{clean_key}")
            return
        if isinstance(value, (list, tuple)):
            for item_idx, item in enumerate(value):
                OpenShellClient._validate_nested_value(item, f"{label}[{item_idx}]")

    @staticmethod
    def _validate_endpoint(rule_name: str, idx: int, endpoint: object) -> sandbox_pb2.NetworkEndpoint:
        prefix_label = f"create_sandbox: network_allow[{rule_name!r}].endpoints[{idx}]"
        if not isinstance(endpoint, Mapping):
            raise ValueError(f"{prefix_label} must be a dict")
        for key, val in endpoint.items():
            if not isinstance(key, str) or not key:
                raise ValueError(f"{prefix_label} keys must be non-empty strings")
            field_label = f"{prefix_label}.{key}"
            if val is None:
                raise ValueError(f"{field_label} must not be null")
            if key == "port":
                if isinstance(val, bool) or not isinstance(val, int) or not (1 <= val <= 65535):
                    raise ValueError(f"{field_label} must be an integer between 1 and 65535")
            elif key == "ports":
                if not isinstance(val, (list, tuple)):
                    raise ValueError(f"{field_label} must be a list of integers between 1 and 65535")
                for p_idx, port_val in enumerate(val):
                    if isinstance(port_val, bool) or not isinstance(port_val, int) or not (1 <= port_val <= 65535):
                        raise ValueError(f"{field_label}[{p_idx}] must be an integer between 1 and 65535")
            elif key == "allowed_ips":
                if not isinstance(val, (list, tuple)):
                    raise ValueError(f"{field_label} must be a list of IP/CIDR strings")
                for ip_idx, ip_val in enumerate(val):
                    OpenShellClient._validate_clean_text(ip_val, f"{field_label}[{ip_idx}]")
            elif key == "protocol":
                OpenShellClient._validate_nested_value(val, field_label, allow_empty_str=True)
            else:
                OpenShellClient._validate_nested_value(val, field_label)
        try:
            return sandbox_pb2.NetworkEndpoint(**endpoint)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"create_sandbox: invalid network_allow[{rule_name!r}].endpoints[{idx}]: {exc}") from exc

    @staticmethod
    def _parse_network_rule(rule_name: object, rule_spec: object) -> sandbox_pb2.NetworkPolicyRule:
        rule_name = OpenShellClient._validate_clean_text(rule_name, "create_sandbox: network_allow rule name")

        has_binaries_key = False
        raw_binaries: object = None
        if isinstance(rule_spec, Mapping):
            unknown = set(rule_spec.keys()) - {"endpoints", "binaries"}
            if unknown:
                raise ValueError(
                    f"create_sandbox: network_allow[{rule_name!r}] contains unsupported keys: "
                    f"{', '.join(sorted(str(k) for k in unknown))}"
                )
            if "endpoints" not in rule_spec:
                raise ValueError(
                    f"create_sandbox: network_allow[{rule_name!r}] dict must include 'endpoints'"
                )
            raw_endpoints = rule_spec["endpoints"]
            if "binaries" in rule_spec:
                has_binaries_key = True
                raw_binaries = rule_spec["binaries"]
        elif isinstance(rule_spec, (list, tuple)):
            raw_endpoints = rule_spec
        else:
            raise ValueError(
                f"create_sandbox: network_allow[{rule_name!r}] must be a list of endpoint dicts "
                "or a dict with 'endpoints' and optional 'binaries'"
            )

        if not isinstance(raw_endpoints, (list, tuple)):
            raise ValueError(
                f"create_sandbox: network_allow[{rule_name!r}] 'endpoints' must be a list of endpoint dicts"
            )
        endpoints = [
            OpenShellClient._validate_endpoint(rule_name, idx, endpoint)
            for idx, endpoint in enumerate(raw_endpoints)
        ]

        rule_kwargs: dict[str, object] = {"name": rule_name, "endpoints": endpoints}
        if has_binaries_key:
            if not isinstance(raw_binaries, (list, tuple)):
                raise ValueError(
                    f"create_sandbox: network_allow[{rule_name!r}] 'binaries' must be a list of paths or dicts"
                )
            binary_paths: list[str] = []
            for idx, entry in enumerate(raw_binaries):
                bin_label = f"create_sandbox: network_allow[{rule_name!r}].binaries[{idx}]"
                if isinstance(entry, str):
                    path = OpenShellClient._validate_clean_text(entry, f"{bin_label} path")
                elif isinstance(entry, Mapping):
                    unknown_bin = set(entry.keys()) - {"path"}
                    if unknown_bin or "path" not in entry:
                        raise ValueError(
                            f"{bin_label} must be a path string or {{'path': '<binary-path>'}}"
                        )
                    path = OpenShellClient._validate_clean_text(entry["path"], f"{bin_label}.path")
                else:
                    raise ValueError(
                        f"{bin_label} must be a path string or {{'path': '<binary-path>'}}"
                    )
                binary_paths.append(path)

            if binary_paths:
                binary_cls = getattr(sandbox_pb2, "NetworkBinary", None)
                rule_fields = getattr(sandbox_pb2.NetworkPolicyRule.DESCRIPTOR, "fields_by_name", {})
                if binary_cls is None or "binaries" not in rule_fields:
                    raise ValueError(
                        "create_sandbox: installed openshell SDK does not support NetworkPolicyRule.binaries"
                    )
                rule_kwargs["binaries"] = [binary_cls(path=p) for p in binary_paths]

        return sandbox_pb2.NetworkPolicyRule(**rule_kwargs)

    @staticmethod
    def _build_policy(
        *,
        filesystem_read_only: Sequence[str],
        filesystem_read_write: Sequence[str],
        include_workdir: bool | None,
        run_as_user: str | None,
        run_as_group: str | None,
        network_allow: Mapping[str, object] | None,
    ) -> sandbox_pb2.SandboxPolicy | None:
        """Build a `SandboxPolicy` only from whatever the caller actually
        supplied — never set `policy` at all if nothing was, so a sandbox
        created without any of these keeps discovering the image's own
        baked-in default exactly as before.

        Confirmed directly against the live gateway: setting `policy` at
        all replaces the ENTIRE baked-in default, including whatever
        network access it implicitly grants — `run_as_user="sandbox"`
        alone (no `network_allow`) creates a sandbox that immediately
        exits (`ContainerExited`, seen only via the raw
        `SandboxCondition`, not surfaced as a creation-time error at all),
        while the identical policy plus one valid `network_allow` rule
        creates and reaches READY normally. So `filesystem`/`run_as_user`/
        `run_as_group` without `network_allow` fails silently at the
        gateway, past what this wrapper can catch as a clean error — this
        raises `ValueError` up front instead, before ever calling the
        gateway, rather than let a caller hit that opaquely later.
        """
        if network_allow is not None and not isinstance(network_allow, Mapping):
            raise ValueError(
                "create_sandbox: network_allow must be a mapping of rule names to endpoint lists or rule dicts"
            )
        has_filesystem = bool(filesystem_read_only) or bool(filesystem_read_write) or include_workdir is not None
        has_process = run_as_user is not None or run_as_group is not None
        has_network = bool(network_allow)
        if not (has_filesystem or has_process or has_network):
            return None
        if (has_filesystem or has_process) and not has_network:
            raise ValueError(
                "create_sandbox: setting a filesystem or process policy without network_allow "
                "replaces the sandbox's baked-in default network policy with nothing, which "
                "causes the sandbox's container to exit immediately on creation (confirmed "
                "directly against the live gateway) -- pass network_allow explicitly, even if "
                "it only re-grants what the default already allowed"
            )

        policy_kwargs: dict[str, object] = {}
        if has_filesystem:
            policy_kwargs["filesystem"] = sandbox_pb2.FilesystemPolicy(
                include_workdir=include_workdir if include_workdir is not None else True,
                read_only=list(filesystem_read_only),
                read_write=list(filesystem_read_write),
            )
        if has_process:
            policy_kwargs["process"] = sandbox_pb2.ProcessPolicy(
                run_as_user=run_as_user or "", run_as_group=run_as_group or ""
            )
        if has_network:
            policy_kwargs["network_policies"] = {
                rule_name: OpenShellClient._parse_network_rule(rule_name, rule_spec)
                for rule_name, rule_spec in network_allow.items()
            }
        return sandbox_pb2.SandboxPolicy(**policy_kwargs)

    def get_sandbox(self, name: str) -> SandboxRef:
        try:
            return self._remember(self._client.get(name, workspace=self.workspace))
        except (grpc.RpcError, SandboxError) as exc:
            if _is_not_found(exc):
                raise OpenShellNotFound(f"get_sandbox({name!r}) not found: {exc}") from exc
            raise OpenShellUnavailable(f"get_sandbox({name!r}) failed: {exc}") from exc

    def list_sandboxes(
        self,
        *,
        limit: int = 100,
        offset: int = 0,
        label_selector: str | None = None,
    ) -> list[SandboxRef]:
        """List sandboxes in this client's workspace.

        The 0.1.x SDK's ``list`` is a ``Pager`` that yields ``Page(items=[SandboxRef...], next_page_token)``
        objects, not refs: every page is flattened (older SDKs and test fakes yield refs directly). A workspace
        that does not exist yet (nothing was ever created in it) holds zero sandboxes; it is not an outage.
        """
        try:
            try:
                result = self._client.list(
                    workspace=self.workspace, page_size=limit, label_selector=label_selector
                )
            except TypeError:
                result = self._client.list(
                    workspace=self.workspace, limit=limit, offset=offset, label_selector=label_selector
                )
            refs = []
            for entry in result:
                items = getattr(entry, "items", None)
                if isinstance(items, (list, tuple)) and hasattr(entry, "next_page_token"):
                    refs.extend(items)
                else:
                    refs.append(entry)
            return [self._remember(ref) for ref in refs]
        except (grpc.RpcError, SandboxError) as exc:
            if _is_not_found(exc):
                return []
            raise OpenShellUnavailable(f"list_sandboxes() failed: {exc}") from exc

    def stop_sandbox(self, name: str) -> SandboxRef:
        """Stop a sandbox without deleting it — its filesystem survives a
        later `start_sandbox`, unlike `delete_sandbox`. Real lifecycle
        counterpart for `PauseAgent` (Mesh control), which currently has
        no openshell-side implementation.
        """
        try:
            return self._client.stop(name, workspace=self.workspace)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"stop_sandbox({name!r}) failed: {exc}") from exc

    def start_sandbox(self, name: str, *, ready_timeout: float = DEFAULT_READY_TIMEOUT_SECONDS) -> SandboxRef:
        """Resume a previously stopped sandbox. Real counterpart for
        `ResumeAgent`.
        """
        try:
            self._client.start(name, workspace=self.workspace)
            return self._remember(
                self._client.wait_ready(name, workspace=self.workspace, timeout_seconds=ready_timeout)
            )
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"start_sandbox({name!r}) failed: {exc}") from exc

    def delete_sandbox(self, name: str) -> bool:
        try:
            return self._client.delete(name, workspace=self.workspace)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"delete_sandbox({name!r}) failed: {exc}") from exc

    def exec_sandbox(
        self,
        sandbox_id: str,
        command: Sequence[str],
        *,
        stdin: bytes | None = None,
        env: Mapping[str, str] | None = None,
        timeout_seconds: int | None = None,
    ) -> ExecResult:
        """Run one command to completion inside a running sandbox.

        This is a one-shot process spawn, not an attach to an already
        running interactive process — there is no tmux-style "paste into a
        live pane" equivalent in the OpenShell RPC surface. Each delivery
        is its own invocation; per-CLI headless/resume flags carry
        conversation continuity instead (docs/LLD-port-openshell.md).
        """
        # Both SDK layouts: 0.0.116 execs by sandbox id with no workspace, 0.1.x
        # by sandbox name with a required keyword-only `workspace=`.
        by_name = _takes_workspace(self._client.exec)
        kwargs: dict[str, object] = {"env": env, "stdin": stdin, "timeout_seconds": timeout_seconds}
        if by_name:
            kwargs["workspace"] = self.workspace
        try:
            return self._client.exec(self._exec_target(sandbox_id, by_name=by_name), command, **kwargs)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"exec_sandbox({sandbox_id!r}) failed: {exc}") from exc

    def exec_sandbox_stream(
        self,
        sandbox_id: str,
        command: Sequence[str],
        *,
        stdin: bytes | None = None,
        env: Mapping[str, str] | None = None,
        timeout_seconds: int | None = None,
    ) -> "ExecStream":
        """Open the gateway's server-streaming ``ExecSandbox`` RPC and return its handle.

        The RPC is natively streaming (``unary_stream``): the gateway sends
        ``stdout`` / ``stderr`` events as the process produces them and one
        final ``exit`` event. ``exec_sandbox`` hides that behind the SDK's
        buffered ``exec``; this goes to the raw stub (``self._client._stub``)
        instead so the caller keeps the grpc call object and can ``cancel()``
        it from another thread -- the SDK's own ``exec_stream`` generator
        cannot be interrupted while it is blocked on the next event.

        Unlike the SDK's ``exec_stream`` the call is not pinned to the owner
        replica (``x-openshell-replica``); the SDK documents that a live
        non-owner replica relays the call, so routing is an optimisation only.
        Both SDK layouts are supported (see `_exec_request_fields`). The
        submission itself is eager: the RPC is already started on return, so a
        failure to open it is raised here, not at first iteration.
        """
        if not command:
            raise ValueError("command must not be empty")
        # The request shape is decided from the installed proto descriptor:
        # 0.0.116 has `sandbox_id` + `timeout_seconds`; 0.1.x has a
        # `workspace_scope` selector, the sandbox *name* in `sandbox`, and an
        # `execution_timeout` duration.
        fields = _exec_request_fields()
        deadline = self.timeout
        if timeout_seconds:
            deadline = max(deadline, timeout_seconds + 10)
        if "workspace_scope" in fields:
            request = openshell_pb2.ExecSandboxRequest(
                workspace_scope=datamodel_pb2.WorkspaceSelector(workspace=self.workspace),
                sandbox=self._exec_target(sandbox_id, by_name=True),
                command=list(command),
                environment=dict(env or {}),
                stdin=stdin or b"",
            )
            if timeout_seconds:
                request.execution_timeout.seconds = timeout_seconds
        else:
            request = openshell_pb2.ExecSandboxRequest(
                sandbox_id=sandbox_id,
                command=list(command),
                environment=dict(env or {}),
                timeout_seconds=timeout_seconds or 0,
                stdin=stdin or b"",
            )
        try:
            call = self._client._stub.ExecSandbox(request, timeout=deadline)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"exec_sandbox_stream({sandbox_id!r}) failed: {exc}") from exc
        return ExecStream(call, sandbox_id)

    # -- Service exposure -------------------------------------------------
    # No high-level SDK wrapper exists for any of these; the SDK only ships
    # convenience methods for the sandbox/workspace lifecycle and exec. All
    # four go through the raw stub the SDK's own SandboxClient already
    # holds (`self._client._stub`) building the proto request directly, the
    # same way `create_sandbox` already has to for `SandboxSpec`.

    def expose_service(
        self, sandbox_name: str, service_name: str, target_port: int, *, domain: bool = False
    ) -> str:
        """Expose a port inside a sandbox as a reachable service; returns its URL."""
        try:
            response = self._client._stub.ExposeService(
                openshell_pb2.ExposeServiceRequest(
                    sandbox=sandbox_name, service=service_name, target_port=target_port,
                    domain=domain, workspace=self.workspace,
                ),
                timeout=self.timeout,
            )
            return response.url
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"expose_service({sandbox_name!r}, {service_name!r}) failed: {exc}") from exc

    def get_service(self, sandbox_name: str, service_name: str) -> str:
        try:
            response = self._client._stub.GetService(
                openshell_pb2.GetServiceRequest(sandbox=sandbox_name, service=service_name, workspace=self.workspace),
                timeout=self.timeout,
            )
            return response.url
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"get_service({sandbox_name!r}, {service_name!r}) failed: {exc}") from exc

    def list_services(self, sandbox_name: str, *, limit: int = 100, offset: int = 0) -> list[str]:
        try:
            response = self._client._stub.ListServices(
                openshell_pb2.ListServicesRequest(
                    sandbox=sandbox_name, limit=limit, offset=offset, workspace=self.workspace
                ),
                timeout=self.timeout,
            )
            return [item.url for item in response.services]
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"list_services({sandbox_name!r}) failed: {exc}") from exc

    def delete_service(self, sandbox_name: str, service_name: str) -> bool:
        try:
            response = self._client._stub.DeleteService(
                openshell_pb2.DeleteServiceRequest(
                    sandbox=sandbox_name, service=service_name, workspace=self.workspace
                ),
                timeout=self.timeout,
            )
            return response.deleted
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"delete_service({sandbox_name!r}, {service_name!r}) failed: {exc}") from exc

    # -- Provider CRUD ------------------------------------------------------
    # This is OpenShell's own "provider" (named credential bundle) concept
    # (see docs/NAMING-openshell.md) — always call it "openshell provider"
    # in code/docs to avoid colliding with Mesh's unrelated model-backend
    # "provider". `create_sandbox`'s `providers` parameter only *references*
    # a provider that must already exist; these methods are what actually
    # define/manage one.

    def create_provider(
        self,
        name: str,
        provider_type: str,
        *,
        credentials: Mapping[str, str] | None = None,
        config: Mapping[str, str] | None = None,
    ) -> None:
        """Define a named openshell provider (e.g. type "claude-code").

        `credentials` values are real secret material — see this ticket's
        standing rule on not moving credentials without asking first.
        """
        try:
            provider = datamodel_pb2.Provider(
                metadata=datamodel_pb2.ObjectMeta(name=name),
                type=provider_type,
                credentials=dict(credentials or {}),
                config=dict(config or {}),
            )
            self._client._stub.CreateProvider(
                openshell_pb2.CreateProviderRequest(provider=provider, workspace=self.workspace),
                timeout=self.timeout,
            )
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"create_provider({name!r}) failed: {exc}") from exc

    def list_providers(self) -> list:
        try:
            response = self._client._stub.ListProviders(
                openshell_pb2.ListProvidersRequest(workspace=self.workspace),
                timeout=self.timeout,
            )
            return list(response.providers)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"list_providers() failed: {exc}") from exc

    def delete_provider(self, name: str) -> bool:
        try:
            response = self._client._stub.DeleteProvider(
                openshell_pb2.DeleteProviderRequest(name=name, workspace=self.workspace),
                timeout=self.timeout,
            )
            return response.deleted
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"delete_provider({name!r}) failed: {exc}") from exc

    def attach_sandbox_provider(self, sandbox_name: str, provider_name: str) -> bool:
        """Attach a provider to an already-running sandbox, without recreating it."""
        try:
            response = self._client._stub.AttachSandboxProvider(
                openshell_pb2.AttachSandboxProviderRequest(
                    sandbox_name=sandbox_name, provider_name=provider_name, workspace=self.workspace
                ),
                timeout=self.timeout,
            )
            return response.attached
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(
                f"attach_sandbox_provider({sandbox_name!r}, {provider_name!r}) failed: {exc}"
            ) from exc

    def detach_sandbox_provider(self, sandbox_name: str, provider_name: str) -> bool:
        try:
            response = self._client._stub.DetachSandboxProvider(
                openshell_pb2.DetachSandboxProviderRequest(
                    sandbox_name=sandbox_name, provider_name=provider_name, workspace=self.workspace
                ),
                timeout=self.timeout,
            )
            return response.detached
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(
                f"detach_sandbox_provider({sandbox_name!r}, {provider_name!r}) failed: {exc}"
            ) from exc

    def list_sandbox_providers(self, sandbox_name: str) -> list:
        try:
            response = self._client._stub.ListSandboxProviders(
                openshell_pb2.ListSandboxProvidersRequest(sandbox_name=sandbox_name, workspace=self.workspace),
                timeout=self.timeout,
            )
            return list(response.providers)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"list_sandbox_providers({sandbox_name!r}) failed: {exc}") from exc

    # -- Observability ------------------------------------------------------

    def get_sandbox_logs(
        self, sandbox_id: str, *, lines: int = 100, since_ms: int = 0, min_level: str = ""
    ) -> list:
        try:
            response = self._client._stub.GetSandboxLogs(
                openshell_pb2.GetSandboxLogsRequest(
                    sandbox_id=sandbox_id, lines=lines, since_ms=since_ms, min_level=min_level,
                    workspace=self.workspace,
                ),
                timeout=self.timeout,
            )
            return list(response.logs)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"get_sandbox_logs({sandbox_id!r}) failed: {exc}") from exc

    def watch_sandbox(
        self,
        sandbox_id: str,
        *,
        follow_status: bool = True,
        follow_logs: bool = False,
        follow_events: bool = False,
        stop_on_terminal: bool = True,
    ) -> Iterator:
        """Stream real-time status/log/event updates for a sandbox.

        A generator: iterate it to receive `SandboxStreamEvent`s as they
        arrive, instead of polling `get_sandbox`/`get_sandbox_logs`. Unlike
        every other method here, this does not eagerly perform the RPC —
        it's lazy, only starting the stream once iteration begins, since a
        caller may want to hold the object before committing to consume it.
        """
        try:
            stream = self._client._stub.WatchSandbox(
                openshell_pb2.WatchSandboxRequest(
                    id=sandbox_id, follow_status=follow_status, follow_logs=follow_logs,
                    follow_events=follow_events, stop_on_terminal=stop_on_terminal,
                ),
                timeout=self.timeout,
            )
            yield from stream
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"watch_sandbox({sandbox_id!r}) failed: {exc}") from exc


class ExecStream:
    """An in-flight ``ExecSandbox`` call: iterate for output, ``cancel()`` to abort.

    Iteration yields ``ExecChunk`` (``stream`` is ``"stdout"`` or ``"stderr"``)
    as the gateway delivers them and then exactly one ``ExecResult`` carrying
    the exit code. Empty chunks are dropped. Memory is bounded: stdout is NOT retained (the result's
    ``stdout`` is empty -- the chunks were the stream) and only the first
    ``EXEC_STDERR_KEEP_BYTES`` of stderr are kept in the result. A transport
    failure, a stream that ends without an ``exit`` event, and a malformed
    stream (a second ``exit`` record, or any event after the first) raise
    ``OpenShellUnavailable``: the process may still have run, so callers must
    treat that as an unresolved outcome. ``cancel()`` is thread-safe and aborts
    the RPC; what the gateway then does to the sandbox process is the gateway's
    business -- this class makes no claim that the remote process is signalled.
    """

    def __init__(self, call, sandbox_id: str = "") -> None:
        self._call = call
        self._sandbox_id = sandbox_id

    def cancel(self) -> None:
        try:
            self._call.cancel()
        except Exception:  # cancelling an already-finished call is not an error
            pass

    def __iter__(self) -> Iterator[ExecChunk | ExecResult]:
        stderr: list[bytes] = []
        stderr_kept = 0
        exit_code: int | None = None
        try:
            for event in self._call:
                if exit_code is not None:  # ANY event after the exit record, payload-less included
                    self.cancel()
                    raise OpenShellUnavailable(
                        f"exec_sandbox_stream({self._sandbox_id!r}) sent a record after its exit record"
                    )
                payload = event.WhichOneof("payload")
                if payload == "stdout":
                    data = bytes(event.stdout.data)
                    if data:  # an empty chunk carries nothing: never retained, never enqueued
                        yield ExecChunk(stream="stdout", data=data)
                elif payload == "stderr":
                    data = bytes(event.stderr.data)
                    if data:
                        if stderr_kept < EXEC_STDERR_KEEP_BYTES:
                            stderr.append(data[: EXEC_STDERR_KEEP_BYTES - stderr_kept])
                            stderr_kept += len(data)
                        yield ExecChunk(stream="stderr", data=data)
                elif payload == "exit":
                    exit_code = int(event.exit.exit_code)
        except (grpc.RpcError, SandboxError) as exc:
            raise OpenShellUnavailable(f"exec_sandbox_stream({self._sandbox_id!r}) failed: {exc}") from exc
        if exit_code is None:
            raise OpenShellUnavailable(
                f"exec_sandbox_stream({self._sandbox_id!r}) ended without an exit event"
            )
        yield ExecResult(
            exit_code=exit_code,
            stdout="",
            stderr=b"".join(stderr).decode("utf-8", errors="replace"),
        )
