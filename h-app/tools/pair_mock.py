"""A disposable loopback HTTPS fixture for the QR pairing client (h-ui), standing in for an h-mesh office.

    python h-app/tools/pair_mock.py [--scenario ok|expired|used|throttled] [--port 0]

It generates a throwaway self-signed certificate (the ``openssl`` CLI, loopback SAN), prints the QR v1 JSON
a client scans (``{"v":1,"url","cert_sha256","code"}``, no ``backend`` key), and serves, with the exact wire
of ``docs/pairing.md``:

* ``POST /api/v1/pair`` -- ``ok``: the printed code pairs once (``201``), then answers ``410 code_spent``;
  ``expired`` and ``used``: every code answers ``410 code_spent``; ``throttled``: ``429 pairing_throttled``.
  A wrong code is ``401 invalid_code``; a malformed request ``400 invalid_request``.
* ``GET /capabilities`` -- authenticated with the token the pairing returned: the real
  ``capabilities_response`` of a paired device (``backend: "mesh"``, ``api_version: "2.0"``, ``office``,
  ``instance_id``, ``session_scope: "target"``, ``caller``, ``grants``, ``limits``).
* ``GET /health``.

Nothing is stored beyond this process, and nothing here talks to Redis or an office. The request logic is the
pure function :func:`handle_request`, which ``tests/ci/test_device_pairing.py`` drives directly.
"""
from __future__ import annotations

import argparse
import json
import secrets
import ssl
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib.device_pairing import (  # noqa: E402  (after the path tweak above)
    MAX_BODY_BYTES,
    PAIR_PATH,
    PairingError,
    build_qr_payload,
    group_code,
    leaf_cert_sha256,
    new_code,
    normalize_code,
    parse_pair_request,
    validate_device_name,
)
from modules.api import capabilities, server  # noqa: E402

SCENARIOS = ("ok", "expired", "used", "throttled")


class MockState:
    """What the fixture knows: the scenario, the one live code and the tokens it has issued."""

    def __init__(self, scenario: str = "ok", code: str | None = None) -> None:
        if scenario not in SCENARIOS:
            raise ValueError(f"scenario must be one of {', '.join(SCENARIOS)}")
        self.scenario = scenario
        self.code = code or new_code()
        self.spent = scenario != "ok"
        self.tokens: dict[str, dict[str, str]] = {}
        self.lock = threading.Lock()


def _json(status: int, body: object, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
    merged = {"Content-Type": "application/json", "Cache-Control": "no-store", **(headers or {})}
    return status, merged, json.dumps(body, separators=(",", ":")).encode("utf-8")


def _pair(state: MockState, content_type: str | None, body: bytes) -> tuple[int, dict[str, str], bytes]:
    try:
        code, name = parse_pair_request(content_type, body)
        entered = normalize_code(code)
        if entered is None:
            raise PairingError(400, "invalid_request", "code must be 10 characters (letters and digits, optionally XXXXX-XXXXX)")
        device_name = validate_device_name(name)
        with state.lock:
            if state.scenario == "throttled":
                raise PairingError(429, "pairing_throttled", "too many wrong codes; try again later")
            if entered != state.code:
                raise PairingError(401, "invalid_code", "that code is not valid")
            if state.spent:
                raise PairingError(410, "code_spent", "that code has already been used, replaced or has expired")
            state.spent = True
            device_id, token = secrets.token_hex(8), secrets.token_urlsafe(32)
            state.tokens[token] = {"device_id": device_id, "name": device_name}
    except PairingError as exc:
        return _json(exc.status, exc.body())
    return _json(201, {"device_id": device_id, "name": device_name, "token": token})


def handle_request(
    state: MockState, method: str, path: str, headers: dict[str, str], body: bytes,
) -> tuple[int, dict[str, str], bytes]:
    """``(status, headers, body)`` for one request; `headers` has lowercase names."""
    if method == "POST" and path == PAIR_PATH:
        return _pair(state, headers.get("content-type"), body)
    if method == "GET" and path == "/health":
        return _json(200, {"status": "ok"})
    if method == "GET" and path == "/capabilities":
        scheme, _, token = headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or token.strip() not in state.tokens:
            return _json(401, {"detail": "Unauthorized"})
        # The real builder, as a paired device sees it: the same keys a client decodes from a mesh office.
        return _json(200, capabilities.capabilities_response(
            pod="mock", tenant="office", coop=None, participant=None, kinds=list(capabilities.DEVICE_KINDS), device=True,
            prompt_bytes=server.AGUI_MAX_PROMPT_BYTES, envelope_bytes=server.DEFAULT_ENVELOPE_MAX_BYTES,
            attachment_bytes=server.ATTACHMENT_MAX_BYTES, document_bytes=server.ATTACHMENT_MAX_BYTES,
        ))
    return _json(404, {"detail": "Not Found"})


def make_certificate(directory: Path) -> tuple[Path, Path]:
    """A throwaway self-signed certificate and key for 127.0.0.1 / localhost (needs the openssl CLI)."""
    cert, key = directory / "mock-cert.pem", directory / "mock-key.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
         "-keyout", str(key), "-out", str(cert), "-days", "2", "-subj", "/CN=h-mesh pair mock",
         "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"],
        check=True, capture_output=True,
    )
    return cert, key


def make_server(state: MockState, cert: Path, key: Path, host: str = "127.0.0.1", port: int = 0) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def _serve(self) -> None:
            length = self.headers.get("content-length")
            body = b""
            if length and length.isdigit():
                body = self.rfile.read(min(int(length), MAX_BODY_BYTES + 1))
            headers = {name.lower(): value for name, value in self.headers.items()}
            status, out_headers, payload = handle_request(state, self.command, self.path, headers, body)
            self.send_response(status)
            for name, value in out_headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST = _serve

        def log_message(self, *_args: object) -> None:  # quiet: a fixture
            pass

    server = ThreadingHTTPServer((host, port), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(str(cert), str(key))
    server.socket = context.wrap_socket(server.socket, server_side=True)
    return server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--scenario", choices=SCENARIOS, default="ok")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0, help="0 picks a free port")
    args = parser.parse_args(argv)
    with tempfile.TemporaryDirectory(prefix="pair-mock-") as directory:
        cert, key = make_certificate(Path(directory))
        state = MockState(args.scenario)
        server = make_server(state, cert, key, args.host, args.port)
        url = f"https://{args.host}:{server.server_address[1]}"
        print(build_qr_payload(url, leaf_cert_sha256(cert), state.code), flush=True)
        print(f"manual code: {group_code(state.code)}   scenario: {args.scenario}", file=sys.stderr, flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
