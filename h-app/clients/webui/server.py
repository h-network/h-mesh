"""Zero-dependency static server (+ optional same-origin /api reverse proxy) for the H-MESH Web UI SPA.

Usage:
    python -m clients.webui.server --bind 127.0.0.1 --port 8090
    python -m clients.webui.server --bind 127.0.0.1 --port 8090 --api http://127.0.0.1:8080

Security:
- Serves ONLY allowlisted static asset extensions inside `h-app/clients/webui/`.
- Blocks path traversal (`..`), hidden files, and `.py` / `.md` source files.
- Emits strict CSP, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`,
  and `X-Frame-Options: DENY` headers.
- Never stores or injects API tokens server-side: when `--api` is configured,
  `/api/*` forwards the caller's own `Authorization` header cleanly and streams
  SSE (`text/event-stream`) responses without buffering.
"""

from __future__ import annotations

import argparse
import http.client
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

STATIC_ROOT = Path(__file__).resolve().parent

MIME_TYPES: dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".json": "application/json; charset=utf-8",
}

CSP_HEADER = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self'; "
    "img-src 'self' data:; "
    "connect-src 'self' http: https:; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "frame-ancestors 'none'"
)

_PROXY_REQUEST_HEADERS = (
    "Authorization",
    "Accept",
    "Content-Type",
    "Last-Event-ID",
)


def _validate_api_url(api_url: str | None) -> tuple[str, str, int, str] | None:
    if not api_url:
        return None
    parsed = urlsplit(api_url.strip().rstrip("/"))
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError(f"invalid --api URL (must be http:// or https://): {api_url!r}")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    base_path = parsed.path.rstrip("/")
    return parsed.scheme, parsed.hostname, port, base_path


def _resolve_static_path(raw_path: str) -> tuple[int, Path | None]:
    """Resolve a request path under STATIC_ROOT or return an error status."""
    decoded = unquote(raw_path)
    if "\x00" in decoded or "\\" in decoded:
        return 403, None
    rel = decoded.lstrip("/")
    if not rel:
        rel = "index.html"
    parts = rel.split("/")
    for part in parts:
        if not part or part in (".", "..") or part.startswith("."):
            return 403, None
    candidate = STATIC_ROOT.joinpath(*parts)
    if candidate.is_symlink():
        return 403, None
    try:
        resolved = candidate.resolve(strict=False)
        resolved.relative_to(STATIC_ROOT)
    except (OSError, ValueError):
        return 403, None
    if resolved.suffix.lower() not in MIME_TYPES:
        return 403, None
    if not resolved.is_file():
        return 404, None
    return 200, resolved


class WebUIRequestHandler(BaseHTTPRequestHandler):
    api_target: tuple[str, str, int, str] | None = None

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def _send_security_headers(self, *, include_csp: bool = True) -> None:
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        if include_csp:
            self.send_header("Content-Security-Policy", CSP_HEADER)

    def _send_json_error(self, status_code: int, detail: str) -> None:
        body = json.dumps({"detail": detail}).encode("utf-8")
        self.send_response(status_code)
        self._send_security_headers(include_csp=False)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _is_api_route(self, path: str) -> bool:
        return path == "/api" or path.startswith("/api/")

    def _proxy_api(self, method: str) -> None:
        if self.api_target is None:
            self._send_json_error(404, "API proxy not configured")
            return

        parsed = urlsplit(self.path)
        decoded = unquote(parsed.path)
        if "\x00" in decoded or "\\" in decoded:
            self._send_json_error(403, "invalid proxy path")
            return
        rest = decoded[len("/api") :] or "/"
        if any(seg == ".." for seg in rest.split("/")):
            self._send_json_error(403, "invalid proxy path")
            return

        scheme, host, port, base_path = self.api_target
        upstream_path = f"{base_path}{rest}"
        if parsed.query:
            upstream_path = f"{upstream_path}?{parsed.query}"

        headers: dict[str, str] = {}
        for name in _PROXY_REQUEST_HEADERS:
            val = self.headers.get(name)
            if val is not None:
                headers[name] = val

        body: bytes | None = None
        if method in ("POST", "PUT", "PATCH"):
            length_raw = self.headers.get("Content-Length")
            if length_raw is not None:
                try:
                    length = int(length_raw)
                except ValueError:
                    self._send_json_error(400, "invalid Content-Length")
                    return
                if length < 0 or length > 16 * 1024 * 1024:
                    self._send_json_error(413, "request body too large")
                    return
                body = self.rfile.read(length) if length else b""

        conn_cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
        conn = conn_cls(host, port, timeout=60)
        headers_sent = False
        try:
            conn.request(method, upstream_path, body=body, headers=headers)
            resp = conn.getresponse()
            content_type = resp.getheader("Content-Type", "application/octet-stream")
            is_sse = "text/event-stream" in content_type.lower()

            self.send_response(resp.status, resp.reason)
            headers_sent = True
            self._send_security_headers(include_csp=False)
            self.send_header("Content-Type", content_type)
            cache_ctrl = resp.getheader("Cache-Control")
            if cache_ctrl:
                self.send_header("Cache-Control", cache_ctrl)
            if is_sse:
                self.send_header("Connection", "close")
                self.end_headers()
                while True:
                    chunk = resp.read1(4096) if hasattr(resp, "read1") else resp.read(1024)
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    self.wfile.flush()
            else:
                payload = resp.read()
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                if method != "HEAD":
                    self.wfile.write(payload)
        except (OSError, http.client.HTTPException) as exc:
            if not headers_sent:
                self._send_json_error(502, f"upstream API error: {exc}")
        finally:
            conn.close()

    def _serve_static(self, *, head_only: bool = False) -> None:
        parsed = urlsplit(self.path)
        if self._is_api_route(parsed.path):
            self._proxy_api("HEAD" if head_only else "GET")
            return
        status_code, resolved = _resolve_static_path(parsed.path)
        if status_code != 200 or resolved is None:
            self._send_json_error(status_code, "forbidden" if status_code == 403 else "not found")
            return
        data = resolved.read_bytes()
        mime = MIME_TYPES[resolved.suffix.lower()]
        self.send_response(200)
        self._send_security_headers(include_csp=True)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        if not head_only:
            self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802
        self._serve_static(head_only=False)

    def do_HEAD(self) -> None:  # noqa: N802
        self._serve_static(head_only=True)

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlsplit(self.path)
        if self._is_api_route(parsed.path):
            self._proxy_api("POST")
            return
        self._send_json_error(405, "method not allowed")

    def do_DELETE(self) -> None:  # noqa: N802
        parsed = urlsplit(self.path)
        if self._is_api_route(parsed.path):
            self._proxy_api("DELETE")
            return
        self._send_json_error(405, "method not allowed")


def create_server(
    bind: str = "127.0.0.1",
    port: int = 8090,
    *,
    api_url: str | None = None,
) -> ThreadingHTTPServer:
    target = _validate_api_url(api_url)

    class _BoundHandler(WebUIRequestHandler):
        api_target = target

    return ThreadingHTTPServer((bind, port), _BoundHandler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m clients.webui.server",
        description="Serve the decoupled H-MESH Web UI SPA (optionally proxying /api/*).",
    )
    parser.add_argument("--bind", default="127.0.0.1", help="Bind address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8090, help="Listen port (default: 8090)")
    parser.add_argument(
        "--api",
        default=None,
        help="Optional h-mesh API base URL to reverse-proxy at /api/* (e.g. http://127.0.0.1:8080)",
    )
    args = parser.parse_args(argv)
    try:
        server = create_server(args.bind, args.port, api_url=args.api)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    host, actual_port = server.server_address[:2]
    proxy_note = f" (proxying /api/* -> {args.api.rstrip('/')})" if args.api else ""
    print(f"H-MESH Web UI listening on http://{host}:{actual_port}{proxy_note}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
