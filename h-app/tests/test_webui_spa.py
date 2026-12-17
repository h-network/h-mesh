"""Tests for the decoupled headless-native Web UI SPA (h-app/clients/webui/)."""

from __future__ import annotations

import base64
import http.client
import json
import re
import shutil
import subprocess
import sys
import tempfile
import threading
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from clients.webui.server import CSP_HEADER, STATIC_ROOT, create_server

WEBUI_DIR = H_APP / "clients" / "webui"

EXPECTED_FILES = (
    "__init__.py",
    "README.md",
    "index.html",
    "styles.css",
    "api.js",
    "markdown.js",
    "session.js",
    "app.js",
    "server.py",
    "ui/dom.js",
    "ui/sidebar.js",
    "ui/chat.js",
    "ui/feed.js",
    "ui/board.js",
    "ui/alerts.js",
    "ui/modals.js",
)


class _StrictHtmlAuditor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.inline_event_attrs: list[tuple[str, str]] = []
        self.style_tags = 0
        self.style_attrs = 0
        self.scripts: list[dict[str, str | None]] = []
        self.stylesheets: list[str] = []
        self._in_script = False
        self._script_buf: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        for name, _ in attrs:
            if name.lower().startswith("on"):
                self.inline_event_attrs.append((tag, name))
            if name.lower() == "style":
                self.style_attrs += 1
        if tag.lower() == "style":
            self.style_tags += 1
        if tag.lower() == "link" and attr_map.get("rel") == "stylesheet" and attr_map.get("href"):
            self.stylesheets.append(attr_map["href"])
        if tag.lower() == "script":
            self._in_script = True
            self._script_buf = []
            self.scripts.append({"type": attr_map.get("type"), "src": attr_map.get("src"), "body": ""})

    def handle_data(self, data: str) -> None:
        if self._in_script:
            self._script_buf.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "script" and self._in_script:
            self.scripts[-1]["body"] = "".join(self._script_buf)
            self._in_script = False
            self._script_buf = []


def _start_server(server: ThreadingHTTPServer) -> tuple[str, int, threading.Thread]:
    host, port = server.server_address[:2]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return host, port, thread


def _http_request(
    host: str,
    port: int,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection(host, port, timeout=10)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        raw = resp.read()
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_headers, raw
    finally:
        conn.close()


def test_webui_static_assets_exist_and_html_is_csp_strict():
    for rel in EXPECTED_FILES:
        path = WEBUI_DIR / rel
        assert path.is_file(), f"missing expected Web UI asset: {rel}"

    html = (WEBUI_DIR / "index.html").read_text(encoding="utf-8")
    auditor = _StrictHtmlAuditor()
    auditor.feed(html)

    assert auditor.inline_event_attrs == [], f"inline event handlers forbidden: {auditor.inline_event_attrs}"
    assert auditor.style_tags == 0, "inline <style> tags forbidden under strict CSP"
    assert auditor.style_attrs == 0, "inline style= attributes forbidden"
    assert auditor.stylesheets == ["./styles.css"]
    assert len(auditor.scripts) == 1
    assert auditor.scripts[0]["type"] == "module"
    assert auditor.scripts[0]["src"] == "./app.js"
    assert not (auditor.scripts[0]["body"] or "").strip(), "inline <script> body forbidden"


def test_all_es_module_imports_resolve_and_have_no_disallowed_patterns():
    js_files = sorted(WEBUI_DIR.rglob("*.js"))
    assert len(js_files) >= 10
    import_re = re.compile(r"""^\s*import\s+[\s\S]*?\s+from\s+["']([^"']+)["'];?""", re.MULTILINE)
    node_bin = shutil.which("node")

    for js_file in js_files:
        text = js_file.read_text(encoding="utf-8")
        rel_name = js_file.relative_to(WEBUI_DIR).as_posix()

        # Verify every ES module import resolves cleanly within clients/webui/
        for spec in import_re.findall(text):
            assert spec.startswith("./") or spec.startswith("../"), (
                f"non-relative import {spec!r} in {rel_name}"
            )
            target = (js_file.parent / spec).resolve()
            assert target.is_file(), f"broken import {spec!r} in {rel_name} -> {target}"
            target.relative_to(WEBUI_DIR.resolve())

        # Security and decoupling invariants
        assert "eval(" not in text, f"eval() forbidden in {rel_name}"
        assert "new Function(" not in text, f"new Function() forbidden in {rel_name}"
        assert "EventSource(" not in text, f"EventSource() forbidden (use fetch SSE with Bearer) in {rel_name}"
        assert "?token=" not in text, f"query-string token forbidden in {rel_name}"
        assert "xterm" not in text.lower(), f"xterm dependency forbidden in {rel_name}"
        assert "console.log(" not in text, f"console.log forbidden (no token leaks) in {rel_name}"
        if rel_name != "ui/dom.js":
            assert ".innerHTML" not in text, f"direct innerHTML forbidden outside ui/dom.js: {rel_name}"

        if node_bin:
            with tempfile.NamedTemporaryFile(mode="w", suffix=".mjs", encoding="utf-8") as tmp:
                tmp.write(text)
                tmp.flush()
                proc = subprocess.run(
                    [node_bin, "--check", tmp.name],
                    capture_output=True,
                    text=True,
                    check=False,
                )
            assert proc.returncode == 0, f"node --check failed for {rel_name}: {proc.stderr}"


def test_api_contract_endpoints_and_bearer_auth_in_api_js():
    api_text = (WEBUI_DIR / "api.js").read_text(encoding="utf-8")
    for required_endpoint in (
        '"/whoami"',
        '"/agents"',
        '"/providers"',
        "/contexts",
        "/envelopes",
        '"/agents/api/messages"',
        '"/agents/api/messages/stream"',
        '"/messages"',
        '"/messages/stream"',
        '"/board"',
        '"/alerts"',
        '"/alerts/stream"',
        "Authorization",
        "Bearer ",
        "getReader",
        "agent_details",
        "raw.message",
        "COLLEAGUE_PORT_TYPES",
    ):
        assert required_endpoint in api_text, f"missing {required_endpoint!r} in api.js"
    assert '"Last-Event-ID"' not in api_text, "Last-Event-ID breaks backend CORS preflight; use ?after="

    node_bin = shutil.which("node")
    if node_bin:
        api_b64 = base64.b64encode(api_text.encode("utf-8")).decode("ascii")
        api_uri = f"data:text/javascript;base64,{api_b64}"
        script = f"""
import assert from "node:assert/strict";
import {{
  OfficeClient,
  isColleaguePort,
  normalizeAgent,
  normalizeBaseUrl,
  normalizeMessageEvent,
  parseSSEChunk,
}} from {json.dumps(api_uri)};

assert.equal(normalizeBaseUrl("http://127.0.0.1:8080/"), "http://127.0.0.1:8080");
assert.equal(normalizeBaseUrl("/api/"), "/api");
assert.throws(() => normalizeBaseUrl("javascript:alert(1)"));
assert.throws(() => normalizeBaseUrl("ftp://example.com"));

const events = [];
let buf = "id: 1-0\\nevent: message\\ndata: {{\\"text\\":\\"hi\\"}}\\n\\n: keepalive\\n\\nid: 2-0\\ndata: partial";
buf = parseSSEChunk(buf, (ev) => events.push(ev));
assert.equal(events.length, 1);
assert.equal(events[0].id, "1-0");
assert.equal(events[0].data.text, "hi");
assert.ok(buf.includes("partial"));
buf = parseSSEChunk(buf + "\\n\\n", (ev) => events.push(ev));
assert.equal(events.length, 2);
assert.equal(events[1].id, "2-0");
assert.equal(events[1].data, "partial");

const rich = normalizeAgent({{ agent: "bob", port_type: "headless", cli: "claude", presence: "ready", queued: 2 }});
assert.deepEqual(
  {{ name: rich.name, port_type: rich.port_type, cli: rich.cli, presence: rich.presence, queued: rich.queued }},
  {{ name: "bob", port_type: "headless", cli: "claude", presence: "ready", queued: 2 }}
);

const normMsg = normalizeMessageEvent({{
  stream_id: "s1", l2: {{ source: "alice", destination: "bob" }}, payload: {{ text: "yo", context: "c1" }}
}});
assert.equal(normMsg.source, "alice");
assert.equal(normMsg.destination, "bob");
assert.equal(normMsg.text, "yo");
assert.equal(normMsg.context, "c1");

// Wave 1A flat /messages entry (unwrapped by _read_stream_entries with cursor)
const flatFeedMsg = normalizeMessageEvent({{
  cursor: "6-0",
  ts: "2026-12-17T08:54:00Z",
  stream_id: "s6",
  correlation_id: "c6",
  in_reply_to: "s5",
  source: "bob",
  destination: "alice",
  context: "sprint-1",
  text: "flat feed works",
}});
assert.equal(flatFeedMsg.cursor, "6-0");
assert.equal(flatFeedMsg.stream_id, "s6");
assert.equal(flatFeedMsg.source, "bob");
assert.equal(flatFeedMsg.destination, "alice");
assert.equal(flatFeedMsg.context, "sprint-1");
assert.equal(flatFeedMsg.text, "flat feed works");

// Wave 1A /messages wrapper shape: {{cursor, message: {{...}}}}
const feedMsg = normalizeMessageEvent({{
  cursor: "7-0",
  message: {{
    ts: "2026-12-17T08:55:00Z",
    stream_id: "s9",
    correlation_id: "c9",
    in_reply_to: "s8",
    source: "alice",
    destination: "bob",
    context: "sprint-1",
    text: "status?",
  }},
}});
assert.equal(feedMsg.cursor, "7-0");
assert.equal(feedMsg.stream_id, "s9");
assert.equal(feedMsg.source, "alice");
assert.equal(feedMsg.destination, "bob");
assert.equal(feedMsg.context, "sprint-1");
assert.equal(feedMsg.text, "status?");

// Wave 1A GET /agents agent_details + GET /agents/{{agent}} presence/queue merge
const agentsClient = new OfficeClient({{
  baseUrl: "http://127.0.0.1:8080",
  token: "tok-agents",
  fetchImpl: async (url) => {{
    if (url.endsWith("/agents")) {{
      return {{
        ok: true,
        status: 200,
        text: async () => JSON.stringify({{
          agents: ["api", "bob"],
          agent_details: [
            {{ agent: "api", port_type: "api", cli: null, provider: null }},
            {{ agent: "bob", port_type: "headless", cli: "claude", provider: "local-gpu" }},
          ],
        }}),
      }};
    }}
    if (url.endsWith("/agents/bob")) {{
      return {{
        ok: true,
        status: 200,
        text: async () => JSON.stringify({{
          agent: "bob",
          port_type: "headless",
          presence: {{ state: "ready" }},
          depths: {{ ingress: 3, egress: 0, dead: 0 }},
        }}),
      }};
    }}
    throw new Error(`unexpected URL: ${{url}}`);
  }},
}});
const listed = await agentsClient.listAgents();
const bob = listed.find((a) => a.name === "bob");
assert.equal(bob.port_type, "headless");
assert.equal(bob.cli, "claude");
assert.equal(bob.provider, "local-gpu");
assert.equal(bob.presence, "ready");
assert.equal(bob.queued, 3);
assert.equal(isColleaguePort("headless"), true);
assert.equal(isColleaguePort("openshell"), true);
assert.equal(isColleaguePort("tmux"), true);
assert.equal(isColleaguePort("api"), false);
assert.equal(isColleaguePort("office"), false);
assert.equal(isColleaguePort("unknown"), false);

// Verify sendMessage omits `as` by default and uses Message envelope for context
const sentBodies = [];
const sendClient = new OfficeClient({{
  baseUrl: "http://127.0.0.1:8080",
  token: "tok-send",
  fetchImpl: async (url, init) => {{
    sentBodies.push({{ url, headers: init.headers, body: JSON.parse(init.body) }});
    return {{ ok: true, status: 202, text: async () => JSON.stringify({{ stream_id: "s1" }}) }};
  }},
}});
await sendClient.sendMessage("bob", {{ text: "stateless hi" }});
await sendClient.sendMessage("bob", {{ text: "remember this", context: "ctx-42" }});
assert.deepEqual(sentBodies[0].body, {{ kind: "Message", payload: {{ text: "stateless hi" }} }});
assert.equal("as" in sentBodies[0].body, false);
assert.deepEqual(sentBodies[1].body, {{
  kind: "Message",
  payload: {{ text: "remember this", context: "ctx-42" }},
}});
assert.equal("as" in sentBodies[1].body, false);

// Verify streamSSE sends Authorization header + ?after= cursor and NO Last-Event-ID header
const seenCalls = [];
const fakeFetch = async (url, init) => {{
  seenCalls.push({{ url, headers: init.headers }});
  const encoder = new TextEncoder();
  const body = new ReadableStream({{
    start(controller) {{
      controller.enqueue(encoder.encode('id: 9-0\\nevent: message\\ndata: {{"text":"ok"}}\\n\\n'));
      controller.close();
    }},
  }});
  return {{ ok: true, status: 200, body }};
}};
const client = new OfficeClient({{ baseUrl: "http://127.0.0.1:8080", token: "secret-tok", fetchImpl: fakeFetch }});
const streamed = [];
await client.streamSSE("/messages/stream", {{
  after: "1-0",
  reconnect: false,
  onEvent: (ev) => streamed.push(ev),
}});
assert.equal(seenCalls.length, 1);
assert.ok(!seenCalls[0].url.includes("secret-tok"));
assert.ok(seenCalls[0].url.endsWith("/messages/stream?after=1-0"));
assert.equal(seenCalls[0].headers.Authorization, "Bearer secret-tok");
assert.equal("Last-Event-ID" in seenCalls[0].headers, false);
assert.equal(streamed.length, 1);
assert.equal(streamed[0].data.text, "ok");
"""
        proc = subprocess.run([node_bin, "--input-type=module", "-e", script], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"api.js Node contract test failed: {proc.stderr}"


def test_markdown_xss_neutralization():
    md_text = (WEBUI_DIR / "markdown.js").read_text(encoding="utf-8")
    for ch_escape in ("&amp;", "&lt;", "&gt;", "&quot;", "&#39;"):
        assert ch_escape in md_text
    assert 'startsWith("http://")' in md_text and 'startsWith("https://")' in md_text
    assert 'rel="noopener noreferrer"' in md_text

    node_bin = shutil.which("node")
    if node_bin:
        md_b64 = base64.b64encode(md_text.encode("utf-8")).decode("ascii")
        md_uri = f"data:text/javascript;base64,{md_b64}"
        script = f"""
import assert from "node:assert/strict";
import {{ escapeHtml, renderMarkdown, sanitizeHref }} from {json.dumps(md_uri)};

assert.equal(sanitizeHref("https://example.com/path?a=1"), "https://example.com/path?a=1");
assert.equal(sanitizeHref("http://127.0.0.1:8080"), "http://127.0.0.1:8080/");
for (const bad of [
  "javascript:alert(1)",
  "JaVaScRiPt:alert(1)",
  "  javascript:alert(1)",
  "data:text/html,<script>alert(1)</script>",
  "vbscript:msgbox(1)",
  "file:///etc/passwd",
  "https://example.com/\\nfoo",
]) {{
  assert.equal(sanitizeHref(bad), null, `expected null for ${{bad}}`);
}}

const scriptOut = renderMarkdown("<script>alert(1)</script>");
assert.ok(!scriptOut.toLowerCase().includes("<script"));
assert.ok(scriptOut.includes("&lt;script&gt;alert(1)&lt;/script&gt;"));

const imgOut = renderMarkdown('<img src=x onerror="alert(1)">');
assert.ok(!imgOut.toLowerCase().includes("<img"));
assert.ok(!imgOut.includes('onerror="alert(1)"'));

const jsLinkOut = renderMarkdown("[click me](javascript:alert(1))");
assert.ok(!jsLinkOut.includes("<a "));
assert.ok(jsLinkOut.includes("javascript:alert(1)"));

const dataLinkOut = renderMarkdown("[x](data:text/html,<script>1</script>)");
assert.ok(!dataLinkOut.includes("<a "));
assert.ok(!dataLinkOut.includes("<script"));

const safeLinkOut = renderMarkdown("[H-MESH](https://github.com/h-network/h-mesh)");
assert.ok(safeLinkOut.includes('<a href="https://github.com/h-network/h-mesh" target="_blank" rel="noopener noreferrer">H-MESH</a>'));

const fenceOut = renderMarkdown("```html\\n<script>alert(1)</script>\\n```");
assert.ok(fenceOut.includes('<pre><code class="lang-html">&lt;script&gt;alert(1)&lt;/script&gt;</code></pre>'));

const boldOut = renderMarkdown("**bold <img src=x onerror=1>** and `code <b>`");
assert.ok(boldOut.includes("<strong>bold &lt;img src=x onerror=1&gt;</strong>"));
assert.ok(boldOut.includes("<code>code &lt;b&gt;</code>"));
"""
        proc = subprocess.run([node_bin, "--input-type=module", "-e", script], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"markdown.js Node XSS test failed: {proc.stderr}"


def test_session_coordinator_draft_isolation_and_lifecycle_guards():
    app_text = (WEBUI_DIR / "app.js").read_text(encoding="utf-8")
    chat_text = (WEBUI_DIR / "ui" / "chat.js").read_text(encoding="utf-8")
    modals_text = (WEBUI_DIR / "ui" / "modals.js").read_text(encoding="utf-8")
    session_text = (WEBUI_DIR / "session.js").read_text(encoding="utf-8")
    api_text = (WEBUI_DIR / "api.js").read_text(encoding="utf-8")

    # ui/chat.js must read scoped drafts rather than reusing previous textarea DOM values
    assert "getScopedDraft(" in chat_text
    assert "prevInput.value" not in chat_text

    # ui/modals.js must bind each modal to its own SessionCoordinator lifetime, pass modal.signal
    # to probe.whoami, and guard every post-await save/close/UI update with modalSession.isCurrent
    for snippet in (
        "const modalSession = new SessionCoordinator()",
        "modalSession.end()",
        "const modal = modalSession.begin()",
        "probe.whoami({ signal: modal.signal })",
        "if (!modalSession.isCurrent(modal.gen)) return;",
    ):
        assert snippet in modals_text, f"missing modal lifetime guard {snippet!r} in ui/modals.js"
    assert modals_text.count("if (!modalSession.isCurrent(modal.gen)) return;") >= 3

    # app.js must reset filters & panels on switch, pass signals, guard post-await, and wire pagehide/pageshow
    for snippet in (
        'state.feedFilterQuery = ""',
        'state.feedFilterAgent = ""',
        'state.boardFilterAgent = ""',
        "clearWorkspacePanels()",
        "closeModal()",
        "client.hireAgent(payload, { signal })",
        "client.releaseAgent(agentName, { signal })",
        "client.forgetContext(agentName, ctx, { signal })",
        "client.sendMessage(agentName, { text, context: contextName }, { signal: sig })",
        "session.isCurrent(gen)",
        '"pagehide"',
        '"pageshow"',
        "ev.persisted",
    ):
        assert snippet in app_text, f"missing lifecycle guard {snippet!r} in app.js"
    assert "stopLiveStreams();\n    closeModal();" in app_text

    node_bin = shutil.which("node")
    if node_bin:
        session_b64 = base64.b64encode(session_text.encode("utf-8")).decode("ascii")
        session_uri = f"data:text/javascript;base64,{session_b64}"
        api_b64 = base64.b64encode(api_text.encode("utf-8")).decode("ascii")
        api_uri = f"data:text/javascript;base64,{api_b64}"
        script = f"""
import assert from "node:assert/strict";
import {{ OfficeClient }} from {json.dumps(api_uri)};
import {{
  SessionCoordinator,
  clearAgentDrafts,
  clearContextDraft,
  clearOfficeDrafts,
  getScopedDraft,
  setScopedDraft,
}} from {json.dumps(session_uri)};

// 1. Draft isolation across office, agent, and context
const drafts = {{}};
setScopedDraft(drafts, "office-a", "bob", null, "draft for A bob stateless");
setScopedDraft(drafts, "office-a", "bob", "ctx-1", "draft for A bob ctx-1");
setScopedDraft(drafts, "office-a", "alice", null, "draft for A alice");
setScopedDraft(drafts, "office-b", "bob", null, "draft for B bob");

assert.equal(getScopedDraft(drafts, "office-a", "bob", null), "draft for A bob stateless");
assert.equal(getScopedDraft(drafts, "office-a", "bob", "ctx-1"), "draft for A bob ctx-1");
assert.equal(getScopedDraft(drafts, "office-b", "bob", null), "draft for B bob");
assert.equal(getScopedDraft(drafts, "office-b", "bob", "ctx-1"), "");

clearContextDraft(drafts, "office-a", "bob", "ctx-1");
assert.equal(getScopedDraft(drafts, "office-a", "bob", "ctx-1"), "");
assert.equal(getScopedDraft(drafts, "office-a", "bob", null), "draft for A bob stateless");

clearAgentDrafts(drafts, "office-a", "bob");
assert.equal(getScopedDraft(drafts, "office-a", "bob", null), "");
assert.equal(getScopedDraft(drafts, "office-a", "alice", null), "draft for A alice");

clearOfficeDrafts(drafts, "office-a");
assert.equal(getScopedDraft(drafts, "office-a", "alice", null), "");
assert.equal(getScopedDraft(drafts, "office-b", "bob", null), "draft for B bob");

// 2. Stale-office async cancellation and post-await generation guard
const coord = new SessionCoordinator();
const s1 = coord.begin();
assert.equal(coord.isCurrent(s1.gen), true);
assert.equal(s1.signal.aborted, false);

let resolveSlow;
let seenSignal = null;
let mutatedByStale = false;
const inFlight = coord.run(
  (sig) => {{
    seenSignal = sig;
    return new Promise((resolve) => {{ resolveSlow = resolve; }});
  }},
  {{
    onSuccess: () => {{ mutatedByStale = true; }},
    onError: () => {{ mutatedByStale = true; }},
  }}
);

// Switch to Office B before Office A's request completes
const s2 = coord.begin();
assert.equal(s1.signal.aborted, true);
assert.equal(seenSignal.aborted, true);
assert.equal(coord.isCurrent(s1.gen), false);
assert.equal(coord.isCurrent(s2.gen), true);

// Late resolution from Office A must NOT mutate Office B
resolveSlow({{ agent: "bob" }});
const outcome = await inFlight;
assert.equal(outcome.stale, true);
assert.equal(mutatedByStale, false);

// pagehide -> end() aborts active session's SSE signal cleanly
coord.end();
assert.equal(s2.signal.aborted, true);
assert.equal(coord.isCurrent(s2.gen), false);

// 3. Deferred modal probe.whoami() aborted on Cancel/Use/replacement/pagehide:
//    late resolution must NOT call onSave, close the replacement modal, or touch UI.
const modalCoord = new SessionCoordinator();
const m1 = modalCoord.begin();
let resolveWhoami;
let probeSignal = null;
const probe = new OfficeClient({{
  baseUrl: "http://127.0.0.1:8080",
  token: "canceled-tok",
  fetchImpl: (_url, init) => {{
    probeSignal = init.signal;
    return new Promise((resolve) => {{
      resolveWhoami = () => resolve({{
        ok: true,
        status: 200,
        text: async () => JSON.stringify({{ office: "pod/canceled" }}),
      }});
    }});
  }},
}});
let savedCanceled = false;
let closedReplacement = false;
const probeTask = (async () => {{
  const who = await probe.whoami({{ signal: m1.signal }});
  if (!modalCoord.isCurrent(m1.gen)) return;
  closedReplacement = true;
  savedCanceled = Boolean(who);
}})();

// User dismisses Connect Office (Cancel / Use saved office / replacement modal / pagehide)
const m2 = modalCoord.begin();
assert.equal(probeSignal.aborted, true);
assert.equal(modalCoord.isCurrent(m1.gen), false);
assert.equal(modalCoord.isCurrent(m2.gen), true);

// Deferred whoami resolves late -> must be ignored completely
resolveWhoami();
await probeTask;
assert.equal(savedCanceled, false);
assert.equal(closedReplacement, false);
assert.equal(modalCoord.isCurrent(m2.gen), true);

// 4. Late hire / confirm settlement (both resolve and reject) must NOT close or mutate replacement modal
let resolveHire;
let rejectConfirm;
let hireClosedReplacement = false;
let confirmMutatedReplacement = false;

const mHire = modalCoord.begin();
const hireTask = (async () => {{
  await new Promise((resolve) => {{ resolveHire = resolve; }});
  if (!modalCoord.isCurrent(mHire.gen)) return;
  hireClosedReplacement = true;
}})();

const mConfirm = modalCoord.begin();
const confirmTask = (async () => {{
  try {{
    await new Promise((_, reject) => {{ rejectConfirm = reject; }});
    if (!modalCoord.isCurrent(mConfirm.gen)) return;
    confirmMutatedReplacement = true;
  }} catch (err) {{
    if (!modalCoord.isCurrent(mConfirm.gen) || (err && err.name === "AbortError")) return;
    confirmMutatedReplacement = true;
  }}
}})();

const mActive = modalCoord.begin();
resolveHire();
rejectConfirm(new Error("late failure"));
await Promise.all([hireTask, confirmTask]);
assert.equal(hireClosedReplacement, false);
assert.equal(confirmMutatedReplacement, false);
assert.equal(modalCoord.isCurrent(mActive.gen), true);

// pagehide -> closeModal() ends active modal lifetime
modalCoord.end();
assert.equal(mActive.signal.aborted, true);
assert.equal(modalCoord.isCurrent(mActive.gen), false);
"""
        proc = subprocess.run([node_bin, "--input-type=module", "-e", script], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"session.js Node lifecycle test failed: {proc.stderr}"


def test_styles_css_uses_h_mesh_palette_and_balanced_braces():
    css = (WEBUI_DIR / "styles.css").read_text(encoding="utf-8")
    for color in ("#0d1117", "#161b22", "#e3b341", "#56d4dd"):
        assert color in css.lower(), f"missing H-MESH brand color {color}"
    assert css.count("{") == css.count("}") and css.count("{") > 20


def test_server_serves_static_assets_with_correct_mime_and_security_headers():
    server = create_server("127.0.0.1", 0)
    host, port, _ = _start_server(server)
    try:
        for path, expected_mime, marker in (
            ("/", "text/html; charset=utf-8", b"H-MESH"),
            ("/index.html", "text/html; charset=utf-8", b"app.js"),
            ("/styles.css", "text/css; charset=utf-8", b"#0d1117"),
            ("/api.js", "application/javascript; charset=utf-8", b"OfficeClient"),
            ("/ui/chat.js", "application/javascript; charset=utf-8", b"renderChat"),
        ):
            status, headers, body = _http_request(host, port, "GET", path)
            assert status == 200, (path, status)
            assert headers["content-type"] == expected_mime
            assert headers["x-content-type-options"] == "nosniff"
            assert headers["referrer-policy"] == "no-referrer"
            assert headers["x-frame-options"] == "DENY"
            assert headers["content-security-policy"] == CSP_HEADER
            assert marker in body

        status_404, headers_404, _ = _http_request(host, port, "GET", "/does-not-exist.js")
        assert status_404 == 404
        assert headers_404["x-content-type-options"] == "nosniff"
    finally:
        server.shutdown()
        server.server_close()


def test_server_blocks_path_traversal_hidden_files_and_python_sources():
    assert STATIC_ROOT == WEBUI_DIR.resolve()
    server = create_server("127.0.0.1", 0)
    host, port, _ = _start_server(server)
    try:
        for blocked_path in (
            "/../web/app.js",
            "/%2e%2e/web/app.js",
            "/ui/../../modules/api/server.py",
            "/server.py",
            "/__init__.py",
            "/README.md",
            "/.hidden.js",
            "/ui/..%2fserver.py",
        ):
            status, headers, body = _http_request(host, port, "GET", blocked_path)
            assert status in (403, 404), (blocked_path, status)
            assert headers["x-content-type-options"] == "nosniff"
            assert b"WebUIRequestHandler" not in body

        status_post, _, _ = _http_request(host, port, "POST", "/index.html", body=b"{}")
        assert status_post == 405
    finally:
        server.shutdown()
        server.server_close()


def test_server_rejects_api_proxy_when_unconfigured():
    with pytest.raises(ValueError):
        create_server("127.0.0.1", 0, api_url="ftp://127.0.0.1:8080")
    with pytest.raises(ValueError):
        create_server("127.0.0.1", 0, api_url="file:///etc/passwd")

    server = create_server("127.0.0.1", 0, api_url=None)
    host, port, _ = _start_server(server)
    try:
        for method, path in (
            ("GET", "/api/whoami"),
            ("POST", "/api/agents"),
            ("DELETE", "/api/agents/bob"),
        ):
            status, headers, body = _http_request(
                host,
                port,
                method,
                path,
                headers={"Authorization": "Bearer tok"},
                body=b"{}" if method == "POST" else None,
            )
            assert status == 404, (method, path, status)
            assert headers["x-content-type-options"] == "nosniff"
            assert "not configured" in json.loads(body.decode("utf-8"))["detail"].lower()
    finally:
        server.shutdown()
        server.server_close()


def test_server_proxies_api_requests_with_authorization_and_streams_sse():
    recorded: list[dict] = []

    class _FakeUpstream(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A002
            return

        def do_GET(self):  # noqa: N802
            recorded.append(
                {
                    "method": "GET",
                    "path": self.path,
                    "auth": self.headers.get("Authorization"),
                    "last_event_id": self.headers.get("Last-Event-ID"),
                }
            )
            if self.path.startswith("/messages/stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                self.wfile.write(b'id: 2-0\nevent: message\ndata: {"text":"live"}\n\n')
                self.wfile.flush()
                return
            payload = json.dumps({"office": "pod/demo", "participant": None}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b""
            recorded.append(
                {
                    "method": "POST",
                    "path": self.path,
                    "auth": self.headers.get("Authorization"),
                    "content_type": self.headers.get("Content-Type"),
                    "body": json.loads(raw.decode("utf-8")),
                }
            )
            payload = json.dumps({"stream_id": "sid-123"}).encode("utf-8")
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_DELETE(self):  # noqa: N802
            recorded.append(
                {
                    "method": "DELETE",
                    "path": self.path,
                    "auth": self.headers.get("Authorization"),
                }
            )
            payload = json.dumps({"status": "accepted"}).encode("utf-8")
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    upstream = ThreadingHTTPServer(("127.0.0.1", 0), _FakeUpstream)
    up_host, up_port, _ = _start_server(upstream)
    server = create_server("127.0.0.1", 0, api_url=f"http://{up_host}:{up_port}")
    host, port, _ = _start_server(server)
    try:
        # GET /api/whoami
        status, headers, body = _http_request(
            host, port, "GET", "/api/whoami", headers={"Authorization": "Bearer tok-abc"}
        )
        assert status == 200
        assert headers["x-content-type-options"] == "nosniff"
        assert json.loads(body.decode("utf-8"))["office"] == "pod/demo"

        # POST /api/agents/bob/envelopes
        post_body = json.dumps({"text": "hello", "context": "ctx-1", "as": "api"}).encode("utf-8")
        status, _, body = _http_request(
            host,
            port,
            "POST",
            "/api/agents/bob/envelopes",
            headers={"Authorization": "Bearer tok-abc", "Content-Type": "application/json"},
            body=post_body,
        )
        assert status == 202
        assert json.loads(body.decode("utf-8"))["stream_id"] == "sid-123"

        # DELETE /api/agents/bob
        status, _, _ = _http_request(
            host, port, "DELETE", "/api/agents/bob", headers={"Authorization": "Bearer tok-abc"}
        )
        assert status == 202

        # SSE proxy stream with Authorization + Last-Event-ID + query string
        status, headers, body = _http_request(
            host,
            port,
            "GET",
            "/api/messages/stream?after=1-0",
            headers={
                "Authorization": "Bearer tok-abc",
                "Accept": "text/event-stream",
                "Last-Event-ID": "1-0",
            },
        )
        assert status == 200
        assert "text/event-stream" in headers["content-type"]
        assert b'data: {"text":"live"}' in body

        # Path traversal inside /api/ is blocked before reaching upstream
        status_bad, _, _ = _http_request(host, port, "GET", "/api/agents/../../etc/passwd")
        assert status_bad == 403

        assert len(recorded) == 4
        assert recorded[0] == {"method": "GET", "path": "/whoami", "auth": "Bearer tok-abc", "last_event_id": None}
        assert recorded[1] == {
            "method": "POST",
            "path": "/agents/bob/envelopes",
            "auth": "Bearer tok-abc",
            "content_type": "application/json",
            "body": {"text": "hello", "context": "ctx-1", "as": "api"},
        }
        assert recorded[2] == {"method": "DELETE", "path": "/agents/bob", "auth": "Bearer tok-abc"}
        assert recorded[3] == {
            "method": "GET",
            "path": "/messages/stream?after=1-0",
            "auth": "Bearer tok-abc",
            "last_event_id": "1-0",
        }
    finally:
        server.shutdown()
        server.server_close()
        upstream.shutdown()
        upstream.server_close()
