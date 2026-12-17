/**
 * Pure REST + Fetch/ReadableStream SSE client and multi-office store.
 *
 * Security invariants:
 * - Tokens are ALWAYS sent via `Authorization: Bearer <token>` headers
 *   (including SSE streams — never in URL query parameters).
 * - Tokens are never logged to the console.
 */

export const STORAGE_OFFICES_KEY = "hmesh.webui.offices.v1";
export const STORAGE_ACTIVE_OFFICE_KEY = "hmesh.webui.activeOffice.v1";

export class ApiError extends Error {
  constructor(status, detail, reason = null) {
    super(detail || `HTTP ${status}`);
    this.name = "ApiError";
    this.status = status;
    this.detail = detail || `HTTP ${status}`;
    this.reason = reason;
  }
}

/**
 * Normalize and validate an office API base URL.
 * Accepts `http://...`, `https://...`, or same-origin relative `/api` paths.
 */
export function normalizeBaseUrl(raw) {
  const value = String(raw || "").trim().replace(/\/+$/, "");
  if (!value) {
    throw new Error("Base URL is required");
  }
  if (value.startsWith("/")) {
    if (value.startsWith("//") || /[\s"'<>]/.test(value)) {
      throw new Error("Invalid relative API path");
    }
    return value;
  }
  let parsed;
  try {
    parsed = new URL(value);
  } catch {
    throw new Error("Base URL must be a valid http:// or https:// URL");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("Base URL must use http:// or https://");
  }
  return value;
}

export function loadOffices(storage = globalThis.localStorage) {
  if (!storage) return [];
  try {
    const raw = storage.getItem(STORAGE_OFFICES_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return parsed.filter(
      (o) =>
        o &&
        typeof o.id === "string" &&
        typeof o.name === "string" &&
        typeof o.url === "string" &&
        typeof o.token === "string"
    );
  } catch {
    return [];
  }
}

export function saveOffices(offices, storage = globalThis.localStorage) {
  if (!storage) return;
  storage.setItem(STORAGE_OFFICES_KEY, JSON.stringify(offices));
}

export function getActiveOfficeId(storage = globalThis.localStorage) {
  if (!storage) return null;
  return storage.getItem(STORAGE_ACTIVE_OFFICE_KEY) || null;
}

export function setActiveOfficeId(id, storage = globalThis.localStorage) {
  if (!storage) return;
  if (id) {
    storage.setItem(STORAGE_ACTIVE_OFFICE_KEY, id);
  } else {
    storage.removeItem(STORAGE_ACTIVE_OFFICE_KEY);
  }
}

/**
 * Incremental Server-Sent Events parser.
 * Dispatches complete frames via `onEvent({ id, event, data })` and returns
 * any incomplete trailing buffer for the next chunk.
 */
export function parseSSEChunk(buffer, onEvent) {
  const normalized = buffer.replace(/\r\n/g, "\n").replace(/\r/g, "\n");
  const frames = normalized.split("\n\n");
  const remainder = frames.pop();

  for (const frame of frames) {
    if (!frame.trim()) continue;
    let id = null;
    let event = "message";
    const dataLines = [];

    for (const line of frame.split("\n")) {
      if (!line || line.startsWith(":")) continue; // comment / keepalive
      const colon = line.indexOf(":");
      const field = colon === -1 ? line : line.slice(0, colon);
      let val = colon === -1 ? "" : line.slice(colon + 1);
      if (val.startsWith(" ")) val = val.slice(1);
      if (field === "id") {
        id = val;
      } else if (field === "event") {
        event = val || "message";
      } else if (field === "data") {
        dataLines.push(val);
      }
    }

    if (dataLines.length > 0) {
      const rawData = dataLines.join("\n");
      let parsed = rawData;
      try {
        parsed = JSON.parse(rawData);
      } catch {
        // leave plain string
      }
      onEvent({ id, event, data: parsed });
    }
  }
  return remainder;
}

export const COLLEAGUE_PORT_TYPES = new Set(["tmux", "headless", "openshell"]);

export function isColleaguePort(portType) {
  return COLLEAGUE_PORT_TYPES.has(portType);
}

/**
 * Normalize an agent entry from GET /agents (supports both Wave 1A rich
 * objects and legacy string names).
 */
export function normalizeAgent(entry) {
  if (typeof entry === "string") {
    return {
      name: entry,
      port_type: "unknown",
      cli: null,
      provider: null,
      presence: "unknown",
      queued: 0,
    };
  }
  if (!entry || typeof entry !== "object") return null;
  const name = entry.agent || entry.name || "";
  if (!name) return null;
  const presence =
    typeof entry.presence === "object" && entry.presence !== null
      ? entry.presence.state || "unknown"
      : entry.presence || entry.status || "unknown";
  const queuedRaw =
    entry.queued !== undefined
      ? entry.queued
      : entry.depths && typeof entry.depths.ingress === "number"
        ? entry.depths.ingress
        : 0;
  return {
    name,
    port_type: entry.port_type || "unknown",
    cli: entry.cli || null,
    provider: entry.provider || null,
    model: entry.model || null,
    effort: entry.effort || null,
    presence: String(presence).toLowerCase(),
    queued: Number(queuedRaw) || 0,
  };
}

/**
 * Normalize a message record from /agents/api/messages or /messages (supports
 * Wave 1A `{cursor, message: {...}}` records, nested envelopes `{l2, payload}`,
 * and flat message records).
 */
export function normalizeMessageEvent(raw) {
  if (!raw || typeof raw !== "object") return null;
  const inner = raw.message && typeof raw.message === "object" ? raw.message : raw;
  const l2 = inner.l2 && typeof inner.l2 === "object" ? inner.l2 : {};
  const payload = inner.payload && typeof inner.payload === "object" ? inner.payload : {};
  const text =
    typeof payload.text === "string"
      ? payload.text
      : typeof inner.text === "string"
        ? inner.text
        : typeof inner.payload === "string"
          ? inner.payload
          : "";
  return {
    stream_id: inner.stream_id || inner.id || raw.stream_id || null,
    cursor: raw.cursor || inner.cursor || null,
    source: inner.source || l2.source || "unknown",
    destination: inner.destination || l2.destination || "unknown",
    kind: inner.kind || "Message",
    text,
    context: payload.context ?? inner.context ?? null,
    ts: inner.ts || inner.timestamp || raw.ts || null,
    in_reply_to: inner.in_reply_to || null,
    correlation_id: inner.correlation_id || null,
  };
}

export class OfficeClient {
  constructor({ baseUrl, token = "", fetchImpl = null }) {
    this.baseUrl = normalizeBaseUrl(baseUrl);
    this._token = String(token || "").trim();
    this._fetch = fetchImpl || ((...args) => globalThis.fetch(...args));
  }

  _headers(extra = {}) {
    const headers = { Accept: "application/json", ...extra };
    if (this._token) {
      headers.Authorization = `Bearer ${this._token}`;
    }
    return headers;
  }

  _url(path, params = null) {
    const cleanPath = path.startsWith("/") ? path : `/${path}`;
    let full = `${this.baseUrl}${cleanPath}`;
    if (params) {
      const qs = new URLSearchParams();
      for (const [k, v] of Object.entries(params)) {
        if (v !== undefined && v !== null && v !== "") {
          qs.set(k, String(v));
        }
      }
      const encoded = qs.toString();
      if (encoded) full += `?${encoded}`;
    }
    return full;
  }

  async request(path, { method = "GET", body = undefined, params = null, signal = undefined } = {}) {
    const headers = this._headers();
    const init = { method, headers, signal };
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      init.body = JSON.stringify(body);
    }
    const resp = await this._fetch(this._url(path, params), init);
    const text = await resp.text();
    let parsed = null;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = { detail: text };
      }
    }
    if (!resp.ok) {
      const detail =
        (parsed && (parsed.detail || parsed.error || parsed.message)) ||
        `${resp.status} ${resp.statusText || "Request failed"}`;
      const reason = parsed && parsed.reason ? parsed.reason : null;
      throw new ApiError(resp.status, String(detail), reason);
    }
    return parsed ?? {};
  }

  /**
   * Fetch-based SSE stream that carries `Authorization: Bearer <token>` on
   * headers (never query-string tokens) and reconnects with backoff
   * until `signal` aborts or a fatal HTTP status (401/403/404) is received.
   */
  async streamSSE(
    path,
    { after = null, onEvent, onError = null, onOpen = null, signal, reconnect = true } = {}
  ) {
    let cursor = after || null;
    let attempt = 0;

    while (!signal?.aborted) {
      try {
        // Use ?after=<cursor> rather than Last-Event-ID so cross-origin CORS
        // requests stay within the backend's allowed headers (Authorization, Content-Type).
        const headers = this._headers({ Accept: "text/event-stream" });
        const url = this._url(path, cursor ? { after: cursor } : null);
        const resp = await this._fetch(url, { method: "GET", headers, signal });
        if (!resp.ok) {
          let detail = `HTTP ${resp.status}`;
          try {
            const body = await resp.json();
            if (body && body.detail) detail = body.detail;
          } catch {
            // ignore
          }
          const err = new ApiError(resp.status, detail);
          if (onError) onError(err);
          if (resp.status === 401 || resp.status === 403 || resp.status === 404 || !reconnect) {
            return;
          }
          throw err;
        }

        attempt = 0;
        if (onOpen) onOpen();

        if (!resp.body || typeof resp.body.getReader !== "function") {
          return;
        }
        const reader = resp.body.getReader();
        const decoder = new TextDecoder("utf-8");
        let buffer = "";

        while (!signal?.aborted) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          buffer = parseSSEChunk(buffer, (frame) => {
            if (frame.id) {
              cursor = frame.id;
            } else if (frame.data && typeof frame.data === "object" && frame.data.cursor) {
              cursor = String(frame.data.cursor);
            }
            if (onEvent) onEvent(frame);
          });
        }
      } catch (err) {
        if (signal?.aborted || (err && err.name === "AbortError")) {
          return;
        }
        if (onError) onError(err);
        if (!reconnect) return;
      }

      if (signal?.aborted || !reconnect) return;
      attempt += 1;
      const delayMs = Math.min(1000 * 2 ** (attempt - 1), 15000);
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, delayMs);
        signal?.addEventListener(
          "abort",
          () => {
            clearTimeout(timer);
            resolve();
          },
          { once: true }
        );
      });
    }
  }

  // Exact Wave 1A API endpoints
  whoami({ signal } = {}) {
    return this.request("/whoami", { signal });
  }

  async listAgents({ signal, withStatus = true } = {}) {
    const data = await this.request("/agents", { signal });
    const sourceList = Array.isArray(data.agent_details)
      ? data.agent_details
      : Array.isArray(data.agents)
        ? data.agents
        : [];
    const agents = sourceList.map(normalizeAgent).filter(Boolean);
    if (!withStatus) return agents;

    // Wave 1A GET /agents returns static metadata in agent_details; enrich
    // colleague agents (and legacy string entries with unknown port_type) with
    // live presence and ingress queue depth via GET /agents/{agent}.
    await Promise.allSettled(
      agents
        .filter((a) => isColleaguePort(a.port_type) || a.port_type === "unknown")
        .map(async (agent) => {
          const detail = await this.getAgent(agent.name, { signal });
          if (!detail || typeof detail !== "object") return;
          if (detail.port_type) agent.port_type = detail.port_type;
          if (detail.presence && typeof detail.presence === "object" && detail.presence.state) {
            agent.presence = String(detail.presence.state).toLowerCase();
          } else if (typeof detail.presence === "string") {
            agent.presence = detail.presence.toLowerCase();
          }
          if (detail.depths && typeof detail.depths.ingress === "number") {
            agent.queued = detail.depths.ingress;
          } else if (typeof detail.queued === "number") {
            agent.queued = detail.queued;
          }
        })
    );
    return agents;
  }

  getAgent(agent, { signal } = {}) {
    return this.request(`/agents/${encodeURIComponent(agent)}`, { signal });
  }

  hireAgent({ name, cli, port_type, provider, model, effort, cwd }, { signal } = {}) {
    const body = { name, cli, port_type };
    if (provider) body.provider = provider;
    if (model) body.model = model;
    if (effort) body.effort = effort;
    if (cwd) body.cwd = cwd;
    return this.request("/agents", { method: "POST", body, signal });
  }

  releaseAgent(agent, { signal } = {}) {
    return this.request(`/agents/${encodeURIComponent(agent)}`, { method: "DELETE", signal });
  }

  async listProviders({ signal } = {}) {
    const data = await this.request("/providers", { signal });
    return Array.isArray(data.providers) ? data.providers : [];
  }

  async listContexts(agent, { signal } = {}) {
    const data = await this.request(`/agents/${encodeURIComponent(agent)}/contexts`, { signal });
    return Array.isArray(data.contexts) ? data.contexts : [];
  }

  async getContextTurns(agent, context, { signal } = {}) {
    const data = await this.request(
      `/agents/${encodeURIComponent(agent)}/contexts/${encodeURIComponent(context)}`,
      { signal }
    );
    return Array.isArray(data.turns) ? data.turns : [];
  }

  forgetContext(agent, context, { signal } = {}) {
    return this.request(
      `/agents/${encodeURIComponent(agent)}/contexts/${encodeURIComponent(context)}`,
      { method: "DELETE", signal }
    );
  }

  sendMessage(agent, { text, context = null, as = null }, { signal } = {}) {
    // Omit `as` for default API identity (published offices require client HMAC
    // signatures whenever `as` is explicitly declared), and always use the
    // canonical Message envelope shape so stateless and context-addressed sends
    // work identically on modules/api/server.py.
    const payload = context ? { text, context } : { text };
    const body = { kind: "Message", payload };
    if (as) body.as = as;
    return this.request(`/agents/${encodeURIComponent(agent)}/envelopes`, {
      method: "POST",
      body,
      signal,
    });
  }

  getApiMessages({ after = null, limit = 100, signal } = {}) {
    return this.request("/agents/api/messages", { params: { after, limit }, signal });
  }

  streamApiMessages(opts) {
    return this.streamSSE("/agents/api/messages/stream", opts);
  }

  getOfficeMessages({ after = null, limit = 100, signal } = {}) {
    return this.request("/messages", { params: { after, limit }, signal });
  }

  streamOfficeMessages(opts) {
    return this.streamSSE("/messages/stream", opts);
  }

  getBoard({ signal } = {}) {
    return this.request("/board", { signal });
  }

  getAlerts({ after = null, limit = 100, signal } = {}) {
    return this.request("/alerts", { params: { after, limit }, signal });
  }

  streamAlerts(opts) {
    return this.streamSSE("/alerts/stream", opts);
  }
}
