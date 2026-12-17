import {
  OfficeClient,
  getActiveOfficeId,
  loadOffices,
  normalizeMessageEvent,
  saveOffices,
  setActiveOfficeId,
} from "./api.js";
import { renderAlertsAndProviders } from "./ui/alerts.js";
import { renderBoard } from "./ui/board.js";
import { chatKey, renderChat } from "./ui/chat.js";
import { isContextMemoryPort } from "./ui/dom.js";
import { renderFeed } from "./ui/feed.js";
import {
  openConfirmModal,
  openConnectOfficeModal,
  openHireAgentModal,
  openNewContextModal,
} from "./ui/modals.js";
import { renderSidebar } from "./ui/sidebar.js";

const MAX_FEED_ITEMS = 500;
const MAX_ALERT_ITEMS = 300;
const POLL_INTERVAL_MS = 10000;

const state = {
  offices: [],
  activeOfficeId: null,
  client: null,
  connection: "offline", // offline | connecting | online | error
  connectionError: "",
  whoami: null,

  activeTab: "chat",
  agents: [],
  providers: [],
  boards: [],
  alerts: [],
  feedMessages: [],
  contextsByAgent: {},
  chatMessages: {},
  pendingByKey: {},

  selectedAgent: null,
  selectedContext: null,
  loadingContext: false,
  draft: "",

  feedFilterQuery: "",
  feedFilterAgent: "",
  boardFilterAgent: "",

  unreadFeed: 0,
  unreadAlerts: 0,
};

let streamAbort = null;
let pollTimer = null;
const seenApiMessageIds = new Set();
const seenFeedMessageIds = new Set();
const seenAlertIds = new Set();
const sentCorrelationMap = new Map();

function showToast(message, kind = "info") {
  const root = document.getElementById("toast-root");
  if (!root) return;
  const node = document.createElement("div");
  node.className = `toast toast-${kind}`;
  node.textContent = String(message);
  root.appendChild(node);
  setTimeout(() => {
    node.remove();
  }, 4200);
}

function updateTabBadges() {
  const feedBadge = document.getElementById("feed-badge");
  const alertsBadge = document.getElementById("alerts-badge");
  if (feedBadge) {
    feedBadge.textContent = String(state.unreadFeed);
    feedBadge.classList.toggle("is-hidden", state.unreadFeed === 0);
  }
  if (alertsBadge) {
    alertsBadge.textContent = String(state.unreadAlerts);
    alertsBadge.classList.toggle("is-hidden", state.unreadAlerts === 0);
  }
}

function renderAll() {
  renderSidebar(state, sidebarHandlers);
  updateTabBadges();

  const chatPanel = document.getElementById("panel-chat");
  const feedPanel = document.getElementById("panel-feed");
  const boardPanel = document.getElementById("panel-board");
  const alertsPanel = document.getElementById("panel-alerts");

  if (state.activeTab === "chat") {
    renderChat(chatPanel, state, chatHandlers);
  } else if (state.activeTab === "feed") {
    renderFeed(feedPanel, state, feedHandlers);
  } else if (state.activeTab === "board") {
    renderBoard(boardPanel, state, boardHandlers);
  } else if (state.activeTab === "alerts") {
    renderAlertsAndProviders(alertsPanel, state, alertsHandlers);
  }
}

function setActiveTab(tab) {
  state.activeTab = tab;
  if (tab === "feed") state.unreadFeed = 0;
  if (tab === "alerts") state.unreadAlerts = 0;

  for (const btn of document.querySelectorAll(".tab-btn")) {
    const active = btn.dataset.tab === tab;
    btn.classList.toggle("is-active", active);
    btn.setAttribute("aria-selected", active ? "true" : "false");
  }
  for (const panel of document.querySelectorAll(".tab-panel")) {
    panel.classList.toggle("is-active", panel.id === `panel-${tab}`);
  }
  renderAll();
}

function stopOfficeSession() {
  if (streamAbort) {
    streamAbort.abort();
    streamAbort = null;
  }
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
  state.client = null;
  state.whoami = null;
  state.agents = [];
  state.providers = [];
  state.boards = [];
  state.alerts = [];
  state.feedMessages = [];
  state.contextsByAgent = {};
  state.chatMessages = {};
  state.pendingByKey = {};
  state.selectedAgent = null;
  state.selectedContext = null;
  state.loadingContext = false;
  state.unreadFeed = 0;
  state.unreadAlerts = 0;
  seenApiMessageIds.clear();
  seenFeedMessageIds.clear();
  seenAlertIds.clear();
  sentCorrelationMap.clear();
}

function ingestApiReply(raw, isLive = false) {
  const msg = normalizeMessageEvent(raw);
  if (!msg || !msg.text) return;
  const dedupKey = msg.stream_id || msg.cursor || `${msg.source}:${msg.ts}:${msg.text}`;
  if (seenApiMessageIds.has(dedupKey)) return;
  seenApiMessageIds.add(dedupKey);

  const tracked =
    (msg.in_reply_to && sentCorrelationMap.get(msg.in_reply_to)) ||
    (msg.correlation_id && sentCorrelationMap.get(msg.correlation_id)) ||
    null;

  const agentName = tracked ? tracked.agent : msg.source;
  const ctx = tracked ? tracked.context : msg.context || null;
  if (!agentName || agentName === "api") return;

  const key = chatKey(agentName, ctx);
  if (!state.chatMessages[key]) state.chatMessages[key] = [];

  if (tracked) {
    const list = state.chatMessages[key];
    for (let i = list.length - 1; i >= 0; i -= 1) {
      if (list[i].pending && (list[i].stream_id === msg.in_reply_to || list[i].correlation_id === msg.correlation_id)) {
        list[i].pending = false;
        break;
      }
    }
    if (state.pendingByKey[key] > 0) {
      state.pendingByKey[key] -= 1;
    }
  }

  state.chatMessages[key].push({
    role: "assistant",
    author: msg.source,
    text: msg.text,
    ts: msg.ts || Date.now(),
    context: ctx,
    stream_id: msg.stream_id,
  });

  if (ctx) {
    const existing = state.contextsByAgent[agentName] || [];
    if (!existing.includes(ctx)) {
      state.contextsByAgent[agentName] = [...existing, ctx].sort();
    }
  }

  if (isLive && state.activeTab === "chat" && state.selectedAgent === agentName) {
    renderChat(document.getElementById("panel-chat"), state, chatHandlers);
  }
}

function ingestFeedMessage(raw, isLive = false) {
  const msg = normalizeMessageEvent(raw);
  if (!msg) return;
  const dedupKey = msg.cursor || msg.stream_id || `${msg.source}:${msg.destination}:${msg.ts}:${msg.text}`;
  if (seenFeedMessageIds.has(dedupKey)) return;
  seenFeedMessageIds.add(dedupKey);

  state.feedMessages.push(msg);
  if (state.feedMessages.length > MAX_FEED_ITEMS) {
    state.feedMessages.splice(0, state.feedMessages.length - MAX_FEED_ITEMS);
  }
  if (isLive && state.activeTab !== "feed") {
    state.unreadFeed += 1;
    updateTabBadges();
  } else if (isLive && state.activeTab === "feed") {
    renderFeed(document.getElementById("panel-feed"), state, feedHandlers);
  }
}

function ingestAlert(raw, isLive = false) {
  if (!raw || typeof raw !== "object") return;
  const dedupKey = raw.cursor || `${raw.ts || ""}:${raw.agent || ""}:${raw.type || raw.event || ""}:${raw.message || raw.reason || ""}`;
  if (seenAlertIds.has(dedupKey)) return;
  seenAlertIds.add(dedupKey);

  state.alerts.push(raw);
  if (state.alerts.length > MAX_ALERT_ITEMS) {
    state.alerts.splice(0, state.alerts.length - MAX_ALERT_ITEMS);
  }
  if (isLive && state.activeTab !== "alerts") {
    state.unreadAlerts += 1;
    updateTabBadges();
  } else if (isLive && state.activeTab === "alerts") {
    renderAlertsAndProviders(document.getElementById("panel-alerts"), state, alertsHandlers);
  }
}

async function refreshAgents(signal) {
  if (!state.client) return;
  const agents = await state.client.listAgents({ signal });
  state.agents = agents;
  const colleagues = agents.filter((a) => a.port_type !== "api" && a.port_type !== "office");
  if (state.selectedAgent && !colleagues.some((a) => a.name === state.selectedAgent)) {
    state.selectedAgent = null;
    state.selectedContext = null;
  }
  if (!state.selectedAgent && colleagues.length > 0) {
    await selectAgent(colleagues[0].name, { render: false });
  } else if (state.selectedAgent) {
    const active = colleagues.find((a) => a.name === state.selectedAgent);
    if (active && isContextMemoryPort(active.port_type)) {
      await loadAgentContexts(active.name, { signal });
    }
  }
}

async function loadAgentContexts(agentName, { signal } = {}) {
  if (!state.client) return;
  try {
    const contexts = await state.client.listContexts(agentName, { signal });
    const existing = state.contextsByAgent[agentName] || [];
    // Preserve any newly-created local context that has not yet been committed to Redis
    const merged = new Set(contexts);
    if (state.selectedAgent === agentName && state.selectedContext) {
      merged.add(state.selectedContext);
    }
    for (const c of existing) {
      if (state.chatMessages[chatKey(agentName, c)]?.length) {
        merged.add(c);
      }
    }
    state.contextsByAgent[agentName] = [...merged].sort();
  } catch {
    // Non-fatal if agent has no context memory endpoint
  }
}

async function loadContextHistory(agentName, contextName) {
  if (!state.client || !contextName) return;
  state.loadingContext = true;
  renderAll();
  try {
    const turns = await state.client.getContextTurns(agentName, contextName, {
      signal: streamAbort?.signal,
    });
    const key = chatKey(agentName, contextName);
    state.chatMessages[key] = turns.map((t) => ({
      role: t.role === "assistant" ? "assistant" : "user",
      author: t.role === "assistant" ? agentName : "You",
      text: typeof t.content === "string" ? t.content : String(t.text || ""),
      ts: t.ts || t.completed_at || null,
      context: contextName,
    }));
  } catch (err) {
    // Context may be brand new (empty/404) — keep local timeline cleanly
    if (err && err.status !== 404) {
      showToast(`Could not load context #${contextName}: ${err.message}`, "error");
    }
  } finally {
    state.loadingContext = false;
    renderAll();
  }
}

async function selectAgent(agentName, { render = true } = {}) {
  state.selectedAgent = agentName;
  state.selectedContext = null;
  const agent = state.agents.find((a) => a.name === agentName);
  if (agent && isContextMemoryPort(agent.port_type)) {
    await loadAgentContexts(agentName, { signal: streamAbort?.signal });
  }
  closeMobileSidebar();
  if (render) renderAll();
}

async function refreshProviders(signal) {
  if (!state.client) return;
  try {
    state.providers = await state.client.listProviders({ signal });
  } catch {
    state.providers = [];
  }
}

async function refreshBoard(signal) {
  if (!state.client) return;
  try {
    const data = await state.client.getBoard({ signal });
    state.boards = Array.isArray(data.agents) ? data.agents : [];
  } catch {
    // keep previous board
  }
}

async function connectActiveOffice() {
  stopOfficeSession();
  const office = state.offices.find((o) => o.id === state.activeOfficeId);
  if (!office) {
    state.connection = "offline";
    state.connectionError = "";
    renderAll();
    return;
  }

  state.connection = "connecting";
  state.connectionError = "";
  renderAll();

  const abort = new AbortController();
  streamAbort = abort;
  const client = new OfficeClient({ baseUrl: office.url, token: office.token });
  state.client = client;

  try {
    const who = await client.whoami({ signal: abort.signal });
    if (abort.signal.aborted) return;
    state.whoami = who;
    state.connection = "online";
  } catch (err) {
    if (abort.signal.aborted) return;
    state.connection = "error";
    state.connectionError = err.message || "Connection failed";
    showToast(`Failed to connect to ${office.name}: ${state.connectionError}`, "error");
    renderAll();
    return;
  }

  // Initial snapshots in parallel
  const [apiSnap, feedSnap, alertSnap] = await Promise.allSettled([
    client.getApiMessages({ limit: 100, signal: abort.signal }),
    client.getOfficeMessages({ limit: 150, signal: abort.signal }),
    client.getAlerts({ limit: 100, signal: abort.signal }),
    refreshAgents(abort.signal),
    refreshProviders(abort.signal),
    refreshBoard(abort.signal),
  ]);

  if (abort.signal.aborted) return;

  let apiCursor = null;
  if (apiSnap.status === "fulfilled" && apiSnap.value) {
    for (const m of apiSnap.value.messages || []) ingestApiReply(m, false);
    apiCursor = apiSnap.value.next_cursor || null;
  }

  let feedCursor = null;
  if (feedSnap.status === "fulfilled" && feedSnap.value) {
    for (const m of feedSnap.value.messages || []) ingestFeedMessage(m, false);
    feedCursor = feedSnap.value.next_cursor || null;
  }

  let alertCursor = null;
  if (alertSnap.status === "fulfilled" && alertSnap.value) {
    for (const a of alertSnap.value.alerts || []) ingestAlert(a, false);
    alertCursor = alertSnap.value.next_cursor || null;
  }

  renderAll();

  // Start live Fetch+ReadableStream SSE subscriptions (Bearer header auth)
  client.streamApiMessages({
    after: apiCursor,
    signal: abort.signal,
    onEvent: (frame) => {
      if (frame.event === "error") return;
      ingestApiReply(frame.data, true);
    },
  });

  client.streamOfficeMessages({
    after: feedCursor,
    signal: abort.signal,
    onEvent: (frame) => {
      if (frame.event === "error") return;
      ingestFeedMessage(frame.data, true);
    },
  });

  client.streamAlerts({
    after: alertCursor,
    signal: abort.signal,
    onEvent: (frame) => {
      if (frame.event === "error") return;
      ingestAlert(frame.data, true);
    },
  });

  // Periodic lightweight roster + board sync
  pollTimer = setInterval(async () => {
    if (abort.signal.aborted || !state.client) return;
    try {
      await Promise.allSettled([refreshAgents(abort.signal), refreshBoard(abort.signal)]);
      if (!abort.signal.aborted) renderAll();
    } catch {
      // ignore transient poll failures
    }
  }, POLL_INTERVAL_MS);
}

function openOfficeModal() {
  openConnectOfficeModal({
    offices: state.offices,
    activeOfficeId: state.activeOfficeId,
    onSave: ({ name, url, token }) => {
      const id = `office-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
      state.offices = [...state.offices, { id, name, url, token }];
      state.activeOfficeId = id;
      saveOffices(state.offices);
      setActiveOfficeId(id);
      showToast(`Connected to ${name}`, "success");
      connectActiveOffice();
    },
    onSelect: (id) => {
      state.activeOfficeId = id;
      setActiveOfficeId(id);
      connectActiveOffice();
    },
    onDelete: (id) => {
      state.offices = state.offices.filter((o) => o.id !== id);
      saveOffices(state.offices);
      if (state.activeOfficeId === id) {
        state.activeOfficeId = state.offices[0] ? state.offices[0].id : null;
        setActiveOfficeId(state.activeOfficeId);
        connectActiveOffice();
      } else {
        renderAll();
      }
      showToast("Office removed");
    },
  });
}

function closeMobileSidebar() {
  document.getElementById("sidebar")?.classList.remove("is-open");
}

const sidebarHandlers = {
  onSelectAgent: async (agentName) => {
    setActiveTab("chat");
    await selectAgent(agentName, { render: true });
  },
  onReleaseAgent: (agentName) => {
    openConfirmModal({
      title: `Release ${agentName}?`,
      message: `This will retire agent "${agentName}" from this office (DELETE /agents/${agentName}).`,
      confirmLabel: "Release Agent",
      danger: true,
      onConfirm: async () => {
        await state.client.releaseAgent(agentName);
        showToast(`Released ${agentName}`, "success");
        await refreshAgents(streamAbort?.signal);
        renderAll();
      },
    });
  },
  onSelectContext: async (agentName, contextName) => {
    state.selectedAgent = agentName;
    state.selectedContext = contextName;
    setActiveTab("chat");
    closeMobileSidebar();
    if (contextName) {
      await loadContextHistory(agentName, contextName);
    } else {
      renderAll();
    }
  },
  onNewContext: (agentName) => {
    openNewContextModal({
      agent: agentName,
      onCreate: (ctx) => {
        const list = state.contextsByAgent[agentName] || [];
        if (!list.includes(ctx)) {
          state.contextsByAgent[agentName] = [...list, ctx].sort();
        }
        state.selectedAgent = agentName;
        state.selectedContext = ctx;
        setActiveTab("chat");
        renderAll();
      },
    });
  },
  onForgetContext: (agentName, ctx) => {
    openConfirmModal({
      title: `Forget context #${ctx}?`,
      message: `Delete all stored memory turns for "${agentName}" in context "${ctx}"?`,
      confirmLabel: "Forget",
      danger: true,
      onConfirm: async () => {
        await state.client.forgetContext(agentName, ctx);
        delete state.chatMessages[chatKey(agentName, ctx)];
        state.contextsByAgent[agentName] = (state.contextsByAgent[agentName] || []).filter((c) => c !== ctx);
        if (state.selectedAgent === agentName && state.selectedContext === ctx) {
          state.selectedContext = null;
        }
        showToast(`Forgot context #${ctx}`, "success");
        renderAll();
      },
    });
  },
};

const chatHandlers = {
  onOpenConnect: () => openOfficeModal(),
  onOpenHire: () => openHireFlow(),
  onDraftChange: (val) => {
    state.draft = val;
  },
  onReloadContext: (agentName, ctx) => loadContextHistory(agentName, ctx),
  onSendMessage: async (agentName, text, contextName) => {
    if (!state.client) return;
    const key = chatKey(agentName, contextName);
    if (!state.chatMessages[key]) state.chatMessages[key] = [];
    const entry = {
      role: "user",
      author: "You",
      text,
      ts: Date.now(),
      context: contextName,
      pending: true,
      stream_id: null,
      correlation_id: null,
    };
    state.chatMessages[key].push(entry);
    state.pendingByKey[key] = (state.pendingByKey[key] || 0) + 1;
    renderChat(document.getElementById("panel-chat"), state, chatHandlers);

    try {
      const resp = await state.client.sendMessage(agentName, {
        text,
        context: contextName,
        as: "api",
      });
      entry.stream_id = resp.stream_id || null;
      entry.correlation_id = resp.correlation_id || null;
      if (resp.stream_id) {
        sentCorrelationMap.set(resp.stream_id, { agent: agentName, context: contextName });
      }
      if (resp.correlation_id) {
        sentCorrelationMap.set(resp.correlation_id, { agent: agentName, context: contextName });
      }
    } catch (err) {
      entry.pending = false;
      if (state.pendingByKey[key] > 0) state.pendingByKey[key] -= 1;
      showToast(`Send failed: ${err.message}`, "error");
      renderChat(document.getElementById("panel-chat"), state, chatHandlers);
    }
  },
};

const feedHandlers = {
  onFeedFilterChange: (query, agent) => {
    state.feedFilterQuery = query;
    state.feedFilterAgent = agent;
    renderFeed(document.getElementById("panel-feed"), state, feedHandlers);
  },
};

const boardHandlers = {
  onBoardFilterChange: (agent) => {
    state.boardFilterAgent = agent;
    renderBoard(document.getElementById("panel-board"), state, boardHandlers);
  },
  onRefreshBoard: async () => {
    await refreshBoard(streamAbort?.signal);
    renderBoard(document.getElementById("panel-board"), state, boardHandlers);
  },
};

const alertsHandlers = {
  onRefreshProviders: async () => {
    await refreshProviders(streamAbort?.signal);
    renderAlertsAndProviders(document.getElementById("panel-alerts"), state, alertsHandlers);
  },
};

function openHireFlow() {
  if (!state.client || state.connection !== "online") {
    openOfficeModal();
    return;
  }
  openHireAgentModal({
    providers: state.providers,
    onHire: async (payload) => {
      await state.client.hireAgent(payload);
      showToast(`Hired ${payload.name} (${payload.cli}/${payload.port_type})`, "success");
      await refreshAgents(streamAbort?.signal);
      await selectAgent(payload.name, { render: true });
    },
  });
}

function wireStaticControls() {
  document.getElementById("office-select")?.addEventListener("change", (ev) => {
    const id = ev.target.value;
    if (id && id !== state.activeOfficeId) {
      state.activeOfficeId = id;
      setActiveOfficeId(id);
      connectActiveOffice();
    }
  });

  document.getElementById("add-office-btn")?.addEventListener("click", openOfficeModal);
  document.getElementById("manage-offices-btn")?.addEventListener("click", openOfficeModal);
  document.getElementById("hire-agent-btn")?.addEventListener("click", openHireFlow);

  document.getElementById("refresh-roster-btn")?.addEventListener("click", async () => {
    if (!state.client) return;
    await refreshAgents(streamAbort?.signal);
    renderAll();
  });

  document.getElementById("sidebar-open-btn")?.addEventListener("click", () => {
    document.getElementById("sidebar")?.classList.add("is-open");
  });
  document.getElementById("sidebar-close-btn")?.addEventListener("click", closeMobileSidebar);

  for (const btn of document.querySelectorAll(".tab-btn")) {
    btn.addEventListener("click", () => setActiveTab(btn.dataset.tab));
  }
}

function boot() {
  wireStaticControls();
  state.offices = loadOffices();
  const savedActive = getActiveOfficeId();
  state.activeOfficeId =
    savedActive && state.offices.some((o) => o.id === savedActive)
      ? savedActive
      : state.offices[0]
        ? state.offices[0].id
        : null;

  renderAll();
  if (state.activeOfficeId) {
    connectActiveOffice();
  } else {
    openOfficeModal();
  }
}

if (typeof document !== "undefined") {
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot, { once: true });
  } else {
    boot();
  }
}
