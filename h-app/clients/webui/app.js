import {
  OfficeClient,
  getActiveOfficeId,
  isColleaguePort,
  loadOffices,
  normalizeMessageEvent,
  saveOffices,
  setActiveOfficeId,
} from "./api.js";
import {
  SessionCoordinator,
  clearAgentDrafts,
  clearContextDraft,
  clearOfficeDrafts,
  setScopedDraft,
} from "./session.js";
import { renderAlertsAndProviders } from "./ui/alerts.js";
import { renderBoard } from "./ui/board.js";
import { chatKey, renderChat } from "./ui/chat.js";
import { clear, isContextMemoryPort } from "./ui/dom.js";
import { renderFeed } from "./ui/feed.js";
import {
  closeModal,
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
  drafts: {}, // scoped by (officeId, agent, context)

  selectedAgent: null,
  selectedContext: null,
  loadingContext: false,

  feedFilterQuery: "",
  feedFilterAgent: "",
  boardFilterAgent: "",

  unreadFeed: 0,
  unreadAlerts: 0,
};

const session = new SessionCoordinator();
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

function clearWorkspacePanels() {
  for (const id of ["panel-chat", "panel-feed", "panel-board", "panel-alerts"]) {
    const panel = document.getElementById(id);
    if (panel) {
      clear(panel);
      delete panel.dataset.draftKey;
    }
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

function stopLiveStreams() {
  session.end();
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
}

function stopOfficeSession() {
  stopLiveStreams();
  closeModal();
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
  state.feedFilterQuery = "";
  state.feedFilterAgent = "";
  state.boardFilterAgent = "";
  state.unreadFeed = 0;
  state.unreadAlerts = 0;
  seenApiMessageIds.clear();
  seenFeedMessageIds.clear();
  seenAlertIds.clear();
  sentCorrelationMap.clear();
  clearWorkspacePanels();
}

function attachFrameCursor(frame) {
  if (frame && frame.id && frame.data && typeof frame.data === "object" && !frame.data.cursor) {
    return { ...frame.data, cursor: frame.id };
  }
  return frame ? frame.data : null;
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
      if (
        list[i].pending &&
        (list[i].stream_id === msg.in_reply_to || list[i].correlation_id === msg.correlation_id)
      ) {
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
  const dedupKey =
    raw.cursor ||
    `${raw.ts || ""}:${raw.agent || ""}:${raw.type || raw.event || ""}:${raw.message || raw.reason || ""}`;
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

async function refreshAgents(gen, signal) {
  const client = state.client;
  if (!client || !session.isCurrent(gen)) return;
  const agents = await client.listAgents({ signal });
  if (!session.isCurrent(gen)) return;

  state.agents = agents;
  const colleagues = agents.filter((a) => isColleaguePort(a.port_type));
  if (state.selectedAgent && !colleagues.some((a) => a.name === state.selectedAgent)) {
    state.selectedAgent = null;
    state.selectedContext = null;
  }
  if (!state.selectedAgent && colleagues.length > 0) {
    await selectAgent(colleagues[0].name, { render: false, gen, signal });
  } else if (state.selectedAgent) {
    const active = colleagues.find((a) => a.name === state.selectedAgent);
    if (active && isContextMemoryPort(active.port_type)) {
      await loadAgentContexts(active.name, { gen, signal });
    }
  }
}

async function loadAgentContexts(agentName, { gen = session.generation, signal = session.signal } = {}) {
  const client = state.client;
  if (!client || !session.isCurrent(gen)) return;
  try {
    const contexts = await client.listContexts(agentName, { signal });
    if (!session.isCurrent(gen)) return;
    const existing = state.contextsByAgent[agentName] || [];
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
  const { gen, signal } = session.snapshot();
  const client = state.client;
  if (!client || !contextName || !session.isCurrent(gen)) return;
  state.loadingContext = true;
  renderAll();
  try {
    const turns = await client.getContextTurns(agentName, contextName, { signal });
    if (!session.isCurrent(gen)) return;
    const key = chatKey(agentName, contextName);
    state.chatMessages[key] = turns.map((t) => ({
      role: t.role === "assistant" ? "assistant" : "user",
      author: t.role === "assistant" ? agentName : "You",
      text: typeof t.content === "string" ? t.content : String(t.text || ""),
      ts: t.ts || t.completed_at || null,
      context: contextName,
    }));
  } catch (err) {
    if (!session.isCurrent(gen) || (err && err.name === "AbortError")) return;
    if (err && err.status !== 404) {
      showToast(`Could not load context #${contextName}: ${err.message}`, "error");
    }
  } finally {
    if (session.isCurrent(gen)) {
      state.loadingContext = false;
      renderAll();
    }
  }
}

async function selectAgent(agentName, { render = true, gen = session.generation, signal = session.signal } = {}) {
  if (!session.isCurrent(gen)) return;
  state.selectedAgent = agentName;
  state.selectedContext = null;
  const agent = state.agents.find((a) => a.name === agentName);
  if (agent && isContextMemoryPort(agent.port_type)) {
    await loadAgentContexts(agentName, { gen, signal });
    if (!session.isCurrent(gen)) return;
  }
  closeMobileSidebar();
  if (render) renderAll();
}

async function refreshProviders(gen, signal) {
  const client = state.client;
  if (!client || !session.isCurrent(gen)) return;
  try {
    const providers = await client.listProviders({ signal });
    if (!session.isCurrent(gen)) return;
    state.providers = providers;
  } catch {
    if (session.isCurrent(gen)) state.providers = [];
  }
}

async function refreshBoard(gen, signal) {
  const client = state.client;
  if (!client || !session.isCurrent(gen)) return;
  try {
    const data = await client.getBoard({ signal });
    if (!session.isCurrent(gen)) return;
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

  const { gen, signal } = session.begin();
  const client = new OfficeClient({ baseUrl: office.url, token: office.token });
  state.client = client;

  try {
    const who = await client.whoami({ signal });
    if (!session.isCurrent(gen)) return;
    state.whoami = who;
    state.connection = "online";
  } catch (err) {
    if (!session.isCurrent(gen) || (err && err.name === "AbortError")) return;
    state.connection = "error";
    state.connectionError = err.message || "Connection failed";
    showToast(`Failed to connect to ${office.name}: ${state.connectionError}`, "error");
    renderAll();
    return;
  }

  // Initial snapshots in parallel
  const [apiSnap, feedSnap, alertSnap] = await Promise.allSettled([
    client.getApiMessages({ limit: 100, signal }),
    client.getOfficeMessages({ limit: 150, signal }),
    client.getAlerts({ limit: 100, signal }),
    refreshAgents(gen, signal),
    refreshProviders(gen, signal),
    refreshBoard(gen, signal),
  ]);

  if (!session.isCurrent(gen)) return;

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

  // Start live Fetch+ReadableStream SSE subscriptions (Bearer header auth + ?after=)
  client.streamApiMessages({
    after: apiCursor,
    signal,
    onEvent: (frame) => {
      if (!session.isCurrent(gen) || frame.event === "error") return;
      ingestApiReply(attachFrameCursor(frame), true);
    },
  });

  client.streamOfficeMessages({
    after: feedCursor,
    signal,
    onEvent: (frame) => {
      if (!session.isCurrent(gen) || frame.event === "error") return;
      ingestFeedMessage(attachFrameCursor(frame), true);
    },
  });

  client.streamAlerts({
    after: alertCursor,
    signal,
    onEvent: (frame) => {
      if (!session.isCurrent(gen) || frame.event === "error") return;
      ingestAlert(attachFrameCursor(frame), true);
    },
  });

  // Periodic lightweight roster + board sync
  pollTimer = setInterval(async () => {
    if (!session.isCurrent(gen) || !state.client) return;
    try {
      await Promise.allSettled([refreshAgents(gen, signal), refreshBoard(gen, signal)]);
      if (session.isCurrent(gen)) renderAll();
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
      clearOfficeDrafts(state.drafts, id);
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
    const officeId = state.activeOfficeId;
    const { gen, signal } = session.snapshot();
    const client = state.client;
    if (!client || !session.isCurrent(gen)) return;

    openConfirmModal({
      title: `Release ${agentName}?`,
      message: `This will retire agent "${agentName}" from this office (DELETE /agents/${agentName}).`,
      confirmLabel: "Release Agent",
      danger: true,
      onConfirm: async () => {
        if (!session.isCurrent(gen)) return;
        await client.releaseAgent(agentName, { signal });
        if (!session.isCurrent(gen)) return;
        clearAgentDrafts(state.drafts, officeId, agentName);
        showToast(`Release queued for ${agentName}`, "success");
        await refreshAgents(gen, signal);
        if (session.isCurrent(gen)) renderAll();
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
    const { gen } = session.snapshot();
    openNewContextModal({
      agent: agentName,
      onCreate: (ctx) => {
        if (!session.isCurrent(gen)) return;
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
    const officeId = state.activeOfficeId;
    const { gen, signal } = session.snapshot();
    const client = state.client;
    if (!client || !session.isCurrent(gen)) return;

    openConfirmModal({
      title: `Forget context #${ctx}?`,
      message: `Delete all stored memory turns for "${agentName}" in context "${ctx}"?`,
      confirmLabel: "Forget",
      danger: true,
      onConfirm: async () => {
        if (!session.isCurrent(gen)) return;
        await client.forgetContext(agentName, ctx, { signal });
        if (!session.isCurrent(gen)) return;
        delete state.chatMessages[chatKey(agentName, ctx)];
        clearContextDraft(state.drafts, officeId, agentName, ctx);
        state.contextsByAgent[agentName] = (state.contextsByAgent[agentName] || []).filter(
          (c) => c !== ctx
        );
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
  onDraftChange: (agentName, contextName, val) => {
    setScopedDraft(state.drafts, state.activeOfficeId, agentName, contextName, val);
  },
  onReloadContext: (agentName, ctx) => loadContextHistory(agentName, ctx),
  onSendMessage: async (agentName, text, contextName) => {
    const { gen, signal } = session.snapshot();
    const client = state.client;
    if (!client || !session.isCurrent(gen)) return;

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

    await session.run(
      (sig) => client.sendMessage(agentName, { text, context: contextName }, { signal: sig }),
      {
        onSuccess: (resp) => {
          entry.stream_id = resp.stream_id || null;
          entry.correlation_id = resp.correlation_id || null;
          if (resp.stream_id) {
            sentCorrelationMap.set(resp.stream_id, { agent: agentName, context: contextName });
          }
          if (resp.correlation_id) {
            sentCorrelationMap.set(resp.correlation_id, { agent: agentName, context: contextName });
          }
        },
        onError: (err) => {
          entry.pending = false;
          if (state.pendingByKey[key] > 0) state.pendingByKey[key] -= 1;
          showToast(`Send failed: ${err.message}`, "error");
          if (state.activeTab === "chat") {
            renderChat(document.getElementById("panel-chat"), state, chatHandlers);
          }
        },
      }
    );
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
    const { gen, signal } = session.snapshot();
    if (!session.isCurrent(gen)) return;
    await refreshBoard(gen, signal);
    if (session.isCurrent(gen) && state.activeTab === "board") {
      renderBoard(document.getElementById("panel-board"), state, boardHandlers);
    }
  },
};

const alertsHandlers = {
  onRefreshProviders: async () => {
    const { gen, signal } = session.snapshot();
    if (!session.isCurrent(gen)) return;
    await refreshProviders(gen, signal);
    if (session.isCurrent(gen) && state.activeTab === "alerts") {
      renderAlertsAndProviders(document.getElementById("panel-alerts"), state, alertsHandlers);
    }
  },
};

function openHireFlow() {
  const { gen, signal } = session.snapshot();
  const client = state.client;
  if (!client || state.connection !== "online" || !session.isCurrent(gen)) {
    openOfficeModal();
    return;
  }
  openHireAgentModal({
    providers: state.providers,
    onHire: async (payload) => {
      if (!session.isCurrent(gen)) return;
      await client.hireAgent(payload, { signal });
      if (!session.isCurrent(gen)) return;
      showToast(`Hire queued for ${payload.name} (${payload.cli}/${payload.port_type})`, "success");
      await refreshAgents(gen, signal);
      if (!session.isCurrent(gen)) return;
      await selectAgent(payload.name, { render: true, gen, signal });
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
    const { gen, signal } = session.snapshot();
    if (!state.client || !session.isCurrent(gen)) return;
    await refreshAgents(gen, signal);
    if (session.isCurrent(gen)) renderAll();
  });

  document.getElementById("sidebar-open-btn")?.addEventListener("click", () => {
    document.getElementById("sidebar")?.classList.add("is-open");
  });
  document.getElementById("sidebar-close-btn")?.addEventListener("click", closeMobileSidebar);

  for (const btn of document.querySelectorAll(".tab-btn")) {
    btn.addEventListener("click", () => setActiveTab(btn.dataset.tab));
  }

  // Abort active SSE streams, timers, and open modal probes on pagehide; restore on BFCache pageshow
  window.addEventListener("pagehide", () => {
    stopLiveStreams();
    closeModal();
  });
  window.addEventListener("pageshow", (ev) => {
    if (ev.persisted && state.activeOfficeId) {
      connectActiveOffice();
    }
  });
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
