import { getScopedDraft } from "../session.js";
import { clear, el, formatTimestamp, isContextMemoryPort, markdownEl } from "./dom.js";

export function chatKey(agent, context) {
  return `${agent}::${context || "__stateless__"}`;
}

export function renderChat(panel, state, handlers) {
  const prevInput = panel.querySelector("#chat-composer-input");
  const prevRenderedKey = panel.dataset.draftKey || "";
  const hadFocus = document.activeElement === prevInput;

  clear(panel);
  delete panel.dataset.draftKey;

  if (state.connection !== "online") {
    panel.appendChild(
      el("div", { className: "empty-state" }, [
        el("h3", { text: "Connect an H-MESH Office" }),
        el("p", {
          text: "Add an office endpoint and API token to chat with headless, OpenShell, or tmux agents.",
        }),
        el("button", {
          type: "button",
          className: "btn btn-primary",
          text: "+ Connect Office",
          onClick: handlers.onOpenConnect,
        }),
      ])
    );
    return;
  }

  const agent = state.agents.find((a) => a.name === state.selectedAgent);
  if (!agent) {
    panel.appendChild(
      el("div", { className: "empty-state" }, [
        el("h3", { text: "Select an agent" }),
        el("p", {
          text: "Pick an agent from the sidebar or hire a new headless/openshell agent to start a conversation.",
        }),
        el("button", {
          type: "button",
          className: "btn btn-primary",
          text: "+ Hire Agent",
          onClick: handlers.onOpenHire,
        }),
      ])
    );
    return;
  }

  const supportsContext = isContextMemoryPort(agent.port_type);
  const activeContext = supportsContext ? state.selectedContext : null;
  const key = chatKey(agent.name, activeContext);
  const currentDraftScope = `${state.activeOfficeId || ""}::${key}`;
  const draftValue = getScopedDraft(state.drafts, state.activeOfficeId, agent.name, activeContext);
  panel.dataset.draftKey = currentDraftScope;

  const messages = state.chatMessages[key] || [];
  const pendingCount = state.pendingByKey[key] || 0;

  // Header
  const headerBadges = [];
  if (agent.cli) headerBadges.push(el("span", { className: "badge badge-cli", text: agent.cli }));
  if (agent.port_type) {
    headerBadges.push(
      el("span", {
        className:
          agent.port_type === "headless"
            ? "badge badge-mode-headless"
            : agent.port_type === "openshell"
              ? "badge badge-mode-openshell"
              : "badge",
        text: agent.port_type,
      })
    );
  }
  if (agent.provider) {
    headerBadges.push(el("span", { className: "badge badge-provider", text: agent.provider }));
  }
  if (supportsContext) {
    headerBadges.push(
      el("span", {
        className: "badge",
        text: activeContext ? `context: ${activeContext}` : "one-off / stateless",
      })
    );
  }
  if (agent.queued > 0) {
    headerBadges.push(el("span", { className: "badge badge-queue", text: `queued:${agent.queued}` }));
  }

  const header = el("div", { className: "view-header" }, [
    el("div", { className: "view-header-title" }, [
      el("h2", { text: agent.name }),
      ...headerBadges,
    ]),
    el("div", { className: "section-actions" }, [
      supportsContext && activeContext
        ? el("button", {
            type: "button",
            className: "btn btn-ghost btn-sm",
            text: "Reload History",
            onClick: () => handlers.onReloadContext(agent.name, activeContext),
          })
        : null,
    ]),
  ]);

  // Timeline
  const timeline = el("div", { className: "chat-timeline" });
  if (state.loadingContext) {
    timeline.appendChild(
      el("div", { className: "empty-state" }, [el("p", { text: "Loading conversation history…" })])
    );
  } else if (messages.length === 0) {
    timeline.appendChild(
      el("div", { className: "empty-state" }, [
        el("h3", {
          text: activeContext ? `Context #${activeContext}` : `Message ${agent.name}`,
        }),
        el("p", {
          text: activeContext
            ? "No turns stored in this context yet. Send a message below to start."
            : supportsContext
              ? "Stateless one-off mode: each turn runs cleanly without saved memory. Pick or create a context in the sidebar for multi-turn memory."
              : "Messages are sent via the office API and replies stream back here in real time.",
        }),
      ])
    );
  } else {
    for (const msg of messages) {
      const isUser = msg.role === "user";
      const metaParts = [
        el("strong", { text: isUser ? "You" : msg.author || agent.name }),
      ];
      if (msg.ts) metaParts.push(el("span", { text: formatTimestamp(msg.ts) }));
      if (msg.pending) metaParts.push(el("span", { className: "badge badge-queue", text: "queued" }));
      if (msg.context) metaParts.push(el("span", { className: "badge", text: `#${msg.context}` }));

      timeline.appendChild(
        el("article", { className: `chat-bubble ${isUser ? "role-user" : "role-assistant"}` }, [
          el("div", { className: "chat-bubble-meta" }, metaParts),
          markdownEl(msg.text),
        ])
      );
    }
  }

  // Composer
  const textarea = el("textarea", {
    id: "chat-composer-input",
    className: "textarea-input",
    rows: "2",
    placeholder: activeContext
      ? `Message ${agent.name} in #${activeContext}…`
      : `Message ${agent.name}…`,
    "aria-label": `Message ${agent.name}`,
  });
  textarea.value = draftValue;
  textarea.addEventListener("input", () => {
    handlers.onDraftChange(agent.name, activeContext, textarea.value);
  });

  const submit = () => {
    const text = textarea.value.trim();
    if (!text) return;
    textarea.value = "";
    handlers.onDraftChange(agent.name, activeContext, "");
    handlers.onSendMessage(agent.name, text, activeContext);
  };

  textarea.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" && !ev.shiftKey) {
      ev.preventDefault();
      submit();
    }
  });

  const statusText =
    pendingCount > 0 || agent.presence === "busy" || agent.queued > 0
      ? `Agent ${agent.presence === "busy" ? "busy" : "working"}${agent.queued > 0 ? ` · ${agent.queued} queued` : ""}${pendingCount > 0 ? ` · awaiting ${pendingCount} reply` : ""}`
      : "Enter to send · Shift+Enter for newline";

  const composer = el("form", {
    className: "chat-composer",
    onSubmit: (ev) => {
      ev.preventDefault();
      submit();
    },
  }, [
    el("div", { className: "composer-row" }, [
      textarea,
      el("button", { type: "submit", className: "btn btn-primary", text: "Send" }),
    ]),
    el("div", { className: "composer-hint" }, [
      el("span", { text: statusText }),
      el("span", { text: activeContext ? `Memory: #${activeContext}` : "Stateless" }),
    ]),
  ]);

  panel.appendChild(header);
  panel.appendChild(timeline);
  panel.appendChild(composer);

  timeline.scrollTop = timeline.scrollHeight;
  if (hadFocus && prevRenderedKey === currentDraftScope) {
    textarea.focus();
  }
}
