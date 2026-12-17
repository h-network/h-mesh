import { isColleaguePort } from "../api.js";
import { clear, el, isContextMemoryPort } from "./dom.js";

function statusClass(presence) {
  const s = String(presence || "unknown").toLowerCase();
  if (s === "ready" || s === "online" || s === "active") return "status-ready";
  if (s === "busy" || s === "working" || s === "running") return "status-busy";
  if (s === "idle") return "status-idle";
  return "status-unknown";
}

function modeBadgeClass(portType) {
  if (portType === "headless") return "badge badge-mode-headless";
  if (portType === "openshell") return "badge badge-mode-openshell";
  return "badge";
}

export function renderSidebar(state, handlers) {
  const select = document.getElementById("office-select");
  const pill = document.getElementById("connection-pill");
  const meta = document.getElementById("office-meta");
  const countEl = document.getElementById("agent-count");
  const listEl = document.getElementById("agent-list");

  // Office selector
  clear(select);
  if (state.offices.length === 0) {
    select.appendChild(el("option", { value: "", text: "No offices configured" }));
    select.disabled = true;
  } else {
    select.disabled = false;
    for (const office of state.offices) {
      const opt = el("option", { value: office.id, text: office.name });
      if (office.id === state.activeOfficeId) opt.selected = true;
      select.appendChild(opt);
    }
  }

  // Connection pill + metadata
  const connMap = {
    online: ["Connected", "conn-pill conn-online"],
    connecting: ["Connecting…", "conn-pill conn-connecting"],
    error: ["Error", "conn-pill conn-error"],
    offline: ["Disconnected", "conn-pill conn-offline"],
  };
  const [label, cls] = connMap[state.connection] || connMap.offline;
  pill.textContent = label;
  pill.className = cls;

  if (state.whoami && state.whoami.office) {
    const activeOffice = state.offices.find((o) => o.id === state.activeOfficeId);
    meta.textContent = `${state.whoami.office} · ${activeOffice ? activeOffice.url : ""}`;
  } else if (state.connectionError) {
    meta.textContent = state.connectionError;
  } else {
    meta.textContent = "Connect an office to begin";
  }

  // Restrict colleague roster strictly to tmux, headless, and openshell ports
  const colleagues = state.agents.filter((a) => isColleaguePort(a.port_type));
  countEl.textContent = String(colleagues.length);

  clear(listEl);
  if (state.connection !== "online" && colleagues.length === 0) {
    listEl.appendChild(
      el("div", { className: "empty-state" }, [
        el("p", { text: "No active office connection." }),
      ])
    );
    return;
  }

  if (colleagues.length === 0) {
    listEl.appendChild(
      el("div", { className: "empty-state" }, [
        el("p", { text: "No agents hired yet. Click + Hire to add one." }),
      ])
    );
    return;
  }

  for (const agent of colleagues) {
    const isSelected = state.selectedAgent === agent.name;
    const badges = [];
    if (agent.cli) badges.push(el("span", { className: "badge badge-cli", text: agent.cli }));
    if (agent.port_type && agent.port_type !== "unknown") {
      badges.push(el("span", { className: modeBadgeClass(agent.port_type), text: agent.port_type }));
    }
    if (agent.provider) {
      badges.push(el("span", { className: "badge badge-provider", text: agent.provider }));
    }
    if (agent.queued > 0) {
      badges.push(el("span", { className: "badge badge-queue", text: `queued:${agent.queued}` }));
    }

    const group = el("div", {
      className: `agent-group${isSelected ? " is-selected" : ""}`,
      role: "listitem",
    });

    const card = el("div", { className: "agent-card" }, [
      el(
        "button",
        {
          type: "button",
          className: "agent-main",
          onClick: () => handlers.onSelectAgent(agent.name),
        },
        [
          el("div", { className: "agent-name-row" }, [
            el("span", {
              className: `status-dot ${statusClass(agent.presence)}`,
              title: `Status: ${agent.presence}`,
            }),
            el("span", { className: "agent-name", text: agent.name }),
          ]),
          el("div", { className: "badge-row" }, badges),
        ]
      ),
      el("button", {
        type: "button",
        className: "icon-btn agent-release-btn",
        title: `Release ${agent.name}`,
        "aria-label": `Release ${agent.name}`,
        text: "×",
        onClick: (ev) => {
          ev.stopPropagation();
          handlers.onReleaseAgent(agent.name);
        },
      }),
    ]);

    group.appendChild(card);

    // Inline contexts drawer for selected context-memory agents (headless / openshell)
    if (isSelected && isContextMemoryPort(agent.port_type)) {
      const contexts = state.contextsByAgent[agent.name] || [];
      const activeCtx = state.selectedContext;

      const drawer = el("div", { className: "contexts-drawer" }, [
        el("div", { className: "contexts-header" }, [
          el("span", { text: "Contexts" }),
          el("button", {
            type: "button",
            className: "btn btn-ghost btn-sm",
            text: "+ New",
            onClick: () => handlers.onNewContext(agent.name),
          }),
        ]),
        el("div", { className: `context-item${activeCtx === null ? " is-active" : ""}` }, [
          el("button", {
            type: "button",
            className: "context-select-btn",
            text: "One-off / stateless",
            onClick: () => handlers.onSelectContext(agent.name, null),
          }),
        ]),
      ]);

      for (const ctx of contexts) {
        drawer.appendChild(
          el("div", { className: `context-item${activeCtx === ctx ? " is-active" : ""}` }, [
            el("button", {
              type: "button",
              className: "context-select-btn",
              text: `# ${ctx}`,
              title: ctx,
              onClick: () => handlers.onSelectContext(agent.name, ctx),
            }),
            el("button", {
              type: "button",
              className: "context-forget-btn",
              title: `Forget context ${ctx}`,
              "aria-label": `Forget context ${ctx}`,
              text: "Forget",
              onClick: (ev) => {
                ev.stopPropagation();
                handlers.onForgetContext(agent.name, ctx);
              },
            }),
          ])
        );
      }

      group.appendChild(drawer);
    }

    listEl.appendChild(group);
  }
}
