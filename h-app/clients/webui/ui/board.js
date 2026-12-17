import { clear, el, formatTimestamp } from "./dom.js";

function normalizeTicket(agent, raw, column) {
  if (typeof raw === "string") {
    return { agent, id: "", title: raw, column, outcome: null, created_by: null, notes: [] };
  }
  if (!raw || typeof raw !== "object") return null;
  return {
    agent,
    id: raw.id || "",
    title: raw.title || raw.description || "(untitled)",
    column,
    held: column === "hold",
    outcome: raw.outcome || null,
    created_by: raw.created_by || null,
    ts: raw.done_ts || raw.started_ts || raw.created_ts || null,
    notes: Array.isArray(raw.notes) ? raw.notes : [],
  };
}

export function renderBoard(panel, state, handlers) {
  clear(panel);

  const boards = Array.isArray(state.boards) ? state.boards : [];
  const agentNames = boards.map((b) => b.agent).filter(Boolean).sort();

  const agentSelect = el("select", {
    className: "select-input",
    "aria-label": "Filter task board by agent",
    onChange: (ev) => handlers.onBoardFilterChange(ev.target.value),
  });
  agentSelect.appendChild(el("option", { value: "", text: "All agents" }));
  for (const name of agentNames) {
    const opt = el("option", { value: name, text: name });
    if (state.boardFilterAgent === name) opt.selected = true;
    agentSelect.appendChild(opt);
  }

  const header = el("div", { className: "view-header" }, [
    el("div", { className: "view-header-title" }, [el("h2", { text: "Task Board" })]),
    el("div", { className: "toolbar-filters" }, [
      agentSelect,
      el("button", {
        type: "button",
        className: "btn btn-secondary btn-sm",
        text: "Refresh",
        onClick: handlers.onRefreshBoard,
      }),
    ]),
  ]);

  const todo = [];
  const doing = [];
  const done = [];

  for (const b of boards) {
    if (state.boardFilterAgent && b.agent !== state.boardFilterAgent) continue;
    for (const item of b.todo || []) {
      const t = normalizeTicket(b.agent, item, "todo");
      if (t) todo.push(t);
    }
    for (const item of b.hold || []) {
      const t = normalizeTicket(b.agent, item, "hold");
      if (t) todo.push(t);
    }
    for (const item of b.doing || []) {
      const t = normalizeTicket(b.agent, item, "doing");
      if (t) doing.push(t);
    }
    for (const item of b.done || []) {
      const t = normalizeTicket(b.agent, item, "done");
      if (t) done.push(t);
    }
  }

  const columns = [
    { key: "todo", title: "Todo / Hold", items: todo },
    { key: "doing", title: "Doing", items: doing },
    { key: "done", title: "Done", items: done },
  ];

  const grid = el("div", { className: "board-grid" });
  for (const col of columns) {
    const colEl = el("section", { className: `board-col board-col-${col.key}` }, [
      el("div", { className: "board-col-head" }, [
        el("span", { text: col.title }),
        el("span", { className: "count-pill", text: String(col.items.length) }),
      ]),
    ]);

    if (col.items.length === 0) {
      colEl.appendChild(
        el("div", { className: "field-help", text: "No tickets." })
      );
    } else {
      for (const ticket of col.items) {
        const meta = [el("span", { className: "badge badge-cli", text: ticket.agent })];
        if (ticket.id) meta.push(el("span", { text: `#${ticket.id.slice(0, 8)}` }));
        if (ticket.held) meta.push(el("span", { className: "badge badge-queue", text: "hold" }));
        if (ticket.outcome) {
          meta.push(
            el("span", {
              className: ticket.outcome === "failed" ? "badge btn-danger" : "badge badge-provider",
              text: ticket.outcome,
            })
          );
        }
        if (ticket.notes.length > 0) {
          meta.push(el("span", { text: `${ticket.notes.length} note${ticket.notes.length === 1 ? "" : "s"}` }));
        }
        if (ticket.ts) {
          meta.push(el("span", { text: formatTimestamp(ticket.ts) }));
        }

        colEl.appendChild(
          el("article", { className: "ticket-card" }, [
            el("div", { className: "ticket-title", text: ticket.title }),
            el("div", { className: "ticket-meta" }, meta),
          ])
        );
      }
    }
    grid.appendChild(colEl);
  }

  panel.appendChild(header);
  panel.appendChild(grid);
}
