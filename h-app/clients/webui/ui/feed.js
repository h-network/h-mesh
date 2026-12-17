import { clear, el, formatTimestamp, markdownEl } from "./dom.js";

export function renderFeed(panel, state, handlers) {
  const prevSearch = panel.querySelector("#feed-search-input");
  const hadSearchFocus = document.activeElement === prevSearch;
  const cursorPos = prevSearch ? prevSearch.selectionStart : null;

  clear(panel);

  // Collect all known agent names for filter dropdown
  const knownAgents = new Set(state.agents.map((a) => a.name));
  for (const item of state.feedMessages) {
    if (item.source) knownAgents.add(item.source);
    if (item.destination) knownAgents.add(item.destination);
  }
  const sortedAgents = [...knownAgents].sort();

  const searchInput = el("input", {
    id: "feed-search-input",
    type: "search",
    className: "text-input",
    placeholder: "Search messages…",
    value: state.feedFilterQuery,
    "aria-label": "Search office feed",
    onInput: (ev) => handlers.onFeedFilterChange(ev.target.value, state.feedFilterAgent),
  });

  const agentSelect = el("select", {
    className: "select-input",
    "aria-label": "Filter feed by agent",
    onChange: (ev) => handlers.onFeedFilterChange(state.feedFilterQuery, ev.target.value),
  });
  agentSelect.appendChild(el("option", { value: "", text: "All agents" }));
  for (const name of sortedAgents) {
    const opt = el("option", { value: name, text: name });
    if (state.feedFilterAgent === name) opt.selected = true;
    agentSelect.appendChild(opt);
  }

  const header = el("div", { className: "view-header" }, [
    el("div", { className: "view-header-title" }, [
      el("h2", { text: "Office Feed" }),
      el("span", { className: "count-pill", text: String(state.feedMessages.length) }),
    ]),
    el("div", { className: "toolbar-filters" }, [searchInput, agentSelect]),
  ]);

  const query = state.feedFilterQuery.trim().toLowerCase();
  const agentFilter = state.feedFilterAgent;

  const filtered = state.feedMessages.filter((msg) => {
    if (agentFilter && msg.source !== agentFilter && msg.destination !== agentFilter) {
      return false;
    }
    if (query) {
      const haystack = `${msg.source} ${msg.destination} ${msg.context || ""} ${msg.text}`.toLowerCase();
      if (!haystack.includes(query)) return false;
    }
    return true;
  });

  const list = el("div", { className: "feed-list" });
  if (filtered.length === 0) {
    list.appendChild(
      el("div", { className: "empty-state" }, [
        el("h3", { text: state.feedMessages.length === 0 ? "No traffic yet" : "No matching messages" }),
        el("p", {
          text:
            state.feedMessages.length === 0
              ? "Inter-agent messages across this office stream here live via /messages/stream."
              : "Adjust your search query or agent filter.",
        }),
      ])
    );
  } else {
    // Newest first for immediate live visibility
    for (let i = filtered.length - 1; i >= 0; i -= 1) {
      const msg = filtered[i];
      const routeChildren = [
        el("span", { className: "feed-src", text: msg.source }),
        el("span", { className: "feed-arrow", text: "→" }),
        el("span", { className: "feed-dst", text: msg.destination }),
      ];
      if (msg.context) {
        routeChildren.push(el("span", { className: "badge badge-cli", text: `#${msg.context}` }));
      }
      if (msg.kind && msg.kind !== "Message") {
        routeChildren.push(el("span", { className: "badge", text: msg.kind }));
      }

      list.appendChild(
        el("article", { className: "feed-card" }, [
          el("div", { className: "feed-card-head" }, [
            el("div", { className: "feed-route" }, routeChildren),
            el("span", { className: "feed-ts", text: formatTimestamp(msg.ts) }),
          ]),
          markdownEl(msg.text || "(empty)"),
        ])
      );
    }
  }

  panel.appendChild(header);
  panel.appendChild(list);

  if (hadSearchFocus) {
    searchInput.focus();
    if (cursorPos !== null) {
      searchInput.setSelectionRange(cursorPos, cursorPos);
    }
  }
}
