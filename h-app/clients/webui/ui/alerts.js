import { clear, el, formatTimestamp } from "./dom.js";

export function renderAlertsAndProviders(panel, state, handlers) {
  clear(panel);

  const header = el("div", { className: "view-header" }, [
    el("div", { className: "view-header-title" }, [
      el("h2", { text: "Alerts & Providers" }),
    ]),
    el("div", { className: "section-actions" }, [
      el("button", {
        type: "button",
        className: "btn btn-secondary btn-sm",
        text: "Refresh Providers",
        onClick: handlers.onRefreshProviders,
      }),
    ]),
  ]);

  // Watchdog Alerts box
  const alertsBox = el("section", { className: "panel-box" }, [
    el("div", { className: "section-row" }, [
      el("h3", { text: "Watchdog Alerts" }),
      el("span", { className: "count-pill", text: String(state.alerts.length) }),
    ]),
  ]);

  if (state.alerts.length === 0) {
    alertsBox.appendChild(
      el("p", {
        className: "field-help",
        text: "No watchdog alerts. Live alerts stream automatically from /alerts/stream.",
      })
    );
  } else {
    for (let i = state.alerts.length - 1; i >= 0; i -= 1) {
      const a = state.alerts[i];
      const level = String(a.level || a.severity || "warning").toLowerCase();
      const title = a.type || a.kind || a.event || "alert";
      const msg = a.message || a.detail || a.reason || JSON.stringify(a);
      const headParts = [el("span", { className: "badge", text: title })];
      if (a.agent) headParts.push(el("span", { className: "badge badge-cli", text: a.agent }));
      if (a.ts) headParts.push(el("span", { className: "feed-ts", text: formatTimestamp(a.ts) }));

      alertsBox.appendChild(
        el("article", { className: `alert-item level-${level}` }, [
          el("div", { className: "badge-row" }, headParts),
          el("div", { text: msg }),
        ])
      );
    }
  }

  // Providers box
  const providersBox = el("section", { className: "panel-box" }, [
    el("div", { className: "section-row" }, [
      el("h3", { text: "Configured Model Providers" }),
      el("span", { className: "count-pill", text: String(state.providers.length) }),
    ]),
  ]);

  if (state.providers.length === 0) {
    providersBox.appendChild(
      el("p", {
        className: "field-help",
        text: "No local model providers configured in this office (agents use vendor defaults).",
      })
    );
  } else {
    const tbody = el("tbody");
    for (const p of state.providers) {
      const hasToken = Boolean(p.has_token);
      tbody.appendChild(
        el("tr", null, [
          el("td", { className: "mono", text: p.name || "" }),
          el("td", { className: "mono", text: p.url || "" }),
          el("td", { className: "mono", text: p.model || "—" }),
          el("td", { className: "mono", text: p.small_model || "—" }),
          el("td", null, [
            el("span", {
              className: hasToken ? "badge badge-provider" : "badge",
              text: hasToken ? "token set" : "none",
            }),
          ]),
        ])
      );
    }
    providersBox.appendChild(
      el("table", { className: "data-table" }, [
        el("thead", null, [
          el("tr", null, [
            el("th", { text: "Name" }),
            el("th", { text: "URL" }),
            el("th", { text: "Model" }),
            el("th", { text: "Small Model" }),
            el("th", { text: "Token" }),
          ]),
        ]),
        tbody,
      ])
    );
  }

  panel.appendChild(header);
  panel.appendChild(el("div", { className: "split-scroll" }, [alertsBox, providersBox]));
}
