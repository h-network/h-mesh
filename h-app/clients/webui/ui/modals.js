import { OfficeClient, normalizeBaseUrl } from "../api.js";
import { SessionCoordinator } from "../session.js";
import { clear, el, isValidAgentName, isValidContextId } from "./dom.js";

const modalSession = new SessionCoordinator();
let currentClose = null;
let currentBackdrop = null;

export function closeModal() {
  modalSession.end();
  const root = document.getElementById("modal-root");
  if (!root) return;
  if (currentBackdrop) {
    root.removeEventListener("click", currentBackdrop);
    currentBackdrop = null;
  }
  clear(root);
  root.classList.add("is-hidden");
  root.setAttribute("aria-hidden", "true");
  if (currentClose) {
    document.removeEventListener("keydown", currentClose);
    currentClose = null;
  }
}

function openModal(title, bodyNodes, { allowDismiss = true } = {}) {
  closeModal();
  const modal = modalSession.begin();
  const root = document.getElementById("modal-root");
  const card = el("div", { className: "modal-card", role: "dialog", "aria-modal": "true" }, [
    el("div", { className: "modal-head" }, [
      el("h3", { text: title }),
      allowDismiss
        ? el("button", {
            type: "button",
            className: "icon-btn",
            "aria-label": "Close modal",
            text: "×",
            onClick: closeModal,
          })
        : null,
    ]),
    ...bodyNodes,
  ]);

  currentBackdrop = (ev) => {
    if (allowDismiss && ev.target === root) closeModal();
  };
  root.addEventListener("click", currentBackdrop);

  currentClose = (ev) => {
    if (allowDismiss && ev.key === "Escape") closeModal();
  };
  document.addEventListener("keydown", currentClose);

  root.appendChild(card);
  root.classList.remove("is-hidden");
  root.setAttribute("aria-hidden", "false");

  const firstInput = card.querySelector("input, select, textarea, button");
  if (firstInput) firstInput.focus();
  return modal;
}

export function openConnectOfficeModal({ offices, activeOfficeId, onSave, onDelete, onSelect }) {
  const errorBox = el("div", { className: "form-error is-hidden" });
  const nameInput = el("input", {
    id: "office-name-input",
    type: "text",
    className: "text-input",
    placeholder: "e.g. Local Office",
    required: true,
  });
  const urlInput = el("input", {
    id: "office-url-input",
    type: "text",
    className: "text-input",
    placeholder: "http://127.0.0.1:8080 or /api",
    value: "http://127.0.0.1:8080",
    required: true,
  });
  const tokenInput = el("input", {
    id: "office-token-input",
    type: "password",
    className: "text-input",
    placeholder: "Bearer API token",
    autocomplete: "off",
  });
  const submitBtn = el("button", {
    type: "submit",
    className: "btn btn-primary",
    text: "Verify & Connect",
  });

  let modal = null;
  const form = el(
    "form",
    {
      className: "form-grid",
      onSubmit: async (ev) => {
        ev.preventDefault();
        if (!modal || !modalSession.isCurrent(modal.gen)) return;
        errorBox.classList.add("is-hidden");
        const name = nameInput.value.trim();
        let url;
        try {
          url = normalizeBaseUrl(urlInput.value);
        } catch (err) {
          errorBox.textContent = err.message;
          errorBox.classList.remove("is-hidden");
          return;
        }
        const token = tokenInput.value.trim();
        if (!name) {
          errorBox.textContent = "Office name is required.";
          errorBox.classList.remove("is-hidden");
          return;
        }
        submitBtn.disabled = true;
        submitBtn.textContent = "Verifying…";
        try {
          const probe = new OfficeClient({ baseUrl: url, token });
          const who = await probe.whoami({ signal: modal.signal });
          if (!modalSession.isCurrent(modal.gen)) return;
          closeModal();
          onSave({ name, url, token, whoami: who });
        } catch (err) {
          if (!modalSession.isCurrent(modal.gen) || (err && err.name === "AbortError")) return;
          errorBox.textContent = `Verification failed: ${err.message}`;
          errorBox.classList.remove("is-hidden");
          submitBtn.disabled = false;
          submitBtn.textContent = "Verify & Connect";
        }
      },
    },
    [
      errorBox,
      el("div", { className: "field" }, [
        el("label", { for: "office-name-input", text: "Office Name" }),
        nameInput,
      ]),
      el("div", { className: "field" }, [
        el("label", { for: "office-url-input", text: "API Base URL" }),
        urlInput,
        el("span", {
          className: "field-help",
          text: "Direct h-mesh API URL (e.g. http://127.0.0.1:8080) or /api when served with --api proxy.",
        }),
      ]),
      el("div", { className: "field" }, [
        el("label", { for: "office-token-input", text: "API Token" }),
        tokenInput,
        el("span", {
          className: "field-help",
          text: "Stored in localStorage and sent only in Authorization: Bearer headers (never URLs).",
        }),
      ]),
      el("div", { className: "modal-actions" }, [
        offices.length > 0
          ? el("button", { type: "button", className: "btn btn-ghost", text: "Cancel", onClick: closeModal })
          : null,
        submitBtn,
      ]),
    ]
  );

  const nodes = [form];
  if (offices.length > 0) {
    const saved = el("div", { className: "office-saved-list" }, [
      el("span", { className: "section-label", text: "Saved Offices" }),
    ]);
    for (const o of offices) {
      saved.appendChild(
        el("div", { className: "office-saved-row" }, [
          el("div", null, [
            el("strong", { text: o.name }),
            el("div", { className: "field-help", text: o.url }),
          ]),
          el("div", { className: "section-actions" }, [
            o.id !== activeOfficeId
              ? el("button", {
                  type: "button",
                  className: "btn btn-secondary btn-sm",
                  text: "Use",
                  onClick: () => {
                    closeModal();
                    onSelect(o.id);
                  },
                })
              : el("span", { className: "badge badge-provider", text: "active" }),
            el("button", {
              type: "button",
              className: "btn btn-danger btn-sm",
              text: "Remove",
              onClick: () => {
                closeModal();
                onDelete(o.id);
              },
            }),
          ]),
        ])
      );
    }
    nodes.push(saved);
  }

  modal = openModal("Connect Office", nodes, { allowDismiss: offices.length > 0 });
}

export function openHireAgentModal({ providers, onHire }) {
  const errorBox = el("div", { className: "form-error is-hidden" });
  const nameInput = el("input", {
    id: "hire-name-input",
    type: "text",
    className: "text-input",
    placeholder: "e.g. researcher-1",
    required: true,
  });
  const cliSelect = el("select", { id: "hire-cli-select", className: "select-input" }, [
    el("option", { value: "claude", text: "claude" }),
    el("option", { value: "codex", text: "codex" }),
    el("option", { value: "grok", text: "grok" }),
    el("option", { value: "agy", text: "agy" }),
  ]);
  const portSelect = el("select", { id: "hire-port-select", className: "select-input" }, [
    el("option", { value: "headless", text: "headless" }),
    el("option", { value: "openshell", text: "openshell" }),
    el("option", { value: "tmux", text: "tmux" }),
  ]);
  const providerSelect = el("select", { id: "hire-provider-select", className: "select-input" }, [
    el("option", { value: "", text: "None (vendor default)" }),
    ...providers.map((p) => el("option", { value: p.name, text: `${p.name} (${p.model || p.url})` })),
  ]);
  const modelInput = el("input", {
    id: "hire-model-input",
    type: "text",
    className: "text-input",
    placeholder: "optional vendor model id",
  });
  const effortSelect = el("select", { id: "hire-effort-select", className: "select-input" }, [
    el("option", { value: "", text: "default" }),
    el("option", { value: "low", text: "low" }),
    el("option", { value: "medium", text: "medium" }),
    el("option", { value: "high", text: "high" }),
  ]);
  const cwdInput = el("input", {
    id: "hire-cwd-input",
    type: "text",
    className: "text-input",
    placeholder: "optional absolute path (headless only)",
  });

  const modelEffortRow = el("div", { className: "form-row-2" }, [
    el("div", { className: "field" }, [
      el("label", { for: "hire-model-input", text: "Model (headless/openshell)" }),
      modelInput,
    ]),
    el("div", { className: "field" }, [
      el("label", { for: "hire-effort-select", text: "Effort (headless/openshell)" }),
      effortSelect,
    ]),
  ]);
  const cwdField = el("div", { className: "field" }, [
    el("label", { for: "hire-cwd-input", text: "Working Directory (headless only)" }),
    cwdInput,
  ]);

  const syncPortFields = () => {
    const pt = portSelect.value;
    const isNonTui = pt === "headless" || pt === "openshell";
    modelEffortRow.classList.toggle("is-hidden", !isNonTui);
    cwdField.classList.toggle("is-hidden", pt !== "headless");
  };
  portSelect.addEventListener("change", syncPortFields);
  syncPortFields();

  const submitBtn = el("button", { type: "submit", className: "btn btn-primary", text: "Hire Agent" });

  let modal = null;
  const form = el(
    "form",
    {
      className: "form-grid",
      onSubmit: async (ev) => {
        ev.preventDefault();
        if (!modal || !modalSession.isCurrent(modal.gen)) return;
        errorBox.classList.add("is-hidden");
        const name = nameInput.value.trim();
        if (!isValidAgentName(name)) {
          errorBox.textContent =
            "Agent name must be 1–63 lowercase alphanumeric/hyphen chars, non-numeric, and not reserved.";
          errorBox.classList.remove("is-hidden");
          return;
        }
        const pt = portSelect.value;
        const payload = {
          name,
          cli: cliSelect.value,
          port_type: pt,
          provider: providerSelect.value || undefined,
          model: pt !== "tmux" && modelInput.value.trim() ? modelInput.value.trim() : undefined,
          effort: pt !== "tmux" && effortSelect.value ? effortSelect.value : undefined,
          cwd: pt === "headless" && cwdInput.value.trim() ? cwdInput.value.trim() : undefined,
        };
        submitBtn.disabled = true;
        submitBtn.textContent = "Hiring…";
        try {
          await onHire(payload);
          if (!modalSession.isCurrent(modal.gen)) return;
          closeModal();
        } catch (err) {
          if (!modalSession.isCurrent(modal.gen) || (err && err.name === "AbortError")) return;
          errorBox.textContent = err.message || "Failed to hire agent";
          errorBox.classList.remove("is-hidden");
          submitBtn.disabled = false;
          submitBtn.textContent = "Hire Agent";
        }
      },
    },
    [
      errorBox,
      el("div", { className: "field" }, [
        el("label", { for: "hire-name-input", text: "Agent Name" }),
        nameInput,
      ]),
      el("div", { className: "form-row-2" }, [
        el("div", { className: "field" }, [
          el("label", { for: "hire-cli-select", text: "CLI" }),
          cliSelect,
        ]),
        el("div", { className: "field" }, [
          el("label", { for: "hire-port-select", text: "Port Mode" }),
          portSelect,
        ]),
      ]),
      el("div", { className: "field" }, [
        el("label", { for: "hire-provider-select", text: "Local Provider" }),
        providerSelect,
      ]),
      modelEffortRow,
      cwdField,
      el("div", { className: "modal-actions" }, [
        el("button", { type: "button", className: "btn btn-ghost", text: "Cancel", onClick: closeModal }),
        submitBtn,
      ]),
    ]
  );

  modal = openModal("Hire Agent", [form]);
}

export function openNewContextModal({ agent, onCreate }) {
  const errorBox = el("div", { className: "form-error is-hidden" });
  const ctxInput = el("input", {
    id: "new-context-input",
    type: "text",
    className: "text-input",
    placeholder: "e.g. sprint-42 or bgp-65001",
    required: true,
  });

  const form = el(
    "form",
    {
      className: "form-grid",
      onSubmit: (ev) => {
        ev.preventDefault();
        errorBox.classList.add("is-hidden");
        const ctx = ctxInput.value.trim();
        if (!isValidContextId(ctx)) {
          errorBox.textContent =
            "Context ID must be 1–62 lowercase alphanumeric/hyphen characters (no dots or spaces).";
          errorBox.classList.remove("is-hidden");
          return;
        }
        closeModal();
        onCreate(ctx);
      },
    },
    [
      errorBox,
      el("div", { className: "field" }, [
        el("label", { for: "new-context-input", text: `New memory context for ${agent}` }),
        ctxInput,
      ]),
      el("div", { className: "modal-actions" }, [
        el("button", { type: "button", className: "btn btn-ghost", text: "Cancel", onClick: closeModal }),
        el("button", { type: "submit", className: "btn btn-primary", text: "Create" }),
      ]),
    ]
  );

  openModal("New Context", [form]);
}

export function openConfirmModal({ title, message, confirmLabel = "Confirm", danger = false, onConfirm }) {
  const errorBox = el("div", { className: "form-error is-hidden" });
  let modal = null;
  const confirmBtn = el("button", {
    type: "button",
    className: danger ? "btn btn-danger" : "btn btn-primary",
    text: confirmLabel,
    onClick: async () => {
      if (!modal || !modalSession.isCurrent(modal.gen)) return;
      errorBox.classList.add("is-hidden");
      confirmBtn.disabled = true;
      try {
        await onConfirm();
        if (!modalSession.isCurrent(modal.gen)) return;
        closeModal();
      } catch (err) {
        if (!modalSession.isCurrent(modal.gen) || (err && err.name === "AbortError")) return;
        errorBox.textContent = err.message || "Operation failed";
        errorBox.classList.remove("is-hidden");
        confirmBtn.disabled = false;
      }
    },
  });

  modal = openModal(title, [
    errorBox,
    el("p", { text: message }),
    el("div", { className: "modal-actions" }, [
      el("button", { type: "button", className: "btn btn-ghost", text: "Cancel", onClick: closeModal }),
      confirmBtn,
    ]),
  ]);
}
