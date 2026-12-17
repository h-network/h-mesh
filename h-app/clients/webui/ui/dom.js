import { renderMarkdown } from "../markdown.js";

const AGENT_RE = /^[a-z0-9][a-z0-9-]{0,62}$/;
const ALL_DIGITS_RE = /^[0-9]+$/;
const RESERVED_SEGMENTS = new Set(["pod", "tenant", "agent", "all"]);
const CONTEXT_RE = /^[a-z0-9-]{1,62}$/;

export function el(tag, attrs = null, children = []) {
  const node = document.createElement(tag);
  if (attrs) {
    for (const [key, val] of Object.entries(attrs)) {
      if (val === undefined || val === null || val === false) continue;
      if (key === "className") {
        node.className = val;
      } else if (key === "text") {
        node.textContent = String(val);
      } else if (key.startsWith("on") && typeof val === "function") {
        node.addEventListener(key.slice(2).toLowerCase(), val);
      } else if (key === "dataset" && typeof val === "object") {
        for (const [dk, dv] of Object.entries(val)) {
          if (dv !== undefined && dv !== null) node.dataset[dk] = String(dv);
        }
      } else if (val === true) {
        node.setAttribute(key, "");
      } else {
        node.setAttribute(key, String(val));
      }
    }
  }
  const items = Array.isArray(children) ? children : [children];
  for (const child of items) {
    if (child === null || child === undefined || child === false) continue;
    if (typeof child === "string" || typeof child === "number") {
      node.appendChild(document.createTextNode(String(child)));
    } else {
      node.appendChild(child);
    }
  }
  return node;
}

export function clear(node) {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

export function markdownEl(markdownText) {
  const wrapper = document.createElement("div");
  wrapper.className = "md-body";
  wrapper.innerHTML = renderMarkdown(markdownText);
  return wrapper;
}

export function isContextMemoryPort(portType) {
  return portType === "headless" || portType === "openshell";
}

export function isValidAgentName(name) {
  if (typeof name !== "string") return false;
  if (!AGENT_RE.test(name)) return false;
  if (RESERVED_SEGMENTS.has(name) || ALL_DIGITS_RE.test(name)) return false;
  return true;
}

export function isValidContextId(ctx) {
  return typeof ctx === "string" && CONTEXT_RE.test(ctx);
}

export function formatTimestamp(ts) {
  if (ts === null || ts === undefined || ts === "") return "";
  let date;
  if (typeof ts === "number" && Number.isFinite(ts)) {
    date = new Date(ts > 1e12 ? ts : ts * 1000);
  } else {
    date = new Date(String(ts));
  }
  if (Number.isNaN(date.getTime())) return String(ts);
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}
