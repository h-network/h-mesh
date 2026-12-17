/**
 * Strict XSS-safe Markdown renderer.
 *
 * Security invariants:
 * - Every raw character from user/agent input is HTML-escaped BEFORE any HTML
 *   tags are emitted.
 * - Links are strictly restricted to http:// and https:// schemes (rejecting
 *   javascript:, data:, vbscript:, file:, control chars, etc.).
 * - Zero eval, zero raw HTML pass-through.
 */

const HTML_ESCAPE_MAP = {
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  '"': "&quot;",
  "'": "&#39;",
};

export function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => HTML_ESCAPE_MAP[ch]);
}

/**
 * Return a safe http(s) URL string, or null if the URL is disallowed.
 */
export function sanitizeHref(rawUrl) {
  if (typeof rawUrl !== "string") return null;
  const trimmed = rawUrl.trim();
  if (!trimmed) return null;
  // Reject any ASCII control characters or whitespace inside the scheme/URL.
  for (let i = 0; i < trimmed.length; i += 1) {
    const code = trimmed.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f) return null;
  }
  const lower = trimmed.toLowerCase();
  if (!lower.startsWith("http://") && !lower.startsWith("https://")) {
    return null;
  }
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      return null;
    }
    return parsed.href;
  } catch {
    return null;
  }
}

function renderInlineEscaped(raw) {
  // Tokenize inline code first so code spans never undergo link/emphasis parsing.
  const segments = String(raw ?? "").split(/(`[^`\n]+`)/g);
  return segments
    .map((segment) => {
      if (segment.startsWith("`") && segment.endsWith("`") && segment.length >= 2) {
        return `<code>${escapeHtml(segment.slice(1, -1))}</code>`;
      }
      return renderTextAndLinks(segment);
    })
    .join("");
}

function renderTextAndLinks(raw) {
  // Parse markdown links `[label](url)` on raw text, escaping every literal chunk.
  const linkRe = /\[([^\]]+)\]\(([^)\s]+)\)/g;
  let out = "";
  let lastIndex = 0;
  let match;

  while ((match = linkRe.exec(raw)) !== null) {
    if (match.index > lastIndex) {
      out += renderEmphasis(escapeHtml(raw.slice(lastIndex, match.index)));
    }
    const label = renderEmphasis(escapeHtml(match[1]));
    const safeUrl = sanitizeHref(match[2]);
    if (safeUrl) {
      out += `<a href="${escapeHtml(safeUrl)}" target="_blank" rel="noopener noreferrer">${label}</a>`;
    } else {
      out += escapeHtml(match[0]);
    }
    lastIndex = match.index + match[0].length;
  }

  if (lastIndex < raw.length) {
    out += renderEmphasis(escapeHtml(raw.slice(lastIndex)));
  }
  return out;
}

function renderEmphasis(escapedText) {
  // Input is ALREADY HTML-escaped, so emitting <strong>/<em>/<del> cannot inject raw HTML.
  let text = escapedText;
  text = text.replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>");
  text = text.replace(/~~([^~\n]+)~~/g, "<del>$1</del>");
  text = text.replace(/(^|[^*])\*([^*\n]+)\*/g, "$1<em>$2</em>");
  return text;
}

/**
 * Render untrusted Markdown into safe HTML.
 */
export function renderMarkdown(source) {
  const normalized = String(source ?? "").replace(/\r\n/g, "\n").replace(/\r/g, "\n");
  if (!normalized.trim()) return "";

  const lines = normalized.split("\n");
  const blocks = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];

    // Blank line
    if (!line.trim()) {
      i += 1;
      continue;
    }

    // Fenced code block ```lang
    const fenceMatch = line.match(/^```([A-Za-z0-9_-]{1,24})?\s*$/);
    if (fenceMatch) {
      const lang = fenceMatch[1] || "";
      const codeLines = [];
      i += 1;
      while (i < lines.length && !/^```\s*$/.test(lines[i])) {
        codeLines.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1; // consume closing fence
      const cls = lang ? ` class="lang-${escapeHtml(lang)}"` : "";
      blocks.push(`<pre><code${cls}>${escapeHtml(codeLines.join("\n"))}</code></pre>`);
      continue;
    }

    // Headings (# .. ######)
    const headingMatch = line.match(/^(#{1,6})\s+(.+)$/);
    if (headingMatch) {
      const level = headingMatch[1].length;
      blocks.push(`<h${level}>${renderInlineEscaped(headingMatch[2])}</h${level}>`);
      i += 1;
      continue;
    }

    // Blockquote (> ...)
    if (/^>\s?/.test(line)) {
      const quoteLines = [];
      while (i < lines.length && /^>\s?/.test(lines[i])) {
        quoteLines.push(lines[i].replace(/^>\s?/, ""));
        i += 1;
      }
      blocks.push(`<blockquote><p>${quoteLines.map(renderInlineEscaped).join("<br>")}</p></blockquote>`);
      continue;
    }

    // Unordered list (- or *)
    if (/^\s*[-*]\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {
        items.push(`<li>${renderInlineEscaped(lines[i].replace(/^\s*[-*]\s+/, ""))}</li>`);
        i += 1;
      }
      blocks.push(`<ul>${items.join("")}</ul>`);
      continue;
    }

    // Ordered list (1. )
    if (/^\s*\d+\.\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(`<li>${renderInlineEscaped(lines[i].replace(/^\s*\d+\.\s+/, ""))}</li>`);
        i += 1;
      }
      blocks.push(`<ol>${items.join("")}</ol>`);
      continue;
    }

    // Paragraph (consecutive plain lines)
    const paraLines = [];
    while (
      i < lines.length &&
      lines[i].trim() &&
      !/^```/.test(lines[i]) &&
      !/^#{1,6}\s+/.test(lines[i]) &&
      !/^>\s?/.test(lines[i]) &&
      !/^\s*[-*]\s+/.test(lines[i]) &&
      !/^\s*\d+\.\s+/.test(lines[i])
    ) {
      paraLines.push(lines[i]);
      i += 1;
    }
    blocks.push(`<p>${paraLines.map(renderInlineEscaped).join("<br>")}</p>`);
  }

  return blocks.join("\n");
}
