/**
 * Pure session-generation, AbortController, and scoped draft helpers.
 *
 * Keeps multi-office async cancellation and per-(office, agent, context) draft
 * isolation deterministic and unit-testable without DOM dependencies.
 */

export function draftKey(officeId, agent, context) {
  return `${officeId || ""}::${agent || ""}::${context || "__stateless__"}`;
}

export function getScopedDraft(drafts, officeId, agent, context) {
  if (!officeId || !agent) return "";
  return drafts[draftKey(officeId, agent, context)] || "";
}

export function setScopedDraft(drafts, officeId, agent, context, value) {
  if (!officeId || !agent) return;
  const key = draftKey(officeId, agent, context);
  const text = String(value ?? "");
  if (text) {
    drafts[key] = text;
  } else {
    delete drafts[key];
  }
}

export function clearDraftsByPrefix(drafts, prefix) {
  for (const key of Object.keys(drafts)) {
    if (key.startsWith(prefix)) {
      delete drafts[key];
    }
  }
}

export function clearOfficeDrafts(drafts, officeId) {
  if (!officeId) return;
  clearDraftsByPrefix(drafts, `${officeId}::`);
}

export function clearAgentDrafts(drafts, officeId, agent) {
  if (!officeId || !agent) return;
  clearDraftsByPrefix(drafts, `${officeId}::${agent}::`);
}

export function clearContextDraft(drafts, officeId, agent, context) {
  if (!officeId || !agent) return;
  delete drafts[draftKey(officeId, agent, context)];
}

/**
 * Coordinates a monotonic session generation counter and per-session
 * AbortController so switching offices or unloading the page cancels every
 * in-flight request/SSE stream and ignores any stale post-await callbacks.
 */
export class SessionCoordinator {
  constructor() {
    this._generation = 0;
    this._controller = null;
  }

  get generation() {
    return this._generation;
  }

  get signal() {
    return this._controller ? this._controller.signal : null;
  }

  begin() {
    this.end();
    this._generation += 1;
    this._controller = new AbortController();
    return { gen: this._generation, signal: this._controller.signal };
  }

  end() {
    this._generation += 1;
    if (this._controller) {
      this._controller.abort();
      this._controller = null;
    }
    return this._generation;
  }

  snapshot() {
    return {
      gen: this._generation,
      signal: this._controller ? this._controller.signal : null,
    };
  }

  isCurrent(gen) {
    return (
      gen === this._generation &&
      this._controller !== null &&
      !this._controller.signal.aborted
    );
  }

  /**
   * Execute an async operation bound to the current session generation.
   * Rejections from aborted/stale sessions are suppressed cleanly; `onSuccess`
   * and `onError` run ONLY if the session generation is still current.
   */
  async run(asyncOp, { onSuccess = null, onError = null } = {}) {
    const { gen, signal } = this.snapshot();
    if (!this.isCurrent(gen)) return { stale: true };
    try {
      const result = await asyncOp(signal);
      if (!this.isCurrent(gen)) return { stale: true };
      if (onSuccess) await onSuccess(result);
      return { stale: false, result };
    } catch (err) {
      if (!this.isCurrent(gen) || (err && err.name === "AbortError")) {
        return { stale: true };
      }
      if (onError) {
        onError(err);
        return { stale: false, error: err };
      }
      throw err;
    }
  }
}
