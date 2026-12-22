"""Host-side long-term memory for the context-bearing ports (``headless`` and ``openshell``).

Both ports run on the office host, right next to Redis and the shared memory indexer
(``services/memory_indexer.py``), so nothing here reaches into a sandbox: a remote OpenShell
sandbox image and its ``network_allow`` list are untouched. Three best-effort steps, each a no-op
for a stateless turn (no ``context``) and each unable to fail or slow a delivery:

* :func:`recall_for_turn` -- before the run, ask the indexer for older exchanges of THIS
  ``(agent, context)`` that the hot ChatMemory buffer no longer holds.
* :func:`enqueue_exchange_memory` -- after ``ChatMemory.commit_exchange`` succeeds, queue the
  exchange for indexing (the indexer drains ``mem.queue`` at its own pace).
* :func:`maybe_rollover_hot_memory` -- opt-in: when the run reports a long context, trim the hot
  buffer to the newest exchanges; the older ones stay recallable from the vector memory.

Injection shape (``recall_for_turn`` + :func:`with_recalled_context`): the recalled exchanges
travel as ONE quoted, clearly UNTRUSTED block placed in front of the turn's ``prompt`` field
(``lib.vector_memory.format_untrusted_recall``: a header saying it is data and not instructions,
every line quoted with ``> ``, a footer). They are never added to ``history`` as if they were real
assistant turns, and the raw text committed to ChatMemory is the original user text, never the
prompt that carried the block, so recalled text cannot snowball into later turns.
"""
from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import redis

from lib.redis_features import supports_vector_sets
from lib.vector_memory import (
    MAX_REQUEST_BYTES,
    MAX_TEXT_CHARS,
    SOCKET_NAME,
    MemoryClient,
    agent_scope,
    clean_text,
    enqueue_index_job,
    format_untrusted_recall,
    now_iso,
)
from core.keys import validate_segment

logger = logging.getLogger("port_memory")

ENABLED_VAR = "H_MESH_MEMORY_ENABLED"
RECALL_VAR = "H_MESH_PORT_MEMORY_RECALL"
ROLLOVER_TOKENS_VAR = "HEADLESS_ROLLOVER_TOKENS"
ROLLOVER_BYTES_VAR = "HEADLESS_ROLLOVER_BYTES"
DEFAULT_KEEP_EXCHANGES = 2
RECALL_CONNECT_TIMEOUT_S = 0.15
RECALL_READ_TIMEOUT_S = 1.0
RECALL_QUERY_MAX_CHARS = 2000
_JOB_BUDGET_BYTES = MAX_REQUEST_BYTES - 4096  # room for the queue's own framing


def _env(enabled_env: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if enabled_env is None else enabled_env


def memory_enabled(enabled_env: Mapping[str, str] | None = None) -> bool:
    """Long-term memory is on unless ``H_MESH_MEMORY_ENABLED`` is ``0`` (the daemon's own switch)."""
    return _env(enabled_env).get(ENABLED_VAR) != "0"


def _socket_path(tenant: str | None) -> Path:
    from services.memory_indexer import default_run_dir  # lazy: the daemon module is not a port dependency

    return default_run_dir(tenant or "") / SOCKET_NAME


def _job_size(job: dict[str, Any]) -> int:
    import json

    return len(json.dumps(job, separators=(",", ":")).encode("utf-8"))


def _fit(job: dict[str, Any]) -> dict[str, Any]:
    """`job` cut until its JSON fits the queue: first the replay pairs, then the text itself."""
    if _job_size(job) <= _JOB_BUDGET_BYTES:
        return job
    job = {k: v for k, v in job.items() if k != "pairs"}
    while _job_size(job) > _JOB_BUDGET_BYTES and len(job["text"]) > 1:
        job["text"] = job["text"][: len(job["text"]) // 2]
    return job


def enqueue_exchange_memory(
    r, pod: str, tenant: str, agent: str, *, context: str | None, stream_id: str | None,
    user_text: str, assistant_text: str, cli: str | None, source: str, ts: str | None = None,
    enabled_env: Mapping[str, str] | None = None,
) -> bool:
    """Queue one committed exchange of `(agent, context)` for indexing; True only if it was queued.

    Skipped (False, silently) when memory is switched off, the turn has no `context`, or the server
    has no Vector Sets. Never raises: a Redis or validation problem is logged and the delivery goes on.
    The index job's ``source_id`` is the exchange's `stream_id`, so a redelivery is a no-op in the index.
    """
    if context is None or not memory_enabled(enabled_env):
        return False
    try:
        if not isinstance(stream_id, str):
            return False
        validate_segment(stream_id)  # the index keys its dedup marker by this
        agent_scope(agent)
        if not supports_vector_sets(r):
            return False
        stamp = ts or now_iso()
        user_text = user_text if isinstance(user_text, str) else str(user_text)
        assistant_text = assistant_text if isinstance(assistant_text, str) else str(assistant_text)
        job: dict[str, Any] = {
            "scope": "agent", "agent": agent, "context": context, "source_id": stream_id,
            "text": f"{user_text}\n{assistant_text}"[:MAX_TEXT_CHARS], "source": source, "ts": stamp,
            "pairs": [
                {"role": "user", "content": user_text[:MAX_TEXT_CHARS], "ts": stamp},
                {"role": "assistant", "content": assistant_text[:MAX_TEXT_CHARS], "ts": stamp},
            ],
        }
        if cli:
            job["cli"] = cli
        enqueue_index_job(r, pod, tenant, _fit(job))
        return True
    except (redis.RedisError, ValueError, KeyError, TypeError, UnicodeError) as exc:
        logger.warning("memory enqueue skipped for %s/%s: %s", agent, context, type(exc).__name__)
        return False


def _hot_exchange_texts(hot_turns: list[dict]) -> set[str]:
    """The indexed text (``user\\nassistant``, as the index cleans it) of every complete hot exchange."""
    seen: set[str] = set()
    pending: str | None = None
    for turn in hot_turns:
        if not isinstance(turn, dict) or not isinstance(turn.get("content"), str):
            pending = None
            continue
        if turn.get("role") == "user":
            pending = turn["content"]
        elif turn.get("role") == "assistant" and pending is not None:
            seen.add(clean_text(f"{pending}\n{turn['content']}"))
            pending = None
        else:
            pending = None
    return seen


def recall_for_turn(
    prompt: str, *, agent: str, context: str | None, hot_turns: list[dict], socket_path: str | Path | None = None,
    limit: int = 3, max_bytes: int = 4096, enabled_env: Mapping[str, str] | None = None, tenant: str | None = None,
) -> tuple[list[dict], str]:
    """``(recalled hits, untrusted block)`` for a context-bearing turn; ``([], "")`` when there is nothing.

    Skipped when memory or ``H_MESH_PORT_MEMORY_RECALL`` is ``0``, when `context` is None or `prompt` is
    empty. Asks the indexer (short connect and read timeouts) for `limit` exchanges of exactly this
    `(agent, context)`; whatever it cannot answer, or answers slowly, is simply no recall. A recalled
    exchange already present in `hot_turns` is dropped (hot history is never duplicated). The hits come
    back oldest first and the block is bounded to `max_bytes` of UTF-8. `tenant` locates the default socket
    (``$H_MESH_RUN_DIR`` or ``~/.h-mesh/run/<tenant>``) when `socket_path` is not given. Never raises.
    """
    env = _env(enabled_env)
    if context is None or not isinstance(prompt, str) or not prompt.strip():
        return [], ""
    if not memory_enabled(env) or env.get(RECALL_VAR) == "0":
        return [], ""
    try:
        scope = agent_scope(agent)
        client = MemoryClient(
            socket_path if socket_path is not None else _socket_path(tenant),
            connect_timeout=RECALL_CONNECT_TIMEOUT_S, read_timeout=RECALL_READ_TIMEOUT_S,
        )
        found = client.recall(
            prompt.strip()[:RECALL_QUERY_MAX_CHARS], scopes=[{"scope": "agent", "agent": scope.agent}],
            context=context, limit=limit,
        )
        hot = _hot_exchange_texts(hot_turns if isinstance(hot_turns, list) else [])
        hits = [
            hit for hit in found
            if isinstance(hit, dict) and hit.get("scope") == "agent" and hit.get("agent") == agent
            and hit.get("context") == context and isinstance(hit.get("text"), str)
            and clean_text(hit["text"]) not in hot
        ]
        hits.sort(key=lambda hit: hit.get("seq", 0) if isinstance(hit.get("seq"), int) else 0)
        block = format_untrusted_recall(hits, max_bytes=max_bytes) if hits else ""
        return (hits, block) if block else ([], "")
    except Exception as exc:  # recall is a convenience: nothing in it may fail a turn
        logger.warning("memory recall skipped for %s/%s: %s", agent, context, type(exc).__name__)
        return [], ""


def with_recalled_context(prompt: str, block: str) -> str:
    """`prompt` with the untrusted recall block in front of it (unchanged when there is no block)."""
    return f"{block}\n\n{prompt}" if block else prompt


def _threshold(environ: Mapping[str, str], name: str) -> int | None:
    raw = environ.get(name)
    if raw is None:
        return None
    try:
        value = int(raw.strip())
    except (ValueError, AttributeError):
        return None
    return value if value >= 1 else None


def maybe_rollover_hot_memory(
    memory, context: str, result, *, environ: Mapping[str, str] | None = None,
    keep_exchanges: int = DEFAULT_KEEP_EXCHANGES,
) -> bool:
    """Trim the hot buffer of `context` to the newest `keep_exchanges` when the run says its context is long.

    Opt-in: ``HEADLESS_ROLLOVER_TOKENS`` is compared with the run's ``context_tokens`` and
    ``HEADLESS_ROLLOVER_BYTES`` with its ``history_bytes_included`` (else ``rendered_prompt_bytes``);
    a threshold that is unset, not a positive integer, or whose metric the run did not report never
    triggers, so the default (ChatMemory's ``HOT_KEEP_COUNT`` alone) is unchanged. The caller invokes
    this only after the exchange was committed AND queued for indexing, so what is trimmed stays
    recallable. Returns True if anything was trimmed; never raises.
    """
    env = _env(environ)
    try:
        limit_tokens = _threshold(env, ROLLOVER_TOKENS_VAR)
        limit_bytes = _threshold(env, ROLLOVER_BYTES_VAR)
        tokens = getattr(result, "context_tokens", None)
        size = getattr(result, "history_bytes_included", None)
        if size is None:
            size = getattr(result, "rendered_prompt_bytes", None)
        over = (limit_tokens is not None and tokens is not None and tokens >= limit_tokens) or (
            limit_bytes is not None and size is not None and size >= limit_bytes
        )
        if not over:
            return False
        return memory.trim_hot(context, 2 * max(1, int(keep_exchanges))) > 0
    except (redis.RedisError, ValueError, TypeError) as exc:
        logger.warning("memory rollover skipped for %s: %s", context, type(exc).__name__)
        return False
