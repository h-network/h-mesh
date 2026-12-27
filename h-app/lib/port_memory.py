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
  buffer to the newest exchanges; the older ones are recallable from the vector memory once the
  indexer has indexed them.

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
import re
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
    VectorMemoryStore,
    agent_scope,
    chunk_text,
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
RECALL_TOTAL_TIMEOUT_S = 1.2  # the whole call, so a peer trickling bytes cannot stall a turn
RECALL_QUERY_MAX_CHARS = 2000
_ENVELOPE_ID = re.compile(r"[0-9a-f]{32}")  # core.envelope's identifier: 32 lowercase hex characters
_CONTENT_BUDGET_BYTES = MAX_REQUEST_BYTES - 8192  # for the exchange's strings; the rest is the job's metadata


def _env(enabled_env: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if enabled_env is None else enabled_env


def _switch(env: Mapping[str, str], name: str) -> str:
    """A switch's value without surrounding whitespace (as ``daemons.memory_indexer_skip_reason`` reads it)."""
    value = env.get(name)
    return value.strip() if isinstance(value, str) else ""


def memory_enabled(enabled_env: Mapping[str, str] | None = None) -> bool:
    """Long-term memory is on unless ``H_MESH_MEMORY_ENABLED`` is ``0`` (the daemon's own switch)."""
    return _switch(_env(enabled_env), ENABLED_VAR) != "0"


def _socket_path(tenant: str | None) -> Path:
    from services.memory_indexer import default_run_dir  # lazy: the daemon module is not a port dependency

    return default_run_dir(tenant or "") / SOCKET_NAME


def _json_bytes(value: str) -> int:
    import json

    return len(json.dumps(value).encode("utf-8"))


def _fitted_exchange(user_text: str, assistant_text: str) -> tuple[str, str, str, bool]:
    """``(text, user, assistant, with_pairs)`` exactly as an exchange is queued, cut to fit the queue.

    A pure function of the two texts (never of the job's metadata), so the hot-buffer dedup in
    :func:`recall_for_turn` reproduces the indexed text of an exchange it still holds. The replay pairs
    go first when the three strings do not fit the request limit, then the text is halved until it does.
    """
    user = user_text[:MAX_TEXT_CHARS]
    assistant = assistant_text[:MAX_TEXT_CHARS]
    text = f"{user_text}\n{assistant_text}"[:MAX_TEXT_CHARS]
    if _json_bytes(text) + _json_bytes(user) + _json_bytes(assistant) <= _CONTENT_BUDGET_BYTES:
        return text, user, assistant, True
    while _json_bytes(text) > _CONTENT_BUDGET_BYTES and len(text) > 1:
        text = text[: len(text) // 2]
    return text, user, assistant, False


def _indexed_text(user_text: str, assistant_text: str) -> str:
    """The text the index holds for this exchange (queued text, control characters cleaned)."""
    return clean_text(_fitted_exchange(user_text, assistant_text)[0])


def source_id_for(stream_id: object) -> str:
    """The index ``source_id`` of an exchange: ``s<stream_id>``.

    `stream_id` must be an envelope id exactly: 32 lowercase hex characters (``core.envelope``). One with
    no a-f digit is all digits, which ``validate_segment`` rejects as a segment; the ``s`` prefix (as
    ``ChatMemory`` and ``reply_correlation`` do) makes it never all-digit. Deterministic, so a redelivery
    maps to the same source. ValueError for anything else (short or numeric non-envelope ids included).
    """
    if not isinstance(stream_id, str) or _ENVELOPE_ID.fullmatch(stream_id) is None:
        raise ValueError("stream_id must be 32 lowercase hex characters")
    return validate_segment(f"s{stream_id}")


def exchange_source_id(stream_id: object) -> str | None:
    """:func:`source_id_for` for a turn's `stream_id`, or None when it is not an envelope id (never raises)."""
    try:
        return source_id_for(stream_id)
    except ValueError:
        return None


def enqueue_exchange_memory(
    r, pod: str, tenant: str, agent: str, *, context: str | None, stream_id: str | None,
    user_text: str, assistant_text: str, cli: str | None, source: str, ts: str | None = None,
    enabled_env: Mapping[str, str] | None = None, source_id: str | None = None,
) -> bool:
    """Queue one committed exchange of `(agent, context)` for indexing; True only if it was queued.

    Skipped (False, silently) when memory is switched off, the turn has no `context`, or the server
    has no Vector Sets. Never raises: a Redis or validation problem is logged and the delivery goes on.
    The index job's ``source_id`` is `source_id` when given (an exchange that already has one, e.g. a hot
    turn carried across a port swap, is indexed under it and so is never indexed twice), else
    ``s<stream_id>`` (:func:`source_id_for`), so a redelivery is a no-op in the index. Any failure after the commit (Redis, validation, anything else) is logged and swallowed:
    it must never stop the reply.
    """
    if context is None or not memory_enabled(enabled_env):
        return False
    try:
        if source_id is None:
            if not isinstance(stream_id, str):
                return False
            source_id = source_id_for(stream_id)
        elif not isinstance(source_id, str):
            return False
        agent_scope(agent)
        if not supports_vector_sets(r):
            return False
        stamp = ts or now_iso()
        user_text = user_text if isinstance(user_text, str) else str(user_text)
        assistant_text = assistant_text if isinstance(assistant_text, str) else str(assistant_text)
        user_text.encode("utf-8"), assistant_text.encode("utf-8")  # a lone surrogate is UnicodeError: never queued
        text, user, assistant, with_pairs = _fitted_exchange(user_text, assistant_text)
        job: dict[str, Any] = {
            "scope": "agent", "agent": agent, "context": context, "source_id": source_id, "text": text,
            "source": source, "ts": stamp,
        }
        if with_pairs:
            job["pairs"] = [{"role": "user", "content": user, "ts": stamp}, {"role": "assistant", "content": assistant, "ts": stamp}]
        if cli:
            job["cli"] = cli
        # What the indexer would check before indexing: a job it would drop or index as nothing (control-only
        # text, no chunks) is never queued, so nothing is trimmed for an exchange that is not in the index.
        VectorMemoryStore(r, pod, tenant).check_index_job(job)
        if not chunk_text(clean_text(text)):
            return False
        enqueue_index_job(r, pod, tenant, job)
        return True
    except Exception as exc:  # best effort: nothing after the commit may keep the reply from going out
        logger.warning("memory enqueue skipped for %s/%s: %s", ascii(agent), ascii(context), type(exc).__name__)
        return False


def _turn_source_id(turn: dict) -> str | None:
    value = turn.get("source_id")
    return value if isinstance(value, str) and value else None


def _hot_exchanges(hot_turns: list[dict]) -> tuple[set[str], set[str]]:
    """``(source_ids, texts)`` identifying the complete hot exchanges, by id where they have one, else by text.

    A complete ``user`` + ``assistant`` pair is id-backed only when BOTH turns carry the same non-empty
    ``source_id`` (the rule ``modules/office/swap_hooks.flush_headless_hot_tail`` indexes by); a pair with one
    id missing or two that disagree is a legacy pair and is matched by its text instead, in both shapes the
    index may hold: ``user\\nassistant`` (what the ports index) and the role-labelled
    ``User: ...\\nAssistant: ...`` (what a tmux archive indexes), each as the index cleans it. An id-backed pair
    is matched by its id alone, so an older, different exchange that merely repeats its words is still recalled.
    Orphan turns (no partner) are not history and match nothing."""
    ids: set[str] = set()
    texts: set[str] = set()
    pending: dict | None = None
    for turn in hot_turns:
        if not isinstance(turn, dict) or not isinstance(turn.get("content"), str):
            pending = None
            continue
        if turn.get("role") == "user":
            pending = turn
        elif turn.get("role") == "assistant" and pending is not None:
            user_id, assistant_id = _turn_source_id(pending), _turn_source_id(turn)
            if user_id is not None and user_id == assistant_id:
                ids.add(user_id)
            else:
                texts.add(_indexed_text(pending["content"], turn["content"]))
                texts.add(clean_text(f"User: {pending['content']}\nAssistant: {turn['content']}"[:MAX_TEXT_CHARS]))
            pending = None
        else:
            pending = None
    return ids, texts


def recall_for_turn(
    prompt: str, *, agent: str, context: str | None, hot_turns: list[dict], socket_path: str | Path | None = None,
    limit: int = 3, max_bytes: int = 4096, enabled_env: Mapping[str, str] | None = None, tenant: str | None = None,
) -> tuple[list[dict], str]:
    """``(recalled hits, untrusted block)`` for a context-bearing turn; ``([], "")`` when there is nothing.

    Skipped when memory or ``H_MESH_PORT_MEMORY_RECALL`` is ``0``, when `context` is None or `prompt` is
    empty. Asks the indexer (short connect and read timeouts) for `limit` exchanges of exactly this
    `(agent, context)`; whatever it cannot answer, or answers slowly, is simply no recall. A recalled
    exchange already present in `hot_turns` is dropped (hot history is never duplicated): matched by
    ``source_id`` when the hot turns carry one, else by text (either indexed shape). The hits come
    back oldest first and the block is bounded to `max_bytes` of UTF-8. `tenant` locates the default socket
    (``$H_MESH_RUN_DIR`` or ``~/.h-mesh/run/<tenant>``) when `socket_path` is not given. Never raises.
    """
    env = _env(enabled_env)
    if context is None or not isinstance(prompt, str) or not prompt.strip():
        return [], ""
    if not memory_enabled(env) or _switch(env, RECALL_VAR) == "0":
        return [], ""
    try:
        scope = agent_scope(agent)
        client = MemoryClient(
            socket_path if socket_path is not None else _socket_path(tenant),
            connect_timeout=RECALL_CONNECT_TIMEOUT_S, read_timeout=RECALL_READ_TIMEOUT_S,
            total_timeout=RECALL_TOTAL_TIMEOUT_S,
        )
        found = client.recall(
            prompt.strip()[:RECALL_QUERY_MAX_CHARS], scopes=[{"scope": "agent", "agent": scope.agent}],
            context=context, limit=limit,
        )
        hot_list = hot_turns if isinstance(hot_turns, list) else []
        hot_ids, hot = _hot_exchanges(hot_list)
        hits = [
            hit for hit in found
            if isinstance(hit, dict) and hit.get("scope") == "agent" and hit.get("agent") == agent
            and hit.get("context") == context and isinstance(hit.get("text"), str)
            and hit.get("source_id") not in hot_ids and clean_text(hit["text"]) not in hot
        ]
        hits.sort(key=lambda hit: hit.get("seq", 0) if isinstance(hit.get("seq"), int) else 0)
        block = format_untrusted_recall(hits, max_bytes=max_bytes) if hits else ""
        return (hits, block) if block else ([], "")
    except Exception as exc:  # recall is a convenience: nothing in it may fail a turn
        logger.warning("memory recall skipped for %s/%s: %s", ascii(agent), ascii(context), type(exc).__name__)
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
    this only after the exchange was committed AND queued for indexing, so what is trimmed is
    recallable once the indexer has indexed it (queuing succeeds even while no indexer runs). Returns True if anything was trimmed; never raises.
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
    except Exception as exc:  # best effort, like the enqueue: the reply still goes out
        logger.warning("memory rollover skipped for %s: %s", ascii(context), type(exc).__name__)
        return False
