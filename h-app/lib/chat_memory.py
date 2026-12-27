"""Hot-tier conversation memory: a small, TTL-evicted per-chat turn buffer.

Adapted from h-nat's `h-memory` design (its `BoundedBufferStore`) to this
project's own keyspace (`core.keys.prefix()`) and synchronous Redis client --
nothing in h-app uses `redis.asyncio` anywhere else, so this doesn't
introduce the first instance.

Deliberately a plain importable class, not a port: nothing here owns
delivery, an envelope kind, or a `modules/` entry -- any module that already
has a Redis client and knows its own (pod, tenant, agent) can use it
directly, the same way `lib/reply_correlation.py` is used by several ports
without being one itself. See modules/headless/port.py for the read-dispatch-commit
flow built on top of this.

Long-term/semantic memory -- what, if anything, happens to a turn once its
TTL elapses -- is explicitly out of scope here. A turn's data key expires by
plain Redis TTL and is gone; nothing in this file offers a hook to recover
it after the fact. That absence is deliberate (ticket 0902ee96): a
placeholder for a future sweep-before-expiry design, not a promise that
expired turns are recoverable.
"""
from __future__ import annotations

import json
import math
import time
from datetime import datetime, timezone

from core.keys import prefix

# The shared hot-tier defaults every current caller uses -- fixed, not
# operator-tunable per agent (yet), same "change-the-constant-not-the-
# mechanism" posture lib/reply_correlation.py's DELIVERED_TTL_SECONDS
# already has. Live here (not in modules/headless/port.py, the only
# writer today) so a read-only caller -- modules/api/server.py's
# /agents/{agent}/contexts, which never writes a turn and has no reason to
# depend on a specific port module's constants -- can construct a
# ChatMemory without importing anything port-specific.
TTL_SECONDS_MAX = 86_400
HOT_KEEP_COUNT = 20

_INT_MAX = 2_147_483_647  # bound for TTLs / counts; the script enforces the same

# Atomic two-turn commit, deduplicated by stream_id.
# KEYS: dedup, index, user turn key, assistant turn key
# ARGV: user payload, assistant payload, user ts_ns, assistant ts_ns,
#       turn ttl seconds, index ttl seconds, prune cutoff ts_ns,
#       hot_keep_count ("" when unset)
# Returns 1 when committed, 0 when stream_id was already committed (nothing
# written). Payloads are opaque strings -- the script never inspects them.
_COMMIT_EXCHANGE = """
-- chat memory exchange commit v1
-- Preflight: every check that can fail runs before the first write, so a
-- bad argument or a wrong-typed index leaves no marker and a retry works.
local MAX_INT = 2147483647
local function bounded_int(text)
    local n = tonumber(text)
    return n ~= nil and n == math.floor(n) and n >= 1 and n <= MAX_INT and n or nil
end
local function finite(text)
    local n = tonumber(text)
    return n ~= nil and n == n and n > -math.huge and n < math.huge
end
local ttl = bounded_int(ARGV[5])
local index_ttl = bounded_int(ARGV[6])
local keep = nil
if ARGV[8] ~= '' then
    keep = bounded_int(ARGV[8])
    if not keep then
        return redis.error_reply('ERR invalid hot_keep_count')
    end
end
if not (ttl and index_ttl and finite(ARGV[3]) and finite(ARGV[4]) and finite(ARGV[7])) then
    return redis.error_reply('ERR invalid exchange arguments')
end
local index_type = redis.call('TYPE', KEYS[2])['ok']
if index_type ~= 'zset' and index_type ~= 'none' then
    return redis.error_reply('WRONGTYPE index key is not a sorted set')
end
if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
redis.call('SET', KEYS[1], '1', 'EX', ttl)
redis.call('SET', KEYS[3], ARGV[1], 'EX', ttl)
redis.call('SET', KEYS[4], ARGV[2], 'EX', ttl)
redis.call('ZADD', KEYS[2], tonumber(ARGV[3]), KEYS[3], tonumber(ARGV[4]), KEYS[4])
redis.call('EXPIRE', KEYS[2], index_ttl)
redis.call('ZREMRANGEBYSCORE', KEYS[2], 0, tonumber(ARGV[7]))
if keep then
    redis.call('ZREMRANGEBYRANK', KEYS[2], 0, -(keep + 1))
end
return 1
"""


# Keep only the newest `keep` indexed turns of one chat: delete the older turn keys and their index entries.
# KEYS: index   ARGV: keep   Returns the number of turns removed. Dedup markers are never touched.
_TRIM_HOT = """
-- chat memory trim hot v1
local keep = tonumber(ARGV[1])
if keep == nil or keep ~= math.floor(keep) or keep < 0 then
    return redis.error_reply('ERR invalid keep_count')
end
local index_type = redis.call('TYPE', KEYS[1])['ok']
if index_type == 'none' then
    return 0
end
if index_type ~= 'zset' then
    return redis.error_reply('WRONGTYPE index key is not a sorted set')
end
local doomed = redis.call('ZRANGE', KEYS[1], 0, -(keep + 1))
-- Preflight EVERY doomed member before anything is deleted: only this chat's own turn keys
-- (ARGV[2] .. decimal ts_ns) may go; a foreign member (a dedup key, another chat's key...) aborts the
-- whole trim with no mutation.
local turn_prefix = ARGV[2]
for _, key in ipairs(doomed) do
    if string.sub(key, 1, #turn_prefix) ~= turn_prefix
        or not string.match(string.sub(key, #turn_prefix + 1), '^%d+$') then
        return redis.error_reply('ERR index holds a member that is not a turn key of this chat')
    end
end
for _, key in ipairs(doomed) do
    redis.call('DEL', key)
end
if #doomed > 0 then
    redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -(keep + 1))
end
return #doomed
"""


def _check_segment_id(name: str, value: str) -> None:
    # chat_id / stream_id become dot-composed key segments: a "." inside one
    # would let forget("a") glob-match the keys of chat "a.sb". commit_exchange
    # and forget reject it at the boundary, so dedup keys are unambiguous.
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a non-empty string")
    if "." in value:
        raise ValueError(f"{name} must not contain '.'")


class ChatMemory:
    """Hot-tier turn buffer for one (pod, tenant, agent), chat_id-scoped.

    Turn key:  pod:<pod>:tenant:<tenant>:agent:<agent>:chat.c<chat_id>.t<ts_ns>
    Index key: pod:<pod>:tenant:<tenant>:agent:<agent>:chat-index.c<chat_id>

    The "c"/"t" segment prefixes exist for the same reason
    lib/reply_correlation.py's "s"/"i" prefixes do: core.keys rejects any
    resource segment that is entirely digits (elsewhere in this project an
    all-digit *agent* name is unaddressable in tmux, and the segment
    validator enforcing that doesn't know a chat_id or ts_ns isn't an agent
    name). ts_ns is always all-digit; a chat_id could be too, rarely. The
    letter prefixes make both structurally safe regardless of the value.
    """

    def __init__(self, client, pod: str, tenant: str, agent: str, ttl_seconds_max: int):
        self._client = client
        self._pod = pod
        self._tenant = tenant
        self._agent = agent
        self._ttl_max = ttl_seconds_max
        self._last_ts_ns = 0
        self._last_score = 0.0

    @property
    def ttl_seconds_max(self) -> int:
        return self._ttl_max

    def _turn_key(self, chat_id: str, ts_ns: int) -> str:
        return prefix(self._pod, self._tenant, agent=self._agent, resource=f"chat.c{chat_id}.t{ts_ns}")

    def _index_key(self, chat_id: str) -> str:
        return prefix(self._pod, self._tenant, agent=self._agent, resource=f"chat-index.c{chat_id}")

    def _dedup_key(self, chat_id: str, stream_id: str) -> str:
        return prefix(self._pod, self._tenant, agent=self._agent, resource=f"chat-dedup.c{chat_id}.s{stream_id}")

    def _next_ts_ns(self) -> int:
        # Monotonic guard: same-nanosecond writes (realistic on a fast
        # host) still get distinct keys and a strictly increasing ZSET
        # score. Per-instance only, same scope h-memory's own version
        # documents -- cross-process disambiguation isn't this class's job.
        ns = time.time_ns()
        if ns <= self._last_ts_ns:
            ns = self._last_ts_ns + 1
        self._last_ts_ns = ns
        return ns

    def _next_scores(self, ts_ns: int, count: int) -> list[float]:
        # ZSET scores are doubles: near 1.8e18 ns, neighbouring ns values
        # share a score. Each score is therefore forced strictly above the
        # previous one this instance handed out (either writer), so
        # oldest-first never depends on the member-name tie-break.
        scores: list[float] = []
        for offset in range(count):
            score = float(ts_ns + offset)
            if score <= self._last_score:
                score = math.nextafter(self._last_score, math.inf)
            self._last_score = score
            scores.append(score)
        return scores

    def write_turn(
        self,
        chat_id: str,
        role: str,
        content: str,
        ttl_seconds: int,
        *,
        hot_keep_count: int | None = None,
    ) -> str:
        """Write one turn to the hot tier; return the full turn key.

        Caller validates `ttl_seconds` is in `[1, ttl_seconds_max]` --
        this store applies whatever it's given, single source of truth
        stays with the caller, same contract h-memory's own version uses.

        One pipeline round-trip: SET the turn (with its own TTL), ZADD it
        into the chat's index, refresh the index's own EXPIRE to the max
        window (so the index outlives the longest possible turn TTL),
        ZREMRANGEBYSCORE to drop index entries that provably can't still
        have a live data key, and -- only when `hot_keep_count` is given
        -- ZREMRANGEBYRANK to also bound the index by count. Either
        cleanup step only ever prunes the index; a turn's own data key is
        removed solely by its own TTL, never by these.
        """
        ts_ns = self._next_ts_ns()
        ts_seconds = ts_ns // 1_000_000_000
        payload = json.dumps(
            {"role": role, "content": content, "ts": ts_seconds},
            separators=(",", ":"),
        )
        turn_key = self._turn_key(chat_id, ts_ns)
        index_key = self._index_key(chat_id)
        cutoff_ns = ts_ns - self._ttl_max * 1_000_000_000

        pipe = self._client.pipeline(transaction=False)
        pipe.set(turn_key, payload, ex=ttl_seconds)
        pipe.zadd(index_key, {turn_key: self._next_scores(ts_ns, 1)[0]})
        pipe.expire(index_key, self._ttl_max)
        pipe.zremrangebyscore(index_key, 0, cutoff_ns)
        if hot_keep_count is not None:
            pipe.zremrangebyrank(index_key, 0, -(hot_keep_count + 1))
        pipe.execute()

        return turn_key

    def commit_exchange(
        self,
        chat_id: str,
        user_text: str,
        assistant_text: str,
        *,
        stream_id: str,
        ttl_seconds: int,
        hot_keep_count: int | None = None,
        source_id: str | None = None,
    ) -> bool:
        """Atomically commit one user+assistant exchange, once per stream_id.

        Returns True when committed, False when `stream_id` was already
        committed for this (pod, tenant, agent, chat_id) -- a retry; nothing
        is written then. One Lua script: the dedup marker, both raw turns
        (user at ts_ns, assistant at ts_ns + 1, so oldest-first is strictly
        user then assistant), their index entries, all TTLs and index
        pruning (as in write_turn) land together or not at all. The dedup
        marker lives for `ttl_seconds`. Texts are stored verbatim. `source_id` (optional) is the long-term
        memory index id of this exchange; it is stored on both turns so a later swap indexes the exchange
        under the id it already has (never forwarded to `h-agent`: history carries role/content only).

        Raises ValueError for `ttl_seconds < 1`, or an empty or dotted
        `chat_id` / `stream_id` / `source_id` (when given).
        """
        _check_segment_id("chat_id", chat_id)
        _check_segment_id("stream_id", stream_id)
        if source_id is not None:
            _check_segment_id("source_id", source_id)
        for name, value in (("ttl_seconds", ttl_seconds), ("hot_keep_count", hot_keep_count)):
            if value is None and name == "hot_keep_count":
                continue
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= _INT_MAX:
                raise ValueError(f"{name} must be an integer in [1, {_INT_MAX}]")
        ts_ns = self._next_ts_ns()
        self._last_ts_ns = ts_ns + 1
        ts_seconds = ts_ns // 1_000_000_000
        user_score, assistant_score = self._next_scores(ts_ns, 2)

        def payload(role: str, content: str) -> str:
            turn = {"role": role, "content": content, "ts": ts_seconds}
            if source_id is not None:
                turn["source_id"] = source_id
            return json.dumps(turn, separators=(",", ":"))

        result = self._client.eval(
            _COMMIT_EXCHANGE,
            4,
            self._dedup_key(chat_id, stream_id),
            self._index_key(chat_id),
            self._turn_key(chat_id, ts_ns),
            self._turn_key(chat_id, ts_ns + 1),
            payload("user", user_text),
            payload("assistant", assistant_text),
            repr(user_score),
            repr(assistant_score),
            ttl_seconds,
            self._ttl_max,
            ts_ns - self._ttl_max * 1_000_000_000,
            "" if hot_keep_count is None else hot_keep_count,
        )
        return int(result) == 1

    def trim_hot(self, chat_id: str, keep_count: int) -> int:
        """Keep only the newest `keep_count` turns of `chat_id` in the hot buffer; return how many were removed.

        The older turns' keys are deleted along with their index entries, atomically (one Lua
        script). Dedup markers are NOT touched, so a retried `stream_id` still does not commit
        twice. Idempotent: a chat with `keep_count` turns or fewer (or none) removes nothing. Every
        doomed index member is checked first against this chat's turn-key prefix plus a decimal
        `ts_ns`; if any is foreign (a dedup key, another chat's key) the script errors
        (`ResponseError`) and nothing at all is deleted or unindexed.
        `keep_count` counts turns, two per exchange; an odd count may leave the oldest kept turn
        unpaired, which `h_agent_contract.format_history_pairs` drops from the history it sends.
        Raises ValueError for an empty or dotted `chat_id`, or a `keep_count` that is not an
        integer from 0 to 2147483647.
        """
        _check_segment_id("chat_id", chat_id)
        if isinstance(keep_count, bool) or not isinstance(keep_count, int) or not 0 <= keep_count <= _INT_MAX:
            raise ValueError(f"keep_count must be an integer in [0, {_INT_MAX}]")
        return int(self._client.eval(_TRIM_HOT, 1, self._index_key(chat_id), keep_count, self._turn_key(chat_id, 0)[:-1]))

    def forget(self, chat_id: str) -> int:
        """Delete everything stored for `chat_id`; return the keys removed.

        Removes every turn key of the chat (those in its index plus any trimmed
        out of it but not yet expired), the index key,
        and every dedup key for the chat (found with SCAN, never KEYS).
        Idempotent: an unknown or already-forgotten chat_id removes nothing
        and returns 0. Deleting a dedup key means that `stream_id` can be
        committed again (a retry after forget is a fresh exchange). Raises
        ValueError for an empty or dotted `chat_id`. Not atomic against a concurrent commit_exchange --
        a commit racing it may survive or be partly removed.
        """
        _check_segment_id("chat_id", chat_id)
        index_key = self._index_key(chat_id)
        keys = {k.decode() if isinstance(k, bytes) else k for k in self._client.zrange(index_key, 0, -1)}
        keys.add(index_key)
        dedup_prefix = self._dedup_key(chat_id, "")
        escaped = "".join("\\" + c if c in "*?[]\\" else c for c in dedup_prefix)
        for key in self._client.scan_iter(match=f"{escaped}*"):
            key_str = key.decode() if isinstance(key, bytes) else key
            if "." not in key_str[len(dedup_prefix):]:
                keys.add(key_str)
        # Turn keys trimmed out of the index (hot_keep_count / cutoff) are
        # still live until their own TTL; find them by their exact prefix.
        turn_prefix = self._turn_key(chat_id, 0)[:-1]
        escaped = "".join("\\" + c if c in "*?[]\\" else c for c in turn_prefix)
        for key in self._client.scan_iter(match=f"{escaped}*"):
            key_str = key.decode() if isinstance(key, bytes) else key
            if key_str[len(turn_prefix):].isdigit():
                keys.add(key_str)
        return int(self._client.delete(*keys))

    def read_turns(self, chat_id: str) -> list[dict]:
        """Live turns for `chat_id`, oldest first.

        A key already expired between the index read and this MGET is
        just skipped (`payload` is falsy) -- expiry racing a read is
        expected, not an error. A chat_id never written to reads back an
        empty list, the same shape a genuine one-off's first (and only)
        call sees -- there is no separate "no history" error case.
        """
        index_key = self._index_key(chat_id)
        keys = self._client.zrevrange(index_key, 0, -1)
        if not keys:
            return []
        payloads = self._client.mget(*keys)
        turns: list[dict] = []
        for payload in reversed(payloads):
            if not payload:
                continue
            try:
                turn = json.loads(payload)
            except (json.JSONDecodeError, TypeError):
                continue
            if isinstance(turn, dict):
                turns.append(turn)
        return turns

    def list_chat_summaries(self) -> list[dict]:
        """One metadata record per live chat_id, sorted by context.

        ``{"context", "turn_count", "updated_at", "ttl_seconds"}``: the number of
        live turns, the newest turn's UTC time (``None`` when no live turn is
        left), and the seconds before the chat's index key expires (``None``
        when Redis reports it persistent or already gone). Computed from the
        existing keys; nothing is stored for it and the schema is unchanged.
        A chat_id whose index expires mid-scan simply reads as it would from
        ``read_turns``: zero turns.
        """
        summaries = []
        for chat_id in self.list_chat_ids():
            turns = self.read_turns(chat_id)
            newest = max((t["ts"] for t in turns if isinstance(t.get("ts"), (int, float))), default=None)
            updated_at = (
                datetime.fromtimestamp(newest, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
                if newest is not None
                else None
            )
            try:
                ttl = self._client.ttl(self._index_key(chat_id))
            except Exception:
                ttl = None
            summaries.append({
                "context": chat_id,
                "turn_count": len(turns),
                "updated_at": updated_at,
                "ttl_seconds": ttl if isinstance(ttl, int) and ttl >= 0 else None,
            })
        return summaries

    def list_chat_ids(self) -> list[str]:
        """Every chat_id this agent currently has a live index for, sorted.

        "Live" means the index key still exists -- which is exactly the set
        with at least one turn that hasn't fully expired: write_turn's own
        pruning (ZREMRANGEBYSCORE, and ZREMRANGEBYRANK when hot_keep_count
        is used) only ever trims a *chat_id's* index entries, never deletes
        the index key itself, so a chat_id's index key existing or not is
        governed solely by its own EXPIRE (refreshed to ttl_seconds_max on
        every write, same as any other Redis key -- once nothing refreshes
        it, it's gone on its own).

        SCAN-based (via ``_index_key("")`` as the exact prefix every real
        index key extends -- built the same way every other key here is,
        not a hand-duplicated string), not KEYS: this can run against a
        live Redis without blocking it, at the cost of not being a single
        atomic snapshot -- a chat_id whose index expires mid-scan may or
        may not appear, same tolerance ``read_turns`` already has for a key
        expiring between its own index read and MGET.
        """
        base = self._index_key("")
        chat_ids: list[str] = []
        for key in self._client.scan_iter(match=f"{base}*"):
            key_str = key.decode() if isinstance(key, bytes) else key
            if key_str.startswith(base):
                chat_ids.append(key_str[len(base):])
        return sorted(chat_ids)
