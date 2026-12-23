"""Delivery provenance for opt-in reply correlation.

Answers exactly one question: was this stream_id actually delivered to this
agent, from this specific source, recently? Nothing here knows about turns,
conversations, or replies -- that meaning is applied by the caller. An
opener records a delivery (recipient, stream_id, original source); a
receipt-side validator checks a claimed `in_reply_to` against it before that
claim is ever stored or surfaced to a client. Deliberately not the same key
watchdog's `mark_delivery_pending` writes (modules/tmux/port.py): that one is
gated to verifiable CLIs for liveness verification, a different question,
and coupling this to it would tie an unrelated concern to its bookkeeping.

The source binding matters as much as the stream_id: without it, an agent
talked to by two different API clients could claim in_reply_to for a
message one of them sent while replying to the *other*, and the wrong
client would receive a confident, wrong correlation -- worse than no
correlation, and worse than a mismatch caught by format alone.

⚠ THIS FILE WENT THROUGH FOUR DESIGNS IN ONE REVIEW CYCLE, and each one was
a real bug, not a style objection:

Generation 1: two keys -- a provenance hash and a separate sorted set for
eviction order -- written as HSET then ZADD. If the sorted-set key ever
held the wrong type, HSET committed real, permanent provenance and ZADD's
WRONGTYPE error left it with no eviction-index entry, on real Redis. That
state validated forever -- the confident-lie outcome this feature exists to
prevent -- *inside* the single EVAL meant to make it impossible.

Generation 2: collapsed to one key, TYPE-preflighted -- but decoding and
sorting existing entries for eviction still happened AFTER the new entry's
HSET, so a corrupted entry with a non-numeric score reached the sort
comparator and raised there, write already committed. Same failure
*shape*, one step later.

Generation 3: every error-producing step moved ahead of the mutation, but
recency was scored with Python's time.time() -- two calls close together
could tie, and Lua's table.sort has no defined tie-break, so a redelivery
meant to refresh recency could still be evicted alongside whatever it tied
with. Fixed with a second, INCR-based counter key.

Generation 4: the counter fix itself had a cardinality bug -- HGETALL
picked up a redelivered stream_id's OLD entry, then the script appended it
AGAIN with the new score, inflating the entry count by one and evicting an
unrelated entry one delivery too early on every redelivery. Found by a
third independent audit of the same script.

That is four real defects in a hand-rolled bounded-and-ordered structure
whose entire job is "remember a delivery for a while, then forget it".
Asked directly whether that machinery was load-bearing, the honest answer
was no: nothing downstream needs COUNT-bounded retention specifically, only
retention that eventually expires. Redis already has a primitive for that.

THE ACTUAL DESIGN: one key per (agent, stream_id), a plain `SET key source
EX DELIVERED_TTL_SECONDS`, read back with `GET`. No hash, no sorting, no
counter, no eviction loop, no cardinality, no Lua script -- SET and GET are
each already atomic as single commands, so no multi-step script exists for
a runtime error to land inside. A redelivery is just SET again: the TTL
naturally resets, which IS the recency refresh, not something coded
separately. A wrong-typed key cannot occur, because SET overwrites a key
unconditionally regardless of what it held before. Retention is
TIME-BOUNDED ("delivered within the last DELIVERED_TTL_SECONDS") rather
than count-bounded ("among the last N deliveries") -- for this feature,
"recent" was always what count-bounding was a proxy for, so this is a more
direct expression of the actual requirement, not a weaker one. A wrong
(too short) TTL costs exactly one thing: a false negative -- a stream_id
that really was delivered, past its window, fails to validate, and a
correlation that should have worked doesn't. That is a deliberate choice,
not an accidental consequence: it fails toward absent, the same direction
every version of this file has chosen throughout every generation above,
and it is the same failure a too-small count-based cap already produced.

AUTO-CORRELATION (Sprint 5). Opt-in `--reply-to` stays the exact path, but an agent that simply answers an
API participant (`send -a telegram "..."`) no longer leaves the client guessing: besides the delivery claim
above, `record_delivered` keeps ONE small "newest unanswered" pointer per (recipient agent, incarnation,
originating source): `SET pointer stream_id EX DELIVERED_TTL_SECONDS`, so the newest delivery from that
source overwrites an older one. `claim_unanswered` reads and deletes it in ONE Lua script (also re-checking
the incarnation, as `was_delivered` does), so a reply takes the pointer exactly once: a second, proactive
message sent afterwards finds nothing and stays uncorrelated, and two concurrent replies cannot both claim
it. `mark_answered` clears the pointer when an EXPLICIT, validated `in_reply_to` answers that very delivery.
Everything here is best effort and fails toward "no correlation": a storage error, a stale incarnation or an
unrepresentable source name returns None and never blocks or fails the message being delivered. The pointer
is only ever read for an api-type destination (`modules/api/port.py`); for any other source it is simply a
key that expires.
"""

import re

from core.keys import incarnation_key, prefix
from core.logging import log_record

# Closes a TOCTOU switch-agent's review found: a naive was_delivered read
# (GET the current incarnation, THEN separately GET the incarnation-keyed
# claim) leaves a window between the two round-trips where a stop+rehire
# can linearize -- capturing the PREDECESSOR's incarnation, having the
# successor become current, and still validating the predecessor's stale
# claim as True. That is exactly the confident-wrong-correlation bug this
# whole binding exists to close, narrowed to a race instead of closed.
# The FIRST GET (which incarnation does the caller currently believe is
# active, needed to know which key to even look at) still happens as a
# plain read outside this script -- there is no way to avoid that without
# already knowing the key. What this script guarantees is that the FINAL
# verification -- "is that captured incarnation still current, AND does
# its claim key hold anything" -- happens as one atomic read, so nothing
# can change between deciding the claim is trustworthy and reading it.
# Lua's nil-for-absent and false-for-"stale" both cross the redis-py
# bridge as Python None, which was_delivered already treats identically
# (not a match) -- no information the caller needs is lost by collapsing
# them.
_VERIFY_DELIVERY_LUA = """
-- reply_correlation verify delivery v1
local current = redis.call('GET', KEYS[1])
if not current or current ~= ARGV[1] then
    return false
end
return redis.call('GET', KEYS[2])
"""

# Atomically: still the incarnation the caller captured? then take (GET + DEL) the newest-unanswered pointer.
_CLAIM_UNANSWERED_LUA = """
-- reply_correlation claim unanswered v1
local current = redis.call('GET', KEYS[1])
if not current or current ~= ARGV[1] then
    return false
end
local value = redis.call('GET', KEYS[2])
if not value then
    return false
end
redis.call('DEL', KEYS[2])
return value
"""

# Same guard; deletes the pointer only if it still names the delivery that was just answered explicitly.
_MARK_ANSWERED_LUA = """
-- reply_correlation mark answered v1
local current = redis.call('GET', KEYS[1])
if not current or current ~= ARGV[1] then
    return 0
end
if redis.call('GET', KEYS[2]) == ARGV[2] then
    return redis.call('DEL', KEYS[2])
end
return 0
"""

# Generous relative to any realistic reply latency; small enough that a
# forgotten reply doesn't linger meaningfully. Not tuned from a measurement
# -- if a real workflow needs longer (or shorter), change this constant,
# not the mechanism around it.
DELIVERED_TTL_SECONDS = 3600
_ID_RE = re.compile(r"^[0-9a-f]{32}$")


def is_valid_reply_id(value: object) -> bool:
    """Format check only: a well-formed 32-hex-char stream_id."""
    return isinstance(value, str) and bool(_ID_RE.match(value))


def _key(pod: str, tenant: str, agent: str, stream_id: str, incarnation: str) -> str:
    # The "s"/"i" prefixes are load-bearing, not cosmetic: core.keys rejects
    # any dotted-resource segment that is ALL digits (tmux resolves an
    # all-digit agent name as a window *index*, a different module's
    # concern entirely, but the segment validator is shared and doesn't
    # know these segments are a stream_id/incarnation id, not an agent
    # name). Both are 32 lowercase hex characters and each is all-digits
    # whenever it happens to contain no a-f characters -- rare, but real:
    # it must not make certain otherwise-valid ids permanently unable to
    # be recorded. The letter prefixes guarantee neither segment can ever
    # be all-digits, regardless of the id itself.
    return prefix(
        pod, tenant, agent=agent, resource=f"delivered.s{stream_id}.i{incarnation}"
    )


def _incarnation(r, pod: str, tenant: str, agent: str) -> str | None:
    """The agent's CURRENT incarnation id, or None if none is established
    (a legacy pre-feature agent, or the window between a stop and that
    name's next hire -- see core.keys.incarnation_key). Raises on a
    storage failure rather than swallowing it: callers already wrap their
    own surrounding Redis call in a try/except and must treat this
    lookup's failure the same way as that call's, preserving the
    verified-false vs could-not-verify distinction was_delivered's own
    docstring describes."""
    value = r.get(incarnation_key(pod, tenant, agent))
    if value is None:
        return None
    return value.decode() if isinstance(value, bytes) else value


def _decoded(value: object) -> str | None:
    """A stored Redis value as text, or None when it is not valid UTF-8 or not text at all.

    Whatever is stored under a key is not ours to trust: corrupt bytes must read as "does not match" (the
    fail-closed direction of every function here), never raise out of a delivery."""
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    return value if isinstance(value, str) else None


def _unanswered_key(pod: str, tenant: str, agent: str, source: str, incarnation: str) -> str:
    # "i" keeps the incarnation segment from ever being all digits (see _key); `source` is validated as a
    # segment by prefix(), so a name that is not a valid agent name raises KeyError and the caller skips it.
    return prefix(pod, tenant, agent=agent, resource=f"unanswered.i{incarnation}.{source}")


def record_delivered(r, *, pod: str, tenant: str, agent: str, stream_id: str, source: str) -> None:
    """Remember that `stream_id` was delivered to `agent`'s CURRENT
    incarnation, originating from `source`, for DELIVERED_TTL_SECONDS.

    One `SET key source EX DELIVERED_TTL_SECONDS` per (agent, stream_id,
    incarnation) -- see the module docstring for why this replaced a
    hand-rolled bounded, ordered structure that went through four real-bug
    generations. SET is a single Redis command: there is no multi-step
    script for a runtime error to land inside, and it overwrites a key of
    any prior type unconditionally, so there is no type contract to
    violate. A redelivery within the SAME incarnation is exactly the same
    call again, which resets the TTL -- recency-refresh is a property of
    the primitive, not code this module has to get right on its own.

    The incarnation binding (ticket 97ad745c) closes a name-reuse exposure
    a pure (agent, stream_id) key could not: without it, a same-named
    successor hired within DELIVERED_TTL_SECONDS of a predecessor's
    retirement could have its own reply validated against provenance the
    PREDECESSOR incarnation actually established -- a confident, wrong
    correlation reached through name reuse rather than the cross-client
    path this feature already defended. If no incarnation is currently
    established for `agent`, this returns without writing anything: a
    record nothing could ever match is not worth writing. lifecycle's
    publish scripts mint one atomically with registry membership on a new
    hire or a self-heal (see was_delivered's docstring for exactly when
    that fires, and the honest statement that it is NOT bounded for an
    agent that is never re-enrolled or stopped), and delete it at
    retirement.

    Best-effort, same policy as modules/tmux/port.py's mark_delivery_pending
    and modules/api/port.py's _record: a bookkeeping write failure here
    must never fail the delivery it's recording. Logged, not swallowed
    silently, because correlation quietly stopping is still worth knowing
    about even when it stopped safely (fails toward "cannot correlate",
    the same direction a genuine lookup miss does).
    """
    if not is_valid_reply_id(stream_id):
        return
    try:
        incarnation = _incarnation(r, pod, tenant, agent)
        if incarnation is None:
            return
        r.set(_key(pod, tenant, agent, stream_id, incarnation), source, ex=DELIVERED_TTL_SECONDS)
    except Exception as exc:
        try:
            log_record(
                "reply_correlation", "record_delivered_failed",
                stream_id=stream_id, destination=agent, reason=str(exc),
            )
        except Exception:
            pass
        return
    # The newest-unanswered pointer is a second, independent best effort: losing it only means a reply
    # to this delivery is not auto-correlated (an explicit `--reply-to` still works).
    try:
        r.set(_unanswered_key(pod, tenant, agent, source, incarnation), stream_id, ex=DELIVERED_TTL_SECONDS)
    except Exception as exc:
        try:
            log_record(
                "reply_correlation", "record_delivered_failed",
                stream_id=stream_id, destination=agent, reason=str(exc),
            )
        except Exception:
            pass


def was_delivered(r, *, pod: str, tenant: str, agent: str, stream_id: str, source: str) -> bool | None:
    """Whether `stream_id` was recorded as delivered to `agent`'s CURRENT
    incarnation from `source` specifically, within the last
    DELIVERED_TTL_SECONDS -- not merely delivered to that agent NAME from
    anywhere, not across a stop/rehire boundary, and not indefinitely.

    Returns True (verified match), False (verified mismatch, never
    delivered, expired, or no incarnation currently established), or None
    (could not verify -- storage was unreachable). False and None both
    mean "do not trust this" to a caller deciding whether to keep or drop
    a claimed correlation -- that is the fail-safe direction either way --
    but they are not the same *fact*, and a caller that logs why must not
    report "never delivered" when the true reason was "could not check".
    modules/api/port.py's deliver_api is the one caller today and
    preserves that distinction in its own log reason.

    ⚠ ABSENT INCARNATION MEANS "MATCHES NOTHING", NEVER "MATCHES ANYTHING"
    -- the deliberate, explicit choice for every agent alive before this
    binding shipped: its first was_delivered check returns False even for
    a delivery that just happened, until an incarnation id is established.
    Because no incarnation means record_delivered writes no TTL claim at
    all (not merely one was_delivered later distrusts), DELIVERED_TTL_SECONDS
    does NOT bound this window -- an earlier draft of this docstring
    claimed it did, which was wrong, corrected here rather than left to be
    found by someone reading it as true. lifecycle's publish scripts
    self-heal this on the very next StartAgent for that name -- an
    idempotent re-enrol of an already-registered name with no incarnation
    yet mints one (never rebinding an already-present id, which is what
    keeps an ordinary restart safe) -- so the window closes at that
    agent's next restart-triggered re-enrol OR an explicit stop+rehire,
    whichever comes first. ⚠ FOR AN AGENT THAT IS NEVER RE-ENROLLED AND
    NEVER STOPPED, NOTHING BOUNDS IT: no event ever calls a publish script
    for that name again, so no incarnation is ever established, and
    was_delivered returns False for it indefinitely. That is the honest
    answer, not a second bound standing in for the one that turned out to
    be false -- failing toward absent, the same posture this feature has
    held through every prior generation, never toward a wrong confirmation,
    but "fails safe" and "bounded" are not the same claim.

    The INITIAL incarnation read (which key to even look at) is a plain
    GET, outside any script -- there is no way to know which key to check
    without it. The FINAL verification is not: it re-confirms, atomically
    with the claim read, that the captured incarnation is STILL current --
    see _VERIFY_DELIVERY_LUA. Without that, a stop+rehire linearizing
    between the two separate reads a naive version would do could capture
    a predecessor's incarnation, let the successor become current, and
    still validate the predecessor's stale claim as True: the exact
    confident-wrong-correlation bug this binding exists to close, reduced
    to a race instead of eliminated.
    """
    if not is_valid_reply_id(stream_id):
        return False
    try:
        incarnation = _incarnation(r, pod, tenant, agent)
    except Exception:
        return None
    if incarnation is None:
        return False
    try:
        stored = r.eval(
            _VERIFY_DELIVERY_LUA,
            2,
            incarnation_key(pod, tenant, agent),
            _key(pod, tenant, agent, stream_id, incarnation),
            incarnation,
        )
    except Exception:
        return None
    if stored is None:
        return False
    stored = _decoded(stored)
    return stored == source  # an undecodable stored value is None here: a verified mismatch, never an error


def claim_unanswered(r, *, pod: str, tenant: str, agent: str, source: str) -> str | None:
    """The newest delivery from `source` to `agent`'s CURRENT incarnation that no reply has answered yet,
    claimed exactly once, or None.

    One atomic Lua step re-checks the incarnation and takes (GET + DEL) the pointer `record_delivered` keeps,
    so two concurrent replies cannot both claim it and a later proactive message finds nothing. None for
    anything else: no pointer, expired, a stale incarnation, a malformed stored value, an unrepresentable
    name or a storage error. The caller still validates the id with `was_delivered`, so a pointer can never
    make a correlation the claim key would not also back.
    """
    try:
        incarnation = _incarnation(r, pod, tenant, agent)
        if incarnation is None:
            return None
        stored = r.eval(
            _CLAIM_UNANSWERED_LUA,
            2,
            incarnation_key(pod, tenant, agent),
            _unanswered_key(pod, tenant, agent, source, incarnation),
            incarnation,
        )
    except Exception:
        return None
    if stored is None or stored is False:
        return None
    stored = _decoded(stored)
    return stored if is_valid_reply_id(stored) else None


def mark_answered(r, *, pod: str, tenant: str, agent: str, source: str, stream_id: str) -> None:
    """An explicit, validated reply answered `stream_id`: if it is still the newest-unanswered pointer for
    (`agent`, `source`), clear it, so the NEXT message from `agent` is not correlated to an answered prompt.
    Best effort and silent: a failure only leaves a pointer that expires on its own."""
    if not is_valid_reply_id(stream_id):
        return
    try:
        incarnation = _incarnation(r, pod, tenant, agent)
        if incarnation is None:
            return
        r.eval(
            _MARK_ANSWERED_LUA,
            2,
            incarnation_key(pod, tenant, agent),
            _unanswered_key(pod, tenant, agent, source, incarnation),
            incarnation,
            stream_id,
        )
    except Exception:
        return
