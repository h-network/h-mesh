"""Office usage report: the data behind ``office usage`` and ``GET /usage``.

One implementation, two doors. ``collect_usage`` reads the office-wide
``usage`` stream (tmux agents, priced when a rate is known) and each headless /
openshell agent's ``headless.usage`` list (native counters, never priced) and
returns plain data; printing stays in ``modules/office/cli.py``.
"""
from __future__ import annotations

import collections
import json
import math
from datetime import datetime, timezone

from core.keys import prefix
from core.registry import TUI_PORT_TYPES, members, port_type

from .pricing import calculate_cost, load_pricing


def _text(value) -> str:
    # Strict: undecodable bytes raise UnicodeDecodeError (a ValueError); every
    # caller treats that as "this record is unreadable" and skips it.
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)


def parse_timestamp(value) -> datetime | None:
    """A UTC datetime, or None when unreadable (including near the datetime bounds)."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(_text(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None


def _fields(raw: dict) -> dict[str, str]:
    return {_text(key): _text(value) for key, value in raw.items()}


def _refuse_constant(token: str):
    raise ValueError(token)


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):  # 1e999 parses to inf; JSON clients cannot read it
        raise ValueError(text)
    return value


def load_record(raw) -> dict | None:
    """A JSON object, or None. NaN/Infinity/1e999 parse in Python but are not JSON."""
    try:
        record = json.loads(_text(raw), parse_constant=_refuse_constant, parse_float=_finite_float)
    except (TypeError, ValueError):
        return None
    return record if isinstance(record, dict) else None


# A counter outside +-2**53 cannot be represented exactly by a JSON client and is
# not a plausible token count; such a record is malformed. It also keeps every
# sum below float range.
MAX_COUNTER = 2 ** 53


def finite_number(value) -> bool:
    """A real, bounded, finite number (never a bool). Safe for any Python int."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    if isinstance(value, int):
        return -MAX_COUNTER <= value <= MAX_COUNTER
    return math.isfinite(value) and abs(value) <= MAX_COUNTER


def finite_number_sum(value) -> bool:
    """An aggregate may exceed one counter's bound, but must still be finite."""
    return not isinstance(value, float) or math.isfinite(value)


def _sanitize_rate_limits(value) -> dict | None:
    """The optional rate-limit metadata if it has the shape `office usage` prints, else None.

    Dropped whole when malformed so the row keeps its counts; `primary` (and
    `secondary`) must be objects whose `used_percent` is a bounded number, and
    `plan_type` text.
    """
    if not isinstance(value, dict):
        return None
    for window in ("primary", "secondary"):
        entry = value.get(window)
        if entry is None:
            continue
        if not isinstance(entry, dict):
            return None
        used = entry.get("used_percent")
        if used is not None and not finite_number(used):
            return None
    plan = value.get("plan_type")
    if plan is not None and not isinstance(plan, str):
        return None
    return value


def headless_usage_rows(r, pod: str, tenant: str, agent_filter: str | None, since_dt) -> list[dict]:
    """Native-counter rows for headless agents, from each one's raw run records.

    modules/headless/port.py appends one record per `h-agent run` that
    reported usage. Counters keep the vendor's own names and are only summed
    per (agent, cli, model); nothing is translated, zero-filled or priced,
    and a run that reported no usage adds no counters. `usage_is_incomplete`
    is sticky: one incomplete run marks the whole row.
    """
    try:
        agents = sorted(members(r, pod=pod, tenant=tenant))
    except Exception:
        return []
    grouped: dict[tuple, dict] = {}
    for agent in agents:
        if agent_filter is not None and agent != agent_filter:
            continue
        if port_type(r, pod=pod, tenant=tenant, agent=agent) not in ("headless", "openshell"):
            continue
        for raw in r.lrange(prefix(pod, tenant, agent=agent, resource="headless.usage"), 0, -1):
            rec = load_record(raw)
            if rec is None or not isinstance(rec.get("usage"), dict):
                continue
            # Validate the whole record first: nothing is aggregated from one
            # that is only partly usable.
            cli = rec.get("cli") or "unknown"
            model = rec.get("model")
            if not isinstance(cli, str) or not (model is None or isinstance(model, str)):
                continue
            if since_dt is not None:
                ts = parse_timestamp(rec.get("ts"))
                if ts is not None and ts < since_dt:
                    continue
            counters = {
                str(name): value for name, value in rec["usage"].items() if finite_number(value)
            }
            key = (agent, cli, model)
            row = grouped.setdefault(
                key, {"agent": key[0], "cli": key[1], "model": key[2], "runs": 0,
                      "usage": {}, "usage_is_incomplete": False},
            )
            row["runs"] += 1
            if rec.get("usage_is_incomplete") is True:
                row["usage_is_incomplete"] = True
            for name, value in counters.items():
                row["usage"][name] = row["usage"].get(name, 0) + value
    for row in grouped.values():
        row["usage"] = {name: value for name, value in row["usage"].items() if finite_number_sum(value)}
    return [grouped[k] for k in sorted(grouped, key=lambda k: (k[0], k[1], k[2] or ""))]




def collect_usage(r, pod: str, tenant: str, *, agent: str | None = None, since_dt: datetime | None = None) -> dict:
    """``{"rows": [...], "total_usd": float, "headless": [...]}`` for the office.

    ``agent`` restricts every part to one agent; ``since_dt`` drops records
    stamped before it (a record without a readable timestamp is kept).
    """
    usage_key = prefix(pod, tenant, resource="usage")
    entries = r.xrange(usage_key, min="-", max="+")

    aggregates = collections.defaultdict(lambda: {"input": 0, "cache_read": 0, "cache_write": 0, "output": 0})
    latest_rate_limits = {}

    for item in entries:
        try:
            raw_fields = item[1] if isinstance(item, tuple) and len(item) == 2 else item
            fields = _fields(raw_fields) if hasattr(raw_fields, "items") else {}
        except Exception:
            continue
        raw_usage = fields.get("usage")
        if not raw_usage:
            continue
        rec = load_record(raw_usage)
        if rec is None:
            continue

        # Validate the whole record before touching any aggregate: one bad
        # field (an unhashable model, a counter that is not a number) skips
        # that record only.
        rec_agent = rec.get("agent", "unknown")
        cli = rec.get("cli", "unknown")
        model = rec.get("model", "unknown")
        if not all(isinstance(value, str) for value in (rec_agent, cli, model)):
            continue
        try:
            counts = {
                name: int(rec.get(name, 0) or 0) for name in ("input", "cache_read", "cache_write", "output")
            }
        except (TypeError, ValueError, OverflowError):
            continue
        if not all(finite_number(value) for value in counts.values()):
            continue
        rate_limits = _sanitize_rate_limits(rec.get("rate_limits"))

        if agent is not None and rec_agent != agent:
            continue

        if since_dt is not None:
            ts = parse_timestamp(rec.get("ts"))
            if ts is not None and ts < since_dt:
                continue

        key = (rec_agent, cli, model)
        for name, value in counts.items():
            aggregates[key][name] += value
        if rate_limits:
            latest_rate_limits[key] = rate_limits

    # Check for enrolled agents running unmeasurable CLIs (agy)
    try:
        all_members = sorted(members(r, pod=pod, tenant=tenant))
    except Exception:
        all_members = []
    agy_agents = set()
    for ag in all_members:
        if agent is not None and ag != agent:
            continue
        # Only tmux agents are unmeasurable: a headless agy agent reports
        # native counters through modules/headless/port.py instead.
        if port_type(r, pod=pod, tenant=tenant, agent=ag) not in TUI_PORT_TYPES:
            continue
        launch_val = _text(r.get(prefix(pod, tenant, agent=ag, resource="launch")) or "")
        if launch_val == "agy":
            agy_agents.add(ag)

    pricing = load_pricing()
    rows = []
    total_usd = 0.0

    for (row_agent, cli, model), counts in sorted(aggregates.items()):
        try:
            cost, is_priced = calculate_cost(
                model,
                input_tokens=counts["input"],
                cache_read=counts["cache_read"],
                cache_write=counts["cache_write"],
                output_tokens=counts["output"],
                pricing=pricing,
            )
            if cost is not None and not math.isfinite(cost):
                cost, is_priced = None, False
        except (OverflowError, ValueError, TypeError):
            cost, is_priced = None, False
        if is_priced and cost is not None:
            total_usd += cost
        row_dict = {
            "agent": row_agent,
            "cli": cli,
            "model": model,
            "input": counts["input"],
            "cache_read": counts["cache_read"],
            "cache_write": counts["cache_write"],
            "output": counts["output"],
            "usd": round(cost, 4) if (is_priced and cost is not None) else None,
            "unpriced": not is_priced,
        }
        if (row_agent, cli, model) in latest_rate_limits:
            row_dict["rate_limits"] = latest_rate_limits[(row_agent, cli, model)]
        rows.append(row_dict)

    for ag in sorted(agy_agents):
        rows.append({
            "agent": ag,
            "cli": "agy",
            "model": "not collected",
            "input": 0,
            "cache_read": 0,
            "cache_write": 0,
            "output": 0,
            "usd": None,
            "unpriced": True,
            "collected": False,
        })

    return {
        "rows": rows,
        "total_usd": total_usd,
        "headless": headless_usage_rows(r, pod, tenant, agent, since_dt),
    }
