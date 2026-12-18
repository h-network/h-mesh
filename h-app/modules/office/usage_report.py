"""Office usage report: the data behind ``office usage`` and ``GET /usage``.

One implementation, two doors. ``collect_usage`` reads the office-wide
``usage`` stream (tmux agents, priced when a rate is known) and each headless /
openshell agent's ``headless.usage`` list (native counters, never priced) and
returns plain data; printing stays in ``modules/office/cli.py``.
"""
from __future__ import annotations

import collections
import json
from datetime import datetime, timezone

from core.keys import prefix
from core.registry import TUI_PORT_TYPES, members, port_type

from .pricing import calculate_cost, load_pricing


def _text(value) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def parse_timestamp(value) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(_text(value).replace("Z", "+00:00"))
    except (AttributeError, TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _fields(raw: dict) -> dict[str, str]:
    return {_text(key): _text(value) for key, value in raw.items()}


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
            try:
                rec = json.loads(raw)
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(rec, dict) or not isinstance(rec.get("usage"), dict):
                continue
            if since_dt is not None:
                ts = parse_timestamp(rec.get("ts"))
                if ts is not None and ts < since_dt:
                    continue
            key = (agent, rec.get("cli") or "unknown", rec.get("model"))
            row = grouped.setdefault(
                key, {"agent": key[0], "cli": key[1], "model": key[2], "runs": 0,
                      "usage": {}, "usage_is_incomplete": False},
            )
            row["runs"] += 1
            if rec.get("usage_is_incomplete") is True:
                row["usage_is_incomplete"] = True
            for name, value in rec["usage"].items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    row["usage"][name] = row["usage"].get(name, 0) + value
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
        raw_fields = item[1] if isinstance(item, tuple) and len(item) == 2 else item
        fields = _fields(raw_fields) if hasattr(raw_fields, "items") else {}
        raw_usage = fields.get("usage")
        if not raw_usage:
            continue
        try:
            rec = json.loads(raw_usage)
        except (TypeError, json.JSONDecodeError):
            continue
        if not isinstance(rec, dict):
            continue

        rec_agent = rec.get("agent", "unknown")
        if agent is not None and rec_agent != agent:
            continue

        if since_dt is not None:
            ts = parse_timestamp(rec.get("ts"))
            if ts is not None and ts < since_dt:
                continue

        cli = rec.get("cli", "unknown")
        model = rec.get("model", "unknown")
        key = (rec_agent, cli, model)
        aggregates[key]["input"] += int(rec.get("input", 0) or 0)
        aggregates[key]["cache_read"] += int(rec.get("cache_read", 0) or 0)
        aggregates[key]["cache_write"] += int(rec.get("cache_write", 0) or 0)
        aggregates[key]["output"] += int(rec.get("output", 0) or 0)
        if rec.get("rate_limits"):
            latest_rate_limits[key] = rec["rate_limits"]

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
        cost, is_priced = calculate_cost(
            model,
            input_tokens=counts["input"],
            cache_read=counts["cache_read"],
            cache_write=counts["cache_write"],
            output_tokens=counts["output"],
            pricing=pricing,
        )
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
