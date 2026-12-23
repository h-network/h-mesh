"""Prove the headless port end to end against real Redis and a fake h-agent.

The `h-agent` on PATH is the deterministic stand-in from
tests/fake_h_agent.py, so no vendor CLI, account or network is involved. What
is real: the port, `lib.h_agent_contract`, `lib.chat_memory` (including the
atomic `commit_exchange`) and Redis. Correctness is checked on what the child
process actually received (argv and stdin) and on what landed in Redis, not
on any model's comprehension.
"""

import json
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import redis

H_APP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(H_APP))
sys.path.insert(0, str(H_APP.parent / "tests"))

import fake_h_agent  # noqa: E402
from core.channels import send  # noqa: E402
from core.envelope import parse  # noqa: E402
from core.keys import prefix  # noqa: E402
from modules.headless.port import deliver_headless  # noqa: E402


def main() -> None:
    url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
    pod = os.environ.get("POD", "ci-headless")
    tenant = os.environ.get("TENANT", "ci-headless")
    sender = "smoke-caller"
    agent = "smoke-headless"
    r = redis.Redis.from_url(url)
    r.ping()
    registry = prefix(pod, tenant, resource="registry")

    def cleanup() -> None:
        r.hdel(registry, sender, agent)
        for name in (sender, agent):
            keys = list(r.scan_iter(match=prefix(pod, tenant, agent=name) + ":*"))
            if keys:
                r.delete(*keys)

    def queue(payload: dict) -> None:
        send(r, pod=pod, tenant=tenant, source=sender, destination=agent, payload=payload)
        raw = r.lpop(prefix(pod, tenant, sender, "egress"))
        r.rpush(prefix(pod, tenant, agent, "ingress"), raw)

    cleanup()
    with tempfile.TemporaryDirectory() as tmp:
        # The port rebuilds the child's PATH (venv bin first, then ~/.local/bin),
        # so the fake lives in a throwaway venv and HOME is a throwaway too:
        # a real ~/.local/bin/h-agent must not shadow it.
        bin_dir = Path(tmp) / "venv" / "bin"
        bin_dir.mkdir(parents=True)
        (Path(tmp) / "home").mkdir()
        fake_h_agent.install(bin_dir)
        try:
            r.hset(registry, mapping={sender: "tmux", agent: "headless"})
            r.set(prefix(pod, tenant, agent=agent, resource="cwd"), str(Path(tmp) / "work"))

            with patch.dict(os.environ, {
                "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
                "VIRTUAL_ENV": str(bin_dir.parent),
                "HOME": str(Path(tmp) / "home"),
            }):
                queue({"text": "first", "context": "ctx-a"})
                deliver_headless(r, pod=pod, tenant=tenant, agent=agent)
                queue({"text": "second", "context": "ctx-a"})
                deliver_headless(r, pod=pod, tenant=tenant, agent=agent)
                queue({"text": "no context at all"})
                deliver_headless(r, pod=pod, tenant=tenant, agent=agent)

            calls = fake_h_agent.calls(bin_dir)
            if len(calls) != 3:
                raise AssertionError(f"expected 3 h-agent runs, got {len(calls)}")
            first, second, plain = calls
            if first["argv"][:2] != ["run", "claude"] or "--session" in " ".join(first["argv"]):
                raise AssertionError(f"unexpected argv: {first['argv']!r}")
            if json.loads(first["stdin"])["history"] != []:
                raise AssertionError(f"first call must have no history: {first['stdin']!r}")
            history = json.loads(second["stdin"])["history"]
            if [m["content"] for m in history] != ["first", "reply-1"] or set(history[0]) != {"role", "content"}:
                raise AssertionError(f"second call history wrong: {history!r}")
            # A message that names no context runs in the default rolling "office" context.
            if json.loads(plain["stdin"]) != {"prompt": "[from smoke-caller] no context at all", "history": []}:
                raise AssertionError(f"no-context call must use the office context: {plain!r}")

            for _ in range(3):
                r.lpop(prefix(pod, tenant, agent, "egress"))

            send(r, pod=pod, tenant=tenant, source=sender, destination=agent, payload={}, kind="ListContexts")
            r.rpush(prefix(pod, tenant, agent, "ingress"), r.lpop(prefix(pod, tenant, sender, "egress")))
            deliver_headless(r, pod=pod, tenant=tenant, agent=agent)
            reply = parse(r.lpop(prefix(pod, tenant, agent, "egress")))
            if sorted(reply["payload"].get("contexts", [])) != ["ctx-a", "office"]:
                raise AssertionError(f"ListContexts reply wrong: {reply['payload']!r}")
            if r.llen(prefix(pod, tenant, agent=agent, resource="headless.usage")) != 3:
                raise AssertionError("expected one usage record per run")
        finally:
            cleanup()

    print(
        "real Redis headless smoke passed: paired-history recall, the default office context, "
        "ListContexts and usage records verified against real ChatMemory state"
    )


if __name__ == "__main__":
    main()
