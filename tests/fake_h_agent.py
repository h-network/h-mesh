"""A deterministic stand-in `h-agent` executable for headless-port tests.

`install(directory)` writes an executable named `h-agent` into `directory`
(put it first on PATH) that logs every invocation as one JSON line in
`<directory>/calls.jsonl` -- argv, stdin, cwd and the env vars the port is
responsible for -- and prints one `--json` result object. The result comes
from `<directory>/config.json` (see `configure`), defaulting to a completed
run answering `reply-<call number>` with native-looking usage.
"""
from __future__ import annotations

import json
import os
import stat
import sys
from pathlib import Path

_SCRIPT = '''#!{python}
import json, os, subprocess, sys

directory = os.path.dirname(os.path.abspath(__file__))
stdin = sys.stdin.read()
calls = os.path.join(directory, "calls.jsonl")
number = 1
if os.path.exists(calls):
    with open(calls) as handle:
        number += sum(1 for _ in handle)
watched = ("AGENT_NAME", "AGENT_PROVIDER_URL", "AGENT_PROVIDER_TOKEN", "AGENT_PROVIDER_MODEL",
           "AGENT_PROVIDER_SMALL_MODEL", "AGENT_SKIP_PERMISSIONS", "AGENT_CLAUDE_TOOLS",
           "CLAUDE_CONFIG_DIR", "CODEX_HOME", "CLAUDE_CODE_OAUTH_TOKEN",
           "PATH", "OFFICE_TOOLS", "POD", "TENANT")
config_path = os.path.join(directory, "config.json")
config = json.load(open(config_path)) if os.path.exists(config_path) else {{}}
# Optional: run OFFICE_TOOLS (as the vendor CLI's shell tool would) with this
# process's environment, recording how each invocation ended.
office_results = []
for args in config.get("office", []):
    try:
        proc = subprocess.run([os.environ.get("OFFICE_TOOLS", "h-mesh-office")] + args,
                              capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
        office_results.append({{"args": args, "returncode": proc.returncode,
                                "stdout": proc.stdout[:300], "stderr": proc.stderr[:300]}})
    except Exception as exc:
        office_results.append({{"args": args, "error": type(exc).__name__}})
# Optional: files (relative to the cwd) to read at run time, so a test can see
# what the port had written there BEFORE the agent started.
files = {{}}
for name in config.get("read", []):
    try:
        files[name] = open(name, encoding="utf-8").read()
    except OSError:
        files[name] = None
with open(calls, "a") as handle:
    handle.write(json.dumps({{
        "argv": sys.argv[1:], "stdin": stdin, "cwd": os.getcwd(),
        "env": {{k: os.environ[k] for k in watched if k in os.environ}},
        "office": office_results, "files": files,
    }}) + "\\n")
if "--stream" in sys.argv:
    # JSON Lines per h-agent docs/run.md. config: `events` (extra records between
    # started and the terminal: records with a `type` plus fields), `terminal` ("completed"
    # | "failed" | "cancelled" | "none"), `hang` (seconds to sleep after run.started,
    # flushed, so a test can cancel a live run), `spawn_child` (a `sleep` in the
    # same process group, to prove the group is killed) and `stdout` (raw output).
    provider = sys.argv[2] if len(sys.argv) > 2 else "claude"
    run_id = config.get("run_id", "run-%d" % number)
    seq = [0]
    def emit(kind, **fields):
        seq[0] += 1
        rec = {{"run_id": run_id, "provider": provider, "sequence": seq[0], "type": kind}}
        rec.update(fields)
        sys.stdout.write(json.dumps(rec) + "\\n")
        sys.stdout.flush()
    started = os.path.join(directory, "starts.jsonl")
    child = None
    if config.get("spawn_child"):
        # `True`: a `sleep` in this process group; "session": in its own session, like the
        # vendor the real h-agent starts. Either inherits (and so holds) stdout and stderr.
        child = subprocess.Popen(["sleep", "300"], start_new_session=(config["spawn_child"] == "session"))
    if config.get("term") == "forward":
        import signal
        def on_term(signum, frame):
            # What the pinned runner does: stop the vendor's group, then report.
            if child is not None:
                try:
                    os.killpg(child.pid, signal.SIGKILL) if config["spawn_child"] == "session" else child.kill()
                except OSError:
                    pass
            for n in range(config.get("flood", 0)):
                emit("assistant.delta", text="f" * 4000)
            emit("run.cancelled", status="cancelled", usage={{"input_tokens": 7}}, duration_ms=9)
            sys.exit(130)
        signal.signal(signal.SIGTERM, on_term)
    with open(started, "a") as handle:
        handle.write(json.dumps({{"pid": os.getpid(), "pgid": os.getpgid(0),
                                 "child": child.pid if child else None, "run_id": run_id}}) + "\\n")
    if "stdout" in config:
        sys.stdout.write(config["stdout"])
        sys.stdout.flush()
    else:
        emit("run.started")
    if config.get("hang"):
        import time
        time.sleep(config["hang"])
    for extra in config.get("events", []):
        extra = dict(extra)
        emit(extra.pop("type"), **extra)
    terminal = config.get("terminal", "completed")
    if "stdout" not in config and terminal != "none":
        result = {{"duration_ms": 5, "response": "reply-%d" % number,
                  "usage": {{"input_tokens": 3, "output_tokens": 2}}}}
        result.update(config.get("result", {{}}))
        # A `result.status` (the --json vocabulary) selects the terminal event.
        terminal = result.pop("status", terminal)
        if terminal == "failed" and "error" not in result:
            result["error"] = {{"code": "vendor_error", "message": "boom", "exit_code": 1}}
        if terminal == "cancelled":
            result.setdefault("response", "partial")
        # `status_claim` makes the record contradict its own type.
        emit("run." + terminal, status=config.get("status_claim", terminal), **result)
    if config.get("hang_after"):
        import time
        time.sleep(config["hang_after"])
    sys.exit(config.get("exit", 0))
if "stdout" in config:
    sys.stdout.write(config["stdout"])
else:
    result = {{"run_id": "run-%d" % number, "provider": sys.argv[2] if len(sys.argv) > 2 else "claude",
              "status": "completed", "duration_ms": 5, "response": "reply-%d" % number,
              "usage": {{"input_tokens": 3, "output_tokens": 2}}}}
    result.update(config.get("result", {{}}))
    sys.stdout.write(json.dumps(result))
sys.exit(config.get("exit", 0))
'''


def install(directory: str | os.PathLike) -> Path:
    directory = Path(directory)
    path = directory / "h-agent"
    path.write_text(_SCRIPT.format(python=sys.executable))
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def configure(directory: str | os.PathLike, **config) -> None:
    (Path(directory) / "config.json").write_text(json.dumps(config))


def calls(directory: str | os.PathLike) -> list[dict]:
    path = Path(directory) / "calls.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]
