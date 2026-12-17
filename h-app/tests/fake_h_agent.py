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
