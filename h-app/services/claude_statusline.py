"""Install the context-usage statusLine into a claude config dir.

Same idempotent-safe pattern as services.venv_path/services.tmux_conf:
setup.sh installs it into the default account's config dir (resolved via
``lib.profile_env.cli_config_dir("claude")``: ``~/.config/h-agent/accounts/claude/default``
when present, else ``~/.claude``) at bootstrap, h-mesh upgrade repairs existing
installs, and modules.tmux.ops.write_agent_guide installs it into a PROFILED
account's own config dir (~/.claude-<profile>) at hire time -- that directory
doesn't exist at all until an agent using that profile is actually hired, so
setup.sh/upgrade (which only ever touch the default account) can't cover it up
front.

claude only. codex and agy have their own separate statusline mechanisms
(or none) -- this is never installed into their config dirs, and callers
are expected to gate on the agent's own `cli` before calling it.
"""

import argparse
import json
import os
import shlex
import stat
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Callable

from lib.profile_env import cli_config_dir

REPO_ROOT = Path(__file__).resolve().parents[2]
SHIPPED_STATUSLINE = REPO_ROOT / "assets" / "statusline.py"


def _atomic_write_bytes(target: Path, payload: bytes, *, mode: int) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=str(target.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as f:
            os.fchmod(f.fileno(), mode)
            f.write(payload)
        os.replace(tmp_path, target)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _reject_symlinks(config_dir: Path) -> None:
    """Refuse symlinks on config_dir, scripts/, statusline.py, and settings.json
    before modifying anything on disk."""
    scripts_dir = config_dir / "scripts"
    target_script = scripts_dir / "statusline.py"
    settings_path = config_dir / "settings.json"
    for path in (config_dir, scripts_dir, target_script, settings_path):
        if path.is_symlink():
            raise ValueError(f"refusing symlink path: {path}")
    for directory in (config_dir, scripts_dir):
        if directory.exists() and not directory.is_dir():
            raise ValueError(f"expected directory, found non-directory: {directory}")
    for file_path in (target_script, settings_path):
        if file_path.exists() and not file_path.is_file():
            raise ValueError(f"expected regular file, found non-file: {file_path}")


def _is_private_config_dir(config_dir: Path) -> bool:
    if config_dir.parts[-4:] == ("h-agent", "accounts", "claude", "default"):
        return True
    try:
        if config_dir.exists() and (stat.S_IMODE(config_dir.stat().st_mode) & 0o077) == 0:
            return True
    except OSError:
        pass
    return False


def _copy_if_different(src: Path, dst: Path) -> bool:
    desired = src.read_bytes()
    if dst.exists() and dst.read_bytes() == desired:
        return False
    _atomic_write_bytes(dst, desired, mode=0o755)
    return True


def _merge_statusline_setting(settings_path: Path, script_path: Path) -> bool:
    """Add/overwrite only the `statusLine` key -- every other setting (the
    base image's own seeded defaults, or anything an operator added by
    hand) is preserved untouched, same as h-agent's own installer merges
    settings.json without clobbering it. Always writes atomically via a unique
    temp file, preserving existing file permissions (or using mode 0600 for
    private h-agent account settings on first creation)."""
    data: dict = {}
    mode: int
    if settings_path.exists():
        mode = stat.S_IMODE(settings_path.stat().st_mode)
        try:
            loaded = json.loads(settings_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                data = loaded
        except (json.JSONDecodeError, OSError):
            pass
    else:
        mode = 0o600 if _is_private_config_dir(settings_path.parent) else 0o644

    desired = {"type": "command", "command": f"python3 {shlex.quote(str(script_path))}"}
    if data.get("statusLine") == desired:
        return False

    data["statusLine"] = desired
    payload = (json.dumps(data, indent=2) + "\n").encode("utf-8")
    _atomic_write_bytes(settings_path, payload, mode=mode)
    return True


def install_statusline(config_dir: Path, *, log: Callable[[str], None] = print) -> None:
    """Idempotently install the statusline script and settings.json entry
    into config_dir (a claude config dir, e.g. ~/.claude, ~/.claude-work, or
    ~/.config/h-agent/accounts/claude/default)."""
    _reject_symlinks(config_dir)
    target_script = config_dir / "scripts" / "statusline.py"
    script_changed = _copy_if_different(SHIPPED_STATUSLINE, target_script)
    target_script.chmod(0o755)

    settings_changed = _merge_statusline_setting(config_dir / "settings.json", target_script)

    if script_changed or settings_changed:
        log(f"  • {config_dir}: statusline installed")
    else:
        log(f"  • {config_dir}: statusline already up to date")


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="h-mesh install-claude-statusline",
        description="Install the context-usage statusLine into a claude config dir.",
    )
    parser.add_argument(
        "--default",
        action="store_true",
        help="Install into the resolved default Claude config dir (private h-agent dir if present, else ~/.claude).",
    )
    parser.add_argument(
        "config_dir",
        nargs="?",
        help="Path to a claude config dir, e.g. ~/.claude (omit or pass --default to auto-resolve)",
    )
    args = parser.parse_args(argv)
    if args.default and args.config_dir is not None:
        parser.error("cannot specify both --default and config_dir")
    target = cli_config_dir("claude") if (args.default or args.config_dir is None) else Path(args.config_dir)
    install_statusline(target)


if __name__ == "__main__":
    main()
