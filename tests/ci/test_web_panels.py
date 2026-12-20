"""Security contract checks for the zero-build console browser assets."""

import re
from pathlib import Path


WEB_DIR = Path(__file__).resolve().parents[2] / "h-app" / "clients" / "web"


def test_token_not_in_browser_assets():
    assert (WEB_DIR / "ui" / "terminal.js").is_file()
    for path in [
        WEB_DIR / "index.html",
        WEB_DIR / "app.js",
        WEB_DIR / "style.css",
        WEB_DIR / "terminal.css",
        WEB_DIR / "vendor" / "xterm.js",
        WEB_DIR / "vendor" / "xterm.css",
        *sorted((WEB_DIR / "ui").glob("*.js")),
    ]:
        assert path.is_file(), f"Missing web asset: {path}"
        content = path.read_text(encoding="utf-8")
        assert "API_TOKEN" not in content, f"API_TOKEN reference found in {path.name}"
        assert "Authorization" not in content, f"Authorization reference found in {path.name}"


def test_terminal_js_readonly_guarantee_and_bypass_protection():
    """Prove client-side read-only guarantee is wired at both xterm and onData layers."""
    js = (WEB_DIR / "ui" / "terminal.js").read_text(encoding="utf-8")
    assert "this.isReadOnly = true" in js
    assert "disableStdin: this.isReadOnly" in js
    assert "this.term.options.disableStdin = this.isReadOnly" in js
    on_data = re.search(
        r"this\.term\.onData\(\([^)]*\)\s*=>\s*\{(.*?)\n\s*\}\);",
        js,
        flags=re.S,
    )
    assert on_data is not None, "Missing this.term.onData callback in ui/terminal.js"
    assert (
        "if (!this.isReadOnly && this.socket && this.socket.readyState === WebSocket.OPEN && this.agent)"
        in on_data.group(1)
    )
    assert "mode: initialMode" in js or "mode: mode" in js
