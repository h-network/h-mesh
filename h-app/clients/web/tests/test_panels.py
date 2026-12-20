"""Static security contract check for the zero-build console browser assets."""

from pathlib import Path


WEB_DIR = Path(__file__).resolve().parent.parent


def test_token_not_in_browser_assets():
    for path in [
        WEB_DIR / "index.html",
        WEB_DIR / "app.js",
        WEB_DIR / "style.css",
        WEB_DIR / "terminal.css",
        *sorted((WEB_DIR / "ui").glob("*.js")),
    ]:
        content = path.read_text(encoding="utf-8")
        assert "API_TOKEN" not in content
        assert "Authorization" not in content
