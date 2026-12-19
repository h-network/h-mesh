"""``python -m clients.telegram_headless`` entry point."""
from __future__ import annotations

import sys

from clients.telegram_headless import main

if __name__ == "__main__":
    raise SystemExit(main())
