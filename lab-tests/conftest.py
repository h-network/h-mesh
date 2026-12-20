"""Make shared test helpers under h-app/tests/ importable for lab-tests/."""

import sys
from pathlib import Path

_H_APP_TESTS = str(Path(__file__).resolve().parents[1] / "h-app" / "tests")
if _H_APP_TESTS not in sys.path:
    sys.path.insert(0, _H_APP_TESTS)
