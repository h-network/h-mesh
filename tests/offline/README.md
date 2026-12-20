# Offline Lab Test Tier (`tests/offline/`)

`h-mesh` uses a shared two-tier test layout at repo root:

1. **CI tier (`tests/ci/`)** — discovered by `pyproject.toml` (`testpaths = ["tests/ci"]`), run via `make test` (`python -m tools.run_tests`), and enforced by `h-app/tools/test_nodeids.txt`. Runs on every PR in GitHub Actions.
2. **Offline lab tier (`tests/offline/`)** — holds the 11 slow, subprocess/PTY/stub-heavy setup wizard, non-interactive setup, container bootstrap, and hire-wait integration suites (214 tests). Excluded from default CI collection so GitHub Actions stays fast and focused.

Both tiers sit at depth 2 beneath the repository root and share `tests/conftest.py` (inheriting `managed_tmpdir`, private Redis/HOME guards, orphan reaping, and tmux/token scrubbing) as well as shared helper modules in `tests/`.

## Running the offline lab tier

Run from the repository root on an approved isolated lab VM (never on a live office host):

```bash
make test-offline
# equivalent to:
python -m tools.run_tests --offline
```
