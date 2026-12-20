# Offline Lab Test Tier (`lab-tests/`)

`h-mesh` uses a two-tier test layout:

1. **Lean CI tier (`h-app/`)** — discovered by `pyproject.toml` (`testpaths = ["h-app"]`) and enforced by `python -m tools.run_tests` and `h-app/tools/test_nodeids.txt`. Runs on every PR in GitHub Actions and covers core protocol, API, security, TLS staging, upgrade safety, and fast unit/integration contracts.
2. **Offline lab tier (`lab-tests/`)** — lives outside `h-app/` so GitHub Actions stays fast and focused. Holds slow, subprocess/PTY/stub-heavy setup wizard, non-interactive setup, container bootstrap, and hire-wait integration suites that are executed on dedicated lab VMs.

## Running the offline lab tier

Run from the repository root on an approved isolated lab VM (never on a live office host):

```bash
pytest lab-tests/
```

Shared test helpers in `h-app/tests/` (`_setup_test_env`, `_tls_test_material`, `_container_bootstrap_helpers`, etc.) are made importable automatically via `lab-tests/conftest.py`.
