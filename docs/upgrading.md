# Upgrading & Restarting Daemons

## Upgrading a host office (`h-mesh-upgrade`)

`h-mesh-upgrade` (`services.upgrade`) updates an existing host install in place -- `git pull --ff-only`, reinstall, then execute a fresh interpreter of the updated tree to prepare configuration and cleanly restart the daemons `setup.sh` started (stop via `SIGTERM`/`SIGKILL` fallback, then start fresh with the current environment). It won't double-start daemons against an already-running install: it always stops first.

```bash
h-mesh-upgrade --pod mypod --tenant mytenant
```

The fresh phase preserves an existing `API_TOKEN` even if a different one is ambient, or generates and persists one in the tenant's mode-`0600` config before starting API. It preserves the other stored settings. The reply relay always runs; API runs with the token; Telegram/session still require both Telegram settings. Without complete TLS settings or `H_MESH_ALLOW_PLAINTEXT=1`, API uses loopback and prints the exact settings needed for non-loopback access. Repeating upgrade restarts one daemon set and keeps the token and office state; already-hired host panes are preserved.

### First transition from a pre-fix upgrader

Run the ordinary command above, then run this once from a fresh shell/process with the same identity and any explicit Redis/venv/tmux flags:

```bash
h-mesh-upgrade --pod mypod --tenant mytenant --skip-pull --skip-install
```

The first old interpreter keeps its imported daemon roster after updating files; the second invocation loads the new fresh-interpreter handoff and establishes the token/API/relay configuration. A third invocation is safe: the token and state stay unchanged while daemons are cleanly restarted. New upgraders perform the fresh handoff themselves and need only one call. The [migration proof](upgrade-token-proof.md) records the old/second/third sequence and the isolated container transition with exact commands.

### Flags & repairs

`h-mesh-upgrade` accepts the same pod/tenant/redis-url/session/tmux-tmpdir/tmux-socket/venv flags as `setup.sh`, plus `--skip-install` and `--skip-pull` (`h-mesh-upgrade --help` for the full list). Pod and tenant must be valid non-empty `h-mesh` names; an invalid value is rejected before the upgrade stops or starts anything. It also re-persists the venv bin dir on `PATH`, re-installs the default `assets/tmux.conf` link (repairing the old root-path link), and re-installs the default account's statusline, so running it repairs an install that predates any of those fixes.

> **Known limit:** a hired agent's tmux pane inherits its environment once, at creation. Upgrading restarts `h-mesh`'s own daemons and reinstalls the code they run, but it cannot reach into an already-hired agent's live pane and refresh its env -- that agent keeps whatever it started with until it's re-hired or its window is otherwise recreated. This is deliberate: forcing that refresh would mean killing live agent sessions on every upgrade.

## Upgrading a container office

Upgrade container offices from the host by updating the checkout, then rerunning bootstrap for the **same pod and tenant**, using its existing generated `.env` and named volumes:

```bash
git pull --ff-only
./container/bootstrap.sh --pod mypod --tenant mytenant --non-interactive
```

Do not hand-edit `.env` or run `down -v` during this transition. Bootstrap creates a missing token, preserves an established one, rebuilds/recreates the container, and setup starts the current API/relay daemon set. Boards, inboxes and registry live in the retained state volume. Container panes are recreated from that registry; this does not preserve running pane processes. On a pre-fix office without transport settings, the upgrade succeeds with container-loopback API and the last output line plus `SUMMARY.md` explain why the published port stays closed. To open it, configure existing host TLS paths through `API_TLS_CERT`/`API_TLS_KEY`, or explicitly accept plaintext on the bootstrap rerun:

```bash
H_MESH_ALLOW_PLAINTEXT=1 ./container/bootstrap.sh --pod mypod --tenant mytenant --non-interactive
```

Container offices use this host-side bootstrap rerun instead of pulling Git from inside the image. If an image was already built from the exact checkout SHA, `H_MESH_IMAGE=<that-tag>` with `--skip-build` reuses it. See [`docs/container.md`](container.md) for full container deployment details.

## Starting daemons without upgrading (`h-mesh-start`)

`h-mesh-start` (`services.daemons`) starts the same daemons without pulling or reinstalling -- useful after a crash, or on a host where they aren't running yet. It's duplicate-safe: a daemon it finds already alive (via its authenticated pidfile) is left running rather than started a second time.

Pidfiles are paired with the Linux process start time, and daemon management opens a Linux `pidfd` before authentication then signals through that same process handle, so a reused numeric PID cannot redirect a signal to an unrelated process. If ownership cannot be proved, daemon management fails closed and reports the condition without signalling; a stale PID that demonstrably belongs to another process is treated as the normal "daemon not running" state. A start is atomic with respect to processes that invocation creates: they are reported as started only after surviving the startup health window, and if any one fails, all newly created siblings are stopped. Processes found running before the invocation are never part of that rollback.

```bash
h-mesh-start --pod mypod --tenant mytenant
```
