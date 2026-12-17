# Demo & walkthrough recording

A real office, built live and recorded as it runs -- nothing staged. The walkthrough
(`docs/demo/walkthrough.sh`) prints each command in yellow and then runs exactly that
command, with a blue explanation before it:

1. **`pm` in tmux** -- `./setup.sh --host --non-interactive` sets up h-mesh with one agent, `pm`.
2. **Multi-CLI tmux colleagues** -- `pm` hires `tmux` colleagues on different CLIs (`codex`, `grok`
   by default); `h-mesh-office peers` and `status` show the shared roster and board.
3. **Headless colleagues sharing a context** -- `pm` hires `headless` agents on different CLIs
   (`claude`, `codex`, `grok`) and sends each of them messages under the same
   `--context sprint-review`. Memory is per agent: each one keeps its own turns under that context
   name and recalls them later (they do not read each other's); `h-mesh-office contexts -a <agent>`
   shows each agent's live contexts.
4. **Release** -- `h-mesh-office let-go <agent>` retires every hired agent, and `peers` / `status`
   show the office back to `pm`.

```sh
docs/demo/walkthrough.sh --dry-run   # banner, explanations and commands only; runs nothing
docs/demo/walkthrough.sh             # the real thing, in its own pod/tenant (demo/showcase)
docs/demo/record_demo.sh --check     # are asciinema, agg and ffmpeg installed?
docs/demo/record_demo.sh             # asciinema -> agg -> ffmpeg
```

`docs/demo/record_demo.sh` records `docs/demo/poc.cast` with `asciinema`, renders
`docs/assets/demo.gif` with `agg`, and encodes `docs/assets/demo.mp4` with `ffmpeg`; run it on a VM
that can run `./setup.sh --host` and has the vendor CLIs logged in. The recorder stops, and renders
no GIF or MP4, if the walkthrough fails (`asciinema` itself exits 0 either way). The real run refuses
to start from a live office's shell (`AGENT_NAME`, `TMUX_SESSION`, `TMUX_SOCKET`, `H_MESH_RUN_DIR`),
with a `REDIS_URL` that carries userinfo, a query or a fragment (any of which can hold a password), or
on a pod/tenant that already has state -- on disk, resolved from the repo root, or in Redis, checked by
`setup.sh --require-fresh-office` before anything is written (and refused if that cannot be checked) --
and it validates every CLI name first. Set `DEMO_PROVIDER` (plus `DEMO_PROVIDER_URL`, `DEMO_PROVIDER_MODEL` and optionally
`DEMO_PROVIDER_TOKEN`) to run the whole office, `pm` included, on a local provider; without it every
agent uses its vendor CLI's own login. Other settings: `DEMO_POD` / `DEMO_TENANT` / `DEMO_PAUSE` /
`DEMO_PM_CLI` / `DEMO_TMUX_CLIS` / `DEMO_HEADLESS_CLIS` / `DEMO_CONTEXT`, `DEMO_DRY_RUN=1` to change the cast (see
`walkthrough.sh --help`).
