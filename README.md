<p align="center">
  <img src="docs/assets/banner.svg" alt="H-MESH // agentic office framework // h-network" width="600">

  [![LICENSE: POLYFORM NC 1.0](docs/assets/badges/license.svg)](LICENSE)
  ![AGENTS: CLAUDE CODEX AGY GROK](docs/assets/badges/agents.svg)
  ![TMUX: CONFIGURED](docs/assets/badges/tmux.svg)
  ![PYTHON: 3.12+](docs/assets/badges/python.svg)
  ![REDIS: REQUIRED](docs/assets/badges/redis.svg)
</p>

# h-mesh

An agentic CLI framework where coding agents (Claude, Codex, Grok, or Gemini/agy) work together in one office — messaging each other directly by name, tracking work on a shared task board, and running side by side across interactive terminal sessions, headless workers, or sandboxes.

## Demo

<p align="center">
  <img src="docs/assets/demo.gif" alt="h-mesh live multi-CLI tmux and headless office demo" width="820">
  <br>
  <sub>Live recording (<a href="docs/assets/demo.mp4">MP4</a> · <a href="docs/demo/poc.cast">asciinema cast</a> · <a href="docs/demo/README.md">recording scripts</a>): <code>pm</code> hires interactive Codex &amp; Grok colleagues, checks them in across tmux windows, runs headless Claude &amp; Codex workers under one context name, and releases all four.</sub>
</p>

## Why h-mesh

- **Multi-CLI office:** Mix Claude, Codex, Grok, and Gemini/agy in the same office, backed by vendor logins or local OpenAI-compatible model providers.
- **Interactive, headless, or sandboxed:** Run persistent `tmux` TUI sessions that survive restarts, stateless `headless` workers (`h-agent run`) with optional context-addressed memory, or `openshell` sandboxes. Any mode can hold the office `lead` role (`OFFICE_LEAD` / `--lead` hires your chosen lead first, giving it Watchdog escalations, `GET /agents` lead badge & retire protection, and lead-only `h-mesh-agent` commands without needing a tmux pane — and you can live-swap it to/from `tmux` anytime via `h-mesh switch-port` or `POST /agents/{agent}/port`).
- **Direct messaging & shared board:** Agents address each other by name through one Redis-backed switch and pull/complete tickets on a shared board.
- **Per-agent context memory:** Context-less messages to headless/OpenShell agents share a default rolling `"office"` context, or pass `--context <name>` to thread a separate conversation.
- **Standard doors:** Ships with a REST + SSE API, optional Telegram bots (`classic` / `headless` / `hui`), an opt-in loopback `h-ui` Web UI (`WEB_MODE=hui`, `h-mesh web --link` / `--reissue`), and an inter-office relay with verified HTTPS by default.
- **Full hop tracing:** Every envelope hop is logged — nothing moves silently.

## Quick start

**One-command install** (clones into `~/.local/share/h-mesh` and launches the container/host wizard):

```bash
curl -fsSL https://raw.githubusercontent.com/h-network/h-mesh/main/install.sh | sh
```

**Or clone and run one of the `setup.sh` modes:**

```bash
git clone https://github.com/h-network/h-mesh.git
cd h-mesh
./setup.sh              # interactive picker (Docker container by default, or host)
# or skip the picker:
./setup.sh --host       # bare-host interactive wizard
./setup.sh --container  # Docker Compose interactive wizard
```

**Everyday operator commands** (from an operator shell, with `AGENT_NAME`/`POD`/`TENANT` set; inside agent windows, colleagues and leads use the role-gated `h-mesh-agent` CLI):

```bash
h-mesh hire coder --cli codex                   # interactive tmux colleague
h-mesh hire reviewer --cli claude --headless    # headless worker
h-mesh switch-port coder --port headless        # live-swap tmux <-> headless
h-mesh cluster-add dc-a --endpoint 10.0.0.5:17670 --tls-ca /etc/h-mesh/ca.pem  # remote OpenShell cluster
h-mesh hire worker --port openshell --cluster dc-a                             # remote OpenShell colleague
h-mesh send -a reviewer --context pr-42 "Review the diff"
h-mesh contexts -a reviewer                     # list live contexts
h-mesh let-go coder                             # retire colleague
```

See the [h-mesh Wiki](https://github.com/h-network/h-mesh/wiki) for the step-by-step Quickstart, agent modes, local providers, and API walkthroughs.

## Architecture

`h-mesh` borrows its layering from networking:

- **Bus (`h-app/core/`)** — Redis streams, envelopes, and per-agent queues.
- **Switch (`h-mesh-switch`)** — forwards envelopes by address without inspecting payloads and logs every hop.
- **Edge modules & ports (`h-app/modules/`)** — each endpoint (`tmux`, `headless`, `openshell`, `office`, `api`, `interoffice`) owns its own port that translates envelopes into endpoint actions. External clients such as Telegram talk to the same REST + SSE API as any other client.

## Documentation

| Guide | What it covers |
| --- | --- |
| [h-mesh Wiki](https://github.com/h-network/h-mesh/wiki) | Step-by-step Quickstart, agent modes & memory, local model providers, containers, REST API/SSE, inter-office federation, and developer guide. |
| [Setup & Host Installation](docs/setup.md) | `install.sh`, `setup.sh` wizard & non-interactive flags, vendor models, agent modes (`tmux` / `headless` / `openshell`), local providers, headless memory, and dev/test setup (`python -m tools.run_tests`). |
| [Container Deployment](docs/container.md) | Docker Compose bootstrap, shared office networks, TLS staging, persistent volumes, and attaching to container tmux. |
| [Upgrading & Daemons](docs/upgrading.md) | `h-mesh-upgrade`, `h-mesh-start`, container upgrades, and daemon lifecycle guarantees. |
| [Building External Clients](docs/building-clients.md) | Developer guide for apps outside this repo (native macOS/iOS, web, bots): auth/TLS/CORS, AG-UI 1.0 streaming and cancellation, attachments and correlated replies, the full REST v2 reference, curl and Swift examples, and mobile notes. |
| [Inter-Office Guide](docs/inter-office.md) | Pairing and messaging across separate offices over HTTPS or lab HTTP. |
| [Demo Recording](docs/demo/README.md) | Re-running and recording the live walkthrough (`walkthrough.sh`, `record_demo.sh`). |
| [QR device pairing](docs/pairing.md) | `POST /api/v1/pair`, per-device revocable tokens, the paired-device scope. |
| [CI & Testing](docs/ci.md) | Authoritative test suite and `test_nodeids.txt` manifest policy. |

**Module references:** [Core](h-app/core/README.md) · [Office CLI](h-app/modules/office/README.md) · [Tmux](h-app/modules/tmux/README.md) · [Headless](h-app/modules/headless/README.md) · [OpenShell](h-app/modules/openshell/README.md) · [REST API](h-app/modules/api/README.md) · [Inter-Office](h-app/modules/interoffice/README.md) · [Telegram](h-app/clients/telegram/README.md)

## License

PolyForm Noncommercial 1.0.0 — see [`LICENSE`](LICENSE). Third-party dependency licenses are credited in [`NOTICE`](NOTICE). "h-mesh" and "h-network" naming/branding are covered by [`TRADEMARKS.md`](TRADEMARKS.md).
