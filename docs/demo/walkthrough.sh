#!/usr/bin/env bash
# A real, unstaged walkthrough of an h-mesh office, meant to be recorded with
# asciinema (see record_demo.sh). Every command printed in yellow is the command
# that runs; nothing is faked. It uses its own isolated office (pod/tenant below),
# never your default one.
#
#   docs/demo/walkthrough.sh              run it for real (needs the host prerequisites
#                                         ./setup.sh --host checks, and the vendor CLIs
#                                         logged in, or DEMO_PROVIDER pointing at a local provider)
#   docs/demo/walkthrough.sh --dry-run    print the banner, explanations and commands only
#
# Environment (all optional):
#   DEMO_POD (demo)  DEMO_TENANT (showcase)   the isolated office
#   DEMO_PAUSE (2)                            seconds to pause after each step
#   DEMO_WAIT (20)                            seconds to let headless agents answer
#   DEMO_PM_CLI (claude)                      the first agent, `pm`, runs in tmux with this CLI
#   DEMO_TMUX_CLIS ("codex grok")             one tmux colleague per CLI
#   DEMO_HEADLESS_CLIS ("claude codex grok")  one headless colleague per CLI
#   DEMO_CONTEXT (sprint-review)              the shared memory context for headless sends
#   DEMO_PROVIDER (unset)                     a local provider name; passed as --provider to hires
#   DEMO_VENV (<repo>/.venv)                  where setup.sh puts h-mesh
set -euo pipefail

DRY_RUN=0
for arg in "$@"; do
    case "$arg" in
        --dry-run) DRY_RUN=1 ;;
        -h|--help)
            sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *) echo "unknown argument: $arg (try --help)" >&2; exit 2 ;;
    esac
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
POD="${DEMO_POD:-demo}"
TENANT="${DEMO_TENANT:-showcase}"
DEMO_PAUSE="${DEMO_PAUSE:-2}"
DEMO_WAIT="${DEMO_WAIT:-20}"
DEMO_PM_CLI="${DEMO_PM_CLI:-claude}"
DEMO_TMUX_CLIS="${DEMO_TMUX_CLIS:-codex grok}"
DEMO_HEADLESS_CLIS="${DEMO_HEADLESS_CLIS:-claude codex grok}"
DEMO_CONTEXT="${DEMO_CONTEXT:-sprint-review}"
DEMO_VENV="${DEMO_VENV:-$ROOT/.venv}"
PROVIDER_ARGS=()
[ -z "${DEMO_PROVIDER:-}" ] || PROVIDER_ARGS=(--provider "$DEMO_PROVIDER")

BLUE=$'\033[1;34m'
YELLOW=$'\033[1;33m'
RESET=$'\033[0m'

# The H-MESH hero art from docs/assets/banner.svg: amber block letters, cyan caption.
AMBER=$'\033[38;2;227;179;65m'
CYAN=$'\033[38;2;86;212;221m'
banner() {
    printf '%s' "$AMBER"
    cat <<'BANNER'
  ██╗  ██╗      ███╗   ███╗███████╗███████╗██╗  ██╗
  ██║  ██║      ████╗ ████║██╔════╝██╔════╝██║  ██║
  ███████║█████╗██╔████╔██║█████╗  ███████╗███████║
  ██╔══██║╚════╝██║╚██╔╝██║██╔══╝  ╚════██║██╔══██║
  ██║  ██║      ██║ ╚═╝ ██║███████╗███████║██║  ██║
  ╚═╝  ╚═╝      ╚═╝     ╚═╝╚══════╝╚══════╝╚═╝  ╚═╝
BANNER
    printf '%s\n%s%s%s\n\n' "$RESET" "$CYAN" "  H-MESH // agentic office framework // h-network" "$RESET"
}

pause() {
    if [ "$DEMO_PAUSE" != "0" ]; then sleep "$DEMO_PAUSE"; fi
}

# say TEXT...  -- an explanation line, in blue
say() { printf '%s%s%s\n' "$BLUE" "$*" "$RESET"; }

# run CMD...   -- print the exact command in yellow, then run that command
run() {
    local shown
    shown="$(printf '%q ' "$@")"
    printf '%s$ %s%s\n' "$YELLOW" "${shown% }" "$RESET"
    if [ "$DRY_RUN" -eq 0 ]; then "$@"; fi
    pause
}

office() { run h-mesh-office "$@"; }

cd "$ROOT"
banner
say "A real h-mesh office, built live: pod '$POD', tenant '$TENANT'. Nothing here is staged."
pause

# ── 1. pm, in tmux ───────────────────────────────────────────────────────────
say "Step 1/4 -- set up h-mesh in tmux mode with one agent, pm (a $DEMO_PM_CLI session)."
run env AGENTS=pm DEFAULT_PORT=tmux "DEFAULT_CLI=$DEMO_PM_CLI" \
    ./setup.sh --host --non-interactive --pod "$POD" --tenant "$TENANT" --venv "$DEMO_VENV"
if [ "$DRY_RUN" -eq 0 ]; then
    export PATH="$DEMO_VENV/bin:$PATH"
fi
export POD TENANT AGENT_NAME=pm

# ── 2. tmux colleagues on different CLIs ─────────────────────────────────────
say "Step 2/4 -- hire tmux colleagues, each running a different CLI. They are live terminal sessions."
for cli in $DEMO_TMUX_CLIS; do
    office hire "tmux-$cli" --port tmux --cli "$cli" ${PROVIDER_ARGS[@]+"${PROVIDER_ARGS[@]}"}
done
say "Everyone sees the same roster and the same board."
office peers
office status

# ── 3. headless colleagues sharing one memory context ────────────────────────
say "Step 3/4 -- pm hires headless colleagues on different CLIs: one stateless run per message, with memory when a --context is named."
for cli in $DEMO_HEADLESS_CLIS; do
    office hire "hl-$cli" --headless --cli "$cli" ${PROVIDER_ARGS[@]+"${PROVIDER_ARGS[@]}"}
done
say "All of them get the same context, '$DEMO_CONTEXT': what one is told in it, a later message in it can recall."
for cli in $DEMO_HEADLESS_CLIS; do
    office send -a "hl-$cli" --context "$DEMO_CONTEXT" "For this sprint review the codename is Falcon. Reply with one short line."
done
say "Now ask each of them what they were told, in the same context."
for cli in $DEMO_HEADLESS_CLIS; do
    office send -a "hl-$cli" --context "$DEMO_CONTEXT" "What is the codename for this sprint review?"
done
say "Giving them $DEMO_WAIT seconds to answer."
if [ "$DRY_RUN" -eq 0 ]; then sleep "$DEMO_WAIT"; fi
office status
for cli in $DEMO_HEADLESS_CLIS; do
    office contexts -a "hl-$cli"
done

# ── 4. release everyone ──────────────────────────────────────────────────────
say "Step 4/4 -- release the hired agents cleanly; pm stays."
for cli in $DEMO_HEADLESS_CLIS; do
    office let-go "hl-$cli"
done
for cli in $DEMO_TMUX_CLIS; do
    office let-go "tmux-$cli"
done
office peers
office status
say "That was the whole office: tmux and headless agents, several CLIs, one board, one shared context."
