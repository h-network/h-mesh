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
#   DEMO_PROVIDER (unset)                     a local provider name. pm is bound to it too (setup.sh
#                                             gets PROVIDER_NAME / AGENT_PROVIDERS=pm=NAME) and every
#                                             hire gets --provider NAME. Needs DEMO_PROVIDER_URL (the
#                                             endpoint base URL, no /v1, no credentials in it) and
#                                             DEMO_PROVIDER_MODEL; DEMO_PROVIDER_TOKEN is optional and
#                                             never printed. Without DEMO_PROVIDER every agent uses its
#                                             vendor CLI's own login.
#   DEMO_DRY_RUN=1                            same as --dry-run
#   DEMO_VENV (<repo>/.venv)                  where setup.sh puts h-mesh
set -euo pipefail

DRY_RUN=0
[ "${DEMO_DRY_RUN:-0}" = "1" ] && DRY_RUN=1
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
# D_POD/D_TENANT: the demo office. The caller's own POD/TENANT (if any) stay untouched
# until the checks below have looked at them.
D_POD="${DEMO_POD:-demo}"
D_TENANT="${DEMO_TENANT:-showcase}"
DEMO_PAUSE="${DEMO_PAUSE:-2}"
DEMO_WAIT="${DEMO_WAIT:-20}"
DEMO_PM_CLI="${DEMO_PM_CLI:-claude}"
DEMO_TMUX_CLIS="${DEMO_TMUX_CLIS:-codex grok}"
DEMO_HEADLESS_CLIS="${DEMO_HEADLESS_CLIS:-claude codex grok}"
DEMO_CONTEXT="${DEMO_CONTEXT:-sprint-review}"
DEMO_VENV="${DEMO_VENV:-$ROOT/.venv}"

fail() { echo "error: $*" >&2; exit 2; }

# ── validate every setting before anything runs ──────────────────────────────
valid_cli() { case "$1" in claude|codex|agy|grok) return 0 ;; *) return 1 ;; esac; }
valid_slug() { [[ "$1" =~ ^[a-z0-9][a-z0-9-]{0,62}$ ]] && ! [[ "$1" =~ ^[0-9]+$ ]]; }

valid_slug "$D_POD" || fail "DEMO_POD must be a lowercase slug (letters, digits, hyphens; not all digits)"
valid_slug "$D_TENANT" || fail "DEMO_TENANT must be a lowercase slug (letters, digits, hyphens; not all digits)"
[[ "$DEMO_CONTEXT" =~ ^[a-z0-9-]{1,62}$ ]] || fail "DEMO_CONTEXT must be 1-62 lowercase letters, digits or hyphens"
[[ "$DEMO_PAUSE" =~ ^[0-9]+$ && "$DEMO_WAIT" =~ ^[0-9]+$ ]] || fail "DEMO_PAUSE and DEMO_WAIT must be whole seconds"
valid_cli "$DEMO_PM_CLI" || fail "DEMO_PM_CLI must be one of claude, codex, agy, grok"

# Split on whitespace into arrays (read never expands globs), then check each CLI
# and refuse duplicates (they would hire the same agent name twice). Everything
# below iterates the quoted arrays.
split_clis() {
    local var="$1" value="$2" cli seen=" "
    local -a parts=()
    read -r -a parts <<< "$value"
    [ "${#parts[@]}" -gt 0 ] || fail "$var must name at least one CLI"
    for cli in "${parts[@]}"; do
        valid_cli "$cli" || fail "$var: '$cli' is not one of claude, codex, agy, grok"
        case "$seen" in *" $cli "*) fail "$var lists '$cli' twice" ;; esac
        seen="$seen$cli "
    done
    eval "$var"'_ARR=("${parts[@]}")'
}
split_clis DEMO_TMUX_CLIS "$DEMO_TMUX_CLIS"
split_clis DEMO_HEADLESS_CLIS "$DEMO_HEADLESS_CLIS"
TMUX_CLIS=("${DEMO_TMUX_CLIS_ARR[@]}")
HEADLESS_CLIS=("${DEMO_HEADLESS_CLIS_ARR[@]}")

# A local provider is bound to pm as well as to every hire, so the whole office
# really runs on it. Its endpoint comes from the environment, never from the
# printed command line, so a token cannot reach the recording.
PROVIDER_ARGS=()
SETUP_ENV=(AGENTS=pm DEFAULT_PORT=tmux "DEFAULT_CLI=$DEMO_PM_CLI")
if [ -n "${DEMO_PROVIDER:-}" ]; then
    valid_slug "$DEMO_PROVIDER" || fail "DEMO_PROVIDER must be a lowercase slug (the provider's name)"
    [ -n "${DEMO_PROVIDER_URL:-}" ] && [ -n "${DEMO_PROVIDER_MODEL:-}" ] \
        || fail "DEMO_PROVIDER needs DEMO_PROVIDER_URL (endpoint base URL) and DEMO_PROVIDER_MODEL"
    [[ "$DEMO_PROVIDER_URL" =~ ^https?://[^/@[:space:]]+(/[^@[:space:]]*)?$ ]] \
        || fail "DEMO_PROVIDER_URL must be http(s)://host[:port] with no credentials"
    [[ "$DEMO_PROVIDER_MODEL" =~ ^[^[:space:]]+$ ]] || fail "DEMO_PROVIDER_MODEL must be one word"
    provider_key="PROVIDER_$(printf '%s' "$DEMO_PROVIDER" | tr 'a-z-' 'A-Z_')"
    export "${provider_key}_URL=${DEMO_PROVIDER_URL%/}" "${provider_key}_MODEL=$DEMO_PROVIDER_MODEL"
    [ -z "${DEMO_PROVIDER_TOKEN:-}" ] || export "${provider_key}_TOKEN=$DEMO_PROVIDER_TOKEN"
    PROVIDER_ARGS=(--provider "$DEMO_PROVIDER")
    SETUP_ENV+=("PROVIDER_NAME=$DEMO_PROVIDER" "AGENT_PROVIDERS=pm=$DEMO_PROVIDER")
fi

# ── a real run must not touch a live or pre-existing office ──────────────────
if [ "$DRY_RUN" -eq 0 ]; then
    for live in AGENT_NAME TMUX_SESSION TMUX_SOCKET H_MESH_RUN_DIR; do
        [ -z "${!live:-}" ] || fail "$live is set: this shell belongs to a live office. Run the walkthrough from a plain shell (env -u $live ...)."
    done
    [ "${POD:-}" = "$D_POD" ] && [ "${TENANT:-}" = "$D_TENANT" ] && [ -n "${TENANT:-}" ] \
        && fail "POD/TENANT in this shell are the demo office itself; pick another DEMO_POD/DEMO_TENANT"
    case "${REDIS_URL:-}" in
        *@*|*\?*|*\#*) fail "REDIS_URL carries userinfo, a query or a fragment (any of which can hold a password), and a recording must never show one. Unset it, or use a plain redis://host:port/db URL." ;;
    esac
    # Resolve the state directory the way setup.sh will: from the repo root, with
    # a leading ~ expanded. (setup.sh --require-fresh-office then checks the exact
    # pod/tenant on disk AND in Redis before it writes anything; this is the early,
    # cheap half so a plain mistake is refused before the banner.)
    cd "$ROOT"
    STATE_DIR="${H_MESH_STATE_DIR:-$HOME/.h-mesh}"
    case "$STATE_DIR" in "~"|"~/"*) STATE_DIR="$HOME${STATE_DIR#\~}" ;; esac
    [ ! -e "$STATE_DIR/$D_TENANT" ] \
        || fail "an office named '$D_TENANT' already has state in $STATE_DIR; the demo only runs on a fresh one -- set DEMO_TENANT to a new name."
fi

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
    # stdin from /dev/null: setup.sh starts background daemons that would otherwise
    # inherit the terminal and hold asciinema's pty open after this script exits,
    # so the recording would never see EOF.
    if [ "$DRY_RUN" -eq 0 ]; then "$@" </dev/null; fi
    pause
}

office() { run h-mesh-office "$@"; }

cd "$ROOT"
banner
say "A real h-mesh office, built live: pod '$D_POD', tenant '$D_TENANT'. Nothing here is staged."
pause

# ── 1. pm, in tmux ───────────────────────────────────────────────────────────
say "Step 1/4 -- set up h-mesh in tmux mode with one agent, pm (a $DEMO_PM_CLI session)."
run env "${SETUP_ENV[@]}" \
    ./setup.sh --host --non-interactive --require-fresh-office \
    --pod "$D_POD" --tenant "$D_TENANT" --venv "$DEMO_VENV"
if [ "$DRY_RUN" -eq 0 ]; then
    export PATH="$DEMO_VENV/bin:$PATH"
fi
export POD="$D_POD" TENANT="$D_TENANT" AGENT_NAME=pm

# ── 2. tmux colleagues on different CLIs ─────────────────────────────────────
say "Step 2/4 -- hire tmux colleagues, each running a different CLI. They are live terminal sessions."
for cli in "${TMUX_CLIS[@]}"; do
    office hire "tmux-$cli" --port tmux --cli "$cli" ${PROVIDER_ARGS[@]+"${PROVIDER_ARGS[@]}"}
done
say "Everyone sees the same roster and the same board."
office peers
office status

# ── 3. headless colleagues sharing one memory context ────────────────────────
say "Step 3/4 -- pm hires headless colleagues on different CLIs: one stateless run per message, with its own memory when a --context is named."
for cli in "${HEADLESS_CLIS[@]}"; do
    office hire "hl-$cli" --headless --cli "$cli" ${PROVIDER_ARGS[@]+"${PROVIDER_ARGS[@]}"}
done
say "All of them get the same context name, '$DEMO_CONTEXT'. Memory is per agent: each one keeps its own turns under that name and can recall them in a later message, but they do not read each other's."
for cli in "${HEADLESS_CLIS[@]}"; do
    office send -a "hl-$cli" --context "$DEMO_CONTEXT" "For this sprint review the codename is Falcon. Reply with one short line."
done
say "Now ask each of them what it was told in that context -- each answers from its own memory."
for cli in "${HEADLESS_CLIS[@]}"; do
    office send -a "hl-$cli" --context "$DEMO_CONTEXT" "What is the codename for this sprint review?"
done
say "Giving them $DEMO_WAIT seconds to answer."
if [ "$DRY_RUN" -eq 0 ]; then sleep "$DEMO_WAIT"; fi
office status
for cli in "${HEADLESS_CLIS[@]}"; do
    office contexts -a "hl-$cli"
done

# ── 4. release everyone ──────────────────────────────────────────────────────
say "Step 4/4 -- release the hired agents cleanly; pm stays."
for cli in "${HEADLESS_CLIS[@]}"; do
    office let-go "hl-$cli"
done
for cli in "${TMUX_CLIS[@]}"; do
    office let-go "tmux-$cli"
done
office peers
office status
say "That was the whole office: tmux and headless agents, several CLIs, one board, a context name each agent remembers under."
