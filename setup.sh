#!/usr/bin/env bash
# setup.sh — Host bootstrap script for h-mesh.
# Verifies/installs system dependencies, installs h-mesh in an isolated venv,
# persists venv PATH and a default tmux.conf, walks an interactive wizard
# (agent roster, CLI/account choices, local model provider) when run at a
# terminal, seeds the fixed lifecycle participants (host->office, api->api)
# in the Redis registry, starts the required daemons (h-mesh-switch,
# h-mesh-tmux-reconciler, h-mesh-watchdog, the idle inter-office reply relay,
# h-mesh-api with a generated/persisted API_TOKEN, and the
# Telegram bot and h-mesh-session only when Telegram is configured), and
# hires any agent from the wizard's roster that isn't already running.
#
# At a terminal, before anything else, this asks container or host (default:
# container). Without a terminal or with --non-interactive, host stays the default.
# --container (or H_MESH_INSTALL_MODE=container for a scripted caller) skips
# the prompt and hands off entirely to container/bootstrap.sh, a separate,
# much smaller wizard for that path (see README.md's "Container" section, or
# --container --help). Everything below this point is the host path; --host explicitly
# selects it and skips the prompt the same way.
#
# Without a terminal (or with --non-interactive), every wizard setting is
# instead read from a live env var of the same name if set (AGENTS,
# OFFICE_LEAD, DEFAULT_CLI, DEFAULT_MODEL, DEFAULT_PORT, DEFAULT_EFFORT,
# ACCOUNTS,
# AGENT_CLIS/AGENT_MODELS/AGENT_PORTS/AGENT_EFFORTS/AGENT_PROFILES/AGENT_PROVIDERS,
# OPENSHELL_GATEWAY_ENDPOINT, OPENSHELL_SANDBOX_IMAGE,
# CLAUDE_OAUTH_TOKEN_<PROFILE>, PROVIDER_LOCAL_*, TELEGRAM_*, API_TOKEN),
# falling back to whatever's already persisted -- then persisted right back,
# same as an interactive answer would be. See ENV_TENANT_GET below.
#
# AGENT_CLIS/AGENT_MODELS/AGENT_PORTS/AGENT_EFFORTS/AGENT_PROFILES/AGENT_PROVIDERS are comma-separated lists
# of agent=value pairs, e.g. AGENT_CLIS=worker1=codex,worker2=agy -- ONE '='
# per pair, agent name on the left. A malformed entry (wrong separator, a
# missing value) is refused with a hard error rather than silently treated
# as absent -- see validate_pair_map below. This matters most for
# AGENT_PROVIDERS: an agent with no provider override runs against the real
# vendor API, so a typo'd separator there means real spend, not just a
# wrong setting.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# ── Host-vs-container picker ───────────────────────────────────────────────
# Decided before anything else below reads a single flag or env var, so this
# script's own flag surface (host installs: --skip-deps, --venv, etc.) never
# has to understand container-mode concerns, and container/bootstrap.sh's own
# flag surface never has to understand host ones. --container/--host on the
# command line win; H_MESH_INSTALL_MODE covers a scripted/non-interactive
# caller that can't pass a flag; blank at a terminal prompts once, defaulting
# to container. Non-interactive/no-tty callers still default to host so a
# container's entrypoint does not hand off to container/bootstrap.sh again.
INSTALL_MODE="${H_MESH_INSTALL_MODE:-}"
_help_requested=0
for _arg in "$@"; do
    case "$_arg" in
        --container) INSTALL_MODE="container" ;;
        --host) INSTALL_MODE="host" ;;
        -h|--help) _help_requested=1 ;;
    esac
done
if [ "$_help_requested" -eq 1 ] && [ -z "$INSTALL_MODE" ]; then
    # -h/--help with no explicit mode: show the host path's own usage()
    # rather than prompting first -- `./setup.sh --help` must not block on
    # a question nobody asked. `--container --help` still reaches
    # bootstrap.sh's own help, since INSTALL_MODE is already set by then.
    INSTALL_MODE="host"
fi
if [ -z "$INSTALL_MODE" ]; then
    _noninteractive=0
    for _arg in "$@"; do
        [ "$_arg" = "--non-interactive" ] && _noninteractive=1
    done
    if [ "$_noninteractive" -eq 0 ] && [ -t 0 ]; then
        while [ -z "$INSTALL_MODE" ]; do
            if ! read -rp "Run in a Docker container, or install on this host? (container/host) [container]: " _mode_answer; then
                exit 1
            fi
            case "${_mode_answer,,}" in
                ""|c|container) INSTALL_MODE="container" ;;
                h|host) INSTALL_MODE="host" ;;
                *) echo "error: expected 'container' or 'host' (got: '$_mode_answer')" >&2 ;;
            esac
        done
    else
        INSTALL_MODE="host"
    fi
fi
# Stripped from "$@" either way -- neither this script's own option loop
# below (host path) nor bootstrap.sh's (container path) needs to recognize
# --container/--host, only this block does.
_passthrough=()
for _arg in "$@"; do
    case "$_arg" in
        --container|--host) ;;
        *) _passthrough+=("$_arg") ;;
    esac
done
set -- "${_passthrough[@]}"
unset _arg _passthrough _help_requested _noninteractive _mode_answer

if [ "$INSTALL_MODE" = "container" ]; then
    exec "$SCRIPT_DIR/container/bootstrap.sh" "$@"
fi

POD="${POD:-default}"
TENANT="${TENANT:-default}"
REDIS_URL="${REDIS_URL:-redis://127.0.0.1:6379/0}"
# A URL printed to the terminal (or into an asciinema recording) must not carry
# its credentials: mask the userinfo ("redis://user:pw@host" -> "redis://***@host").
# Query and fragment are dropped too: a Redis URL can carry its password there
# (redis://host/0?password=..., unix:///sock?password=...).
redact_url() { printf '%s' "$1" | sed -E 's#^([A-Za-z][A-Za-z0-9+.-]*://)[^/]*@#\1***@#; s#[?\#].*$##'; }
TMUX_SESSION="${TMUX_SESSION:-}"
TMUX_TMPDIR="${TMUX_TMPDIR:-$HOME/.h-mesh/tmux}"
TMUX_SOCKET="${TMUX_SOCKET:-}"
VENV_PATH="${VENV_PATH:-}"
USE_VENV=1
SKIP_INSTALL=0
SKIP_DEPS=0
NO_DAEMONS=0
NON_INTERACTIVE=0
REQUIRE_FRESH_OFFICE=0
CLI_OFFICE_LEAD=""
CLI_OFFICE_LEAD_SET=0
AMBIENT_OFFICE_LEAD="${OFFICE_LEAD:-}"

usage() {
    cat <<EOF
Usage: ./setup.sh [options]

Options:
  --pod <name>            Pod name (default: \$POD or "default")
  --tenant <name>         Tenant name (default: \$TENANT or "default")
  --lead <name>           Office lead agent name (default: \$OFFICE_LEAD, persisted value, or first agent in AGENTS)
  --redis-url <url>       Redis connection URL (default: \$REDIS_URL or "redis://127.0.0.1:6379/0")
  --session <name>        tmux session name (default: \$TMUX_SESSION or tenant name)
  --tmux-tmpdir <path>    tmux temporary/socket directory (default: \$TMUX_TMPDIR or ~/.h-mesh/tmux)
  --tmux-socket <path>    Explicit tmux socket path (default: \$TMUX_SOCKET or unset)
  --venv <path>           Virtual environment directory (default: \$VIRTUAL_ENV or .venv)
  --no-venv               Do not create/use a virtual environment; use ambient python3
  --skip-install          Skip pip install step
  --skip-deps             Skip system dependency checks/auto-install (redis-server, python3-venv, h-agent)
  --no-daemons            Seed registry only, do not start background daemons
  --non-interactive       Never prompt, even at a terminal; use flags/env/persisted config only
  --require-fresh-office  Refuse to run if this pod/tenant already has state (tenant config on disk or
                          anything in Redis); checked before anything is written. For throwaway demo offices
  --host                  Install on this host (skips the host-vs-container prompt)
  --container             Run in a Docker container (interactive default) -- hands off entirely to
                          container/bootstrap.sh, which has its own flag surface (--help there
                          for its options); every option above is host-only and does not apply
  -h, --help              Show this help message

With no flags, at a terminal, this runs an interactive wizard (agent
roster, CLI/account choices, local model provider) the same way the
reference project's setup.sh does. Piped or scripted (not a terminal), or
with --non-interactive, it never prompts -- flags, environment, and any
already-persisted tenant config are all it uses.

DEFAULT_CLI is claude, codex, agy or grok (office hire validates it).
DEFAULT_MODEL selects an optional vendor model; AGENT_MODELS overrides it
per agent. Unconfigured means the CLI's own default. Local provider models
take precedence. Vendor IDs are free text, not probed or chosen from an enum.

DEFAULT_PORT (tmux, headless or openshell; default tmux) is how agents are
hired; AGENT_PORTS overrides it per agent. OFFICE_LEAD (or --lead) selects
which agent in AGENTS is hired first so it becomes the office lead across
any mode (tmux, headless, or openshell); default is the first agent in
AGENTS. DEFAULT_EFFORT / AGENT_EFFORTS
set an optional reasoning effort the same way. Model and effort apply only
to headless and openshell agents (a model is not passed for an agent on a
local provider); tmux hires never get them. OPENSHELL_GATEWAY_ENDPOINT and
OPENSHELL_SANDBOX_IMAGE are saved when set (and prompted for only when some
agent uses openshell); OPENSHELL_GATEWAY_BEARER_TOKEN is kept, never shown.

Non-interactive env vars for per-agent exceptions (AGENT_CLIS, AGENT_MODELS,
AGENT_PORTS, AGENT_EFFORTS, AGENT_PROFILES, AGENT_PROVIDERS) are each a comma-separated list of
agent=value pairs -- e.g. AGENT_CLIS=worker1=codex,worker2=agy. A
malformed entry (wrong separator, missing value) is refused with an
error, not silently ignored -- this matters most for AGENT_PROVIDERS,
where an agent with no recognized override runs against the real vendor
API instead of the local provider you configured.
EOF
    exit 0
}

while [ $# -gt 0 ]; do
    case "$1" in
        --pod)
            POD="$2"; shift 2 ;;
        --tenant)
            TENANT="$2"; shift 2 ;;
        --lead)
            [ $# -ge 2 ] || { echo "error: --lead requires a value" >&2; exit 2; }
            CLI_OFFICE_LEAD="$2"; CLI_OFFICE_LEAD_SET=1; shift 2 ;;
        --redis-url)
            REDIS_URL="$2"; shift 2 ;;
        --session)
            TMUX_SESSION="$2"; shift 2 ;;
        --tmux-tmpdir)
            TMUX_TMPDIR="$2"; shift 2 ;;
        --tmux-socket)
            TMUX_SOCKET="$2"; shift 2 ;;
        --venv)
            VENV_PATH="$2"; USE_VENV=1; shift 2 ;;
        --no-venv)
            USE_VENV=0; shift ;;
        --skip-install)
            SKIP_INSTALL=1; shift ;;
        --skip-deps)
            SKIP_DEPS=1; shift ;;
        --no-daemons)
            NO_DAEMONS=1; shift ;;
        --non-interactive)
            NON_INTERACTIVE=1; shift ;;
        --require-fresh-office)
            REQUIRE_FRESH_OFFICE=1; shift ;;
        -h|--help)
            usage ;;
        *)
            echo "Unknown option: $1" >&2
            usage ;;
    esac
done

# ⚠ Auto-detected, not just a flag: a script piped input or run from cron has
# no terminal to read from, and a `read` there either gets EOF instantly (an
# empty answer to every question) or -- worse -- blocks forever on stdin that
# will never receive a keystroke. --non-interactive is there for a human at a
# real terminal who still wants flags-only behavior.
INTERACTIVE=1
[ "$NON_INTERACTIVE" -eq 1 ] && INTERACTIVE=0
[ -t 0 ] || INTERACTIVE=0

echo "=== h-mesh :: bootstrap ==="

# ── 0. System dependencies (redis-server, python3-venv, h-agent) ──────────────
if [ "$SKIP_DEPS" -eq 0 ]; then
    echo "Checking system dependencies..."

    install_apt_package() {
        local pkg="$1"
        if [ "$(id -u)" -eq 0 ]; then
            apt-get update -qq && apt-get install -y "$pkg"
        elif command -v sudo >/dev/null 2>&1; then
            sudo apt-get update -qq && sudo apt-get install -y "$pkg"
        else
            echo "error: '$pkg' is missing, and this script has neither root nor sudo to install it" >&2
            echo "  install it manually, e.g.: apt-get install -y $pkg" >&2
            exit 1
        fi
    }

    if command -v redis-server >/dev/null 2>&1; then
        echo "  ✓ redis-server present"
    else
        echo "  redis-server not found -- installing..."
        install_apt_package redis-server
    fi
    # Installed is not the same as running -- an apt install doesn't start
    # the service, and a bare host with no systemd needs it started directly.
    if ! redis-cli ping >/dev/null 2>&1; then
        if command -v systemctl >/dev/null 2>&1 && systemctl list-unit-files redis-server.service >/dev/null 2>&1; then
            echo "  starting redis-server via systemctl..."
            systemctl start redis-server 2>/dev/null || true
        fi
        if ! redis-cli ping >/dev/null 2>&1 && command -v redis-server >/dev/null 2>&1; then
            echo "  starting redis-server directly..."
            redis-server --daemonize yes >/dev/null 2>&1 || true
        fi
    fi

    # ⚠ `python3 -m venv --help` succeeds even when venv creation itself
    # would fail -- Debian/Ubuntu ship the module but not ensurepip's
    # dependencies until python3-venv is installed, and that only shows up
    # when actually creating one. Probe for real, cheaply (--without-pip
    # skips ensurepip's own network fetch).
    VENV_PROBE_DIR="$(mktemp -d)"
    if python3 -m venv "$VENV_PROBE_DIR/probe" --without-pip >/dev/null 2>&1; then
        echo "  ✓ python3-venv usable"
    else
        echo "  python3-venv not usable -- installing..."
        install_apt_package python3-venv
    fi
    rm -rf "$VENV_PROBE_DIR"

    # An h-agent on PATH is not enough: an older pre-baked one lacks `run`
    # (the headless/openshell ports) or `grok`. Probe its own --help, with no
    # tty and no external tools (the check must work on a minimal PATH).
    h_agent_missing_capabilities() {
        local help rc missing=""
        help="$(h-agent --help </dev/null 2>&1)"; rc=$?
        if [ "$rc" -ne 0 ]; then
            # Usage text from a failing --help proves nothing about the binary.
            printf 'run, grok (h-agent --help exited %s)' "$rc"
            return 0
        fi
        # `run` is a subcommand: match its usage ("h-agent run ..." or "h-agent
        # [... run ...]"), not the word anywhere (an option's prose may say "run").
        [[ "$help" =~ (^|[[:space:]])h-agent[[:space:]]+run([^[:alnum:]_-]|$) \
            || "$help" =~ h-agent[[:space:]]+\[[^]]*[[\|]run[]\|] ]] || missing="run"
        [[ "$help" =~ (^|[^[:alnum:]_-])grok([^[:alnum:]_-]|$) ]] || missing="${missing:+$missing, }grok"
        printf '%s' "$missing"
    }
    h_agent_was_present=0
    h_agent_needs_install=1
    if command -v h-agent >/dev/null 2>&1; then
        h_agent_was_present=1
        h_agent_missing="$(h_agent_missing_capabilities)"
        if [ -z "$h_agent_missing" ]; then
            h_agent_needs_install=0
            echo "  ✓ h-agent present"
        else
            echo "  h-agent present but lacks: $h_agent_missing -- trying its installer to upgrade it..."
        fi
    fi
    if [ "$h_agent_needs_install" -eq 0 ]; then
        :
    else
        H_AGENT_URL="${H_AGENT_INSTALL_URL:-https://raw.githubusercontent.com/h-network/h-agent/main/install.sh}"
        if ! command -v curl >/dev/null 2>&1 && ! command -v wget >/dev/null 2>&1; then
            echo "error: h-agent is missing, and installing it needs curl or wget" >&2
            exit 1
        fi
        # ⚠ Retried once: confirmed live that h-agent's own installer (which
        # runs under set -euo pipefail) can abort after its CLI-install step
        # and before placing h-agent itself, on a transient failure --
        # re-running the identical installer by hand right after succeeded
        # with no other change. One retry covers that cheaply; a second
        # failure is treated as real.
        h_agent_installed=0
        h_agent_install_statuses=()
        for attempt in 1 2; do
            if [ "$h_agent_was_present" -eq 1 ]; then
                echo "  upgrading h-agent via its own installer (attempt $attempt/2)..."
            else
                echo "  h-agent not found -- installing via its own installer (attempt $attempt/2)..."
            fi
            if command -v curl >/dev/null 2>&1; then
                curl -fsSL "$H_AGENT_URL" | bash
            else
                wget -qO- "$H_AGENT_URL" | bash
            fi
            h_agent_install_status=$?
            h_agent_install_statuses+=("$h_agent_install_status")
            # ⚠ h-agent's installer only updates ~/.bashrc/~/.profile, for
            # FUTURE shells -- it never touches this process's own PATH. Left
            # alone, the daemons this same run starts later (which is what
            # actually execs tmux window commands) would inherit the
            # pre-install PATH and fail to find h-agent with "command not
            # found" (tmux reports that as the pane exiting status 127) --
            # measured live, on a host where h-agent had never been installed
            # before. ${PREFIX:-$HOME/.local}/bin matches the installer's own
            # default (see H_AGENT_URL's install.sh), and its override.
            export PATH="${PREFIX:-$HOME/.local}/bin:$PATH"
            if command -v h-agent >/dev/null 2>&1; then
                h_agent_installed=1
                break
            fi
            echo "  h-agent installer exited $h_agent_install_status and h-agent is still not on PATH." >&2
        done
        # ⚠ The bug this replaced: curl|bash's exit status was never
        # checked at all, and this script runs under pipefail but no -e --
        # so even a checked nonzero status wouldn't have stopped it on its
        # own. When h-agent's installer failed partway, setup.sh printed
        # "successfully" and moved on with h-agent nowhere on the host;
        # every window the reconciler later created died instantly with
        # "command not found", and nothing here ever said why. Verify the
        # actual binary, not just the installer's exit code -- an installer
        # can exit 0 and still not place the binary where this expects it.
        if [ "$h_agent_installed" -ne 1 ]; then
            echo "error: h-agent installer failed twice (last exit $h_agent_install_status) -- h-agent is still not on PATH or at ${PREFIX:-$HOME/.local}/bin/h-agent." >&2
            # ⚠ Report the exit-status OBSERVATION only, never a conclusion
            # drawn from it, and never upstream's message text (matching a
            # phrase from an installer we don't own is a dependency on a
            # string nobody promised us -- the same "trust a moving external
            # thing exactly" shape as the agy version pin that produced this
            # exact incident). Reviewer FAILED an earlier version of this
            # exact line for calling two equal exit codes "identical" and
            # "non-transient": h-agent's own installer already exits 1 for
            # MULTIPLE distinct causes (claude/codex/agy each have their own
            # exit-1 verification-failed path), so two attempts returning
            # the same number proves only that -- not that the underlying
            # cause was the same, not that it's deterministic, and not that
            # a third attempt or an upstream/host fix is what's needed. The
            # honest, useful thing to tell the operator is what we DON'T
            # know and what to do about it: look at the actual output above.
            if [ "${#h_agent_install_statuses[@]}" -eq 2 ] \
                && [ "${h_agent_install_statuses[0]}" = "${h_agent_install_statuses[1]}" ]; then
                echo "  Both attempts exited with status ${h_agent_install_statuses[0]}. setup.sh cannot tell from the exit status alone whether both attempts failed for the same reason -- check the installer output above before deciding whether to retry or to change something on this host or upstream." >&2
            fi
            echo "  Install it manually (see $H_AGENT_URL) and re-run setup.sh." >&2
            exit 1
        fi
        if [ "$h_agent_install_status" -ne 0 ]; then
            # h-agent is on PATH, so this is not the hard failure above, but the
            # installer also installs the vendor CLIs and it did not finish.
            echo "warning: h-agent installer exited $h_agent_install_status after placing h-agent -- one or more vendor CLIs may have failed to install" >&2
        elif [ "$h_agent_was_present" -eq 1 ]; then
            echo "  ✓ h-agent upgraded"
        else
            echo "  ✓ h-agent installed"
        fi
        h_agent_missing="$(h_agent_missing_capabilities)"
        if [ -n "$h_agent_missing" ]; then
            # Not fatal: an upstream release may predate these, and a tmux-only
            # office does not need them. Say so rather than pretend it is current.
            echo "warning: h-agent is on PATH but still lacks: $h_agent_missing -- headless/openshell agents (run) and grok need a newer h-agent; update it once upstream promotes a release that has them." >&2
        fi
    fi
    echo
fi

slug() { echo "$1" | tr '[:upper:]' '[:lower:]' | tr ' ' '-'; }
check_bool() {
    local val="$1" def="$2"
    val="${val:-$def}"
    case "$val" in
        [Yy]|[Yy][Ee][Ss]) return 0 ;;
        [Nn]|[Nn][Oo])    return 1 ;;
        *) echo "error: expected yes or no, got '$val'" >&2; exit 2 ;;
    esac
}

# ── 1. Interactive wizard (pod/tenant, roster, CLI/accounts, provider) ────────
# Skipped entirely outside a real terminal (or with --non-interactive):
# flags/env and whatever's already persisted are all that mode uses.
if [ "$INTERACTIVE" -eq 1 ]; then
    # Literal ASCII art (figlet -f ansishadow.flf "H-MESH"), not generated
    # at runtime -- a fresh host has neither figlet nor that font
    # installed, and this is decoration for a human at a terminal, not
    # worth adding a dependency for.
    YELLOW="\033[0;33m"
    CYAN="\033[0;36m"
    GREY="\033[0;37m"
    NC="\033[0m"
    echo -e "${YELLOW}"
    cat <<'BANNER'
██╗  ██╗      ███╗   ███╗███████╗███████╗██╗  ██╗
██║  ██║      ████╗ ████║██╔════╝██╔════╝██║  ██║
███████║█████╗██╔████╔██║█████╗  ███████╗███████║
██╔══██║╚════╝██║╚██╔╝██║██╔══╝  ╚════██║██╔══██║
██║  ██║      ██║ ╚═╝ ██║███████╗███████║██║  ██║
╚═╝  ╚═╝      ╚═╝     ╚═╝╚══════╝╚══════╝╚═╝  ╚═╝
BANNER
    echo -e "${NC}"
    echo -e "  ${CYAN}H-MESH${NC} ${GREY}//${NC} ${CYAN}agentic office framework${NC} ${GREY}//${NC} ${CYAN}h-network${NC}"
    echo ""

    read -rp "Pod name [$POD]: " IN_POD; POD="$(slug "${IN_POD:-$POD}")"
    read -rp "Tenant name [$TENANT]: " IN_TENANT; TENANT="$(slug "${IN_TENANT:-$TENANT}")"
fi

if [ "$USE_VENV" -eq 1 ]; then
    if [ -n "$VENV_PATH" ]; then
        TARGET_VENV="$VENV_PATH"
    elif [ -n "${VIRTUAL_ENV:-}" ]; then
        TARGET_VENV="$VIRTUAL_ENV"
    else
        TARGET_VENV="$SCRIPT_DIR/.venv"
    fi
    if [ ! -d "$TARGET_VENV" ]; then
        echo "Creating virtual environment at $TARGET_VENV..."
        python3 -m venv "$TARGET_VENV"
    fi
    PYTHON="$TARGET_VENV/bin/python"
    echo "Virtualenv:   $TARGET_VENV"
else
    PYTHON="${PYTHON:-python3}"
    echo "Python:       $PYTHON (ambient)"
fi
export PYTHONPATH="${PYTHONPATH:+$PYTHONPATH:}$SCRIPT_DIR/h-app"

TENANT_ENV_GET() { "$PYTHON" -m services.tenant_config get "$TENANT" "$1" "${2:-}"; }

# ⚠ Same precedence as services.daemons.merged_daemon_env()/resolve_config()
# elsewhere in this project: an explicit, non-empty live env var always wins
# over whatever is already persisted; a blank/unset one keeps the persisted
# value (or the hardcoded default) rather than clearing it. Used below for
# every wizard setting's *initial* value -- interactive mode still lets a
# human override it at the prompt; non-interactive mode has no prompt, so
# this env-or-persisted value is the final one.
ENV_TENANT_GET() {
    local key="$1" def="${2:-}" val
    val="${!key:-}"
    if [ -n "$val" ]; then printf '%s' "$val"; else TENANT_ENV_GET "$key" "$def"; fi
}

# Settings the wizard explicitly cleared: unset here (so this run's daemons do not
# inherit them) and withheld from the whole-config rewrite below, which would
# otherwise fall back to the persisted value through ENV_TENANT_GET.
API_CLEARED=" "
clear_transport_setting() { API_CLEARED="$API_CLEARED$1 "; unset "$1"; }

# --require-fresh-office: before anything below writes tenant config or touches the
# registry, prove this exact pod/tenant has no state -- on disk (resolved exactly as
# core.config.state_dir() does, from this working directory) and in Redis (any key of
# the pod/tenant, the registry above all). Failing to find out is a refusal too.
if [ "$REQUIRE_FRESH_OFFICE" -eq 1 ]; then
    # The check imports redis, which a brand-new venv does not have until h-mesh is
    # installed -- so install first (once; step 2 below then skips it). Installing
    # touches the venv only: no tenant config, registry or daemon yet.
    if [ "$SKIP_INSTALL" -eq 0 ]; then
        echo "Installing h-mesh in editable mode (needed to check the office is fresh)..."
        "$PYTHON" -m pip install -e . || exit 1
        H_MESH_INSTALLED=1
        echo
    fi
    POD="$POD" TENANT="$TENANT" REDIS_URL="$REDIS_URL" "$PYTHON" -c '
import os, re, sys
sys.path.insert(0, "h-app")
from core.config import state_dir
from core.keys import prefix
pod, tenant = os.environ["POD"], os.environ["TENANT"]
def fail(message):
    print(f"error: {message}", file=sys.stderr)
    sys.exit(1)
tenant_dir = state_dir() / tenant
if tenant_dir.exists():
    fail(f"the office {pod}/{tenant} already has state on disk ({tenant_dir}); --require-fresh-office refuses to reuse it")
try:
    import redis
    r = redis.Redis.from_url(os.environ["REDIS_URL"])
    r.ping()
    registry = prefix(pod, tenant, resource="registry")
    if r.exists(registry) or next(iter(r.scan_iter(match=prefix(pod, tenant) + ":*", count=200)), None) is not None:
        fail(f"the office {pod}/{tenant} already has state in Redis; --require-fresh-office refuses to reuse or retire its agents")
except SystemExit:
    raise
except Exception as exc:
    fail(f"cannot establish that {pod}/{tenant} is a fresh office ({type(exc).__name__} talking to Redis); refusing, since nothing was checked")
' || exit 1
fi

echo "Pod:          $POD"
echo "Tenant:       $TENANT"
echo "Redis URL:    $(redact_url "$REDIS_URL")"
echo

# Everything below the pod/tenant prompt reads existing tenant config (or a
# live env var of the same name, which wins -- see ENV_TENANT_GET) as its
# defaults -- re-running never silently wipes a prior answer. Blank keeps it.
AGENTS_CSV_EXISTING="$(ENV_TENANT_GET AGENTS "")"
IFS=',' read -r -a AGENTS <<< "$AGENTS_CSV_EXISTING"
[ "${#AGENTS[@]}" -eq 1 ] && [ -z "${AGENTS[0]}" ] && AGENTS=()

validate_lead_name() {
    local val="$1"
    if [[ "$val" == *$'\n'* || "$val" == *$'\r'* || "$val" == *[[:cntrl:]]* ]]; then
        echo "error: OFFICE_LEAD must be a single-line agent name without control characters" >&2
        return 1
    fi
    if [[ ! "$val" =~ ^[a-z0-9][a-z0-9-]{0,62}$ ]]; then
        echo "error: OFFICE_LEAD '$val' must be lowercase alphanumeric/hyphens, 1-63 chars, starting with a letter or digit" >&2
        return 1
    fi
    if [[ "$val" =~ ^[0-9]+$ ]]; then
        echo "error: OFFICE_LEAD '$val' cannot be all digits" >&2
        return 1
    fi
    case "$val" in
        pod|tenant|agent|all|host|api|relay|telegram|watchdog|audit|docs)
            echo "error: OFFICE_LEAD cannot be the reserved name '$val'" >&2
            return 1 ;;
    esac
    return 0
}

lead_in_agents() {
    local target="$1" a
    shift
    for a in "$@"; do
        [ "$a" = "$target" ] && return 0
    done
    return 1
}

if [ "$CLI_OFFICE_LEAD_SET" -eq 1 ] && [ -z "$CLI_OFFICE_LEAD" ]; then
    echo "error: --lead requires a non-empty agent name" >&2
    exit 1
fi
PERSISTED_OFFICE_LEAD="$(TENANT_ENV_GET OFFICE_LEAD "")"
EXPLICIT_OFFICE_LEAD=0
RESOLVED_OFFICE_LEAD=""
if [ "$CLI_OFFICE_LEAD_SET" -eq 1 ]; then
    RESOLVED_OFFICE_LEAD="$CLI_OFFICE_LEAD"
    EXPLICIT_OFFICE_LEAD=1
elif [ -n "$AMBIENT_OFFICE_LEAD" ]; then
    RESOLVED_OFFICE_LEAD="$AMBIENT_OFFICE_LEAD"
    EXPLICIT_OFFICE_LEAD=1
else
    RESOLVED_OFFICE_LEAD="$PERSISTED_OFFICE_LEAD"
fi

DEF_CLI="$(ENV_TENANT_GET DEFAULT_CLI claude)"
DEF_MODEL="$(ENV_TENANT_GET DEFAULT_MODEL "")"
DEF_PORT="$(ENV_TENANT_GET DEFAULT_PORT tmux)"
DEF_EFFORT="$(ENV_TENANT_GET DEFAULT_EFFORT "")"
OPENSHELL_ENDPOINT="$(ENV_TENANT_GET OPENSHELL_GATEWAY_ENDPOINT "")"
OPENSHELL_IMAGE="$(ENV_TENANT_GET OPENSHELL_SANDBOX_IMAGE "")"
ACCOUNTS_CSV_EXISTING="$(ENV_TENANT_GET ACCOUNTS default)"
IFS=',' read -r -a PROFILES <<< "$ACCOUNTS_CSV_EXISTING"
DEF_PROFILE="$(ENV_TENANT_GET DEFAULT_ACCOUNT "${PROFILES[0]:-default}")"

# ⚠ No associative arrays -- matches the reference project's own reasoning
# (see its setup.sh): a bash without `declare -A` (macOS ships 3.2) would
# die on the first prompt. Agent names are slugged to [a-z0-9-], so one
# shell variable per key is a safe encoding.
_mk() { printf 'M_%s_%s' "$1" "$(printf '%s' "$2" | tr -c 'A-Za-z0-9' '_')"; }
mset() { eval "$(_mk "$1" "$2")=\$3"; }
mget() { eval "printf '%s' \"\${$(_mk "$1" "$2"):-}\""; }

# ⚠ A malformed entry (wrong separator, e.g. "worker1:local" instead of
# "worker1=local") is NOT the same as an absent one, and must not be
# silently treated as one. "${pair%%=*}"/"${pair#*=}" against a pair with
# no "=" at all both evaluate to the whole malformed string -- so a typo'd
# separator quietly created a bogus map key that never matched any real
# agent, leaving the REAL agent name with no override at all. For
# AGENT_PROVIDERS specifically, that meant hiring silently proceeded
# against the real vendor API instead of the local provider the user
# explicitly configured, with no on-screen indication anything was wrong --
# caught live, by inspecting a pane, not by this script. Refuse rather than
# ignore: falling back to a default IS the failure mode here, for all three
# maps -- AGENT_CLIS/AGENT_PROFILES silently reverting to the wrong
# CLI/account is exactly as much "configured one thing, silently got
# another" as AGENT_PROVIDERS silently billing the wrong API, just with a
# less expensive symptom.
validate_pair_map() {
    local csv="$1" var_name="$2" pair k v
    [ -z "$csv" ] && return 0
    for pair in ${csv//,/ }; do
        case "$pair" in
            *=*) : ;;
            *)
                echo "error: $var_name entry '$pair' is malformed (expected agent=value, e.g. worker1=local) -- refusing to continue rather than silently treat it as absent." >&2
                return 1
                ;;
        esac
        k="${pair%%=*}"; v="${pair#*=}"
        if [ -z "$k" ] || [ -z "$v" ]; then
            echo "error: $var_name entry '$pair' is malformed (expected agent=value, both non-empty) -- refusing to continue rather than silently treat it as absent." >&2
            return 1
        fi
    done
    return 0
}

# Seed the per-agent maps from persisted exceptions before any prompting, so
# a re-run's defaults reflect prior answers even for agents not touched this
# time.
for a in "${AGENTS[@]}"; do
    mset CLI "$a" "$DEF_CLI"; mset PROF "$a" "$DEF_PROFILE"; mset MODEL "$a" "$DEF_MODEL"
    mset PORT "$a" "$DEF_PORT"; mset EFFORT "$a" "$DEF_EFFORT"
done
CLI_MAP_EXISTING="$(ENV_TENANT_GET AGENT_CLIS "")"
validate_pair_map "$CLI_MAP_EXISTING" AGENT_CLIS || exit 1
for pair in ${CLI_MAP_EXISTING//,/ }; do mset CLI "${pair%%=*}" "${pair#*=}"; done
validate_model_id() {
    # IDs are free text, not a vendor enum. Delimiters/whitespace cannot be
    # represented in the line-oriented tenant config and comma-separated map.
    case "$1" in
        *[[:space:],]*) echo "error: model ID must not contain whitespace or commas" >&2; return 1 ;;
    esac
}
validate_model_id "$DEF_MODEL" || exit 1
MODEL_MAP_EXISTING="$(ENV_TENANT_GET AGENT_MODELS "")"
validate_pair_map "$MODEL_MAP_EXISTING" AGENT_MODELS || exit 1
for pair in ${MODEL_MAP_EXISTING//,/ }; do
    validate_model_id "${pair#*=}" || exit 1
    mset MODEL "${pair%%=*}" "${pair#*=}"
done
validate_effort_id() {
    # Same delimiter rules as a model ID: free text, no whitespace or commas.
    case "$1" in
        *[[:space:],]*) echo "error: effort must not contain whitespace or commas" >&2; return 1 ;;
    esac
}
validate_port_id() {
    case "$1" in
        tmux|headless|openshell) ;;
        *) echo "error: agent mode '$1' must be one of: tmux, headless, openshell" >&2; return 1 ;;
    esac
}
validate_port_id "$DEF_PORT" || exit 1
validate_effort_id "$DEF_EFFORT" || exit 1
PORT_MAP_EXISTING="$(ENV_TENANT_GET AGENT_PORTS "")"
validate_pair_map "$PORT_MAP_EXISTING" AGENT_PORTS || exit 1
for pair in ${PORT_MAP_EXISTING//,/ }; do
    validate_port_id "${pair#*=}" || exit 1
    mset PORT "${pair%%=*}" "${pair#*=}"
done
EFFORT_MAP_EXISTING="$(ENV_TENANT_GET AGENT_EFFORTS "")"
validate_pair_map "$EFFORT_MAP_EXISTING" AGENT_EFFORTS || exit 1
for pair in ${EFFORT_MAP_EXISTING//,/ }; do
    validate_effort_id "${pair#*=}" || exit 1
    mset EFFORT "${pair%%=*}" "${pair#*=}"
done
PROFILE_MAP_EXISTING="$(ENV_TENANT_GET AGENT_PROFILES "")"
validate_pair_map "$PROFILE_MAP_EXISTING" AGENT_PROFILES || exit 1
for pair in ${PROFILE_MAP_EXISTING//,/ }; do mset PROF "${pair%%=*}" "${pair#*=}"; done
PROVIDER_MAP_EXISTING="$(ENV_TENANT_GET AGENT_PROVIDERS "")"
# AGENT_PROVIDERS=none is the explicit "bind no agent" a container's .env
# carries (a bare omission would let the persisted tenant config's old
# bindings come back on restart). It clears them; nothing is persisted for it.
[ "$(printf '%s' "$PROVIDER_MAP_EXISTING" | tr '[:upper:]' '[:lower:]')" = "none" ] && PROVIDER_MAP_EXISTING=""
validate_pair_map "$PROVIDER_MAP_EXISTING" AGENT_PROVIDERS || exit 1
for pair in ${PROVIDER_MAP_EXISTING//,/ }; do mset EP "${pair%%=*}" "${pair#*=}"; done

TOKEN_VAR() { printf 'CLAUDE_OAUTH_TOKEN_%s' "$(printf '%s' "$1" | tr 'a-z-' 'A-Z_')"; }
TOKEN_VARS=""
ask_token() {
    local profile="$1" var existing prompt entered
    var="$(TOKEN_VAR "$profile")"
    existing="$(ENV_TENANT_GET "$var" "")"
    if [ -n "$existing" ]; then
        prompt="  OAuth token for '$profile' [keep existing]: "
    else
        prompt="  OAuth token for '$profile' (blank to log in interactively later): "
    fi
    read -rsp "$prompt" entered; echo
    [ -n "$entered" ] || entered="$existing"
    eval "$var=\$entered"
    TOKEN_VARS="$TOKEN_VARS $var"
}

# Non-interactive equivalent of ask_token(): no prompt, just an env-or-
# persisted read (same CLAUDE_OAUTH_TOKEN_<PROFILE> var merged_daemon_env()
# already layers onto a *running* daemon's env -- this is what makes that
# also land in the tenant config file, so a later clean-shell run sees it too).
resolve_token_noninteractive() {
    local profile="$1" var val
    var="$(TOKEN_VAR "$profile")"
    val="$(ENV_TENANT_GET "$var" "")"
    eval "$var=\$val"
    TOKEN_VARS="$TOKEN_VARS $var"
}

# ⚠ EP_NAME itself must round-trip through persisted config, not just its
# URL/model/kind -- modules.tmux.reconciler.get_agent_provider() already
# looks up PROVIDER_<NAME>_* using whatever name is registered per agent
# (it slugs the exact same way, see provider_key_prefix below), so a custom
# name has always worked for a *hired* agent. What was broken is purely
# this script's own re-read of its own prompt defaults: a hardcoded "local"
# here meant a re-run (e.g. to add another agent) showed the provider
# section as blank/unconfigured even though PROVIDER_OFFICE_GPU_URL (or
# whatever name was chosen) was sitting right there in the tenant config --
# and answering "y" again without noticing would persist a second,
# redundant "local"-named entry alongside the real one.
provider_key_prefix() { printf 'PROVIDER_%s' "$(printf '%s' "$1" | tr '[:lower:]-' '[:upper:]_')"; }
EP_NAME="$(ENV_TENANT_GET PROVIDER_NAME local)"
PROVIDER_KEY_PREFIX="$(provider_key_prefix "$EP_NAME")"
LOCAL_URL="$(ENV_TENANT_GET "${PROVIDER_KEY_PREFIX}_URL" "")"
LOCAL_MODEL="$(ENV_TENANT_GET "${PROVIDER_KEY_PREFIX}_MODEL" "")"
LOCAL_TOKEN="$(ENV_TENANT_GET "${PROVIDER_KEY_PREFIX}_TOKEN" "local")"
LOCAL_KIND="$(ENV_TENANT_GET "${PROVIDER_KEY_PREFIX}_KIND" vllm)"

TELEGRAM_BOT_TOKEN="$(ENV_TENANT_GET TELEGRAM_BOT_TOKEN "")"
# Preserve raw ambient TELEGRAM_CHAT_ID without command substitution so trailing
# newlines are not stripped before finalize_telegram validates single-line input.
if [ -z "${TELEGRAM_CHAT_ID:-}" ]; then
    TELEGRAM_CHAT_ID="$(TENANT_ENV_GET TELEGRAM_CHAT_ID "")"
fi
TELEGRAM_VOICE="$(ENV_TENANT_GET TELEGRAM_VOICE "")"
TELEGRAM_MODE="$(ENV_TENANT_GET TELEGRAM_MODE "")"
RESOLVED_API_TOKEN="$(ENV_TENANT_GET API_TOKEN "")"

normalize_telegram_mode() {
    local raw="$1"
    raw="${raw#"${raw%%[![:space:]]*}"}"
    raw="${raw%"${raw##*[![:space:]]}"}"
    raw="$(printf '%s' "$raw" | tr '[:upper:]' '[:lower:]')"
    case "$raw" in
        ""|classic) printf '%s' "" ;;
        headless)   printf '%s' "headless" ;;
        hui)        printf '%s' "hui" ;;
        off)        printf '%s' "off" ;;
        *)          return 1 ;;
    esac
}

# Shared by both modes -- interactive only reaches this after a human opts
# in via "Run the Telegram bot?"; non-interactive has no such prompt, so it
# runs this unconditionally on whatever env/persisted state resolved above.
# elif (not else): a genuinely unconfigured pair (both blank) is not an
# error, just "not using Telegram" -- only a *partial* pair warns.
finalize_telegram() {
    local norm_mode=""
    if ! norm_mode="$(normalize_telegram_mode "$TELEGRAM_MODE")"; then
        echo "error: invalid TELEGRAM_MODE '$TELEGRAM_MODE' (must be 'classic', 'headless', 'hui', or 'off')" >&2
        exit 2
    fi
    TELEGRAM_MODE="$norm_mode"
    if [ "$TELEGRAM_MODE" = "off" ]; then
        TELEGRAM_BOT_TOKEN=""
        TELEGRAM_CHAT_ID=""
        TELEGRAM_VOICE=""
        TELEGRAM_MODE=""
    elif [ -n "$TELEGRAM_BOT_TOKEN" ] && [ -n "$TELEGRAM_CHAT_ID" ]; then
        if [[ "$TELEGRAM_CHAT_ID" == *$'\n'* || "$TELEGRAM_CHAT_ID" == *$'\r'* ]]; then
            echo "error: invalid TELEGRAM_CHAT_ID (must be single-line)" >&2
            exit 2
        fi
        if [ "$TELEGRAM_MODE" = "hui" ]; then
            local _hui_chat_re='^[1-9][0-9]{0,19}$'
            if ! [[ "$TELEGRAM_CHAT_ID" =~ $_hui_chat_re ]]; then
                echo "error: invalid TELEGRAM_CHAT_ID for hui mode (expected a single positive private base-10 integer with no spaces or commas)" >&2
                exit 2
            fi
            TELEGRAM_VOICE=""
        elif [ "$TELEGRAM_MODE" = "headless" ]; then
            if ! [[ "$TELEGRAM_CHAT_ID" =~ ^[[:blank:]]*-?[0-9]{1,20}([[:blank:]]*,[[:blank:]]*-?[0-9]{1,20})*[[:blank:]]*$ ]]; then
                echo "error: invalid TELEGRAM_CHAT_ID for headless mode (expected single-line base-10 integer or comma-separated integers)" >&2
                exit 2
            fi
            TELEGRAM_VOICE=""
        elif [[ "$TELEGRAM_CHAT_ID" == *,* ]]; then
            echo "error: classic Telegram mode supports a single TELEGRAM_CHAT_ID, not a comma-separated list" >&2
            exit 2
        fi
        # ⚠ The bot talks to h-mesh's own REST API (see
        # clients/telegram/README.md and clients/telegram_headless/README.md) --
        # there's no separate "enable the API" setting, a configured bot enables both.
        echo "  (h-mesh's REST API will be started too -- the Telegram bot talks to it)"
    elif [ -n "$TELEGRAM_BOT_TOKEN" ] || [ -n "$TELEGRAM_CHAT_ID" ]; then
        echo "  ⚠ Both a Telegram Bot Token and Chat ID are required -- Telegram bot not enabled." >&2
        TELEGRAM_BOT_TOKEN=""
        TELEGRAM_CHAT_ID=""
        TELEGRAM_VOICE=""
        TELEGRAM_MODE=""
    else
        TELEGRAM_VOICE=""
        TELEGRAM_MODE=""
    fi
}

if [ "$INTERACTIVE" -eq 1 ]; then
    read -rp "How many agents? [${#AGENTS[@]}${AGENTS[0]:+ (${AGENTS[*]})}]: " N
    if [ -n "$N" ]; then
        [[ "$N" =~ ^[1-9][0-9]*$ ]] || { echo "error: expected a positive number, got '$N'" >&2; exit 2; }
        NEW_AGENTS=()
        for i in $(seq 1 "$N"); do
            if [ "$i" -eq 1 ]; then def="architect"; else def="${AGENTS[$((i-1))]:-sme-$i}"; fi
            read -rp "  Agent #$i name [$def]: " A
            A="$(slug "${A:-$def}")"
            [ -n "$A" ] || { echo "  error: an agent needs a name" >&2; exit 2; }
            NEW_AGENTS+=("$A")
        done
        AGENTS=("${NEW_AGENTS[@]}")
        for a in "${AGENTS[@]}"; do
            [ -n "$(mget CLI "$a")" ] || mset CLI "$a" "$DEF_CLI"
            [ -n "$(mget PROF "$a")" ] || mset PROF "$a" "$DEF_PROFILE"
            [ -n "$(mget MODEL "$a")" ] || mset MODEL "$a" "$DEF_MODEL"
            [ -n "$(mget PORT "$a")" ] || mset PORT "$a" "$DEF_PORT"
            [ -n "$(mget EFFORT "$a")" ] || mset EFFORT "$a" "$DEF_EFFORT"
        done
    elif [ "${#AGENTS[@]}" -eq 0 ]; then
        AGENTS=(architect)
        mset CLI architect "$DEF_CLI"
        mset PROF architect "$DEF_PROFILE"
        mset MODEL architect "$DEF_MODEL"
        mset PORT architect "$DEF_PORT"
        mset EFFORT architect "$DEF_EFFORT"
    fi

    if [ "${#AGENTS[@]}" -gt 0 ]; then
        if [ "$EXPLICIT_OFFICE_LEAD" -eq 1 ]; then
            validate_lead_name "$RESOLVED_OFFICE_LEAD" || exit 1
            if ! lead_in_agents "$RESOLVED_OFFICE_LEAD" "${AGENTS[@]}"; then
                echo "error: OFFICE_LEAD '$RESOLVED_OFFICE_LEAD' is not listed in AGENTS ($(IFS=,; echo "${AGENTS[*]}"))" >&2
                exit 1
            fi
            DEF_LEAD="$RESOLVED_OFFICE_LEAD"
        elif [ -n "$RESOLVED_OFFICE_LEAD" ] \
            && validate_lead_name "$RESOLVED_OFFICE_LEAD" 2>/dev/null \
            && lead_in_agents "$RESOLVED_OFFICE_LEAD" "${AGENTS[@]}"; then
            DEF_LEAD="$RESOLVED_OFFICE_LEAD"
        else
            DEF_LEAD="${AGENTS[0]}"
        fi
        read -rp "Office lead [$DEF_LEAD]: " IN_LEAD
        if [ -n "$IN_LEAD" ]; then
            RESOLVED_OFFICE_LEAD="$(slug "$IN_LEAD")"
        else
            RESOLVED_OFFICE_LEAD="$DEF_LEAD"
        fi
        validate_lead_name "$RESOLVED_OFFICE_LEAD" || exit 1
        if ! lead_in_agents "$RESOLVED_OFFICE_LEAD" "${AGENTS[@]}"; then
            echo "error: OFFICE_LEAD '$RESOLVED_OFFICE_LEAD' is not listed in AGENTS ($(IFS=,; echo "${AGENTS[*]}"))" >&2
            exit 1
        fi
    fi

    read -rp "Use more than one account? [y/N]: " USE_PROFILES
    if check_bool "$USE_PROFILES" "n"; then
        read -rp "  How many accounts? [${#PROFILES[@]}]: " NP
        NP="${NP:-${#PROFILES[@]}}"
        [[ "$NP" =~ ^[1-9][0-9]*$ ]] || { echo "  error: expected a positive number" >&2; exit 2; }
        NEW_PROFILES=()
        for i in $(seq 1 "$NP"); do
            if [ "$i" -eq 1 ]; then pdef="default"; else pdef="${PROFILES[$((i-1))]:-account-$i}"; fi
            read -rp "  Account #$i name [$pdef]: " P
            P="$(slug "${P:-$pdef}")"
            NEW_PROFILES+=("$P")
            ask_token "$P"
        done
        PROFILES=("${NEW_PROFILES[@]}")
    else
        PROFILES=(default)
        ask_token default
    fi

    # ⚠ Update agents that were FOLLOWING the old default to the new one --
    # not every agent unconditionally. An unconditional reset here silently
    # reverted a per-agent CLI override on every re-run (e.g. observer=codex
    # went back to claude just by accepting this prompt's own default,
    # without ever touching the "any agents differing" exceptions below) --
    # measured live. Every agent already has a non-empty CLI by this point
    # (seeded to the *old* DEF_CLI above if newly added this run), so
    # comparing against OLD_DEF_CLI correctly catches both a genuinely
    # default-following agent and a brand-new one, while leaving an agent
    # whose CLI already differs from the old default alone.
    OLD_DEF_CLI="$DEF_CLI"
    read -rp "  Default CLI (claude/codex/agy/grok) [$DEF_CLI]: " IN_CLI
    DEF_CLI="$(slug "${IN_CLI:-$DEF_CLI}")"
    for a in "${AGENTS[@]}"; do
        [ "$(mget CLI "$a")" = "$OLD_DEF_CLI" ] && mset CLI "$a" "$DEF_CLI"
    done

    # Same follow-the-old-default rule as DEF_CLI: only agents that were on
    # the old default move; a per-agent port override survives a re-run.
    OLD_DEF_PORT="$DEF_PORT"
    read -rp "  Default agent mode (tmux/headless/openshell) [$DEF_PORT]: " IN_PORT
    DEF_PORT="$(slug "${IN_PORT:-$DEF_PORT}")"
    validate_port_id "$DEF_PORT" || exit 2
    for a in "${AGENTS[@]}"; do
        [ "$(mget PORT "$a")" = "$OLD_DEF_PORT" ] && mset PORT "$a" "$DEF_PORT"
    done

    if [ "${#PROFILES[@]}" -gt 1 ] || [ "${PROFILES[0]}" != "default" ]; then
        echo "  Accounts: ${PROFILES[*]}"
        read -rp "  Default account for every agent [${PROFILES[0]}]: " IN_DEF_PROFILE
        # Same fix, same reasoning, as DEF_CLI just above.
        OLD_DEF_PROFILE="$DEF_PROFILE"
        DEF_PROFILE="$(slug "${IN_DEF_PROFILE:-${PROFILES[0]}}")"
        for a in "${AGENTS[@]}"; do
            [ "$(mget PROF "$a")" = "$OLD_DEF_PROFILE" ] && mset PROF "$a" "$DEF_PROFILE"
        done
    fi

    echo "  Agents: ${AGENTS[*]}"
    read -rp "  Any agents differing from that? (space-separated, blank for none): " EXC
    for want in ${EXC//,/ }; do
        want="$(slug "$want")"
        printf '%s\n' "${AGENTS[@]}" | grep -qx "$want" || { echo "  (skipping '$want' -- not an agent)"; continue; }
        # Blank keeps what the agent has now, so editing only mode/effort
        # never resets an existing CLI or account override.
        CURRENT_CLI="$(mget CLI "$want")"; CURRENT_CLI="${CURRENT_CLI:-$DEF_CLI}"
        read -rp "    $want -- CLI [$CURRENT_CLI]: " C; mset CLI "$want" "$(slug "${C:-$CURRENT_CLI}")"
        CURRENT_PORT="$(mget PORT "$want")"; CURRENT_PORT="${CURRENT_PORT:-$DEF_PORT}"
        read -rp "    $want -- mode (tmux/headless/openshell) [$CURRENT_PORT]: " IN_AGENT_PORT
        IN_AGENT_PORT="$(slug "${IN_AGENT_PORT:-$CURRENT_PORT}")"
        validate_port_id "$IN_AGENT_PORT" || exit 2
        mset PORT "$want" "$IN_AGENT_PORT"
        if [ "$IN_AGENT_PORT" != "tmux" ]; then
            CURRENT_EFFORT="$(mget EFFORT "$want")"
            read -rp "    $want -- reasoning effort [${CURRENT_EFFORT:-CLI default; optional}]: " IN_AGENT_EFFORT
            CHOSEN_EFFORT="${IN_AGENT_EFFORT:-$CURRENT_EFFORT}"
            validate_effort_id "$CHOSEN_EFFORT" || exit 2
            mset EFFORT "$want" "$CHOSEN_EFFORT"
        fi
        if [ "${#PROFILES[@]}" -gt 1 ]; then
            CURRENT_PROFILE="$(mget PROF "$want")"; CURRENT_PROFILE="${CURRENT_PROFILE:-$DEF_PROFILE}"
            read -rp "    $want -- account [$CURRENT_PROFILE]: " P; P="$(slug "${P:-$CURRENT_PROFILE}")"
            if printf '%s\n' "${PROFILES[@]}" | grep -qx "$P"; then mset PROF "$want" "$P"
            else echo "    (no account '$P' -- keeping $(mget PROF "$want"))"; fi
        fi
    done

    model_hint() {
        case "$1" in
            claude) echo "  Model examples for claude: sonnet, opus (hints only)." ;;
            codex) echo "  Model example for codex: gpt-5-codex (hint only)." ;;
            agy) echo "  Model example for agy: gemini-2.5-pro (hint only)." ;;
            grok) echo "  Model example for grok: grok-code-fast-1 (hint only)." ;;
        esac
    }
    model_hint "$DEF_CLI"
    OLD_DEF_MODEL="$DEF_MODEL"
    read -rp "  Default vendor model [${DEF_MODEL:-CLI default; optional}]: " IN_MODEL
    DEF_MODEL="${IN_MODEL:-$DEF_MODEL}"
    validate_model_id "$DEF_MODEL" || exit 1
    for a in "${AGENTS[@]}"; do
        [ "$(mget MODEL "$a")" = "$OLD_DEF_MODEL" ] && mset MODEL "$a" "$DEF_MODEL"
    done
    read -rp "  Any agents with a different vendor model? (space-separated, blank keeps choices): " MODEL_EXC
    for want in ${MODEL_EXC//,/ }; do
        want="$(slug "$want")"
        printf '%s\n' "${AGENTS[@]}" | grep -qx "$want" || { echo "  (skipping '$want' -- not an agent)"; continue; }
        model_hint "$(mget CLI "$want")"
        CURRENT_MODEL="$(mget MODEL "$want")"
        read -rp "    $want -- vendor model [${CURRENT_MODEL:-CLI default; optional}]: " IN_MODEL
        CHOSEN_MODEL="${IN_MODEL:-$CURRENT_MODEL}"
        validate_model_id "$CHOSEN_MODEL" || exit 1
        mset MODEL "$want" "$CHOSEN_MODEL"
    done

    # Only an office that actually uses openshell is asked about its gateway.
    # (Re-reading the persisted value never prints a bearer token: that one
    # is kept in the tenant config and never prompted for or echoed.)
    WANT_OPENSHELL=0
    [ "$DEF_PORT" = "openshell" ] && WANT_OPENSHELL=1
    for a in "${AGENTS[@]}"; do
        [ "$(mget PORT "$a")" = "openshell" ] && WANT_OPENSHELL=1
    done
    if [ "$WANT_OPENSHELL" -eq 1 ]; then
        read -rp "  OpenShell gateway endpoint${OPENSHELL_ENDPOINT:+ [$OPENSHELL_ENDPOINT]}: " IN_OS_ENDPOINT
        OPENSHELL_ENDPOINT="${IN_OS_ENDPOINT:-$OPENSHELL_ENDPOINT}"
        read -rp "  OpenShell sandbox image${OPENSHELL_IMAGE:+ [$OPENSHELL_IMAGE]}: " IN_OS_IMAGE
        OPENSHELL_IMAGE="${IN_OS_IMAGE:-$OPENSHELL_IMAGE}"
    fi

    read -rp "Point any agent at a local model provider? [y/N]: " USE_PROVIDER
    if check_bool "$USE_PROVIDER" "n"; then
        read -rp "  Endpoint type -- vllm or ollama [$LOCAL_KIND]: " IN_KIND
        LOCAL_KIND="$(slug "${IN_KIND:-$LOCAL_KIND}")"
        case "$LOCAL_KIND" in
            vllm)   EP_HINT="http://10.0.0.5:8000" ;;
            ollama) EP_HINT="http://10.0.0.5:11434" ;;
            *)      echo "  unknown type '$LOCAL_KIND' -- treating it as vllm"; LOCAL_KIND=vllm; EP_HINT="http://10.0.0.5:8000" ;;
        esac
        read -rp "  Endpoint base URL, e.g. $EP_HINT (NO trailing /v1)${LOCAL_URL:+ [$LOCAL_URL]}: " IN_URL
        LOCAL_URL="${IN_URL:-$LOCAL_URL}"
        LOCAL_URL="${LOCAL_URL%/}"
        LOCAL_URL="${LOCAL_URL%/v1}"

        if [ -n "$LOCAL_URL" ]; then
            SERVED="$("$PYTHON" -m services.provider_probe models "$LOCAL_URL" "$LOCAL_KIND" 2>/dev/null | tr '\n' ' ')"
            [ -n "$SERVED" ] && echo "  served by that provider: $SERVED"
            SERVED_FIRST="${SERVED%% *}"
            read -rp "  Model id [${LOCAL_MODEL:-$SERVED_FIRST}]: " IN_MODEL
            LOCAL_MODEL="${IN_MODEL:-${LOCAL_MODEL:-$SERVED_FIRST}}"

            if [ -n "$LOCAL_MODEL" ]; then
                if "$PYTHON" -m services.provider_probe probe "$LOCAL_URL" "$LOCAL_MODEL"; then
                    echo "  ✓ probe succeeded"
                else
                    echo "  ⚠ probe did not succeed (see message above) -- saved anyway, retry later with h-mesh upgrade"
                fi
            fi

            read -rp "  Endpoint name [$EP_NAME]: " IN_EP_NAME; EP_NAME="$(slug "${IN_EP_NAME:-$EP_NAME}")"
            CURRENT_EP_BINDINGS=""
            for a in "${AGENTS[@]}"; do [ -n "$(mget EP "$a")" ] && CURRENT_EP_BINDINGS="$CURRENT_EP_BINDINGS $a"; done
            [ -n "$CURRENT_EP_BINDINGS" ] && echo "  currently bound:$CURRENT_EP_BINDINGS (the answer below replaces these)"
            read -rp "  Which agents use it? (space-separated, blank for none): " EPS
            # The answer is the whole binding set: blank clears what a previous
            # run seeded, it does not keep it.
            for a in "${AGENTS[@]}"; do mset EP "$a" ""; done
            for want in $EPS; do
                for a in "${AGENTS[@]}"; do
                    [ "$a" = "$(slug "$want")" ] && mset EP "$a" "$EP_NAME"
                done
            done
        fi
    fi

    read -rp "Run the Telegram bot? [y/N]: " WANT_TELEGRAM
    if check_bool "$WANT_TELEGRAM" "n"; then
        if [ -n "$TELEGRAM_BOT_TOKEN" ]; then
            read -rsp "  Telegram Bot Token [keep existing]: " IN_TG_TOKEN; echo
        else
            read -rsp "  Telegram Bot Token (required, blank to skip): " IN_TG_TOKEN; echo
        fi
        TELEGRAM_BOT_TOKEN="${IN_TG_TOKEN:-$TELEGRAM_BOT_TOKEN}"

        IFS= read -rp "  Telegram Chat ID (required)${TELEGRAM_CHAT_ID:+ [$TELEGRAM_CHAT_ID]}: " IN_TG_CHAT
        TELEGRAM_CHAT_ID="${IN_TG_CHAT:-$TELEGRAM_CHAT_ID}"

        if [ -n "$TELEGRAM_BOT_TOKEN" ] && [ -n "$TELEGRAM_CHAT_ID" ]; then
            _tg_mode_cur="$(normalize_telegram_mode "$TELEGRAM_MODE" 2>/dev/null || printf '')"
            if [ "$_tg_mode_cur" = "hui" ]; then
                read -rp "  Keep h-ui Telegram mode (private chats, isolated launcher)? [Y/n]: " WANT_TG_HUI
                if check_bool "$WANT_TG_HUI" "y"; then
                    TELEGRAM_MODE="hui"
                else
                    _tg_mode_cur=""
                fi
            fi
            if [ "$_tg_mode_cur" != "hui" ]; then
                if [ "$_tg_mode_cur" = "headless" ]; then
                    read -rp "  Use headless Telegram mode (AG-UI streaming for headless/openshell agents)? [Y/n]: " WANT_TG_HEADLESS
                    if check_bool "$WANT_TG_HEADLESS" "y"; then TELEGRAM_MODE="headless"; else TELEGRAM_MODE=""; fi
                else
                    read -rp "  Use headless Telegram mode (AG-UI streaming for headless/openshell agents)? [y/N]: " WANT_TG_HEADLESS
                    if check_bool "$WANT_TG_HEADLESS" "n"; then TELEGRAM_MODE="headless"; else TELEGRAM_MODE=""; fi
                fi
            fi
            if [ "$TELEGRAM_MODE" = "headless" ] || [ "$TELEGRAM_MODE" = "hui" ]; then
                TELEGRAM_VOICE=0
            else
                if [[ "$TELEGRAM_CHAT_ID" == *,* ]]; then
                    echo "  note: classic Telegram mode requires a single Chat ID (not a comma-separated list)."
                    read -rp "  Single Telegram Chat ID for classic mode: " IN_TG_CHAT_CLASSIC
                    TELEGRAM_CHAT_ID="${IN_TG_CHAT_CLASSIC:-$TELEGRAM_CHAT_ID}"
                    if [[ "$TELEGRAM_CHAT_ID" == *,* ]]; then
                        echo "error: classic Telegram mode supports a single TELEGRAM_CHAT_ID, not a comma-separated list" >&2
                        exit 2
                    fi
                fi
                if [ "$TELEGRAM_VOICE" = "1" ]; then
                    read -rp "  Enable spoken voice replies? [Y/n]: " WANT_VOICE
                    if check_bool "$WANT_VOICE" "y"; then TELEGRAM_VOICE=1; else TELEGRAM_VOICE=0; fi
                else
                    read -rp "  Enable spoken voice replies? [y/N]: " WANT_VOICE
                    if check_bool "$WANT_VOICE" "n"; then TELEGRAM_VOICE=1; else TELEGRAM_VOICE=0; fi
                fi
            fi
        fi
        # Validation (both required) happens
        # below unconditionally, in finalize_telegram -- same call non-
        # interactive mode uses, so a human declining here can't diverge
        # from what a non-interactive run with the same env would resolve to.
    elif [ -n "${WANT_TELEGRAM//[[:space:]]/}" ]; then
        # Explicit decline (n/no): disable Telegram even if a prior run or
        # ambient environment provided a complete pair, so the opposing
        # Telegram daemon(s) are stopped cleanly instead of staying active.
        # A blank Enter still keeps existing persisted/env settings intact.
        TELEGRAM_BOT_TOKEN=""
        TELEGRAM_CHAT_ID=""
        TELEGRAM_MODE=""
        TELEGRAM_VOICE=""
    fi

    # Optional exposure of the API / inter-office door beyond this host. A blank
    # answer changes nothing: whatever exposure an earlier run persisted (bind,
    # port, TLS, plaintext consent) stays exactly as it was -- not necessarily
    # loopback. Reuses the existing API_BIND / API_PORT / API_TLS_CERT /
    # API_TLS_KEY / H_MESH_ALLOW_PLAINTEXT names (modules/api/server.py enforces
    # them at start-up), so nothing here is new configuration. Every answer is
    # also exported (and a cleared setting unset): the daemons this same run
    # starts layer this process's environment over the persisted config, so an
    # ambient API_BIND/API_PORT would otherwise silently win over the answer.
    read -rp "Expose the API / inter-office door beyond this host? [y/N]: " WANT_API_EXPOSE
    if check_bool "$WANT_API_EXPOSE" "n"; then
        _cur_bind="$(ENV_TENANT_GET API_BIND "")"
        _cur_port="$(ENV_TENANT_GET API_PORT "")"
        _cur_cert="$(ENV_TENANT_GET API_TLS_CERT "")"
        _cur_key="$(ENV_TENANT_GET API_TLS_KEY "")"
        _cur_plain="$(ENV_TENANT_GET H_MESH_ALLOW_PLAINTEXT "")"
        _def_bind="${_cur_bind:-0.0.0.0}"
        _def_api_port="${_cur_port:-8080}"
        read -rp "  Bind address [$_def_bind]: " IN_API_BIND
        API_BIND_NEW="${IN_API_BIND:-$_def_bind}"
        read -rp "  Port [$_def_api_port]: " IN_API_PORT
        API_PORT_NEW="${IN_API_PORT:-$_def_api_port}"
        if ! [[ "$API_PORT_NEW" =~ ^[0-9]+$ ]] || [ "$API_PORT_NEW" -lt 1 ] || [ "$API_PORT_NEW" -gt 65535 ]; then
            echo "error: API port must be 1-65535 (got '$API_PORT_NEW')" >&2
            exit 2
        fi
        if [ -n "$_cur_cert" ]; then
            read -rp "  TLS certificate file [$_cur_cert] (blank keeps it, 'none' removes TLS): " IN_API_CERT
        else
            read -rp "  TLS certificate file (blank for none): " IN_API_CERT
        fi
        case "$IN_API_CERT" in
            "") IN_API_CERT="$_cur_cert" ;;
            none|NONE|None) IN_API_CERT="" ;;
        esac
        if [ -n "$IN_API_CERT" ]; then
            if [ -n "$_cur_key" ] && [ "$IN_API_CERT" = "$_cur_cert" ]; then
                read -rp "  TLS private key file [$_cur_key] (blank keeps it): " IN_API_KEY
            else
                read -rp "  TLS private key file: " IN_API_KEY
            fi
            [ -z "$IN_API_KEY" ] && [ "$IN_API_CERT" = "$_cur_cert" ] && IN_API_KEY="$_cur_key"
            if [ ! -r "$IN_API_CERT" ] || [ -z "$IN_API_KEY" ] || [ ! -r "$IN_API_KEY" ]; then
                echo "error: the TLS certificate and key must both be readable files -- nothing saved" >&2
                exit 2
            fi
            export API_TLS_CERT="$IN_API_CERT" API_TLS_KEY="$IN_API_KEY"
            [ "$_cur_plain" = "1" ] && echo "  note: H_MESH_ALLOW_PLAINTEXT=1 from an earlier run is still set; it also relaxes the TLS requirement for the session and relay doors." >&2
        else
            # No TLS: an earlier certificate/key is dropped, not silently reused.
            clear_transport_setting API_TLS_CERT
            clear_transport_setting API_TLS_KEY
            if [ "$_cur_plain" = "1" ]; then _plain_hint="Y/n"; _plain_def="y"; else _plain_hint="y/N"; _plain_def="n"; fi
            read -rp "  No TLS: allow plaintext http on $API_BIND_NEW:$API_PORT_NEW? (H_MESH_ALLOW_PLAINTEXT also relaxes the session and relay doors) [$_plain_hint]: " WANT_API_PLAIN
            if check_bool "$WANT_API_PLAIN" "$_plain_def"; then
                export H_MESH_ALLOW_PLAINTEXT=1
            else
                # An explicit decline withdraws consent given by an earlier run.
                clear_transport_setting H_MESH_ALLOW_PLAINTEXT
                case "$API_BIND_NEW" in
                    127.*|localhost|::1|"[::1]") : ;;
                    *)
                        echo "  The API refuses a non-loopback bind without TLS or plaintext consent -- keeping it on 127.0.0.1." >&2
                        API_BIND_NEW="127.0.0.1"
                        ;;
                esac
            fi
        fi
        export API_BIND="$API_BIND_NEW" API_PORT="$API_PORT_NEW"
    fi
fi

# ── Settings that apply regardless of how AGENTS/CLI/PROF/TELEGRAM_* above
# got their values -- an interactive human's answers, or (INTERACTIVE=0)
# straight env-or-persisted reads with no prompt to override them. Runs
# once, after the wizard block, so it sees the final state either way.

if [ "${#AGENTS[@]}" -gt 0 ]; then
    if [ "$EXPLICIT_OFFICE_LEAD" -eq 1 ] || [ "$INTERACTIVE" -eq 1 ]; then
        validate_lead_name "$RESOLVED_OFFICE_LEAD" || exit 1
        if ! lead_in_agents "$RESOLVED_OFFICE_LEAD" "${AGENTS[@]}"; then
            echo "error: OFFICE_LEAD '$RESOLVED_OFFICE_LEAD' is not listed in AGENTS ($(IFS=,; echo "${AGENTS[*]}"))" >&2
            exit 1
        fi
    elif [ -n "$RESOLVED_OFFICE_LEAD" ]; then
        if ! validate_lead_name "$RESOLVED_OFFICE_LEAD" 2>/dev/null \
            || ! lead_in_agents "$RESOLVED_OFFICE_LEAD" "${AGENTS[@]}"; then
            echo "warning: persisted OFFICE_LEAD '$RESOLVED_OFFICE_LEAD' is not in AGENTS; defaulting to '${AGENTS[0]}'" >&2
            RESOLVED_OFFICE_LEAD="${AGENTS[0]}"
            validate_lead_name "$RESOLVED_OFFICE_LEAD" || exit 1
        fi
    else
        RESOLVED_OFFICE_LEAD="${AGENTS[0]}"
        validate_lead_name "$RESOLVED_OFFICE_LEAD" || exit 1
    fi
elif [ -n "$RESOLVED_OFFICE_LEAD" ]; then
    validate_lead_name "$RESOLVED_OFFICE_LEAD" || exit 1
fi

# ⚠ agy keeps its state in ~/.gemini/antigravity-cli with no equivalent of
# CLAUDE_CONFIG_DIR/CODEX_HOME -- it cannot be pointed at a second account.
# Real invariant, not just interactive-prompt UX -- applies whether the
# agy+non-default-account combination came from a human's answers or from
# AGENT_CLIS/AGENT_PROFILES env vars in a non-interactive run.
for a in "${AGENTS[@]}"; do
    if [ "$(mget CLI "$a")" = "agy" ] && [ "$(mget PROF "$a")" != "default" ]; then
        echo "  warning: $a runs agy, which supports only one account -- ignoring account '$(mget PROF "$a")'" >&2
        mset PROF "$a" default
    fi
done

# Non-interactive has no ask_token() prompt -- resolve each account's OAuth
# token from CLAUDE_OAUTH_TOKEN_<PROFILE> env (or whatever's already
# persisted) instead, so it lands in the tenant config file the same way an
# interactive answer would, not just in a running daemon's live env (see
# services.daemons.merged_daemon_env, which already layers env on top of the
# persisted file for a *running* daemon -- this is what makes a later
# clean-shell run see it too).
if [ "$INTERACTIVE" -eq 0 ]; then
    for p in "${PROFILES[@]}"; do
        resolve_token_noninteractive "$p"
    done
fi

finalize_telegram

# Every office needs an API identity, including those without Telegram.
# Keep the resolved env/persisted token on reruns; never print the value.
# Use a separate variable so generated/persisted values are not mistakenly
# reported by persist_line as coming from the caller's live environment.
if [ -z "$RESOLVED_API_TOKEN" ]; then
    RESOLVED_API_TOKEN="$("$PYTHON" -c 'import secrets; print(secrets.token_hex(32))')" || exit 1
    [ -n "$RESOLVED_API_TOKEN" ] || exit 1
fi

# Persist everything resolved above -- only exceptions travel for
# CLI/account/provider, so the file stays small and readable. Runs every
# time (not just after the interactive wizard) so a non-interactive run's
# env-derived settings converge on the same stored state an interactive
# answer would have produced, instead of only taking effect for daemons
# started in this one process's environment (see services.daemons.
# merged_daemon_env -- without this, a later "h-mesh start"/upgrade run
# from a clean shell would silently come up without whatever only ever
# lived in this run's exported env).
CLI_MAP=(); MODEL_MAP=(); PORT_MAP=(); EFFORT_MAP=(); PROFILE_MAP=(); PROVIDER_MAP=()
for a in "${AGENTS[@]}"; do
    # An agent never given an explicit model/mode/effort follows the default.
    [ -n "$(mget MODEL "$a")" ] || mset MODEL "$a" "$DEF_MODEL"
    [ -n "$(mget PORT "$a")" ] || mset PORT "$a" "$DEF_PORT"
    [ -n "$(mget EFFORT "$a")" ] || mset EFFORT "$a" "$DEF_EFFORT"
    [ "$(mget PORT "$a")" != "$DEF_PORT" ] && PORT_MAP+=("${a}=$(mget PORT "$a")")
    [ "$(mget EFFORT "$a")" != "$DEF_EFFORT" ] && EFFORT_MAP+=("${a}=$(mget EFFORT "$a")")
    [ "$(mget CLI "$a")" != "$DEF_CLI" ] && CLI_MAP+=("${a}=$(mget CLI "$a")")
    [ "$(mget MODEL "$a")" != "$DEF_MODEL" ] && MODEL_MAP+=("${a}=$(mget MODEL "$a")")
    [ "$(mget PROF "$a")" != "$DEF_PROFILE" ] && PROFILE_MAP+=("${a}=$(mget PROF "$a")")
    [ -n "$(mget EP "$a")" ] && PROVIDER_MAP+=("${a}=$(mget EP "$a")")
done

# ⚠ Never a refuse/block guard -- this script cannot tell "ambient leftover
# in a shared shell" from "a deliberate CI/deployment pipeline exporting a
# real token before a non-interactive run"; those look identical from
# inside the script, and the second one is exactly what ENV_TENANT_GET's
# env-wins precedence is *for*. Purely informational instead: names only,
# never values, so a human running this by hand can see what just got
# pulled from their live shell instead of finding out later. Built as
# plain function calls (not inside the `{...} | pipe` below) on purpose --
# a pipeline's non-last stage runs in a subshell, so a variable this
# accumulates inside `{...} | tenant_config set` would vanish the moment
# the pipe finished, back to empty in the parent shell.
PERSIST_LINES=()
ENV_SOURCED_KEYS=""
persist_line() {
    local key="$1" value="$2"
    PERSIST_LINES+=("${key}=${value}")
    if [ -n "${!key:-}" ] && [ "${!key}" = "$value" ]; then
        ENV_SOURCED_KEYS="$ENV_SOURCED_KEYS $key"
    fi
}

persist_line AGENTS "$(IFS=,; echo "${AGENTS[*]}")"
[ -n "$RESOLVED_OFFICE_LEAD" ] && persist_line OFFICE_LEAD "$RESOLVED_OFFICE_LEAD"
persist_line DEFAULT_CLI "$DEF_CLI"
[ -n "$DEF_MODEL" ] && persist_line DEFAULT_MODEL "$DEF_MODEL"
persist_line DEFAULT_PORT "$DEF_PORT"
[ -n "$DEF_EFFORT" ] && persist_line DEFAULT_EFFORT "$DEF_EFFORT"
[ -n "$OPENSHELL_ENDPOINT" ] && persist_line OPENSHELL_GATEWAY_ENDPOINT "$OPENSHELL_ENDPOINT"
[ -n "$OPENSHELL_IMAGE" ] && persist_line OPENSHELL_SANDBOX_IMAGE "$OPENSHELL_IMAGE"
persist_line ACCOUNTS "$(IFS=,; echo "${PROFILES[*]}")"
persist_line DEFAULT_ACCOUNT "$DEF_PROFILE"
for tv in $TOKEN_VARS; do
    eval "tval=\${$tv:-}"
    [ -n "$tval" ] && persist_line "$tv" "$tval"
done
[ "${#CLI_MAP[@]}"      -gt 0 ] && persist_line AGENT_CLIS "$(IFS=,; echo "${CLI_MAP[*]}")"
[ "${#MODEL_MAP[@]}"    -gt 0 ] && persist_line AGENT_MODELS "$(IFS=,; echo "${MODEL_MAP[*]}")"
[ "${#PORT_MAP[@]}"     -gt 0 ] && persist_line AGENT_PORTS "$(IFS=,; echo "${PORT_MAP[*]}")"
[ "${#EFFORT_MAP[@]}"   -gt 0 ] && persist_line AGENT_EFFORTS "$(IFS=,; echo "${EFFORT_MAP[*]}")"
[ "${#PROFILE_MAP[@]}"  -gt 0 ] && persist_line AGENT_PROFILES "$(IFS=,; echo "${PROFILE_MAP[*]}")"
# ⚠ A provider binding with no endpoint must never be dropped quietly: the
# agent would then be hired as if it had no provider override and run against
# the vendor (a headless/openshell agent would even get a vendor --model).
# Refuse before anything is written or hired.
# setup configures exactly one provider endpoint (EP_NAME); a binding naming
# any other provider would be persisted without its endpoint and fail at
# hire/delivery time, so it is refused here too.
for pair in "${PROVIDER_MAP[@]}"; do
    if [ "$(provider_key_prefix "${pair#*=}")" != "$(provider_key_prefix "$EP_NAME")" ]; then
        echo "error: AGENT_PROVIDERS entry '$pair' names provider '${pair#*=}', but the only provider setup configures is '$EP_NAME' -- refusing to continue rather than hire an agent against an endpoint that does not exist." >&2
        exit 1
    fi
done
if [ "${#PROVIDER_MAP[@]}" -gt 0 ] && [ -z "$LOCAL_URL" ]; then
    echo "error: AGENT_PROVIDERS binds agent(s) (${PROVIDER_MAP[*]}) to provider '$EP_NAME' but $(provider_key_prefix "$EP_NAME")_URL is not set -- refusing to continue rather than run them against the vendor." >&2
    exit 1
fi
# A configured endpoint is persisted even when no agent is bound to it yet
# (register-only): an operator can bind agents later, and `h-mesh
# provider-add` adds more. AGENT_PROVIDERS is written only with real bindings.
if [ -n "$LOCAL_URL" ]; then
    [ "${#PROVIDER_MAP[@]}" -gt 0 ] && persist_line AGENT_PROVIDERS "$(IFS=,; echo "${PROVIDER_MAP[*]}")"
    persist_line PROVIDER_NAME "$EP_NAME"
    PROVIDER_KEY_PREFIX="$(provider_key_prefix "$EP_NAME")"
    persist_line "${PROVIDER_KEY_PREFIX}_URL" "$LOCAL_URL"
    persist_line "${PROVIDER_KEY_PREFIX}_MODEL" "$LOCAL_MODEL"
    persist_line "${PROVIDER_KEY_PREFIX}_TOKEN" "$LOCAL_TOKEN"
    persist_line "${PROVIDER_KEY_PREFIX}_KIND" "$LOCAL_KIND"
    CLEAR_PROVIDER_OVERRIDE="$EP_NAME"
fi
[ -n "$TELEGRAM_BOT_TOKEN" ] && persist_line TELEGRAM_BOT_TOKEN "$TELEGRAM_BOT_TOKEN"
[ -n "$TELEGRAM_CHAT_ID" ] && persist_line TELEGRAM_CHAT_ID "$TELEGRAM_CHAT_ID"
[ "$TELEGRAM_MODE" = "headless" ] && persist_line TELEGRAM_MODE "headless"
[ "$TELEGRAM_MODE" = "hui" ] && persist_line TELEGRAM_MODE "hui"
[ "$TELEGRAM_VOICE" = "1" ] && persist_line TELEGRAM_VOICE "1"
# Whole-config rewrites must preserve valid optional TELEGRAM_MODE=hui settings
# (voice helper/dir pair, dedicated participant, alert push toggle, loopback
# TELEGRAM_API_BASE) validated with the exact services.telegram_hui rules;
# invalid values are dropped with a warning rather than persisted.
HUI_OPT_KEYS=()
HUI_OPT_VALS=()
if [ "${TELEGRAM_MODE:-}" = "hui" ] && [ -n "${TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${TELEGRAM_CHAT_ID:-}" ]; then
    if _hui_filtered="$("$PYTHON" -m services.telegram_hui --filter-optional-env --tenant "$TENANT")"; then
        while IFS= read -r _hui_line; do
            [ -n "$_hui_line" ] || continue
            _hui_k="${_hui_line%%=*}"
            _hui_v="${_hui_line#*=}"
            HUI_OPT_KEYS+=("$_hui_k")
            HUI_OPT_VALS+=("$_hui_v")
            persist_line "$_hui_k" "$_hui_v"
        done <<< "$_hui_filtered"
    else
        echo "warning: could not validate optional TELEGRAM_MODE=hui settings; dropping them" >&2
    fi
fi
# Whole-config rewrites also preserve validated WEB_MODE=hui and H_UI_* settings
# (WEB_MODE, H_UI_WEB_BIND, H_UI_PATH, H_UI_WEB_OFFICE_LEAD, WEB_BACKEND_URL,
# API_INTERNAL_HTTP_PORT); invalid values are dropped with a warning rather than
# persisted, and WEB_MODE=off clears persisted WEB_MODE, H_UI_WEB_BIND,
# H_UI_WEB_OFFICE_LEAD, and WEB_BACKEND_URL (clearing H_UI_PATH too unless
# TELEGRAM_MODE=hui is active).
WEB_HUI_OPT_KEYS=()
WEB_HUI_OPT_VALS=()
_web_tg_hui_flag="--no-telegram-hui"
if [ "${TELEGRAM_MODE:-}" = "hui" ] && [ -n "${TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${TELEGRAM_CHAT_ID:-}" ]; then
    _web_tg_hui_flag="--telegram-hui"
fi
if _web_hui_filtered="$("$PYTHON" -m services.web_hui --filter-optional-env --tenant "$TENANT" "$_web_tg_hui_flag")"; then
    while IFS= read -r _web_line; do
        [ -n "$_web_line" ] || continue
        _web_k="${_web_line%%=*}"
        _web_v="${_web_line#*=}"
        WEB_HUI_OPT_KEYS+=("$_web_k")
        WEB_HUI_OPT_VALS+=("$_web_v")
        persist_line "$_web_k" "$_web_v"
    done <<< "$_web_hui_filtered"
else
    echo "warning: could not validate optional WEB_MODE=hui / H_UI_* settings; dropping them" >&2
fi
persist_line API_TOKEN "$RESOLVED_API_TOKEN"
# The API door's bind/port are carried across the whole-config rewrite (and set
# by the host wizard's exposure prompt). Only the persisted value or the
# wizard's answer counts: a caller's ambient API_BIND/API_PORT is not written.
API_BIND_OUT="${API_BIND_NEW:-$(TENANT_ENV_GET API_BIND "")}"
API_PORT_OUT="${API_PORT_NEW:-$(TENANT_ENV_GET API_PORT "")}"
[ -n "$API_BIND_OUT" ] && persist_line API_BIND "$API_BIND_OUT"
[ -n "$API_PORT_OUT" ] && persist_line API_PORT "$API_PORT_OUT"

# Whole-config writes must retain transport and trust settings too. Both a
# clean-shell rerun and later daemon/agent restarts need the same CA path.
# The OpenShell gateway's credential and TLS settings are never prompted for
# here, only carried across a whole-config rewrite (values are never printed).
for transport_key in API_TLS_CERT API_TLS_KEY SESSION_TLS_CERT SESSION_TLS_KEY H_MESH_CA_CERT H_MESH_ALLOW_PLAINTEXT \
    OPENSHELL_GATEWAY_BEARER_TOKEN OPENSHELL_GATEWAY_TLS_CA OPENSHELL_GATEWAY_TLS_CERT OPENSHELL_GATEWAY_TLS_KEY; do
    case "$API_CLEARED" in *" $transport_key "*) continue ;; esac
    transport_value="$(ENV_TENANT_GET "$transport_key")"
    [ -z "$transport_value" ] || persist_line "$transport_key" "$transport_value"
done

if [ -n "$ENV_SOURCED_KEYS" ]; then
    echo "Persisting from live environment:${ENV_SOURCED_KEYS}"
fi
printf '%s\n' "${PERSIST_LINES[@]}" | "$PYTHON" -m services.tenant_config set "$TENANT" \
    || { echo "error: could not persist the tenant config -- nothing was hired." >&2; exit 1; }
# Only after the base config is safely written: drop an older runtime
# provider-add/provider-rm of the same name so it cannot shadow what setup just
# wrote. Other runtime providers stay. A failure here aborts before any hire.
if [ -n "${CLEAR_PROVIDER_OVERRIDE:-}" ]; then
    "$PYTHON" -m lib.provider_config clear-override "$TENANT" "$CLEAR_PROVIDER_OVERRIDE" \
        || { echo "error: could not clear the runtime override for provider '$CLEAR_PROVIDER_OVERRIDE' (see lib/provider_config.py) -- nothing was hired." >&2; exit 1; }
fi

# Re-read what was just persisted -- the hire step below uses the
# *_EXISTING variables regardless of whether this run went through the
# wizard or not, so they must reflect whatever was just written, not
# whatever pre-wizard values were read at the top of this script.
CLI_MAP_EXISTING="$(TENANT_ENV_GET AGENT_CLIS "")"
PROFILE_MAP_EXISTING="$(TENANT_ENV_GET AGENT_PROFILES "")"
PROVIDER_MAP_EXISTING="$(TENANT_ENV_GET AGENT_PROVIDERS "")"
PORT_MAP_EXISTING="$(TENANT_ENV_GET AGENT_PORTS "")"
EFFORT_MAP_EXISTING="$(TENANT_ENV_GET AGENT_EFFORTS "")"
DEFAULT_MODEL="$DEF_MODEL"
AGENT_MODELS="$(TENANT_ENV_GET AGENT_MODELS "")"
export DEFAULT_MODEL AGENT_MODELS
# The same for the OpenShell settings the wizard may have edited: daemon
# startup layers this process's exported env over the persisted config, so a
# stale value exported by the caller would otherwise win over the answer.
[ -z "$OPENSHELL_ENDPOINT" ] || export OPENSHELL_GATEWAY_ENDPOINT="$OPENSHELL_ENDPOINT"
[ -z "$OPENSHELL_IMAGE" ] || export OPENSHELL_SANDBOX_IMAGE="$OPENSHELL_IMAGE"
# Export/unset Telegram settings before starting daemons so an ambient
# TELEGRAM_* variable cannot silently override the wizard's choice.
if [ -n "${TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${TELEGRAM_CHAT_ID:-}" ]; then
    export TELEGRAM_BOT_TOKEN TELEGRAM_CHAT_ID
    unset TELEGRAM_ALLOWED_CHAT_IDS
    if [ "${TELEGRAM_MODE:-}" = "headless" ] || [ "${TELEGRAM_MODE:-}" = "hui" ]; then
        export TELEGRAM_MODE
    else
        unset TELEGRAM_MODE
    fi
    if [ "${TELEGRAM_MODE:-}" = "hui" ]; then
        unset TELEGRAM_VOICE_HELPER TELEGRAM_VOICE_DIR H_UI_OFFICE_PARTICIPANT NO_ALERT_PUSH TELEGRAM_API_BASE
        if [ "${HUI_OPT_KEYS+set}" = "set" ] && [ "${#HUI_OPT_KEYS[@]}" -gt 0 ]; then
            for _hui_idx in "${!HUI_OPT_KEYS[@]}"; do
                export "${HUI_OPT_KEYS[$_hui_idx]}=${HUI_OPT_VALS[$_hui_idx]}"
            done
        fi
    fi
    if [ "${TELEGRAM_VOICE:-}" = "1" ]; then
        export TELEGRAM_VOICE="1"
    else
        unset TELEGRAM_VOICE
    fi
else
    while IFS= read -r _tg_var; do
        [ -n "$_tg_var" ] && unset "$_tg_var"
    done < <(compgen -v TELEGRAM_ || true)
fi
unset WEB_MODE H_UI_WEB_BIND H_UI_PATH H_UI_WEB_OFFICE_LEAD WEB_BACKEND_URL API_INTERNAL_HTTP_PORT
if [ "${WEB_HUI_OPT_KEYS+set}" = "set" ] && [ "${#WEB_HUI_OPT_KEYS[@]}" -gt 0 ]; then
    for _web_idx in "${!WEB_HUI_OPT_KEYS[@]}"; do
        export "${WEB_HUI_OPT_KEYS[$_web_idx]}=${WEB_HUI_OPT_VALS[$_web_idx]}"
    done
fi

echo
printf '  %-16s %-8s %-10s %-10s\n' AGENT CLI MODE ACCOUNT
for a in "${AGENTS[@]}"; do
    printf '  %-16s %-8s %-10s %-10s\n' "$a" "$(mget CLI "$a")" "$(mget PORT "$a")" "$(mget PROF "$a")"
done
[ -n "$RESOLVED_OFFICE_LEAD" ] && echo "  Office lead: $RESOLVED_OFFICE_LEAD"
echo
if [ -n "${TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${TELEGRAM_CHAT_ID:-}" ]; then
    if [ "${TELEGRAM_MODE:-}" = "headless" ]; then
        echo "  Telegram bot: enabled (headless mode), chat id ${TELEGRAM_CHAT_ID}"
    elif [ "${TELEGRAM_MODE:-}" = "hui" ]; then
        echo "  Telegram bot: enabled (hui mode), chat id ${TELEGRAM_CHAT_ID}"
    else
        voice_note=""
        [ "${TELEGRAM_VOICE:-}" = "1" ] && voice_note=" (voice replies enabled)"
        echo "  Telegram bot: enabled, chat id ${TELEGRAM_CHAT_ID}${voice_note}"
    fi
else
    echo "  Telegram bot: not enabled"
fi
# API door status. Setup always starts the API; this says where it listens.
# Effective values -- what the daemons started below actually see (this
# process's environment over the persisted config over the defaults).
_api_bind="$(ENV_TENANT_GET API_BIND 127.0.0.1)"
_api_port="$(ENV_TENANT_GET API_PORT 8080)"
_api_tls="$(ENV_TENANT_GET API_TLS_CERT "")"
case "$_api_bind" in
    127.*|localhost|::1|"[::1]") _api_scope="loopback only" ;;
    *)
        if [ -n "$_api_tls" ]; then _api_scope="exposed, TLS"
        elif [ "$(ENV_TENANT_GET H_MESH_ALLOW_PLAINTEXT "")" = "1" ]; then _api_scope="exposed, PLAINTEXT"
        else _api_scope="exposed (needs TLS or plaintext consent to start)"; fi
        ;;
esac
echo "  API: ${_api_bind}:${_api_port} (${_api_scope})"
echo

# 2. Install h-mesh package (already done above when --require-fresh-office needed it)
if [ "$SKIP_INSTALL" -eq 0 ] && [ "${H_MESH_INSTALLED:-0}" -ne 1 ]; then
    echo "Installing h-mesh in editable mode..."
    "$PYTHON" -m pip install -e . || exit 1
    echo
fi

# 2.5. Persist the venv's bin dir on PATH for every future shell/pane -- a
# hired agent's tmux pane and an attaching human both start a fresh login
# shell, which doesn't inherit PATH from whatever shell ran this script.
if [ "$USE_VENV" -eq 1 ]; then
    echo "Persisting $TARGET_VENV/bin on PATH (~/.bashrc, ~/.profile)..."
    "$PYTHON" -m services.venv_path "$TARGET_VENV"
    echo
fi

# 2.6. Install h-mesh's default tmux.conf, unless the user already has one
echo "Installing default tmux.conf (unless one already exists)..."
"$PYTHON" -m services.tmux_conf
echo

# 2.7. Install the claude context-usage statusline for the default account.
# Profiled accounts get it at hire time instead (their config dir doesn't
# exist yet, until an agent using that profile is actually hired).
echo "Installing claude statusline (context-usage progress bar)..."
"$PYTHON" -m services.claude_statusline --default
echo

# 3. Verify Redis connection
echo "Checking Redis connection at $(redact_url "$REDIS_URL")..."
if ! REDIS_URL="$REDIS_URL" "$PYTHON" -c '
import os, sys, redis
redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
try:
    r = redis.Redis.from_url(redis_url)
    r.ping()
    print("✓ Redis is reachable")
except Exception as e:
    import re
    mask = lambda text: re.sub(r"[?#].*$", "", re.sub(r"(://)[^/\s]*@", r"\1***@", str(text)))
    # The exception text can embed the URL (and so its credentials): name its type only.
    print(f"error: failed to connect to Redis at {mask(redis_url)} ({type(e).__name__})", file=sys.stderr)
    sys.exit(1)
'; then
    exit 1
fi
echo

# 4. Ensure isolated tmux directory exists
export TMUX_TMPDIR
mkdir -p "$TMUX_TMPDIR"
chmod 700 "$TMUX_TMPDIR"
TMUX_SESSION="${TMUX_SESSION:-$TENANT}"

# 5. Seed fixed lifecycle participants in the registry (host->office, api->api)
echo "Seeding registry for pod=$POD, tenant=$TENANT..."
POD="$POD" TENANT="$TENANT" REDIS_URL="$REDIS_URL" "$PYTHON" -c '
import os, sys, redis
from core.keys import prefix

pod = os.environ["POD"]
tenant = os.environ["TENANT"]
redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
r = redis.Redis.from_url(redis_url)
registry_key = prefix(pod, tenant, resource="registry")

# Fixed participants needed for routing lifecycle and API envelopes
# "host" routes to modules.office.port; "api" routes to modules.api.port
r.hset(registry_key, mapping={"host": "office", "api": "api"})
print(f"✓ Registry seeded ({registry_key}): host -> office, api -> api")
' || exit 1
echo

# 6. Start required daemons (h-mesh-switch, h-mesh-tmux-reconciler,
#    h-mesh-watchdog, the inter-office reply relay, api when API_TOKEN is set or Telegram is
#    configured, and telegram_bot/session only with Telegram -- see services.daemons.enabled_daemon_modules)
if [ "$NO_DAEMONS" -eq 0 ]; then
    RUN_DIR="${H_MESH_RUN_DIR:-$HOME/.h-mesh/run/${TENANT}}"
    mkdir -p "$RUN_DIR"

    export POD TENANT REDIS_URL TMUX_SESSION TMUX_TMPDIR PYTHONUNBUFFERED=1
    [ -n "$TMUX_SOCKET" ] && export TMUX_SOCKET

    echo "Starting daemons (logs written to $RUN_DIR)..."

    # ⚠ Delegates to services.daemons.start_daemons(), not a hand-rolled
    # nohup here -- that function is duplicate-safe (skips any daemon
    # already alive). A bare `nohup ... &` on every run, with no check
    # first, is exactly what let a re-run of this script leave a second
    # tmux_reconciler running beside the first -- measured while adding the
    # wizard's re-run path.
    #
    # ⚠ merged_daemon_env(), not a bare dict(os.environ) -- this script's
    # own shell never exports the OAuth token/provider vars ask_token()
    # collects (they only ever get written to the persisted tenant config,
    # not to this process's environment), so without this the daemon
    # hiring the roster's first agent in THIS SAME run never sees a token
    # the wizard just asked for -- measured live, on a fresh install.
    # python=sys.executable (not services.daemons's own venv resolution,
    # via resolve_config()) so --no-venv's ambient-python mode -- which
    # that resolution doesn't support -- keeps working here.
    H_MESH_SETUP_RUN_DIR="$RUN_DIR" "$PYTHON" -c '
import os, sys
sys.path.insert(0, "h-app")
from pathlib import Path
from services.daemons import (
    DaemonError,
    enabled_daemon_modules,
    merged_daemon_env,
    start_daemons,
    stop_disabled_daemons,
)

env = merged_daemon_env(os.environ["TENANT"])
run_dir = Path(os.environ["H_MESH_SETUP_RUN_DIR"])
try:
    enabled = enabled_daemon_modules(env)
    stop_disabled_daemons(run_dir, enabled=enabled, env=env)
    start_daemons(
        python=Path(sys.executable), run_dir=run_dir, env=env,
        daemon_modules=enabled,
    )
except DaemonError as exc:
    print(f"error: {exc}", file=sys.stderr)
    sys.exit(1)
' || exit 1

    echo
    echo "✓ Daemons are healthy."
    echo

    # 7. Hire any agent from the wizard's roster that isn't already running.
    # Only runs at all if a roster was ever persisted -- a flags-only host
    # that never used the wizard keeps today's behavior: hire manually.
    #
    # ⚠ HIRE_HAD_ERROR/HIRE_ERROR_SUMMARY, checked after this whole section
    # (including the no-roster branch below and the "attach to tmux" lines)
    # -- an honest per-agent dispatch is worthless if the script's own exit
    # code still says success. Reviewer FAILED an earlier version of this
    # branch for exactly that: every "•" line below could say "hire setup
    # error" or "hire failed" and the script still exited 0, so an
    # unattended caller (CI, an installer) saw a clean setup while a
    # requested roster hire was never admitted. A proven rejection (exit 1)
    # counts as an error here too, not just an unenumerated exit -- the
    # operator asked for a roster and did not get it, and that must be
    # detectable without parsing stderr (architect's explicit call: prefer
    # a human occasionally re-running a setup that mostly worked over CI
    # recording a partial roster as success).
    HIRE_HAD_ERROR=0
    HIRE_ERROR_SUMMARY=()
    ROSTER_CSV="$("$PYTHON" -m services.tenant_config get "$TENANT" AGENTS "")"
    LEAD_FOR_HIRE="$("$PYTHON" -m services.tenant_config get "$TENANT" OFFICE_LEAD "")"
    if [ -n "$ROSTER_CSV" ]; then
        echo "Hiring agents from the roster (skipping any already running)..."
        IFS=',' read -r -a ROSTER <<< "$ROSTER_CSV"
        HIRE_ORDER=()
        if [ -n "$LEAD_FOR_HIRE" ]; then
            for a in "${ROSTER[@]}"; do
                if [ "$a" = "$LEAD_FOR_HIRE" ]; then
                    HIRE_ORDER+=("$a")
                    break
                fi
            done
        fi
        for a in "${ROSTER[@]}"; do
            [ -n "$a" ] || continue
            if [ -n "$LEAD_FOR_HIRE" ] && [ "$a" = "$LEAD_FOR_HIRE" ]; then
                continue
            fi
            HIRE_ORDER+=("$a")
        done
        for a in "${HIRE_ORDER[@]}"; do
            [ -n "$a" ] || continue
            ALREADY="$(AGENT_NAME=host POD="$POD" TENANT="$TENANT" REDIS_URL="$REDIS_URL" "$PYTHON" -c '
import sys
sys.path.insert(0, "h-app")
import os, redis
from core.registry import COLLEAGUE_PORT_TYPES, port_type
r = redis.Redis.from_url(os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0"))
pt = port_type(r, pod=os.environ["POD"], tenant=os.environ["TENANT"], agent=sys.argv[1])
print("1" if pt in COLLEAGUE_PORT_TYPES else "0")
' "$a")"
            if [ "$ALREADY" = "1" ]; then
                echo "  • $a: already running"
                continue
            fi
            CLI_FOR_A="$("$PYTHON" -m services.tenant_config get "$TENANT" DEFAULT_CLI claude)"
            for pair in ${CLI_MAP_EXISTING//,/ }; do [ "${pair%%=*}" = "$a" ] && CLI_FOR_A="${pair#*=}"; done
            PROF_FOR_A="$("$PYTHON" -m services.tenant_config get "$TENANT" DEFAULT_ACCOUNT default)"
            for pair in ${PROFILE_MAP_EXISTING//,/ }; do [ "${pair%%=*}" = "$a" ] && PROF_FOR_A="${pair#*=}"; done
            EP_FOR_A=""
            for pair in ${PROVIDER_MAP_EXISTING//,/ }; do [ "${pair%%=*}" = "$a" ] && EP_FOR_A="${pair#*=}"; done
            PORT_FOR_A="$("$PYTHON" -m services.tenant_config get "$TENANT" DEFAULT_PORT tmux)"
            for pair in ${PORT_MAP_EXISTING//,/ }; do [ "${pair%%=*}" = "$a" ] && PORT_FOR_A="${pair#*=}"; done
            MODEL_FOR_A="${DEFAULT_MODEL:-}"
            for pair in ${AGENT_MODELS//,/ }; do [ "${pair%%=*}" = "$a" ] && MODEL_FOR_A="${pair#*=}"; done
            EFFORT_FOR_A="$("$PYTHON" -m services.tenant_config get "$TENANT" DEFAULT_EFFORT "")"
            for pair in ${EFFORT_MAP_EXISTING//,/ }; do [ "${pair%%=*}" = "$a" ] && EFFORT_FOR_A="${pair#*=}"; done

            # ⚠ --wait, not a bare exit-code check -- hire's own exit 0
            # without it only proves the StartAgent envelope was durably
            # enqueued (ADMITTED), not that the agent actually registered
            # (CREATED). Printing "hired" off that alone told an operator
            # their office came up when it knew only that a request was
            # accepted -- a real incident, in this exact summary.
            #
            # ⚠ --wait can only prove a real rejection (exit 1) or time out
            # (exit 2) -- it cannot currently prove success, for a brand-new
            # agent or a re-hire of an existing one alike (see
            # modules/office/cli.py's own --wait help text for why: no
            # signal anywhere ties a *successful* StartAgent back to the
            # specific request that caused it, so confirming one would risk
            # the exact same lie this fixed -- ticket ff53e7e9 tracks the
            # real fix).
            #
            # ⚠ Every status handled EXPLICITLY, none folded into a soft
            # "probably fine" default -- reviewer FAILED an earlier version
            # of this block for exactly that: `if status==1 then failed
            # else requested` treated any OTHER exit (a parse failure, a
            # launcher error, a signal death, an exit code this script has
            # never seen) as if the request had at least been sent, which
            # is the same false-positive shape this whole branch exists to
            # remove, rebuilt one layer out in the wrapper that reads the
            # CLI's own honest exit code. An unenumerated status means "I
            # do not know what happened", never "probably fine".
            #
            # ⚠ office hire's own argument-parse failures (bad --cli, missing
            # agent, ...) exit 3, deliberately distinct from 1/2 above so
            # they land here rather than being misread as "requested" --
            # exit 2 already means "sent, unconfirmed", and a parse failure
            # never reaches send() at all. See modules/office/cli.py's
            # _HIRE_USAGE_ERROR_EXIT.
            HIRE_ARGS=("$a" --cli "$CLI_FOR_A" --wait)
            [ "$PROF_FOR_A" != "default" ] && HIRE_ARGS+=(--profile "$PROF_FOR_A")
            [ -n "$EP_FOR_A" ] && HIRE_ARGS+=(--provider "$EP_FOR_A")
            # ⚠ --model/--effort are headless/openshell-only: `office hire`
            # rejects them on a tmux hire (a tmux agent's model comes from
            # the reconciler's own DEFAULT_MODEL/AGENT_MODELS env instead).
            # A local provider's model wins over a vendor model, so --model
            # is withheld whenever a provider is set.
            if [ "$PORT_FOR_A" != "tmux" ]; then
                HIRE_ARGS+=(--port "$PORT_FOR_A")
            fi
            if [ "$PORT_FOR_A" = "headless" ] || [ "$PORT_FOR_A" = "openshell" ]; then
                [ -n "$MODEL_FOR_A" ] && [ -z "$EP_FOR_A" ] && HIRE_ARGS+=(--model "$MODEL_FOR_A")
                [ -n "$EFFORT_FOR_A" ] && HIRE_ARGS+=(--effort "$EFFORT_FOR_A")
            fi
            PORT_NOTE=""
            [ "$PORT_FOR_A" != "tmux" ] && PORT_NOTE=", port=$PORT_FOR_A"
            HIRE_OUTPUT="$(AGENT_NAME=host POD="$POD" TENANT="$TENANT" REDIS_URL="$REDIS_URL" \
                "$PYTHON" -m modules.office.cli hire "${HIRE_ARGS[@]}" 2>&1)"
            HIRE_STATUS=$?
            if [ "$HIRE_STATUS" -eq 1 ]; then
                echo "  • $a: hire failed -- $HIRE_OUTPUT" >&2
                HIRE_HAD_ERROR=1
                HIRE_ERROR_SUMMARY+=("$a: hire failed (rejected -- see the line above for detail)")
            elif [ "$HIRE_STATUS" -eq 2 ]; then
                echo "  • $a: requested ($CLI_FOR_A${PORT_NOTE}${PROF_FOR_A:+, account=$PROF_FOR_A}${EP_FOR_A:+, provider=$EP_FOR_A}) -- no rejection seen; run 'office status' if you want to confirm it came up"
            elif [ "$HIRE_STATUS" -eq 0 ]; then
                # Not currently reachable via --wait (see modules/office/
                # cli.py's own contract) -- kept as its own explicit case,
                # not folded into the error branch below, so a future
                # attributable-success signal can land here without this
                # dispatch silently mis-routing it.
                echo "  • $a: hired ($CLI_FOR_A${PORT_NOTE}${PROF_FOR_A:+, account=$PROF_FOR_A}${EP_FOR_A:+, provider=$EP_FOR_A})"
            else
                echo "  • $a: hire setup error (unexpected exit $HIRE_STATUS, not admitted or rejected -- treat as not sent) -- $HIRE_OUTPUT" >&2
                HIRE_HAD_ERROR=1
                HIRE_ERROR_SUMMARY+=("$a: hire setup error (unexpected exit $HIRE_STATUS -- see the line above for detail)")
            fi
        done
        echo
    else
        echo "To hire an initial agent (as host):"
        echo "  export AGENT_NAME=host POD=$POD TENANT=$TENANT"
        echo "  $PYTHON -m modules.office.cli hire <agent-name>"
        echo
    fi

    echo "To attach to the tmux session:"
    echo "  TMUX_TMPDIR=$TMUX_TMPDIR tmux attach -t $TMUX_SESSION"

    # ⚠ Checked last, after every summary and instruction above has already
    # printed -- the roster loop never aborts early on an individual
    # failure (a later agent's hire is still attempted), but the script's
    # OWN exit code must not say success when the roster it was asked to
    # produce is incomplete. See the HIRE_HAD_ERROR comment above the
    # roster loop for why both a proven rejection and an unenumerated exit
    # count here.
    if [ "$HIRE_HAD_ERROR" -eq 1 ]; then
        echo >&2
        echo "One or more roster hires did not succeed:" >&2
        for line in "${HIRE_ERROR_SUMMARY[@]}"; do
            echo "  • $line" >&2
        done
        echo "Re-run setup.sh, or hire the missing agent(s) manually, once you've resolved the cause above." >&2
        exit 1
    fi
fi
