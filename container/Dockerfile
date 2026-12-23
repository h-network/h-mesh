# One image, one way to run h-mesh: this is the only supported deployment
# path for this repo. It builds the same setup.sh a bare-VM install runs --
# nothing here reimplements the wizard, the roster, or hire's bookkeeping;
# the container's entrypoint (below) calls setup.sh non-interactively, the
# same way a scripted bare-host install already can.
#
# Base is a plain, unmodified python:3.12-slim-bookworm matched with
# redis:8.2-bookworm (same Debian Bookworm glibc/libssl ABI) so the container
# gets Redis 8.2 (native Vector Sets) without Debian Bookworm's older Redis 7
# apt package. tmux and h-agent are not present on a bare Debian/Ubuntu image
# by default, so this Dockerfile is what setup.sh's own "system dependencies"
# step (redis-server, python3-venv, h-agent) would do on a fresh VM, done once
# at build time instead of on every container start: python:3.12-slim-bookworm's
# stdlib venv module needs no separate python3-venv package (that gap is
# Debian/Ubuntu's system Python, not python.org's own image), h-agent's
# installer is self-contained (own verified fact, not re-checked here), and
# tmux/tini come from apt while redis-server/redis-cli come from redis:8.2-bookworm.
FROM redis:8.2-bookworm AS redis-bin

FROM python:3.12-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1

# ⚠ jq is load-bearing, not a convenience: h-agent's own installer's
# seed_claude_state()/seed_claude_settings() (install.sh) merge their
# defaults into an already-existing ~/.claude.json/settings.json with jq --
# and one already exists by the time they run, because install_claude()
# itself invokes `claude --version` moments earlier to verify the install,
# which is enough for the CLI to write a bare .claude.json with no
# `hasCompletedOnboarding` key. Without jq, seed_claude_state() takes its
# "preserve existing, warn, do nothing" branch instead of merging --
# silently, printed only as a build-log warning easy to miss (measured:
# this is exactly what happened here) -- and hasCompletedOnboarding never
# gets set, so claude's full first-run tour (theme picker, then a demo
# screen, then account selection) shows on every agent's very first
# launch instead of being skipped.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        tmux tini curl ca-certificates git procps jq qrencode \
    && rm -rf /var/lib/apt/lists/*

COPY --from=redis-bin /usr/local/bin/redis-server /usr/local/bin/redis-cli /usr/local/bin/
RUN redis-server --version | grep -Eq 'v=8\.' \
    && redis-cli --version | grep -Eq '8\.' \
    && ! ldd /usr/local/bin/redis-server /usr/local/bin/redis-cli | grep -q 'not found'

# Agent CLIs (h-agent, claude, codex, agy) run unattended, as a real,
# unprivileged user -- not root. /workdir is where get_workdir_root()
# (h-app/lib/paths.py) already looks first for a container's agent
# workdirs; creating it here is what makes that branch the one taken
# instead of falling back to ~/h-mesh.
# /home/ubuntu/.h-mesh is where compose.yaml's named volume mounts (Redis's
# AOF, persisted tenant config, daemon logs/pidfiles) -- pre-created here,
# owned by ubuntu, so a fresh named volume's first-mount copy (Docker seeds
# a new volume from whatever already exists at the mountpoint, ownership
# included) lands writable by the user that actually runs the container,
# not root.
RUN useradd --create-home --shell /bin/bash ubuntu \
    && mkdir -p /app /opt/h-mesh /workdir /home/ubuntu/.h-mesh /home/ubuntu/.config/h-agent \
    && chmod 0700 /home/ubuntu/.config/h-agent \
    && chown -R ubuntu:ubuntu /app /opt/h-mesh /workdir /home/ubuntu

COPY --chmod=0755 container/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh

WORKDIR /app
USER ubuntu
ENV HOME=/home/ubuntu \
    VIRTUAL_ENV=/opt/h-mesh \
    PATH="/opt/h-mesh/bin:/home/ubuntu/.local/bin:${PATH}"

COPY --chown=ubuntu:ubuntu pyproject.toml README.md LICENSE setup.sh ./
COPY --chown=ubuntu:ubuntu assets/ ./assets/
COPY --chown=ubuntu:ubuntu h-app/ ./h-app/

RUN chmod -R u+rwX,go+rX /app \
    && chmod 0755 /app/setup.sh \
    && python3 -m venv "$VIRTUAL_ENV" \
    && "$VIRTUAL_ENV/bin/pip" install --no-cache-dir --upgrade pip \
    && "$VIRTUAL_ENV/bin/pip" install --no-cache-dir -e '.[memory]'

# h-agent's own installer (setup.sh's step 0 runs the identical command on a
# bare host that's missing it -- see H_AGENT_INSTALL_URL there). Baked in at
# build time so a container never needs outbound network just to boot, and
# so `--skip-deps` at runtime (the entrypoint always passes it) is honest --
# every dependency setup.sh would otherwise check for is already here.
#
# ⚠ --ipv4, via .curlrc rather than a flag on this line alone: the installer
# makes its own further curl calls internally (fetching seedProfile,
# setupConfigDir, and the claude/codex/agy installers themselves), each a
# fresh curl invocation this Dockerfile doesn't control directly. Measured
# on a builder whose network resolves raw.githubusercontent.com (and other
# hosts) to AAAA-only with no working IPv6 route: every such request failed
# fast with curl's own exit 22, indistinguishable from a real 404 without
# `-v`. `.curlrc` is the one place a default reaches every curl invocation
# a downstream script makes, not just this file's own. A builder with
# working IPv6 is unaffected -- this only removes a route that would have
# failed anyway.
RUN printf -- '--ipv4\n' > "$HOME/.curlrc"

# Bake and SHA-256 verify the pinned all-MiniLM-L6-v2 ONNX embedding model at
# image build time so runtime vector memory never requires outbound network
# access or downloads unverified model weights.
ENV H_MESH_MEMORY_MODEL_DIR=/opt/h-mesh/models/all-MiniLM-L6-v2
RUN set -eu; \
    base="https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/1110a243fdf4706b3f48f1d95db1a4f5529b4d41"; \
    mkdir -p "$H_MESH_MEMORY_MODEL_DIR"; \
    (curl -fsSL --globoff --url "$base/onnx/model.onnx" -o "$H_MESH_MEMORY_MODEL_DIR/model.onnx" \
        || curl -fsSL --globoff --url "$base/onnx/model.onnx" -o "$H_MESH_MEMORY_MODEL_DIR/model.onnx"); \
    (curl -fsSL --globoff --url "$base/tokenizer.json" -o "$H_MESH_MEMORY_MODEL_DIR/tokenizer.json" \
        || curl -fsSL --globoff --url "$base/tokenizer.json" -o "$H_MESH_MEMORY_MODEL_DIR/tokenizer.json"); \
    printf '%s  %s\n%s  %s\n' \
        '6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452' "$H_MESH_MEMORY_MODEL_DIR/model.onnx" \
        'be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037' "$H_MESH_MEMORY_MODEL_DIR/tokenizer.json" \
        | sha256sum -c -; \
    chmod 0755 "$H_MESH_MEMORY_MODEL_DIR"; \
    chmod 0644 "$H_MESH_MEMORY_MODEL_DIR/model.onnx" "$H_MESH_MEMORY_MODEL_DIR/tokenizer.json"

# Downloaded to a file and executed as a second step, not `curl | bash` --
# a transient failure mid-stream then reads as this installer's own exit
# status instead of a truncated pipe, and the download itself is retried
# independently of execution, same as setup.sh's own h-agent install step
# (see its comment there) and for the same reason.
#
# ⚠ NOT named H_AGENT_INSTALL_URL as a build ARG here, deliberately --
# install.sh itself reads an environment variable of exactly that name as
# an override for where it fetches the h-agent BINARY from (default
# .../h-app/h-agent), completely unrelated to where THIS Dockerfile fetches
# the installer SCRIPT from. A Dockerfile ARG is injected into every RUN
# instruction's shell environment, so reusing that name here silently fed
# this file's own installer-script URL into the script's binary-download
# path instead, breaking every download after the first (each derived by
# string-stripping the intended h-agent URL -- see install.sh's own
# `base_download_url=${url%/h-agent}`) with a same-shaped but wrong path,
# 404ing downstream. Measured directly: renaming this one variable, with no
# other change, is what fixed it -- distinguish that from a slow/flaky
# network, which this was never actually about.
ARG H_AGENT_VERSION=main
ARG H_AGENT_INSTALLER_URL=
RUN url="${H_AGENT_INSTALLER_URL:-https://raw.githubusercontent.com/h-network/h-agent/${H_AGENT_VERSION}/install.sh}" \
    && case "$url" in \
        http://*|https://*) ;; \
        *) echo "error: invalid h-agent installer URL: $url" >&2; exit 1 ;; \
    esac \
    && case "$url" in \
        *[[:space:]]*) echo "error: installer URL must not contain whitespace" >&2; exit 1 ;; \
    esac \
    && (curl -fsSL --globoff --url "$url" -o /tmp/h-agent-install.sh \
        || curl -fsSL --globoff --url "$url" -o /tmp/h-agent-install.sh)
RUN H_AGENT_VERSION="$H_AGENT_VERSION" H_AGENT_INSTALL_UI=0 bash /tmp/h-agent-install.sh && rm -f /tmp/h-agent-install.sh && command -v h-agent

# ⚠ modules/tmux/ops.py's _seed_profile_dirs says outright: "Unprofiled
# agents need nothing -- they read ~/.claude directly, which the image
# already ships populated." True of the base image this codebase otherwise
# assumes, false of h-agent's installer alone: its own seed_claude_settings
# covers permission/telemetry/notification defaults but never sets a
# `theme`, and claude stops on the interactive colour-scheme picker on its
# very first launch without one -- measured live, an agent otherwise fully
# credentialed and trusted sat there unreachable. seedProfile (used for
# profiled accounts) copies settings.json from this same live dir at hire
# time, so seeding it once here covers both the default and every profiled
# account. `dark` matches the picker's own highlighted default.
RUN python3 -c "$(printf '%s\n' \
'import json, os, stat, tempfile' \
'from pathlib import Path' \
'home = Path(os.environ["HOME"])' \
'priv = home / ".config" / "h-agent" / "accounts" / "claude" / "default" / "settings.json"' \
'legacy = home / ".claude" / "settings.json"' \
'def no_symlink(p):' \
'    cur = Path(p.anchor) if p.anchor else Path(".")' \
'    for part in p.parts:' \
'        if part == p.anchor:' \
'            continue' \
'        cur = cur / part' \
'        if cur.is_symlink():' \
'            return False' \
'    return True' \
'if os.path.lexists(priv):' \
'    if not no_symlink(priv) or not priv.is_file():' \
'        raise SystemExit(f"refusing unsafe private settings path: {priv}")' \
'    path = priv' \
'elif os.path.lexists(legacy):' \
'    if not no_symlink(legacy) or not legacy.is_file():' \
'        raise SystemExit(f"refusing unsafe legacy settings path: {legacy}")' \
'    path = legacy' \
'elif priv.parent.is_dir() and no_symlink(priv.parent):' \
'    path = priv' \
'else:' \
'    if not no_symlink(legacy):' \
'        raise SystemExit(f"refusing unsafe legacy settings path: {legacy}")' \
'    path = legacy' \
'mode = stat.S_IMODE(path.stat().st_mode) if path.exists() else (0o600 if path == priv else 0o644)' \
'data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}' \
'data.setdefault("theme", "dark")' \
'path.parent.mkdir(parents=True, exist_ok=True)' \
'fd, tmp = tempfile.mkstemp(prefix=".settings.json.", suffix=".tmp", dir=str(path.parent))' \
'try:' \
'    with os.fdopen(fd, "w", encoding="utf-8") as f:' \
'        os.fchmod(f.fileno(), mode)' \
'        json.dump(data, f, indent=2)' \
'        f.write("\n")' \
'    os.replace(tmp, path)' \
'except BaseException:' \
'    try:' \
'        os.unlink(tmp)' \
'    except OSError:' \
'        pass' \
'    raise')"

# The doors bind every interface *inside* the container; a compose/`docker
# run -p` mapping is the deliberate act that decides what actually leaves
# the machine, the same way a host's firewall would. 127.0.0.1 (the
# process-level default -- modules/api/server.py, modules/session/app.py)
# is unreachable from outside this network namespace regardless of any
# port mapping, so a container that never overrides it can publish nothing
# no matter what compose.yaml says. Both doors already refuse to start
# non-loopback without a token (same files) -- that check is what makes
# API_TOKEN mandatory once the api/session daemons are actually enabled,
# not this line.
ENV API_BIND=0.0.0.0 \
    SESSION_BIND=0.0.0.0

EXPOSE 8080 8081

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/entrypoint.sh"]
