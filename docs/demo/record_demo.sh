#!/usr/bin/env bash
# Record the h-mesh walkthrough (docs/demo/walkthrough.sh) as a terminal cast,
# a GIF and an MP4, in one command:
#
#   asciinema rec  ->  docs/demo/poc.cast
#   agg            ->  docs/assets/demo.gif
#   ffmpeg         ->  docs/assets/demo.mp4
#
# Run it on a VM that can run `./setup.sh --host` and has the vendor CLIs logged
# in (or set DEMO_PROVIDER to a local provider); the walkthrough is real, so it
# builds a real office (pod/tenant demo/showcase unless DEMO_POD/DEMO_TENANT say
# otherwise). Every DEMO_* setting of walkthrough.sh passes straight through.
#
# Usage: docs/demo/record_demo.sh [--check] [--help]
#   --check   verify asciinema, agg and ffmpeg are installed, then exit (records nothing)
#   --help    this text
#
# Environment:
#   CAST_PATH  (docs/demo/poc.cast)   GIF_PATH  (docs/assets/demo.gif)   MP4_PATH  (docs/assets/demo.mp4)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CAST_PATH="${CAST_PATH:-docs/demo/poc.cast}"
GIF_PATH="${GIF_PATH:-docs/assets/demo.gif}"
MP4_PATH="${MP4_PATH:-docs/assets/demo.mp4}"

usage() { sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d' | sed 's/^# \{0,1\}//'; }

MODE=record
for arg in "$@"; do
    case "$arg" in
        --check) MODE=check ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $arg (try --help)" >&2; exit 2 ;;
    esac
done

missing=0
need() {
    local tool="$1" hint="$2"
    if command -v "$tool" >/dev/null 2>&1; then
        echo "  ✓ $tool"
    else
        echo "  ✗ $tool -- $hint" >&2
        missing=1
    fi
}
echo "Checking recording tools..."
need asciinema "install it: apt install asciinema  (or pipx install asciinema)"
need agg "install it: cargo install --git https://github.com/asciinema/agg  (or a release binary from github.com/asciinema/agg)"
need ffmpeg "install it: apt install ffmpeg"
if [ "$missing" -ne 0 ]; then
    echo "error: install the missing tool(s) above and re-run." >&2
    exit 1
fi
[ "$MODE" = check ] && { echo "All recording tools present."; exit 0; }

cd "$ROOT"
mkdir -p "$(dirname "$CAST_PATH")" "$(dirname "$GIF_PATH")" "$(dirname "$MP4_PATH")"

echo "1/3 recording $CAST_PATH ..."
asciinema rec --overwrite --command "docs/demo/walkthrough.sh" "$CAST_PATH"
echo "2/3 rendering $GIF_PATH ..."
agg "$CAST_PATH" "$GIF_PATH"
echo "3/3 encoding $MP4_PATH ..."
ffmpeg -y -i "$GIF_PATH" -movflags faststart -pix_fmt yuv420p \
    -vf "scale=trunc(iw/2)*2:trunc(ih/2)*2" "$MP4_PATH"
echo "Done: $CAST_PATH, $GIF_PATH, $MP4_PATH"
