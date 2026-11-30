#!/usr/bin/env sh
# Capture a console tab with headless Edge/Chrome:  scripts/screenshot.sh <tab> <out.png> [height]
# Needs the gateway serving the built UI on :8000 (uvicorn gateway.app:app --port 8000).
BROWSER="${BROWSER:-/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe}"
PROF="${TMPDIR:-/tmp}/eventlog-shot-profile"
OUT="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"          # browser needs an absolute path
if command -v cygpath >/dev/null; then PROF="$(cygpath -w "$PROF")"; OUT="$(cygpath -w "$OUT")"; fi
"$BROWSER" --headless=new --disable-gpu --no-first-run --user-data-dir="$PROF" --hide-scrollbars \
  --window-size=1600,"${3:-1250}" --virtual-time-budget=6000 --screenshot="$OUT" "http://localhost:8000/#$1" \
  2>&1 | grep -o "bytes written to file.*"
