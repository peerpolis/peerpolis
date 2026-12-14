#!/usr/bin/env bash
# Reports the Go/ccache build caches and flags per-milestone caches that defeat reuse.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GO_CACHE="${GOCACHE:-$(cd "$ROOT/.." && pwd)/.gocache}"
CCACHE_CACHE="${CCACHE_DIR:-$(cd "$ROOT/.." && pwd)/.ccache}"
status() {
  local label="$1" dir="$2"
  if [[ ! -d "$dir" ]]; then
    printf '%-10s %s (missing)\n' "$label" "$dir"
    return
  fi
  local writable="read-only"
  if [[ -w "$dir" ]]; then writable="writable"; fi
  printf '%-10s %s [%s]\n' "$label" "$dir" "$writable"
}
status GOCACHE "$GO_CACHE"
status CCACHE "$CCACHE_CACHE"
if [[ "$GO_CACHE" == *".gocache-"* || "$CCACHE_CACHE" == *".ccache-"* ]]; then
  printf 'cache-status: WARNING: per-milestone cache path detected; use the shared workspace cache for reuse.\n' >&2
fi
if command -v ccache >/dev/null 2>&1; then
  echo '--- ccache stats ---'
  CCACHE_DIR="$CCACHE_CACHE" ccache -s 2>/dev/null | sed -n '1,12p' || true
fi
printf 'cache-status: shared defaults: GOCACHE=%s CCACHE_DIR=%s\n' \
  "$(cd "$ROOT/.." && pwd)/.gocache" "$(cd "$ROOT/.." && pwd)/.ccache"
