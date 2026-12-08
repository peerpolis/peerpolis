#!/usr/bin/env bash
# Builds the local PeerPolis binaries into bin/ with CGO_ENABLED=0.
#
# Shared by `make bin` and the landing build. Local binaries intentionally
# keep the development version (releaseVersion + "+dev"); only Commit and
# BuildDate are injected here. Release artifacts use scripts/release.sh.
#
# Environment:
#   PEERPOLIS_BIN_DIR   Output directory (default: bin).
#   SOURCE_DATE_EPOCH   Optional reproducible timestamp for BuildDate.
set -euo pipefail

REPO="$(git rev-parse --show-toplevel)"
cd "${REPO}"

COMMANDS=(peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui)
BIN_DIR="${PEERPOLIS_BIN_DIR:-bin}"
mkdir -p "${BIN_DIR}"

go_cache="${GOCACHE:-$(go env GOCACHE 2>/dev/null || true)}"
if [[ -z "${go_cache}" ]] || ! mkdir -p "${go_cache}" 2>/dev/null || [[ ! -w "${go_cache}" ]]; then
  go_cache="${REPO}/.gocache"
  mkdir -p "${go_cache}"
fi
export GOCACHE="${go_cache}"
export CGO_ENABLED=0

format_utc() {
  local epoch="$1"
  if date -u -d "@${epoch}" +%Y-%m-%dT%H:%M:%SZ >/dev/null 2>&1; then
    date -u -d "@${epoch}" +%Y-%m-%dT%H:%M:%SZ
  else
    date -u -r "${epoch}" +%Y-%m-%dT%H:%M:%SZ
  fi
}

COMMIT="$(git rev-parse --short=12 HEAD 2>/dev/null || echo unknown)"
epoch="${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct 2>/dev/null || echo unknown)}"
if [[ "${epoch}" =~ ^[0-9]+$ ]]; then
  BUILD_DATE="$(format_utc "${epoch}" 2>/dev/null || echo unknown)"
else
  BUILD_DATE="unknown"
fi
LDFLAGS="-X github.com/peerpolis/peerpolis/internal/version.Commit=${COMMIT} -X github.com/peerpolis/peerpolis/internal/version.BuildDate=${BUILD_DATE}"

echo "==> go build -trimpath -buildvcs=false -ldflags \"${LDFLAGS}\" -o ${BIN_DIR}/ ./cmd/..."
PKGS=()
for cmd in "${COMMANDS[@]}"; do
  PKGS+=("./cmd/${cmd}")
done
go build -trimpath -buildvcs=false -ldflags "${LDFLAGS}" -o "${BIN_DIR}/" "${PKGS[@]}"
