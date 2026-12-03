#!/usr/bin/env bash
# Builds the local PeerPolis binaries into bin/ with CGO_ENABLED=0.
#
# Shared by `make bin` and the post-commit hook. Falls back to a repo-local Go
# build cache when the default GOCACHE is not writable (sandboxes, CI).
#
# Environment:
#   PEERPOLIS_BIN_DIR   Output directory (default: bin).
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

for cmd in "${COMMANDS[@]}"; do
  echo "==> go build -trimpath -buildvcs=false -o ${BIN_DIR}/${cmd} ./cmd/${cmd}"
  go build -trimpath -buildvcs=false -o "${BIN_DIR}/${cmd}" "./cmd/${cmd}"
done
