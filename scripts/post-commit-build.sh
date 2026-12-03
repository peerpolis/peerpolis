#!/usr/bin/env bash
# Post-commit build for the PeerPolis core repository.
#
# Rebuilds every local binary into bin/ after a commit lands, so the newest
# commit is always directly testable without a manual build step. The build
# stays zero-CGo and writes a log to bin/post-commit-build.log.
#
# Environment:
#   PEERPOLIS_SKIP_POST_COMMIT_BUILD=1   Skip the build (emergency only).
set -euo pipefail

REPO="$(git rev-parse --show-toplevel)"
cd "${REPO}"

if [[ "${PEERPOLIS_SKIP_POST_COMMIT_BUILD:-0}" == "1" ]]; then
  echo "post-commit: build skipped (PEERPOLIS_SKIP_POST_COMMIT_BUILD=1)."
  exit 0
fi

COMMANDS=(peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui)
BIN_DIR="bin"
LOG="${BIN_DIR}/post-commit-build.log"
mkdir -p "${BIN_DIR}"

# Go's build cache normally lives outside the repository. Fall back to a
# repo-local cache when it is not writable (read-only sandboxes, CI, etc.).
go_cache="${GOCACHE:-$(go env GOCACHE 2>/dev/null || true)}"
if [[ -z "${go_cache}" ]] || ! mkdir -p "${go_cache}" 2>/dev/null || [[ ! -w "${go_cache}" ]]; then
  go_cache="${REPO}/.gocache"
  mkdir -p "${go_cache}"
fi
export GOCACHE="${go_cache}"
export CGO_ENABLED=0

status=0
{
  echo "post-commit build at $(git rev-parse --short HEAD) ($(git show -s --format=%s HEAD))"
  for cmd in "${COMMANDS[@]}"; do
    echo "==> go build -trimpath -buildvcs=false -o ${BIN_DIR}/${cmd} ./cmd/${cmd}"
    go build -trimpath -buildvcs=false -o "${BIN_DIR}/${cmd}" "./cmd/${cmd}"
  done
  echo "post-commit build OK"
} 2>&1 | tee "${LOG}" || status=${PIPESTATUS[0]}

if [[ ${status} -ne 0 ]]; then
  echo "post-commit: BUILD FAILED (log: ${REPO}/${LOG})" >&2
  exit "${status}"
fi

echo "post-commit: fresh binaries in ${REPO}/${BIN_DIR}/ (log: ${REPO}/${LOG})"
