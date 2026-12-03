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

BIN_DIR="bin"
LOG="${BIN_DIR}/post-commit-build.log"
mkdir -p "${BIN_DIR}"

status=0
{
  echo "post-commit build at $(git rev-parse --short HEAD) ($(git show -s --format=%s HEAD))"
  ./scripts/build-binaries.sh
  echo "post-commit build OK"
} 2>&1 | tee "${LOG}" || status=${PIPESTATUS[0]}

if [[ ${status} -ne 0 ]]; then
  echo "post-commit: BUILD FAILED (log: ${REPO}/${LOG})" >&2
  exit "${status}"
fi

echo "post-commit: fresh binaries in ${REPO}/${BIN_DIR}/ (log: ${REPO}/${LOG})"
