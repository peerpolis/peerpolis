#!/usr/bin/env bash
# Landing build for the PeerPolis core repository.
#
# Runs from the `post-merge` hook after a fast-forward milestone landing onto
# `main` (scripts/milestone.sh finish) and rebuilds every local binary into
# bin/, so the checkout that keeps the artifacts always matches the landed
# commit. The build stays zero-CGo and writes bin/post-commit-build.log.
#
# There is deliberately no per-commit build: `git rebase` fires `post-commit`
# once per replayed commit and `git commit --amend` fires it too, so a
# per-commit build multiplies rebuilds for content that is already identical.
# Verification builds happen on demand via `make verify`.
#
# Environment:
#   PEERPOLIS_SKIP_POST_COMMIT_BUILD=1   Skip the landing build (emergency only).
#   PEERPOLIS_TOOLING_ONLY=1             Tooling/docs landing: skip the rebuild
#                                        (override with PEERPOLIS_FORCE_LANDING_BUILD=1).
set -euo pipefail

REPO="$(git rev-parse --show-toplevel)"
cd "${REPO}"

if [[ "${PEERPOLIS_SKIP_POST_COMMIT_BUILD:-0}" == "1" ]]; then
  echo "landing build: skipped (PEERPOLIS_SKIP_POST_COMMIT_BUILD=1)."
  exit 0
fi

# Tooling/docs-only landings do not touch shipped code; rebuild is unnecessary.
if [[ "${PEERPOLIS_TOOLING_ONLY:-0}" == "1" && "${PEERPOLIS_FORCE_LANDING_BUILD:-0}" != "1" ]]; then
  echo "landing build: skipped (tooling-only landing; set PEERPOLIS_FORCE_LANDING_BUILD=1 to force)."
  exit 0
fi

BIN_DIR="bin"
LOG="${BIN_DIR}/post-commit-build.log"
mkdir -p "${BIN_DIR}"

status=0
{
  echo "landing build at $(git rev-parse --short HEAD) ($(git show -s --format=%s HEAD))"
  skip_build=0
  all_bins=1
  for cmd in peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui; do
    if [[ ! -x "${BIN_DIR}/${cmd}" ]]; then
      all_bins=0
      break
    fi
  done
  if [[ "${all_bins}" -eq 1 ]] && git rev-parse -q --verify ORIG_HEAD >/dev/null 2>&1; then
    changed="$(git diff --name-only ORIG_HEAD HEAD 2>/dev/null || true)"
    if [[ -n "${changed}" ]]; then
      needs_bin=0
      while IFS= read -r path; do
        [[ -n "${path}" ]] || continue
        case "${path}" in
          *.md|docs/*|*_test.go|testbed/*|.github/*|scripts/*|packaging/*) ;;
          *)
            needs_bin=1
            break
            ;;
        esac
      done <<< "${changed}"
      if [[ "${needs_bin}" -eq 0 ]]; then
        skip_build=1
      fi
    fi
  fi
  if [[ "${skip_build}" -eq 1 ]]; then
    echo "landing build: skipped binary rebuild (docs/tests/scripts-only diff; existing ${BIN_DIR}/* kept)"
  else
    ./scripts/build-binaries.sh
  fi
  echo "landing build OK"
} 2>&1 | tee "${LOG}" || status=${PIPESTATUS[0]}

if [[ ${status} -ne 0 ]]; then
  echo "landing build: BUILD FAILED (log: ${REPO}/${LOG})" >&2
  exit "${status}"
fi

echo "landing build: fresh binaries in ${REPO}/${BIN_DIR}/ (log: ${REPO}/${LOG})"
