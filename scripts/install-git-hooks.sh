#!/usr/bin/env bash
# Installs the versioned Git hooks in .githooks/ for this clone.
#
# Run once per clone: ./scripts/install-git-hooks.sh
set -euo pipefail

REPO="$(git rev-parse --show-toplevel)"
cd "${REPO}"

chmod +x .githooks/* scripts/*.sh 2>/dev/null || true
git config core.hooksPath .githooks

cat <<EOF
Installed versioned Git hooks from ${REPO}/.githooks (core.hooksPath=.githooks):
  pre-commit  -> scripts/branch-guard.sh + scripts/proto-gate.sh --hook
  post-merge  -> scripts/post-commit-build.sh   (landing build)

Artifacts are built at two points only:
  1. Milestone readiness: make verify   (full verification loop + bin/, writes the marker)
  2. Landing: post-merge                (rebuilds bin/ on main after finish)

There is no post-commit build: Git fires post-commit once per replayed commit
during a rebase (and on amend), which multiplies rebuilds for identical content.

Start isolated milestone branches/worktrees with:
  ./scripts/milestone.sh start <id> [slug]   (or: make milestone-start ID=<id>)

Emergency escape hatches (must be reported):
  PEERPOLIS_SKIP_VERIFY_GATE=1 ./scripts/milestone.sh finish <id>   (skip the gate)
  PEERPOLIS_SKIP_POST_COMMIT_BUILD=1 ./scripts/milestone.sh finish <id>   (skip the landing build)
EOF
