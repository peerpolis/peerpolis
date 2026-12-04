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
  post-commit -> scripts/post-commit-build.sh
  post-merge  -> scripts/post-commit-build.sh

Start isolated milestone branches/worktrees with:
  ./scripts/milestone.sh start <id> [slug]   (or: make milestone-start ID=<id>)

Disable the post-commit/post-merge build temporarily with:
  PEERPOLIS_SKIP_POST_COMMIT_BUILD=1 git commit ...
EOF
