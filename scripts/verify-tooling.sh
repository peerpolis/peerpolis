#!/usr/bin/env bash
# Fast verification for tooling/docs-only changes: no compilers, no UI tests.
# Used by `make verify-tooling` and by milestone.sh when PEERPOLIS_TOOLING_ONLY=1.
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
for f in scripts/*.sh; do bash -n "$f"; done
./scripts/version-check.sh
./scripts/version-check-test.sh
./scripts/version-policy-test.sh
git diff --check
printf 'verify-tooling: OK\n'
