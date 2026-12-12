#!/usr/bin/env bash
# Deterministic pre-1.0 version selector.
#
# Usage:
#   scripts/next-version.sh minor   # 0.99.0 -> 0.100.0
#   scripts/next-version.sh patch   # 0.99.0 -> 0.99.1
#
# The project stays on 0.x until a human explicitly declares the release stage
# stable (PEERPOLIS_RELEASE_STAGE=stable). Agents must use this script instead of
# inventing a version; 1.0.0 is a product decision, not a milestone step.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

part="${1:-minor}"
[[ "$part" == "minor" || "$part" == "patch" ]] || {
  printf 'next-version: usage: %s [minor|patch]\n' "$0" >&2
  exit 2
}

[[ -f VERSION ]] || { printf 'next-version: VERSION not found\n' >&2; exit 1; }
current="$(sed -n '1p' VERSION)"
if [[ ! "$current" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  printf 'next-version: VERSION must be bare MAJOR.MINOR.PATCH (got %q)\n' "$current" >&2
  exit 1
fi
IFS=. read -r major minor patch <<<"$current"

if (( major >= 1 )) && [[ "${PEERPOLIS_RELEASE_STAGE:-pre}" != "stable" ]]; then
  printf 'next-version: refusing to derive a version from %s while the release stage is pre-1.0.\n' "$current" >&2
  printf 'next-version: 1.0.0 requires explicit human approval and PEERPOLIS_RELEASE_STAGE=stable.\n' >&2
  exit 1
fi

case "$part" in
  minor) printf '%s.%s.0\n' "$major" "$((minor + 1))" ;;
  patch) printf '%s.%s.%s\n' "$major" "$minor" "$((patch + 1))" ;;
esac
