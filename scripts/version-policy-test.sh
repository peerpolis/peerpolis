#!/usr/bin/env bash
# Offline checks for scripts/next-version.sh and the pre-1.0 landing policy.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/peerpolis-version-policy.XXXXXX")"
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/scripts"
cp "$ROOT_DIR/scripts/next-version.sh" "$TMP/scripts/"

run_next() {
  local version="$1" part="$2"
  shift 2
  printf '%s\n' "$version" >"$TMP/VERSION"
  ( cd "$TMP" && ./scripts/next-version.sh "$part" "$@" )
}

[[ "$(run_next 0.99.0 minor)" == "0.100.0" ]] || {
  printf 'version-policy-test: FAIL minor bump from 0.99.0\n' >&2; exit 1; }
[[ "$(run_next 0.99.7 patch)" == "0.99.8" ]] || {
  printf 'version-policy-test: FAIL patch bump from 0.99.7\n' >&2; exit 1; }
[[ "$(run_next 0.100.0 minor)" == "0.101.0" ]] || {
  printf 'version-policy-test: FAIL minor bump from 0.100.0\n' >&2; exit 1; }

if run_next 1.0.0 minor >/dev/null 2>&1; then
  printf 'version-policy-test: FAIL derived a version from 1.0.0 without stable stage\n' >&2
  exit 1
fi
[[ "$(PEERPOLIS_RELEASE_STAGE=stable run_next 1.0.0 minor)" == "1.1.0" ]] || {
  printf 'version-policy-test: FAIL stable stage should continue the 1.x minor series\n' >&2; exit 1; }

printf 'version-policy-test: OK\n'
