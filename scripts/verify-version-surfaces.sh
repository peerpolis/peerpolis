#!/usr/bin/env bash
# Verify that all four local binaries report the same development version.
#
# Usage:
#   scripts/verify-version-surfaces.sh
#   scripts/verify-version-surfaces.sh --bin-dir bin --no-build
#   scripts/verify-version-surfaces.sh --bin-dir /tmp/fake-bin --no-build
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

BIN_DIR=""
NO_BUILD=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --bin-dir)
      [[ $# -ge 2 ]] || { echo "verify-version-surfaces: --bin-dir requires a value" >&2; exit 2; }
      BIN_DIR="$2"
      shift 2
      ;;
    --no-build)
      NO_BUILD=1
      shift
      ;;
    -h|--help)
      sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "verify-version-surfaces: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

TMP_BIN=""
cleanup() {
  if [[ -n "$TMP_BIN" ]]; then
    rm -rf "$TMP_BIN"
  fi
}
trap cleanup EXIT

if [[ -z "$BIN_DIR" ]]; then
  BIN_DIR="$ROOT_DIR/bin"
fi

if [[ "$NO_BUILD" -eq 0 ]]; then
  TMP_BIN="$(mktemp -d "${TMPDIR:-/tmp}/peerpolis-surfaces.XXXXXX")"
  BIN_DIR="$TMP_BIN"
  PEERPOLIS_BIN_DIR="$BIN_DIR" ./scripts/build-binaries.sh
fi

VERSION_VALUE="$(cat VERSION)"
EXPECTED="${VERSION_VALUE}+dev"
COMMANDS=(peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui)
SURFACE_RE='^\(commit [0-9a-f]{7,40}, built [0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z\)$'

for cmd in "${COMMANDS[@]}"; do
  binary="${BIN_DIR}/${cmd}"
  if [[ ! -x "$binary" ]]; then
    echo "verify-version-surfaces: ERROR: missing executable ${binary}" >&2
    exit 1
  fi
  output="$("$binary" --version 2>&1)" || {
    echo "verify-version-surfaces: ERROR: ${cmd} --version failed" >&2
    exit 1
  }
  read -r got_name got_version got_rest <<<"$output"
  if [[ "$got_name" != "$cmd" ]]; then
    echo "verify-version-surfaces: ERROR: ${cmd} printed command name '${got_name}'" >&2
    exit 1
  fi
  if [[ "$got_version" != "$EXPECTED" ]]; then
    echo "verify-version-surfaces: ERROR: ${cmd} reports '${got_version}', want '${EXPECTED}'" >&2
    exit 1
  fi
  if [[ ! "$got_rest" =~ $SURFACE_RE ]]; then
    echo "verify-version-surfaces: ERROR: ${cmd} has malformed provenance '${got_rest}'" >&2
    exit 1
  fi
done

cli_version="$("$BIN_DIR/peerpolis-cli" --version 2>&1)"
cli_version_subcommand="$("$BIN_DIR/peerpolis-cli" version 2>&1)"
if [[ "$cli_version" != "$cli_version_subcommand" ]]; then
  echo "verify-version-surfaces: ERROR: peerpolis-cli --version and version disagree" >&2
  exit 1
fi

echo "verify-version-surfaces: OK (${EXPECTED} on all four binaries)"
