#!/usr/bin/env bash
# Proto gate for the PeerPolis core repository.
#
# Guarantees that the generated Go bindings in pkg/protocol/v1/ are always in
# lockstep with the canonical .proto sources in proto/peerpolis/v1/.
#
# Usage:
#   scripts/proto-gate.sh --check   Verify only; never writes to the tree (CI/agents).
#   scripts/proto-gate.sh --hook    Pre-commit mode: regenerate and stage bindings.
#   scripts/proto-gate.sh           Same as --hook.
#
# The check is hermetic: protoc writes to a temporary directory and the output is
# diffed against the tracked files, so a clean tree is never touched in --check.
set -euo pipefail

MODE="hook"
case "${1:-}" in
  --check) MODE="check" ;;
  --hook)  MODE="hook" ;;
  "")
    ;;
  -h|--help)
    sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
    exit 0
    ;;
  *)
    echo "proto-gate: unknown argument: $1" >&2
    exit 2
    ;;
esac

REPO="$(git rev-parse --show-toplevel)"
cd "${REPO}"

PROTO_DIR="proto"
GEN_DIR="pkg/protocol/v1"
PROTO_FILES=(proto/peerpolis/v1/core.proto proto/peerpolis/v1/api.proto)
MODULE="github.com/peerpolis/peerpolis"

for f in "${PROTO_FILES[@]}"; do
  [[ -f "${f}" ]] || { echo "proto-gate: missing ${f}" >&2; exit 1; }
done

for tool in protoc protoc-gen-go protoc-gen-go-grpc; do
  command -v "${tool}" >/dev/null 2>&1 || {
    echo "proto-gate: ${tool} not found in PATH; install the protoc Go toolchain." >&2
    exit 1
  }
done

tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

protoc -I "${PROTO_DIR}" \
  --go_out="${tmp}" --go_opt=module="${MODULE}" \
  --go-grpc_out="${tmp}" --go-grpc_opt=module="${MODULE}" \
  "${PROTO_FILES[@]}"

generated="${tmp}/pkg/protocol/v1"
[[ -d "${generated}" ]] || { echo "proto-gate: protoc produced no output" >&2; exit 1; }

matches_tree=0
if diff -ru "${generated}" "${GEN_DIR}" >/dev/null 2>&1; then
  matches_tree=1
elif git diff --quiet -- "${PROTO_DIR}/peerpolis/v1" 2>/dev/null \
  && git diff --cached --quiet -- "${PROTO_DIR}/peerpolis/v1" 2>/dev/null \
  && diff -ru -I '^//.*protoc[[:space:]]\+v[0-9]' "${generated}" "${GEN_DIR}" >/dev/null 2>&1; then
  # Ignore patch-level protoc banner comment drift when .proto sources are untouched.
  matches_tree=1
fi

if [[ "${MODE}" == "check" ]]; then
  if [[ ${matches_tree} -eq 1 ]]; then
    echo "proto-gate: ${GEN_DIR} matches ${PROTO_DIR}/."
    exit 0
  fi
  echo "proto-gate: FAIL — generated bindings are stale relative to proto sources." >&2
  diff -ru "${generated}" "${GEN_DIR}" >&2 || true
  echo "proto-gate: run 'make proto' and commit ${GEN_DIR}/." >&2
  exit 1
fi

# A commit must never carry regenerated bindings without their .proto source.
# When the proto tree has unstaged edits and the bindings would have to change,
# stop and ask the author to stage the contract first.
unstaged_proto="$(git diff --name-only -- "${PROTO_DIR}/peerpolis/v1")"
differs_from_index=0
git diff --quiet -- "${GEN_DIR}" || differs_from_index=1
if [[ -n "${unstaged_proto}" ]] \
  && { [[ ${matches_tree} -eq 0 ]] || [[ ${differs_from_index} -eq 1 ]]; }; then
  echo "proto-gate: FAIL — proto sources have unstaged changes:" >&2
  printf '%s\n' "${unstaged_proto}" | sed 's/^/  /' >&2
  echo "proto-gate: stage the contract first (git add ${PROTO_DIR}/peerpolis/v1) and commit again." >&2
  exit 1
fi

if [[ ${matches_tree} -eq 0 ]]; then
  echo "proto-gate: regenerating stale bindings (make proto)..."
  make proto >/dev/null
fi

# Always stage generated output: this also covers the case where the author
# regenerated locally but did not stage the result alongside the proto edit.
git add -- "${GEN_DIR}"

if ! diff -ru "${generated}" "${GEN_DIR}" >/dev/null 2>&1; then
  echo "proto-gate: FAIL — bindings still differ from protoc output after 'make proto'." >&2
  diff -ru "${generated}" "${GEN_DIR}" >&2 || true
  exit 1
fi

if ! git diff --quiet -- "${GEN_DIR}"; then
  echo "proto-gate: FAIL — regenerated bindings still differ from the index after staging." >&2
  exit 1
fi

echo "proto-gate: ${GEN_DIR} matches ${PROTO_DIR}/ and is staged for commit."
