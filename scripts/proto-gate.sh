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

if diff -ru "${generated}" "${GEN_DIR}" >/dev/null 2>&1; then
  echo "proto-gate: ${GEN_DIR} matches ${PROTO_DIR}/."
  exit 0
fi

if [[ "${MODE}" == "check" ]]; then
  echo "proto-gate: FAIL — generated bindings are stale relative to proto sources." >&2
  diff -ru "${generated}" "${GEN_DIR}" >&2 || true
  echo "proto-gate: run 'make proto' and commit ${GEN_DIR}/." >&2
  exit 1
fi

echo "proto-gate: regenerating stale bindings (make proto)..."
make proto >/dev/null
git add -- "${GEN_DIR}"

if diff -ru "${generated}" "${GEN_DIR}" >/dev/null 2>&1; then
  echo "proto-gate: regenerated and staged ${GEN_DIR}."
  exit 0
fi

echo "proto-gate: FAIL — bindings still differ from protoc output after 'make proto'." >&2
diff -ru "${generated}" "${GEN_DIR}" >&2 || true
exit 1
