#!/usr/bin/env bash
# Verification marker for the deferred-builds model.
#
# `make verify` runs the full verification loop on the committed tree and then
# records the Git tree object it verified. `scripts/milestone.sh finish` refuses
# to land a branch whose tree has no matching marker.
#
# Usage:
#   scripts/verify-state.sh write [--dir DIR] <artifacts>
#   scripts/verify-state.sh check [--dir DIR]
#   scripts/verify-state.sh show  [--dir DIR]
#
# Marker (single LF-terminated line):
#   tree=<sha1> sha=<sha1> artifacts=<bin|lib+ui> verified_at=<unix-seconds>
#
# `check` compares only `tree=`: a rebase without content changes or a
# message-only amend keeps the marker valid by design, because the verified
# content is identical.
#
# Exit codes: 0 ok, 1 missing/stale/refused, 2 usage.
set -euo pipefail

# Never let an inherited hook environment redirect git away from --dir.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR

MARKER_REL="bin/.verify-state"
ARTIFACTS_ID="bin"
REQUIRED_ARTIFACTS=(bin/peerpolisd bin/peerpolis-cli bin/peerpolis-relay bin/peerpolis-tui)
DIR=""

usage() {
  cat <<'EOF'
Usage:
  scripts/verify-state.sh write [--dir DIR] <artifacts>
  scripts/verify-state.sh check [--dir DIR]
  scripts/verify-state.sh show  [--dir DIR]

  artifacts   bin (core) | lib+ui (music)
  --dir       repository root (default: git rev-parse --show-toplevel)
EOF
}

die_usage() {
  echo "verify-state: $*" >&2
  exit 2
}

die() {
  echo "verify-state: $*" >&2
  exit 1
}

resolve_dir() {
  if [[ -n "${DIR}" ]]; then
    [[ -d "${DIR}" ]] || die "directory not found: ${DIR}"
    DIR="$(cd "${DIR}" && pwd)"
  else
    DIR="$(git rev-parse --show-toplevel 2>/dev/null)" \
      || die "not inside a Git work tree (pass --dir DIR)"
  fi
}

cmd_write() {
  local artifacts="$1"
  [[ "${artifacts}" == "${ARTIFACTS_ID}" ]] \
    || die_usage "unknown artifacts '${artifacts}' (expected '${ARTIFACTS_ID}')"

  if [[ -n "$(git -C "${DIR}" status --porcelain)" ]]; then
    {
      echo "verify-state: tracked tree is dirty; commit first — make verify must run on the committed tree."
      echo "verify-state: if verification regenerated tracked files: commit them and re-run make verify."
    } >&2
    exit 1
  fi

  local artifact
  for artifact in "${REQUIRED_ARTIFACTS[@]}"; do
    if [[ ! -e "${DIR}/${artifact}" ]]; then
      die "missing required artifact: ${artifact} (run: make verify)"
    fi
  done

  local tree sha
  tree="$(git -C "${DIR}" rev-parse 'HEAD^{tree}')"
  sha="$(git -C "${DIR}" rev-parse HEAD)"

  mkdir -p "$(dirname "${DIR}/${MARKER_REL}")"
  printf 'tree=%s sha=%s artifacts=%s verified_at=%s\n' \
    "${tree}" "${sha}" "${ARTIFACTS_ID}" "$(date +%s)" > "${DIR}/${MARKER_REL}"
  echo "verify-state: wrote ${DIR}/${MARKER_REL} (tree=${tree})"
}

read_marker() {
  local marker="${DIR}/${MARKER_REL}"
  [[ -f "${marker}" ]] || die "missing marker ${marker}; run: make verify"
  MARKER_LINE="$(<"${marker}")"
  if [[ "${MARKER_LINE}" == *$'\n'* ]] \
    || [[ ! "${MARKER_LINE}" =~ ^tree=([0-9a-f]{40,64})\ sha=([0-9a-f]{40,64})\ artifacts=([a-z+]+)\ verified_at=([0-9]+)$ ]]; then
    die "malformed marker ${marker} (expected: tree=<sha> sha=<sha> artifacts=<id> verified_at=<unix>)"
  fi
  MARKER_TREE="${BASH_REMATCH[1]}"
  MARKER_ARTIFACTS="${BASH_REMATCH[3]}"
  MARKER_VERIFIED_AT="${BASH_REMATCH[4]}"
  if [[ "${MARKER_ARTIFACTS}" != "${ARTIFACTS_ID}" ]]; then
    die "marker ${marker} records artifacts=${MARKER_ARTIFACTS} (expected ${ARTIFACTS_ID})"
  fi
}

cmd_check() {
  read_marker
  local head_tree
  head_tree="$(git -C "${DIR}" rev-parse 'HEAD^{tree}')"
  if [[ "${MARKER_TREE}" != "${head_tree}" ]]; then
    die "stale marker: tree=${MARKER_TREE} but HEAD tree=${head_tree}; re-run make verify on the committed tree"
  fi
  echo "verify-state: ok tree=${MARKER_TREE} verified_at=${MARKER_VERIFIED_AT}"
}

cmd_show() {
  read_marker
  printf '%s\n' "${MARKER_LINE}"
}

main() {
  local cmd="${1:-}"
  if [[ $# -gt 0 ]]; then shift; fi
  [[ -n "${cmd}" ]] || { usage >&2; exit 2; }

  local artifacts=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --dir)
        [[ $# -ge 2 ]] || die_usage "--dir requires a path"
        DIR="$2"
        shift 2
        ;;
      --dir=*)
        DIR="${1#--dir=}"
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      -*)
        die_usage "unknown option: $1"
        ;;
      *)
        [[ "${cmd}" == "write" ]] || die_usage "unexpected argument: $1"
        [[ -z "${artifacts}" ]] || die_usage "unexpected argument: $1"
        artifacts="$1"
        shift
        ;;
    esac
  done

  resolve_dir

  case "${cmd}" in
    write)
      [[ -n "${artifacts}" ]] || die_usage "write requires <artifacts>"
      cmd_write "${artifacts}"
      ;;
    check) cmd_check ;;
    show)  cmd_show ;;
    *)     die_usage "unknown command '${cmd}' (expected: write, check, show)" ;;
  esac
}

main "$@"
