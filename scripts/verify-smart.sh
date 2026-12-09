#!/usr/bin/env bash
# Smart diff-aware verification runner for the peerpolis repository.
#
# Classifies changes between merge-base(HEAD, main) and HEAD (or runs full
# verification when VERIFY_FULL=1, CI=true, or core build/proto files changed)
# so milestone verification skips unaffected test suites while preserving build
# integrity and go test caching.
#
# Usage:
#   scripts/verify-smart.sh [--explain]
#
# Environment:
#   VERIFY_FULL=1       Force complete uncached check + binary build.
#   VERIFY_BASE=<ref>   Override diff base (default: merge-base with main).
set -euo pipefail

EXPLAIN=0
if [[ "${1:-}" == "--explain" ]]; then
  EXPLAIN=1
fi

REPO="$(git rev-parse --show-toplevel)"
cd "${REPO}"

REQUIRED_BINS=(bin/peerpolisd bin/peerpolis-cli bin/peerpolis-relay bin/peerpolis-tui)

bins_present() {
  local b
  for b in "${REQUIRED_BINS[@]}"; do
    [[ -x "${REPO}/${b}" ]] || return 1
  done
  return 0
}

ensure_bins() {
  if ! bins_present; then
    make bin
  fi
}

run_full() {
  if [[ "${EXPLAIN}" -eq 1 ]]; then
    echo "mode=full"
    return 0
  fi
  echo "==> verify-smart: full verification"
  make check bin
}

resolve_base() {
  if [[ -n "${VERIFY_BASE:-}" ]]; then
    git rev-parse --verify "${VERIFY_BASE}" 2>/dev/null || true
    return 0
  fi
  local head_sha
  head_sha="$(git rev-parse HEAD 2>/dev/null || true)"
  local main_sha
  main_sha="$(git rev-parse --verify main 2>/dev/null || true)"
  if [[ -n "${main_sha}" && "${main_sha}" != "${head_sha}" ]]; then
    git merge-base HEAD main 2>/dev/null || true
    return 0
  fi
  git rev-parse --verify HEAD~1 2>/dev/null || true
}

if [[ "${VERIFY_FULL:-0}" == "1" || "${CI:-}" == "true" ]]; then
  run_full
  exit 0
fi

BASE="$(resolve_base)"
if [[ -z "${BASE}" ]]; then
  run_full
  exit 0
fi

CHANGED="$(git diff --name-only "${BASE}..HEAD" 2>/dev/null || true)"
if [[ -z "${CHANGED}" ]]; then
  if [[ "${EXPLAIN}" -eq 1 ]]; then
    echo "mode=docs"
    exit 0
  fi
  echo "==> verify-smart: empty diff vs ${BASE:0:12}; verifying metadata + artifacts"
  ./scripts/proto-gate.sh --check
  ./scripts/version-check.sh
  ensure_bins
  exit 0
fi

has_full_trigger=0
has_code_or_test=0
has_non_doc=0
has_non_version=0
has_proto_trigger=0
changed_dirs=()
closure_dirs=()

while IFS= read -r path; do
  [[ -n "${path}" ]] || continue
  case "${path}" in
    Makefile|go.mod|go.sum|scripts/verify*|scripts/proto-gate.sh|scripts/build-binaries.sh|scripts/post-commit-build.sh)
      has_full_trigger=1
      has_non_doc=1
      has_non_version=1
      ;;
    proto/*)
      has_non_doc=1
      has_non_version=1
      has_code_or_test=1
      has_proto_trigger=1
      closure_dirs+=("pkg/protocol/v1")
      ;;
    pkg/protocol/v1/*)
      has_non_doc=1
      has_non_version=1
      has_code_or_test=1
      has_proto_trigger=1
      closure_dirs+=("pkg/protocol/v1")
      ;;
    *.md|docs/*)
      ;;
    VERSION|CHANGELOG.md|RELEASING.md|internal/version/version_gen.go|packaging/*)
      has_non_doc=1
      ;;
    scripts/*|.github/*)
      has_non_doc=1
      has_non_version=1
      ;;
    *.go|*)
      has_non_doc=1
      has_non_version=1
      has_code_or_test=1
      dir="$(dirname "${path}")"
      changed_dirs+=("${dir}")
      closure_dirs+=("${dir}")
      ;;
  esac
done <<< "${CHANGED}"

if [[ "${has_full_trigger}" -eq 1 ]]; then
  run_full
  exit 0
fi

if [[ "${has_non_doc}" -eq 0 ]]; then
  if [[ "${EXPLAIN}" -eq 1 ]]; then
    echo "mode=docs"
    exit 0
  fi
  echo "==> verify-smart: docs-only diff; running proto-check + version-check"
  ./scripts/proto-gate.sh --check
  ./scripts/version-check.sh
  ensure_bins
  exit 0
fi

if [[ "${has_non_version}" -eq 0 ]]; then
  if [[ "${EXPLAIN}" -eq 1 ]]; then
    echo "mode=version"
    exit 0
  fi
  echo "==> verify-smart: version/packaging-only diff"
  ./scripts/proto-gate.sh --check
  ./scripts/version-check.sh
  ./scripts/version-check-test.sh
  CGO_ENABLED=0 go run ./internal/version/versiongen
  git diff --exit-code -- internal/version/version_gen.go
  make bin
  ./scripts/verify-version-surfaces.sh --bin-dir bin --no-build
  exit 0
fi

if [[ "${has_code_or_test}" -eq 0 ]]; then
  # Only scripts/CI workflows changed.
  if [[ "${EXPLAIN}" -eq 1 ]]; then
    echo "mode=scripts"
    exit 0
  fi
  echo "==> verify-smart: tooling/CI script diff; running workflow-test + checks"
  ./scripts/proto-gate.sh --check
  ./scripts/version-check.sh
  ./scripts/milestone-workflow-test.sh
  ensure_bins
  exit 0
fi

# Resolve nearest ancestor directory containing *.go files so changes in embedded
# subdirectories (e.g. internal/storage/migrations/*.sql) map to their Go package.
resolve_go_pkg_dir() {
  local d="$1"
  while [[ "${d}" != "." && "${d}" != "/" ]]; do
    if compgen -G "${REPO}/${d}/*.go" >/dev/null 2>&1; then
      printf '%s\n' "${d}"
      return 0
    fi
    d="$(dirname "${d}")"
  done
  if compgen -G "${REPO}/*.go" >/dev/null 2>&1; then
    printf '.\n'
    return 0
  fi
  return 1
}

# Compute directly changed Go packages and affected closure:
# - library closure: transitive over normal Imports only
# - test closure: library closure plus 1-hop packages whose TestImports/XTestImports use it
DIRECT_PKGS=()
CLOSURE_BASE_PKGS=()
AFFECTED_PKGS=()

resolve_pkg_list() {
  local mod="github.com/peerpolis/peerpolis"
  local -n _in_dirs=$1
  local -n _out_pkgs=$2
  local fail_on_missing="${3:-1}"
  local d pkg_dir
  declare -A seen_dirs=()
  for d in "${_in_dirs[@]}"; do
    pkg_dir="$(resolve_go_pkg_dir "${d}" || true)"
    if [[ -z "${pkg_dir}" ]]; then
      if [[ "${fail_on_missing}" -eq 1 ]]; then
        _out_pkgs=()
        return 0
      fi
      continue
    fi
    [[ -n "${seen_dirs[${pkg_dir}]:-}" ]] && continue
    seen_dirs["${pkg_dir}"]=1
    if [[ "${pkg_dir}" == "." ]]; then
      _out_pkgs+=("${mod}")
    else
      _out_pkgs+=("${mod}/${pkg_dir}")
    fi
  done
}

resolve_direct_pkgs() {
  resolve_pkg_list changed_dirs DIRECT_PKGS 1
  resolve_pkg_list closure_dirs CLOSURE_BASE_PKGS 0
}

compute_affected_pkgs() {
  local direct_raw=""
  local p
  for p in "${CLOSURE_BASE_PKGS[@]}"; do
    direct_raw+="${p}"$'\n'
  done
  [[ -n "${direct_raw}" ]] || return 0

  # Build library closure via Imports, then apply TestImports/XTestImports in one hop.
  go list -f '{{.ImportPath}}|{{join .Imports " "}}|{{join .TestImports " "}} {{join .XTestImports " "}}' ./... \
    | awk -v direct="${direct_raw}" '
      BEGIN {
        n = split(direct, arr, "\n")
        for (i = 1; i <= n; i++) {
          if (arr[i] != "") lib[arr[i]] = 1
        }
      }
      {
        split($0, parts, "|")
        pkg = parts[1]
        imp[pkg] = parts[2]
        timp[pkg] = parts[3]
        pkgs[++total] = pkg
      }
      END {
        changed = 1
        while (changed) {
          changed = 0
          for (i = 1; i <= total; i++) {
            p = pkgs[i]
            if (lib[p]) continue
            m = split(imp[p], darr, " ")
            for (j = 1; j <= m; j++) {
              if (lib[darr[j]]) {
                lib[p] = 1
                changed = 1
                break
              }
            }
          }
        }
        for (i = 1; i <= total; i++) {
          p = pkgs[i]
          affected = lib[p]
          if (!affected) {
            m = split(timp[p], tarr, " ")
            for (j = 1; j <= m; j++) {
              if (lib[tarr[j]]) {
                affected = 1
                break
              }
            }
          }
          if (affected) print p
        }
      }
    '
}

resolve_direct_pkgs
while IFS= read -r pkg; do
  [[ -n "${pkg}" ]] && AFFECTED_PKGS+=("${pkg}")
done < <(compute_affected_pkgs)

if [[ "${#AFFECTED_PKGS[@]}" -eq 0 ]]; then
  run_full
  exit 0
fi

if [[ "${EXPLAIN}" -eq 1 ]]; then
  echo "mode=diff-go count=${#AFFECTED_PKGS[@]} direct=${#DIRECT_PKGS[@]}"
  printf 'direct=%s\n' "${DIRECT_PKGS[@]}"
  printf 'pkg=%s\n' "${AFFECTED_PKGS[@]}"
  exit 0
fi

echo "==> verify-smart: Go diff (${#DIRECT_PKGS[@]} direct, ${#AFFECTED_PKGS[@]} affected package(s))"
./scripts/proto-gate.sh --check
./scripts/version-check.sh
make build vet
CGO_ENABLED=0 go test "${AFFECTED_PKGS[@]}"
if [[ "${VERIFY_RACE:-1}" != "0" ]]; then
  if [[ "${VERIFY_FULL_RACE:-0}" == "1" ]]; then
    go test -race "${AFFECTED_PKGS[@]}"
  elif [[ "${#DIRECT_PKGS[@]}" -gt 0 ]]; then
    go test -race "${DIRECT_PKGS[@]}"
  fi
fi
make bin
