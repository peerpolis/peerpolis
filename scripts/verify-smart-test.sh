#!/usr/bin/env bash
# Offline unit tests for scripts/verify-smart.sh diff classification.
set -euo pipefail

REPO="$(git rev-parse --show-toplevel)"
tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

DEMO="${tmp}/demo-core"
mkdir -p "${DEMO}/scripts" "${DEMO}/docs" "${DEMO}/pkg/a" "${DEMO}/internal/b" "${DEMO}/internal/c/migrations" "${DEMO}/internal/testconsumer" "${DEMO}/internal/downstream"
git -C "${DEMO}" init -b main >/dev/null
git -C "${DEMO}" config user.name "Verify Test"
git -C "${DEMO}" config user.email "verify-test@example.invalid"

cp "${REPO}/scripts/verify-smart.sh" "${DEMO}/scripts/"
chmod +x "${DEMO}/scripts/verify-smart.sh"

cat >"${DEMO}/go.mod" <<'EOF'
module github.com/peerpolis/peerpolis

go 1.23
EOF
cat >"${DEMO}/README.md" <<'EOF'
# Demo
EOF
cat >"${DEMO}/VERSION" <<'EOF'
0.1.0
EOF
cat >"${DEMO}/CHANGELOG.md" <<'EOF'
# Changelog
EOF
cat >"${DEMO}/Makefile" <<'EOF'
all:
EOF
cat >"${DEMO}/pkg/a/a.go" <<'EOF'
package a

func Val() int { return 1 }
EOF
cat >"${DEMO}/internal/b/b.go" <<'EOF'
package b

import "github.com/peerpolis/peerpolis/pkg/a"

func Double() int { return a.Val() * 2 }
EOF
cat >"${DEMO}/internal/c/c.go" <<'EOF'
package c

func Ok() bool { return true }
EOF
cat >"${DEMO}/internal/testconsumer/tc.go" <<'EOF'
package testconsumer

func Helper() int { return 7 }
EOF
cat >"${DEMO}/internal/testconsumer/tc_test.go" <<'EOF'
package testconsumer

import (
	"testing"

	"github.com/peerpolis/peerpolis/pkg/a"
)

func TestUsesA(t *testing.T) {
	if a.Val() != 1 {
		t.Fatal("bad")
	}
}
EOF
cat >"${DEMO}/internal/downstream/ds.go" <<'EOF'
package downstream

import "github.com/peerpolis/peerpolis/internal/testconsumer"

func Call() int { return testconsumer.Helper() }
EOF

git -C "${DEMO}" add -A
git -C "${DEMO}" commit -m "chore: base" >/dev/null

assert_mode() {
  local want="$1"
  local label="$2"
  local got
  got="$(cd "${DEMO}" && ./scripts/verify-smart.sh --explain)"
  if [[ "${got}" != *"${want}"* ]]; then
    echo "verify-smart-test: FAIL [${label}]: expected ${want}, got: ${got}" >&2
    exit 1
  fi
}

# 1. docs-only branch
git -C "${DEMO}" checkout -b test-docs main >/dev/null
echo "note" >> "${DEMO}/README.md"
git -C "${DEMO}" commit -am "docs: note" >/dev/null
assert_mode "mode=docs" "docs-only"

# 2. version-only branch
git -C "${DEMO}" checkout -b test-version main >/dev/null
echo "0.2.0" > "${DEMO}/VERSION"
git -C "${DEMO}" commit -am "chore: bump" >/dev/null
assert_mode "mode=version" "version-only"

# 3. Go diff computes direct + library reverse closure + 1-hop TestImports ONLY (no transitive cascade through testconsumer's _test.go!)
git -C "${DEMO}" checkout -b test-go main >/dev/null
echo "// touch" >> "${DEMO}/pkg/a/a.go"
git -C "${DEMO}" commit -am "feat(a): touch" >/dev/null
out="$(cd "${DEMO}" && ./scripts/verify-smart.sh --explain)"
[[ "${out}" == *"mode=diff-go count=3 direct=1"* ]] || { echo "FAIL diff-go count: ${out}" >&2; exit 1; }
[[ "${out}" == *"direct=github.com/peerpolis/peerpolis/pkg/a"* ]] || { echo "FAIL missing direct pkg/a: ${out}" >&2; exit 1; }
[[ "${out}" == *"pkg=github.com/peerpolis/peerpolis/pkg/a"* ]] || { echo "FAIL missing pkg/a: ${out}" >&2; exit 1; }
[[ "${out}" == *"pkg=github.com/peerpolis/peerpolis/internal/b"* ]] || { echo "FAIL missing reverse dep internal/b: ${out}" >&2; exit 1; }
[[ "${out}" == *"pkg=github.com/peerpolis/peerpolis/internal/testconsumer"* ]] || { echo "FAIL missing 1-hop test dep testconsumer: ${out}" >&2; exit 1; }
[[ "${out}" != *"internal/downstream"* ]] || { echo "FAIL TestImports leaked transitively to downstream: ${out}" >&2; exit 1; }
[[ "${out}" != *"internal/c"* ]] || { echo "FAIL unrelated internal/c included: ${out}" >&2; exit 1; }

# 4. Embedded migration subdir maps upward to internal/c
git -C "${DEMO}" checkout -b test-mig main >/dev/null
echo "-- sql" > "${DEMO}/internal/c/migrations/001.sql"
git -C "${DEMO}" add internal/c/migrations/001.sql
git -C "${DEMO}" commit -m "feat(c): add migration" >/dev/null
out="$(cd "${DEMO}" && ./scripts/verify-smart.sh --explain)"
[[ "${out}" == *"mode=diff-go count=1"* ]] || { echo "FAIL mig count: ${out}" >&2; exit 1; }
[[ "${out}" == *"pkg=github.com/peerpolis/peerpolis/internal/c"* ]] || { echo "FAIL mig parent pkg: ${out}" >&2; exit 1; }

# 5. VERIFY_FULL=1 forces full mode even on docs diff
git -C "${DEMO}" checkout test-docs >/dev/null
out="$(cd "${DEMO}" && VERIFY_FULL=1 ./scripts/verify-smart.sh --explain)"
[[ "${out}" == "mode=full" ]] || { echo "FAIL VERIFY_FULL=1: ${out}" >&2; exit 1; }

# 6. post-commit-build.sh skips bin rebuild on docs/tests-only merge when bin/* exist
mkdir -p "${DEMO}/bin"
for b in peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui; do
  printf '#!/bin/sh\nexit 0\n' > "${DEMO}/bin/${b}"
  chmod +x "${DEMO}/bin/${b}"
done
cp "${REPO}/scripts/post-commit-build.sh" "${DEMO}/scripts/"
cat >"${DEMO}/scripts/build-binaries.sh" <<'EOF'
#!/usr/bin/env bash
echo "CALLED_BUILD_BINARIES" >> "${DEMO_CALL_LOG}"
EOF
chmod +x "${DEMO}/scripts/post-commit-build.sh" "${DEMO}/scripts/build-binaries.sh"

export DEMO_CALL_LOG="${tmp}/core-calls.log"
git -C "${DEMO}" checkout -b test-pcb-main main >/dev/null
git -C "${DEMO}" update-ref ORIG_HEAD test-pcb-main
git -C "${DEMO}" merge --ff-only test-docs >/dev/null 2>&1 || true
git -C "${DEMO}" update-ref ORIG_HEAD main
: > "${DEMO_CALL_LOG}"
(cd "${DEMO}" && ./scripts/post-commit-build.sh >/dev/null)
[[ ! -s "${DEMO_CALL_LOG}" ]] || { echo "FAIL post-commit-build should skip on docs-only merge" >&2; exit 1; }

git -C "${DEMO}" merge --ff-only test-go >/dev/null 2>&1 || true
: > "${DEMO_CALL_LOG}"
(cd "${DEMO}" && ./scripts/post-commit-build.sh >/dev/null)
[[ "$(cat "${DEMO_CALL_LOG}")" == "CALLED_BUILD_BINARIES" ]] || { echo "FAIL post-commit-build should run on go merge" >&2; exit 1; }

# 7. proto + pkg/protocol/v1 changes stay diff-aware rather than forcing mode=full,
# computing reverse consumers of pkg/protocol/v1 while scoping -race to directly edited Go dirs.
git -C "${DEMO}" checkout -b test-proto-base main >/dev/null
mkdir -p "${DEMO}/proto/peerpolis/v1" "${DEMO}/pkg/protocol/v1"
cat >"${DEMO}/proto/peerpolis/v1/api.proto" <<'EOF'
syntax = "proto3";
EOF
cat >"${DEMO}/pkg/protocol/v1/api.pb.go" <<'EOF'
package pbv1
const Version = 1
EOF
cat >"${DEMO}/internal/b/proto_use.go" <<'EOF'
package b
import pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
func ProtoV() int { return pbv1.Version }
EOF
git -C "${DEMO}" add -A
git -C "${DEMO}" commit -m "chore: add proto base" >/dev/null
git -C "${DEMO}" checkout -b test-proto test-proto-base >/dev/null
echo "// v2" >> "${DEMO}/proto/peerpolis/v1/api.proto"
echo "const V2 = 2" >> "${DEMO}/pkg/protocol/v1/api.pb.go"
echo "// touch b" >> "${DEMO}/internal/b/proto_use.go"
git -C "${DEMO}" commit -am "feat: proto change" >/dev/null
out="$(cd "${DEMO}" && VERIFY_BASE=test-proto-base ./scripts/verify-smart.sh --explain)"
[[ "${out}" == *"mode=diff-go count=2 direct=1"* ]] || { echo "FAIL proto diff-go mode: ${out}" >&2; exit 1; }
[[ "${out}" == *"direct=github.com/peerpolis/peerpolis/internal/b"* ]] || { echo "FAIL proto direct should only contain internal/b: ${out}" >&2; exit 1; }
[[ "${out}" != *"direct=github.com/peerpolis/peerpolis/pkg/protocol/v1"* ]] || { echo "FAIL proto direct should exclude generated pbv1: ${out}" >&2; exit 1; }
[[ "${out}" == *"pkg=github.com/peerpolis/peerpolis/pkg/protocol/v1"* ]] || { echo "FAIL proto affected missing pbv1: ${out}" >&2; exit 1; }
[[ "${out}" == *"pkg=github.com/peerpolis/peerpolis/internal/b"* ]] || { echo "FAIL proto affected missing internal/b: ${out}" >&2; exit 1; }
[[ "${out}" != *"internal/c"* ]] || { echo "FAIL proto affected leaked unrelated internal/c: ${out}" >&2; exit 1; }

echo "verify-smart-test: PASS"
