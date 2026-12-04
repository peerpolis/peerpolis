#!/usr/bin/env bash
# Hermetic offline test suite for the parallel milestone branch/worktree
# workflow, main-branch guard, and post-merge auto-build hook.
set -euo pipefail

REPO="$(git rev-parse --show-toplevel)"

tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

DEMO="${tmp}/demo-repo"
BUILD_LOG="${tmp}/build-marker.log"
export DEMO_BUILD_LOG="${BUILD_LOG}"

fail() {
  echo "workflow-test: FAIL — $*" >&2
  exit 1
}

assert_contains() {
  local haystack="$1"
  local needle="$2"
  local label="$3"
  if [[ "${haystack}" != *"${needle}"* ]]; then
    fail "${label}: expected output to contain '${needle}', got: ${haystack}"
  fi
}

mkdir -p "${DEMO}/.githooks" "${DEMO}/scripts"
git -C "${DEMO}" init -b main >/dev/null
git -C "${DEMO}" config user.name "Workflow Test"
git -C "${DEMO}" config user.email "workflow-test@example.invalid"

cp "${REPO}/scripts/branch-guard.sh" "${DEMO}/scripts/"
cp "${REPO}/scripts/milestone.sh" "${DEMO}/scripts/"
cp "${REPO}/scripts/install-git-hooks.sh" "${DEMO}/scripts/"
cp "${REPO}/.githooks/pre-commit" "${DEMO}/.githooks/"
cp "${REPO}/.githooks/post-merge" "${DEMO}/.githooks/"

cat >"${DEMO}/scripts/proto-gate.sh" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF

cat >"${DEMO}/scripts/post-commit-build.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
repo="$(git rev-parse --show-toplevel)"
sha="$(git rev-parse --short HEAD)"
echo "${repo}:${sha}" >> "${DEMO_BUILD_LOG}"
EOF

chmod +x "${DEMO}/.githooks/"* "${DEMO}/scripts/"*

echo "# Demo" > "${DEMO}/README.md"
git -C "${DEMO}" add -A
git -C "${DEMO}" commit -m "chore: initial commit" >/dev/null
(cd "${DEMO}" && ./scripts/install-git-hooks.sh >/dev/null)

# 1. branch-guard.sh on main
echo "package demo" > "${DEMO}/app.go"
git -C "${DEMO}" add app.go
set +e
out="$(git -C "${DEMO}" commit -m "bad: direct code on main" 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 1a: expected direct .go commit on main to be blocked"
assert_contains "${out}" "milestone.sh start" "case 1a"
git -C "${DEMO}" reset -q HEAD app.go
rm -f "${DEMO}/app.go"

echo "doc note" >> "${DEMO}/README.md"
git -C "${DEMO}" add README.md
git -C "${DEMO}" commit -m "docs: update readme on main" >/dev/null

echo "package hotfix" > "${DEMO}/hotfix.go"
git -C "${DEMO}" add hotfix.go
PEERPOLIS_ALLOW_MAIN_COMMIT=1 git -C "${DEMO}" commit -m "fix: allowed override on main" >/dev/null

# 2. milestone.sh start refuses dirty main and AUTO_MERGE
echo "temp" > "${DEMO}/dirty.tmp"
set +e
out="$("${DEMO}/scripts/milestone.sh" start m1 alpha 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 2a: expected start to refuse dirty main"
rm -f "${DEMO}/dirty.tmp"

touch "${DEMO}/.git/MERGE_HEAD"
set +e
out="$("${DEMO}/scripts/milestone.sh" start m1 alpha 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 2b: expected start to refuse MERGE_HEAD state"
rm -f "${DEMO}/.git/MERGE_HEAD"

# 3. Parallel sibling worktrees m1 and m2
"${DEMO}/scripts/milestone.sh" start m1 alpha >/dev/null
"${DEMO}/scripts/milestone.sh" start m2 beta >/dev/null

WT1="${tmp}/demo-repo-m1"
WT2="${tmp}/demo-repo-m2"
[[ -d "${WT1}" ]] || fail "case 3: missing sibling worktree ${WT1}"
[[ -d "${WT2}" ]] || fail "case 3: missing sibling worktree ${WT2}"
[[ "$(git -C "${WT1}" symbolic-ref --short HEAD)" == "milestone/m1-alpha" ]] || fail "case 3: wrong branch in WT1"
[[ "$(git -C "${WT2}" symbolic-ref --short HEAD)" == "milestone/m2-beta" ]] || fail "case 3: wrong branch in WT2"

status_out="$("${DEMO}/scripts/milestone.sh" status)"
assert_contains "${status_out}" "milestone/m1-alpha" "case 3 status"
assert_contains "${status_out}" "milestone/m2-beta" "case 3 status"

echo "package m1" > "${WT1}/file1.go"
git -C "${WT1}" add file1.go
git -C "${WT1}" commit -m "feat(m1): add file1" >/dev/null

echo "package m2" > "${WT2}/file2.go"
git -C "${WT2}" add file2.go
git -C "${WT2}" commit -m "feat(m2): add file2" >/dev/null

[[ ! -e "${DEMO}/file1.go" && ! -e "${DEMO}/file2.go" ]] || fail "case 3: worktree edits leaked onto main"

# 4. finish m1: dirty worktree refusal, then clean ff-only + post-merge
echo "junk" > "${WT1}/untracked.tmp"
set +e
out="$("${DEMO}/scripts/milestone.sh" finish m1 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 4a: expected finish to refuse dirty worktree"
rm -f "${WT1}/untracked.tmp"

: > "${BUILD_LOG}"
"${DEMO}/scripts/milestone.sh" finish m1 >/dev/null
[[ -f "${DEMO}/file1.go" ]] || fail "case 4b: file1.go not present on main after finish m1"
[[ ! -d "${WT1}" ]] || fail "case 4b: WT1 was not removed"
if git -C "${DEMO}" show-ref --verify --quiet "refs/heads/milestone/m1-alpha"; then
  fail "case 4b: milestone/m1-alpha branch was not deleted"
fi
assert_contains "$(cat "${BUILD_LOG}")" "${DEMO}:" "case 4b post-merge hook"

# 5. finish m2: refuses non-ff until rebased onto main, then succeeds + post-merge
set +e
out="$("${DEMO}/scripts/milestone.sh" finish m2 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 5a: expected finish m2 to refuse non-ff landing"
assert_contains "${out}" "git rebase main" "case 5a"

git -C "${WT2}" rebase main >/dev/null
: > "${BUILD_LOG}"
"${DEMO}/scripts/milestone.sh" finish m2 >/dev/null
[[ -f "${DEMO}/file1.go" && -f "${DEMO}/file2.go" ]] || fail "case 5b: both files must exist on main"
[[ ! -d "${WT2}" ]] || fail "case 5b: WT2 was not removed"
if git -C "${DEMO}" show-ref --verify --quiet "refs/heads/milestone/m2-beta"; then
  fail "case 5b: milestone/m2-beta branch was not deleted"
fi
assert_contains "$(cat "${BUILD_LOG}")" "${DEMO}:" "case 5b post-merge hook"

# 6. abort safety (refuses unmerged commits without --force, removes with --force)
"${DEMO}/scripts/milestone.sh" start m3 gamma >/dev/null
WT3="${tmp}/demo-repo-m3"
echo "package scratch" > "${WT3}/scratch.go"
git -C "${WT3}" add scratch.go
git -C "${WT3}" commit -m "wip: scratch" >/dev/null

set +e
out="$("${DEMO}/scripts/milestone.sh" abort m3 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 6a: expected abort without --force to refuse unmerged commits"

"${DEMO}/scripts/milestone.sh" abort m3 --force >/dev/null
[[ ! -d "${WT3}" ]] || fail "case 6b: WT3 not removed on abort --force"
if git -C "${DEMO}" show-ref --verify --quiet "refs/heads/milestone/m3-gamma"; then
  fail "case 6b: milestone/m3-gamma branch not deleted on abort --force"
fi

# 7. Invoking status and finish from INSIDE the worktree being removed
"${DEMO}/scripts/milestone.sh" start m4 delta >/dev/null
WT4="${tmp}/demo-repo-m4"
echo "package inside" > "${WT4}/from_inside.go"
git -C "${WT4}" add from_inside.go
git -C "${WT4}" commit -m "feat(m4): commit from inside worktree" >/dev/null

inside_status="$(cd "${WT4}" && ./scripts/milestone.sh status)"
assert_contains "${inside_status}" "milestone/m4-delta" "case 7 status"
: > "${BUILD_LOG}"
(cd "${WT4}" && ./scripts/milestone.sh finish m4 >/dev/null)
[[ -f "${DEMO}/from_inside.go" ]] || fail "case 7: from_inside.go not present on main"
[[ ! -d "${WT4}" ]] || fail "case 7: WT4 not removed when finished from inside"
assert_contains "$(cat "${BUILD_LOG}")" "${DEMO}:" "case 7 post-merge hook"

echo "workflow-test: PASS (all 7 scenarios verified hermetically)"
