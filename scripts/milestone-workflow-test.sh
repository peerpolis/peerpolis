#!/usr/bin/env bash
# Hermetic offline test suite for the parallel milestone branch/worktree
# workflow, main-branch guard, verification gate, and landing build hook.
set -euo pipefail

REPO="$(git rev-parse --show-toplevel)"

# Marker path and artifact id of scripts/verify-state.sh in this repository.
MARKER_REL="bin/.verify-state"
ARTIFACTS_ID="bin"
REQUIRED_ARTIFACTS=(bin/peerpolisd bin/peerpolis-cli bin/peerpolis-relay bin/peerpolis-tui)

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

# write_marker <worktree> [tree]: writes a valid marker unless a tree is given.
write_marker() {
  local wt="$1"
  local tree="${2:-$(git -C "${wt}" rev-parse 'HEAD^{tree}')}"
  mkdir -p "$(dirname "${wt}/${MARKER_REL}")"
  printf 'tree=%s sha=%s artifacts=%s verified_at=%s\n' \
    "${tree}" \
    "$(git -C "${wt}" rev-parse HEAD)" \
    "${ARTIFACTS_ID}" \
    "$(date +%s)" > "${wt}/${MARKER_REL}"
}

mkdir -p "${DEMO}/.githooks" "${DEMO}/scripts"
git -C "${DEMO}" init -b main >/dev/null
git -C "${DEMO}" config user.name "Workflow Test"
git -C "${DEMO}" config user.email "workflow-test@example.invalid"

cp "${REPO}/scripts/branch-guard.sh" "${DEMO}/scripts/"
cp "${REPO}/scripts/milestone.sh" "${DEMO}/scripts/"
cp "${REPO}/scripts/install-git-hooks.sh" "${DEMO}/scripts/"
cp "${REPO}/scripts/verify-state.sh" "${DEMO}/scripts/"
for hook in "${REPO}"/.githooks/*; do
  cp "${hook}" "${DEMO}/.githooks/"
done

cat >"${DEMO}/.gitignore" <<'EOF'
bin/
build/
EOF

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

# 0. Hook topology: post-commit is gone; pre-commit/post-merge remain.
[[ ! -e "${DEMO}/.githooks/post-commit" ]] || fail "case 0: post-commit hook removed"
[[ -x "${DEMO}/.githooks/pre-commit" ]] || fail "case 0: pre-commit hook missing"
[[ -x "${DEMO}/.githooks/post-merge" ]] || fail "case 0: post-merge hook missing"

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

# 0b. Commits (including amend/rebase replays) must never build.
[[ ! -s "${BUILD_LOG}" ]] || fail "case 0b: a commit appended to the build log: $(cat "${BUILD_LOG}")"

# 4. finish m1: dirty-worktree refusal, missing/stale marker refusals, then landing.
echo "junk" > "${WT1}/untracked.tmp"
set +e
out="$("${DEMO}/scripts/milestone.sh" finish m1 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 4a: expected finish to refuse dirty worktree"
rm -f "${WT1}/untracked.tmp"

main_before="$(git -C "${DEMO}" rev-parse main)"
[[ ! -e "${WT1}/${MARKER_REL}" ]] || fail "case 4a-verify: marker unexpectedly present"
set +e
out="$("${DEMO}/scripts/milestone.sh" finish m1 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 4a-verify: expected finish to refuse a missing verification marker"
assert_contains "${out}" "make verify" "case 4a-verify"
[[ "$(git -C "${DEMO}" rev-parse main)" == "${main_before}" ]] || fail "case 4a-verify: main moved despite the failed gate"
[[ -d "${WT1}" ]] || fail "case 4a-verify: worktree removed despite the failed gate"

write_marker "${WT1}" "0000000000000000000000000000000000000000"
set +e
out="$("${DEMO}/scripts/milestone.sh" finish m1 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 4a-stale: expected finish to refuse a stale marker"
assert_contains "${out}" "make verify" "case 4a-stale"
[[ "$(git -C "${DEMO}" rev-parse main)" == "${main_before}" ]] || fail "case 4a-stale: main moved despite the failed gate"
[[ -d "${WT1}" ]] || fail "case 4a-stale: worktree removed despite the failed gate"

write_marker "${WT1}"
: > "${BUILD_LOG}"
out="$("${DEMO}/scripts/milestone.sh" finish m1 2>&1)"
[[ -f "${DEMO}/file1.go" ]] || fail "case 4b: file1.go not present on main after finish m1"
[[ ! -d "${WT1}" ]] || fail "case 4b: WT1 was not removed"
if git -C "${DEMO}" show-ref --verify --quiet "refs/heads/milestone/m1-alpha"; then
  fail "case 4b: milestone/m1-alpha branch was not deleted"
fi
assert_contains "${out}" "verification ok" "case 4b verification gate"
assert_contains "${out}" "verified_at=" "case 4b verification gate"
assert_contains "$(cat "${BUILD_LOG}")" "${DEMO}:" "case 4b post-merge hook"

# 5. finish m2: refuses non-ff until rebased onto main, then succeeds + post-merge.
set +e
out="$("${DEMO}/scripts/milestone.sh" finish m2 2>&1)"
rc=$?
set -e
[[ ${rc} -ne 0 ]] || fail "case 5a: expected finish m2 to refuse non-ff landing"
assert_contains "${out}" "git rebase main" "case 5a"

: > "${BUILD_LOG}"
git -C "${WT2}" rebase main >/dev/null
[[ ! -s "${BUILD_LOG}" ]] || fail "case 5a: a rebase replay appended to the build log"

write_marker "${WT2}"
: > "${BUILD_LOG}"
"${DEMO}/scripts/milestone.sh" finish m2 >/dev/null
[[ -f "${DEMO}/file1.go" && -f "${DEMO}/file2.go" ]] || fail "case 5b: both files must exist on main"
[[ ! -d "${WT2}" ]] || fail "case 5b: WT2 was not removed"
if git -C "${DEMO}" show-ref --verify --quiet "refs/heads/milestone/m2-beta"; then
  fail "case 5b: milestone/m2-beta branch was not deleted"
fi
assert_contains "$(cat "${BUILD_LOG}")" "${DEMO}:" "case 5b post-merge hook"

# 5c. Emergency override: finish without a marker succeeds and warns loudly.
"${DEMO}/scripts/milestone.sh" start m5 epsilon >/dev/null
WT5="${tmp}/demo-repo-m5"
echo "package m5" > "${WT5}/file5.go"
git -C "${WT5}" add file5.go
git -C "${WT5}" commit -m "feat(m5): add file5" >/dev/null
: > "${BUILD_LOG}"
set +e
out="$(PEERPOLIS_SKIP_VERIFY_GATE=1 "${DEMO}/scripts/milestone.sh" finish m5 2>&1)"
rc=$?
set -e
[[ ${rc} -eq 0 ]] || fail "case 5c-override: expected the override to land"
assert_contains "${out}" "verification gate bypassed" "case 5c-override"
[[ -f "${DEMO}/file5.go" ]] || fail "case 5c-override: file5.go not present on main"
[[ ! -d "${WT5}" ]] || fail "case 5c-override: WT5 was not removed"
assert_contains "$(cat "${BUILD_LOG}")" "${DEMO}:" "case 5c-override landing build"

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

# 7. Invoking status and finish from INSIDE the worktree being removed.
"${DEMO}/scripts/milestone.sh" start m4 delta >/dev/null
WT4="${tmp}/demo-repo-m4"
echo "package inside" > "${WT4}/from_inside.go"
git -C "${WT4}" add from_inside.go
git -C "${WT4}" commit -m "feat(m4): commit from inside worktree" >/dev/null

inside_status="$(cd "${WT4}" && ./scripts/milestone.sh status)"
assert_contains "${inside_status}" "milestone/m4-delta" "case 7 status"
write_marker "${WT4}"
: > "${BUILD_LOG}"
(cd "${WT4}" && ./scripts/milestone.sh finish m4 >/dev/null)
[[ -f "${DEMO}/from_inside.go" ]] || fail "case 7: from_inside.go not present on main"
[[ ! -d "${WT4}" ]] || fail "case 7: WT4 not removed when finished from inside"
assert_contains "$(cat "${BUILD_LOG}")" "${DEMO}:" "case 7 post-merge hook"

# 8. verify-state.sh unit behavior.
mkdir -p "$(dirname "${DEMO}/${MARKER_REL}")"
for artifact in "${REQUIRED_ARTIFACTS[@]}"; do
  mkdir -p "$(dirname "${DEMO}/${artifact}")"
  : > "${DEMO}/${artifact}"
done

echo "dirty" >> "${DEMO}/README.md"
set +e
out="$("${DEMO}/scripts/verify-state.sh" write --dir "${DEMO}" "${ARTIFACTS_ID}" 2>&1)"
rc=$?
set -e
[[ ${rc} -eq 1 ]] || fail "case 8a: expected dirty-tree write to fail (rc=${rc})"
assert_contains "${out}" "commit first" "case 8a"
git -C "${DEMO}" checkout -- README.md

rm -f "${DEMO}/${REQUIRED_ARTIFACTS[0]}"
set +e
out="$("${DEMO}/scripts/verify-state.sh" write --dir "${DEMO}" "${ARTIFACTS_ID}" 2>&1)"
rc=$?
set -e
[[ ${rc} -eq 1 ]] || fail "case 8b: expected missing-artifact write to fail (rc=${rc})"
assert_contains "${out}" "missing required artifact" "case 8b"
: > "${DEMO}/${REQUIRED_ARTIFACTS[0]}"

"${DEMO}/scripts/verify-state.sh" write --dir "${DEMO}" "${ARTIFACTS_ID}" >/dev/null
marker="${DEMO}/${MARKER_REL}"
expected_tree="$(git -C "${DEMO}" rev-parse 'HEAD^{tree}')"
expected_sha="$(git -C "${DEMO}" rev-parse HEAD)"
marker_line="$(cat "${marker}")"
[[ "${marker_line}" == "tree=${expected_tree} sha=${expected_sha} artifacts=${ARTIFACTS_ID} verified_at="* ]] \
  || fail "case 8c: unexpected marker content: ${marker_line}"
[[ "$(wc -l < "${marker}")" -eq 1 ]] || fail "case 8c: marker must be exactly one line"

out="$("${DEMO}/scripts/verify-state.sh" check --dir "${DEMO}")"
assert_contains "${out}" "verify-state: ok tree=${expected_tree}" "case 8d"
assert_contains "${out}" "verified_at=" "case 8d"
( cd "${DEMO}" && ./scripts/verify-state.sh check >/dev/null ) \
  || fail "case 8d: default --dir resolution from the repo root failed"

# Same tree, different commit SHA: the verified content is identical, so valid.
printf 'tree=%s sha=%s artifacts=%s verified_at=1\n' "${expected_tree}" \
  "0000000000000000000000000000000000000000" "${ARTIFACTS_ID}" > "${marker}"
"${DEMO}/scripts/verify-state.sh" check --dir "${DEMO}" >/dev/null \
  || fail "case 8e: expected a tree-equal/SHA-different marker to pass"

echo "garbage" > "${marker}"
set +e
out="$("${DEMO}/scripts/verify-state.sh" check --dir "${DEMO}" 2>&1)"
rc=$?
set -e
[[ ${rc} -eq 1 ]] || fail "case 8f: expected malformed marker to be refused (rc=${rc})"
assert_contains "${out}" "malformed marker" "case 8f"

rm -f "${marker}"
set +e
out="$("${DEMO}/scripts/verify-state.sh" check --dir "${DEMO}" 2>&1)"
rc=$?
set -e
[[ ${rc} -eq 1 ]] || fail "case 8g: expected missing marker to be refused (rc=${rc})"
assert_contains "${out}" "missing marker" "case 8g"

"${DEMO}/scripts/verify-state.sh" write --dir "${DEMO}" "${ARTIFACTS_ID}" >/dev/null
out="$("${DEMO}/scripts/verify-state.sh" show --dir "${DEMO}")"
[[ "${out}" == tree=* ]] || fail "case 8h: show did not print the marker: ${out}"

set +e
"${DEMO}/scripts/verify-state.sh" >/dev/null 2>&1
rc=$?
set -e
[[ ${rc} -eq 2 ]] || fail "case 8i: expected usage exit 2 for no command (rc=${rc})"
set +e
"${DEMO}/scripts/verify-state.sh" write --dir "${DEMO}" bogus >/dev/null 2>&1
rc=$?
set -e
[[ ${rc} -eq 2 ]] || fail "case 8i: expected usage exit 2 for unknown artifacts (rc=${rc})"

echo "workflow-test: PASS (milestone workflow, verification gate, landing build, and verify-state scenarios verified hermetically)"
