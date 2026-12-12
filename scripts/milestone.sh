#!/usr/bin/env bash
# Parallel milestone branch + sibling git worktree lifecycle helper.
#
# Keeps the primary repository checkout permanently clean on `main` while each
# active milestone runs in an isolated branch and direct sibling worktree under
# the workspace root (e.g., ../peerpolis-<id> or ../peerpolis-music-<id>).
#
# Usage:
#   scripts/milestone.sh start  <id> [slug]
#   scripts/milestone.sh status
#   scripts/milestone.sh finish <id> [--no-cleanup] [--keep-branch]
#   scripts/milestone.sh abort  <id> [--force]
set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  scripts/milestone.sh start  <id> [slug]
  scripts/milestone.sh status
  scripts/milestone.sh finish <id> [--no-cleanup] [--keep-branch]
  scripts/milestone.sh abort  <id> [--force]

Examples:
  ./scripts/milestone.sh start m16 relay-hardening
  ./scripts/milestone.sh status
  ./scripts/milestone.sh finish m16
  ./scripts/milestone.sh abort m16 --force
EOF
}

die() {
  echo "milestone: $*" >&2
  exit 1
}

validate_id() {
  local val="$1"
  local label="$2"
  [[ -n "${val}" ]] || die "missing ${label}"
  if [[ ! "${val}" =~ ^[a-z0-9][a-z0-9-]*$ ]]; then
    die "invalid ${label} '${val}' (must match ^[a-z0-9][a-z0-9-]*$)"
  fi
}

# Prevent inherited hook or parent-repo git env vars from redirecting git calls.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT_REPO="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMMON_DIR="$(cd "${SCRIPT_REPO}" && cd "$(git rev-parse --git-common-dir)" && pwd)"
PRIMARY_REPO="$(dirname "${COMMON_DIR}")"
WORKSPACE_DIR="$(dirname "${PRIMARY_REPO}")"
REPO_NAME="$(basename "${PRIMARY_REPO}")"

has_paused_git_state() {
  local repo_dir="$1"
  local gdir="$2"
  local marker
  for marker in MERGE_HEAD CHERRY_PICK_HEAD REVERT_HEAD rebase-merge rebase-apply; do
    if [[ -e "${gdir}/${marker}" ]]; then
      return 0
    fi
  done
  if [[ -n "$(git -C "${repo_dir}" diff --name-only --diff-filter=U 2>/dev/null || true)" ]]; then
    return 0
  fi
  return 1
}

assert_primary_clean() {
  local primary_branch
  primary_branch="$(git -C "${PRIMARY_REPO}" symbolic-ref --short -q HEAD 2>/dev/null || true)"
  if [[ "${primary_branch}" != "main" ]]; then
    die "primary checkout ${PRIMARY_REPO} must be on 'main' (currently '${primary_branch:-detached}')."
  fi
  if has_paused_git_state "${PRIMARY_REPO}" "${COMMON_DIR}"; then
    die "primary checkout ${PRIMARY_REPO} has an unfinished merge/rebase/cherry-pick state; resolve or abort it first."
  fi
  if [[ -n "$(git -C "${PRIMARY_REPO}" status --porcelain)" ]]; then
    die "primary checkout ${PRIMARY_REPO} has uncommitted changes; keep 'main' clean before running milestone commands."
  fi
}

is_registered_worktree() {
  local target="$1"
  local line
  while IFS= read -r line; do
    if [[ "${line}" == "worktree ${target}" ]]; then
      return 0
    fi
  done < <(git -C "${PRIMARY_REPO}" worktree list --porcelain)
  return 1
}

cmd_start() {
  local id="${1:-}"
  local slug="${2:-}"
  if [[ $# -lt 1 || $# -gt 2 ]]; then
    usage >&2
    exit 2
  fi
  validate_id "${id}" "milestone id"
  if [[ -n "${slug}" ]]; then
    validate_id "${slug}" "slug"
  fi

  assert_primary_clean

  local branch="milestone/${id}${slug:+-${slug}}"
  local wt_dir="${WORKSPACE_DIR}/${REPO_NAME}-${id}"

  if git -C "${PRIMARY_REPO}" show-ref --verify --quiet "refs/heads/${branch}"; then
    die "branch '${branch}' already exists."
  fi
  if [[ -e "${wt_dir}" ]]; then
    die "worktree path '${wt_dir}' already exists."
  fi

  local hooks_path
  hooks_path="$(git -C "${PRIMARY_REPO}" config --get core.hooksPath 2>/dev/null || true)"
  if [[ "${hooks_path}" != ".githooks" && -x "${PRIMARY_REPO}/scripts/install-git-hooks.sh" ]]; then
    (cd "${PRIMARY_REPO}" && ./scripts/install-git-hooks.sh)
  fi

  git -C "${PRIMARY_REPO}" worktree add -b "${branch}" "${wt_dir}" main

  cat <<EOF
WORKTREE=${wt_dir}
BRANCH=${branch}

Next steps:
  1. cd "${wt_dir}"
  2. Implement, verify, and commit milestone changes on '${branch}'.
  3. Land onto 'main': ./scripts/milestone.sh finish "${id}"
EOF
}

cmd_status() {
  if [[ $# -ne 0 ]]; then
    usage >&2
    exit 2
  fi
  local wt_path=""
  local wt_branch=""
  local line

  print_entry() {
    [[ -n "${wt_path}" ]] || return 0
    local state="clean"
    if [[ ! -d "${wt_path}" ]]; then
      state="missing"
    elif [[ -n "$(git -C "${wt_path}" status --porcelain 2>/dev/null || true)" ]]; then
      state="dirty"
    fi
    local branch_label="${wt_branch:-(detached)}"
    local delta=""
    if [[ -n "${wt_branch}" && "${wt_branch}" != "main" ]]; then
      local counts behind ahead
      counts="$(git -C "${PRIMARY_REPO}" rev-list --left-right --count "main...${wt_branch}" 2>/dev/null || echo "0 0")"
      behind="$(awk '{print $1}' <<<"${counts}")"
      ahead="$(awk '{print $2}' <<<"${counts}")"
      delta=" (+${ahead}/-${behind} vs main)"
    fi
    printf '%-52s %-32s [%s]%s\n' "${wt_path}" "${branch_label}" "${state}" "${delta}"
  }

  while IFS= read -r line; do
    case "${line}" in
      worktree\ *)
        print_entry
        wt_path="${line#worktree }"
        wt_branch=""
        ;;
      branch\ refs/heads/*)
        wt_branch="${line#branch refs/heads/}"
        ;;
      detached)
        wt_branch=""
        ;;
      "")
        print_entry
        wt_path=""
        wt_branch=""
        ;;
    esac
  done < <(git -C "${PRIMARY_REPO}" worktree list --porcelain)
  print_entry
}

cmd_finish() {
  local id=""
  local no_cleanup=0
  local keep_branch=0

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --no-cleanup)  no_cleanup=1 ;;
      --keep-branch) keep_branch=1 ;;
      -h|--help)     usage; exit 0 ;;
      -*)            die "unknown flag for finish: $1" ;;
      *)
        if [[ -z "${id}" ]]; then
          id="$1"
        else
          die "unexpected argument for finish: $1"
        fi
        ;;
    esac
    shift
  done

  validate_id "${id}" "milestone id"

  local wt_dir="${WORKSPACE_DIR}/${REPO_NAME}-${id}"
  [[ -d "${wt_dir}" ]] || die "worktree directory '${wt_dir}' does not exist."
  is_registered_worktree "${wt_dir}" || die "'${wt_dir}' is not a registered git worktree of ${PRIMARY_REPO}."

  local branch
  branch="$(git -C "${wt_dir}" symbolic-ref --short -q HEAD 2>/dev/null || true)"
  if [[ -z "${branch}" || "${branch}" == "main" ]]; then
    die "worktree '${wt_dir}' must be checked out on a non-'main' milestone branch (found '${branch:-detached}')."
  fi

  local wt_git_dir
  wt_git_dir="$(cd "${wt_dir}" && cd "$(git rev-parse --git-dir)" && pwd)"
  if has_paused_git_state "${wt_dir}" "${wt_git_dir}"; then
    die "worktree '${wt_dir}' has an unfinished merge/rebase/cherry-pick state; resolve or abort it first."
  fi
  if [[ -n "$(git -C "${wt_dir}" status --porcelain)" ]]; then
    die "worktree '${wt_dir}' has uncommitted or untracked changes; commit or clean them before finishing."
  fi

  assert_primary_clean

  local ahead
  ahead="$(git -C "${PRIMARY_REPO}" rev-list --count "main..${branch}")"
  if [[ "${ahead}" -eq 0 ]]; then
    die "branch '${branch}' has no commits ahead of 'main'. Commit your milestone work or use 'abort' instead."
  fi

  if ! git -C "${PRIMARY_REPO}" merge-base --is-ancestor main "${branch}"; then
    {
      echo "milestone: CANNOT FAST-FORWARD — 'main' has advanced since '${branch}' was branched."
      echo ""
      echo "  Rebase and re-verify inside the milestone worktree first:"
      echo "    1. cd \"${wt_dir}\" && git rebase main"
      echo "    2. Resolve any conflicts (including VERSION, CHANGELOG.md, or SQLite migration numbers)."
      echo "    3. Re-run the full verification suite inside \"${wt_dir}\"."
      echo "    4. Re-run: ./scripts/milestone.sh finish \"${id}\""
    } >&2
    exit 1
  fi


  # Tooling-only fast path: restricted to scripts/docs and verified without a
  # full build. Anything touching code must run the normal `make verify` gate.
  local tooling_only="${PEERPOLIS_TOOLING_ONLY:-0}"
  if [[ "${tooling_only}" == "1" ]]; then
    local changed_paths path
    changed_paths="$(git -C "${wt_dir}" diff --name-only main...HEAD)"
    [[ -n "${changed_paths}" ]] || die "PEERPOLIS_TOOLING_ONLY=1 but the branch has no file changes."
    while IFS= read -r path; do
      [[ -n "${path}" ]] || continue
      case "${path}" in
        scripts/*|*.md|Makefile|.githooks/*|.github/*) ;;
        *) die "PEERPOLIS_TOOLING_ONLY=1 refused: '${path}' is not a tooling/docs path. Run the full make verify." ;;
      esac
    done <<<"${changed_paths}"
    "${wt_dir}/scripts/verify-tooling.sh" || die "TOOLING VERIFICATION FAILED (scripts/verify-tooling.sh)."
    echo "milestone: tooling-only verification ok (full build/test skipped)."
  fi

  # Version policy gate: pre-1.0 milestones bump the minor (or hotfix patch).
  # 1.0.0 is a human product decision, never an inferred milestone step.
  if [[ "${PEERPOLIS_SKIP_VERSION_GATE:-0}" != "1" ]]; then
    local main_ver wt_ver mj mn pt expected_minor expected_patch wt_major
    main_ver="$(git -C "${PRIMARY_REPO}" show main:VERSION 2>/dev/null | sed -n '1p' || true)"
    wt_ver="$(sed -n '1p' "${wt_dir}/VERSION" 2>/dev/null || true)"
    if [[ ! "${main_ver}" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
      die "VERSION GATE: cannot read a bare version from main (got '${main_ver}')."
    fi
    IFS='.' read -r mj mn pt <<<"${main_ver}"
    expected_minor="${mj}.$((mn + 1)).0"
    expected_patch="${mj}.${mn}.$((pt + 1))"
    if [[ "${wt_ver}" == "${main_ver}" && "${PEERPOLIS_TOOLING_ONLY:-0}" == "1" ]]; then
      echo "milestone: version unchanged (tooling-only landing: ${main_ver})"
    elif [[ "${wt_ver}" != "${expected_minor}" && "${wt_ver}" != "${expected_patch}" ]]; then
      die "VERSION GATE: worktree VERSION '${wt_ver}' is neither the next milestone '${expected_minor}' nor the hotfix '${expected_patch}' (main is '${main_ver}').
  Use: ./scripts/next-version.sh minor   # next milestone
       ./scripts/next-version.sh patch   # fix-only release
  Then regenerate with 'make version' and commit. 1.0.0 requires explicit human approval."
    fi
    wt_major="${wt_ver%%.*}"
    if (( wt_major >= 1 )) && [[ "${PEERPOLIS_RELEASE_STAGE:-pre}" != "stable" ]]; then
      die "VERSION GATE: '${wt_ver}' has major >= 1 while the repository is pre-1.0.
  1.0.0 requires explicit human approval and PEERPOLIS_RELEASE_STAGE=stable."
    fi
    echo "milestone: version ok (${main_ver} -> ${wt_ver})"
  else
    echo "milestone: WARNING: version gate bypassed (PEERPOLIS_SKIP_VERSION_GATE=1)." >&2
  fi

  # Verification gate: never merge a tree that was not verified.
  if [[ "${tooling_only}" == "1" ]]; then
    : # already verified by scripts/verify-tooling.sh above
  elif [[ "${PEERPOLIS_SKIP_VERIFY_GATE:-0}" == "1" ]]; then
    echo "milestone: WARNING: verification gate bypassed (PEERPOLIS_SKIP_VERIFY_GATE=1)." >&2
  else
    if ! "${wt_dir}/scripts/verify-state.sh" check --dir "${wt_dir}"; then
      die "VERIFICATION GATE FAILED — no fresh verification for the tree being landed.
  Run inside the worktree, on the committed tree:
    cd \"${wt_dir}\" && make verify
  Verification must run after the final commit, and again after any rebase that changed content.
  Emergency override (human-approved only): PEERPOLIS_SKIP_VERIFY_GATE=1"
    fi
    local marker_line
    marker_line="$("${wt_dir}/scripts/verify-state.sh" show --dir "${wt_dir}")"
    echo "milestone: verification ok (${marker_line})"
  fi

  local caller_pwd="${PWD}"
  cd "${PRIMARY_REPO}"

  git -C "${PRIMARY_REPO}" merge --ff-only "${branch}"
  local landed_sha
  landed_sha="$(git -C "${PRIMARY_REPO}" rev-parse --short HEAD)"

  if [[ ${no_cleanup} -eq 0 ]]; then
    git -C "${PRIMARY_REPO}" worktree remove "${wt_dir}"
  fi
  if [[ ${keep_branch} -eq 0 ]]; then
    git -C "${PRIMARY_REPO}" branch -d "${branch}"
  fi

  echo "milestone: landed '${branch}' onto 'main' at ${landed_sha} (${ahead} commit(s))."
  if [[ ${no_cleanup} -eq 0 ]]; then
    echo "milestone: removed worktree ${wt_dir}"
    case "${caller_pwd}" in
      "${wt_dir}"|"${wt_dir}"/*)
        echo "milestone: your shell cwd was inside the removed worktree; run: cd \"${PRIMARY_REPO}\""
        ;;
    esac
  fi
  if [[ ${keep_branch} -eq 0 ]]; then
    echo "milestone: deleted merged branch '${branch}'"
  fi
}

cmd_abort() {
  local id=""
  local force=0

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --force)   force=1 ;;
      -h|--help) usage; exit 0 ;;
      -*)        die "unknown flag for abort: $1" ;;
      *)
        if [[ -z "${id}" ]]; then
          id="$1"
        else
          die "unexpected argument for abort: $1"
        fi
        ;;
    esac
    shift
  done

  validate_id "${id}" "milestone id"

  local wt_dir="${WORKSPACE_DIR}/${REPO_NAME}-${id}"
  [[ -d "${wt_dir}" ]] || die "worktree directory '${wt_dir}' does not exist."
  is_registered_worktree "${wt_dir}" || die "'${wt_dir}' is not a registered git worktree of ${PRIMARY_REPO}."

  local branch
  branch="$(git -C "${wt_dir}" symbolic-ref --short -q HEAD 2>/dev/null || true)"
  if [[ "${branch}" == "main" ]]; then
    die "refusing to abort a worktree checked out on 'main'."
  fi

  if [[ ${force} -eq 0 ]]; then
    if [[ -n "$(git -C "${wt_dir}" status --porcelain)" ]]; then
      die "worktree '${wt_dir}' has uncommitted changes; pass --force to discard."
    fi
    if [[ -n "${branch}" ]] && ! git -C "${PRIMARY_REPO}" merge-base --is-ancestor "${branch}" main; then
      die "branch '${branch}' has unmerged commits; pass --force to delete anyway."
    fi
  fi

  cd "${PRIMARY_REPO}"

  if [[ ${force} -eq 1 ]]; then
    git -C "${PRIMARY_REPO}" worktree remove --force "${wt_dir}"
    if [[ -n "${branch}" ]]; then
      git -C "${PRIMARY_REPO}" branch -D "${branch}"
    fi
  else
    git -C "${PRIMARY_REPO}" worktree remove "${wt_dir}"
    if [[ -n "${branch}" ]]; then
      git -C "${PRIMARY_REPO}" branch -d "${branch}"
    fi
  fi

  echo "milestone: aborted worktree ${wt_dir}${branch:+ and deleted branch '${branch}'}."
}

subcmd="${1:-}"
case "${subcmd}" in
  start)  shift; cmd_start "$@" ;;
  status) shift; cmd_status "$@" ;;
  finish) shift; cmd_finish "$@" ;;
  abort)  shift; cmd_abort "$@" ;;
  -h|--help|"")
    usage
    [[ -n "${subcmd}" ]] && exit 0 || exit 2
    ;;
  *)
    die "unknown subcommand '${subcmd}' (expected: start, status, finish, abort)"
    ;;
esac
