#!/usr/bin/env bash
# Main-branch protection guard for PeerPolis.
#
# Prevents accidental direct code/script/proto/config commits onto `main` so
# `main` stays permanently clean as the integration branch for parallel
# milestone worktrees.
#
# Allowed on `main`:
#   - Any non-`main` branch or detached HEAD (e.g., milestone/* or rebase)
#   - Explicit human override: PEERPOLIS_ALLOW_MAIN_COMMIT=1
#   - Finalizing a real merge, cherry-pick, or revert (MERGE_HEAD / etc.)
#   - Documentation-only commits (*.md, LICENSE, .gitignore, .gitattributes)
set -euo pipefail

branch="$(git symbolic-ref --short -q HEAD 2>/dev/null || true)"
if [[ "${branch}" != "main" ]]; then
  exit 0
fi

if [[ "${PEERPOLIS_ALLOW_MAIN_COMMIT:-0}" == "1" ]]; then
  exit 0
fi

git_dir="$(git rev-parse --git-dir)"
for marker in MERGE_HEAD CHERRY_PICK_HEAD REVERT_HEAD; do
  if [[ -f "${git_dir}/${marker}" ]]; then
    exit 0
  fi
done

mapfile -t staged < <(git diff --cached --name-only --no-renames)
if [[ ${#staged[@]} -eq 0 ]]; then
  exit 0
fi

is_doc_only_path() {
  case "$1" in
    *.md|LICENSE|LICENSE.*|.gitignore|.gitattributes) return 0 ;;
    *) return 1 ;;
  esac
}

blocked=()
for path in "${staged[@]}"; do
  [[ -n "${path}" ]] || continue
  if ! is_doc_only_path "${path}"; then
    blocked+=("${path}")
  fi
done

if [[ ${#blocked[@]} -eq 0 ]]; then
  exit 0
fi

{
  echo "branch-guard: BLOCKED — direct non-doc commits to 'main' are disabled."
  echo "  Blocked staged file(s):"
  for path in "${blocked[@]}"; do
    echo "    - ${path}"
  done
  echo ""
  echo "  Start an isolated milestone branch + sibling worktree instead:"
  echo "    ./scripts/milestone.sh start <id> [slug]   (or: make milestone-start ID=<id>)"
  echo ""
  echo "  For intentional human hotfixes or housekeeping on 'main', override with:"
  echo "    PEERPOLIS_ALLOW_MAIN_COMMIT=1 git commit ..."
} >&2
exit 1
