#!/usr/bin/env bash
# Reproducible cross-platform release packaging for PeerPolis.
#
# Produces CGO_ENABLED=0 archives for peerpolisd, peerpolis-cli, peerpolis-relay and
# peerpolis-tui on linux/amd64, linux/arm64, windows/amd64, and darwin/arm64, plus a
# sorted SHA256SUMS file. Optional signing hooks: SIGN_COSIGN=1 and/or SIGN_GPG=1.
#
# Usage:
#   scripts/release.sh                     # tagged build, or an untagged local dry run
#   scripts/release.sh --print-version     # print VERSION and exit
#   scripts/release.sh --require-tag       # fail unless HEAD has the matching v* tag
set -euo pipefail

export TZ=UTC

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

OUT_DIR="${OUT_DIR:-${ROOT_DIR}/dist}"
REQUIRE_TAG=0
PRINT_VERSION=0

log() { printf '[release] %s\n' "$*" >&2; }
die() { printf '[release] ERROR: %s\n' "$*" >&2; exit 1; }
format_utc() {
  local epoch="$1"
  if date -u -d "@${epoch}" +%Y-%m-%dT%H:%M:%SZ >/dev/null 2>&1; then
    date -u -d "@${epoch}" +%Y-%m-%dT%H:%M:%SZ
  else
    date -u -r "${epoch}" +%Y-%m-%dT%H:%M:%SZ
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --print-version) PRINT_VERSION=1 ;;
    --require-tag) REQUIRE_TAG=1 ;;
    -h|--help)
      sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      die "unknown argument: $1"
      ;;
  esac
  shift
done

if [[ -n "${VERSION:-}" ]]; then
  die "VERSION environment override is not supported; edit the VERSION file."
fi
if [[ -n "${COMMIT:-}" ]]; then
  die "COMMIT environment override is not supported; the commit comes from Git."
fi
if [[ -n "${BUILD_DATE:-}" ]]; then
  die "BUILD_DATE environment override is not supported; it derives from SOURCE_DATE_EPOCH."
fi

[[ -f VERSION ]] || die "VERSION file not found at $ROOT_DIR/VERSION"
[[ "$(wc -l < VERSION | tr -d ' ')" == "1" ]] || die "VERSION must contain exactly one LF-terminated line"
[[ "$(tail -c 1 VERSION | od -An -t u1 | tr -d ' \n')" == "10" ]] || die "VERSION must end with a single LF"
if LC_ALL=C grep -q $'\r' VERSION; then
  die "VERSION must use LF line endings (CR found)"
fi
if [[ "$(head -c 3 VERSION | od -An -t x1 | tr -d ' \n')" == "efbbbf" ]]; then
  die "VERSION must not contain a UTF-8 BOM"
fi

RELEASE_VERSION="$(sed -n '1p' VERSION)"
if [[ ! "$RELEASE_VERSION" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
  die "VERSION must be bare MAJOR.MINOR.PATCH (got '$RELEASE_VERSION'); no leading 'v', '-dev', or '+dev'"
fi

if [[ "$PRINT_VERSION" -eq 1 ]]; then
  printf '%s\n' "$RELEASE_VERSION"
  exit 0
fi

./scripts/version-check.sh

HEAD_COMMIT="$(git rev-parse --short=12 HEAD 2>/dev/null || true)"
[[ -n "$HEAD_COMMIT" ]] || die "not a Git checkout; release builds require committed source"

if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
  die "working tree has uncommitted tracked changes; commit or stash before release"
fi

TAG_LIST="$(git tag --points-at HEAD -l 'v*' || true)"
if [[ -n "$TAG_LIST" ]]; then
  TAG_COUNT="$(printf '%s\n' "$TAG_LIST" | wc -l | tr -d ' ')"
  [[ "$TAG_COUNT" -eq 1 ]] || die "multiple v* tags point at HEAD: $(printf '%s' "$TAG_LIST" | tr '\n' ' ')"
  TAG_NAME="$(printf '%s\n' "$TAG_LIST" | sed -n '1p')"
  [[ "$TAG_NAME" == "v${RELEASE_VERSION}" ]] || die "tag '${TAG_NAME}' does not match VERSION '${RELEASE_VERSION}'"
  log "tag=${TAG_NAME}"
elif [[ "$REQUIRE_TAG" -eq 1 ]]; then
  die "no v* tag points at HEAD; create v${RELEASE_VERSION} first"
else
  log "WARNING: HEAD is not tagged; building ${RELEASE_VERSION} as a local dry run"
fi

SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct)}"
[[ "$SOURCE_DATE_EPOCH" =~ ^[0-9]+$ ]] || die "SOURCE_DATE_EPOCH must be a non-negative integer"
BUILD_DATE="$(format_utc "$SOURCE_DATE_EPOCH")" || die "cannot format SOURCE_DATE_EPOCH"
COMMIT="$HEAD_COMMIT"

case "$OUT_DIR" in
  /|.|..|"$ROOT_DIR"|"$ROOT_DIR/.."|"${HOME:-}")
    die "refusing to remove unsafe OUT_DIR: $OUT_DIR"
    ;;
esac
[[ "$OUT_DIR" == /* ]] || die "OUT_DIR must be an absolute path"

COMMANDS=(peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui)
PLATFORMS=("linux/amd64" "linux/arm64" "windows/amd64" "darwin/arm64")

for tool in go tar gzip zip sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || die "required tool not found: $tool"
done

LDFLAGS="-s -w -buildid= -X github.com/peerpolis/peerpolis/internal/version.Version=${RELEASE_VERSION} -X github.com/peerpolis/peerpolis/internal/version.Commit=${COMMIT} -X github.com/peerpolis/peerpolis/internal/version.BuildDate=${BUILD_DATE}"
case "$LDFLAGS" in
  *"-X github.com/peerpolis/peerpolis/internal/version.Version=${RELEASE_VERSION}"*) ;;
  *) die "internal error: release LDFLAGS do not inject Version=${RELEASE_VERSION}" ;;
esac

log "version=${RELEASE_VERSION} commit=${COMMIT} build_date=${BUILD_DATE} source_date_epoch=${SOURCE_DATE_EPOCH}"
log "output=${OUT_DIR}"

rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/peerpolis-release.XXXXXX")"
trap 'rm -rf "$WORK_DIR"' EXIT INT TERM

prepare_stage() {
  local stage="$1"
  mkdir -p "$stage/packaging/systemd"
  cp LICENSE SPEC.md VERSION CHANGELOG.md "$stage/"
  if [[ -f README.md ]]; then
    cp README.md "$stage/README.md"
  fi
  cp packaging/systemd/*.service "$stage/packaging/systemd/"
}

for platform in "${PLATFORMS[@]}"; do
  goos="${platform%/*}"
  goarch="${platform#*/}"
  stage="${WORK_DIR}/${goos}-${goarch}"
  prepare_stage "$stage"

  for cmd in "${COMMANDS[@]}"; do
    binary="$cmd"
    if [[ "$goos" == "windows" ]]; then
      binary="${cmd}.exe"
    fi
    GOOS="$goos" GOARCH="$goarch" CGO_ENABLED=0 \
      go build -trimpath -buildvcs=false -ldflags "$LDFLAGS" -o "$stage/$binary" "./cmd/$cmd"
  done

  # Normalize every staged file to the reproducible source timestamp.
  find "$stage" -exec touch -h -d "@${SOURCE_DATE_EPOCH}" {} +

  base="peerpolis_${RELEASE_VERSION}_${goos}_${goarch}"
  if [[ "$goos" == "windows" ]]; then
    archive="${OUT_DIR}/${base}.zip"
    (
      cd "$stage"
      find . -type f -printf '%P\n' | LC_ALL=C sort | zip -X -q "$archive" -@
    )
  else
    archive="${OUT_DIR}/${base}.tar.gz"
    (
      cd "$stage"
      find . -type f -printf '%P\n' | LC_ALL=C sort |
        tar --format=gnu --sort=name --mtime="@${SOURCE_DATE_EPOCH}" \
          --owner=0 --group=0 --numeric-owner -cf - -T - |
        gzip -n
    ) >"$archive"
  fi
  log "built $(basename "$archive")"
done

(
  cd "$OUT_DIR"
  for artifact in *.tar.gz *.zip; do
    [[ -e "$artifact" ]] || continue
    sha256sum "$artifact"
  done | LC_ALL=C sort -k2
) >"$OUT_DIR/SHA256SUMS"

if [[ "${SIGN_COSIGN:-0}" == "1" ]]; then
  command -v cosign >/dev/null 2>&1 || die "SIGN_COSIGN=1 but cosign is not installed"
  for artifact in "$OUT_DIR"/*.tar.gz "$OUT_DIR"/*.zip; do
    [[ -e "$artifact" ]] || continue
    log "cosign sign-blob $(basename "$artifact")"
    cosign sign-blob --yes --bundle "${artifact}.cosign.bundle" "$artifact" >/dev/null
  done
fi

if [[ "${SIGN_GPG:-0}" == "1" ]]; then
  command -v gpg >/dev/null 2>&1 || die "SIGN_GPG=1 but gpg is not installed"
  for artifact in "$OUT_DIR"/*.tar.gz "$OUT_DIR"/*.zip; do
    [[ -e "$artifact" ]] || continue
    log "gpg sign $(basename "$artifact")"
    gpg --batch --yes --armor --detach-sign -o "${artifact}.asc" "$artifact"
  done
fi

log "release artifacts:"
ls -l "$OUT_DIR"
log "done"
