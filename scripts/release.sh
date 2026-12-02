#!/usr/bin/env bash
# Reproducible cross-platform release packaging for PeerPolis.
#
# Produces CGO_ENABLED=0 archives for peerpolisd, peerpolis-cli, peerpolis-relay and
# peerpolis-tui on linux/amd64, linux/arm64, windows/amd64, and darwin/arm64, plus a
# sorted SHA256SUMS file. Optional signing hooks: SIGN_COSIGN=1 and/or SIGN_GPG=1.
set -euo pipefail

export TZ=UTC

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

OUT_DIR="${OUT_DIR:-${ROOT_DIR}/dist}"
VERSION="${VERSION:-$(git describe --tags --abbrev=0 2>/dev/null || echo "0.10.0-dev")}"
VERSION="${VERSION#v}"
COMMIT="${COMMIT:-$(git rev-parse --short=12 HEAD 2>/dev/null || echo unknown)}"
SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct 2>/dev/null || date +%s)}"
BUILD_DATE="${BUILD_DATE:-$(date -u -d "@${SOURCE_DATE_EPOCH}" +%Y-%m-%dT%H:%M:%SZ)}"

COMMANDS=(peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui)
PLATFORMS=("linux/amd64" "linux/arm64" "windows/amd64" "darwin/arm64")

log() { printf '[release] %s\n' "$*" >&2; }
die() { printf '[release] ERROR: %s\n' "$*" >&2; exit 1; }

for tool in go tar gzip zip sha256sum; do
	command -v "$tool" >/dev/null 2>&1 || die "required tool not found: $tool"
done

LDFLAGS="-s -w -buildid= -X github.com/peerpolis/peerpolis/internal/version.Version=${VERSION} -X github.com/peerpolis/peerpolis/internal/version.Commit=${COMMIT} -X github.com/peerpolis/peerpolis/internal/version.BuildDate=${BUILD_DATE}"

log "version=${VERSION} commit=${COMMIT} build_date=${BUILD_DATE} source_date_epoch=${SOURCE_DATE_EPOCH}"
log "output=${OUT_DIR}"

rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/peerpolis-release.XXXXXX")"
trap 'rm -rf "$WORK_DIR"' EXIT INT TERM

prepare_stage() {
	local stage="$1"
	mkdir -p "$stage/packaging/systemd"
	cp LICENSE "$stage/LICENSE"
	cp SPEC.md "$stage/SPEC.md"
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

	base="peerpolis_${VERSION}_${goos}_${goarch}"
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
