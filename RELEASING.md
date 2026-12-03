# Releasing PeerPolis Core

This document is the operational companion to `SPEC.md` §8 Milestone 15. Tags
and releases are human actions only; agents never create, move, delete, or push
tags.

## Version policy

- `VERSION` at the repository root is the **only** program-version source. It is
  a single bare `MAJOR.MINOR.PATCH` line, currently `0.15.0`.
- While `MAJOR` is `0`, each completed core milestone increments `MINOR` by one.
  Fixes after a release increment `PATCH` only.
- Development builds report `<version>+dev`. Only release builds (via
  `scripts/release.sh` or the Arch package) report the bare version.
- Never reuse, move, or delete a released tag. Ship a patch release instead.
- `SPEC.md`'s document revision is not the program version.

## Files and ownership

| File | Role | How it is kept in sync |
| :--- | :--- | :--- |
| `VERSION` | Source of truth | Edited by the milestone author. |
| `internal/version/version_gen.go` | Generated Go constant | `make version`; committed; checked by the exact Go test. |
| `internal/version/version.go` | Dev default (`releaseVersion + "+dev"`) | Checked by `make version-check`. |
| `packaging/arch/PKGBUILD` | Arch/AUR package version | Hand-updated; checked by `make version-check` and `prepare()`. |
| `CHANGELOG.md` | Human-readable release history | Updated in the same commit; current heading checked. |
| `.github/workflows/*.yml` | CI and tag/release guards | Validated by `make version-check`. |
| `RELEASING.md` | This checklist | Updated when the process changes. |

`make version` rewrites **only** `internal/version/version_gen.go`. It does not
edit `VERSION`, the PKGBUILD, the changelog, or the workflows.

## Bumping the version

1. Edit `VERSION` to the new bare version.
2. Run `make version` to regenerate `internal/version/version_gen.go`.
3. Update the `pkgver` line in `packaging/arch/PKGBUILD`.
4. Add the milestone/fix entry to `CHANGELOG.md`.
5. Run `make version-check`; fix every reported drift.
6. Commit all of the above together. Do not hand-edit the generated Go file.

## Development and release rendering

| Build | Version | Command |
| :--- | :--- | :--- |
| Local / chaos image | `0.15.0+dev` | `make bin`, `go build`, `docker build` |
| Release | `0.15.0` | `scripts/release.sh` (tagged) |
| Arch package | `0.15.0` | `makepkg` from the `v0.15.0` source archive |

Local binaries inject `Commit` and `BuildDate`; plain `go build` leaves them as
`unknown`. Release artifacts must be produced by `scripts/release.sh` with a
human-created tag matching `VERSION`.

## Pre-release checklist

Run from the repository root on the intended commit:

```bash
git status --short
make version-check
make version && git diff --exit-code -- internal/version/version_gen.go
make proto-check
gofmt -s -w . && test -z "$(gofmt -l .)"
go vet ./...
CGO_ENABLED=0 go build ./...
CGO_ENABLED=0 go test -count=1 ./...
go test -race -count=1 ./internal/... ./cmd/...
make bin
./bin/peerpolisd --version
./bin/peerpolis-cli --version
./bin/peerpolis-relay --version
./bin/peerpolis-tui --version
make version-surfaces
./scripts/release.sh --print-version
```

Then run an untagged local dry run:

```bash
./scripts/release.sh
ls dist/peerpolis_<version>_*
(cd dist && sha256sum -c SHA256SUMS)
```

The dry run logs an untagged warning and does not publish anything. Inspect the
archive names and checksums. If you run it twice with the same
`SOURCE_DATE_EPOCH`, the `SHA256SUMS` should match.

## Tagging (human only)

1. Confirm the milestone is merged and the pre-release checklist passed.
2. Confirm `git tag --points-at HEAD` is empty.
3. Create an annotated/signed tag on that exact commit:

   ```bash
   git tag -s v0.15.0 -m "PeerPolis v0.15.0 — Milestone 15"
   ```

   Use `git tag -a` only if no signing key is available; never a bare
   lightweight tag.
4. Verify `git tag --points-at HEAD` shows exactly `v0.15.0`.
5. Push the tag as the human release manager. The tag push triggers the release
   workflow; agents never push.

## Release workflow expectations

The `verify` job runs the normal checks, `make version-check`, the generator
idempotency check, and `scripts/version-check.sh --tag "$GITHUB_REF_NAME"` for
tag events. The `release` job builds with `--require-tag`, verifies `SHA256SUMS`,
checks that four archives exist, extracts the linux/amd64 archive and runs all
four binaries expecting the bare release version, then publishes. Publishing is
gated to a tag **push**; `workflow_dispatch` is build/sign/upload only.

The release job also runs the tag guard immediately before
`gh release create`, which uses `--verify-tag`.

## Post-release checks

- Download one archive per platform and run `--version`; expect the bare
  version plus a non-unknown commit/date.
- Query `GetNodeStatus.version` from a running daemon; expect the same bare
  version.
- Confirm the GitHub release lists all archives and `SHA256SUMS`.
- AUR submission, `.SRCINFO` generation, and checksum pinning are separate human
  follow-ups outside this milestone. The repository keeps
  `sha256sums=('SKIP')` in the template; do not treat that as integrity
  verification.
- Leave `VERSION` at the released value until the next milestone is complete.

## Client compatibility note (peerpolis-music M17)

`PingResponse.version` and `GetNodeStatusResponse.version` return SemVer with
`+dev` build metadata for development daemons. Build metadata is ignored by
SemVer precedence, so a client must not use a plain `>=`/`==` constraint to
distinguish development from release. Parse the version explicitly, compare the
`MAJOR.MINOR.PATCH` core for compatibility, treat `+dev` as a channel marker, and
handle `Unimplemented`/unknown fields rather than treating the version string as
an authenticated capability.
