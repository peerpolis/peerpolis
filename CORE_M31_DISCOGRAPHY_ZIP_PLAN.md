# Core M31 — Discography Archive (ZIP) Strategy (Design Only)

Status: **design decision**. Registered as `peerpolis/SPEC.md` §8 M31 (design only); implementation contract is frozen at the end of this document as **M31.1**. No production code in M31.
Date: 2026-12-10. Baseline: core `0.49.0`, `main` at `4244b8b`.

## 1. Problem

Some providers — archive.org first — distribute a release as **one `.zip`** whose only file entry is the archive itself. For audio items, the daemon today plans a **whole-ZIP download** (`TransportHTTPZip`, `internal/archive/plan.go:77-95`), stages it, and extracts the selected members (`internal/archive/zip.go`). Two consequences follow:

* to play track 1 of a 12-track, 300 MB discography, the daemon must transfer **the whole 300 MB** before extraction and playback;
* the `auto` planner explicitly prefers ZIP for multi-file selections (`internal/archive/plan.go:556-563`), so this is the default path, not an edge case.

For items whose `/metadata/<id>` lists individual files, the daemon already has a per-file HTTP option (`TransportHTTPFile`, `plan.go:66-76`) and downloads only what is needed. The gap is **ZIP-only items** (and the "select one file from a ZIP" case), where the archive is the only source.

## 2. Constraints and Invariants

| Constraint | Source |
| :--- | :--- |
| HTTPS-only, host allowlist, SSRF floor, redirect revalidation | `internal/httpsource` (M20) |
| ZIP caps: entries ≤ 5 000, file ≤ 8 GiB, total ≤ 40 GiB, ratio ≤ 100, central directory ≤ 32 MiB, depth ≤ 8, CRC verified, symlinks/devices rejected | `internal/archive/zip.go:23-33` |
| Range/resume with validators already implemented | `internal/httpsource/source.go:378` |
| Library ingestion stays `IngestStaged` + content identity; no second copy | `internal/library` (M19) |
| Public-swarm seeding stays reciprocal; matched HTTP seeding per file | `internal/archive` (M20.1) |
| No new third-party dependency without written justification | `peerpolis/AGENTS.md` §5 |
| No live network in tests | `peerpolis/AGENTS.md` §7 |

## 3. Alternatives

### A — Whole ZIP download + extract (today)

`GET zip` → stage whole file → `archive/zip` over the local file → extract selected members → ingest.

* Bytes to play track 1: **S** (ZIP size).
* Robustness: highest (plain sequential GET, resume works, no server Range requirement).
* Cost: unusable for "play one track" on large bundles; disk peak of S; extraction duplicates members temporarily.

### B — HTTP Range over the ZIP central directory, then per-member range fetch

Read the end-of-central-directory (EOCD/ZIP64) via bounded `Range` requests, parse the directory with `archive/zip` over an `io.ReaderAt` backed by range reads, then fetch only the selected members (`DataOffset` + compressed size), decompress (deflate/stored) and verify CRC.

* Bytes to play track 1: **CD_read + C₁ + overhead**, where `CD_read ≈ min(CD size, 32 MiB cap)` and `C₁` is the member size.
* Requires `Accept-Ranges: bytes`; handles ZIP64 and deflate; rejects encrypted entries; CRC valid only when the member is consumed to EOF (we always do).
* Risk: many small range requests if the `ReaderAt` is naive; mitigated by a block cache and readahead (see §4).

### C — Per-file metadata + direct file fetch (today, when available)

`/metadata/<id>` already returns per-file names, sizes and checksums; `TransportHTTPFile` fetches only those. No ZIP involved.

* Bytes to play track 1: **C₁** exactly; also the cleanest for seeding (file maps 1:1 to the archive torrent entry).
* Unavailable for ZIP-only items — this is the case M31.1 must solve.

### D — Hybrid: C → B → A

Use per-file entries when the item exposes them; otherwise use B when Range is supported and the directory is within caps; fall back to A when Range is unsupported, the directory is malformed/oversized, or the entry is encrypted.

## 4. Cost Model

Let `S` = ZIP size, `CD` = central-directory size, `B` = block size (64 KiB), `Cᵢ` = member size, `k` = selected members.

| Strategy | Bytes to play track 1 | Bytes for the whole album |
| :--- | :--- | :--- |
| A | `S` | `S` |
| B | `min(CD, 32 MiB) + C₁ + 2B` (EOCD tail + directory blocks + member blocks) | `min(CD, 32 MiB) + ΣCᵢ + 2kB` |
| C | `C₁` | `ΣCᵢ` |
| D | `C₁` (C) · `min(CD,32 MiB)+C₁+2B` (B) · `S` (A) | `ΣCᵢ` · `min(CD,32 MiB)+ΣCᵢ+2kB` · `S` |

Decision rule: **B dominates A in bytes for any selection smaller than the archive**, and its overhead is bounded by the central directory plus two blocks per member. B is therefore the right default for ZIP-only items; A survives only as the no-Range/malformed/encrypted fallback. C dominates B when per-file metadata exists because it removes the directory read and the ZIP layer entirely.

The only scenario where A can beat B is a server whose Range implementation is slow per request (latency-bound). The measurement protocol below must record this; if it materialises, B keeps a **large sequential readahead** (e.g., 1 MiB) so member fetches behave like one ranged GET.

## 5. Format Handling (B)

* **EOCD/ZIP64:** `archive/zip.NewReader` over a windowed `io.ReaderAt`; it reads ≤ 65 536 bytes for EOCD, then the central directory (capped at 32 MiB by `ZipCaps.MaxCentralDirBytes`).
* **Compression:** `stored` and `deflate` accepted; any other method rejects the member with a stable reason; decompression is streamed through the existing bounded reader with `MaxFileBytes`/`MaxTotalBytes`/ratio enforcement.
* **CRC:** `zip.File.Open` validates CRC at member EOF; a truncated member fails the import, never silently ingests.
* **Encryption:** entry flag bit 0 set → `zip_member_encrypted`, no range fetch.
* **ZIP64 member sizes:** supported by `archive/zip`; sizes still pass the caps.
* **Resume:** member fetch resumes by offset with `If-Range`+ETag, reusing `internal/httpsource`; a member cannot be partially ingested (staging file is discarded on abort).
* **Data descriptor (bit 3):** sizes come from the central directory, so `DataOffset` is authoritative.

## 6. Recommendation

Adopt **D** with this fixed order inside the planner:

1. **C** (`TransportHTTPFile`) when the item lists per-file entries for the selected names — unchanged behaviour.
2. **B** (`TransportHTTPZipRange`, new) when the item is ZIP-only (or the selection requires members absent from the file list), the selection is a strict subset of the archive, a `Range` probe succeeds and the central directory is within caps. A single-member ZIP, or a selection covering essentially the whole archive, stays on A (see §8).
3. **A** (`TransportHTTPZip`) when B is unavailable or fails before any member is written; A remains the last resort and the explicit user choice.

Seeding: per-member ingestion preserves the M20.1 matched-HTTP seeding path; no full ZIP retention is required for ZIP-only items once members are individually ingestable.

## 7. Frozen M31.1 Contract

**Packages and files**

| File | Responsibility |
| :--- | :--- |
| `internal/httpsource/range_reader.go` (new) | `NewRangeReaderAt(ctx, url, size, opts) (io.ReaderAt, *RangeStats, error)`: windowed block cache (default 64 KiB blocks, 8 MiB cache), readahead 1 MiB, mutex-serialised `ReadAt`, `Close`, counters (`RangeRequests`, `RangeBytes`, `CacheHits`), reuse of `ErrRangeUnsupported`/validators/resume. |
| `internal/archive/zip_range.go` (new) | `OpenZipRange(ctx, item Item, caps ZipCaps) (*ZipRange, error)`; `Members() []ZipMember`; `OpenMember(name) (io.ReadCloser, error)`; validation (caps, encryption, names), CRC on full read; `ZipRange.Close`. |
| `internal/archive/plan.go` | Add `TransportHTTPZipRange` option with `EstimatedBytes = min(CD, 32 MiB) + selectedBytes + 2·block·len(selected)`, `Seedable` computed like ZIP, truthful `Reason` (`range_supported`, `range_unsupported`, `central_dir_invalid`, `selection_covers_archive`). Recommendation: C → B (strict subset) → A per §6 and §8. |
| `internal/archive/service.go` | Execute the new transport: open range, fetch only selected members into staging, ingest each via `IngestStaged`, per-file job progress, cancellation closes the reader; A fallback on pre-fetch failure. |
| `internal/config/` | `[archive] zip_range_enabled` (default true), `zip_range_block_bytes` (64 KiB), `zip_range_cache_bytes` (8 MiB), `zip_range_readahead_bytes` (1 MiB); validated ranges; restart-only. |
| `proto/peerpolis/v1/api.proto` | Additive `ARCHIVE_TRANSPORT_HTTP_ZIP_RANGE = …` and its string value; no new RPC (reuse `PlanArchiveItem`/`StartArchiveDownload`). |
| Tests | `internal/httpsource/range_reader_test.go`, `internal/archive/zip_range_test.go`, `internal/archive/plan_test.go` additions, service integration with an `httptest` ZIP server, gRPC mapping. |

**Error vocabulary (stable):** `zip_range_unsupported`, `zip_range_central_dir_invalid`, `zip_range_too_large`, `zip_member_not_found`, `zip_member_encrypted`, `zip_member_unsupported_method`, `zip_member_checksum_mismatch`.

**No migration.** Members land in `_staging`; the existing `archive_jobs`/`archive_job_files` tables carry per-file state; no new table or column is required.

**Verification (M31.1):** `TestM31ZipRangeReadsCentralDirectoryOnly`, `TestM31ZipRangeFetchesOnlySelectedMembers`, `TestM31ZipRangeFallsBackToFullZipWhenRangeUnsupported`, `TestM31ZipRangeRejectsEncryptedAndOversizedEntries`, `TestM31ZipRangeResumeAndCancellation`, `TestM31ZipRangeMatchedSeedingStillWorks`, `TestM31ZipRangePlanPrefersPerFileWhenAvailable`, plus the existing ZIP/plan/service suites, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

## 8. Measurement Results (gate satisfied 2026-12-10)

Protocol: `HEAD`, 64 KiB tail `Range`, central-directory `Range`, one member `Range`; `zlib` inflate and CRC32 verification. No media bytes are stored in this repository.

**Multi-member discography fixture** — archive.org `rik-batista-2020-paraiso-do-amor_202012`, `RIK BATISTA 2020 PARAISO DO AMOR.zip`: 100 128 294 B, 24 central-directory entries (15 audio), `Accept-Ranges: bytes`, central directory 3 324 B, tail 64 KiB.

| Selection | A bytes | B bytes | B/A | Latency observed |
| :--- | ---: | ---: | ---: | :--- |
| 1 track (`03.mp3`, 4 975 925 B compressed) | 100 128 294 | 5 044 815 | **5.04 %** | tail 2.04 s + directory 1.45 s + member 18.80 s |
| whole album (15 audio members) | 100 128 294 | 99 686 481 | **99.56 %** | — |

CRC verified on the fetched member; the directory and tail are inside the existing caps.

**Single-member fixture (control)** — `live-super-pop-live-in-fest-vol-3-05-06-2020`, 49 921 797 B, 1 entry: B/A = **1.0013**. As predicted, B has nothing to skip when the archive holds one member.

### Design refinement from the measurement

B must not be chosen merely because the item is ZIP-only. The planner rule is:

* **A** when the selection covers essentially the whole archive (`selectedBytes ≥ S − CD_read`), or the ZIP has a single member — the tail/directory read is pure overhead;
* **B** when the selection is a strict subset (`selectedBytes < S − CD_read`) and Range works and the directory is within caps;
* **C** keeps absolute priority whenever per-file metadata covers the selection.

**Acceptance:** first-track bytes 5.04 % ≤ 60 % — **pass**; album 99.56 % ≤ 100 % — no regression. Per-request latency (1.4–2.0 s) keeps the 1 MiB readahead mandatory for M31.1; the 18.8 s member fetch is bandwidth-bound on the measurement host and not a Range overhead.

## 9. Risks and Mitigations

| Risk | Mitigation |
| :--- | :--- |
| Range requests explode for a naive `ReadAt` | Block cache + 1 MiB readahead; counters asserted in tests (`RangeRequests` bounded for a member read). |
| Malicious/oversized central directory | Existing `MaxCentralDirBytes` cap, member count cap, no extraction to disk before validation. |
| Partial member ingested on abort | Staging file removed on any error; CRC checked before `IngestStaged`. |
| Planner regression for items with per-file entries | C keeps absolute priority; a plan test pins it. |
| Seeding regressions | Reuse matched-HTTP seeding per member; `Seedable`/`Reason` computed exactly as ZIP today; test with a mapped member. |
| ZIP bomb via deflate | Existing ratio/`MaxFileBytes`/`MaxTotalBytes` enforcement on the streaming decompressor. |
| Server lies about Range | `NewReader` failure → A fallback, never a half-read member. |

## 10. Review Gates

* No new dependency; only stdlib `archive/zip`, `net/http`.
* Caps unchanged; B adds no new disk path beyond `_staging`.
* `ShareMount` untouched; no library file deleted.
* No live network in tests; fixtures are generated `httptest` ZIPs.
* The planner's truthful `Reason` vocabulary is preserved (no silent downgrade).
* The measurement table in §8 is filled in the M31.1 PR description before code review.

## 11. Go / No-Go

**Go**, with the scope frozen in §7 and the measurement gate in §8. B is the only strategy that removes the "download the whole discography to play one track" failure while keeping A as the robustness fallback and C as the preferred path when metadata allows it. M31.1 stays a **core-only** milestone: no client change is needed because plans and jobs already flow through `archive.*` RPCs; the new transport appears as one more selectable option.

## 12. Open Decision Discovered During M31.1 — Planning ZIP-Only Items

The frozen contract assumes the planner can name the ZIP members it wants to fetch. The tree says otherwise:

* `ZipInfo` carries only `Available`, `Formats` and `Kind` (`internal/archive/types.go:122-126`); there is **no member list**.
* `planSelectFiles` selects exclusively from `item.Files` (`internal/archive/plan.go:141-185`), which for a ZIP-only upload contains no audio entries.
* Consequently, for the exact items M31.1 targets, `planItem` returns `no candidates` **before** any transport is chosen. The ranged transport cannot be selected today, even though the reader is implemented.
* `PlanItem` already receives `ctx` but ignores it (`internal/archive/client.go:761-765`), and `Provider.HTTP` is available (`client.go:70-71`).

### Options

| # | Design | Pros | Cons |
| :--- | :--- | :--- | :--- |
| **P1** | Enumerate at plan time: `PlanItem` probes EOCD + central directory (bounded, cached by identifier + size/ETag) when `item.Files` has no usable media, stores the members in `ZipInfo.Members`, and `planSelectFiles` falls back to media members | one place; clients unchanged; the plan is complete before download | `PlanItem` becomes network-dependent for ZIP-only items; cache invalidation; planning latency bounded by the 32 MiB directory cap |
| **P2** | Enumerate at service time: keep plans network-free; add `Provider.ListZipMembers` + an additive `archive.*` RPC, the client shows members, then `StartArchiveDownload` uses B | honest separation; the member list is cacheable and user-visible | new RPC + client work; contradicts "M31.1 is core-only" |
| **P3** | Defer: keep A for ZIP-only items and use B only when members are already known | no contract change | does not solve the stated problem |

### Recommendation

**P1**, with these bounds: one directory probe per `(identifier, size, ETag)` cached for 10 minutes, `RangeReaderAt` defaults (64 KiB blocks, 8 MiB cache, 1 MiB readahead), the existing `MaxCentralDirBytes`/entries caps, and a truthful `Reason` (`zip_members_enumerated`). `PlanItem`'s doc comment must stop claiming "no network calls" and say "no network calls unless a ZIP-only item needs its directory enumerated, bounded and cached". The M31.1 contract gains `ZipInfo.Members`, the plan fallback, and two tests: `TestM31ZipRangeEnumeratesMembersAtPlanTime`, `TestM31ZipRangePlanFallsBackToAWhenDirectoryUnreadable`.

P1 is a deliberate contract change (plan-time network), so it needs the architect's approval before implementation. P2 is the alternative if plan-time I/O is unacceptable.

