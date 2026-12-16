# Changelog

All notable changes to PeerPolis Core are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).


## [0.67.0] - 2026-12-16

### Milestone

- [Core M45 — YouTube Music Automix Radio (RDAMVM) RPC](SPEC.md#milestone-45-core-repo-youtube-music-automix-radio-rdamvm-rpc)

### Added

- Additive `GetYouTubeAutomix(GetYouTubeAutomixRequest) -> GetYouTubeAutomixResponse`
  gRPC RPC with `video_id`, `limit` (default 25, max 100), ordered
  `YouTubeCandidate` tracks, `playlist_id` (`RDAMVM<video_id>`) and a sanitized
  `warning`.
- Pure-Go InnerTube `WEB_REMIX` `/youtubei/v1/next` automix parser
  (`internal/youtubesource/automix.go`) gated only by `YouTubeConfig.Enabled`
  (no `yt-dlp` binary requirement, no downloads, no stream URLs), filtering the
  seed video id, malformed/control-character entries and duplicates while
  preserving queue order.
- `peerpolis-cli youtube automix <video_id> [--limit N]` read-only parity
  command.
- HTTP 429/5xx responses from the InnerTube client now wrap `ErrRateLimited` /
  `ErrUpstream` so gRPC callers receive `ResourceExhausted` / `Unavailable`.

### Verification

- `TestM45YouTubeAutomixParsesRadioPanelAndFiltersSeed`,
  `TestM45YouTubeAutomixCapsLimitAndRejectsInvalidVideoID`,
  `TestM45YouTubeAutomixDisabledAndHTTPErrorMapping`,
  `TestM45YouTubeAutomixEmptyPanelReturnsWarningWithoutLeak`,
  `TestM45YouTubeAutomixGRPCContract`, `CGO_ENABLED=0`, `-race`,
  `make proto-check`, `make version-check`, `make verify`.

## [0.66.0] - 2026-12-15

### Milestone

- [Core M44 — Download Source Provenance, Zero-Copy External Reciprocal Seeding & Library Source Stats](SPEC.md#milestone-44-core-repo-download-source-provenance-zero-copy-external-reciprocal-seeding--library-source-stats)

### Added

- Append-only migration `017_library_provenance_seeding.sql` with
  `library_item_provenance` and `library_seed_links` (both `ON DELETE CASCADE`
  on `library_items(content_id)`), plus strict provenance sanitization/normalization
  and upgrade-only semantics in `internal/library/provenance.go`.
- Additive proto contract: `LibraryProvenanceHint`, optional `provenance` on
  `OpenExternalPublicStreamRequest` (6), `OpenDebridPublicStreamRequest` (11)
  and `PinLibraryItemsRequest` (6), `LibraryItemInfo` fields 24–27
  (`provenance`, `seeding_active`, `uploaded_bytes`, `seed_links_count`), and
  read-only `GetLibrarySourceStats` RPC with redacted per-source quality and
  reciprocal seeding aggregates.
- Zero-copy read-only `libraryBackedSeedStorage` over canonical library files
  (BitTorrent v1, v2 and hybrid, boundary-piece safety, lazy read-only file
  opens, read-only writes rejected) and `ReconcileLibraryExternalSeeds` lifecycle
  controller with configurable active cap (default 32), conflict handoff,
  `SeedGoalPolicy` integration, periodic 60 s counter flush, and graceful
  shutdown flush.
- Durable verified metainfo retention under `manifests/` plus `library_seed_links`
  recording from external/Debrid fill promotion, archive ingest/seeding and
  `PinLibraryItems`; 40-char v1 external `info_hash` + `file_index` pinning now
  resolves durable links or promotes an active verified external/Debrid file on
  demand through the M43 verification path.

### Changed

- `LibraryItemInfo` responses include persisted provenance and live reciprocal
  seeding state; unpin/GC cascade removes dead seed links and reconciler drops
  the mounted seeder cleanly.
- `SeedGoalPolicy` ratio helpers treat a non-positive ratio as undefined and
  report mode-appropriate pause reasons for time/ratio/either/both goals.
- Archive ingestion records sanitized `archive_org` / `Internet Archive`
  provenance and durable `archive` seed links for seedable library files.

### Fixed

- Made the existing M29 YouTube search hydration test hermetic by disabling
  live InnerTube network access in its fixture.
- External/debrid/archive fills no longer lose reciprocal seeding when
  `CleanStreamCache` evicts `stream_cache` or when the daemon restarts; canonical
  library files are never copied or hardlinked into `stream_cache` for
  persistent seeding.
- Partial multi-file v1 torrents keep pieces overlapping unheld sibling files
  incomplete and never advertise or download them (`DisallowDataDownload: true`,
  `DisallowDataUpload: false`).

### Verification

- `TestM44LibraryProvenancePersistedAndSanitized`,
  `TestM44ExternalV1AndV2LibrarySeedLinksSurviveRestartAndCacheClean`,
  `TestM44PersistedSeedCountersAndGoalEnforcement`,
  `TestM44PinLibraryItemsAcceptsExternalV1Hash`,
  `TestM44LibrarySeedStorageBoundaryPiecesAreNotAdvertised`,
  `TestM44PureV2LibrarySeedMountVerifiesPieceLayers`,
  `TestM44NodeStartupReconcileAndShutdownFlush`, full package regressions,
  `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`,
  `make verify`.

## [0.65.0] - 2026-12-15

### Milestone

- [Core M43 — Download Integrity, Concurrency Isolation & Promotion Hash Verification](SPEC.md#milestone-43-core-repo-download-integrity-concurrency-isolation--promotion-hash-verification)

### Added

- `internal/library/verify.go` with `IdentityAndPiecesRoot` (single-pass SHA-256
  `ContentID` + BEP 52 16 KiB-block Merkle root), `ValidateAudioFileIntegrity` /
  `ValidateStagedAudioContainer`, and exported errors `ErrPiecesRootMismatch`,
  `ErrCorruptMedia`, and `ErrSizeMismatch`.

### Changed

- `OpenExternalPublicStream` now coalesces concurrent opens for the same
  info-hash through a per-hash single-flight barrier (`openingExternal`). Only
  the single owner creates and may clean up the external cache directory;
  non-new torrents and swarms owned by another goroutine never trigger
  `os.RemoveAll(cacheDir)`.
- `httpsource.Client.Download` serializes downloads targeting the same canonical
  destination via a ref-counted per-`DestPath` lock table, derives the expected
  size from `ExpectedSize`, `Content-Range`, `Content-Length`, or the probe, and
  rejects short/truncated reads with `ErrSizeMismatch` without renaming `.part`
  to the destination.
- `archive.ZipRange.FetchMember` extracts into a unique adjacent temp file,
  validates the uncompressed size, fsyncs, and atomically renames into place so
  failed extractions never leave a truncated destination.

### Fixed

- External fill promotion now re-verifies on-disk piece hashes with
  `VerifyDataContext` before linking/copying a completed file into library
  staging, aborting with `integrity_check_failed` instead of trusting stale
  in-memory piece completion.
- `library.Service.Promote` verifies a supplied 32-byte BEP 52 `PiecesRoot`,
  checks the staged expected size, and validates audio container headers
  (rejecting empty, all-zero, HTML/XML error payloads, and corrupt known audio
  headers) before `moveIntoPlace`, discarding rejected staged files without
  indexing them.

### Verification

- `TestM43ConcurrentExternalOpenNeverWipesCacheDir`,
  `TestM43HTTPSourceSerializesSameDestinationPart`,
  `TestM43ZipRangeExtractsAtomically`,
  `TestM43PromoteRejectsPiecesRootMismatchAndCorruptAudio`,
  `TestM43ExternalFillPromotionVerifiesOnDiskBeforePromoting`, full package
  regressions, `CGO_ENABLED=0`, `-race`, `make proto-check`,
  `make version-check`, `make verify`.

## [0.64.0] - 2026-12-14

### Milestone

- [Core M34.4 — Cast Proxy Streaming, Track Artwork & LAN Interface Ordering](SPEC.md#milestone-344-core-repo-cast-proxy-streaming-track-artwork--lan-interface-ordering)

### Added

- Additive `art_bytes` (field 4) and `art_mime` (field 5) on
  `RegisterCastStreamRequest`, and `art_path` (field 3) on
  `RegisterCastStreamResponse`, for optional non-library cast cover art.
- Bounded `/cast-art/<token>` HTTP endpoint served under the LAN/CIDR peer
  guard with full media CORS (`OPTIONS` 204, `GET`/`HEAD`,
  `Cache-Control: private, max-age=300`, `X-Content-Type-Options: nosniff`,
  `ETag`), magic-byte validation (JPEG/PNG/WebP only; `art_mime` hint is not
  trusted), hard 512 KiB per-entry cap, 2 h TTL, and 64-entry eviction cap.
- Track object ID artwork resolution on `/art/tr<hash>`, mapping the track to
  its `library.AlbumGroup` and serving real, embedded, or placeholder artwork
  with the M34.1 media CORS contract.

### Changed

- `MediaServer.LANURLs()` enumerates `net.Interfaces()` and ranks physical
  routable IPv4 interfaces ahead of virtual bridges and tunnels (`docker*`,
  `virbr*`, `br-*`, `veth*`, `cni*`, `flannel*`, `podman*`, `tailscale*`,
  `wg*`, `tun*`, `tap*`, `utun*`, `zt*`, `lxc*`, `lxd*`, `vboxnet*`, `vmnet*`)
  while preserving all valid non-loopback IPv4 URLs and deduplication.

### Fixed

- Eliminated the 30-second mid-track cast stream cutoff on `/cast/<token>`:
  `castClient` now uses `Timeout: 0` with `DialContext` timeout `5s` and
  `ResponseHeaderTimeout: 15s`, and `handleCastStream` uses `r.Context()`
  directly instead of a 30-second total body timeout so full-length non-library
  streams complete while stalled clients remain bounded by the 90 s
  `mediaServerStallWriter` and stalled upstream headers abort cleanly with 502.

### Verification

- `TestM34_4CastStreamProxyDoesNotAbortAfterHeaderTimeout`,
  `TestM34_4CastStreamAllowsParallelRangeProbes`,
  `TestM34_4TrackObjectIDServesAlbumArtWithCORS`,
  `TestM34_4CastArtValidatesMagicCapsAndCORS`,
  `TestM34_4LANURLsPrefersPhysicalOverVirtualInterfaces`, the full M34 suite,
  `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`,
  `make verify`.

## [0.63.0] - 2026-12-13

### Milestone

- [Core M40 — Swarm Bottleneck Display Metadata](SPEC.md#milestone-40-core-repo-swarm-bottleneck-display-metadata)

### Added

- Additive `display_title`, `display_artist` and `display_album` on
  `SwarmBottleneckSummary` (fields 14-16). They are display-only hints for
  group/pool content the client index cannot resolve: no MBID, no navigation and
  no "Open album" capability; an older daemon leaves them empty.
- Values come only from the already-published `ContentManifest` of the exact
  `(group_id, info_hash_v2)` pair (`MANIFEST_PUBLISH` or `CHANNEL_RELEASE`):
  `ContentManifest.title`, then a single-file `tags["title"]`, then a multi-file
  unanimous `tags["album"]`; artist and album require unanimous tags. The library
  album sidecar is not a source.
- One bounded batch lookup per diagnostics snapshot (`ORDER BY rowid DESC
  LIMIT 256`, at most 8 groups and 64 swarms, 250 ms budget) with a bounded
  positive/negative TTL cache, so no per-swarm query or N+1 lookup is added.
- Every value is redacted: paths (including `/`, `\`, `~`), URLs, magnet/file
  schemes, control/bidi characters, hash- and filename-shaped values and values
  over 120 runes/512 bytes are omitted. Fields are filled only when the manifest
  visibility matches the running swarm's visibility and plane; mismatches and
  ineligible swarms stay empty.

### Verification

- `TestM40SwarmBottleneckDisplayFields`,
  `TestM40DisplayFieldsBoundedAndRedacted`,
  `TestM40DisplayMetadataVisibilityMatrix`,
  `TestM40DisplayMetadataBatchAndCache`, `TestM40ManifestBatchLookup`,
  `TestM40ManifestBatchLookupBoundedAndCanceled`,
  `TestM40GetDiagnosticsDisplayFields`, `TestM40SwarmBottleneckSummaryContract`;
  `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`,
  `make verify`.

## [0.62.0] - 2026-12-13

### Milestone

- [Core M42 — Cross-Device Library Inventory State](SPEC.md#milestone-42-core-repo-cross-device-library-inventory-state)

### Added

- Additive `LibraryInventoryEntryV1`/`LibraryInventoryStateV1` messages and the
  `PublishLibraryInventoryState`/`GetLibraryInventoryState` RPCs. A device
  publishes a bounded snapshot of its verified offline library into the Tier 0
  self-group; other devices read the latest inventory per device.
- Entries carry display metadata, size, codec/bitrate/sample rate/bit depth/
  channels, pin kind, version count and verification time only. No filesystem
  path, stream URL, magnet, token, info hash or pieces root is accepted.
- Daemon-owned identity and revision are always overwritten; duplicate track
  keys, control characters, URL/path-bearing text and out-of-range values are
  rejected invalid-argument. Identical snapshots within 30 s are throttled.
- `GetLibraryInventoryState` returns the latest state per device, newest first,
  drops states older than the requested window (default 30 days, max 365),
  omits revoked devices and re-validates stored payloads before returning them.

### Verification

- `TestM42LibraryInventoryValidation`,
  `TestM42LibraryInventoryLatestPerDeviceAndExpiry`,
  `TestM42LibraryInventoryRevokedDeviceOmitted`,
  `TestM42LibraryInventoryNoSecretsInPayload`, `TestM42LibraryInventoryGRPC`,
  `TestM42LibraryInventoryThrottledAndValidated`; `CGO_ENABLED=0`, `-race`,
  `make proto-check`, `make version-check`, `make verify`.

## [0.61.0] - 2026-12-12

### Milestone

- [Core M39 — Dual-Stack IPv6/IPv4 Preference](SPEC.md#milestone-39-core-repo-dual-stack-ipv6ipv4-preference)

### Added

- `[network] ip_preference` (`auto`/`ipv4`/`ipv6`, default auto, restart-only):
  filters explicit listen addresses to the preferred family, uses IPv6 wildcard
  listeners when the host has a global IPv6 address, ranks announced addresses
  and dial candidates for the preferred family, and falls back to all families
  when the preference has no usable address.
- `NetworkPolicy.ip_preference` plus read-only `ip_fallback`,
  `listen_families` and `announce_families`; `SetNetworkPolicy` persists the
  preference and returns `restart_required=true` instead of applying it live.
- `peerpolis-cli network set --ip-preference` and the families/fallback line in
  `network show|status`.

### Verification

- `TestM39ListenFamilyFiltering`, `TestM39DialRankingPrefersFamily`,
  `TestM39FamiliesAreDistinctAndSorted`, `TestM39NormalizePreference`,
  `TestM39IPPreferenceNormalizeAndValidate`; `CGO_ENABLED=0`, `-race`,
  `make proto-check`, `make version-check`, `make verify` pass.

## [0.60.0] - 2026-12-12

### Milestone

Core Milestone 34.3 — Cast Stream Proxy for Non-Library Tracks
([SPEC.md §8 M34.3](SPEC.md#milestone-343-core-repo-cast-stream-proxy-for-non-library-tracks)).

### Added

- Additive `RegisterCastStream(stream_url, content_type)` RPC and a
  `/cast/<token>` route on the M34 media server. The client registers the
  daemon stream URL of the track that is playing locally (YouTube, torrent or
  external source) and hands the returned LAN URL to the receiver, so casting no
  longer requires the track to be in the shared library. The proxy passes
  `GET`/`HEAD`/`Range` through with the media CORS contract and answers `404`
  for unknown or expired tokens.

### Security

- Tokens are 128-bit random, expire after 2 hours, and are capped at 64 live
  entries. Registration only accepts `http://<daemon-stream-base>/stream/...`
  URLs: arbitrary loopback/admin services, foreign ports, HTTPS and other paths
  are rejected; the existing LAN/CIDR peer guard still applies.

### Verification

- `TestM34_3CastStreamProxyRangeAndExpiry`,
  `TestM34_3CastStreamRejectsForeignURLs`, the full M34 suite, `CGO_ENABLED=0`,
  `-race`, `make proto-check`, `make version-check`, `make verify`.

## [0.59.0] - 2026-12-11

### Milestone

Core Milestone 34.2 — Casting-ready Media Server Defaults
([SPEC.md §8 M34.2](SPEC.md#milestone-342-core-repo-casting-ready-media-server-defaults)).

### Changed

- The media server is **enabled by default** (`[mediaserver] enabled = true`,
  `allow_lan = true`, `bind = "0.0.0.0:0"`), so the desktop client can cast to
  Chromecast/Google TV without a manual config edit. The default port is
  ephemeral; `GetMediaServerInfo` reports the bound port in `bind`/`lan_urls`.
  `dlna` stays `false` (Chromecast only needs the HTTP media/art faces) and
  `subsonic` stays `true`. The single `enabled = false` switch still turns the
  whole surface off, and the LAN/CIDR gate, read-only media/art faces, CORS
  contract and credential handling are unchanged.
- A daemon with no configured library root now logs a warning and skips the
  media server instead of failing startup.
- The `--enable-media-server` flag help now reflects the default-on behavior.

### Security

- This intentionally exposes the read-only `/media/` and `/art/` faces on the
  local network by default (loopback/RFC1918/ULA/link-local only; no WAN bind,
  no credentials on those faces). Operators who do not cast should set
  `[mediaserver] enabled = false`; the media server serves no data when off.

### Verification

- `TestM34DefaultEnabledForCasting`, `TestM34ConfigBackwardCompatibility`,
  `TestM34ConfigValidationMatrix`, the full M34 API suite, `CGO_ENABLED=0`,
  `-race`, `make version-check`, `make verify`.

## [0.58.0] - 2026-12-11

### Milestone

Milestone 38 (Core Repo) — Remote Player Registry & Command Stream, the daemon half of
client UI M70 ([SPEC.md §8 Milestone 38](SPEC.md#milestone-38-core-repo-remote-player-registry--command-stream-daemon-half-of-ui-m70)).

### Added

- **Remote player stream**: an additive `AttachRemotePlayer` bidirectional gRPC stream and a
  unary `ListRemotePlayers` probe. A connected client registers its local player with a
  bounded hello (device id/name/version/capabilities/state/consent grants), sends a
  heartbeat every 5 s, acks commands and reports local owner input. Players are marked
  offline after 15 s without a heartbeat and kept as a 10 min tombstone; a duplicate
  `device_id` supersedes the older session and carries its offline queue.
- **Consent per controller token**: grants for the `transport` and `volume` scopes are
  announced by the player, cached in memory and enforced at the proxy (`403
  consent_required` / `scope_denied`) before a command is written. Consent prompts are
  rate-limited (one per 60 s per controller, five pending per player, a 10 min suppression
  after a denial) and are never queued for an offline player.
- **Typed commands**: `play`, `pause`, `play_pause`, `next`, `prev`, `seek` and
  `set_volume`, with a server-minted command id, `client_command_id` idempotency (64-entry
  LRU for 5 min), a per-page monotonic sequence, a server-clamped TTL (≤60 s), single-flight
  delivery per player and truthful terminal statuses (`applied`, `rejected:<code>`,
  `expired`, `timeout`, `superseded`).
- **Single-controller lease**: a 20 s lease per player acquired by the first accepted
  command, renewed per command, transferred only by an explicit takeover, and preempted
  immediately by owner input (with a 20 s cooldown during which remote commands and
  takeovers are refused).
- **Expiring offline queue**: at most eight commands per player, a 60 s TTL and only the
  still-meaningful `pause` and `set_volume` actions. The queue is flushed FIFO after a
  reconnect, purged on owner input, consent/token revocation or a lease change, and an
  expired entry is reported (`410 expired`) and audited but never delivered. Nothing is
  persisted: a daemon restart drops the queue.
- **Console surface**: `GET /api/v1/players`, `GET /api/v1/players/{id}`, consent
  request/revoke, command submit/result and lease takeover, plus a `Players` view in the
  embedded console. The M35 footer player keeps playing in the browser and is now labelled
  "This browser".
- **Audit, status and metrics**: `player.command`, `player.consent.*` and `player.lease.*`
  audit rows (opaque player id only, never a title, artist, position or secret);
  player counters on `RemoteControlStatus`/diagnostics; `peerpolis_remote_players_online`,
  `peerpolis_remote_player_queue_depth` and `peerpolis_remote_player_commands_*` metrics.

### Changed

- `RemoteControlStatus` gains additive counters 15–19 for the player registry.
- Revoking a console token now also drops that controller's consent grants, lease, queue and
  pending command through a token-service hook, and notifies the affected players.

### Verification

- `TestM70PlayerPresenceAndCapabilities`, `TestM70ConsentRequiredBeforeCommand`,
  `TestM70OwnerPreemptsController`, `TestM70OfflineQueueExpires`,
  `TestM70NoCommandWithoutLease`, `TestM70DuplicateCommandIdempotent`,
  `TestM70PlayerReconnectSupersedesDuplicate`, `TestM70ReconnectFlushesUnexpiredQueue`,
  `TestM70HeartbeatTimeoutMarksOffline`, `TestM70ConsentRevocationDropsLease`,
  `TestM70TokenRevokeDropsController`, `TestM70QueueDropsNonIdempotentActions`,
  `TestM70QueueFull`, `TestM70SameTokenIsOneController`, `TestM70UnsupportedActionRejected`,
  `TestM70SeekOutOfRangeRejected`, `TestM70PlayerDisconnectMidCommand`,
  `TestM70RegistryRestartIsEmpty`, `TestM70CommandCapsAndValidation`,
  `TestM70ConsolePlayersViewAssets`; `CGO_ENABLED=0`, `-race`, `make proto-check`,
  `make version-check`, `make verify`.

## [0.57.1] - 2026-12-11

### Fixed

- YouTube Music no longer disappears for five minutes after one slow probe. The
  `yt-dlp --version` probe timeout was **5 s**; under CPU contention the process
  was killed (`signal: killed`) and the failure snapshot was cached for the full
  5-minute success TTL, so every search and open failed. The probe now allows
  **20 s**, failures are cached for **30 s** so a retry can recover, and
  concurrent probes are single-flighted instead of racing.

### Verification

- `TestProbeFailureUsesShortCacheTTL`, `go test ./internal/youtubesource/`,
  `CGO_ENABLED=0`, `-race`, `make version-check`, `make proto-check`, and
  `make verify` pass.

## [Unreleased]

### Changed

- Version policy: pre-1.0 milestones derive the next number with
  `scripts/next-version.sh` (`0.x` → `0.(x+1).0`, fixes → patch). `version-check`
  and the milestone landing gate reject `1.0.0` unless a human sets
  `PEERPOLIS_RELEASE_STAGE=stable`. Tooling-only landings keep `VERSION` with
  `PEERPOLIS_TOOLING_ONLY=1`.

## [0.61.2] - 2026-12-12

### Fixed

- Early YouTube playback now also works while yt-dlp writes the `.part` file.
  The staging scanner skipped `.part` (it is renamed only at completion), so the
  daemon still waited for the full download despite the growing-file reader.
  Partial files are now discovered and their media type is taken from the
  extension before `.part`.

### Verification

- `TestFindStagingMediaAcceptsPartFile`, `TestGrowingReaderFollowsDownload`,
  `go test ./internal/youtubesource/`, `CGO_ENABLED=0`, `-race`, and
  `make verify` pass.

## [0.61.1] - 2026-12-12

### Fixed

- YouTube Music playback now starts from the staging file while the CDN
  fallback download is still running. When the direct stream is blocked (HTTP
  403), the daemon previously waited for the full download and library import
  before returning a stream URL; it now serves the growing file, with forward
  seeks waiting for the requested bytes. Completed downloads still resolve to
  the canonical library file.

### Verification

- `TestGrowingReaderFollowsDownload`, `TestGrowingReaderSeekWaitsForGrowth`,
  `go test ./internal/youtubesource/`, `CGO_ENABLED=0`, `-race`, and
  `make verify` pass.

### Fixed

- The YouTube log/diagnostics redaction test now forces the yt-dlp path, so it no
  longer depends on the YouTube Music innertube probe failing; test-only, no
  shipped behaviour changed.

### Documentation

- Delivered the **M37 cross-device continuity design** (`CORE_M37_CROSS_DEVICE_CONTINUITY_DESIGN.md`): go, staged as M37.1 (durable `CONTINUITY_STATE` events in the encrypted Tier 0 DAG + additive `GetContinuityState`) and UI M71 (device list, continue prompt); live handoff stays deferred. Registered **M37.1** in `SPEC.md` §8. Documentation only — no shipped behaviour changed.
- Registered Milestones **33** (P2P network controls and transfer governance),
  **34** (DLNA/UPnP AV and Subsonic-compatible media server), **35** (remote control
  API and headless web UI), **36** (library curation and portable backup) and **37**
  (cross-device continuity, design only) from the feature gap analysis
  (`FEATURE_GAP_ANALYSIS.md`). Documentation only — no shipped behaviour changed.
- Registered **Milestone 32** (core): read-only per-swarm peer detail telemetry
  (`ListSwarmPeers`) for the client Transfers surface. Documentation only — no shipped
  behaviour changed.
- Split Milestone 30 into 30.1 (staging/temporary-file audit, `library audit` and
  diagnostics gauges) and 30.2 (library reattachment, dangling refs, scheduled audit and
  additive diagnostics counters). Documentation only — no shipped behaviour changed.
- Registered Milestones 28.1 (stream-cache accounting for the Debrid spill file), 28.2 (deterministic
  out-of-range `file_index`), 28.3 (concurrent open cap per Debrid swarm), 29 (YouTube Music session
  diagnostics and public playlist resolution) and 30 (library/staging audit and self-heal) in
  `SPEC.md` §8. Documentation only — no shipped behaviour changed.
- Registered Milestone 31 (design only) and delivered its design: `CORE_M31_DISCOGRAPHY_ZIP_PLAN.md`
  compares whole-archive download, HTTP `Range` over the ZIP central directory and per-file
  metadata entry by entry, recommends the hybrid C→B→A with a measurement gate, and freezes the
  M31.1 contract. Registered **M31.1** (ranged ZIP member fetch) from that contract. The design's
  measurement gate was then satisfied against a real 100 MB/24-member archive.org discography
  (one track: 5.04 % of the full ZIP, CRC verified; whole album: 99.56 %; single-member control:
  1.0013x), which refined the planner rule to choose the ranged path only for strict subsets.
  Documentation only — no shipped behaviour changed.
- Documented the M31.1 contract gap discovered while implementing the primitives: a
  ZIP-only item has no member list in `ZipInfo`, so the planner cannot select ranged
  members before planning. Proposed P1 (bounded, cached plan-time directory enumeration)
  versus P2 (service-time enumeration with a new RPC) in the design document §12; no
  code changed.

## [0.57.0] - 2026-12-11

### Milestone

Core Milestone 34.1 — Cast-compatible Media CORS
([SPEC.md §8 M34.1](SPEC.md#milestone-341-core-repo-cast-compatible-media-cors)).

### Added

- `/media/` and `/art/` now answer `OPTIONS` preflight (`204`) and advertise
  `Access-Control-Allow-Origin: *`, `Access-Control-Allow-Methods: GET, HEAD,
  OPTIONS`, `Access-Control-Allow-Headers: Range, If-Range, Accept,
  Content-Type`, `Access-Control-Expose-Headers: Accept-Ranges, Content-Length,
  Content-Range, ETag`, `Access-Control-Max-Age: 600` and
  `Cross-Origin-Resource-Policy: cross-origin` on every response, including
  `404`/`405`/`429`. Chromecast/Google TV receivers and browser-based cast
  senders can fetch library media and artwork cross-origin; the preflight does
  not acquire a stream slot and does not require the object to exist.

### Changed

- The Subsonic `/rest/` face keeps no CORS: its credential rides in query
  parameters. The M34 listener remains opt-in, LAN-only, read-only and path-free
  on these routes, and the peer guard still applies to preflight.

### Verification

- `TestM34_1MediaCORSHeaders`, `TestM34_1Preflight`,
  `TestM34_1RestStaysWithoutCORS`, the full `TestM34*` suite, `CGO_ENABLED=0`,
  `-race`, `make proto-check`, `make version-check` and `make verify`.

## [0.56.1] - 2026-12-11

### Fixed

- YouTube playback no longer fails with the misleading "YouTube Music stream
  URL expired; retrying refresh." message. The media CDN accepts yt-dlp's own
  downloader (Python) but returns **403** to the daemon's Go HTTP client; the
  probe failure is now followed by a real yt-dlp download that is imported into
  the library and served locally (seekable, correct OPUS format) instead of
  surfacing a fake expiry. SSRF/loopback policy refusals and non-HTTPS resolved
  URLs never trigger the fallback.

### Verification

- `go test ./internal/youtubesource/` (including the SSRF-refusal regression),
  `CGO_ENABLED=0`, `make version-check`, `make proto-check`, and `make verify`
  pass.


## [0.56.0] - 2026-12-10

### Milestone
- [Core M36 — Library Curation & Portable Backup](SPEC.md#milestone-36-core-repo-library-curation--portable-backup)

### Added
- **Metadata-only curation (decision B1).** `EditLibraryMetadata` edits artist, album
  artist, album, title, track/disc number and year in `library_items` **and** the
  album sidecar, with a diff-preview mode (`apply=false`). Media bytes, `content_id`,
  `pieces_root`, `size_bytes`, `rel_path` and in-place seeding are never touched, and a
  re-scan or scheduled audit cannot undo the edit. Sidecars now carry optional per-file
  album/album-artist/year overrides so a curated track may diverge from its physical
  directory, and `writeJSONAtomic` preserves the previous file mode and fsyncs the
  directory.
- **Artwork.** Album artwork is served from the convention image (`cover/folder/front/
  album.{jpg,jpeg,png,webp}`), then from an embedded `FLAC PICTURE`, ID3 `APIC` or MP4
  `covr` picture, then the deterministic placeholder; embedded art is validated by
  magic bytes, capped by `[mediaserver].art_max_bytes` and cached in a bounded
  in-memory LRU. DIDL-Lite now emits `upnp:albumArtURI` for album containers and tracks.
  `SetLibraryArtwork` atomically replaces or removes only a convention image.
- **Duplicate detection and conservative merge.** `MergeLibraryDuplicates` detects
  redundant byte copies and same-metadata/different-encoding tracks, proposes a
  deterministic canonical copy (pinned → quality → oldest → content id), repoints every
  pin and its ref **before** deleting anything, refuses groups protected by a storage
  lease, an active reader/seed or a `ShareMount`, and defaults to a dry run.
- **Portable library manifest.** `ExportLibraryManifest` returns paged, deterministic
  tracks and pins (content ids, pieces roots, POSIX relative paths, sizes, curated tags,
  pin kinds/scopes, provenance); `ImportLibraryManifest` validates every entry, matches
  present bytes by content id then by path plus a bounded hash check, adopts/reattaches
  with the manifest's curation, restores pins only for present content, reports
  matched/reattached/conflicted/missing and never deletes. The document carries
  `media_included:false`: it is an index, not a media backup.
- **CLI:** `peerpolis-cli library edit|artwork|merge|export|import`, with `--dry-run`
  (edit/artwork) and `--apply` (merge/import) plus `--json`; the manifest file is
  assembled and validated by the CLI (the daemon only carries bounded pages).

### Changed
- The library scanner no longer adopts convention artwork images (`cover.jpg`, …) as
  track items, and DIDL `/art` output gains `albumArtURI`.
- Curation writes are fail-closed: with the share-mount list unavailable, metadata
  edits skip the sidecar and filesystem mutations (artwork, duplicate deletion) are
  refused.

### Fixed
- Album artwork files dropped into an album directory were previously indexed as
  MIME-less, title-less library items; they are now treated as artwork only.

### Verification
- `TestM36TagEditAtomicAndVerified`, `TestM36TagEditNeverRewritesMediaBytes`,
  `TestM36ShareMountNeverWritten`, `TestM36DuplicateMergeRepointsRefsAndPins`,
  `TestM36DuplicateMergeRefusesInUseOrShareMount`,
  `TestM36ByteDuplicateMergeReclaimsOnlyRedundantCopies`,
  `TestM36ManifestExportImportRoundTrip`, `TestM36ImportNeverDeletesOnConflict`,
  `TestM36ManifestRejectsMalformedAndTraversal`,
  `TestM36RescanPreservesEditedMetadata`, `TestM36EmbeddedArtworkServedAndCapped`,
  `TestM36DIDLAlbumArtURI`; `CGO_ENABLED=0`, `-race`, `make proto-check`,
  `make version-check`, `make verify`.

## [0.55.0] - 2026-12-11

### Milestone

Milestone 37.1 — Durable Cross-Device Continuity
([SPEC.md §8 M37.1](SPEC.md#milestone-371-core-repo-durable-cross-device-continuity)).

### Added

- `CONTINUITY_STATE` events in the Tier 0 self-group: a bounded, sanitized
  `ContinuityStateV1` payload (device id/name, revision, playing, track identity via
  `content_id`/`pieces_root`/`recording_mbid`, position, queue kind/index/count and
  at most 200 queue items, 256 KiB total).
- `PublishContinuityState` (daemon-owned device identity, 60 s throttle for an
  unchanged playing state, revision seeded from the latest stored state) and
  `GetContinuityState` (latest per device, 30-day default retention, revoked devices
  omitted, newest first).
- `peerpolis-cli continuity status [--max-age-days N] [--json]`.

### Changed

- Display text is bounded to 256 bytes and rejects control characters, URL schemes
  and absolute paths before it can enter the event log; device identity is set by the
  daemon, never by the caller.

### Verification

- `TestM37ContinuityGRPC`, `TestM37ContinuityStatePublishedOnPauseAndTrackChange`,
  `TestM37ContinuityThrottledAndBoundedGRPC`, `TestM37ContinuityStateThrottledAndBounded`,
  `TestM37ContinuityLatestPerDeviceAndExpiry`, `TestM37ContinuityRevokedDeviceOmitted`,
  `TestM37ContinuityNoSecretsInPayload`; `CGO_ENABLED=0`, `-race`,
  `make proto-check`, `make version-check`, and `make verify` pass.

## [0.54.0] - 2026-12-10

### Milestone
- [Core M35 — Remote Control API & Headless Web UI](SPEC.md#milestone-35-core-repo-remote-control-api--headless-web-ui)

### Added
- **Opt-in, token-authenticated HTTP console.** A separate JSON listener
  (`[remote].bind`, default `127.0.0.1:17425`, disabled by default) serves
  `GET /api/v1/status`, the read-only library (`artists`, `albums`, `albums/{id}`,
  `tracks/{id}` with `q` search and limit/offset pagination), live transfers
  (`GET /api/v1/transfers`, `GET /api/v1/transfers/{id}`, filtered by state/kind) and
  `POST /api/v1/transfers/{id}/close`. Every payload is a DTO whitelist: no relative or
  absolute library paths, no transfer `file_path` value (basename only), no secrets.
  Responses carry weak ETags with `If-None-Match`/`304`, one JSON error envelope with a
  request id, and a bounded paging contract (`limit` ≤ 200, `offset` ≤ 10 000).
- **Bearer-token lifecycle, never stored in plaintext.** `ppr_v1_` + 32 random bytes are
  issued by `peerpolis-cli remote token create --label … [--expires 720h] [--replace <id>]`
  and stored only as a domain-separated SHA-256 digest (`016_remote_control.sql`).
  `remote token list` shows id/label/created/last-used/expiry/status and never the secret;
  `remote token revoke <id>` is idempotent and invalidates the in-memory snapshot
  immediately. At most 16 tokens are usable at once, `last_used_at` is written at most once
  per minute per token, and 10 failed attempts per minute per source IP return `429` before
  any cryptographic work. No identity key, group secret, `SwarmAuthToken` or media-server
  credential is reused.
- **Browser-local playback over short-lived stream tickets.**
  `POST /api/v1/library/tracks/{id}/ticket` mints an HMAC-SHA256 capability bound to the
  track, the acting token id and a 5-minute expiry (60–900 s); `GET /s/{ticket}` serves the
  library file with `Range`/`HEAD` and the same symlink-safe `library.OpenLibraryFile` used
  by the M34 media server. Tickets are single-capability but not single-use (seeking reuses
  one), are invalidated by a revoke or restart, are never logged, and never expose an
  upstream URL or a filesystem path.
- **Embedded, accessible web UI.** `/` and `/assets/*` serve a hand-written, dependency-free
  HTML/CSS/JS console (status, transfers with close, library browse/search, an
  `HTMLAudioElement` player with play/pause/next/seek/volume) embedded with `go:embed`.
  The token lives in `sessionStorage` only, every render uses `textContent`, and the CSP is
  `default-src 'none'; script-src 'self'; …; frame-ancestors 'none'` with
  `X-Frame-Options: DENY`. No settings writes, token/key management, filesystem browsing or
  library mutation exists in the UI.
- **Exposure control and operational reporting.** Loopback is the default; a non-loopback
  bind requires `[remote].allow_lan`, a wildcard bind additionally requires
  `allow_wildcard_bind`, and LAN exposure refuses to start without an active token. Optional
  user TLS (`tls_cert`/`tls_key`), a documented reverse-proxy posture (Host allowlist;
  `X-Forwarded-For` honored only from a loopback peer and only with
  `trust_forwarded_headers`), and `allowed_hosts` support DNS-rebinding defense. The daemon
  warns on unencrypted LAN exposure. `GetDiagnosticsResponse.remote_control`,
  `GetRemoteControlInfo`, `peerpolis-cli remote info|url`, the `peerpolis_remote_*` metric
  families and a bounded `remote_control_audit` table report the console without ever
  leaking a token.

### Changed
- **M35 scope refinement (registered in `SPEC.md` §8).** The daemon owns no player and no
  personal queue: the console exposes daemon status, the library, transfers and stream
  tickets, and the web UI's play/pause/next/seek/volume are browser-local over those
  tickets. Controlling another device's desktop player needs a client-side presence and
  reverse-command channel and is registered as a client follow-up.
- `api.ValidateLoopbackAddr` now delegates to `diag.ValidateLoopbackAddr` so there is one
  loopback-listener validator (the metrics messages were generalized from "metrics address"
  to "listen address"; reject/accept behavior is unchanged).
- The M34 media-server authentication throttle was extracted into a shared
  `authFailureThrottle` used by both the media server and the remote console (identical
  per-IP count/window behavior; M34 tests remain the proof).
- `TestM33NoNewMigration` now records `016_remote_control.sql` as the second legitimate
  post-M33 migration.

### Verification
- `TestM35TokenAuthAndRotation`, `TestM35LoopbackDefaultAndLANOptIn`,
  `TestM35StreamTicketsAndBrowserPlayback`, `TestM35RejectsCSRFAndOversizedBodies` and
  `TestM35NoFilesystemEndpoints`, plus `TestM35APISurface`, `TestM35PaginationAndETags`,
  `TestM35WebUIAssetsAndCSP`, `TestM35RateLimitsAndAuthThrottle`,
  `TestM35AuditRedactionAndDiagnostics`, `TestM35TrustedForwardedForFromLoopbackProxy`,
  `TestM35TLSListener`, `TestM35Storage*`, `TestM35RemoteConfig*` and
  `TestM35CLIRemoteTokenLifecycle`; `CGO_ENABLED=0`, `-race`, `make version-check`,
  `make verify`.

## [0.53.0] - 2026-12-10

### Milestone
- [Core M34 — Media Server Interop (DLNA/UPnP AV & Subsonic-compatible API)](SPEC.md#milestone-34-core-repo-media-server-interop-dlnaupnp-av--subsonic-compatible-api)

### Added
- **Opt-in, local-network-only, read-only media server.** A single HTTP listener
  (`[mediaserver].bind`, default `127.0.0.1:17424`, disabled by default) exposes
  two protocol faces over the unified library: a DLNA/UPnP AV `MediaServer:1`
  (`ContentDirectory:1` + `ConnectionManager:1`, static SCPDs, SSDP discovery on
  UDP `:1900`) and a Subsonic-compatible `/rest` subset (`ping`, `getLicense`,
  `getArtists`, `getArtist`, `getAlbum`, `getSong`, `stream`, `getCoverArt`,
  `getMusicFolders`, plus a defensive `getOpenSubsonicExtensions`). The Subsonic
  face advertises API version `1.16.1` and answers XML by default or JSON with
  `f=json`; unknown methods return HTTP 200 with error code `70`.
- **One opaque object-id namespace** shared by both faces (`ar…` album artist,
  `al…` album, `tr…` track), derived only from library metadata/content identity.
  DIDL-Lite `res` URLs are absolute and serve RFC 9110 Range/HEAD directly from
  the managed library file; nothing is transcoded and nothing is fetched from a
  swarm.
- **Dedicated media credential** (`[mediaserver] username` +
  `password_sealed`), provisioned and rotated offline by
  `peerpolis-cli mediaserver credential init|rotate|show|clear`. Subsonic token
  auth (`t=md5(password+salt)`) requires a recoverable secret, so the password is
  stored reversibly under AES-256-GCM with a `0600` key file (the same trade-off
  Navidrome/Airsonic make); `p` plaintext and `p=enc:` are accepted and counted.
- **Status and telemetry:** `GetMediaServerInfo` RPC, `GetDiagnostics` field 38
  (`MediaServerStatus`), eight `peerpolis_mediaserver_*` metric families, and
  `peerpolis-cli mediaserver status`.
- **Album artwork:** the first `cover`/`folder`/`front`/`album` image
  (jpg/jpeg/png/webp) in the album directory, magic-byte validated and size
  capped, otherwise a deterministic generated placeholder PNG. Embedded
  `APIC`/FLAC `PICTURE` extraction remains M36 scope.
- **Library projection:** `ListAlbumGroups`, `ListAlbumTracks`,
  `GetItemByItemID`, `PresentMissingCounts`; migration `015` adds `duration_ms`
  (probed at scan time, previously discarded) and an album ordering index.

### Changed
- `Config` gains `[mediaserver]` (14 additive keys, all inert/loopback by
  default); `Config.Validate` gains `MediaServerConfig.Validate`.
- `pkg/node` gains media-server overrides (`EnableMediaServer`,
  `DisableMediaServer`, `MediaServerBind`, `MediaServerAllowLAN`,
  `MediaServerDLNA`), `MediaServerStatus()`/`MediaServerURL()`, and starts the
  listener in the daemon errgroup after the HTTP stream server.
- `peerpolisd` gains `--enable-media-server`, `--media-server-addr`,
  `--media-server-allow-lan`, `--media-server-dlna`.
- `golang.org/x/net` is promoted from an indirect to a direct dependency for
  IPv4 multicast group membership (no new download).

### Fixed
- Nothing.

### Verification
- `TestM34DLNABrowseAndRange`, `TestM34SubsonicAuthAndStreaming`,
  `TestM34RejectsTraversalAndNonLocalPeers`, `TestM34DisabledByDefault`,
  `TestM34CapsPerClient`, plus 16 hermetic tests (SSDP search/announce/malformed/
  degradation, SCPDs, DIDL and envelope goldens, credential seal/rotation, auth
  throttle, ID stability, path/symlink containment, missing-file 404, cover art,
  config validation/backward compatibility, metrics/RPC redaction, CLI credential
  patch, embedded-node end-to-end). `CGO_ENABLED=0`, `-race`, `make version-check`,
  `make proto-check`, `make verify`.

## [0.52.0] - 2026-12-10

### Milestone
- [Core M33 — P2P Network Controls & Transfer Governance](SPEC.md#milestone-33-core-repo-p2p-network-controls--transfer-governance)

### Added
- **Composable limits.** A four-class model (`global` -> `plane` -> `transfer` -> `peer`)
  whose effective value is the minimum of every non-zero cap in the chain, with the
  16 KiB/s Public Reciprocity floor applied after the minimum. Per-peer caps are enforced
  byte-for-byte on every accepted and dialed BitTorrent connection through a daemon-owned
  paced `net.Conn`; the global `BandwidthGovernor` remains the only schedule evaluator.
- **Bounded FIFO wait queue for the M28.3 open cap.** `OpenDebridPublicStream` now accepts
  an optional `wait_for_slot_ms`: absent uses the daemon policy (`[transfer.open_queue]`,
  5 s / depth 64), `0` keeps the exact M28.3 immediate refusal, `N` waits at most
  `min(N, max)` milliseconds. Grants are FIFO reservations taken under the swarm mutex, so
  a newcomer can never steal a freed slot; cancellation never leaks a reservation.
- **Seed ratio/time goals that pause without dropping.** Session-scoped goals
  (`[transfer.seed_goals]`, `SetSwarmSeedGoal`) stop upload via
  `torrent.DisallowDataUpload` only on a complete swarm with no local reader, keep the
  torrent and its connections, report `paused`/`pause_reason`/`seed_ratio` truthfully, and
  resume on a raised or cleared goal. A swarm that becomes incomplete resumes immediately:
  M33 can never produce a leech-only public swarm. An incomplete swarm is never paused.
- **SOCKS5/HTTP-CONNECT egress proxy with a fail-closed kill switch.**
  `[network.proxy]` proxies tracker HTTP(S)/WS dials, public peer TCP, the private plane's
  authenticated libp2p streams, and the libp2p TCP transport (the exclusive
  `tcp.WithDialerForAddr` hook). Mainline DHT, uTP, QUIC, mDNS, webseeds, port mapping and
  `udp://` trackers are disabled while proxied because they cannot traverse the tunnel; the
  effective plan is reported in `NetworkStatus.unsupported_transports_disabled`. When the
  proxy is down and the kill switch is armed, every plane refuses to dial and no direct
  socket is ever created. Inbound TCP, relayed inbound and the daemon's own
  Debrid/archive/YouTube HTTPS are explicitly **not** proxied and are documented as such.
- **CIDR allow/deny IP filter with live reload.** Applied through the anacrolix blocklist
  (before a peer is added, before an outbound dial, and on inbound accept) plus a libp2p
  `ConnectionGater` and an accept-time pre-filter, so a blocked range cannot connect in
  either direction. Loopback is always allowed because ISOLATED peers are mapped onto
  127.x. Reloading swaps an atomic snapshot: no client rebuild, no dropped swarm. Filtering
  applies to new connection decisions only.
- **Additive API and CLI.** `GetNetworkPolicy`, `SetNetworkPolicy`, `SetSwarmSeedGoal`,
  `ReloadNetworkFilter`; `GetDiagnostics` fields 36 (`network_policy`) and 37
  (`network_status`); `SwarmStatus` fields 14-20 and `TransferStatus` fields 18-19 for
  truthful pause reporting; `peerpolis-cli network show|set|status|queue|filter|proxy|seed`;
  and `peerpolis_network_*` Prometheus families.
- **Credentials are never readable.** A proxy password can come from a 0600
  `[network.proxy].password_file` or a write-only `SetNetworkPolicy` field kept in memory
  for the session. The proxy URL is always redacted to `scheme://host:port`, inline
  credentials are rejected, and no RPC, log line, diagnostic or metric ever carries the
  secret.

### Changed
- The daemon probes the configured proxy once, bounded, **before** the host and the
  BitTorrent clients receive a dialer, so no swarm work can start while the proxy state is
  unknown.
- While a proxy is configured, the private plane no longer creates or uses a direct TCP
  listener or direct dial fallback, and the control plane registers TCP only.
- `SetBandwidthPolicy` keeps its legacy field semantics: it never clears the new
  per-transfer/per-peer caps, so an older client cannot wipe an M33 policy.

### Verification
- `TestM33PerTransferLimitComposesWithGlobal`, `TestM33WaitQueueFairAndCancellable`,
  `TestM33SeedGoalPausesWithoutDropping`, `TestM33ProxyTransportFailsClosed`,
  `TestM33IPFilterBlocksBeforeDial`, `TestM33KillSwitchNeverFallsBackToDirect`,
  `TestM33PolicyIsRedactedInDiagnostics` plus the hermetic SOCKS5/CONNECT wire tests, the
  filter-reload, pacing, config-matrix, backward-compatibility, live-application, metrics
  redaction and no-new-migration guards.
- `CGO_ENABLED=0 go build ./...`, `CGO_ENABLED=0 go test ./...`, `go test -race`, `go vet`,
  `make proto-check`, `make version-check`, `make verify`. No SQLite migration was added.

## [Unreleased]

## [0.51.0] - 2026-12-10

### Milestone

Milestone 32 — Swarm Peer Detail Telemetry
([SPEC.md §8 M32](SPEC.md#milestone-32-core-repo-swarm-peer-detail-telemetry)).

### Added

- `ListSwarmPeers` RPC and `SwarmPeerDetail`/`ListSwarmPeersResponse` messages
  (additive): per-swarm connected peers with short id, sanitized address, client name,
  progress permille, download/upload rates and bytes, seeder/relay/encryption flags.
  Unknown swarms return an empty page; caps default to 100 and max at 200.
- `data.SwarmEngine.SwarmPeers` sampling the owning client's peer connections for a
  group swarm, mapping rates/bytes/progress and sorting deterministically.
- `peerpolis-cli swarm peers --group <id> --info-hash <hex> [--limit N] [--json]`.

### Changed

- Peer addresses are sanitized (IPv4 last octet, IPv6 tail groups, hostname suffix
  masked) before leaving the daemon, matching the existing privacy posture.

### Verification

- `TestM32SwarmPeersDetailAndCaps`, `TestM32SwarmPeersSortedAndRedacted`,
  `TestM32SwarmPeersEmptyForUnknownSwarm`, `TestM32SwarmPeersGRPC`;
  `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and
  `make verify` pass.

## [0.50.0] - 2026-12-10

### Milestone

Milestone 31.1 — Ranged ZIP Member Fetch
([SPEC.md §8 M31.1](SPEC.md#milestone-311-core-repo-ranged-zip-member-fetch)).

### Added

- `internal/httpsource.RangeReaderAt`: a windowed `io.ReaderAt` over HTTP `Range`
  with aligned 64 KiB blocks, an 8 MiB cache, 1 MiB readahead, cancellation and
  request/byte/cache-hit counters.
- `internal/archive.ZipRange`: reads the EOCD and central directory of a remote ZIP
  through that reader, applies the existing `ZipCaps`, and fetches individual members
  with CRC verification, rejecting encrypted entries and unsupported methods with the
  frozen `zip_range_*`/`zip_member_*` vocabulary.
- Plan-time member enumeration (P1): `PlanItem` probes the central directory once per
  `(identifier, item_size)`, caches it for 10 minutes, and exposes the members in
  `ZipInfo.Members`; `planSelectFiles` falls back to them for ZIP-only items.
- `TransportHTTPZipRange` plan option for strict subsets, with a conservative 1 MiB
  overhead estimate and the truthful `zip_members_enumerated` reason.
- `[archive] zip_range_enabled|block_bytes|cache_bytes|readahead_bytes` (enabled by
  default, validated ranges) and the additive
  `ARCHIVE_TRANSPORT_KIND_HTTP_ZIP_RANGE` enum value.

### Changed

- A ranged service path fetches only the selected members into `_staging`, reuses the
  existing `importExtracted` pipeline and matched-HTTP seeding, and downgrades to the
  whole-ZIP transport (persisted on the job) when Range is unavailable or the
  directory cannot be read.
- A ZIP-only item whose directory cannot be enumerated now plans a single
  whole-archive bundle selection instead of failing with "no candidates".
- The `.zip` container is never offered as a media selection; the planner offers the
  whole-ZIP transport separately.

### Verification

- `TestM31RangeReaderServesArbitraryOffsets`, `TestM31RangeReaderCacheAvoidsRefetch`,
  `TestM31RangeReaderBoundsReadaheadRequests`, `TestM31RangeReaderRejectsOutOfBounds`,
  `TestM31RangeReaderSurfacesRangeUnsupported`, `TestM31RangeReaderStopsOnCancellation`,
  `TestM31ZipRangeReadsCentralDirectoryOnly`, `TestM31ZipRangeFetchesOnlySelectedMembers`,
  `TestM31ZipRangeRejectsEncryptedAndOversizedEntries`,
  `TestM31ZipRangeRejectsUnsupportedMethod`, `TestM31ZipRangeChecksumMismatch`,
  `TestM31ZipRangeMemberNotFound`, `TestM31ZipRangeEnumeratesMembersAtPlanTime`,
  `TestM31ZipRangePlanWholeSelectionStaysOnFullZip`,
  `TestM31ZipRangePlanFallsBackToFullZipWhenRangeUnsupported`; the existing ZIP/plan/
  service/config/API suites; `CGO_ENABLED=0`, `-race`, `make proto-check`,
  `make version-check`, and `make verify` pass.

## [0.49.0] - 2026-12-09

### Milestone

Milestone 30.2 — Library Reattachment, Refs and Scheduled Audit
([SPEC.md §8 M30.2](SPEC.md#milestone-302-core-repo-library-reattachment-refs-and-scheduled-audit)).

### Added

- Bounded content-identity reattachment in `internal/library`: a moved item whose bytes
  still exist under the library root is matched by `sha256(file bytes)` and relocated
  with `UpdateItemLocation`; a same-size different-content candidate is rejected.
  Candidate hashing is size-prefiltered and capped at 100 000 walked files, 2 000
  hashed files, 8 GiB and 2 minutes per pass.
- Read-only pin audit (`dangling`, `expired`, `missing_bytes`) plus reuse of the
  existing `VerifyRefs` verifier; reference repair runs only when the caller asks
  for it, and pins are never deleted.
- `[library].audit_interval_seconds` (default `0` disabled, 60 s–7 d), a 30-second
  startup delay, and a process-wide `TryLock` guard so a scheduled pass and a manual
  `library audit` cannot overlap. The scheduled pass self-heals (`fix`, `reattach`,
  `repair_refs`); `SIGTERM` aborts without publishing counters.
- Additive `AuditLibrary` request flags (`reattach`, `repair_refs`) and counters
  (`reattached_items`, `missing_items`, `dangling_pins`, `expired_pins`,
  `refs_checked`, `refs_drift`, `refs_repaired`, `truncated`, `hashed_files`,
  `hashed_bytes`, `warnings`, `library_scanned_files`, `duplicate_files`,
  `missing_bytes_pins`); `peerpolis-cli library audit` gains `--reattach` and
  `--repair-refs`.
- Additive `GetDiagnosticsResponse` fields 33-35: `library_audit_at`,
  `library_audit_orphans` and `library_audit_reclaimed_bytes`. They are
  process-scoped (zero after a restart until the first pass); no migration was added.

### Changed

- The audit never deletes canonical library bytes, item rows or pins. It skips
  `ShareMount` subtrees and active reader/writer paths, and a truncated or unreadable
  scan does not mark items missing.
- Diagnostics gauges `peerpolis_library_audit_*` keep their M30.1 names and now read
  the combined auditor result when available.

### Verification

- `TestM30AuditReattachesMovedItems`, `TestM30AuditRepairsDanglingRefs`,
  `TestM30ScheduledAuditIsBoundedAndOverlapSafe`, `TestM30AuditDiagnosticsCounters`,
  `TestM30AuditSameSizeWrongContentIsNotReattached`,
  `TestM30AuditMissingBytesAreNotDeleted`,
  `TestM30AuditShareMountAndActivePathsAreSkipped`,
  `TestM30AuditBudgetStopsWithoutMarkingMissing`,
  `TestM30AuditSchedulerDisabledAtZeroInterval`, `TestM30AuditConfigValidatesInterval`,
  `TestM30AuditRestartDoesNotShowStaleCounters`, `TestM30AuditLibraryRPCFlagsAndAlreadyRunning`,
  `TestM30AuditPermissionDeniedIsPartial`, `TestM30AuditDBFailureIsPartial`,
  `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

## [0.48.0] - 2026-12-09

### Milestone

Milestone 30.1 — Staging & Temporary-File Audit
([SPEC.md §8 M30.1](SPEC.md#milestone-301-core-repo-staging--temporary-file-audit)).

### Added

- `storage.AuditStaging`: a dry-run-by-default audit of the four owner classes
  (`storage`, `promotion`, `metainfo`, `debrid_spill`) with a 5-minute default grace
  period, bounded path-free samples and protected-owner-class reporting.
- `StorageGC.AuditStaging` / `LastAuditStats` and the `ManifestsDir` constructor input,
  reusing the existing `ActiveStorageTracker` snapshot and persisted `ShareMount` rows
  for active-owner protection.
- Additive `AuditLibrary` RPC and `peerpolis-cli library audit [--fix] [--json]
  [--grace 5m]` with per-owner-class human output, exact totals and a `dry-run`/`fixed`
  marker.
- Prometheus gauges `peerpolis_library_audit_last_timestamp_seconds`,
  `peerpolis_library_audit_orphan_files` and `peerpolis_library_audit_orphan_bytes`,
  fed by the optional `LastAuditStats` provider interface (no diagnostics proto field).

### Changed

- `--fix` deletes only classified orphans, re-checks live storage state immediately
  before every unlink, and is idempotent: a second run reports zero reclaimed files and
  bytes. Debrid spill directories are reclaimed only when no stream owns them.
- Active stream/pool/dedup paths and every path under a `ShareMount` are never deleted;
  their owner classes are reported in `protected` instead of their paths.

### Verification

- `TestM30AuditDetectsOrphanedTemporaries`, `TestM30AuditFixIsIdempotent`,
  `TestM30AuditNeverDeletesActiveStreams`, `TestM30AuditSkipsShareMounts`,
  `TestM30AuditDiagnosticsAndPrometheus`, `CGO_ENABLED=0`, `-race`, `make proto-check`,
  `make version-check`, and `make verify` pass.

## [0.47.0] - 2026-12-09

### Milestone

Milestone 29 — YouTube Music Session Diagnostics & Public Playlist Resolution
([SPEC.md §8 M29](SPEC.md#milestone-29-core-repo-youtube-music-session-diagnostics--public-playlist-resolution)).

### Added

- `[youtube].cookies_file`: an optional Netscape-format cookie export attached to every
  yt-dlp invocation (search, playlist, stream, download). The file is read by yt-dlp only;
  its path and contents are never logged, returned to clients or persisted in group state.
- `GetYouTubeSession` RPC and `peerpolis-cli youtube session`: a credential-free verdict
  (`ok`, `disabled`, `binary_missing`, `network`, `consent_wall`, `age_wall`,
  `private_unavailable`, `session_expired`, `unknown`) with the binary state, whether a
  cookie file is configured/present and documented renewal guidance.
- `ResolveYouTubePlaylist` RPC and `peerpolis-cli youtube playlist`: ordered, read-only
  resolution of a public `PL…` playlist (bare id or URL with `list=`) into video id,
  title, channel, duration and page position, with an opaque cursor, a 200-item page cap
  and a 5 000-item playlist cap.

### Changed

- The InnerTube browse path parses `musicPlaylistShelfRenderer` pages and both
  continuation shapes (`continuationCommand.token` and
  `continuations[].nextContinuationData.continuation`); the yt-dlp flat-playlist
  extractor is the fallback and pages by offset when InnerTube is disabled.
- Session failures are classified from the last upstream error (bounded to 15 minutes)
  instead of being reported as generic failures; private/unavailable items are no longer
  mistaken for expired credentials.

### Fixed

- Age/consent restricted content can use a real session instead of failing silently.
- A playlist URL is accepted without weakening the identifier validation used by the rest
  of the YouTube engine.

### Verification

- `TestM29SessionVerdictMatrix`, `TestM29SessionSecretNeverLoggedOrReturned`,
  `TestM29PlaylistResolutionCapAndPagination`, `TestM29PlaylistResolutionHasNoDownloadSideEffect`,
  `TestM29PlaylistPrivateAndAgeWalledCategories`, `TestM29PlaylistYtDlpFallback`,
  `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

## [0.46.0] - 2026-12-09

### Milestone

Milestone 28.1 — Stream-Cache Accounting for the Debrid Spill File
([SPEC.md §8 M28.1](SPEC.md#milestone-281-core-repo-stream-cache-accounting-for-the-debrid-spill-file)).

### Added

- `internal/fsutil` with `AllocatedFileBytes` / `AllocatedDirBytes`: allocated-block
  accounting for sparse files, with the documented apparent-size fallback on platforms
  that do not expose block counts (Windows).
- `StorageGC.DebridSpillBytes()` plus `GCResult.DebridSpillBytes`, and the Prometheus
  gauge `peerpolis_storage_debrid_spill_bytes`, so the Debrid spill contribution is
  reported separately from the rest of `stream_cache`.
- `SwarmEngine` now reclaims Debrid swarms that no longer own any file stream (for
  example after every file of a torrent failed) together with their per-torrent
  directory and sparse spill file; the reclamation is idempotent and skips swarms with
  open or reserved streams or a teardown in progress.

### Changed

- `CleanStreamCache` counts every Debrid per-file stream directory with allocated bytes
  and counts each swarm's `data.spill` once, so a sparse spill is inside the cache
  budget instead of invisible to it.
- Debrid teardown reports reclaimed bytes with allocated accounting, and eviction credits
  what the teardown actually reclaimed, including the spill file when the swarm drops.
- Storage totals (`DiskUsage`, `GCResult.StreamCacheBytes`) use allocated bytes, so a
  sparse spill no longer inflates reported disk usage; `group_pool` accounting is
  unchanged.

### Fixed

- Large discographies no longer depend on a sparse-capable filesystem or on a backup
  that materializes the spill file: the budget sees what the file occupies.
- A Debrid swarm left with zero streams (the failure path added by M28.2) is reclaimed
  by the next stream-cache pass instead of leaking its directory and spill file.
- `TestSearchAndDownloadRejectFlagInjectionAndPathEscape` is hermetic again: it forces
  the yt-dlp path, so a reachable YouTube Music API can no longer skip the spawned
  argument vector and fail the assertion on machines with internet access.

### Verification

- `TestM28_1AllocatedFileBytesPrefersBlocksForSparseFiles`,
  `TestM28_1AllocatedDirBytesIncludesSpillAndRegularFiles`,
  `TestM28_1AllocatedHelpersTolerateMissingPaths`,
  `TestM28_1SpillCountsAgainstTheCacheBudget`, `TestM28_1SpillNeverEvictedWhileActive`,
  `TestM28_1CacheBudgetReclaimDropsSpillIdempotently`,
  `TestM28_1DebridSpillAccountingUsesAllocatedBytes`,
  `TestM28_1DebridSpillBytesZeroWithoutSpill`,
  `TestM28_1MetricsExposeDebridSpillBreakdown`, `CGO_ENABLED=0`, `-race`,
  `make proto-check`, `make version-check`, and `make verify` pass.

## [0.45.0] - 2026-12-09

### Milestone

Milestone 28.3 — Concurrent Open Cap per Debrid Swarm
([SPEC.md §8 M28.3](SPEC.md#milestone-283-core-repo-concurrent-open-cap-per-debrid-swarm)).

### Added

- `ErrDebridStreamLimitReached` (mapped to gRPC `ResourceExhausted`) and
  `debridDefaultMaxOpenStreamsPerSwarm = 32`, reconciled with the client's sequential
  per-album pinning plus playback, prefetch and the post-render Debrid check.
- `SwarmEngine.DebridStreamStats()`: a read-only per-torrent snapshot of open streams,
  pending reservations and the effective cap for diagnostics (no proto field, no new
  subsystem).

### Changed

- `OpenDebridPublicStream` reserves a slot on the torrent's `debridSwarm` before any
  transfer, goroutine, region or per-file cache exists, so concurrent opens of different
  files cannot overshoot the cap between the check and the registration; the reservation
  is committed in the same critical section that publishes the stream.
- A fast pre-check refuses an already-full swarm before the provider probe, placed after
  the existing-stream and library-dedupe short-circuits so re-opening an open file is
  never refused by the cap.
- Reservations are released on every failure path, and registered streams free their slot
  on close, eviction, failure and daemon shutdown.
- The successful open log now carries `open_streams` / `max_open_streams`, and refusals
  log a structured `debrid_open_refused` event with no source URL.

### Fixed

- A local client enumerating a torrent with thousands of entries could turn it into
  thousands of open streams, goroutines, regions and stream-cache directories; the cap
  bounds that per `info_hash` without affecting other torrents or the external public path.

### Verification

- `TestM28_3ConcurrentOpenCapPerSwarm`, `TestM28_3CapReleasesOnCloseAndEviction`,
  `TestM28_3CapDoesNotAffectOtherTorrents`, `TestM28_3DefaultCapIsBoundedAndDocumented`,
  `TestM28_3RefusalNeverCreatesATransfer`, `TestM28_3StreamStatsExposeOpenPendingAndLimit`,
  `TestM28_3CapErrorIsResourceExhausted`, `TestM28_3CapErrorDiffersFromFailedStream`,
  `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

## [0.44.0] - 2026-12-09

### Milestone

Milestone 28.2 — Deterministic Out-of-Range Debrid `file_index`
([SPEC.md §8 M28.2](SPEC.md#milestone-282-core-repo-deterministic-out-of-range-debrid-file_index)).

### Added

- `ErrDebridFileIndexOutOfRange` (mapped to gRPC `InvalidArgument`) and `ErrDebridStreamFailed`
  (mapped to `FailedPrecondition`).

### Changed

- `OpenDebridPublicStream` validates `file_index` against locally cached metainfo — range, padding
  attribute and the caller's `size_bytes` — before any provider probe, stream, transfer or per-file
  cache directory is created.
- A failed Debrid stream is detached from its shared swarm in the same critical section that marks it
  failed: `lookupDebridStream`/`lookupDebridStreamByHash` never return it, its region stops counting
  as coverage for siblings, and the pieces it no longer covers are cleared.
- `debridStream.OpenReader` refuses a failed stream with a stable error instead of handing out a
  reader that would wait on a pump that is no longer running; failure also closes the per-file block
  cache so every waiter wakes up immediately.
- The M28 selection-validation test now pins the synchronous contract instead of the old
  "open succeeds, transfer dies later" behaviour.

### Fixed

- With cached metainfo, an out-of-range `file_index` no longer returns a successful open whose
  failure only surfaces later as `TransferStatus ERROR`.
- A reader opened after a stream failure no longer blocks forever on blocks that can never arrive,
  and the loopback stream endpoint answers with an error instead of serving a dead transfer.

### Verification

- `TestM28_2OpenRejectsOutOfRangeWithCachedMetainfo`,
  `TestM28_2SizeMismatchIsSynchronousWithCachedMetainfo`,
  `TestM28_2FailedStreamIsNotResolvableAndNeverBlocksAReader`,
  `TestM28_2OutOfRangeIsSynchronousGRPC`, `TestM28_2FailedStreamIsNotServedByTheStreamEndpoint`,
  `TestM28OpenDebridPublicStreamSelectionValidation`, `CGO_ENABLED=0`, `-race`,
  `make proto-check`, `make version-check`, and `make verify` pass.

## [0.43.0] - 2026-12-09

### Milestone

Milestone 28 — Debrid Selective Ingest Invariant & Shared-Swarm File Lifecycle
([SPEC.md §8 M28](SPEC.md#milestone-28-core-repo-debrid-selective-ingest-invariant--shared-swarm-file-lifecycle)).

### Changed

- `OpenDebridPublicStream` remains one stream = one `file_index` = one HTTPS source = one per-file cache = one `debridRegion`; no `allowed_file_indices`/`file_ids` field is added (an accepted-but-unused selection field is rejected; provider file ids are a client concept, and the core never holds a provider credential).
- Per-file close or stream-cache eviction on a shared `debridSwarm` now detaches the `debridRegion` in the same critical section that removes the stream, clears completion for pieces the remaining regions no longer cover, and reclaims the per-file cache directory on eviction.

### Fixed

- Re-opening a file whose transfer had been closed while another file of the same torrent still streamed failed with `AlreadyExists` (`ErrDebridTorrentConflict`); the detached region now allows a fresh attach.
- A surviving sibling stream could stall forever or fail its verifier when the closed sibling's region was consulted as coverage (`swarm.covers`/`waitPieceBlocks`/`debridBlockCache.WaitDone`); closed caches now report loss of coverage and the verifier skips the piece instead of hanging or failing.
- Verified pieces of a closed file stayed marked complete and were routable to a closed cache; they are now marked incomplete so the swarm never advertises pieces it cannot read.

### Verification

- `TestM28DebridSharedSwarmReopenFileAfterClose`, `TestM28DebridSharedSwarmMultiFileTeardown`, `TestM28DebridClosedFileStateCleared`, `TestM28DebridEvictedSiblingReclaimsItsCache`, `TestM28DebridOpenFetchesOnlySelectedFileBytes`, `TestM28DebridPromotionScopeExcludesUnselectedFiles`, `TestM28DebridSelectionNeverLogsSource`, `TestM28OpenDebridPublicStreamSelectionValidation`, `TestM28OpenDebridPublicStreamLegacyRequestUnchanged`, `TestM28OpenDebridPublicStreamReopenAfterCloseGRPC`, `TestM28DebridSelectiveKeepsPublicReciprocity`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

## [0.42.0] - 2026-12-09

### Milestone

Milestone 27 — Discography Large-Torrent Inspect & Selective External Swarm Isolation
([SPEC.md §8 M27](SPEC.md#milestone-27-core-repo-discography-large-torrent-inspect--selective-external-swarm-isolation)).

### Added

- Protobuf extensions in `proto/peerpolis/v1/api.proto`: `InspectExternalTorrentRequest.audio_only`, `InspectExternalTorrentResponse.total_file_count` / `audio_file_count`, and `OpenExternalPublicStreamRequest.allowed_file_indices`, backed by 16 MiB gRPC message size limits (`internal/api/grpc_server.go`).
- Audio-only file filtering preserving authentic torrent `file_index` entries (`filterInspectTorrentFiles`) across both BEP 9 inspect and verified-metainfo inspect (`internal/data/external_public.go`).
- Selective piece isolation (`enforceSelectiveSwarmPieceIsolation`, `computeSelectiveKeepPieces`) keeping pieces outside `allowed_file_indices` at `PiecePriorityNone` for multi-album discography torrents.
- Hermetic tests in `internal/data/m27_selective_test.go` and `internal/api/m27_selective_test.go`.

### Verification

- `TestM27FilterInspectTorrentFilesAudioOnlyPreservesIndices`, `TestM27ComputeSelectiveKeepPiecesMasksUnselectedDiscographyAlbums`, `TestM27DiscographyAudioOnlyInspectAndSelectiveStreamGRPC`, `make proto-check`, `make version-check`, and `make verify` pass.

## [0.41.0] - 2026-12-09

### Milestone

Milestone 26 — YouTube Music Opus Default & Highest Bitrate/Sample-Rate Selection
([SPEC.md §8 M26](SPEC.md#milestone-26-core-repo-youtube-music-opus-default--highest-bitratesample-rate-selection)).

### Changed

- Changed `config.DefaultYouTubePreferredFormat` (`[youtube].preferred_format`) from `"m4a_or_opus"` to `"opus"` while retaining `"m4a"`, `"m4a_or_opus"`, and `"bestaudio"` support in validation and format selection (`internal/config/youtube.go`, `internal/youtubesource/download.go`).
- Added explicit `yt-dlp` format sorting `-S abr,asr` (`defaultAudioFormatSort = "abr,asr"`) in both `downloadSingleTrack` and `resolveDirectStream` so transfers and live streams always select the highest available audio bitrate and sample rate for the configured format, with `AudioQuality("0")` audio extraction/remux support for both `opus` and `m4a`.
- Populated `Codec`, `BitrateKbps`, `SampleRateHz`, and `Channels` telemetry from extracted stream format metadata onto `OpenStreamResult` via `selectBestAudioFormat` / `extractFormatAudioMeta` (`internal/youtubesource/stream.go`).

### Verification

- `TestYouTubeConfigNormalizeAndValidate`, `TestFormatSelectorAndHighestQualityFlagsM26`, `TestSelectBestAudioFormatPrefersFormatThenBitrateThenSampleRateM26`, `TestM20_3APIYouTubeRPCsHTTPStreamAndDiagnostics`, `make version-check`, `make proto-check`, and `make verify` pass.

## [0.40.0] - 2026-12-09

### Milestone

Milestone 25 — Diff-Aware Protobuf Verification Scope
([SPEC.md §8 M25](SPEC.md#milestone-25-core-repo-diff-aware-protobuf-verification-scope)).

### Changed

- Updated `scripts/verify-smart.sh` so `proto/*` and `pkg/protocol/v1/*` changes compute affected Go packages from `pkg/protocol/v1` via `compute_affected_pkgs` (`CGO_ENABLED=0 go test` + full `make build vet`) while scoping `go test -race` strictly to directly modified non-generated Go packages instead of falling back to an unconditional `mode=full`.
- Added unit scenario #7 in `scripts/verify-smart-test.sh` proving `proto/*` + `pkg/protocol/v1/*` stays in `mode=diff-go` with `DIRECT_PKGS` scoped to edited packages.

### Verification

- `make workflow-test`, `make version-check`, `make proto-check`, and `make verify` pass.

## [0.39.0] - 2026-12-08

### Milestone

Milestone 24 — YouTube Music Official Sourcing, Album Browse & Live/UGC Filtering
([SPEC.md §8 M24](SPEC.md#milestone-24-core-repo-youtube-music-official-sourcing-album-browse--liveugc-filtering)).

### Added

- Pure-Go YouTube Music InnerTube `WEB_REMIX` client (`internal/youtubesource/innertube.go`) supporting filtered Songs (`ATV`/`OMV`) and Albums (`MPREb_`) searches plus direct `MPREb_` / `OLAK5uy_` official album browse tracklists with automatic `yt-dlp` fallback.
- Protobuf fields (`video_type`, `official_album`, `include_unofficial`, `prefer_official_music`, `reject_unofficial_live`, `use_youtube_music_api`) in `proto/peerpolis/v1/api.proto`, SQLite schema migration `014_youtube_official.sql`, and matching `[youtube]` configuration flags (`internal/config/youtube.go`).
- Official Art Track (`atv`) / studio-version preference (`ScoreCandidateWithConfig`), unofficial live/derivative filtering, and UGC suppression when official recordings exist.

### Verification

- `TestSearchYTMSongsPrefersOfficialATVAndFiltersUGC`, `TestScoreCandidateWithConfigRejectsUnofficialLiveUnlessRequested`, `TestSearchYTMAlbumAndBrowseAlbumTracklist`, `TestSearchFallsBackToYtDlpWhenInnerTubeUnavailable`, `TestM20_3APIYouTubeRPCsHTTPStreamAndDiagnostics`, `make proto-check`, `make version-check`, and `make verify` pass.


## [0.38.0] - 2026-12-08

### Milestone

Milestone 23 — Diff-Aware Verification & Proto Gate Precision
([SPEC.md §8 M23](SPEC.md#milestone-23-core-repo-diff-aware-verification--proto-gate-precision)).

### Changed

- Fixed `scripts/verify-smart.sh` `compute_affected_pkgs` so transitive dependency closure traverses only library `Imports` while `TestImports`/`XTestImports` match in a single hop, and scoped local `-race` verification to `DIRECT_PKGS` (with `CGO_ENABLED=0 go test` covering the full affected closure and `VERIFY_FULL_RACE=1` / `make verify-full` preserving full `-race`).
- Updated `scripts/proto-gate.sh` to ignore patch-level `protoc vX.Y.Z` banner comment differences when `.proto` files are untouched.

### Verification

- `make workflow-test`, `make proto-check`, `make version-check`, and `make verify` pass.


## [0.37.0] - 2026-12-08

### Milestone

Milestone 22 — YouTube Per-Track Album Download Selection
([SPEC.md §8 M22](SPEC.md#milestone-22-core-repo-youtube-per-track-album-download-selection)).

### Fixed

- Fixed `youtubesource.Service.normalizeSelection` rejecting `StartYouTubeDownload` requests that supply `TrackVideoIDs` with an empty `AlbumID` (resulting in `rpc error: code = InvalidArgument desc = start youtube download: youtube: invalid argument: invalid video_id`): validated and deduplicated `TrackVideoIDs` now start an `"album"` job using a deterministic `"tracks-<hash>"` target ID.

### Verification

- `TestStartDownloadTrackVideoIDsWithoutAlbumID`, `TestM20_3APIYouTubeRPCsHTTPStreamAndDiagnostics`, `make proto-check`, `make version-check`, and `make verify` pass.


## [0.36.0] - 2026-12-08

### Milestone

Milestone 21 — Audio Quality Metadata Telemetry
([SPEC.md §8 M21](SPEC.md#milestone-21-core-repo-audio-quality-metadata-telemetry)).

### Added

- Pure-Go audio stream quality extraction (`internal/indexer/media_tags.go`): `AudioQuality` (`Codec`, `BitrateKbps`, `SampleRateHz`, `BitDepth`, `Channels`) probed across FLAC (`STREAMINFO`), Ogg Vorbis/Opus, MP3 (`Xing`/`CBR`), WAV (`RIFF`/`WAVE` `fmt `), and MP4/M4A (`alac`/`mp4a`), emitted in both typed metadata and normalized search tags (`codec`, `bitrate_kbps`, `sample_rate_hz`, `bit_depth`, `channels`).
- Additive schema & storage persistence (`internal/storage/migrations/013_audio_quality.sql`, `internal/library/{api,store,service,scan}.go`): persist and surface quality metrics during `Promote` and `ScanRoot`.
- Additive Protobuf fields (`proto/peerpolis/v1/api.proto`) on `SearchHit` (`19..23`), `LibraryItemInfo` (`19..23`), `OpenArchiveStreamResponse` (`9..13`), `YouTubeCandidate` (`16..20`), and `OpenYouTubeStreamResponse` (`10..14`), populated by `internal/api/`, `internal/archive/`, and `internal/youtubesource/`.

### Verification

- `make proto-check`, `make version-check`, `CGO_ENABLED=0 go test ./internal/indexer/...`, `go test -race ./...`, and `make verify` pass.



## [0.35.1] - 2026-12-08

### Fixed

- Core M20.3 YouTube Music matching & search (`internal/youtubesource/match.go`, `search.go`): fold combining diacritics via `NFD` in `normalizeToken` (matching accented tracks/artists reliably), expand `noiseTagRe` for localized/music-video brackets, normalize `VEVO`/`Official` compact artist tokens, allow non-`IsOfficialMusic` uploader/label channels through when title and duration match cleanly (ranking them below official artist/`- Topic` hits while still rejecting conflicting official artists), widen track duration delta tolerance to 45s / 25% capped at 90s for music video intros/outros, skip Stage-2 `watch?v=` shortlist hydration for off-topic flat hits, and remove the duplicate `waitRateLimit` call inside `hydrateShortlist`.

### Verification

- `make version-check`, `CGO_ENABLED=0 go test -v ./internal/youtubesource/...`, `go test -race ./internal/youtubesource/...`, and `make verify` pass.



## [0.35.0] - 2026-12-08

### Milestone

Milestone 20.3 — YouTube Music Source Engine
([SPEC.md §8 M20.3](SPEC.md#milestone-203-core-repo-youtube-music-source-engine)).

### Added

- Core M20.3 YouTube Music source engine (`internal/youtubesource/`) wrapping `github.com/lrstanley/go-ytdlp` (`v1.6.1`, MIT, `CGO_ENABLED=0`) with typed fluent builder invocations only (never `RunRaw`/`BuildCommandRaw`).
- Binary lifecycle management (`internal/youtubesource/binary.go`): discovery precedence (`[youtube].binary_path` → `<data_dir>/tools/yt-dlp[.exe]` → `PATH`), bounded `--version` capability probing (`ready`, `missing`, `outdated`, `invalid_binary`, `disabled`), optional `ffmpeg` detection with graceful native `m4a`/`opus` fallback, and explicit checksum-verified installation (`InstallYouTubeBinary`).
- Two-stage search & album extraction (`internal/youtubesource/search.go`, `match.go`): sanitized `ytsearchN:` and playlist extraction, Stage-2 parallel shortlist hydration, `- Topic` and noise-tag normalization, duration/live/availability filtering, and zero upstream CDN URL exposure.
- Durable YouTube job ledger (`internal/storage/migrations/012_youtube_source.sql`, `internal/youtubesource/store.go`, `download.go`): `youtube_items`, `youtube_jobs`, and `youtube_job_files` with active-job deduplication (`idx_youtube_jobs_active`), bounded concurrency/rate-limiting/retries, process-group cancellation, restart-interrupted recovery, container magic-byte verification, BEP 52 `pieces_root` hashing (`indexer.ComputeFilePiecesRoot`), and `library.Service.IngestStaged` ingestion under `OriginYouTubeMusic = "youtube_music"`.
- Shared unified `auto_cache` budget enforcement (`internal/library/auto_cache.go`) reused by both `internal/archive` and `internal/youtubesource`.
- Loopback Range streaming (`internal/youtubesource/stream.go`, `/stream/youtube/<token>` in `internal/api/http_stream.go`) with library-first fast path and transparent 403/expiry single-flight URL refresh over allowlisted `httpsource.Client`.
- 14 additive `DaemonService` RPCs (`ProbeYouTube`, `InstallYouTubeBinary`, `SearchYouTube`, `GetYouTubeAlbum`, `OpenYouTubeStream`, `StartYouTubeDownload`, `GetYouTubeJob`, `ListYouTubeJobs`, `CancelYouTubeJob`, `RetryYouTubeJob`, `RemoveYouTubeDownload`, `WatchYouTubeJobs`, `GetYouTubeConfig`, `SetYouTubeConfig`), `[youtube]` TOML configuration & comment-preserving patcher (`internal/config/youtube.go`, `youtube_patch.go`), privacy-safe `GetDiagnosticsResponse.youtube` and Prometheus `peerpolis_youtube_*` metrics (`internal/diag/`), and `peerpolis-cli youtube` subcommands (`cmd/peerpolis-cli/youtube.go`).
- Hermetic fake `yt-dlp` test suites across `internal/config/`, `internal/youtubesource/`, `internal/api/`, `pkg/node/`, and `cmd/peerpolis-cli/` (zero live network).

### Verification

- `make proto-check`, `make version-check`, `CGO_ENABLED=0 go build ./...`, `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./...`, `CGO_ENABLED=0 go test -count=1 ./...`, `go test -race -count=1 ./internal/... ./cmd/... ./pkg/...`, `gofmt -s -w .`, `go vet ./...`, and `make verify` pass.



## [0.34.0] - 2026-12-07

### Milestone

Milestone 18.4.3 — Zero Timestamp for Never-Published Discovery Channels
([SPEC.md §8 M18.4.3](SPEC.md#milestone-1843-core-repo-zero-timestamp-for-never-published-discovery-channels)).

### Fixed

- `groupChannelsToProto` (`internal/api/debrid_source_discovery.go`) now emits `last_publish_ms = 0` whenever `LastPublish.IsZero()` (or `LastPublish.UnixMilli() <= 0`) instead of Go's zero-time negative millisecond timestamp (`-62135596800000`), while preserving positive Unix-ms timestamps for published channels.

### Added

- Regression coverage for zero/pre-epoch and published `last_publish_ms` across unit mapping (`internal/api/debrid_source_discovery_test.go`), end-to-end gRPC `Get/SetDebridSourceDiscoveryConfig`, `GroupDiscoveryChannels` publish-state tracking (`internal/source/discovery_test.go`), and `peerpolis-cli source discovery` text/JSON output (`cmd/peerpolis-cli/milestone18_4_3_test.go`).

### Verification

- `make proto-check`, `CGO_ENABLED=0 go build ./...`, `CGO_ENABLED=0 go test -count=1 ./...`, `go test -race -count=1 ./internal/... ./cmd/... ./pkg/...`, `gofmt -s -w .`, `go vet ./...`, `make version-check`, and `make verify` pass.



## [0.33.0] - 2026-12-07

### Milestone

Milestone 19.2 — Fill Promotion on Real Platforms & Cross-Filesystem Caches
([SPEC.md §8 M19.2](SPEC.md#milestone-192-core-repo-fill-promotion-on-real-platforms--cross-filesystem-caches)).

### Added

- Real pure-Go (`CGO_ENABLED=0`) Windows volume primitives in `internal/library/device_windows.go` via `golang.org/x/sys/windows`: `freeBytes` (`GetDiskFreeSpaceExW`) and `sameDevice` (`GetFileInformationByHandle` `VolumeSerialNumber` with ancestor traversal).
- `windows-test` CI job (`runs-on: windows-latest`, `CGO_ENABLED=0`) in `.github/workflows/ci.yml` running `go test -count=1 ./internal/library ./internal/data ./internal/storage`.
- Cross-filesystem (`EXDEV`) external/Debrid teardown and `SwarmEngine.Close()` shutdown-flush tests (`internal/data/m19_2_crossfs_test.go`), crash-residue `Sweep` / atomic-copy tests (`internal/library/platform_test.go`), and Windows build-tagged tests (`internal/library/platform_windows_test.go`, `internal/data/m19_2_windows_test.go`).

### Changed

- Hardened `library.Service.moveIntoPlace`, `copyFileAtomic`, and `Sweep` (`internal/library/service.go`) to verify copied destination size before removing source, retry transient Windows handle locks cleanly without rolling back a committed destination, and sweep aged `.peerpolis-promote-*.tmp` residue across canonical and `_staging/` directories.
- Reordered `teardownExternalSwarm` (`internal/data/transfer_close.go`) and `dropDebridStream` (`internal/data/debrid_ingest.go`) to capture promotion candidates while torrent metadata is attached, release all torrent/reader/storage OS handles first, run `PromoteVerifiedFillDeferred`, and then reclaim `stream_cache`.
- Updated `SwarmEngine.Close()` (`internal/data/swarm_engine.go`) to flush captured unpromoted verified external/Debrid fills with `allowCopy=true` after closing all torrent and storage handles.

### Verification

- `internal/library` and `internal/data` M19.2 tests pass with `-race`; `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./...` and `go test -c` on `internal/library`, `internal/data`, and `internal/storage` succeed; `.github/workflows/ci.yml` YAML validates; `make proto-check`, `make version-check`, and `make verify` pass.

## [0.32.0] - 2026-12-07

### Milestone

Milestone 19.4 — Promotion Counters & Diagnostics
([SPEC.md §8 M19.4](SPEC.md#milestone-194-core-repo-promotion-counters--diagnostics)).

### Added

- Thread-safe, bounded-label `library.PromotionMetrics` recorder (`internal/library/promotion_metrics.go`) tracking promoted items/bytes, ingest duplicates, pre-flight dedupe hits/bytes, skips and failures by bounded vocabulary (normalizing unknown reasons to `"other"`), deferred promotions, and `auto_cache` evictions/bytes.
- `proto/peerpolis/v1/api.proto`: `ReasonCount` and `LibraryPromotionTelemetry` messages and `GetDiagnosticsResponse.library_promotion` (field 31).
- `diag.LibraryTelemetryProvider` and `diag.LibraryTelemetrySnapshot` in `internal/diag/diagnostics.go`, plus bounded-label Prometheus 0.0.4 exposition (`peerpolis_library_*`) in `internal/diag/metrics.go`.
- `libraryTelemetryAdapter` wired into `diag.Collector` in `pkg/node/`, plus `library_promotion`, `library_promotion_skip`, and `library_promotion_failure` output in `peerpolis-cli diag` (and `--json`).

### Changed

- Instrumented `internal/data/` (`fill_promotion.go`, `external_public.go`, `debrid_ingest.go`, `swarm_engine.go`) to record every promotion outcome, `auto_cache` eviction, and pre-flight / owner-fill `ResolveByPiecesRoot` dedupe hit, distinguishing `policy_disabled` from `origin_filtered`.

### Verification

- Counter/normalization/concurrency tests (`internal/library/promotion_metrics_test.go`), full outcome/eviction/dedupe counter tests (`internal/data/fill_promotion_test.go`), diagnostics sorting and Prometheus label-cardinality tests (`internal/diag/m19_4_metrics_test.go`), end-to-end `Node` `/metrics` and `GetDiagnostics` tests (`pkg/node/milestone19_4_test.go`), and CLI text/JSON tests (`cmd/peerpolis-cli/milestone19_4_test.go`); `make proto-check`, `make version-check`, and `make verify` pass.

## [0.31.0] - 2026-12-07

### Milestone

Milestone 19.3 — Library Config for the Auto-Promotion Policy
([SPEC.md §8 M19.3](SPEC.md#milestone-193-core-repo-library-config-for-the-auto-promotion-policy)).

### Added

- `proto/peerpolis/v1/api.proto`: structured `LibraryPromotionPolicy` message and additive fields on `SetLibraryConfigRequest` (`policy`) and `GetLibraryConfigResponse` (`policy`, `auto_cache_max_total_bytes`, `auto_cache_budget_authority`, `policy_restart_required`).
- `config.PatchLibraryConfigFile` backed by shared line-oriented TOML table-patching helpers (`internal/config/toml_patch.go`) extracted from `source_patch.go`, preserving comments, blank lines, key ordering, and unrelated tables.
- `SwarmEngine.UpdateFillPromotionPolicy` and mutex-guarded policy reads in `internal/data/fill_promotion.go` for race-free live updates, plus `archive.Service.WithAutoCacheBudget` / `SetAutoCacheBudget` in `internal/archive/service.go`.
- `GRPCServer.SetLibraryPolicyApplier` wired in `pkg/node/node.go`, plus `peerpolis-cli library set-policy` and unified budget output in `peerpolis-cli library config`.

### Changed

- Unified the `auto_cache` total budget under `[library].auto_promote_max_total_bytes`: `config.Load` adopts a legacy `[archive].auto_cache_max_total_bytes` only when `[library].auto_promote_max_total_bytes` is absent, `Config.Normalize` syncs `Archive.AutoCacheMaxTotalBytes` to `Library.AutoPromoteMaxTotalBytes`, `GetArchiveConfig` reports the unified library budget, and `SetArchiveConfig` preserves the library budget with a warning instead of splitting it.
- `SetLibraryConfig` accepts `library_dir` relocation, `policy` updates, or both, rejecting invalid policy inputs with `codes.InvalidArgument` before touching `config.toml` or running state.

### Verification

- Config TOML patching, legacy adoption, and cross-section validation tests (`internal/config/library_patch_test.go`); live `UpdateFillPromotionPolicy` `-race` tests (`internal/data/fill_promotion_test.go`); live `AutoCacheBudget` callback and `StartDownload` tests (`internal/archive/service_test.go`); gRPC `SetLibraryConfig`/`GetArchiveConfig`/`SetArchiveConfig` tests (`internal/api/milestone19_3_test.go`); end-to-end `Node` budget unification and live policy toggle tests (`pkg/node/milestone19_3_test.go`); CLI `library config`/`set-policy` tests (`cmd/peerpolis-cli/milestone19_3_test.go`); `make proto-check`, `make version-check`, and `make verify` pass.

## [0.30.0] - 2026-12-07

### Milestone

Milestone 18.4.2 — Per-Group Discovery Channel State
([SPEC.md §8 M18.4.2](SPEC.md#milestone-1842-core-repo-per-group-discovery-channel-state)).

### Added

- `DebridSourceGroupChannel` on the discovery config RPCs: deterministic
  per-group `state` (`active`/`joined`/`inactive`/`unavailable`), a stable
  `reason` (`not_joined`, `no_secret`, `topic_unavailable`,
  `topic_not_joined`, `groups_unavailable`), `topic_derived`, `topic_joined`,
  `advertising` and `last_publish_ms`.
- `peerpolis-cli source discovery [--discovered]` prints the live preferences,
  every configured group's channel state and, optionally, verified discovered
  peers.

### Changed

- Group discovery no longer silently skips groups with no runtime topic: the
  daemon reports eligibility versus activity without exposing the derived topic
  name or any group secret.

### Fixed

- Clients can distinguish "eligible but inactive" from "not joined"/"no
  secret"/"topic not joined" instead of inferring state from tier/key material.

### Verification

- Hermetic tests cover active/joined/inactive/unavailable states, stable reason
  tokens, deterministic ordering and the API↔proto mapping; `make verify`,
  `make proto-check` and `make version-check` pass.
## [0.29.0] - 2026-12-07

### Milestone

Milestone 18.4.1 — Discovery Config Writes Only Discovery Keys
([SPEC.md §8 M18.4.1](SPEC.md#milestone-1841-core-repo-discovery-config-writes-only-discovery-keys)).

### Fixed

- `SetDebridSourceDiscoveryConfig` now patches only `discover_global`,
  `advertise_global`, `discovery_groups` and `advertise_groups` in the `[source]`
  TOML table. Previously it re-rendered the whole table from the running
  configuration, silently reverting a pending `SetDebridSourceConfig` change
  that was waiting for a daemon restart.

### Added

- `config.PatchSourceDiscoveryConfigFile` plus a regression test proving that a
  pending policy/limits write survives a later discovery save (comments and
  unrelated keys preserved).

### Verification

- Config and API suites pass, including the new pending-config preservation
  test; `make verify`, `make proto-check` and `make version-check` pass.
## [0.28.0] - 2026-12-06

### Milestone

Milestone 19.1 — Verified-Fill Auto-Promotion & Reference-Lease Multi-Node Proof
([SPEC.md §8 M19.1](SPEC.md#milestone-191-core-repo-verified-fill-auto-promotion--reference-lease-multi-node-proof)).

### Added

- `[library]` auto-promotion policy: `auto_promote` (default on), per-origin allowlist
  (`debrid`, `external`), per-file/per-release/total auto-cache caps, a free-disk guard and the
  `auto_cache` pin kind. Zero values normalize to conservative defaults; the running policy is reported
  by `GetLibraryConfig`/`peerpolis-cli library config`.
- Verified external-public and Debrid fills are promoted into the unified library through
  `StageReserve` + a hard-link bridge + `IngestStaged`, preserving origin (`external`/`debrid`),
  provenance and `auto_cache` retention.
- Pre-flight library dedupe by BEP 52 `pieces_root` before any provider probe or swarm join, with
  additive `served_from_library`/`library_content_id`/`library_path` fields on the external and Debrid
  open responses; a deduped fill is served from the canonical file over the unchanged loopback URL.
- Owner-side Debrid fill dedupe: a fill whose target file is already library content is reported
  `VERIFIED`/`SEEDING` and re-opened for reciprocal public seeding without dispatching a provider fill or
  charging provider budget.
- Hermetic two-node proof: B publishes a manifest, A records a reference lease for its promoted library
  item and seeds the canonical file in place via `libraryMappedStorage`, and B downloads and verifies the
  content while A keeps exactly one physical file and keeps serving.

### Changed

- Library-backed pool swarms verify their canonical files (`VerifyDataContext`) before advertising a
  complete bitfield and are marked as seeders only after verification.
- `library.Sweep` skips staging directories reported active by the data plane, protecting a promotion
  handoff from the staging TTL.
- `library.TrackMetaFromTags` now owns the single tag-to-naming mapping shared by the catalog pin path
  and fill promotion.

### Verification

- Promotion policy/caps/disk-guard/link-fallback/claim unit tests; one-copy inode/link-count and
  idempotency tests; TTL-exemption and GC/refcount tests; verified-only refusal; pre-flight dedupe with
  zero provider requests; owner quota-dedupe tests; `-race` two-node reference-lease transfer with
  continued seeding; `make verify`, `make proto-check` and `make version-check` pass.

## [0.27.0] - 2026-12-06

### Milestone

Milestone 16.1 — Port-Mapping Reachability Self-Test
([SPEC.md §8 M16.1](SPEC.md#milestone-161-core-repo-port-mapping-reachability-self-test)).

### Added

- `RunPortReachabilityTest` RPC returning `open|closed|cgnat|timeout|no_peer|cooldown|disabled|no_mapping|unsupported`
  with deterministic per-transport rows (transport, purpose, internal/external port, external IP, state,
  evidence, latency, mapping state, category-only error) and a 300 s evidence TTL.
- `/peerpolis/reach/1.0.0` authenticated peer-assisted dial protocol: mutual `DeviceCertificate`
  verification, per-run nonces, domain-separated signatures over canonical payloads, one-shot frames,
  category-only errors and strict rate limits. The prober dials only the requester's own observed public
  IPv4 address, on at most four ports, from a fresh listener-less probe host with no relay and no payload.
- Requester-side corroboration: `open` requires an inbound libp2p connection from the ephemeral probe peer
  on the mapped internal port, or a public BT TCP accept matching the prober's reported source port; a
  prober report alone never yields `open`.
- `GetDiagnosticsResponse.last_reachability_test` (29) and `reachability_test_supported` (30), bounded
  `peerpolis_port_reachability_*` Prometheus families, and `peerpolis-cli diag test-reachability`.

### Changed

- The self-test reuses the port-mapping supervisor's existing active mapping and performs no gateway
  add/delete/renew, so it can never leave a permanent mapping behind; `disabled`, `cgnat` and `no_mapping`
  are returned before any prober traffic.
- The public BitTorrent TCP listener is created by the daemon, wrapped with a bounded accept trace and
  injected into `publicClient` via `AddListener`; the library's own TCP listener creation is suppressed for
  that client only and TCP dialing is restored with an explicit network dialer. UDP/uTP/DHT and the M16
  mapping targets are unchanged.

### Verification

- `make verify`, `make proto-check` and `make version-check`; hermetic tests for
  open/closed/identity-mismatch/timeout/cgnat/disabled/no-peer/cooldown/no-mapping, abuse rejections,
  zero gateway mutations, stale evidence and the wrapped-listener public-BT regression, under
  `CGO_ENABLED=0` and `-race`.

## [0.26.0] - 2026-12-05

### Milestone

Milestone 20.2 — Durable Archive Seeds & Auto-Cache Capacity
([SPEC.md §8 M20.2](SPEC.md#milestone-202-core-repo-durable-archive-seeds--auto-cache-capacity)).

### Added

- Durable `archive_seed_files` registry (migration 011) with job id, library
  rel path, mime type, seed error and content index; store APIs for upsert,
  list, state transitions and content-id cleanup.
- `Service.ResumeSeeds`: after a daemon restart, resolve persisted seed content
  from the unified library, re-verify the archive torrent and re-open the
  public seed swarm; missing/changed content is marked failed.
- Archive removal now deletes seed registry rows for removed content.

### Changed

- `auto_cache_max_total_bytes` is enforced before starting an auto-cache job:
  oldest `auto_cache` pins are evicted (unreferenced content deleted) until the
  estimate fits, skipping active paths; otherwise the job fails instead of
  exceeding the owner budget.
- Node wires the active-path predicate into archive auto-cache eviction and
  resumes durable seeds after attaching the torrent adapter.

### Verification

- Hermetic seed-store persistence/state/cleanup tests and oldest-first
  auto-cache eviction tests (including active-candidate refusal); archive,
  storage and node suites pass under `CGO_ENABLED=0`/`-race`.

## [0.25.0] - 2026-12-05

### Milestone

Milestone 20.1 — Matched Archive Seeding from HTTP/ZIP/Extracted Files
([SPEC.md §8 M20.1](SPEC.md#milestone-201-core-repo-matched-archive-seeding-from-httpzipextracted-files)).

### Added

- `seed_http_matched` now defaults to **true** for Core M20.1: files acquired
  through HTTP per-file, HTTP ZIP or ZIP extraction seed the item's archive
  torrent when their bytes match a torrent entry.
- `internal/data/external_seed.go` materializes matched canonical library files
  (hardlink/copy) at their torrent-relative paths, creates sparse placeholders
  for unheld torrent files, opens the public swarm and verifies local data so
  the daemon seeds reciprocally without creating a new infohash.
- Archive job seed integration: post-import matched seeding for HTTP/ZIP jobs,
  torrent-transport seeding retained, per-file seedability/seed-state reporting
  and `seed=false` opt-out.
- `pkg/node` TorrentDownloader `SeedFiles` adapter and archive service seed
  mapping for torrent file indices/offsets.

### Changed

- Archive jobs with matched torrent files now report `seed_state=seeding` and
  count seed bytes; unmatched files report `seedable=false` with a reason.
- The archive seed cache reuses the external stream cache paths and never
  writes to the canonical library.

### Verification

- Hermetic tests for seed eligibility mapping, matched/unmatched file reasons,
  hardlink/copy materialization, sparse placeholders and archive service seed
  state; existing M20 HTTP/ZIP/job/library fixtures. No live archive.org calls.
- `go test ./...`, `make proto-check`, `make version-check` and `make verify`
  pass.


## [0.24.0] - 2026-12-05

### Milestone

Milestone 20 — External HTTP Source Engine & Archive.org Provider
([SPEC.md §8 M20](SPEC.md#milestone-20-core-repo-external-http-source-engine--archiveorg-provider)).

### Added

- Generic hardened external HTTP data plane (`internal/httpsource`): HTTPS-only
  host policy with allowlist priority over denylist, wildcard public hosts,
  loopback/private/link-local/metadata SSRF floor, redirect revalidation,
  cross-origin secret stripping, Range/resume, size/hash caps and lazy Range
  readers for loopback playback and archive boundary/webseed fills.
- Archive.org provider (`internal/archive`): advanced-search/scrape discovery,
  item metadata, `_files.xml` checksums/btih, v1 archive torrent parsing,
  restricted/private classification, per-file seedability, and a source plan
  with torrent/HTTP-file/HTTP-ZIP options, quality/format selection, boundary
  estimates and fallback reasons.
- Durable archive jobs and SQLite migration `010_external_http_archive.sql`
  (`archive_items`, `archive_jobs`, `archive_job_files`, `archive_seed_files`,
  library provenance columns), with restart-interrupted recovery, cancel,
  retry, remove, per-file state and an archive job watch stream.
- Archive HTTP/ZIP ingestion into the M19 unified library through a new batch
  `IngestStaged` API: origin `archive_org`, archive scope/provenance, canonical
  library paths, deliberate/auto_cache pins, content dedupe and safe ZIP
  extraction (path/symlink/device rejection, entry/central-directory/ratio/size
  caps, CRC verification, media filter).
- Torrent transport through the existing public swarm and verified archive
  metainfo, with reciprocal seeding and BEP 19 webseeds; HTTP fallback when
  torrent transport is unavailable.
- Loopback archive playback proxy at `/stream/archive/<token>` backed by the
  generic Range reader, so clients can play archive HTTP files without direct
  upstream URLs.
- New archive RPCs and `peerpolis-cli archive ...` commands; `[archive]` and
  `[archive.http_policy]` configuration plus `storage.archive_cache_dir`.

### Changed

- `internal/config.Paths` gains the managed `archive_cache` root; node wiring
  protects it from user shares.
- Auto-cache archive downloads honor owner-approved defaults (100 GiB total,
  10 GiB per album, prompt above 2 GiB) and select a single format family from
  multi-format archive torrents/ZIPs.

### Verification

- Hermetic `httptest`/temp-dir tests for HTTP policy/SSRF/hash/resume/range,
  archive search/metadata/files.xml/torrent fixtures, source plan
  quality/seedability/fallback, ZIP hardening, durable job lifecycle, library
  batch ingestion/dedupe/pins, and archive download → library import.
- `go test ./...`, `go test -race`, `make proto-check`, `make version-check`
  and `make verify` pass; no live archive.org calls in automated tests.

## [0.23.0] - 2026-12-05

### Milestone

Milestone 18.4 — Group-Scoped Signed Source-Peer Discovery
([SPEC.md §8 M18.4](SPEC.md#milestone-184-core-repo-group-scoped-signed-source-peer-discovery)).

### Added

- `GroupManager.SourceDiscoveryTopic`: HMAC-SHA256(GroupSecret) topic derivation
  for joined groups with key material.
- Multi-channel signed discovery (global + per-group) with scope/group binding,
  per-group advertisement flags and independent subscriptions.
- `[source] discovery_groups` / `advertise_groups` (default empty, capped) and
  matching discovery-config RPC fields, applied live and persisted atomically.

### Changed

- The verified discovered-peer list now includes group-scoped entries with their
  public group ID; group topics accept only `GROUP` advertisements for their own
  group.

### Fixed

- Group members can now find each other as source peers without exposing the
  role or membership on the public discovery topic.

### Verification

- Hermetic tests for group-scoped advertisement propagation between two nodes
  with the same derived topic, no-provider degradation, and unchanged
  global/grant/config behaviour (`CGO_ENABLED=0`, `-race`).
- `make verify`, `make proto-check` and `make version-check` pass.

## [0.22.0] - 2026-12-05

### Milestone

Milestone 18.3 — Signed Source-Peer Discovery (Global Opt-In + Grants)
([SPEC.md §8 M18.3](SPEC.md#milestone-183-core-repo-signed-source-peer-discovery-global-opt-in--grants)).

### Added

- Domain-separated Ed25519 device signing (`SignDomain`/`VerifyDomainSignature`)
  for non-proto-message payloads.
- Signed `DebridSourceAdvertisement` carrying only peer/UserID, bounded public
  addresses and capability flags.
- Opt-in global discovery over the `/peerpolis/source-ad/1.0.0` GossipSub topic
  (default off, consent warnings, bounded cache, TTL and per-peer rate limits).
- Out-of-band signed grants: create (default 7 days, max 30) and verify/import.
- RPCs `Get/SetDebridSourceDiscoveryConfig`, `ListDiscoveredSourcePeers`,
  `CreateSourcePeerGrant`, `ImportSourcePeerGrant`; discovery booleans in the
  `[source]` configuration surface.

### Changed

- `[source]` gains `discover_global` and `advertise_global` (default false),
  persisted by the existing atomic TOML patch and applied live.

### Fixed

- Source peers no longer have to be exchanged out of band only: verified,
  short-lived advertisements and signed grants provide discovery without
  searching for content.

### Verification

- Hermetic tests for sign/verify/tamper/cross-domain rejection, grant
  round-trip and filtering, disabled-by-default, and global advertisement
  propagation between two connected libp2p hosts (`CGO_ENABLED=0`, `-race`).
- `make verify`, `make proto-check` and `make version-check` pass.

## [0.21.0] - 2026-12-05

### Milestone

Milestone 18.2 — Debrid Source Seeding State & Configuration RPC
([SPEC.md §8 M18.2](SPEC.md#milestone-182-core-repo-debrid-source-seeding-state--configuration-rpc)).

### Added

- Additive wire capability `seeding_state_v1`: a retained verified Debrid fill
  is reported to capable requesters as `SEEDING`, while legacy requesters keep
  receiving `VERIFIED`.
- A post-verification heartbeat: retained fills re-announce their state on the
  one-minute retention sweep, and re-attaching requesters receive it
  immediately.
- `GetDebridSourceConfig`/`SetDebridSourceConfig` local RPCs exposing the
  `[source]` policy and limits, including the M18.1 verification/history fields.

### Changed

- The daemon can now update the `[source]` TOML table in place, preserving
  comments, key order and all other tables; every write requires a daemon
  restart (`restart_required=true`) because the role reads its policy at start.

### Fixed

- Requesters no longer time out locally after a verified fill: they receive a
  truthful seeding state and periodic heartbeats for the whole retention window.

### Verification

- Hermetic tests for capability-gated `SEEDING` vs legacy `VERIFIED`, heartbeat
  pushes on the retention sweep, `[source]` patch round-trips that preserve
  comments/other tables and append a missing table, validation/normalization,
  and the get/set gRPC contract (`CGO_ENABLED=0`, `-race`, `vet`).
- `make verify`, `make proto-check` and `make version-check` pass.

## [0.20.0] - 2026-12-05

### Milestone

Milestone 18.1 — Debrid Source Completion: Dead-Torrent Fills & Request Lifecycle
([SPEC.md §8 M18.1](SPEC.md#milestone-181-core-repo-debrid-source-completion--dead-torrent-fills--request-lifecycle)).

### Added

- `DebridSourceFillEvent` carries the daemon-resolved `file_path`, `file_size`,
  `mime_type`, `metadata_source` and a bounded `files[]` summary, so an owner
  client can mint a provider link for metadata-cached or requester-supplied
  torrents without a public-swarm lookup.
- `InspectExternalTorrentRequest.metainfo` (hash-verified, <= 2 MiB) resolves a
  torrent the owner client obtained elsewhere; only verified metainfo is
  write-through cached in the manifests directory.
- Local RPCs `CancelDebridSource` and `ListDebridSourceRequests`; requester-side
  `wireCancel`; owner-side cancel that stops the daemon-side fetch through the
  existing `CloseTransfer` path.
- Persisted Debrid source request/fill lifecycle (migration
  `009_debrid_source_requests.sql`), bounded history, role-scoped listing and
  deterministic keyset pagination.
- CLI `source info|status|requests|cancel|request`.
- Error categories `METAINFO_UNAVAILABLE`, `UNVERIFIED`, `INTERRUPTED`,
  `ALREADY_TERMINAL`, `NOT_CANCELLABLE`, `UNSUPPORTED`.
- Configuration `[source] verification_grace_seconds`, `history_retention_seconds`
  and `history_max_entries`.

### Changed

- A fill is reported `VERIFIED` only after `TRANSFER_STATE_SEEDING`; a transfer
  that merely completed is reported `FAILED`/`UNVERIFIED` after the verification
  grace period.
- Provider budget is charged with the bytes actually fetched for every
  provider-linked fill (verified, failed, timed out, cancelled), not only for
  verified fills; counters are never decremented.
- A last-requester disconnect cancels a queued/fetching fill; a retained
  `VERIFIED` fill still follows the owner retention policy.
- Restart marks every non-terminal request/fill `FAILED`/`INTERRUPTED`, releases
  retention markers, and never resumes provider spend.

### Fixed

- Requester cancellation no longer leaves an already-dispatched owner fill
  running silently.
- The documented “decoder rejects unknown fields” claim in
  `docs/debrid-gateway/README.md` was incorrect and has been corrected.

### Verification

- Hermetic Go tests under `CGO_ENABLED=0` and `-race` covering metainfo trust
  (size, v1/v2 hash, piece layers, path safety, no unverified persistence),
  fill-event path resolution, the six-row cancellation matrix, idempotency and
  races, budget charging, restart recovery, list ordering/pagination/privacy,
  and the adversarial rows.
- `make verify`, `make proto-check` and `make version-check` pass.

## [0.19.0] - 2026-12-05

### Milestone

Milestone 19 — Unified Content Library, In-Place Seeding & Storage Deduplication
([SPEC.md §8 M19](SPEC.md#milestone-19-core-repo-unified-content-library-in-place-seeding--storage-deduplication)).

### Added

- `internal/library`, the daemon-owned unified content library: deterministic
  `Album Artist/Album [Year]/NN - Title` naming, torrent-tree preservation for
  non-album releases (`Artist/<torrent>/…` or `_Other/<torrent>/…`), NFC
  sanitization with 120-byte component caps, case-insensitive ` (2)` collision
  suffixes, streaming `sha256:<hex>` content identity, per-album
  `.peerpolis-album.json` sidecars, pins (`deliberate`, `auto_cache`,
  `prefetch`, `pool_seed`), references, move-tolerant scanning with
  sidecar recovery, one-time legacy offline import, pool consolidation, and
  reference-drift verification/repair.
- Migration `008_unified_library.sql`: `library_items`, `library_refs`,
  `library_pins`, `storage_leases.mode`/`content_id`, and
  `storage_layout.library_dir`.
- Staging under `<library>/_staging/<transfer_id>/` with atomic rename
  promotion, dedupe at pin resolution, promotion, and pool consolidation, and
  TTL eviction limited to staging.
- Reference pool leases: a manifest whose files are all held by the library is
  seeded in place through a read-only storage rooted at the library (via
  `RegisterReadOnlySource`) instead of being copied into `group_pool/`; the
  lease records `mode='reference'`, `content_id`, and the canonical path, and
  eviction removes only the lease/ref.
- Local gRPC surface: `GetLibraryConfig`, `SetLibraryConfig`,
  `PinLibraryItems`, `UnpinLibraryItems`, `ListLibraryPins`,
  `ResolveLibraryPath`, `ScanLibraryRoot`, `GetLibraryStats`,
  `ImportLibraryLegacy`, `ConsolidateLibrary`, and `VerifyLibraryRefs`;
  `PinLibraryItems` downloads a missing file through `OpenStream` into staging
  and promotes it into the library.
- CLI: `peerpolis-cli library scan|relocate|stats|pins|consolidate|verify-refs|import-legacy`.
- `[storage] library_dir` configuration (absolute, restart-only) and
  `GetLibraryConfig`/`SetLibraryConfig` validation with `accept_relocation`.

### Changed

- A deliberate download, album auto-cache, prefetch, Debrid fill, and pool seed
  of the same content now reference one physical file; pool leases for held
  content no longer duplicate bytes.
- `StorageGC` protects the library root and reference-lease paths and excludes
  reference leases from pool byte accounting and LRU budget eviction.
- Pool quota accounting reads `storage_leases.mode` and treats reference leases
  as seeding, not donated storage.

### Fixed

- Offline pins no longer cost a second daemon copy under `stream_cache` plus a
  client copy, and moving/renaming a file inside the library no longer breaks
  the share: `ScanLibraryRoot` re-attaches by content hash and marks files
  moved outside `missing` without deleting pins.
- Legacy flat offline directories can be imported idempotently; a duplicate
  import returns `duplicate` instead of creating a second item.

### Verification

- `make proto-check`, `CGO_ENABLED=0 go build ./...`, full and `-race` test
  suites, `gofmt`, `go vet`, and `GOFLAGS=-p=1 make verify`.
- Milestone 19 tests cover canonical naming, sanitization/collisions, one-copy
  pin/cache/dedupe behavior, reference leases and their eviction, re-pin after
  deletion, move re-attachment, missing-outside-root, idempotent legacy import,
  atomic staging promotion, zero-ref GC, ref-drift repair, sidecar recovery,
  root guards, and library-aware GC.

## [0.18.0] - 2026-12-05

### Milestone

Milestone 18 — Debrid Source Peer: Owner-Account Source Role
([SPEC.md §8 M18](SPEC.md#milestone-18-core-repo-debrid-source-peer--owner-account-source-role)).

### Added

- Optional, off-by-default owner-account Debrid source role (`internal/source`)
  with `[source]` configuration (`enabled`, `policy`, `allowlist`,
  `max_file_bytes`, `max_concurrent_fills`, `queue_size`,
  `requests_per_minute`, `max_requests_per_day`, `daily_budget_bytes`,
  `daily_max_fills`, `retention_seconds`, `max_cache_bytes`,
  `fill_timeout_seconds`), conservative zero-value defaults, and validation.
- Authenticated `/peerpolis/debrid/1.0.0` control protocol: uvarint-framed
  JSON `Hello`/`HelloAck` with `DeviceCertificate` verification against the
  libp2p peer key and 10-minute clock-skew rejection; hash-only `SourceRequest`
  with a required file index and optional hash-verified metainfo; accepted,
  rejected, status and cancel messages; category-only errors. No URL, host,
  header, tracker, magnet, file path, group ID or credential is accepted or
  emitted.
- Owner-side fill coordinator: policy (`open`/`allowlist` by `UserID`), bounded
  queue, dedupe by `(info_hash, file_index)`, concurrency cap, per-requester
  minute/day quotas, UTC-day provider budget, fill timeout, transfer-tracker
  observation, verified-cache retention, and owner counters.
- Local gRPC bridge: `WatchDebridSourceFills`, `ReportDebridSourceFill`,
  `RequestDebridSource`, `GetDebridSourceStatus`, `GetDebridSourceInfo`, plus
  source-additive `DebridSourceState`/message definitions. The owner client
  keeps the provider key and uses the existing `OpenDebridPublicStream`; the
  daemon never stores or receives credentials.
- Requester-side source tracking with public-BT swarm hints for magnet `x.pe`,
  category-only failures, and a bounded post-terminal status window.
- Source-cache retention in `internal/data`: `RetainDebridSource`,
  `ReleaseDebridSource`, `IsDebridSourceRetained`, sweep/count helpers, and
  idle-eviction exclusion while retained. Retained content stays in
  `stream_cache`, never in `group_pool`.
- Documentation under `docs/debrid-gateway/` (model, configuration, API,
  retention, security, provider-terms risk, deployment constraints, rejected
  search and deferred relay).

### Changed

- `pkg/node` constructs and wires the source service, starts its stream handler
  only when enabled, attaches it to the gRPC server, and closes it before the
  swarm engine; the feature is inert by default and no existing behaviour
  changes when `[source].enabled = false`.
- `OpenDebridPublicStream` now reports a successful transfer to the source
  coordinator so a pending fill can be matched without exposing any provider
  data.

### Verification

`make proto`, `make proto-check`, `CGO_ENABLED=0 go build ./...`,
`CGO_ENABLED=0 go test -count=1 ./...`, `go test -race` on the affected
packages, `gofmt -s -l .`, `go vet ./...`, and `make version-check` pass. New
tests cover hash/metainfo validation and frame caps, device-certificate and
timestamp rejection, open/allowlist policy, per-requester quotas, owner fill
dispatch, verified/declined state transitions, budget counters, retention
keep/release/expiry, category-only error mapping, config defaults/TOML, and
gRPC handler preconditions.

## [0.17.0] - 2026-12-05

### Milestone

Milestone 17 — Connection & Tracker Diagnostics Telemetry
([SPEC.md §8 M17](SPEC.md#milestone-17-core-repo-connection--tracker-diagnostics-telemetry)).

### Added

- `GetDiagnostics` contract extension: request pagination fields 1–4 and response
  fields 22–28 (`connections`, `connection_summary`, `trackers`,
  `connections_total`, `trackers_total`, `connections_limit`,
  `trackers_limit`) with six additive enums/messages. Fields 1–21 are unchanged.
- Bounded connection inventory (`internal/control`): full and short peer ID,
  verified `user_id`, direction, transport (TCP/QUIC/WebTransport),
  relayed/direct, sanitized remote multiaddr, opened/last-activity timestamps,
  sorted open-stream protocols, active streams, bytes and rate counters,
  discovery source, and the libp2p limited flag. Bounded to 1000 entries.
- Direction/protocol/plane/discovery summary computed over the full bounded set,
  with fixed deterministic ordering and pre-pagination totals.
- Discovery-source attribution registry (`mdns`, `dht`, `private_pex`, `manual`,
  `inbound`, `unknown`) with priority upgrades, a 4096-peer cap, and 1h TTL
  eviction.
- Tracker status registry (`internal/data`) for external public/hybrid swarms:
  stable `tracker_id`, sanitized scheme/host, protocol, tier, origin,
  categorized state and error, last observation time, injected/private flags,
  and swarm-level seeder/peer counts. Bounded to 2048 entries, sorted
  deterministically, and never recorded for private/ISOLATED/group swarms.
- Bounded Prometheus sections (`peerpolis_libp2p_connections`,
  `peerpolis_libp2p_streams`, `peerpolis_libp2p_bytes_total`,
  `peerpolis_trackers`) labelled only by direction/transport/relayed/protocol/
  state, and deterministic `peerpolis-cli diag` connection/tracker sections with
  `--connections-limit` (default 20, max 200) and `--trackers-limit`
  (default 20, max 500).

### Changed

- `internal/diag.Collector` accepts optional `Connections`/`Trackers` providers
  and exposes `SnapshotPage`; `Snapshot` remains the zero-options wrapper, so
  M0–M16 callers compile and behave unchanged (nil providers yield empty
  sections).
- The public BitTorrent client's `TrackerDialContext` is wrapped only when
  public trackers are enabled, to record sanitized dial-layer observations; the
  dial result and error are returned unchanged and no announce/scrape/DNS probe
  traffic is added.
- Tracker telemetry is honest about library limits: `next_announce_estimate` is
  always `0` (unknown) and `last_error` only carries transport/dial-layer
  failures observed through `TrackerDialContext` (`dns`, `timeout`, `refused`,
  `tls`, `http_error`, `unsupported`); raw URLs, userinfo, passkeys, query
  strings, and raw library errors are never exposed in protobuf, logs, CLI, or
  metrics.

### Verification

`make proto`, `make proto-check`, `CGO_ENABLED=0 go build ./...`,
`CGO_ENABLED=0 go test -count=1 ./...`, `go test -race -count=1 ./internal/...
./cmd/... ./pkg/...`, `gofmt -s -l .`, `go vet ./...`, and `make version-check`
pass. New M17 tests cover deterministic ordering and summary math, pagination
clamps, full-set tracker state counters, nil-provider backward compatibility,
secret absence in the serialized response, byte-identical repeated snapshots,
transport/direction classification, discovery-source priority and bounds,
connection snapshot bounds, tracker URL normalization/redaction, error
categorization, dial-hook error preservation, zero entries for private/ISOLATED
swarms, end-to-end gRPC pagination, CLI sections, and bounded metrics labels.

## [0.16.0] - 2026-12-04

### Milestone

Milestone 16 — UPnP / NAT-PMP Port Mapping & Internet Reachability
([SPEC.md §8 M16](SPEC.md#milestone-16-core-repo-upnp--nat-pmp-port-mapping--internet-reachability)).

### Added

- Unified port-mapping supervisor in `internal/network` that maps libp2p TCP,
  libp2p QUIC/UDP, and the public BitTorrent TCP listener through UPnP-IGD and
  NAT-PMP, with injectable gateways/discovery for hermetic tests.
- `[network] port_mapping` (`auto|upnp|natpmp|off`, default `auto`) and
  `[network] port_mapping_lease_seconds` (default 3600), plus
  `--port-mapping` / `--port-mapping-lease-seconds` daemon flags. Mapping is
  forced off by `--disable-nat` and forced-private reachability before any
  gateway traffic.
- Gateway-reported lease renewal, bounded retry/backoff, rediscovery after
  gateway loss, WAN IP change re-add, port-conflict ownership handling, and
  bounded release on shutdown.
- Diagnostics fields 18–21 (`internet_reachability`, `internet_reachable`,
  `port_mapping`, `nat_reachability_forced`), five new enums, deterministic
  `peerpolis-cli diag` output, and Prometheus mapping/reachability metrics.
- Conservative `internet_reachable` verdict: mapping-only evidence is
  `mapped_unverified`; only genuine AutoNAT public reachability yields
  `reachable_direct`.

### Changed

- `goupnp`, `go-nat-pmp`, and `go-netroute` are promoted from indirect to
  direct dependencies (versions unchanged, pure Go).
- Hermetic tests use a loopback NAT-PMP UDP fixture and an injected UPnP IGD
  HTTP/SOAP fixture; no SSDP multicast or real gateway is used.

### Verification

`CGO_ENABLED=0 go build ./...`, the full test suite, `-race` over
`./pkg/... ./internal/... ./cmd/... ./testbed/...`, `make proto-check`, and
`make version-check` pass.

## [0.15.0] - 2026-12-03

### Milestone

Milestone 15 — Versioning & Release Hygiene
([SPEC.md §8 M15](SPEC.md#milestone-15-core-repo-versioning--release-hygiene)).

### Added

- Repository-root `VERSION` as the single program-version source, with a
  committed `internal/version/version_gen.go` generated by `make version`.
- `make version-check`, an offline drift guard covering the Go constant,
  `PKGBUILD`, `release.sh`, CI/release workflows, changelog, and documentation.
- Shell-level drift tests and binary/RPC version-surface tests.
- `RELEASING.md` with the bump, tag, and post-release checklist.

### Changed

- Development builds report `0.15.0+dev` instead of the stale `0.10.0-dev`;
  release builds inject the bare `0.15.0` through `release.sh`/`PKGBUILD`.
- `release.sh` reads `VERSION` only, rejects environment overrides and dirty
  tracked trees, validates tags with `--require-tag`, and preserves reproducible
  archive flags.
- `build-binaries.sh` injects `Commit`/`BuildDate` without a release `Version`.
- `testbed/Dockerfile` no longer hardcodes a version and inherits `+dev`.
- CI and the release workflow run the version guard; publishing is gated to tag
  pushes and release archives/binaries are verified after signing.

### Verification

- `make version-check` passes on the clean tree and fails on intentionally
  drifted copies.
- All four binaries, `Ping.version`, and `GetNodeStatus.version` agree on the
  semantic version.

## [0.14.0] - 2026-12-03 (retroactive, untagged)

### Added

- `CloseTransfer` RPC with idempotent close, cache reclamation, and canceled
  transfer lifecycle events ([SPEC.md §8 M14](SPEC.md)).
- `peerpolis-cli transfers list|close` support.

## [0.13.0] - 2026-12-03 (retroactive, untagged)

### Added

- Metainfo tracker exposure through `InspectExternalTorrent`.
- Configured `[data_plane] extra_trackers` injection for external public and
  Debrid swarms, with group/`ISOLATED` isolation preserved
  ([SPEC.md §8 M13](SPEC.md)).

## [Pre-versioning] — M0–M12 (retroactive summary)

These milestones predate the versioning policy. No tags or releases were created
for them; the table preserves one row per milestone for traceability.

| Milestone | Summary | SPEC |
| :--- | :--- | :--- |
| M0 | Workspace, tooling, protobuf, SQLite, and cryptography foundation | [SPEC.md](SPEC.md) |
| M1 | Control plane MVP: identity, trust circles, Tier 0 and Tier N groups | [SPEC.md](SPEC.md) |
| M2 | Data plane bridge: dual-mode BitTorrent v2 transfers | [SPEC.md](SPEC.md) |
| M3 | Multi-group search and multi-author channels | [SPEC.md](SPEC.md) |
| M4 | Collective storage pool, proactive seeding, contract engine | [SPEC.md](SPEC.md) |
| M5 | Local gRPC API and sequential media streaming proxy | [SPEC.md](SPEC.md) |
| M6A | Public group Ultrapeers and embeddable node package | [SPEC.md](SPEC.md) |
| M7 | Multi-device identity, pairing, and key recovery | [SPEC.md](SPEC.md) |
| M8 | NAT traversal, headless seedbox, storage hygiene, diagnostics | [SPEC.md](SPEC.md) |
| M9 | Ephemeral group sessions, Stremio bridge, terminal monitor | [SPEC.md](SPEC.md) |
| M10 | Chaos testbed, CI/CD, and multi-platform distribution | [SPEC.md](SPEC.md) |
| M11 | Debrid-to-swarm ingestion and transfer progress telemetry | [SPEC.md](SPEC.md) |
| M12 | Global shared folders and storage path RPCs | [SPEC.md](SPEC.md) |
