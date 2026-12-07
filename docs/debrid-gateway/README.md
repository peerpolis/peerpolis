# Debrid Source Peer (Core M18)

Status: **implemented, off by default.** This directory documents the optional
owner-account Debrid source role added by Core Milestone 18 (`SPEC.md` §8 M18).

## Model

The role turns a peer that already has a Debrid provider configured into an
on-demand **source** for the public BitTorrent plane:

1. A requester asks a source peer for one file by `info_hash` (never a URL,
   tracker, magnet, header or group identifier) over the authenticated
   `/peerpolis/debrid/1.0.0` control stream.
2. The owner's daemon applies policy, per-requester quotas, a bounded queue and
   a UTC-day provider budget, then dispatches a fill event to the owner's
   **local client** (`WatchDebridSourceFills`).
3. The client — which is the only holder of the provider key — mints a link for
   the owner's own account and calls the existing `OpenDebridPublicStream` RPC
   over loopback.
4. The owner's daemon fetches on the owner's device, verifies BEP 52 pieces,
   and seeds on `publicClient` with `NoUpload=false`.
5. The requester joins the public swarm as for any external torrent
   (`OpenExternalPublicStream`) using DHT/trackers/PEX and/or the returned
   `x.pe` swarm hint, verifies every piece with BitTorrent, and seeds back.

No account, API key, signed URL, provider identity, tracker, group ID or
`GroupSecret` crosses peers. The daemon keeps **zero** provider code and **zero**
credential storage; the data plane is the existing BitTorrent plane.

## Configuration

```toml
[source]
enabled = false              # the role is inert until explicitly enabled
policy = "open"              # "open" or "allowlist"
allowlist = []               # requester UserIDs accepted in allowlist mode
max_file_bytes = 8589934592
max_concurrent_fills = 4
queue_size = 32
requests_per_minute = 2
max_requests_per_day = 60
daily_budget_bytes = 21474836480
daily_max_fills = 50
retention_seconds = 86400
max_cache_bytes = 21474836480
fill_timeout_seconds = 1800
# Milestone 18.1 lifecycle bounds:
verification_grace_seconds = 300
history_retention_seconds = 604800
history_max_entries = 2000
```

Zero values normalize to these conservative defaults. Provider/key opt-in is a
**client** setting and remains per provider/API key; the daemon cannot and must
not see it.

## Local gRPC surface

| RPC | Purpose |
| --- | --- |
| `WatchDebridSourceFills` | owner client stream of fill events |
| `ReportDebridSourceFill` | owner client declines/fails a fill with a category |
| `RequestDebridSource` | requester asks a source peer to materialise one file |
| `GetDebridSourceStatus` | requester polls state, verified bytes, swarm hints, cancel outcome |
| `GetDebridSourceInfo` | owner counters/policy for diagnostics and UI |
| `CancelDebridSource` | cancel a local requester request and/or owner fill with honest spend/retention booleans (M18.1) |
| `ListDebridSourceRequests` | persisted requester requests and owner fills, role-scoped, keyset-paginated (M18.1) |
| `GetDebridSourceConfig` | running `[source]` policy/limits plus the config path (M18.2) |
| `SetDebridSourceConfig` | validate + patch the `[source]` TOML table atomically; `restart_required=true` (M18.2) |
| `Get/SetDebridSourceDiscoveryConfig` | live global discovery preferences with consent warnings (M18.3) |
| `ListDiscoveredSourcePeers` | verified, unexpired signed advertisements/grants (M18.3) |
| `CreateSourcePeerGrant` | sign an out-of-band discovery grant (M18.3) |
| `ImportSourcePeerGrant` | verify and add an out-of-band grant (M18.3) |

`OpenDebridPublicStream` is unchanged and is how the owner client hands the
minted link to its daemon. The handler links a successful transfer back to the
pending fill by `(info_hash, file_index)`.

## File resolution and dead torrents (Milestone 18.1)

Dead torrents — the central Debrid use case — can only be materialised when a
party can supply hash-verified metainfo. M18.1 makes that work end to end:

* If the requester supplies `metainfo`, the owner daemon verifies it, persists it
  before dispatch, and the fill event carries the resolved `file_path`,
  `file_size`, `mime_type`, `metadata_source = REQUEST` and a bounded `files[]`
  summary. The owner client needs no public-swarm lookup.
* If the daemon already has a verified `.torrent` in its manifests cache (from an
  earlier fill or from `InspectExternalTorrent` with metainfo), the event resolves
  from it with `metadata_source = MANIFEST_CACHE`.
* `InspectExternalTorrentRequest.metainfo` accepts a hash-verified blob (2 MiB
  cap) and write-through caches only verified bytes, so a `.torrent` the owner
  client obtains from any source can resolve the file list and let the unchanged
  `OpenDebridPublicStream` verify/seed offline.
* If no metainfo is available anywhere, the fill is declined with the category
  `METAINFO_UNAVAILABLE` before any provider call. There is no “served but
  unverifiable” state: `VERIFIED` is only emitted after
  `TRANSFER_STATE_SEEDING`, and a completed-but-unverified ingest ends
  `FAILED`/`UNVERIFIED` after the verification grace period.

Metainfo is untrusted data: it is size capped, its v1 or v2 infohash is
recomputed, piece length/file count are bounded, BEP 52 piece layers are
validated, paths are display-only (never joined to the filesystem), and nothing
is persisted before verification.

## Cancellation and lifecycle (Milestone 18.1)

* A requester sends the `CancelSource` wire frame, then waits briefly for the
  owner's truthful status. If the owner cancels the fill, it reports `STOPPED`;
  if the fill was already retained as `VERIFIED`, it reports
  `CONTINUES_RETENTION` and the owner keeps seeding under `retention_seconds`.
* The owner cancels a fill only when no requester remains and the fill is not
  retained, and it stops daemon-side provider bandwidth through the existing
  `CloseTransfer` path. A provider link already minted and bytes already pulled
  cannot be un-spent; the RPC response says so with
  `provider_spend_already_committed`.
* Capability negotiation is additive (`capabilities` in `hello`/`hello_ack`);
  against an older owner the requester reports `owner_cancel_supported=false`
  and `owner_fill_may_continue=true` instead of a false success.
* Both sides persist the lifecycle in `debrid_source_requests` (migration `009`).
  On restart every non-terminal row becomes `FAILED`/`INTERRUPTED`, retention
  markers are released, and nothing resumes or silently spends provider quota.

## Seeding state and configuration (Milestone 18.2)

* A verified, retained fill is reported as `SEEDING` to requesters that advertised
  the additive `seeding_state_v1` wire capability; legacy requesters keep seeing
  `VERIFIED`. The one-minute retention sweep re-announces the state as a
  post-verification heartbeat, so a requester does not fall back to a local
  timeout while the owner keeps seeding.
* `GetDebridSourceConfig` returns the **running** `[source]` configuration and
  the config file path. `SetDebridSourceConfig` validates/normalizes the values,
  patches only the `[source]` table of the TOML file atomically (comments, key
  order and other tables preserved) and returns the normalized config with
  `restart_required=true` plus a restart warning: the role reads its policy at
  daemon start, so nothing is silently applied live.

## Signed discovery (Milestone 18.3)

Discovery exchanges a signed, short-lived `DebridSourceAdvertisement` that
carries only the peer ID, UserID, bounded public addresses and capability flags
(no provider, account, budget or policy data). Two scopes exist:

* **Global opt-in** (`[source] discover_global` / `advertise_global`, both
  default false) over `/peerpolis/source-ad/1.0.0`. Consent warnings state that
  subscribing reveals your IP and advertising publishes your source-peer role.
  Advertisements are published every two minutes with a 15-minute maximum TTL;
  the receive path bounds message size, cache size and per-peer rate.
* **Signed grants** exchanged out of band: the owner creates a base64 grant
  (default 7 days, max 30) and the requester imports it; the signature/expiry/
  peer binding are verified before the peer appears in the verified list.

Discovery only lists peers. Requesting content remains explicit; allowlist,
budgets and dial authorization are unchanged.

**Group scope (M18.4):** `[source] discovery_groups` / `advertise_groups` join a
topic derived as `HMAC-SHA256(GroupSecret, "peerpolis/source-ad/v1|groupID")`
under `/peerpolis/source-ad/1.0.0/group/<hex>`. Only members holding the group
secret can derive/subscribe/publish, so membership is the access control and no
group ID appears on the public topic. Public-tier groups (no secret) and groups
that are not joined are skipped.

**Discovery saves are key-scoped (M18.4.1):** `SetDebridSourceDiscoveryConfig`
patches only `discover_global`, `advertise_global`, `discovery_groups` and
`advertise_groups`. It never re-renders the table, so a pending
`SetDebridSourceConfig` policy/limits change waiting for a daemon restart is
preserved.

**Per-group channel state (M18.4.2):** `Get/SetDebridSourceDiscoveryConfig`
also return one `group_channels` entry per configured group with a stable
`state` (`active`, `joined`, `inactive`, `unavailable`), a `reason`
(`not_joined`, `no_secret`, `topic_unavailable`, `topic_not_joined`,
`groups_unavailable`), `topic_derived`, `topic_joined`, `advertising` and
`last_publish_ms`. The derived topic name and group secrets are never exposed.
Inspect it with `peerpolis-cli source discovery [--discovered]`.

## Verification and retention

* Owner: the existing ingest verifies pieces before marking/seeding. Only a
  `TRANSFER_STATE_SEEDING` transfer is reported as `VERIFIED`.
* Requester: BitTorrent verifies pieces; the source peer is never a trust anchor.
* Provider budget is charged with the bytes actually fetched for every
  provider-linked fill (verified, failed, timed out, cancelled); cancellation
  never fabricates credit and counters are never decremented.
* Verified source caches are retained in `storage/stream_cache/debrid/...` for
  `retention_seconds` and excluded from idle LRU eviction while retained. They
  never enter `group_pool` or the collective pool, and they are not donated to
  groups.

## Security and privacy

* Requests are hash-only plus an optional hash-verified metainfo blob. There is
  no requester-supplied URL, host, header, tracker, magnet, file path, MIME type
  or group identifier. Unknown wire fields are ignored (additive JSON), so a
  newer peer never breaks an older one and no unknown field is acted upon.
* The owner's daemon makes no requester-chosen outbound connection. Provider
  URLs are minted by the owner's client and consumed by the owner's daemon over
  loopback, exactly as before M18.
* Errors are categories only (`INVALID_HASH`, `INVALID_METAINFO`,
  `METAINFO_UNAVAILABLE`, `POLICY_DENIED`, `QUOTA_EXCEEDED`,
  `BUDGET_EXHAUSTED`, `PROVIDER_UNAVAILABLE`, `UNVERIFIED`, `INTERRUPTED`, ...).
  Provider names, URLs, account labels/plans and response bodies never appear in
  status, errors or logs.
* Privacy floor: the owner sees the requester's `UserID`, device certificate,
  peer ID, IP, requested hash and timing; the public swarm sees the requester's
  IP and the hash. This is intrinsic to the "Debrid as another source" model and
  is documented for users.

## Provider terms and deployment

The role does **not** share an account, key or signed link. It still uses the
owner's account to fetch content because another peer asked, and the resulting
bytes are seeded publicly. That is the owner's risk decision; provider terms
generally restrict the service to personal use and two providers explicitly
restrict public file-sharing/streaming use. See [the M18 design record](m18-phase0-design.md) for the provider-terms
assessment and the full threat model.

Deployment guidance:

* **Home/user device only.** Do not run the source role on a VPS/cloud host.
* Keep budgets low and enable the role per provider/key only when intended.
* Keep the client running: fills require the client to mint the link.
* `[source]` also accepts `verification_grace_seconds` (default 300),
  `history_retention_seconds` (default 604800) and `history_max_entries`
  (default 2000) to bound verification and persisted history.

## Deferred / rejected

* Remote search: rejected (results cannot be authenticated, leaks interests,
  spends provider API budget).
* Direct relayed byte stream: deferred; use it only if public-swarm exposure is
  judged unacceptable.
* Account/key/link sharing: never implemented.

## Verified-fill auto-promotion (M19.1)

Verified external-public and Debrid fills are promoted into the unified content library instead of
expiring with the `stream_cache` TTL. The policy lives in the `[library]` TOML table
(`auto_promote`, `auto_promote_origins`, per-file/per-release/total byte caps, a free-disk guard and the
`auto_cache` pin kind); zero values normalize to conservative defaults. Promotion never renames the live
staging file: the daemon hard-links the verified inode into library staging and promotes that link, so the
torrent keeps seeding the same bytes and after teardown exactly one physical file remains. Keep
`[storage] cache_dir` and `[storage] library_dir` on the same filesystem for zero-copy promotion; with
different filesystems the fill is still promoted, but through one deferred copy at quiescent teardown.

When the library already holds the content, opening a fill is served from the canonical file (additive
`served_from_library` fields on the open responses) and an owner-role source peer does not dispatch a
provider fill or charge provider budget for it.
