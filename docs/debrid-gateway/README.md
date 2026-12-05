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
| `GetDebridSourceStatus` | requester polls state, verified bytes, swarm hints |
| `GetDebridSourceInfo` | owner counters/policy for diagnostics and UI |

`OpenDebridPublicStream` is unchanged and is how the owner client hands the
minted link to its daemon. The handler links a successful transfer back to the
pending fill by `(info_hash, file_index)`.

## Verification and retention

* Owner: the existing ingest verifies pieces before marking/seeding.
* Requester: BitTorrent verifies pieces; the source peer is never a trust anchor.
* Verified source caches are retained in `storage/stream_cache/debrid/...` for
  `retention_seconds` and excluded from idle LRU eviction while retained. They
  never enter `group_pool` or the collective pool, and they are not donated to
  groups.

## Security and privacy

* Requests are hash-only plus an optional hash-verified metainfo blob. There is
  no requester-supplied URL, host, header, tracker, magnet, file path, MIME type
  or group identifier; the protocol decoder rejects unknown fields.
* The owner's daemon makes no requester-chosen outbound connection. Provider
  URLs are minted by the owner's client and consumed by the owner's daemon over
  loopback, exactly as before M18.
* Errors are categories only (`INVALID_HASH`, `POLICY_DENIED`,
  `QUOTA_EXCEEDED`, `BUDGET_EXHAUSTED`, `PROVIDER_UNAVAILABLE`, ...). Provider
  names, URLs, account labels/plans and response bodies never appear in status,
  errors or logs.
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

## Deferred / rejected

* Remote search: rejected (results cannot be authenticated, leaks interests,
  spends provider API budget).
* Direct relayed byte stream: deferred; use it only if public-swarm exposure is
  judged unacceptable.
* Account/key/link sharing: never implemented.
