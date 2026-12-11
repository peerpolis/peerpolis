# Core M37 — Cross-Device Continuity (Design)

Status: **design decision + go/no-go**. Registered as design-only in `SPEC.md` §8 M37 (`4417e54`). This document freezes the implementation contract for **M37.1** (core) and **UI M70** (client) if the answer is go.
Date: 2026-12-11. Baseline: core `c7d0490` (M34), client `0.73.1` (`2766d00`).

## 1. Problem

A user with two devices on the same `UserKey` (desktop + laptop) wants to pause on one and continue on the other, with the queue and position intact. Today the library is shared through the Tier 0 self-group, but **playback state is client-local** (`peerpolis-music/go/internal/library/playback_state.go:100-112`), so the other device has no idea what was playing.

## 2. What Already Exists

| Capability | Evidence |
| :--- | :--- |
| Tier 0 self-group, same `UserKey` enforced on sync | `internal/control/dag_sync.go:160-172` |
| Encrypted group envelopes + device certificates + revocation | `EncryptedGroupEnvelope` (`proto/peerpolis/v1/core.proto:190`); `DeviceCertificate`/`EffectiveDeviceID` (`internal/crypto/identity.go:242`); `DEVICE_REVOKE` event |
| Append-only DAG events with string `event_type` and protobuf payload (additive) | `GroupEvent` (`core.proto:168-184`); `PublishEvent` (`internal/control/group_manager.go:684`) |
| Event subscription for clients | `SubscribeAllEvents` (`internal/control/group_manager.go:2241`) |
| Pairing (QR/SAS) and key rotation on revoke | `internal/api/grpc_server.go:1517+`, `DEVICE_REVOKE` flow |
| Bounded, sanitized client playback session (queue/position) | `PlaybackSession` (`playback_state.go:100-112`), caps at `:30-44` |
| Track identity across devices | `content_id` = sha256 (`internal/library/api.go:73,305`), `pieces_root` for group content, `recording_mbid` fallback |

Missing: durable cross-device playback state, device presence, and a handoff command.

## 3. Options

| Option | Mechanism | Pros | Cons |
| :--- | :--- | :--- | :--- |
| **A — Durable state via DAG events** | New `event_type="CONTINUITY_STATE"` with `ContinuityStateV1` payload, published on pause/stop/track change, read on launch | reuses encrypted sync, offline catch-up, no new protocol, revoked devices excluded by existing rules | no real-time push; event log grows; state is only as fresh as the last publish |
| **B — Live handoff stream** | New `/peerpolis/continuity/1.0.0` libp2p stream between same-`UserKey` devices, request/ack with idempotency | seconds-level handoff, explicit target, presence | new protocol, discovery/NAT, more failure modes |
| **C — Hybrid** | A for durable resume; B only for an explicit "Continue on this device" command | best UX, graceful offline | highest cost |

## 4. Recommendation — **Go**, staged

1. **M37.1 (core): durable continuity (A).** Publish a bounded `CONTINUITY_STATE` event per playback change (throttled), expose the latest state per device, and apply it on launch. This alone solves "resume where I left off on the other device" for the common offline/next-day case.
2. **UI M70 (client): continuity UI.** Device list with last-seen/playing, "Continue on this device", resume prompt on launch, conflict copy.
3. **M37.2 (only if M37.1 shows demand): live handoff (B).** Explicit request/ack stream, still opt-in per device. Do not build it speculatively.

**No silent takeover:** continuity never starts playback on another device without an explicit user action. Automatic resume is limited to the device the user is currently using, restoring its own last session (already M56).

## 5. M37.1 Contract (frozen)

**Event type:** `CONTINUITY_STATE` (string, additive; no enum change).

```proto
message ContinuityStateV1 {
  string device_id = 1;            // EffectiveDeviceID
  string device_name = 2;          // display only, sanitized
  int64  updated_at_ms = 3;        // advisory; ordering uses revision
  uint64 revision = 4;             // per-device monotonic counter
  bool   playing = 5;
  string content_id = 6;           // sha256:... when the track is a local file
  bytes  pieces_root = 7;          // group content identity (optional)
  string recording_mbid = 8;       // catalog fallback
  string title = 9;                // display only, bounded 256 bytes
  string artist = 10;              // display only, bounded 256 bytes
  int64  position_ms = 11;         // 0..86_400_000
  string queue_kind = 12;          // context|radio
  uint32 context_index = 13;
  uint32 context_count = 14;
  // Bounded queue snapshot: at most 200 entries, each ≤ 16 KiB serialized,
  // total payload ≤ 256 KiB. No URLs, tokens, paths, group ids or secrets.
  repeated ContinuityQueueItem queue = 15;
}

message ContinuityQueueItem {
  string content_id = 1;
  bytes  pieces_root = 2;
  string recording_mbid = 3;
  string title = 4;
  string artist = 5;
  string album = 6;
  int64  duration_ms = 7;
}
```

**Publish rules:** on pause, stop, track change and seek settle; throttle to at most one event per **60 s** per device while playing; never publish while position is < 3 s (avoids noise). One event per device is the latest; older ones are ignored, not deleted.

**Read rules:** `GetContinuityState` (additive RPC) returns the latest `CONTINUITY_STATE` per device in the self group, sorted by `updated_at_ms` desc, with states older than **30 days** discarded (matching the client session cap). Unknown/revoked devices are omitted. The response exposes display fields only — never the raw event or group secrets.

**Apply rules (client):** "Continue" resolves the track locally by `content_id`, then `pieces_root`, then `recording_mbid`; if absent, it opens search with the display metadata and says so. The queue is best-effort: items that cannot be resolved are skipped and reported, never guessed.

**Security:** the payload is inside the existing `EncryptedGroupEnvelope`; only devices with the current self-group key can read it. Revoked devices lose access at key rotation. No new persistence beyond the event log; no media bytes; no URLs/tokens/paths. All strings are bounded and sanitized like `playback_state.go`.

**No migration.** Events reuse `group_events`; the RPC is additive.

**Verification (M37.1):** `TestM37ContinuityStatePublishedOnPauseAndTrackChange`, `TestM37ContinuityStateThrottledAndBounded`, `TestM37ContinuityLatestPerDeviceAndExpiry`, `TestM37ContinuityRevokedDeviceOmitted`, `TestM37ContinuityNoSecretsInPayload`, `TestM37ContinuityGRPC`; plus `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

## 6. UI M70 Contract (client)

* Device list (self group) showing `device_name`, last seen, "Playing now" (state `playing` and fresh < 5 min).
* "Continue on this device" for a selected device: resolve track, load queue, set position, start **paused** until the user presses play (no surprise audio), with a confirmation if this device is already playing.
* Launch prompt: "Continue where you left off on <device>?" with Continue / Not now / Never for this device.
* Stale (>30 days) or unresolved states show why, never a dead button.
* No silent playback on the remote device; M37.2 (live handoff) is a separate, explicit request/ack feature.

**Verification (UI M70):** `TestM70ContinuityListAndFreshness`, `TestM70ContinueResolvesTrackAndQueue`, `TestM70ContinueIsPausedUntilPlay`, `TestM70StaleAndUnknownStatesExplained`, offscreen `m70_ui`.

## 7. Failure Modes

| Trigger | Behaviour |
| :--- | :--- |
| Other device offline | last state applies on next sync; label shows last seen |
| State older than 30 days | discarded, no prompt |
| Track not present locally | open search with title/artist; explain |
| Queue items missing | skip and report count |
| Revoked device | omitted (cannot decrypt after rotation) |
| Clock skew | ordering by per-device `revision`, timestamps advisory |
| Both devices playing | prompt before takeover; never auto-stop the other device in M37.1 |
| Event flood | 60 s throttle + 256 KiB cap; server ignores oversized payloads |

## 8. Cost, Risks, Non-Goals

Cost: one additive RPC + event type + sanitizer (core, ~small), one client surface + resolution (medium). Risks: event-log growth (bounded by throttle), stale state UX, identity mismatches across encodes (mitigated by triple key + explicit search fallback), privacy (no new data leaves the encrypted self-group).

Non-goals: live remote control (M37.2), casting (UI M66), syncing media bytes (library sync already exists), multi-user profiles, server involvement.

## 9. Go / No-Go

**Go**, with M37.1 + UI M70 as frozen above. M37.2 is explicitly deferred until usage proves the need; no speculative protocol. The design keeps the no-silent-takeover and no-server invariants and reuses the existing encrypted DAG rather than adding a second sync mechanism.
