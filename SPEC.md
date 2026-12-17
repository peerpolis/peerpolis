# PeerPolis Technical Specification (`SPEC.md`)

**Version:** 1.2.0-draft  
**Status:** Architecture & Implementation Baseline  
**Target Stack:** Go 1.23+ (Daemon / Core Engine), Protocol Buffers v3, SQLite (FTS5), `go-libp2p`, `anacrolix/torrent`  

---

## 1. Executive Summary & Design Philosophy

**PeerPolis** is a hybrid peer-to-peer (P2P) distributed cloud storage, file-sharing, and content distribution protocol. It bridges the gap between high-throughput public swarm networks (BitTorrent, IPFS) and trust-based private networks (RetroShare, Syncthing) by enforcing a strict separation between two architectural layers:

1. **The Control Plane (`go-libp2p`):** Manages cryptographic identity, hierarchical trust circles (Groups), autonomous Service Level Agreements (Contracts), fine-grained access control lists (ACLs), distributed search (Pull), and multi-author publication feeds (Push Channels).
2. **The Data Plane (Dual-Mode BitTorrent v2 / BEP 52):** Handles all bulk file and directory-tree transfers using BitTorrent v2 swarms (with optional v1+v2 hybrid compatibility for public swarms), featuring SHA-256 Merkle block deduplication, configurable swarm isolation, mandatory public reciprocity, and sequential piece prioritization for low-latency media streaming.

### 1.1. Core Architectural Pillars
* **The Collective Benefit Principle (No Private Free-Riding):** Every individual donation of storage or bandwidth to a multi-user group exists strictly to benefit the collective. Donated disk space is used exclusively to host **readable, group-shared content**, automatically turning receiving peers into active seeders for the group. Personal backups of private, unreadable files are never offloaded onto other people's resources—personal backup and synchronization occur strictly within **Tier 0 (Self-Group)** across a user's own devices.
* **The Public Reciprocity Principle (Anti-Leeching Symmetry):** PeerPolis never operates as a parasitic leecher on public BitTorrent swarms. A content item may **consume** pieces from public swarms (Mainline DHT, public PEX, public trackers) **only if it also seeds back reciprocally** to public peers. There is no "download from public, seed only to private group" mode.
* **Configurable Swarm Visibility (3 Modes + Contract Lock):** Privacy and public swarm interoperability are configurable per group contract and per shared content item across three modes—`ISOLATED`, `HYBRID_RECIPROCAL`, and `PUBLIC_OPEN`—governed by a hard contract lock (`allow_public_swarm_bridge`) to eliminate accidental leaks in sensitive groups.
* **Unified Group Topology (Trust Circles):** Every sharing scope—from personal multi-device backup to the global internet—is modeled by the same primitive: a `Group`.
  * **Tier 0 (Self-Group):** A single user's own devices syncing and backing up personal files automatically under one master identity (strictly `ISOLATED`).
  * **Tier 1 (Dyadic / 1-to-1):** Direct, private sharing between two peers.
  * **Tier N (Private Communities / Organizations):** Groups of arbitrary size (e.g., `company`, `creative_team`, `family`, `music_club`) with role-based permissions and shared resource pools.
  * **Tier Global (Public Group):** A well-known universal `GroupID` open to the entire network (opt-in, defaults to `PUBLIC_OPEN`).
* **Publisher-Initiated Distribution (Push-to-Pool Seeding):** Peers donate a contracted disk quota to a group's **Collective Storage Pool**. When a publisher releases new content (via a Channel or a group share), peers with available pool capacity proactively pull and seed the content *before* individual users manually download it for personal consumption.
* **Autonomous Group Contracts (SLAs):** Cryptographically signed agreements governing collective storage pool quotas, proactive seeding targets, minimum swarm redundancy, bandwidth reciprocity/ratios, swarm visibility boundaries, cache eviction policies, and lightweight storage audits.
* **Dual Distribution Model (Pull & Push):**
  * **Pull (On-Demand Search):** Federated and local queries scoped strictly to the groups a peer belongs to.
  * **Push (Channels & Proactive Pool Seeding):** Multi-maintainer broadcast channels bound to one or more groups (modeled after the Account-to-Channel relationship), supporting feed notifications and contract-driven proactive seeding.

### 1.2. Positioning Against Prior Art

| Protocol / Network | Adopted Concept | Limitation Addressed by PeerPolis |
| :--- | :--- | :--- |
| **BitTorrent (v1/v2, DHT, BEP 44/46, BEP 27)** | High-throughput tit-for-tat swarms; BEP 52 per-file Merkle trees; mutable DHT items; private swarm flags. | Adds native identity, group ACLs, distributed search, channels, proactive seeding, and clean separation between isolated and reciprocal public swarms. |
| **IPFS / libp2p** | Content-addressed Merkle DAGs; modular transport (`QUIC`, NAT traversal, GossipSub). | Replaces global public-by-default DHT announcements with encrypted group scopes and automated solidarity pooling. |
| **RetroShare / Fopnu** | Friend-to-Friend (F2F) trust circles, granular folder sharing, built-in search/chat. | Replaces slow direct/turtle routing with BitTorrent v2 swarms, collective storage pools, and optional reciprocal public bridging. |
| **Tribler / WebTorrent** | Social BitTorrent channels, reputation credits, sequential media streaming. | Extends beyond public swarms to hierarchical private groups (Tier 0 to Tier N) with proactive publisher-driven seeding and zero-leak isolated swarms. |
| **ZeroNet / LBRY** | Cryptographically signed multi-author channels and push updates over P2P. | Eliminates heavy blockchain dependencies while adding private group isolation, quota pools, and TTL eviction. |
| **Perfect Dark / Winny / Hyphanet** | Mandatory donated disk cache shared across network peers to sustain availability. | Replaces opaque/uncontrolled global ciphertext caches with explicit **Group Collective Storage Pools** where donated storage only holds readable, shared group content. |
| **Gnutella2 / eDonkey / Kad / FastTrack** | Ultrapeer query routing, Bloom-filter index summaries, persistent file hashes. | Modernizes discovery with authenticated group-scoped FTS5 indexes and end-to-end group encryption. |
| **OnionShare** | Simple private sharing without centralized cloud intermediaries. | Persists content beyond the publisher's uptime via collective pool seeding and swarm redundancy healing. |

---

## 2. Cryptographic & Identity Layer

All primitives use standard, audited algorithms from Go's standard library and `golang.org/x/crypto`.

### 2.1. Identity Hierarchy (User vs. Device)
* **Master Identity (`UserKey`):** An `Ed25519` keypair representing a person. `UserID = multihash(SHA256(UserPubKey))`.
* **Device Identity (`NodeKey`):** Each physical device (laptop, phone, NAS, home server) generates its own `Ed25519` keypair (`PeerID` in `libp2p`).
* **Delegation (`DeviceCertificate`):** The `UserKey` signs a certificate binding `NodePubKey` to `UserID` with an issuance timestamp and optional expiration. Any two nodes presenting valid `DeviceCertificate`s signed by the same `UserKey` automatically authenticate into **Tier 0 (Self-Group)** for personal multi-device backup and sync.

### 2.2. Group Cryptography & Key Rotation
* **`GroupID`:** Derived from the `Ed25519` public key generated at group creation (or a deterministic constant for the Public Group).
* **`GroupSecret` (Epoch Key):** A 32-byte symmetric key used with **AEAD (`XChaCha20-Poly1305`)** to encrypt all Control Plane messages, manifest catalogs, and index summaries within the group.
* **Key Rotation & Revocation:** Every `GroupSecret` is tagged with an incrementing `key_epoch` (`uint64`). When a member is expelled, an Admin generates a new `GroupSecret` (`epoch + 1`) and distributes it via pairwise **X25519 ECDH** encrypted envelopes to all remaining authorized members.
* **Obfuscated DHT Rendezvous:** To prevent external DHT observers from enumerating group membership, peers locate each other on the Kademlia DHT using a rotating rendezvous key:
  $$\text{RendezvousKey} = \text{HMAC-SHA256}(\text{GroupSecret}, \text{GroupID} \parallel \text{UTC\_Day\_Bucket})$$

### 2.3. Swarm Visibility Modes & Privacy Boundaries

PeerPolis distinguishes strictly between **Control Plane Privacy** (who belongs to a group, its channels, and its catalog) and **Data Plane Visibility** (which peers can exchange BitTorrent blocks for a specific `info_hash`).

| Mode (`SwarmVisibility`) | Allowed Tiers | Control Plane | Data Plane (BitTorrent) | Privacy & Interoperability Consequences |
| :--- | :--- | :--- | :--- | :--- |
| **`SWARM_VISIBILITY_ISOLATED`** | All (`SELF`, `DYADIC`, `PRIVATE`, `PUBLIC`) — **Mandatory for `SELF`**, default for `DYADIC`/`PRIVATE`. | Encrypted with `GroupSecret` (except `PUBLIC`). | **Zero public leak.** No Mainline DHT, no public trackers, no public PEX, no LSD. Connections strictly gated by `SwarmAuthToken` and/or authenticated `/peerpolis/bt/1.0.0` libp2p streams. | **Maximum privacy:** neither IP, `info_hash_v2`, nor file blocks are exposed outside the group. Cross-group deduplication still works strictly among private groups the local peer belongs to without leaking group membership. |
| **`SWARM_VISIBILITY_HYBRID_RECIPROCAL`** | `DYADIC`, `PRIVATE` **only when `GroupContract.allow_public_swarm_bridge == true`**. | 100% private and encrypted (`GroupSecret`). Group membership, channels, and curation remain invisible to outsiders. | **Reciprocal public bridge.** Uses Mainline DHT, standard PEX, optional public trackers, and standard BT handshake to **both download from and seed back to** public BitTorrent clients, while also injecting group peers via `PrivatePEX`. | **Mixed:** group identity and membership stay private, but the peer's IP is publicly visible in the open BitTorrent swarm for that specific content item (identical to using qBittorrent), and public peers can download the item. |
| **`SWARM_VISIBILITY_PUBLIC_OPEN`** | `PUBLIC` (default). | Open to the entire PeerPolis network. | **Fully open & reciprocal.** Standard BitTorrent interoperability (Mainline DHT, PEX, trackers, hybrid v1+v2 metainfo) plus PeerPolis PrivatePEX. | **Public:** maximizes swarm health, cross-client interoperability, and global dissemination. |

#### Governance & Enforcement Rules
1. **Contract Hard Lock (`allow_public_swarm_bridge`):**
   * For `GROUP_TIER_SELF`, `allow_public_swarm_bridge` MUST always be `false` and visibility MUST always be `SWARM_VISIBILITY_ISOLATED`.
   * For `GROUP_TIER_DYADIC` and `GROUP_TIER_PRIVATE`, `allow_public_swarm_bridge` defaults to `false`. When `false`, the protocol rejects any `ShareMount`, `ContentManifest`, or `ChannelReleaseEvent` requesting `HYBRID_RECIPROCAL` or `PUBLIC_OPEN`—guaranteeing zero public leaks by construction for sensitive groups (e.g., `company`, `family`).
   * When `allow_public_swarm_bridge == true`, publishers may choose per-item between `ISOLATED` (keep item strictly inside the group) or `HYBRID_RECIPROCAL` (leverage and reciprocate with public swarms), defaulting to `GroupContract.default_swarm_visibility`.
2. **Private Swarm Token (`SwarmAuthToken`):**
   For `SWARM_VISIBILITY_ISOLATED`, before exchanging BitTorrent handshakes, peers derive:
   $$\text{SwarmAuthToken} = \text{HMAC-SHA256}(\text{GroupSecret}, \text{InfoHashV2})$$
   Non-members cannot authenticate into an isolated swarm even if `InfoHashV2` leaks.
3. **Mandatory Public Reciprocity:**
   Whenever a torrent runs under `HYBRID_RECIPROCAL` or `PUBLIC_OPEN`, the Data Plane MUST keep reciprocal uploading enabled to public peers. Clients MUST NEVER implement a "public leech-only" toggle.
4. **Global Shared Folder Inheritance (Milestone 12):**
   A folder registered once as a **global shared folder** is materialized into every joined `GROUP_TIER_DYADIC`/`GROUP_TIER_PRIVATE` group and inherits that group's resolved `default_swarm_visibility`. When `allow_public_swarm_bridge == true` and the contract default is `HYBRID_RECIPROCAL`, the share is published to the reciprocal public swarm **without a per-share prompt**; the stop mechanism is a per-group override (`SetGroupShareOverride`). Global shares never auto-mount into `GROUP_TIER_SELF` (reserved for device self-sync) and never auto-mount into `GROUP_TIER_PUBLIC` without an explicit per-group enable.
   Derived (materialized) mounts are strictly read-only and are revoked as a unit; removing a global share never deletes user files.
   **Accepted trade-off:** when the same content is deliberately bridged by one group while remaining `ISOLATED` in another, its `info_hash_v2` becomes publicly derivable from the bridging peer. `SwarmAuthToken` gating and physical `privateClient`/`publicClient` isolation are unchanged; the daemon surfaces a warning on the affected groups.
   The daemon refuses to share paths that contain (or are contained by) its own `data_dir`, `identity/`, `db/`, `manifests/`, pool/cache roots, `config.toml`, or IPC socket.

---

## 3. Domain Model & Wire Schemas (Protobuf v3)

Place canonical definitions in `proto/peerpolis/v1/`. Existing field numbers from earlier drafts are preserved for wire compatibility.

```protobuf
syntax = "proto3";

package peerpolis.v1;

option go_package = "[github.com/peerpolis/peerpolis/pkg/protocol/v1;pbv1](https://github.com/peerpolis/peerpolis/pkg/protocol/v1;pbv1)";

// ==========================================
// 1. IDENTITY & DELEGATION
// ==========================================

message DeviceCertificate {
  bytes user_pub_key = 1;       // Ed25519 32 bytes
  bytes node_pub_key = 2;       // Ed25519 32 bytes (libp2p PeerID key)
  string device_name = 3;
  int64 issued_at = 4;          // Unix timestamp (seconds)
  int64 expires_at = 5;         // 0 = no expiration
  bytes user_signature = 6;     // Signature by user_pub_key over fields 1-5
}

// ==========================================
// 2. GROUPS & ACCESS CONTROL
// ==========================================

enum GroupTier {
  GROUP_TIER_UNSPECIFIED = 0;
  GROUP_TIER_SELF = 1;          // Tier 0: Same UserID across own devices (personal backup/sync)
  GROUP_TIER_DYADIC = 2;        // Tier 1: Strictly 2 UserIDs
  GROUP_TIER_PRIVATE = 3;       // Tier N: Invite-only / ACL controlled collective
  GROUP_TIER_PUBLIC = 4;        // Global open group
}

enum GroupRole {
  GROUP_ROLE_UNSPECIFIED = 0;
  GROUP_ROLE_ADMIN = 1;         // Manage members, rotate keys, update contracts
  GROUP_ROLE_PUBLISHER = 2;     // Publish to channels and initiate Push-to-Pool seeding
  GROUP_ROLE_MEMBER = 3;        // Search, download, share own mounts, donate collective pool
}

enum SwarmVisibility {
  SWARM_VISIBILITY_UNSPECIFIED = 0;
  SWARM_VISIBILITY_ISOLATED = 1;          // Zero public leak; SwarmAuthToken / libp2p stream only
  SWARM_VISIBILITY_HYBRID_RECIPROCAL = 2; // Private group control plane + reciprocal public BT swarm
  SWARM_VISIBILITY_PUBLIC_OPEN = 3;       // Open public group + standard public BT swarm
}

message GroupMember {
  bytes user_pub_key = 1;
  GroupRole role = 2;
  int64 joined_at = 3;
  bool contract_accepted = 4;
  bytes contract_signature = 5; // Signature over active GroupContract hash
}

// ==========================================
// 3. AUTONOMOUS GROUP CONTRACTS (SLAs)
// ==========================================

enum RatioPolicy {
  RATIO_POLICY_FREELEECH = 0;        // No enforcement (Self, Family, Enterprise)
  RATIO_POLICY_SOFT_RECIPROCITY = 1; // Upload queue priority scaled by collective credit
  RATIO_POLICY_STRICT_RATIO = 2;     // Hard threshold on bandwidth ratio or donated pool quota
}

enum PoolEvictionPolicy {
  POOL_EVICTION_TTL_THEN_LRU = 0;    // Evict expired items first, then least-recently-served
  POOL_EVICTION_TTL_THEN_OLDEST = 1; // Evict expired items first, then oldest published
  POOL_EVICTION_LOWEST_DEMAND = 2;   // Evict items with lowest request/seed activity
}

message GroupContract {
  string contract_id = 1;
  string group_id = 2;
  uint64 version = 3;
  int64 effective_at = 4;

  // Collective Storage Pool & Proactive Seeding (Push-to-Pool)
  uint64 min_pool_storage_bytes = 5;       // Minimum disk quota each member donates to the group pool
  bool allow_proactive_push = 6;           // Enables publisher-initiated immediate seeding into the pool
  uint32 proactive_seed_target = 7;        // Initial seed count targeted upon release/push (e.g., 5 peers)
  uint64 max_proactive_push_bytes = 8;     // Maximum size of a single item eligible for proactive seeding

  // Swarm Health & Self-Healing Redundancy
  uint32 target_redundancy_factor = 9;     // Minimum active full seeds maintained for group-pinned items
  uint32 redundancy_window_hours = 10;     // Grace period before idle pool peers auto-heal redundancy

  // Bandwidth & Collective Reciprocity
  RatioPolicy ratio_policy = 11;
  float min_ratio_required = 12;           // e.g., 0.8 (ignored if FREELEECH)
  float pool_storage_credit_weight = 13;   // Credit conversion: GB-hours seeded in pool -> upload credit

  // Pool Retention & Garbage Collection
  uint64 default_retention_seconds = 14;   // Default TTL for proactively seeded items (0 = quota-bound only)
  uint32 max_pooled_releases_per_channel = 15;
  PoolEvictionPolicy eviction_policy = 16;

  // Light Proof-of-Storage Auditing (Verifies honest collective seeding)
  bool enable_storage_audits = 17;
  uint32 audit_interval_seconds = 18;      // e.g., 3600 (1 hour)
  uint32 max_missed_audits = 19;           // Strike limit before peer credit degradation

  bytes admin_signature = 20;

  // Swarm Visibility Governance (v1.2+)
  bool allow_public_swarm_bridge = 21;         // Must be false for SELF; gates HYBRID_RECIPROCAL in PRIVATE/DYADIC
  SwarmVisibility default_swarm_visibility = 22; // Default visibility applied to newly published content
}

// ==========================================
// 4. CONTENT MANIFESTS & CHANNELS
// ==========================================

message FileEntry {
  string relative_path = 1;     // POSIX-normalized path inside share tree
  uint64 size_bytes = 2;
  bytes pieces_root = 3;        // BEP 52 SHA-256 Merkle root (32 bytes)
  string mime_type = 4;
  map<string, string> tags = 5; // Optional metadata (artist, album, title, duration_ms)
}

message ContentManifest {
  string manifest_id = 1;       // SHA-256 of canonical manifest body
  bytes owner_user_key = 2;
  bytes info_hash_v2 = 3;       // BEP 52 infohash (32 bytes)
  uint32 piece_length = 4;      // Power of 2, >= 16384 bytes
  string title = 5;
  bool is_directory = 6;
  bool request_proactive_seed = 7; // Publisher requests immediate seeding in group storage pool
  uint64 total_size_bytes = 8;
  repeated FileEntry files = 9;
  int64 created_at = 10;
  bytes owner_signature = 11;

  // Swarm Visibility & Public Interoperability (v1.2+)
  SwarmVisibility swarm_visibility = 12; // Must comply with GroupContract.allow_public_swarm_bridge
  bytes info_hash_v1 = 13;               // Optional 20-byte SHA-1 hash for v1+v2 hybrid public swarms
  repeated string public_trackers = 14;  // Optional tracker URLs (strictly ignored if ISOLATED)
}

message Channel {
  string channel_id = 1;
  string name = 2;
  string description = 3;
  repeated string bound_group_ids = 4;
  repeated bytes maintainer_pub_keys = 5; // Multi-author support
  uint64 version = 6;
  bytes signature = 7;
}

message ChannelReleaseEvent {
  string release_id = 1;
  string channel_id = 2;
  uint64 sequence_number = 3;
  ContentManifest manifest = 4;
  string release_notes = 5;
  bool request_proactive_seed = 6; // Triggers Push-to-Pool seeding on eligible group peers
  int64 published_at = 7;
  bytes maintainer_pub_key = 8;
  bytes maintainer_signature = 9;
}

// ==========================================
// 5. CONTROL PLANE EVENT LOG (MERKLE-DAG)
// ==========================================

message GroupEvent {
  string event_id = 1;          // SHA-256 of fields 2-8
  string group_id = 2;
  uint64 key_epoch = 3;
  repeated string parent_event_ids = 4; // Causal DAG links (CRDT-compatible)
  bytes author_user_key = 5;
  int64 timestamp = 6;
  string event_type = 7;        // "CONTRACT_UPDATE", "MANIFEST_PUBLISH", "MANIFEST_REVOKE",
                                // "CHANNEL_UPSERT", "CHANNEL_RELEASE", "MEMBER_UPDATE"
  bytes payload = 8;            // Serialized Protobuf corresponding to event_type
  bytes signature = 9;
}

// ==========================================
// 6. WIRE ENVELOPE, PRIVATE PEX & AUDIT MESSAGES
// ==========================================

message EncryptedGroupEnvelope {
  string group_id = 1;
  uint64 key_epoch = 2;
  bytes nonce = 3;              // 24 bytes for XChaCha20-Poly1305
  bytes ciphertext = 4;         // Encrypts GroupEvent, SearchQuery, or PrivatePEX
}

message PrivatePEXAnnouncement {
  string group_id = 1;
  bytes info_hash_v2 = 2;
  string libp2p_peer_id = 3;
  repeated string direct_addrs = 4; // Optional host:port endpoints for direct SwarmAuthToken dial
  bool is_seeder = 5;
  int64 timestamp = 6;
  bytes signature = 7;
}

message StorageAuditChallenge {
  string challenge_id = 1;
  string group_id = 2;
  bytes pieces_root = 3;        // File Merkle root being audited in the collective pool
  uint32 block_index = 4;       // Random 16 KiB block index
  bytes nonce = 5;              // 32-byte random challenge nonce
}

message StorageAuditResponse {
  string challenge_id = 1;
  bytes proof_hash = 2;         // SHA256(nonce || raw_16KiB_block_bytes)
  bytes responder_signature = 3;
}
```

---

## 4. Communication Protocols

### 4.1. Control Plane (`go-libp2p`)
The Control Plane runs inside a single `libp2p.Host` instance per daemon.

* **Transport & Security:** `QUIC` (preferred for low-latency multiplexed streams and NAT traversal) with `TCP + Noise` fallback.
* **NAT Traversal:** Enabled out of the box via `libp2p` AutoNAT, Circuit Relay v2, and DCUtR (Direct Connection Upgrade through Relay / hole punching).
* **Peer Discovery:**
  * **LAN / Tier 0:** `mDNS` discovers local devices instantly without internet traffic.
  * **WAN:** Kademlia DHT (`go-libp2p-kad-dht`) using the rotating `RendezvousKey` for each group.
* **Real-Time Propagation (GossipSub):**
  * Each group subscribes to topic `/peerpolis/group/<hex(RendezvousKey)>`.
  * All GossipSub payloads are wrapped in `EncryptedGroupEnvelope`.
* **Offline Catch-Up (DAG Delta Sync):**
  * Custom libp2p stream protocol: `/peerpolis/sync/1.0.0`.
  * When a peer reconnects after being offline, peers exchange their latest Merkle-DAG frontier (`[]event_id` heads). Missing `GroupEvent` nodes are streamed directly over libp2p. Periodic compacted snapshots are distributed as a mutable BitTorrent v2 micro-torrent when logs grow large.

### 4.2. Search Protocol (Pull)
1. **Private & Medium Groups (Zero-Latency Local Search):**
   Every `MANIFEST_PUBLISH` and `CHANNEL_RELEASE` event received via GossipSub or DAG Sync is immediately indexed into the peer's local **SQLite FTS5** database, tagged with `group_id`. A user search across "All Groups" or specific groups executes locally in milliseconds.
2. **Large & Public Groups (Federated Query Routing):**
   To avoid replicating millions of public manifests on every laptop, the Public Group (and private groups exceeding 5,000 active peers) switches to **Ultrapeer Search** over `/peerpolis/search/1.0.0`:
   * High-uptime nodes act as Ultrapeers holding Bloom filters (or token summaries) of connected leaf peers.
   * Queries carry a `TTL` (default `3`), `query_id` (deduplication), and keyword/tag filters, returning signed `ContentManifest` stubs.

### 4.3. Data Plane (Dual-Client BitTorrent v2 / BEP 52)
To make accidental leaks structurally impossible while supporting full public BitTorrent interoperability, `SwarmEngine` manages **two physically separated `anacrolix/torrent` client instances**:

1. **`privateClient` (Handles `SWARM_VISIBILITY_ISOLATED` exclusively):**
   * Configured strictly with `NoDHT: true`, `DisableTrackers: true`, `DisablePEX: true` (standard public PEX disabled), and no LSD.
   * Wired with a **Custom Dialer & Listener**:
     * **Direct Transport (uTP/TCP) with Auth Preamble:** The first 64 bytes exchanged before `\x13BitTorrent protocol` carry `SwarmAuthToken` (32 bytes) + random challenge/HMAC verification. Invalid peers are dropped immediately.
     * **libp2p Stream Transport (`/peerpolis/bt/1.0.0`):** For peers behind symmetric NATs, `anacrolix/torrent` dials a virtual `net.Conn` backed by an authenticated `libp2p` stream.
   * Peer discovery relies exclusively on encrypted `PrivatePEXAnnouncement` messages inside the group's GossipSub topic (and direct sync streams).
   * Public tracker URLs attached to a manifest are strictly ignored.
2. **`publicClient` (Handles `SWARM_VISIBILITY_HYBRID_RECIPROCAL` and `SWARM_VISIBILITY_PUBLIC_OPEN`):**
   * Configured with Mainline DHT enabled, standard PEX enabled, public trackers enabled, and standard BitTorrent handshakes so PeerPolis interoperates seamlessly with qBittorrent, Transmission, libtorrent, etc.
   * **Mandatory Public Reciprocity:** Seeding/uploading (`NoUpload: false`) is permanently enforced for all active public/hybrid torrents; PeerPolis never downloads from public swarms without seeding back.
   * **Group Boost via `PrivatePEX`:** In addition to public peers, group members discovered via encrypted `PrivatePEXAnnouncement` are injected into the torrent's peer pool for faster initial swarm ramp-up without exposing group membership to the public DHT.
   * **Hybrid v1+v2 Compatibility:** For `HYBRID_RECIPROCAL` and `PUBLIC_OPEN` content, the indexer can generate BitTorrent v1+v2 hybrid metainfo (populating both `info_hash_v2` and `info_hash_v1`) so legacy v1 public swarms can participate while PeerPolis retains BEP 52 per-file `pieces_root` deduplication.

* **Cross-Swarm Block Deduplication (Privacy-Preserving):**
  A custom `storage.ClientImpl` adapter addresses completed 16 KiB blocks and files by their **BEP 52 SHA-256 `pieces_root`**.
  * If a peer belongs to two private groups (`company` and `creative_team`) that share an identical file, blocks are stored once on disk and can accelerate downloads across both authorized groups without exposing either group's peer list or touching `publicClient`.
  * A file added to `privateClient` (`ISOLATED`) is NEVER registered in `publicClient` unless explicitly shared in a separate `HYBRID_RECIPROCAL` / `PUBLIC_OPEN` mount permitted by that group's contract.

### 4.4. Contract Enforcement Engine & Collective Storage Pool
A background reconciliation loop (`ContractEngine`) runs every 60 seconds per active group, enforcing the **Collective Benefit Principle**:

1. **Visibility & Contract Admission Check:**
   Before publishing or accepting a manifest for a group, validates `manifest.swarm_visibility` against `group.tier` and `contract.allow_public_swarm_bridge`. Rejects any manifest attempting to bridge a locked private/self group to the public swarm.
2. **Publisher-Initiated Proactive Seeding (Push-to-Pool):**
   When an authorized publisher emits a `MANIFEST_PUBLISH` or `CHANNEL_RELEASE` with `request_proactive_seed == true`:
   * Each peer checks whether `allow_proactive_push` is enabled in the group's active `GroupContract`, whether the content fits within `max_proactive_push_bytes`, and whether the peer has available capacity inside its donated collective pool (`min_pool_storage_bytes` or higher user-configured donation).
   * To avoid thundering-herd over-replication in large groups, peers compute a **deterministic Rendezvous Hash (HRW — Highest Random Weight)** over `(info_hash_v2, peer_user_id)` across currently online group members. The top `proactive_seed_target` peers (plus any peer that explicitly enabled *Channel Auto-Seed*) immediately pull the content into their `group_pool/` directory and begin seeding it to the swarm (via `privateClient` or `publicClient` according to `manifest.swarm_visibility`).
3. **Tier 0 (Self-Group) Personal Backup:**
   In a `GROUP_TIER_SELF` group, all devices belong to the same `UserID` and always operate in `SWARM_VISIBILITY_ISOLATED`. The Contract Engine permits full or selective mirror policies across the user's own devices without involving external peers.
4. **Swarm Redundancy Healer:**
   Periodically checks active seed counts via `PrivatePEX`. If a group-pooled item drops below `target_redundancy_factor` for longer than `redundancy_window_hours`, the next highest-ranked eligible peer in the Rendezvous Hash ring with free pool quota pulls the torrent and joins the swarm as a seeder.
5. **Pool Eviction & TTL Garbage Collector:**
   When a peer's donated group pool reaches its configured ceiling or an item exceeds `default_retention_seconds` / `max_pooled_releases_per_channel`, the GC unpins and deletes old pooled replicas according to `eviction_policy` (`TTL_THEN_LRU`, `TTL_THEN_OLDEST`, or `LOWEST_DEMAND`), preserving locally owned files (`ShareMounts`) and explicit user pins.
6. **Collective Reciprocity & Ratio Accounting:**
   Tracks `bytes_uploaded`, `bytes_downloaded`, and `gb_hours_seeded` (time-weighted storage contributed to the group's collective pool) per `UserID` within each group.
   * Under `SOFT_RECIPROCITY`, peers contributing more bandwidth and collective pool seeding receive unchoke priority.
   * Under `STRICT_RATIO`, peers below `min_ratio_required` who are not fulfilling their `min_pool_storage_bytes` collective contribution are deprioritized or choked until they seed or donate pool capacity.
7. **Light Proof-of-Storage Audit (`/peerpolis/audit/1.0.0`):**
   Prevents free-riders from claiming pool storage credits while deleting group files locally. Periodically, a group member or publisher sends a `StorageAuditChallenge` for a random 16 KiB block index of a file the peer claims to host in its collective pool. The peer must reply within 5 seconds with `SHA256(nonce || block_bytes)`. Exceeding `max_missed_audits` revokes the peer's pool storage credit and triggers the Redundancy Healer to reassign the replica.

### 4.5. Local Daemon IPC & Streaming API
The daemon (`peerpolisd`) exposes two local interfaces bound to `127.0.0.1` or a Unix Domain Socket (`$XDG_RUNTIME_DIR/peerpolis.sock`):

1. **Control API (gRPC):** Manage identities, create/join groups, configure donated storage quotas and visibility policies per group/mount, accept contracts, execute FTS5 searches, publish to channels, inspect swarm/pool telemetry, and resolve/stream external public BitTorrent swarms (`InspectExternalTorrent`, `OpenExternalPublicStream` — routed exclusively through `publicClient` with `NoUpload: false` permanently enforced and zero interaction with `privateClient`, `GroupSecret`, or private group catalogs).
2. **Media Streaming Proxy (Local HTTP/1.1):**
   * Group Endpoint: `GET http://127.0.0.1:17420/stream/{group_id}/{pieces_root_hex}`
   * External Public Swarm Endpoint: `GET http://127.0.0.1:17420/stream/external/{info_hash_hex}/{file_index}` (backed strictly by `publicClient` and TTL-managed `storage/stream_cache/external/` with mandatory public reciprocity; never touches `privateClient` or private catalogs).
   * Backed directly by `anacrolix/torrent`'s `File.NewReader()` (`io.ReadSeeker`) passed to Go's `http.ServeContent`.
   * Supports full HTTP `Range` headers (instant scrubbing/seeking in audio/video players) and dynamically sets **Head/Tail Priority** (first 512 KiB + last 128 KiB urgent) plus a **2 MiB sliding sequential read-ahead window** ahead of the current read offset.

---

## 5. Local Persistence Architecture

### 5.1. Filesystem Layout (XDG-Compliant)
```text
~/.local/share/peerpolis/
├── identity/
│   ├── user.key.enc            # Encrypted Ed25519 UserKey (Argon2id + XChaCha20)
│   ├── node.key                # Device Ed25519 NodeKey
│   └── device.cert.pb          # Signed DeviceCertificate
├── db/
│   └── peerpolis.db            # SQLite3 (WAL mode) + FTS5 Search Index
├── library/                    # Unified content library (Milestone 19): one physical file per content
│   ├── .peerpolis-storage      # Ownership marker + store_uuid
│   ├── _staging/<transfer_id>/ # Partial downloads; never indexed, never shared, TTL-managed
│   ├── <Album Artist>/<Album> [<Year>]/
│   │   ├── 01 - <Title>.flac
│   │   ├── 2-03 - <Title>.flac # Disc prefix only when disc_no > 1
│   │   └── .peerpolis-album.json
│   ├── <Artist>/<Torrent Name>/…        # Non-album/discography releases keep the torrent tree
│   └── _Other/<Torrent Name>/…          # Non-music or unrecognisable releases
├── storage/
│   ├── manifests/              # Raw .torrent (BEP 52 / Hybrid) & ContentManifest blobs
│   ├── group_pool/             # Donated collective storage pool (proactively seeded group files)
│   └── stream_cache/           # Ingest staging for external/Debrid streams (TTL); verified fills auto-promote to the library
└── config.toml                 # Listen ports, per-group storage caps, bandwidth limits, UI bindings
```
*(User-owned shared folders—e.g., `~/work`, `~/Music`—remain in their original filesystem paths and are read in-place without duplication.)*

The library is the single daemon-owned home for media bytes. A deliberate download, album auto-cache, next-track prefetch, Debrid fill, and collective pool seed of the same content all reference **one physical file**; content identity is `sha256(file bytes)` with the BEP 52 `pieces_root` indexed alongside it when known. Pool leases for content already held by the library are `mode='reference'` and seed the library path in place instead of copying it into `group_pool/`. Staging lives under the same root and shares its filesystem so promotion is an atomic rename; the scanner re-attaches files moved or renamed *inside* the root by confirming their content hash, and marks files moved outside `missing` without dropping their pins. Verified external/Debrid fills are promoted into the library automatically under a bounded `[library]` policy: the data plane links the verified staging inode into library staging and promotes that link, so the bytes a live torrent is seeding from are never moved and exactly one physical file remains after teardown.

`config.toml` may override the managed storage roots with absolute paths:

```toml
[storage]
pool_dir  = "/mnt/bigdisk/peerpolis/group_pool"   # empty/absent = <data_dir>/storage/group_pool
cache_dir = "/mnt/ssd/peerpolis/stream_cache"     # empty/absent = <data_dir>/storage/stream_cache
library_dir = "/mnt/bigdisk/peerpolis/library"    # empty/absent = <data_dir>/library
```

Path changes are **restart-only** and never move or delete existing files. Every managed root carries a daemon-owned `.peerpolis-storage` ownership marker (`store_uuid`); `StorageGC` and the integrity auditor refuse to sweep a root they cannot prove they own, so a misconfigured root can never be garbage-collected as if it were cache. `data_dir` is not overridable at runtime.

### 5.2. SQLite3 Schema (`internal/storage/migrations/`)
Uses pure-Go `modernc.org/sqlite` (zero CGo dependency) with `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;`. Canonical schema across migrations (`001_init.sql` + `002_swarm_visibility.sql`):

```sql
-- Identities & Trusted Peers
CREATE TABLE peers (
    user_id         TEXT PRIMARY KEY,       -- Base58/Hex multihash of UserPubKey
    user_pub_key    BLOB NOT NULL UNIQUE,
    display_name    TEXT NOT NULL DEFAULT '',
    first_seen_at   INTEGER NOT NULL,
    last_seen_at    INTEGER NOT NULL
);

-- Groups (Trust Circles: Tier 0, 1, N, Public)
CREATE TABLE groups (
    group_id              TEXT PRIMARY KEY,
    name                  TEXT NOT NULL,
    tier                  INTEGER NOT NULL, -- 1=SELF, 2=DYADIC, 3=PRIVATE, 4=PUBLIC
    key_epoch             INTEGER NOT NULL DEFAULT 1,
    group_secret          BLOB,             -- NULL for Public group
    local_pool_cap_bytes  INTEGER NOT NULL DEFAULT 0, -- Local peer's donated storage limit for this group
    created_at            INTEGER NOT NULL
);

CREATE TABLE group_members (
    group_id           TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    user_id            TEXT NOT NULL REFERENCES peers(user_id),
    role               INTEGER NOT NULL,
    contract_accepted  INTEGER NOT NULL DEFAULT 0,
    joined_at          INTEGER NOT NULL,
    PRIMARY KEY (group_id, user_id)
);

-- Active & Historical Group Contracts
CREATE TABLE group_contracts (
    contract_id                TEXT PRIMARY KEY,
    group_id                   TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    version                    INTEGER NOT NULL,
    raw_protobuf               BLOB NOT NULL,
    min_pool_storage_bytes     INTEGER NOT NULL,
    allow_proactive_push       INTEGER NOT NULL,
    proactive_seed_target      INTEGER NOT NULL,
    max_proactive_push_bytes   INTEGER NOT NULL,
    redundancy_factor          INTEGER NOT NULL,
    ratio_policy               INTEGER NOT NULL,
    default_retention_seconds  INTEGER NOT NULL,
    eviction_policy            INTEGER NOT NULL,
    allow_public_swarm_bridge  INTEGER NOT NULL DEFAULT 0, -- 0=LOCKED ISOLATED, 1=ALLOW HYBRID_RECIPROCAL
    default_swarm_visibility   INTEGER NOT NULL DEFAULT 1, -- 1=ISOLATED, 2=HYBRID_RECIPROCAL, 3=PUBLIC_OPEN
    is_active                  INTEGER NOT NULL DEFAULT 1,
    effective_at               INTEGER NOT NULL
);

-- Merkle-DAG Event Log (Control Plane State Sync)
CREATE TABLE group_events (
    event_id        TEXT PRIMARY KEY,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    key_epoch       INTEGER NOT NULL,
    author_user_id  TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    timestamp       INTEGER NOT NULL,
    raw_protobuf    BLOB NOT NULL,
    is_head         INTEGER NOT NULL DEFAULT 1 -- Tracks DAG frontier tips
);
CREATE INDEX idx_group_events_group_head ON group_events(group_id, is_head);

-- Local Shared Directories (Owner ACL Mapping)
CREATE TABLE share_mounts (
    mount_id               TEXT PRIMARY KEY,
    local_path             TEXT NOT NULL,
    group_id               TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    request_proactive_seed INTEGER NOT NULL DEFAULT 0, -- Push newly added files to group pool
    swarm_visibility       INTEGER NOT NULL DEFAULT 1, -- 1=ISOLATED, 2=HYBRID_RECIPROCAL, 3=PUBLIC_OPEN
    info_hash_v2           BLOB,
    info_hash_v1           BLOB,                       -- Optional 20-byte SHA-1 for hybrid public swarms
    last_indexed_at        INTEGER NOT NULL,
    UNIQUE(local_path, group_id)
);

-- Content Catalog (Readable Files Discovered Across All Joined Groups)
CREATE TABLE files_catalog (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    manifest_id      TEXT NOT NULL,
    group_id         TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    owner_user_id    TEXT NOT NULL,
    info_hash_v2     BLOB NOT NULL,
    info_hash_v1     BLOB,                  -- Optional 20-byte SHA-1 for hybrid public swarms
    swarm_visibility INTEGER NOT NULL DEFAULT 1,
    pieces_root      BLOB NOT NULL,         -- BEP 52 file root (cross-swarm dedup key)
    relative_path    TEXT NOT NULL,
    file_name        TEXT NOT NULL,
    size_bytes       INTEGER NOT NULL,
    mime_type        TEXT NOT NULL DEFAULT '',
    tags_json        TEXT NOT NULL DEFAULT '{}', -- Artist, Album, Title, Genre, etc.
    created_at       INTEGER NOT NULL,
    UNIQUE(group_id, manifest_id, relative_path)
);
CREATE INDEX idx_files_pieces_root ON files_catalog(pieces_root);
CREATE INDEX idx_files_group ON files_catalog(group_id);

-- Full-Text Search (Pull Queries)
CREATE VIRTUAL TABLE files_fts USING fts5(
    file_name,
    relative_path,
    tags_json,
    content='files_catalog',
    content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER files_catalog_ai AFTER INSERT ON files_catalog BEGIN
    INSERT INTO files_fts(rowid, file_name, relative_path, tags_json)
    VALUES (new.id, new.file_name, new.relative_path, new.tags_json);
END;

CREATE TRIGGER files_catalog_ad AFTER DELETE ON files_catalog BEGIN
    INSERT INTO files_fts(files_fts, rowid, file_name, relative_path, tags_json)
    VALUES ('delete', old.id, old.file_name, old.relative_path, old.tags_json);
END;

-- Push Channels & Releases
CREATE TABLE channels (
    channel_id      TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    version         INTEGER NOT NULL,
    subscribed      INTEGER NOT NULL DEFAULT 0,
    auto_seed       INTEGER NOT NULL DEFAULT 0, -- Always seed channel pushes regardless of HRW rank
    raw_protobuf    BLOB NOT NULL
);

CREATE TABLE channel_releases (
    release_id      TEXT PRIMARY KEY,
    channel_id      TEXT NOT NULL REFERENCES channels(channel_id) ON DELETE CASCADE,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    manifest_id     TEXT NOT NULL,
    sequence_num    INTEGER NOT NULL,
    published_at    INTEGER NOT NULL,
    expires_at      INTEGER NOT NULL DEFAULT 0, -- Driven by GroupContract TTL
    raw_protobuf    BLOB NOT NULL
);

-- Collective Storage Pool Allocations & Leases (Proactive Seeding / Healing / Self-Backup)
CREATE TABLE storage_leases (
    lease_id        TEXT PRIMARY KEY,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    info_hash_v2    BLOB NOT NULL,
    pieces_root     BLOB NOT NULL,
    lease_type      INTEGER NOT NULL, -- 0=USER_PIN, 1=PROACTIVE_POOL, 2=REDUNDANCY_HEAL, 3=CHANNEL_AUTO_SEED, 4=SELF_BACKUP
    size_bytes      INTEGER NOT NULL,
    local_disk_path TEXT NOT NULL,
    created_at      INTEGER NOT NULL,
    expires_at      INTEGER NOT NULL DEFAULT 0,
    last_served_at  INTEGER NOT NULL  -- Updated on upload activity for LRU eviction
);
CREATE INDEX idx_leases_group_type ON storage_leases(group_id, lease_type);

-- Collective Reciprocity Accounting
CREATE TABLE peer_accounting (
    group_id         TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    user_id          TEXT NOT NULL REFERENCES peers(user_id),
    bytes_uploaded   INTEGER NOT NULL DEFAULT 0,
    bytes_downloaded INTEGER NOT NULL DEFAULT 0,
    gb_hours_seeded  REAL NOT NULL DEFAULT 0.0,
    missed_audits    INTEGER NOT NULL DEFAULT 0,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (group_id, user_id)
);
```

Milestone 12 adds global shared folders and storage ownership (`007_global_share_mounts.sql`):

```sql
-- A folder registered once, materialized into eligible groups.
CREATE TABLE global_share_mounts (
    global_share_id        TEXT PRIMARY KEY,               -- hex(SHA-256("global-share|" || clean_abs_path))[:16]
    local_path             TEXT NOT NULL UNIQUE,
    title                  TEXT NOT NULL DEFAULT '',
    request_proactive_seed INTEGER NOT NULL DEFAULT 0,
    created_at             INTEGER NOT NULL,               -- also pins derived manifest CreatedAt
    updated_at             INTEGER NOT NULL,
    last_indexed_at        INTEGER NOT NULL DEFAULT 0
);

-- Per-(global share, group) materialization bookkeeping.
CREATE TABLE global_share_group_states (
    global_share_id            TEXT NOT NULL REFERENCES global_share_mounts(global_share_id) ON DELETE CASCADE,
    group_id                   TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    enabled                    INTEGER NOT NULL DEFAULT 0,
    state                      INTEGER NOT NULL DEFAULT 0,   -- PENDING/ACTIVE/EXCLUDED/ERROR
    exclusion_reason           INTEGER NOT NULL DEFAULT 0,
    effective_visibility       INTEGER NOT NULL DEFAULT 1,
    derived_mount_id           TEXT NOT NULL DEFAULT '',
    manifest_id                TEXT NOT NULL DEFAULT '',
    pending_revoke_manifest_id TEXT NOT NULL DEFAULT '',     -- crash-safe revocation
    info_hash_v2               BLOB,
    last_error                 TEXT NOT NULL DEFAULT '',
    materialized_at            INTEGER NOT NULL DEFAULT 0,
    updated_at                 INTEGER NOT NULL,
    PRIMARY KEY (global_share_id, group_id)
);

-- Explicit per-group enable/disable intent.
CREATE TABLE group_share_overrides (
    global_share_id TEXT NOT NULL REFERENCES global_share_mounts(global_share_id) ON DELETE CASCADE,
    group_id        TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    enabled         INTEGER NOT NULL,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (global_share_id, group_id)
);

-- Observed ownership/relocation state only; configured paths live in config.toml.
CREATE TABLE storage_layout (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    store_uuid TEXT NOT NULL,
    pool_dir   TEXT NOT NULL,
    cache_dir  TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

-- share_mounts gains a single nullable provenance column (NULL = explicit mount).
ALTER TABLE share_mounts ADD COLUMN global_share_id TEXT
    REFERENCES global_share_mounts(global_share_id) ON DELETE RESTRICT;
```

Milestone 19 adds the unified library index, references, pins, and lease modes (`008_unified_library.sql`):

```sql
CREATE TABLE library_items (
    item_id          TEXT PRIMARY KEY,
    content_id       TEXT NOT NULL UNIQUE,           -- "sha256:" || hex(sha256(file bytes))
    pieces_root      BLOB,                           -- BEP 52 SHA-256 file root when known
    rel_path         TEXT NOT NULL UNIQUE,           -- POSIX path relative to the library root
    size_bytes       INTEGER NOT NULL,
    mime_type        TEXT NOT NULL DEFAULT '',
    artist           TEXT NOT NULL DEFAULT '',
    album_artist     TEXT NOT NULL DEFAULT '',
    album            TEXT NOT NULL DEFAULT '',
    title            TEXT NOT NULL DEFAULT '',
    track_no         INTEGER NOT NULL DEFAULT 0,
    disc_no          INTEGER NOT NULL DEFAULT 0,
    year             INTEGER NOT NULL DEFAULT 0,
    origin           TEXT NOT NULL,                  -- torrent|debrid|external|legacy_import
    origin_ref       TEXT NOT NULL DEFAULT '',
    state            TEXT NOT NULL DEFAULT 'present',-- present|missing|staging
    created_at       INTEGER NOT NULL,
    last_verified_at INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX idx_library_pieces_root ON library_items(pieces_root) WHERE pieces_root IS NOT NULL;

-- References held by manifests, playlists, active streams, and pool leases.
CREATE TABLE library_refs (
    content_id TEXT NOT NULL, ref_kind TEXT NOT NULL, ref_id TEXT NOT NULL,
    created_at INTEGER NOT NULL, PRIMARY KEY (content_id, ref_kind, ref_id)
);

-- Durable pins: a content with an active pin is never evicted.
CREATE TABLE library_pins (
    pin_id     TEXT PRIMARY KEY,
    content_id TEXT NOT NULL,
    pin_kind   TEXT NOT NULL,                        -- deliberate|auto_cache|prefetch|pool_seed
    scope_type TEXT NOT NULL DEFAULT '',
    scope_id   TEXT NOT NULL DEFAULT '',
    expires_at INTEGER NOT NULL DEFAULT 0,           -- 0 = no expiry
    created_at INTEGER NOT NULL
);

-- Pool leases either copy bytes or reference a library file in place.
ALTER TABLE storage_leases ADD COLUMN mode TEXT NOT NULL DEFAULT 'copy';
ALTER TABLE storage_leases ADD COLUMN content_id TEXT NOT NULL DEFAULT '';

-- Observed library root; configured paths continue to live in config.toml.
ALTER TABLE storage_layout ADD COLUMN library_dir TEXT NOT NULL DEFAULT '';
```

---

## 6. Go Project Layout & Core Interfaces

### 6.1. Repository Directory Structure
```text
peerpolis/
├── SPEC.md                         # This technical specification
├── AGENTS.md                       # Engineering & AI agent guardrails
├── go.mod
├── go.sum
├── Makefile                        # Protobuf codegen, build, test, lint
├── .githooks/                      # Versioned Git hooks (pre-commit proto gate, post-merge landing build)
├── scripts/
│   ├── proto-gate.sh               # Bindings <-> .proto lock (--check / --hook)
│   ├── build-binaries.sh           # Builds bin/ with zero-CGo (shared by make bin and landing build)
│   ├── post-commit-build.sh        # Landing build: rebuilds bin/ after a fast-forward landing
│   ├── verify-state.sh             # Verification marker for make verify (write/check/show)
│   └── install-git-hooks.sh        # Sets core.hooksPath=.githooks
├── bin/                            # Local binaries rebuilt by make verify / landing (gitignored)
├── proto/
│   └── peerpolis/v1/
│       ├── core.proto              # Wire schemas (Identity, Groups, Contracts, Channels)
│       └── api.proto               # Local gRPC Daemon API
├── pkg/
│   └── protocol/v1/                # Generated Go Protobuf & gRPC stubs
│   └── node/                       # Embeddable pure-Go daemon lifecycle API (Start/Stop/Addrs)
├── cmd/
│   ├── peerpolisd/                 # Background P2P daemon entrypoint
│   │   └── main.go
│   └── peerpolis-cli/              # Developer & power-user CLI client
│       └── main.go
└── internal/
    ├── config/                     # XDG paths & TOML config loader
    ├── crypto/                     # Ed25519, DeviceCert, XChaCha20, HMAC tokens, HRW ranking
    ├── storage/                    # SQLite repository, migrations, FTS5 search, Pool file manager
    ├── control/
    │   ├── host.go                 # go-libp2p Host, DHT, mDNS, NAT/Relay setup
    │   ├── group_manager.go        # Trust circles, GossipSub topics, Key rotation, PrivatePEX
    │   ├── dag_sync.go             # Merkle-DAG event sync (/peerpolis/sync/1.0.0)
    │   └── channel_service.go      # Multi-author channel publishing & subscription
    ├── contract/
    │   ├── engine.go               # Reconciliation loop, Push-to-Pool, Redundancy healer, GC
    │   ├── policy.go               # SwarmVisibility & allow_public_swarm_bridge validator
    │   ├── placement.go            # Rendezvous Hashing (HRW) peer selector for proactive seeding
    │   ├── accounting.go           # Ratio & GB-hour collective credit ledger
    │   └── auditor.go              # Proof-of-Storage challenge/response (/peerpolis/audit/1.0.0)
    ├── data/
    │   ├── swarm_engine.go         # Dual anacrolix/torrent wrapper (privateClient + publicClient)
    │   ├── auth_transport.go       # SwarmAuthToken dialer & libp2p stream bridge (/peerpolis/bt/1.0.0)
    │   ├── dedup_store.go          # Cross-swarm SHA-256 pieces_root storage backend
    │   └── streamer.go             # Sequential head/tail prioritizer & HTTP Range handler
    ├── search/
    │   ├── local_fts.go            # Multi-group SQLite FTS5 query executor
    │   └── ultrapeer.go            # Federated query routing for large/Public groups
    ├── indexer/
    │   ├── watcher.go              # fsnotify directory watcher & ShareMount scanner
    │   ├── metainfo.go             # BEP 52 (and optional v1+v2 hybrid) indexer
    │   └── media_tags.go           # Audio/media tag extractor (FLAC/MP3/Opus/Ogg)
    └── api/
        ├── grpc_server.go          # Local gRPC control server
        └── http_stream.go          # Local HTTP streaming server (127.0.0.1:17420)
```

### 6.2. Core Go Interfaces

Strict package boundaries allow every subsystem to be unit-tested in isolation and swapped without altering the wire protocol.

```go
package core

import (
	"context"
	"io"

	pbv1 "[github.com/peerpolis/peerpolis/pkg/protocol/v1](https://github.com/peerpolis/peerpolis/pkg/protocol/v1)"
)

// IdentityProvider manages local UserKey/NodeKey signing and peer verification.
type IdentityProvider interface {
	UserID() string
	NodePeerID() string
	DeviceCertificate() *pbv1.DeviceCertificate
	SignAsUser(payload []byte) ([]byte, error)
	VerifyUserSignature(pubKey, payload, sig []byte) bool
	DeriveSwarmAuthToken(groupSecret, infoHashV2 []byte) []byte
	DeriveRendezvousKey(groupSecret []byte, groupID string, dayBucket int64) []byte
}

// GroupManager handles group lifecycle, membership ACLs, GossipSub topics, PrivatePEX, and DAG sync.
type GroupManager interface {
	CreateGroup(ctx context.Context, name string, tier pbv1.GroupTier, contract *pbv1.GroupContract) (string, error)
	JoinGroupWithInvite(ctx context.Context, inviteToken []byte) error
	RotateGroupKey(ctx context.Context, groupID string, revokedUserID string) error
	PublishEvent(ctx context.Context, groupID string, eventType string, payload []byte) (*pbv1.GroupEvent, error)
	SubscribeEvents(ctx context.Context, groupID string) (<-chan *pbv1.GroupEvent, error)
	ActiveGroupPeers(ctx context.Context, groupID string) ([]string, error)
	ListGroups(ctx context.Context) ([]*GroupSummary, error)
}

// ChannelService manages multi-author Push Channels bound to one or more groups.
type ChannelService interface {
	CreateChannel(ctx context.Context, name string, groupIDs []string, maintainers [][]byte) (*pbv1.Channel, error)
	PublishRelease(ctx context.Context, channelID string, localPath string, notes string, proactiveSeed bool, visibility pbv1.SwarmVisibility) (*pbv1.ChannelReleaseEvent, error)
	SetSubscription(ctx context.Context, channelID string, subscribed bool, autoSeed bool) error
}

// SwarmEngine abstracts the Dual-Client BEP 52 BitTorrent Data Plane (privateClient + publicClient).
type SwarmEngine interface {
	// IndexAndSeed hashes a local file/directory into a BEP 52 (or v1+v2 hybrid) manifest
	// and starts seeding in-place on privateClient (ISOLATED) or publicClient (HYBRID_RECIPROCAL/PUBLIC_OPEN).
	IndexAndSeed(ctx context.Context, req IndexRequest) (*pbv1.ContentManifest, error)

	// EnsureSwarm joins the appropriate swarm client according to manifest.SwarmVisibility
	// (validating against GroupContract.AllowPublicSwarmBridge) and downloads/seeds into destDir.
	EnsureSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) (SwarmHandle, error)

	// AddGroupPeer injects a PrivatePEX-discovered group peer into an active swarm.
	AddGroupPeer(ctx context.Context, groupID string, infoHashV2 []byte, peer PeerEndpoint) error

	// OpenStream returns a seekable sequential reader configured with Head/Tail + Read-Ahead priority.
	OpenStream(ctx context.Context, groupID string, piecesRoot []byte) (io.ReadSeekCloser, FileMeta, error)

	// InspectExternalTorrent resolves BEP 9 metainfo (v1, v2, or hybrid) exclusively on publicClient
	// without downloading payload pieces.
	InspectExternalTorrent(ctx context.Context, req ExternalTorrentRequest) (*ExternalTorrentInfo, error)

	// OpenExternalPublicStream joins an external public torrent exclusively on publicClient (NoUpload: false),
	// stores ephemeral blocks in storage/stream_cache/, and prioritizes Head/Tail + Read-Ahead for fileIndex.
	OpenExternalPublicStream(ctx context.Context, req ExternalTorrentRequest, fileIndex int) (*ExternalPublicStreamInfo, error)

	// OpenExternalStreamReader returns a seekable sequential reader for an already-opened external public stream.
	OpenExternalStreamReader(ctx context.Context, infoHashHex string, fileIndex int) (io.ReadSeekCloser, FileMeta, error)

	// DropSwarm stops seeding and optionally removes pooled/cached blocks from disk.
	DropSwarm(ctx context.Context, groupID string, infoHashV2 []byte, deleteData bool) error

	// SwarmHealth returns active seed/leech counts for the Contract Engine.
	SwarmHealth(ctx context.Context, groupID string, infoHashV2 []byte) (SwarmStats, error)
}

// ContractEngine enforces visibility locks, collective pool quotas, proactive Push-to-Pool seeding,
// redundancy, ratios, and eviction.
type ContractEngine interface {
	Start(ctx context.Context) error
	ValidateSwarmVisibility(tier pbv1.GroupTier, contract *pbv1.GroupContract, requested pbv1.SwarmVisibility) error
	ValidateDownloadAllowed(ctx context.Context, groupID string, requesterUserID string) (bool, error)

	// EvaluateProactivePush decides (via HRW ranking, channel auto-seed, and pool quota)
	// whether the local peer should immediately pull and seed a newly published item.
	EvaluateProactivePush(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, channelID string) (shouldPoolSeed bool, err error)

	RunRedundancyHealCycle(ctx context.Context, groupID string) error
	RunAuditCycle(ctx context.Context, groupID string) error
	EnforcePoolQuotas(ctx context.Context, groupID string) (reclaimedBytes uint64, err error)
}

// SearchIndex executes Pull queries across local group catalogs and Ultrapeer networks.
type SearchIndex interface {
	IndexManifest(ctx context.Context, groupID string, manifest *pbv1.ContentManifest) error
	RemoveManifest(ctx context.Context, groupID string, manifestID string) error
	Query(ctx context.Context, req SearchRequest) ([]SearchHit, error)
}
```

### 6.3. Automated Contract & Build Gates

Local commits, parallel milestone worktrees, and fast-forward landings onto `main` are guarded by two versioned Git hooks plus `scripts/milestone.sh`, installed once per clone with `./scripts/install-git-hooks.sh` (sets `core.hooksPath = .githooks`, inherited automatically by every linked worktree):

| Hook | Script | Guarantee |
| :--- | :--- | :--- |
| `pre-commit` | `scripts/branch-guard.sh` + `scripts/proto-gate.sh --hook` | Blocks accidental direct non-doc commits onto `main` (override: `PEERPOLIS_ALLOW_MAIN_COMMIT=1`) and guarantees `pkg/protocol/v1/` is always generated from `proto/peerpolis/v1/`; stale bindings are regenerated and staged before the commit is created. |
| `post-merge` | `scripts/post-commit-build.sh` | The only automatic build: rebuilds `bin/*` with `CGO_ENABLED=0` on `main` after a fast-forward milestone landing (`scripts/milestone.sh finish <id>` / `git merge --ff-only`) and appends to `bin/post-commit-build.log`. |

`scripts/milestone.sh` (`start`, `status`, `finish`, `abort`) manages one isolated milestone branch (`milestone/<id>[-<slug>]`) in a direct sibling `git worktree` (`../peerpolis-<id>`) so multiple milestones can run in parallel without polluting `main`. `scripts/proto-gate.sh --check` (exposed as `make proto-check`) performs the bindings/source comparison hermetically, without writing to the tree, and is the mode used by CI and agents. The gate fails closed when the `protoc` toolchain is missing and never permits hand-edited generated files to survive a commit. `scripts/milestone.sh finish` refuses to land a branch whose tip tree has no matching `make verify` marker (emergency override: `PEERPOLIS_SKIP_VERIFY_GATE=1`). Artifacts are built at exactly two points: `make verify` at milestone readiness (full check + `bin/`, writes the marker) and the `post-merge` landing build on `main` (writes `bin/post-commit-build.log`). There is no `post-commit` build, because `git rebase` fires it once per replayed commit and `git commit --amend` fires it too. `PEERPOLIS_SKIP_POST_COMMIT_BUILD=1` remains the emergency-only escape hatch for the landing build.

---

## 7. Reference Application PoC: Social P2P Audio Streaming ("PeerPolis Music")

To validate both the **Control Plane** (groups, channels, search, collective contracts) and the **Data Plane** (dual-mode BEP 52 streaming), the flagship reference client is a social P2P music player communicating with `peerpolisd`:

1. **Zero-Config Collective Libraries:** Users mount `~/Music` to specific groups (e.g., `jazz_collectors`, `close_friends`, or `public`). `internal/indexer/media_tags.go` extracts Artist, Album, Track Title, Genre, Duration, and Cover Art hashes into `FileEntry.tags`, making the entire group's collective library immediately searchable via SQLite FTS5.
2. **Configurable Swarm Reach for Music Groups:**
   * A private studio group sharing unreleased demos locks `allow_public_swarm_bridge = false` (`ISOLATED`), keeping every track strictly inside the band's circle.
   * A private `jazz_collectors` group enables `allow_public_swarm_bridge = true`: rare private rips stay `ISOLATED`, while widely distributed Creative Commons / public releases use `HYBRID_RECIPROCAL`, boosting speed from public swarms while reciprocating bandwidth to the open BitTorrent community.
3. **Bands & Curators as Multi-Author Push Channels:**
   * An independent band creates a `Channel` with all members listed in `maintainer_pub_keys`.
   * Releasing an album with `request_proactive_seed = true` triggers the group's **Collective Storage Pool** so donated peers immediately download and seed the album *before* listeners press Play.
4. **Sub-Second Playback over BitTorrent:**
   * Clicking *Play* opens `http://127.0.0.1:17420/stream/{group_id}/{pieces_root}`.
   * `internal/data/streamer.go` prioritizes the initial container header pieces (first 512 KiB) and trailing metadata/seek table pieces (last 128 KiB), followed by strict sequential pieces ahead of the read cursor.

---

## 8. Implementation Roadmap (Milestones)

Development is structured into seven incremental milestones. Each milestone produces a runnable, testable artifact before adding the next layer of complexity.

### Milestone 0: Workspace, Tooling & Cryptography Foundation
* **Goal:** Reproducible repository setup, Protobuf compilation, and verified cryptographic primitives.
* **Packages:** `proto/`, `pkg/protocol/v1`, `internal/config`, `internal/crypto`, `internal/storage` (SQLite schema + migrations).
* **Deliverables:**
  * `Makefile` generating Go code from `core.proto` and `api.proto`.
  * Versioned commit gates (`.githooks/`, `scripts/proto-gate.sh`, `scripts/post-commit-build.sh`) so generated bindings cannot drift and local `bin/` binaries always match the last verified or landed commit.
  * Key generation (`UserKey`, `NodeKey`, `DeviceCertificate` signing/verification).
  * `XChaCha20-Poly1305` group envelope encryption, `SwarmAuthToken` derivation, and deterministic Rendezvous Hashing (HRW).
  * Unit tests covering key derivation, envelope encryption, HRW peer selection, and SQLite FTS5 triggers.

### Milestone 1: Control Plane MVP — Identity & Trust Circles (Tier 0 & Tier N)
* **Goal:** Two or more `peerpolisd` instances discover each other, form an encrypted private group, and synchronize events even across restarts.
* **Packages:** `internal/control`, `cmd/peerpolisd`, `cmd/peerpolis-cli`.
* **Deliverables:**
  * `go-libp2p` host with QUIC, mDNS (LAN), Kademlia DHT (rotating `RendezvousKey`), and GossipSub.
  * Invite generation/redemption flow via CLI (`peerpolis-cli group create`, `group invite`, `group join`).
  * Merkle-DAG `GroupEvent` synchronization (`/peerpolis/sync/1.0.0`) allowing an offline peer to catch up upon reconnecting.
  * **Verification:** Start Node A and Node B on separate ports/machines, form a group, stop Node B, emit 5 events on Node A, restart Node B, and confirm deterministic state convergence in SQLite.

### Milestone 2: Data Plane Bridge — Dual-Mode BitTorrent v2 Transfers
* **Goal:** Share local directories with configurable swarm visibility (`ISOLATED`, `HYBRID_RECIPROCAL`, `PUBLIC_OPEN`), enforce `allow_public_swarm_bridge`, and transfer files over BEP 52 swarms without leaking isolated swarms or violating public reciprocity.
* **Packages:** `internal/data`, `internal/indexer`, `internal/contract/policy.go`.
* **Deliverables:**
  * Schema migration (`002_swarm_visibility.sql`) and Protobuf update adding `SwarmVisibility`, `allow_public_swarm_bridge`, `info_hash_v1`, `public_trackers`, and `PrivatePEXAnnouncement`.
  * BEP 52 (and optional v1+v2 hybrid) file/directory indexer producing `ContentManifest` and publishing `MANIFEST_PUBLISH` events.
  * Dual `anacrolix/torrent` client architecture in `SwarmEngine`:
    * `privateClient` (`NoDHT`, `DisableTrackers`, `DisablePEX`, `SwarmAuthToken` + `/peerpolis/bt/1.0.0` libp2p stream dialer) for `ISOLATED`.
    * `publicClient` (standard reciprocal BitTorrent with `NoUpload: false` permanently enforced + `PrivatePEX` peer injection) for `HYBRID_RECIPROCAL` and `PUBLIC_OPEN`.
  * Contract visibility validator rejecting `HYBRID_RECIPROCAL`/`PUBLIC_OPEN` manifests in groups with `allow_public_swarm_bridge == false` (or `GROUP_TIER_SELF`).
  * **Verification:**
    1. **Isolation test (3 nodes):** Node A shares `/tmp/work` (`ISOLATED`) with Group 1 and `/tmp/work/projects` (`ISOLATED`) with Group 2. Node B (in Group 1 only) downloads `/tmp/work` completely via `PrivatePEX` + `/peerpolis/bt/1.0.0`; unauthorized Node C holding the raw `info_hash_v2` is rejected at handshake.
    2. **Governance lock test:** Attempting to publish a `HYBRID_RECIPROCAL` manifest in a group with `allow_public_swarm_bridge = false` (or `GROUP_TIER_SELF`) fails with a policy error.
    3. **Reciprocal public/hybrid test:** In a group with `allow_public_swarm_bridge = true`, a `HYBRID_RECIPROCAL` manifest routes to `publicClient` (with reciprocal uploading active) and transfers cleanly to an external standard BitTorrent client (simulated via a plain `anacrolix/torrent` peer) without exposing group control plane metadata.

### Milestone 3: Multi-Group Search (Pull) & Multi-Author Channels (Push)
* **Goal:** Instant cross-group search and YouTube-style multi-maintainer release broadcasting.
* **Packages:** `internal/search`, `internal/control/channel_service.go`, `internal/indexer/media_tags.go`.
* **Deliverables:**
  * Automatic audio/file tag extraction and SQLite FTS5 indexing across all joined groups.
  * CLI search across specific or all groups (`peerpolis-cli search "Miles Davis"`).
  * `Channel` creation with multiple maintainer keys and `ChannelReleaseEvent` broadcasting (respecting `SwarmVisibility` governance).
  * Subscription management (`peerpolis-cli channel subscribe --auto-seed`).

### Milestone 4: Collective Storage Pool, Proactive Seeding & Contract Engine
* **Goal:** Turn groups into proactive, self-healing, quota-enforced collective clouds, while keeping personal backups cleanly scoped to Tier 0.
* **Packages:** `internal/contract`, `internal/data/dedup_store.go`.
* **Deliverables:**
  * **Push-to-Pool Pipeline:** When Node A publishes a new release to a group with `request_proactive_seed = true`, eligible peers selected by HRW automatically pull the content into `group_pool/` and become active seeders before any human user downloads it.
  * **Privacy-Preserving Cross-Swarm Deduplication:** Shared `pieces_root` storage backend accelerating downloads across multiple authorized private groups without leaking membership or bridging `ISOLATED` items to `publicClient`.
  * **Tier 0 Personal Sync/Backup:** Automated replication of mounted personal folders strictly across devices sharing the same `UserKey`.
  * **Redundancy Healer & Pool GC:** Automatic re-seeding when swarm health drops below `target_redundancy_factor`, plus `TTL_THEN_LRU` eviction when a peer's donated pool hits `local_pool_cap_bytes`.
  * **Reciprocity & Audits:** Bandwidth + GB-hour collective credit ledger and `/peerpolis/audit/1.0.0` Proof-of-Storage challenge/response verifier.
  * **Verification:** Publish a 50 MB directory on Node A in a 4-node group with `proactive_seed_target = 2`, wait for pool seeding to complete, shut down Node A completely, and verify Node D can immediately download the full directory from the collective pool seeders at full speed.

### Milestone 5: Local gRPC API & Sequential Media Streaming Proxy
* **Goal:** Expose clean local IPC so external UIs (Web, Desktop, or Python clients) can drive `peerpolisd` and stream audio/video smoothly.
* **Packages:** `internal/api`, `internal/data/streamer.go`.
* **Deliverables:**
  * Full gRPC server over Unix socket / loopback covering groups, donated pool settings, visibility policies, shares, search, channels, and contract metrics.
  * Local HTTP Range streaming server (`127.0.0.1:17420/stream/...`) with Head/Tail piece prioritization and sequential read-ahead buffer.
  * **Verification:** Stream a 40 MB FLAC track proactively seeded in a group directly into `mpv` or a browser on a peer that does not hold the file locally, with playback starting in under 2 seconds and working seek bar.

### Milestone 6A (Core Repo): Public Group Ultrapeers & Embeddable Node Package
* **Goal:** Enable scalable federated search for the Public Group and expose an embeddable pure-Go daemon lifecycle API (`pkg/node`) for external desktop/mobile UIs.
* **Packages:** `internal/search/ultrapeer.go`, `pkg/node/`, `cmd/peerpolisd/`.
* **Deliverables:**
  * Ultrapeer Bloom-filter search routing over `/peerpolis/search/1.0.0` (TTL=3, `query_id` deduplication, signed `ContentManifest` stub verification) merged transparently with local FTS5 results.
  * Pure-Go `pkg/node` package encapsulating daemon startup/shutdown (`New`, `Start`, `Stop`, `GRPCAddr`, `StreamBaseURL`), with `cmd/peerpolisd` reduced to a thin CLI wrapper around `pkg/node`.
  * **Verification:** 3-node Public Group Ultrapeer test (Leaf A → Ultrapeer B → Leaf C query routing, TTL enforcement, deduplication) plus `pkg/node` embeddable start/stop lifecycle test under `CGO_ENABLED=0` and `-race`.

### Milestone 6B (External Repo `peerpolis-music`): Qt6/QML Reference Client
* Developed in the sibling repository `peerpolis-music`, consuming `proto/peerpolis/v1/api.proto` and the local HTTP Range streaming proxy without coupling GUI toolchains into the core Go repository.

### Milestone 7 (Core Repo): Multi-Device Identity, Pairing (QR/SAS) & Key Recovery
* **Goal:** Allow a single user to securely link multiple devices to the same `UserID`, revoke lost devices, and recover their root identity without manually copying encrypted key files.
* **Packages:** `internal/identity/` (`pairing.go`, `recovery.go`, `revocation.go`), `proto/peerpolis/v1/api.proto`, `internal/api/`, `cmd/peerpolis-cli/`.
* **Deliverables:**
  * **Device Pairing Protocol (QR + SAS):** Short-lived ephemeral pairing channel over libp2p exchanging an encrypted `DeviceKey` bundle authorized by a 6-digit / word-list Short Authentication String (SAS) confirmation and QR payload export (`CreatePairingSession`, `JoinPairingSession`, `ConfirmPairingSAS`).
  * **Device Revocation:** Signed `DeviceRevocationEvent` broadcast across all joined groups and Tier 0 (`GROUP_TIER_SELF`), invalidating compromised device keys and triggering automatic group key rotation.
  * **BIP-39 Mnemonic & Social Recovery:** Pure-Go (`CGO_ENABLED=0`) deterministic BIP-39 24-word mnemonic backup/restore for the `Ed25519` root identity, plus optional M-of-N **Shamir's Secret Sharing** splitting the encrypted recovery secret across trusted Tier 1 (Dyadic) peers.
  * **CLI Support:** `peerpolis-cli device pair|confirm|list|revoke` and `peerpolis-cli identity export-mnemonic|recover|social-split|social-recover`.
  * **Verification:** Hermetic multi-node tests verifying Device A → Device B QR/SAS pairing (including MITM SAS mismatch rejection), device revocation blocking further writes, BIP-39 round-trip key derivation, and 2-of-3 Shamir social recovery under `CGO_ENABLED=0` and `-race`.

### Milestone 8 (Core Repo): Production NAT Traversal, Headless Seedbox, Storage Hygiene & Diagnostics
* **Goal:** Harden `peerpolisd` for 24/7 operation behind real consumer NAT/CGNAT, headless servers/NAS devices, and long-running storage pools.
* **Packages:** `internal/network/` (`relay.go`, `bandwidth.go`), `internal/storage/` (`gc.go`, `audit.go`), `internal/diag/`, `cmd/peerpolis-relay/`, `packaging/systemd/`.
* **Deliverables:**
  * **NAT Traversal & Dedicated Relay Binary:** Full `go-libp2p` **Circuit Relay v2**, AutoNAT v2, and **DCUtR** hole punching, plus a lightweight `cmd/peerpolis-relay` binary/mode acting as a bootstrap and reservation-capped relay node for private groups traversing symmetric NAT/CGNAT.
  * **Bandwidth Governance & Schedules:** Configurable global and time-windowed upload/download rate limits (e.g., relaxed caps overnight, throttled during work hours) applied across libp2p and `SwarmEngine` (never permitting zero-upload leech-only mode on public/hybrid swarms), exposed via `SetBandwidthPolicy` / `GetBandwidthPolicy` RPCs.
  * **Headless Seedbox Mode & `systemd`:** `--headless` / `--seedbox` configuration profile optimized for 24/7 Raspberry Pi, NAS, or VPS nodes proactively seeding Tier 0 and subscribed groups/channels, shipped with `peerpolisd.service` (`systemd --user` and system unit templates).
  * **Storage GC, Integrity Audit & Observability:** Background garbage collector reclaiming orphan blocks in `stream_cache/` and `group_pool/`, periodic Merkle/piece integrity audit repairing corrupted chunks from group peers, optional loopback Prometheus `/metrics` endpoint, and `GetDiagnostics` RPC + `peerpolis-cli diag` (DHT latency, Ultrapeer hit rate, NAT reachability, swarm bottlenecks).
  * **Verification:** Hermetic 3-node Relay + DCUtR test (Peer A and Peer B reachable only via `peerpolis-relay`), bandwidth scheduler limit test, orphan-block GC + disk corruption self-heal test, and `/metrics` + `diag` verification under `CGO_ENABLED=0` and `-race`.

### Milestone 9 (Core Repo): Ephemeral Group Sessions, Stremio Addon Bridge & Terminal Monitor
* **Goal:** Extend the protocol with real-time synchronized group sessions and validate multi-application ecosystem reuse beyond `peerpolis-music`.
* **Packages:** `internal/session/` (`party.go`), `internal/api/stremio_bridge.go`, `cmd/peerpolis-tui/`, `proto/peerpolis/v1/api.proto`.
* **Deliverables:**
  * **Ephemeral Group Sessions (Listening Parties):** Signed, ephemeral GossipSub topic (`/peerpolis/session/<group_id>`) with CRDT/LWW room state (`host_peer_id`, active track/manifest, play/pause state, reference timestamp + playback position for drift correction, collaborative queue, and participant presence), exposed via `JoinGroupSession`, `SendSessionCommand`, and `WatchGroupSession` gRPC streaming RPCs.
  * **Local Stremio Addon HTTP Bridge:** Opt-in loopback HTTP route (`http://127.0.0.1:<port>/stremio/manifest.json` and `/stremio/stream/{type}/{id}.json`) exposing joined private groups' FTS5 video/audio catalogs directly as a Stremio-compatible addon resolving to `peerpolisd`'s local HTTP Range proxy (zero external exposure, authenticated by local token).
  * **Headless Terminal Monitor (`cmd/peerpolis-tui`):** Pure-Go interactive TUI (Bubble Tea) connecting over gRPC (local Unix socket or SSH-forwarded loopback) to inspect live swarms, contracts, collective pool quotas, bandwidth graphs, and `diag` telemetry on headless seedboxes.
  * **Verification:** 3-node Listening Party state convergence & host-handoff test, Stremio addon HTTP `manifest.json` + stream resolution test returning valid Range URLs, and headless TUI model/view unit tests under `CGO_ENABLED=0` and `-race`.

### Milestone 10 (Core Repo): Chaos Network Testbed, CI/CD & Multi-Platform Distribution
* **Goal:** Automate multi-platform releases and continuously validate protocol resilience under hostile network conditions.
* **Packages:** `testbed/` (Docker Compose + `tc netem` chaos harness), `.github/workflows/`, `packaging/arch/` (`PKGBUILD`).
* **Deliverables:**
  * **Automated Network Chaos Testbed:** Containerized multi-node harness simulating packet loss, high latency, symmetric NAT, abrupt peer disconnects, and relay failover while asserting group catalog convergence, proactive pool healing, and streaming continuity.
  * **CI/CD & Reproducible Releases:** GitHub Actions pipelines running `CGO_ENABLED=0`, `-race`, `go vet`, and publishing signed cross-compiled archives (`linux/amd64`, `linux/arm64`, `windows/amd64`, `darwin/arm64`) for `peerpolisd`, `peerpolis-cli`, `peerpolis-relay`, and `peerpolis-tui`, plus an AUR `PKGBUILD` template.
  * **Verification:** Passing CI workflow matrices and reproducible local execution of the chaos testbed suite with deterministic pass/fail exit codes.

### Milestone 11 (Core Repo): Debrid-to-Swarm Ingestion & Live Transfer Progress Telemetry
* **Goal:** Allow external Debrid HTTPS streams (resolved by clients such as `peerpolis-music`) to play immediately while seeding the fetched pieces back to the reciprocal public BitTorrent swarm, and expose granular stream/download progress telemetry.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/data/` (`debrid_ingest.go`, `streamer.go`, `swarm_engine.go`), `internal/api/` (`grpc_server.go`, `http_stream.go`).
* **Deliverables:**
  * **Reciprocal Debrid Stream Ingestion (`OpenDebridPublicStream`):** Accepts `info_hash`, `file_index`, `file_path`, `size_bytes`, `https_url`, and optional `trackers`; joins the torrent on `publicClient` (`NoUpload: false` permanently enforced), streams/fetches chunks from the high-speed HTTPS Debrid source into `storage/stream_cache/` (verifying piece/file hashes against torrent metainfo whenever available), and immediately serves and seeds completed pieces to BitTorrent peers while exposing a loopback `/stream/external/{info_hash_hex}/{file_index}` Range URL.
  * **Granular Transfer & Buffering Progress (`GetTransferStatus` / `WatchTransfers`):** Exposes per-stream and per-pinned-file progress (`bytes_downloaded`, `total_bytes`, `buffer_ready_bytes`, `download_bps`, `upload_bps`, `seeders`, `peers`, `state`: `buffering` | `streaming` | `downloading` | `seeding` | `error`, `error_message`) over gRPC so UI clients can display accurate buffering percentages and download progress.
  * **Verification:** Hermetic tests using `httptest.NewServer` (serving synthetic album bytes with Range support) + local `anacrolix/torrent` peer verifying immediate loopback Range playback, piece verification, and reciprocal seeding to a second BitTorrent peer under `CGO_ENABLED=0` and `-race`.

### Milestone 12 (Core Repo): Global Shared Folders (With Per-Group Overrides) & Storage Path RPCs
* **Goal:** Support global default shared folders automatically propagated across joined groups with per-group exclusions, and allow gRPC clients to inspect and configure daemon storage directories safely.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/storage/` (new sequential migration + `global_shares.go`, `config_ops.go`), `internal/control/`, `internal/api/grpc_server.go`, `cmd/peerpolis-cli/`.
* **Deliverables:**
  * **Global Default Shared Folders (`AddGlobalShareMount`, `ListGlobalShareMounts`, `RemoveGlobalShareMount`, `SetGroupShareOverride`):**
    - Registers user folders once as global defaults automatically mounted across all joined non-Tier-0 private groups (`GROUP_TIER_DYADIC`, `GROUP_TIER_PRIVATE`), inheriting each group's default visibility (`ISOLATED` when `allow_public_swarm_bridge == false`).
    - **Safety Guardrail:** Global shares NEVER auto-mount into `GROUP_TIER_SELF` (reserved for device self-sync) or `GROUP_TIER_PUBLIC` (`PUBLIC_OPEN`) unless explicitly enabled per group, preventing accidental exposure of private folders to the open public swarm.
    - Allows disabling or re-enabling any global share on a specific `group_id` via `SetGroupShareOverride`, automatically revoking/re-publishing the corresponding group `ContentManifest`.
    - Materialized mounts inherit the group's resolved contract visibility (including `HYBRID_RECIPROCAL` when `allow_public_swarm_bridge == true`); the per-group override is the opt-out. Derived mounts use a separate `mount_id` namespace so global-share cleanup can never delete a user's explicit mount.
  * **Daemon Storage Path Inspection & Update (`GetStorageConfig`, `SetStorageConfig`):** Returns active `data_dir`, `pool_dir`, `cache_dir`, free/used disk bytes, ownership-marker state and `detached_lease_bytes`, and updates configured storage paths after validating directory writability and ownership (non-destructively preserving existing files and returning whether a daemon restart is required). Roots without a matching `.peerpolis-storage` marker are rejected by GC; relocation requires an explicit acceptance flag.
  * **CLI Support:** `peerpolis-cli global-share add|list|remove|override` and `peerpolis-cli storage get|set|reset` (`reset` works offline on `config.toml`).
  * **Verification:** Hermetic multi-node tests verifying global share propagation across 2 private groups, per-group exclusion revoking access in Group B while keeping Group A active, automatic exclusion of `GROUP_TIER_SELF` and `GROUP_TIER_PUBLIC`, derived mounts on `privateClient` (never `publicClient`) for locked groups, explicit mounts surviving global-share removal, and `GetStorageConfig`/`SetStorageConfig` validation (including GC refusal for unowned roots) under `CGO_ENABLED=0` and `-race`.

### Milestone 13 (Core Repo): External Torrent Tracker Interoperability
* **Goal:** Expose metainfo trackers to local clients and let headless deployments (seedbox, CLI, terminal monitor, embedded node) apply a configured tracker set to external public swarms, without weakening group isolation or public reciprocity.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/config/config.go`, `internal/data/` (`external_public.go`, `debrid_ingest.go`), `internal/api/grpc_server.go`.
* **Deliverables:**
  * **Metainfo Tracker Exposure:** `InspectExternalTorrentResponse` gains `repeated string trackers = 4`, returning the deduplicated union of `announce` and `announce-list` entries from the fetched metainfo, preserving request order. Logs remain redacted (no passkeys or credential-bearing URLs).
  * **Configured Tracker Injection:** new `[data_plane] extra_trackers` TOML list (empty by default; no bundled or preinstalled tracker domains) applied only when a request supplies no trackers, across `InspectExternalTorrent`, `OpenExternalPublicStream`, and `OpenDebridPublicStream`.
  * **Isolation Guarantees:** configured trackers are never applied to group or `ISOLATED` swarms, never persisted into group state or manifests, and never announced for isolated `info_hash_v2` values. Credential-bearing trackers remain scoped to the request that supplied them.
  * **CLI/Headless Coverage:** the config path works for `peerpolisd --seedbox`, `peerpolis-cli`, and `peerpolis-tui` without requiring a desktop client.
* **Verification:** Hermetic tests with `httptest` and a local `anacrolix/torrent` peer verifying that metainfo trackers are returned by `InspectExternalTorrent`, that configured trackers are merged with deduplication and ordering (request trackers win), that an empty config emits no trackers, and that group/`ISOLATED` swarms never receive injected trackers, under `CGO_ENABLED=0` and `-race`.

### Milestone 14 (Core Repo): External Stream & Transfer Lifecycle Control
* **Goal:** Let clients explicitly close or cancel external public and Debrid transfers instead of waiting for internal TTL/idle eviction, bounding bandwidth, disk, and seed-cache waste from abandoned warmups and prefetches.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/data/` (`external_public.go`, `debrid_ingest.go`, `transfers.go`), `internal/api/grpc_server.go`, `cmd/peerpolis-cli/main.go`.
* **Deliverables:**
  * **`CloseTransfer` RPC:** `CloseTransfer(CloseTransferRequest) returns (CloseTransferResponse)`, accepting either `transfer_id` or `info_hash` (with optional `file_index`; empty closes the whole torrent) and a `drop_cache` flag that removes `storage/stream_cache/` payload for that torrent.
    - Idempotent: a second call returns `already_closed` instead of an error.
    - `NotFound` for unknown transfers; `FailedPrecondition` for group and `ISOLATED` transfers whose lifecycle is owned by the contract engine.
  * **Canceled Transfer State:** new `TRANSFER_STATE_CANCELED = 7` in `TransferState`, emitted as a final `TransferStatusEvent` with `TRANSFER_EVENT_KIND_ENDED`, so clients can release UI state deterministically.
  * **Accounting Consistency:** closing a transfer stops seeding/leeching immediately and finalizes `peer_accounting` contributions without granting artificial upload credit after closure.
  * **CLI Support:** `peerpolis-cli transfers list|close`.
* **Verification:** Hermetic tests using an `httptest` Debrid source plus a local `anacrolix/torrent` peer verifying that close stops the transfer, that `drop_cache` reclaims `stream_cache` bytes, that the final `ENDED`/`CANCELED` event is delivered, that a repeated close is idempotent, and that group transfers are rejected with `FailedPrecondition`, under `CGO_ENABLED=0` and `-race`.

### Milestone 15 (Core Repo): Versioning & Release Hygiene
* **Goal:** A single version source per repository so binaries, RPC telemetry, packaging, and CI always agree, enabling clients to gate features on a trustworthy semantic version.
* **Packages:** `VERSION`, `internal/version/version.go`, `cmd/*`, `Makefile`, `scripts/release.sh`, `packaging/arch/PKGBUILD`, `.github/workflows/`.
* **Deliverables:**
  * **Single Source of Truth:** a repository-root `VERSION` file consumed by `internal/version`, release linker flags, `--version` on `peerpolisd`, `peerpolis-cli`, `peerpolis-relay`, and `peerpolis-tui`, `GetNodeStatus.version`/`Ping`, archive naming, and the Arch `PKGBUILD`.
  * **Versioning Policy:** minor bump per completed core milestone; patch releases for fixes only; development builds carry `+dev` build metadata instead of a misleading release suffix. One-time catch-up aligns the version with the highest shipped milestone at landing time (M12 or later).
  * **Drift Guard:** `make version-check` compares `VERSION` against the Go module constant, release script, `PKGBUILD`, and CI references, failing on any divergence. `scripts/release.sh` prefers `VERSION` over the current `git describe` fallback.
  * **Changelog:** `CHANGELOG.md` with one entry per milestone; tags and releases remain explicit human actions, and no automated `git push` is introduced.
* **Verification:** `make version-check` fails on an intentionally drifted source and passes on a clean tree; `peerpolis-cli --version`, `GetNodeStatus.version`, release archive names, and `PKGBUILD pkgver` all report the same semantic version; `make proto-check` and the standard verification loop stay green under `CGO_ENABLED=0`.

### Milestone 16 (Core Repo): UPnP / NAT-PMP Port Mapping & Internet Reachability
* **Goal:** Let peers behind consumer routers accept inbound connections without manual port forwarding by optionally mapping libp2p and public data-plane ports, and expose trustworthy mapping/reachability status for diagnostics.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/network/` (single package: `portmapping.go`, `portmapping_select.go`, `portmapping_route.go`, `portmapping_discovery.go`, `portmapping_natpmp.go`, `portmapping_upnp.go`, `portmapping_supervisor.go`, `portmapping_reachability.go`, `telemetry.go`, and tests; plus `internal/network/portmappingtest/` fakes), `internal/control/host.go`, `internal/data/swarm_engine.go`, `internal/config/config.go`, `internal/diag/`, `pkg/node/`, `cmd/peerpolisd/`, `cmd/peerpolis-cli/`. No `internal/api/grpc_server.go` handler change is required because `GetDiagnostics` already delegates to the diagnostics collector.
* **Deliverables:**
  * **Mapping Engine:** one unified supervisor that owns every mapping (libp2p TCP, libp2p QUIC/UDP, public BitTorrent TCP) using optional UPnP-IGD (`goupnp`) and NAT-PMP (`go-nat-pmp`) gateways behind injectable `Discoverer`/`Gateway`/`TargetSource`/`RouteResolver` interfaces, with gateway-reported lease renewal, bounded retry/rediscovery, release on shutdown, and zero CGo. `libp2p.NATPortMap()` / `libp2p.NATManager()` are never installed, so there is exactly one mapping authority.
  * **Configuration:** `[network] port_mapping = "auto" | "upnp" | "natpmp" | "off"` (default `auto`) and `[network] port_mapping_lease_seconds` (default `3600`, valid `60..86400`; `0` = default). Both are forced off by `--disable-nat`/`DisableNAT` and by forced-private reachability, before any gateway packet is sent. The daemon flags `--port-mapping` and `--port-mapping-lease-seconds` override the file.
  * **Ports Covered:** libp2p TCP and QUIC/UDP IPv4 listeners plus the public BitTorrent TCP listener; map only actually bound ports, prefer a concrete listener IP for the UPnP internal client, rebind when the live listener set or effective configuration changes (config-file edits require a daemon restart), and never map loopback, IPv6-only, gRPC/HTTP/metrics, the `SwarmAuthToken` private direct listener, or the private BitTorrent plane. Public BT uTP/UDP is intentionally out of scope for M16.
  * **Diagnostics Telemetry:** `GetDiagnosticsResponse` fields 18-21 (`internet_reachability`, `internet_reachable`, `port_mapping`, `nat_reachability_forced`) with mapping state/mode/protocol, external IP, per-mapping transport/purpose/ports/lease/attempts/last error, deterministic ordering, Prometheus exposition, CLI output, and a conservative `internet_reachable` derivation: only genuine AutoNAT public reachability (AutoNAT probes advertised/observed addresses) sets it true; mapping-only evidence is `mapped_unverified`, relay-only is `relayed_only`, and a private/CGNAT gateway WAN IP with an active mapping is `cgnat_suspected`. A mapping alone never yields reachable. The M16.1 active self-test is a separate timestamped evidence source and never upgrades `internet_reachable`.
  * **Safety:** never map when the user disabled NAT traversal or forced private reachability; never expose mappings for `ISOLATED`/private content; deletes only touch mappings the daemon created (UPnP verifies ownership; unverifiable permanent IGD:1 mappings are left with a warning); release mappings on clean shutdown and mark mappings unusable + attempt release/rediscovery on lease-renewal failure; sanitize every gateway error before logging or exposing it.
* **Verification:** Hermetic tests with a fake NAT-PMP loopback UDP server and a fake UPnP-IGD HTTP/SOAP fixture reached through an injected device enumerator (no real SSDP multicast, no external gateway), covering discovery, mapping, renewal, gateway-reported lease expiry, conflicts and ownership, release bounds, disabled/forced-private zero-traffic modes, protocol fallback, diagnostics gRPC/JSON and CLI output, under `CGO_ENABLED=0` and `-race`.

### Milestone 16.1 (Core Repo): Port-Mapping Reachability Self-Test
* **Goal:** Answer "is my mapped port actually reachable from the internet?" with an active, bounded probe instead of inferring it from gateway state alone, so a `port_mapping.state=error` has a next step.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/network/` (`reachability_probe.go`, pure model), `internal/reach/` (new: authenticated peer-assisted probe protocol, prober and requester coordinator), `internal/data/` (public BT TCP accept trace), `internal/diag/`, `internal/api/grpc_server.go`, `pkg/node/`, `cmd/peerpolis-cli`.
* **Deliverables:** `RunPortReachabilityTest` RPC returning `open | closed | cgnat | timeout | no_peer | cooldown | disabled | no_mapping | unsupported` plus deterministic per-transport rows (transport, purpose, internal/external port, external IP, per-target state, evidence kind, latency, mapping state, category-only error) and a 300 s evidence TTL. The probe **reuses the supervisor's existing active mapping and never creates, renews, deletes or otherwise mutates a mapping** (zero gateway traffic); it asks one already-connected `DeviceCertificate`-authenticated PeerPolis peer over `/peerpolis/reach/1.0.0` to dial the exact mapped external endpoints from a fresh listener-less probe host (libp2p TCP, libp2p QUIC/UDP, and a plain TCP connect for the public BT TCP port), and only reports `open` after locally corroborating the inbound libp2p connection from the ephemeral probe peer on the mapped internal port, or the public BT TCP accept matching the prober's reported source port. The prober only ever dials the requester's own observed public IPv4 address, on at most four ports, with no payload, no relay, per-peer/global rate limits and an audit log of the requester peer ID. A 60 s cooldown and 15 s hard timeout bound it; it never runs when NAT is disabled or reachability is forced private; it never contacts a third-party echo/port-check service or hardcoded domain; public BT TCP evidence deliberately does not perform a BitTorrent handshake (no info hash is sent). Diagnostics gain additive `last_reachability_test` (field 29) and `reachability_test_supported` (field 30) plus bounded Prometheus families; CLI gains `peerpolis-cli diag test-reachability`.
* **Verification:** hermetic tests with a fake gateway, two in-process libp2p hosts and a fake public BT accept trace covering open/closed/identity-mismatch/timeout/cgnat/disabled/no-peer/cooldown/no-mapping, zero mapping mutations, abuse rejections (foreign target IP, relay, port bounds, rate limit, replay), stale evidence and the wrapped public-BT-listener regression; `make verify` passes.

### Milestone 17 (Core Repo): Connection & Tracker Diagnostics Telemetry
* **Goal:** Make the daemon disclose who is connected, in which direction, over which transport, and what trackers are doing, so clients can render actionable network diagnostics without exposing secrets.
* **Packages:** `proto/peerpolis/v1/api.proto` (new `PeerConnectionInfo`, `TrackerStatusInfo`, extended `GetDiagnosticsResponse`), `internal/control/` (connection snapshot), `internal/data/` (tracker status for external swarms), `internal/diag/`, `internal/api/grpc_server.go`.
* **Deliverables:**
  * **Connection Inventory:** per-peer entry with short peer ID, direction (`inbound`/`outbound`), transport (TCP/QUIC), relay vs direct, opened/last-activity timestamps, active streams/protocols, and bytes transferred; bounded and paginated.
  * **Direction & Protocol Counters:** inbound and outbound totals split by libp2p protocol and data-plane plane (private/public), plus counts of peers discovered via PrivatePEX, DHT, and mDNS.
  * **Tracker Telemetry:** for external public swarms, sanitized tracker host/state, last announce result or categorized error, next announce estimate, and peer/seeder counts; full URLs and passkeys are never returned or logged.
  * **Limits:** cap entries and payload sizes, deduplicate, and make output deterministic for tests.
* **Verification:** Hermetic tests using fake libp2p connections and tracker fixtures covering direction classification, protocol counts, sanitization, pagination/limits, and empty states, under `CGO_ENABLED=0` and `-race`.

`anacrolix/torrent` v1.63.0 does not expose announce scheduling or scrape results, so `next_announce_estimate` is `0` (unknown) and `last_error` is limited to transport/dial-layer failures recorded through the public client's `TrackerDialContext`; no synthetic announce, scrape, or DNS probe is ever emitted.

### Milestone 17.1 (Core Repo): UDP Tracker Announce/Scrape Telemetry (Upstream-Blocked)
* **Goal:** Close the M17 tracker gap for announce scheduling and scrape results once the torrent library exposes them.
* **Status:** **blocked upstream** — `anacrolix/torrent` v1.63.0 exposes neither announce scheduling nor scrape results, so no work is scheduled; this entry records the contract for when that changes.
* **Deliverable (when unblocked):** per-tracker `last_announce_at`, `next_announce_at`, announce outcome, and scrape peer/seeder counts, with the same sanitization, caps, and determinism as M17.
* **Verification:** hermetic fixtures; M17 bounds unchanged.

### Milestone 18 (Core Repo): Debrid Source Peer — Owner-Account Source Role
* **Goal:** Implement an optional "Debrid source peer" role in which a peer whose client holds a provider key materialises a requested torrent on its **own** device with its **own** account, verifies it against BEP 52 hashes, and seeds it on the normal public BitTorrent plane; requesting peers ask by `info_hash` and consume the content through the existing external-public-stream path. The account is never shared: no credential, signed URL, tracker, group identifier or `GroupSecret` crosses peers.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/source/` (new), `internal/data/` (source cache retention), `internal/config/`, `internal/api/`, `pkg/node/`, `docs/debrid-gateway/`.
* **Deliverables:**
  * **Control protocol:** authenticated `/peerpolis/debrid/1.0.0` uvarint-framed JSON control stream with `Hello`/`HelloAck` (`DeviceCertificate` verification against the libp2p peer key, 10-minute timestamp skew), `SourceRequest` (hash + file index + optional hash-verified metainfo; no URL/header/tracker/magnet/group fields), `SourceAccepted`/`SourceRejected`, `SourceStatus` (queued/fetching/verified/expired/failed/cancelled), and `CancelSource` (its fill-cancellation semantics are completed by Milestone 18.1); category-only errors never disclose provider identity, URLs, account data, or response bodies.
  * **Owner-side coordinator:** per-source policy (`open` or `allowlist` by `UserID`), bounded queue, one deduplicated fill per `(info_hash, file_index)`, concurrency cap, per-requester/minute/day quotas, UTC-day provider budget (`daily_budget_bytes`, `daily_max_fills`), fill timeout, and verified-cache retention. A fill is dispatched to the owner's local client via `WatchDebridSourceFills`; the client keeps the provider key, mints the link for its own account, and calls the existing `OpenDebridPublicStream`; the coordinator observes the transfer tracker and retains the verified stream for the configured retention window.
  * **Requester-side API:** `RequestDebridSource` dials a source peer and tracks status; `GetDebridSourceStatus` returns state, verified bytes, public-BT swarm hints for magnet `x.pe`, and a category-only error; `GetDebridSourceInfo` exposes owner counters. The data plane is unchanged: the requester joins the public swarm and verifies pieces with BitTorrent, and both daemons keep `publicClient` `NoUpload=false`.
  * **Configuration:** `[source] enabled` (default `false`), `policy`, `allowlist`, `max_file_bytes`, `max_concurrent_fills`, `queue_size`, `requests_per_minute`, `max_requests_per_day`, `daily_budget_bytes`, `daily_max_fills`, `retention_seconds`, `max_cache_bytes`, `fill_timeout_seconds`; zero values normalize to conservative defaults. Provider/key opt-in remains in the client, per provider/key.
  * **Retention:** verified source caches are marked and excluded from idle stream-cache eviction until the retention deadline or budget pressure, while remaining owner-local (`stream_cache`) and never entering `group_pool` or the collective pool.
  * **Policy exclusions:** remote search is rejected; a direct relayed byte-stream variant is deferred; account/key/signed-URL sharing is not implemented.
* **Verification:** Hermetic tests under `CGO_ENABLED=0` and `-race`: hash/metainfo validation, frame caps, certificate and timestamp rejection, allowlist/open policy, per-requester quotas, bounded queue/dedupe, fill dispatch, verified-transfer state transitions, budget counters, retention keep/release/expiry, category-only error mapping, config defaults/TOML, and gRPC handler preconditions; the full repository suite and `make verify` must pass. Documentation in `docs/debrid-gateway/` records the approved model, the residual provider-terms risk, deployment constraints (home device, not VPS/cloud), and the deferred relay.

### Milestone 18.1 (Core Repo): Debrid Source Completion — Dead-Torrent Fills & Request Lifecycle
* **Goal:** Complete the Core M18 Debrid source contract in the two places where it could not honestly deliver its promise: resolve the requested file inside the owner daemon so a fill can be minted without public-swarm metadata, and give the requester a real cancel plus a durable request/fill list. No provider key, link, account data, tracker, group id or `GroupSecret` crosses a peer or reaches the daemon; no remote search; no new dependency.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/source/`, `internal/data/` (metainfo seam only), `internal/storage/` (migration `009`), `internal/api/`, `internal/config/`, `pkg/node/`, `cmd/peerpolis-cli`, `docs/debrid-gateway/`.
* **Deliverables:**
  * **Daemon-side file resolution:** `DebridSourceFillEvent` gains `file_path`, `file_size`, `mime_type`, `metadata_source` (`REQUEST`/`MANIFEST_CACHE`/`NONE`) and a bounded `files[]` summary, resolved from hash-verified metainfo the daemon already holds (requester-supplied or manifests cache); `InspectExternalTorrentRequest` accepts an optional hash-verified `metainfo` blob (2 MiB cap) and write-through caches only verified bytes, so the unchanged `OpenDebridPublicStream` can verify and seed a metadata-dead torrent offline.
  * **Honest verification:** `VERIFIED` is emitted only after `TRANSFER_STATE_SEEDING`; a completed-but-unverified ingest terminates as `FAILED`/`UNVERIFIED`; a fill with no resolvable metainfo is refused with `METAINFO_UNAVAILABLE` before any provider call. Provider-reported hashes are never treated as verification.
  * **Metainfo trust boundary:** 2 MiB cap, v1/v2 infohash recomputation, piece-length/file-count bounds, BEP 52 piece-layer consistency, display-only paths (no traversal, no filesystem joins), and no persistence before verification.
  * **Cancellation:** the requester sends the M18 `CancelSource` frame; the owner cancels a fill only when no requester remains and the fill is not retained, stops daemon-side provider bandwidth through the existing `CloseTransfer` path, and reports the truthful outcome (`STOPPED`, `CONTINUES_RETENTION`, or `ALREADY_TERMINAL`); a retained `VERIFIED` fill continues seeding under the owner's retention policy. Capability negotiation is additive (`capabilities` in `hello`/`hello_ack`); wire version stays `1`.
  * **Local API:** `CancelDebridSource(request_id, role?)` with role inference, idempotency and explicit `provider_spend_stopped` / `provider_spend_already_committed` / `owner_fill_may_continue` / `retention_continues`; `ListDebridSourceRequests(role, states, since, limit, page_token)` with deterministic keyset pagination, bounded history and requester identity exposed only on owner rows.
  * **Persistence:** migration `009_debrid_source_requests.sql` (role-discriminated rows, one-active-owner-fill partial unique index, retention/verification fields); on restart every non-terminal row becomes `FAILED`/`INTERRUPTED`, retention markers are released, and nothing resumes or silently spends provider quota.
  * **CLI and docs:** `peerpolis-cli source info|status|requests|cancel|request`; `docs/debrid-gateway/README.md` corrected and extended; no client-repository change in this milestone.
* **Verification:** Hermetic tests under `CGO_ENABLED=0` and `-race` proving: fill-event path resolution from request metainfo and manifests cache; metainfo size/hash/piece-layer/path-traversal rejection with no unverified persistence; offline ingest after inspect-with-metainfo; `VERIFIED` only on seeding; the six cancellation rows including idempotency, dedupe and expiry races; budget charged on cancelled/failed/timeout fills and never decremented; restart marks in-flight rows `INTERRUPTED` without spending; list ordering/pagination/privacy; and one test per adversarial row. `make verify`, `make proto-check` and `make version-check` pass.

### Milestone 18.2 (Core Repo): Debrid Source Seeding State & Configuration RPC
* **Goal:** Close the two remaining Debrid-source usability gaps that do not require new network discovery: let requesters observe that a verified fill is actively seeding (and keep receiving that state), and expose the local `[source]` policy/limits over the local gRPC API so clients can configure them without hand-editing TOML.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/source/`, `internal/config/`, `internal/api/`, `pkg/node/`, `docs/debrid-gateway/`.
* **Deliverables:**
  * **Seeding state (G7):** the owner advertises the additive wire capability `seeding_state_v1`. For requesters that advertise it, a retained `VERIFIED` fill is reported as `SEEDING` (verified and seeding) instead of `VERIFIED`; legacy requesters keep receiving `VERIFIED` so their existing client behaviour is unchanged. The retention sweep re-pushes the state each minute as a post-verification heartbeat, and a requester that re-attaches to a retained fill receives the same capability-appropriate state immediately.
  * **Configuration API (G1):** `GetDebridSourceConfig` returns the effective **running** `[source]` configuration plus the config path; `SetDebridSourceConfig` validates and normalizes the requested policy/limits, patches only the `[source]` table of the daemon TOML file atomically (comments, key order and all other tables preserved), and returns the normalized configuration with `restart_required=true` and a restart warning. The role reads its policy at daemon start, so no live reconfiguration is claimed.
  * **Fields:** `enabled`, `policy`, `allowlist`, `max_file_bytes`, `max_concurrent_fills`, `queue_size`, `requests_per_minute`, `max_requests_per_day`, `daily_budget_bytes`, `daily_max_fills`, `retention_seconds`, `max_cache_bytes`, `fill_timeout_seconds`, `verification_grace_seconds`, `history_retention_seconds`, `history_max_entries`.
  * **Safety:** the config write is local-only, atomic and comment-preserving; no provider/account data is involved; `Set` never silently applies a running policy change.
* **Verification:** Hermetic tests prove capability-gated `SEEDING` versus legacy `VERIFIED`, retained-fill heartbeat behaviour, `[source]` TOML patching that preserves comments/other tables and appends a missing table, config validation/rejection, the get/set gRPC contract (`restart_required`, warnings, config path required), and unchanged M18/M18.1 suites. `make verify`, `make proto-check` and `make version-check` pass.

### Milestone 18.3 (Core Repo): Signed Source-Peer Discovery (Global Opt-In + Grants)
* **Goal:** Let requesters find source peers without out-of-band guessing, using only signed, short-lived, capability-only advertisements. This milestone implements the two scopes that do not require new group-topic plumbing: **global opt-in discovery** and **out-of-band signed grants**. Group-scoped discovery (topic derived from `GroupSecret`) is explicitly deferred to M18.4 because it needs per-group topic derivation and consent wiring; faking it on the public topic would leak group membership.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/source/` (new `discovery.go`), `internal/crypto/` (domain-separated device signing), `internal/config/` (`[source] discover_global`/`advertise_global`), `internal/api/`, `pkg/node/`, `docs/debrid-gateway/`.
* **Deliverables:**
  * **Signed advertisement:** `DebridSourceAdvertisement` with version, peer ID, UserID, bounded public addresses, capability flags only (`source_requests`), scope, issued/expires timestamps, embedded `DeviceCertificate` and an Ed25519 signature over a deterministic protobuf payload with a `peerpolis/source-ad/v1` domain separator. Verification binds the certificate to the libp2p peer ID, derives the UserID from the certificate, rejects stale/oversized/tampered advertisements, and never carries provider/account/budget/policy data.
  * **Global opt-in discovery:** an opt-in `/peerpolis/source-ad/1.0.0` GossipSub topic. Both directions default **off**; subscribing reveals the IP to other participants and advertising additionally publishes the peer as a source peer, both stated in consent warnings. Advertisements are published every two minutes with a 15-minute maximum TTL; receive path is bounded (16 KiB messages, 256 cached peers, per-peer rate limit) and the list exposes only verified, unexpired entries.
  * **Signed grants:** `CreateSourcePeerGrant` returns a base64 out-of-band grant (signed direct advertisement, default 7 days, max 30 days); `ImportSourcePeerGrant` verifies signature/expiry/peer binding and adds the peer to the verified discovered list. Grants never touch GossipSub and are excluded from the default list unless `include_grants` is requested.
  * **RPC/config:** `Get/SetDebridSourceDiscoveryConfig` (live flags + warnings, persisted to `[source]` TOML when a config path is available), `ListDiscoveredSourcePeers`, `Create/ImportSourcePeerGrant`; `Get/SetDebridSourceConfig` gains the two discovery booleans.
  * **No auto-request:** discovery only lists verified peers; requesting content remains an explicit user action, and existing allowlist/budget/dial authorization is unchanged.
* **Verification:** Hermetic tests cover domain-separated signing round-trips and cross-domain/tamper rejection, grant round-trip + tamper rejection + grant filtering, disabled-by-default behaviour, and end-to-end global advertisement propagation between two connected libp2p hosts (shortened publish interval in tests). `make verify`, `make proto-check` and `make version-check` pass.

### Milestone 18.4 (Core Repo): Group-Scoped Signed Source-Peer Discovery
* **Goal:** Complete the discovery model with the privacy-preserving group scope: advertisements travel over a GossipSub topic derived from the group's active `GroupSecret`, so only current members can derive the topic, publish, or subscribe. No group ID is exposed on a public topic.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/source/` (multi-channel discovery), `internal/control/` (`SourceDiscoveryTopic` HMAC derivation), `internal/config/` (`discovery_groups`/`advertise_groups`), `internal/api/`, `pkg/node/`, `docs/debrid-gateway/`.
* **Deliverables:**
  * **Topic derivation:** `GroupManager.SourceDiscoveryTopic(groupID)` requires a joined group with a stored `GroupSecret`, derives `HMAC-SHA256(GroupSecret, "peerpolis/source-ad/v1|groupID")`, and expands it into `/peerpolis/source-ad/1.0.0/group/<hex>`; public-tier groups (no secret) and unjoined groups yield no topic.
  * **Multi-scope discovery:** the discovery manager now runs independent channels (global, per-group), each with its own subscription and advertisement flag. Group advertisements carry `scope=GROUP` and `group_id`; a topic only accepts its own scope/group, and the verified list exposes `group_id`.
  * **Config:** `[source] discovery_groups` and `[source] advertise_groups` (default empty, deduplicated, capped at 32) plus matching fields on the discovery config RPCs; preferences apply live and persist through the atomic `[source]` TOML patch.
  * **Consent/safety:** joining a group topic requires membership and key material; advertisements remain signed, short-lived, capability-only, bounded and rate-limited. Discovery still never requests content, and allowlist/budget/dial authorization is unchanged.
* **Verification:** Hermetic tests prove group-scoped advertisements propagate only between two nodes given the same derived topic, that no discovery occurs without a group-topic provider, and that the existing global/grant flows and config patch continue to pass. `make verify`, `make proto-check` and `make version-check` pass.

### Milestone 18.4.1 (Core Repo): Discovery Config Writes Only Discovery Keys
* **Goal:** Make `SetDebridSourceDiscoveryConfig` patch only the discovery keys of the `[source]` table instead of rewriting it from the running config, so a pending `config.set` (restart required) is never reverted by a later discovery save.
* **Packages:** `internal/config/`, `internal/source/`, `internal/api/grpc_server.go`, tests.
* **Deliverables:** key-scoped TOML patch preserving comments and unrelated fields; regression test proving a pending config change survives a discovery save; client-visible behavior unchanged.
* **Verification:** hermetic config tests (pending change + discovery save), `CGO_ENABLED=0` build, `make verify`.

### Milestone 18.4.2 (Core Repo): Per-Group Discovery Channel State
* **Goal:** Expose per-group discovery channel state (derived topic, joined/not joined, last publish) so clients can distinguish "eligible but inactive" from "active" instead of silently skipping groups without a topic runtime.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/source/`, `internal/control/`, `internal/api/grpc_server.go`, `cmd/peerpolis-cli`, tests.
* **Deliverables:** additive fields on the discovery config/status response with deterministic ordering; no secret or group-name leakage beyond what the local client already knows; CLI/diagnostics exposure.
* **Verification:** hermetic tests for active/inactive/not-joined states, `-race`, `make verify`.

### Milestone 18.4.3 (Core Repo): Zero Timestamp for Never-Published Discovery Channels
* **Goal:** Emit `last_publish_ms = 0` instead of Go's zero-time negative millisecond value (`time.Time{}.UnixMilli() == -62135596800000`) for per-group discovery channels that have never published.
* **Packages:** `internal/api/debrid_source_discovery.go`, `internal/api/`, `internal/source/`, `cmd/peerpolis-cli/`, tests.
* **Deliverables:** `groupChannelsToProto` sets `LastPublishMs = 0` whenever `ch.LastPublish.IsZero()` or `ch.LastPublish.UnixMilli() <= 0`, preserving positive Unix-ms timestamps for published channels without changing `proto/peerpolis/v1/`.
* **Verification:** unit test (`TestGroupChannelsToProto`), gRPC `Get/SetDebridSourceDiscoveryConfig` test, `internal/source` publish-state test, `peerpolis-cli source discovery` test, `make proto-check`, `make verify`.

### Milestone 18.5 (Core Repo): Direct Relay Variant Evaluation (Conditional)
* **Goal:** Decide whether a direct relayed byte stream (no public-swarm exposure of the requester's IP or info hash) is worth building; **triggered only if** the public-swarm exposure of the landed M18 model is judged unacceptable.
* **Deliverables (design only):** an evaluation reusing the M18.4 signed discovery/grant surfaces, covering relay bandwidth accounting, reciprocity exemption, abuse limits, cost, and privacy delta, ending in a go/no-go recommendation.
* **Verification:** design review against the no-leech, isolation, and secret-hygiene invariants; no production code lands.

### Milestone 19 (Core Repo): Unified Content Library, In-Place Seeding & Storage Deduplication
* **Goal:** One daemon-owned library root holds every media byte exactly once — deliberate downloads, album auto-cache, prefetch, Debrid fills, and proactive pool seeding — laid out in a stable, human-readable `Artist/Album/Track` hierarchy, seeded in place, and deduplicated by content identity so re-pinning, cross-release album caching, and group seeding never create a second copy. Moves and renames by the user *inside* the root are recoverable instead of losing the share.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/library/` (new: `layout.go`, `naming.go`, `identity.go`, `store.go`, `service.go`, `stage.go`, `scan.go`, `sidecar.go`, `import_legacy.go`, `consolidate.go`), `internal/data/` (`library.go`, `swarm_engine.go` resolver hooks), `internal/contract/engine.go` (reference leases), `internal/storage/` (`008_unified_library.sql`, `gc.go`, layout marker), `internal/api/grpc_server.go`, `cmd/peerpolis-cli`, `pkg/node/`, `internal/config/`.
* **Deliverables:**
  * **Library root & layout:** `<data_dir>/library` (override `[storage] library_dir`, restart-only, validated, carrying the `.peerpolis-storage` ownership marker), `_staging/<transfer_id>/` for partials, `Artist/Album [Year]/NN - Title.<ext>`, a `.peerpolis-album.json` sidecar per album directory (album identity, per-file content ids, origin, pin summary), `Various Artists` for compilations, disc prefixes for multi-disc releases, and torrent-tree preservation (`Artist/<torrent name>/…` or `_Other/<torrent name>/…`) when a release is not album-shaped.
  * **Content identity & dedupe:** `content_id = sha256(file bytes)` is the universal identity; `pieces_root` is stored and uniquely indexed when known. A resolve that matches **either** key returns the existing item instead of writing a copy. `library_items`, `library_refs`, and `library_pins` (`deliberate|auto_cache|prefetch|pool_seed`) govern retention; physical deletion happens only at zero references.
  * **In-place seeding (reference leases):** `storage_leases` gains `mode` (`copy|reference`) and `content_id`; a reference lease seeds the library file directly through `RegisterReadOnlySource`, so the collective pool never duplicates content the peer already holds. Pool-owned copies remain only for content absent from the library.
  * **Streaming promotion:** external, Debrid, and isolated streaming write into `_staging/`; on hash-verified completion the file is atomically promoted to its canonical library path (deferred until open readers close where the platform forbids rename-with-open), and TTL eviction applies only to staging.
  * **Move tolerance:** `ScanLibraryRoot` walks the root, re-attaches moved/renamed files by sidecar plus content hash, marks unrecoverable items `missing` without deleting pins, and never re-downloads a file that still exists elsewhere in the root.
  * **RPC surface:** `GetLibraryConfig`/`SetLibraryConfig`, `PinLibraryItems`, `UnpinLibraryItems`, `ListLibraryPins`, `ResolveLibraryPath`, `ScanLibraryRoot`, `GetLibraryStats`, `ImportLibraryLegacy`, `ConsolidateLibrary`, `VerifyLibraryRefs`; CLI `library scan|relocate|stats|pins|consolidate|verify-refs|import-legacy`.
  * **One-time consolidation:** `library importLegacy` ingests the client's flat offline files (the daemon hashes each file locally), and pool leases whose content matches a library item are rewritten to reference leases before the duplicate is removed (dry-run first, refcount-guarded, never touching `share_mounts`).
* **Verification:** Hermetic tests under `CGO_ENABLED=0` and `-race` proving: exactly one physical file after pin → auto-cache → Debrid fill → group pool seeding of the same content; a reference lease seeds a library path without copying and a second node downloads from it; re-pinning after deletion does not resurrect duplicates; a file moved within the root is re-attached by `ScanLibraryRoot`; legacy flat-offline import is idempotent; staging promotion and TTL never touch canonical items; GC deletes only zero-reference items. `make verify` passes.

### Milestone 19.1 (Core Repo): Verified-Fill Auto-Promotion & Reference-Lease Multi-Node Proof
* **Goal:** Stop leaving verified external/Debrid fills in TTL staging: promote them into the library automatically, and prove a second node can download from a reference lease seeded out of the library.
* **Packages:** `internal/library/`, `internal/data/{debrid_ingest,external_public,transfer_close}.go` plus `internal/data/fill_promotion.go` (new), `internal/source/`, `internal/config/`, `proto/peerpolis/v1/api.proto`, `internal/api/`, `pkg/node/`, `cmd/peerpolis-cli`, tests.
* **Deliverables:** `[library]` auto-promotion policy (origins, per-file/per-release/total caps, free-disk guard, pin kind `auto_cache`, conservative zero-value defaults); verified-only promotion after hash verification through `StageReserve` + a hard-link bridge + `IngestStaged`, so the live staging path is never moved and exactly one physical file remains; per-transfer promotion claims serialize promotion against `CleanStreamCache`/teardown; promoted items are exempt from staging TTL by construction; pre-flight dedupe by BEP 52 `pieces_root` before any provider/transfer work while the daemon already holds hash-verified metainfo, plus owner-side fill dedupe that never charges provider quota for library-held content; additive `served_from_library`/`library_content_id`/`library_path` fields on the external/Debrid open responses; running `[library]` policy reported by `GetLibraryConfig`; a hermetic multi-node test where A imports verified bytes into its library, B publishes the manifest, A records a reference lease and seeds the canonical file in place, and B downloads and verifies the content while A keeps exactly one copy and keeps serving a second download.
* **Verification:** one-copy, inode/link-count and idempotency tests; TTL exemption; verified-only refusal; pre-flight and owner-fill dedupe with zero provider requests; GC/refcount protection; `-race` multi-node reference-lease transfer with continued seeding; `make verify`, `make proto-check` and `make version-check` pass.

### Milestone 19.2 (Core Repo): Fill Promotion on Real Platforms & Cross-Filesystem Caches
* **Goal:** Validate fill promotion on real Windows hardware/CI (hardlink/rename with an open file) and with `[storage] cache_dir` on another filesystem (deferred-copy fallback at teardown), today covered only by injectable seams in Linux tests.
* **Packages:** `internal/library/`, `internal/storage/`, CI workflows, tests.
* **Deliverables:** explicit cross-device fallback path with crash safety; Windows open-file rename strategy; CI coverage or documented manual validation; no second copy left behind.
* **Verification:** platform-specific tests plus the existing hermetic suite; `make verify`.

### Milestone 19.3 (Core Repo): Library Config for the Auto-Promotion Policy
* **Goal:** Expose `SetLibraryConfig` for the auto-promotion policy (TOML patch preserving comments) and unify the `auto_cache` total budget between the library and the archive into one library-owned limit.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/library/`, `internal/config/`, `internal/archive/`, `internal/api/grpc_server.go`, tests.
* **Deliverables:** additive RPC/config fields, normalization rules, single budget authority, validation errors, client-visible effective policy.
* **Verification:** config round-trip tests, budget unification tests, `make verify`.

### Milestone 19.4 (Core Repo): Promotion Counters & Diagnostics
* **Goal:** Record promotion counters (promoted items, bytes, skips by reason, dedupe hits) in metrics/diagnostics and surface the effective policy in Settings.
* **Packages:** `internal/library/`, `internal/diag/`, `internal/api/`, `cmd/peerpolis-cli`, client Settings (UI M32 or later).
* **Deliverables:** bounded-label Prometheus metrics, diagnostics fields, CLI output, deterministic ordering; no per-item labels.
* **Verification:** metrics/diagnostics tests, `make verify`.

### Milestone 20 (Core Repo): External HTTP Source Engine & Archive.org Provider
* **Goal:** Make external HTTP content a first-class daemon capability and expose archive.org as its first provider: discovery/metadata, source planning (torrent vs HTTP per-file vs HTTP ZIP), hardened HTTP fetching/streaming, ZIP extraction, unified-library ingestion, durable jobs, archive-swarm seeding, and a loopback playback URL — all without moving archive network policy or data handling into UI clients.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/httpsource/` (new generic hardened HTTP data plane), `internal/archive/` (new provider/source plan/zip/jobs/store), `internal/library/` (`ingest.go`, `OriginArchiveOrg`), `internal/storage/` (`010_external_http_archive.sql`), `internal/api/` (`archive.go`, `http_stream.go`, `grpc_server.go`), `internal/config/` (`[archive]`, `[archive.http_policy]`, `storage.archive_cache_dir`), `pkg/node/`, `cmd/peerpolis-cli`.
* **Deliverables:**
  * **Generic HTTP source engine:** HTTPS-only hardened client (host allowlist/denylist with allowlist priority, wildcard public hosts, hard loopback/private/link-local/metadata SSRF floor, redirect revalidation, cross-origin header stripping, bounded concurrency/rate/timeouts, Range/resume with validators, size/hash caps, progress, cancellation) plus a lazy Range reader for loopback playback and archive boundary/webseed fills.
  * **Archive.org provider:** advanced-search/scrape discovery, `/metadata/<id>`, `_files.xml` checksums/btih, v1 archive torrent parsing, restricted/private/stream-only classification, per-file metadata and seedability mapping, and a source plan returning `torrent`, `http_file` and `http_zip` options with format/quality/size/boundary estimates, recommended/fallback, and truthful reasons. Core remains media-generic; audio presentation/mapping stays in clients.
  * **Transport policy:** torrent is the default when a valid archive torrent covers the selected files; HTTP per-file/ZIP is the fallback and can be user-selected. Torrent transport runs on `publicClient` with reciprocal upload permanently enabled and BEP 19 webseeds; the service falls back to HTTP when torrent transport is unavailable.
  * **ZIP ingestion:** uploader ZIPs and server-generated compress ZIPs are downloaded to library `_staging`, safely extracted (path/symlink/device rejection, entry/central-directory/ratio/size caps, CRC verification, media-only filter), imported file-by-file through the M19 library with `origin=archive_org`, source metadata, deliberate/auto_cache pin kinds, content dedupe and canonical paths readable by other local players. ZIP retention for seeding is a M20.1 concern.
  * **Durable jobs:** `archive_jobs`/`archive_job_files` (migration 010) with per-file state, restart-interrupted recovery, cancel/retry/remove, progress events and a `watch` stream; bounded concurrent jobs/downloads, auto-cache limits (owner-approved defaults: 100 GiB total, 10 GiB per album, prompt above 2 GiB) and multi-format selection.
  * **Library/provenance:** batch `IngestStaged` API promoting staged files with archive origin/source scope, pin retention and `origin_ref`; content identity/dedupe reused from M19; archive cache root is a managed/protected daemon path.
  * **RPC/CLI:** `SearchArchive`, `GetArchiveItem`, `PlanArchiveItem`, `OpenArchiveStream`, `StartArchiveDownload`, `GetArchiveJob`, `ListArchiveJobs`, `CancelArchiveJob`, `RetryArchiveJob`, `RemoveArchiveDownload`, `WatchArchiveJobs`, `GetArchiveConfig`, `SetArchiveConfig`; CLI `archive search|item|plan|download|jobs|job|cancel|retry|remove|config`. Loopback Range URLs are /stream/archive/<token>; no direct upstream URL is exposed to clients.
  * **Seeding scope:** M20 seeds files acquired through the torrent transport; matched HTTP/ZIP/extracted-file seeding (including `seed_http_matched=true`) is Milestone 20.1.
* **Verification:** Hermetic tests under `CGO_ENABLED=0` and `-race`: HTTP policy/SSRF/redirect/hash/resume/range, archive search/metadata/files.xml/torrent fixtures, source-plan quality/seedability/fallback, ZIP traversal/bomb/caps/CRC, durable job lifecycle/restart, library batch ingestion/dedupe/pins, archive service HTTP download→import, gRPC handlers and CLI build. No live archive.org calls. `make verify`, `make proto-check` and `make version-check` pass.

### Milestone 20.1 (Core Repo): Matched Archive Seeding from HTTP/ZIP/Extracted Files
* **Goal:** Extend Core M20 archive seeding beyond the torrent transport: files acquired through HTTP per-file, HTTP ZIP or ZIP extraction seed the archive swarm when they are byte-identical to entries in the item's `.torrent`, with `seed_http_matched=true` by default. This is the only technical way to seed archive bytes not downloaded by the torrent transport; files absent from the torrent remain library-only and are reported as not seedable.
* **Packages:** `internal/archive/` (seed mapping/service integration), `internal/data/` (`external_seed.go`: torrent-path materialization, public swarm verification/seeding), `internal/config/` (`seed_http_matched` default), `pkg/node/` (TorrentDownloader `SeedFiles` adapter), tests.
* **Deliverables:**
  * **Matched seed mapping:** after import, job files with a valid archive torrent file index, verified size/checksums and a canonical library path are mapped to torrent-relative paths. Only matched bytes are announced; files without a torrent entry, stale torrents, restricted/private files and hash/size mismatches report `seedable=false` with a reason.
  * **Archive seed cache:** canonical library files are hard-linked/copied into the external stream cache at their torrent paths; unheld torrent files receive sparse placeholders so the public swarm accepts the immutable archive file list. The daemon verifies local data (`VerifyDataContext`) and seeds reciprocally on `publicClient`; archive trackers are closed and no new infohash is created.
  * **HTTP/ZIP/extracted support:** `seed_http_matched` defaults to true; the archive job runs matched seeding after HTTP-file and ZIP-extraction imports, in addition to torrent-transport seeding. `seed=false` per download opts out; unmatched files stay library-only.
  * **Lifecycle:** seed state is reported per job/file (`seeding`, `not_seedable`, `disabled`, `failed`); removal/cancel stops the job and the external cache TTL/GC reclaims unheld seed data. The library remains read-only; no writes occur outside the managed archive/stream cache.
  * **No new swarm:** the daemon never registers a new torrent with the closed archive trackers, never mutates the archive infohash and does not publish extracted files to PeerPolis groups/channels (future milestone).
* **Verification:** Hermetic tests for torrent-path matching, hardlink/copy materialization, sparse placeholders, seed-state mapping, default-on/opt-out, unmatched-file reasons, and public swarm verification using synthetic archive fixtures. No live archive.org calls. `make verify`, `make proto-check` and `make version-check` pass.

### Milestone 20.2 (Core Repo): Durable Archive Seeds & Auto-Cache Capacity
* **Goal:** Make M20.1 matched seeding survive daemon restarts and enforce the owner-approved total auto-cache budget instead of only the per-album limit. This closes the two operational gaps left by M20/M20.1 without changing the RPC surface.
* **Packages:** `internal/storage/migrations/011_archive_seed_registry.sql`, `internal/archive/` (seed registry store, resume, auto-cache eviction), `pkg/node/`, tests.
* **Deliverables:**
  * **Durable seed registry:** `archive_seed_files` gains job/rel-path/mime/error columns and a provider-independent store API (`UpsertSeedFile`, `ListSeedFiles`, `SetSeedFileState`, `DeleteSeedFilesByContentIDs`). Successful matched seeds persist content id, archive identifier, infohash, file index, torrent path, offset/size, library rel path and checksums.
  * **Restart resume:** `Service.ResumeSeeds` groups persisted mappings by archive item/infohash, resolves library items by content id, verifies the item's torrent is still valid, re-materializes the external seed cache and re-opens the public swarm; missing/changed library content is marked failed instead of being silently re-announced. Node starts resume after the torrent adapter is attached.
  * **Cleanup:** `RemoveArchiveDownload` deletes seed registry rows for the removed content, so unpinned content is not re-seeded after restart.
  * **Total auto-cache budget:** `auto_cache_max_total_bytes` is enforced before an auto-cache job is created. Oldest `auto_cache` pins are evicted (unpinned; content deleted only when unreferenced) until the estimate fits, while active readers/paths are skipped; if no safe eviction is possible the job fails with `ResourceExhausted` instead of exceeding the owner limit.
  * **Diagnostics/testability:** seed rows expose state/error for resume; hermetic tests cover persistence/state transitions/cleanup and oldest-first auto-cache eviction with and without active candidates.
* **Verification:** `go test ./internal/archive ./internal/storage ./pkg/node` and full `make verify` pass under `CGO_ENABLED=0`/`-race`; no live archive.org calls.

### Milestone 20.3 (Core Repo): YouTube Music Source Engine
* **Goal:** Provide a core-side YouTube Music source engine so the client can order it like any other source and get the same download/ingest/pin/seed behavior. Extraction and downloading are hard and need continuous maintenance, so the engine wraps the maintained `github.com/lrstanley/go-ytdlp` library (MIT, yt-dlp CLI bindings) instead of hand-rolled extraction.
* **Packages:** `go.mod` (`go-ytdlp` pinned), `internal/youtubesource/`, `internal/api/`, `proto/peerpolis/v1/api.proto`, `internal/storage/migrations/` (job ledger), `pkg/node/`, tests.
* **Deliverables:**
  * **Binary lifecycle:** config path → `PATH` → optional checksum-verified managed install; capability probe (version/ready/missing) exposed to the client; explicit failure copy.
  * **Search:** per-track and per-album queries via `ytsearch`, with bounded extraction, title/artist/album/duration matching tolerances and stable candidate identity.
  * **Job ledger and pipeline:** queued/running/ready/error/canceled jobs with dedupe, bounded concurrency, timeout, cancellation, staging/atomic finalize and partial-file cleanup.
  * **Download:** allow-listed yt-dlp flags only (never `RunRaw` with untrusted input), audio format fallback, optional ffmpeg detection, no shell.
  * **Parity:** every download enters the existing library ingest, creates the same offline pin and participates in seeding/availability exactly like archive HTTP-origin content.
  * **RPCs:** additive probe/search/start/get/list/cancel messages with a precise error taxonomy; no queries, URLs or cookies in logs or diagnostics.
* **Verification:** hermetic fake `yt-dlp` executable tests (search parsing, matching, job lifecycle, cancel, ingest/pin/seed), `CGO_ENABLED=0` build, `-race` where applicable, full `make verify`; no live network.

### Milestone 21 (Core Repo): Audio Quality Metadata Telemetry
* **Goal:** Probe, persist, and expose audio encoding quality (`codec`, `bitrate_kbps`, `sample_rate_hz`, `bit_depth`, `channels`) cleanly across local library files, group swarm search hits, Internet Archive streams, and YouTube Music streams/candidates so clients can surface lossless/hi-res/lossy details truthfully.
* **Packages:** `proto/peerpolis/v1/api.proto`, `internal/indexer/media_tags.go`, `internal/storage/migrations/013_audio_quality.sql`, `internal/library/`, `internal/archive/`, `internal/youtubesource/`, `internal/api/`.
* **Deliverables:**
  * Pure-Go container header probing for FLAC (`STREAMINFO` rate/depth/channels), WAV/PCM (`fmt ` chunk), MP3 (`Xing`/`CBR`), Ogg Vorbis/Opus, and MP4/M4A (`alac`/`mp4a`), with graceful zero-value fallback for corrupt/unknown payloads.
  * Additive SQLite columns on `library_items` populated automatically on `Promote` and `ScanRoot`.
  * Additive proto fields on `SearchHit`, `LibraryItemInfo`, `OpenArchiveStreamResponse`, `YouTubeCandidate`, and `OpenYouTubeStreamResponse`.
* **Verification:** hermetic unit and gRPC tests across `internal/indexer`, `internal/library`, `internal/api`, `internal/archive`, and `internal/youtubesource`; `CGO_ENABLED=0` build, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 22 (Core Repo): YouTube Per-Track Album Download Selection
* **Goal:** Accept `StartYouTubeDownloadRequest` selections containing validated `track_video_ids` even when `album_id` is empty (such as per-track YouTube Music album fallbacks assembled without a structured YouTube playlist ID).
* **Packages:** `internal/youtubesource/`, `internal/api/`.
* **Deliverables:**
  * `youtubesource.Service.normalizeSelection` validates and deduplicates `TrackVideoIDs` via shared `normalizeTrackVideoIDs` and assigns a deterministic filesystem-safe `"tracks-<hash>"` target ID with `targetKind = "album"` when `AlbumID` is omitted.
  * Hermetic service and gRPC coverage in `internal/youtubesource/service_test.go` and `internal/api/m20_3_test.go`.
* **Verification:** `TestStartDownloadTrackVideoIDsWithoutAlbumID`, `TestM20_3APIYouTubeRPCsHTTPStreamAndDiagnostics`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 23 (Core Repo): Diff-Aware Verification & Proto Gate Precision
* **Goal:** Eliminate redundant `-race` runs on unaffected reverse-dependent packages, prevent transitive `TestImports` explosion, and ignore patch-level `protoc` banner comment drift when `.proto` contracts are unchanged.
* **Packages & Scripts:** `scripts/verify-smart.sh`, `scripts/verify-smart-test.sh`, `scripts/proto-gate.sh`.
* **Deliverables:**
  * Separate transitive library `Imports` closure from 1-hop `TestImports`/`XTestImports` edges in `verify-smart.sh`, and run `-race` on `DIRECT_PKGS` during local diff verification (`VERIFY_FULL_RACE=1` or `VERIFY_FULL=1` retains full `-race` sweep).
  * Ignore `// ... protoc v...` banner comment diffs in `proto-gate.sh` when `proto/peerpolis/v1` has no pending edits.
  * Updated unit coverage in `scripts/verify-smart-test.sh`.
* **Verification:** `make workflow-test`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 24 (Core Repo): YouTube Music Official Sourcing, Album Browse & Live/UGC Filtering
* **Goal:** Prioritize official YouTube Music Art Tracks (`MUSIC_VIDEO_TYPE_ATV` / `- Topic`) and official album releases (`MPREb_` / `OLAK5uy_`) over user-uploaded/live bootleg videos using a pure-Go InnerTube `WEB_REMIX` client with seamless `yt-dlp` fallback.
* **Proto & Schema:** `proto/peerpolis/v1/api.proto` (`YouTubeCandidate.video_type`, `official_album`; `SearchYouTubeRequest.include_unofficial`; `YouTubeConfig.prefer_official_music`, `reject_unofficial_live`, `use_youtube_music_api`) and SQLite migration `014_youtube_official.sql` adding `video_type` and `official_album` to `youtube_items`.
* **Packages:** `internal/youtubesource/`, `internal/api/`, `internal/config/`, `internal/storage/`.
* **Deliverables:**
  * `internal/youtubesource/innertube.go`: Pure-Go InnerTube `WEB_REMIX` `search` (Songs & Albums) and `browse` (`MPREb_` & `OLAK5uy_` official tracklists) with host/size hardening and automatic `yt-dlp` fallback.
  * `internal/youtubesource/match.go` & `search.go`: `ScoreCandidateWithConfig`, `VideoTypeATV`/`VideoTypeOMV`/`VideoTypeUGC` classification, studio-vs-live/derivative mismatch filtering, and UGC suppression when official tracks exist (`PreferOfficialMusic`, `!IncludeUnofficial`).
  * `internal/config/youtube.go` & `youtube_patch.go`: Configurable defaults (`prefer_official_music = true`, `reject_unofficial_live = true`, `use_youtube_music_api = true`).
  * Hermetic test coverage in `internal/youtubesource/innertube_test.go`, `internal/config/youtube_patch_test.go`, and `internal/api/m20_3_test.go`.
* **Verification:** Targeted `youtubesource`/`config`/`api` tests, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 25 (Core Repo): Diff-Aware Protobuf Verification Scope
* **Goal:** Eliminate redundant full `-race` sweeps on unaffected core packages when `proto/*` or `pkg/protocol/v1/*` changes.
* **Scripts:** `scripts/verify-smart.sh`, `scripts/verify-smart-test.sh`.
* **Deliverables:**
  * Route `proto/*` and `pkg/protocol/v1/*` changes into Go closure expansion via `pkg/protocol/v1` while excluding generated protobuf bindings from direct `-race` targets unless explicitly modified alongside Go packages.
  * Keep full `proto-gate`, `version-check`, full `go build`/`go vet`, and `CGO_ENABLED=0` affected consumer tests intact.
  * Added case #7 in `scripts/verify-smart-test.sh`.
* **Verification:** `make workflow-test`, `make version-check`, `make proto-check`, and `make verify` pass.

### Milestone 26 (Core Repo): YouTube Music Opus Default & Highest Bitrate/Sample-Rate Selection
* **Goal:** Default YouTube Music audio selection to `"opus"` (with `"m4a"` selectable via `YouTubeConfig.preferred_format` / `format_pref`), and always select the highest available audio bitrate (`abr`) and sample rate (`asr`) for downloaded and streamed files.
* **Packages:** `internal/config/`, `internal/youtubesource/`.
* **Deliverables:**
  * Updated `DefaultYouTubePreferredFormat = "opus"` in `internal/config/youtube.go` (preserving `"m4a"`, `"m4a_or_opus"`, `"bestaudio"` compatibility).
  * Passed explicit `FormatSort("abr,asr")` (`-S abr,asr`) in `downloadSingleTrack` (`internal/youtubesource/download.go`) and `resolveDirectStream` (`internal/youtubesource/stream.go`), expanded `formatSelectorFor` for `"m4a"` (`bestaudio[ext=m4a]/bestaudio[acodec^=mp4a]/bestaudio[acodec^=aac]/bestaudio`), enabled `ExtractAudio().AudioQuality("0")` for both `opus` and `m4a`, and extracted `codec`/`bitrate_kbps`/`sample_rate_hz`/`channels` onto `OpenStreamResult`.
  * Hermetic tests covering default `opus`, `-S abr,asr` + `--audio-quality 0` CLI flags for `opus` and `m4a`, and `(tier, abr, asr, channels)` fallback ranking (`internal/config/youtube_patch_test.go`, `internal/youtubesource/service_test.go`).
* **Verification:** `TestYouTubeConfigNormalizeAndValidate`, `TestFormatSelectorAndHighestQualityFlagsM26`, `TestSelectBestAudioFormatPrefersFormatThenBitrateThenSampleRateM26`, `TestM20_3APIYouTubeRPCsHTTPStreamAndDiagnostics`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 27 (Core Repo): Discography Large-Torrent Inspect & Selective External Swarm Isolation
* **Goal:** Enable complete audio listing of multi-album discography torrents without gRPC frame bloat or non-audio noise, and guarantee strict `PiecePriorityNone` piece isolation when streaming or caching only selected `file_index` entries.
* **Proto:** `proto/peerpolis/v1/api.proto` (`InspectExternalTorrentRequest.audio_only`, `InspectExternalTorrentResponse.total_file_count` / `audio_file_count`, `OpenExternalPublicStreamRequest.allowed_file_indices`).
* **Packages:** `internal/data/`, `internal/api/`.
* **Deliverables:**
  * Audio extension filtering preserving canonical zero-based torrent `file_index` values in `InspectExternalTorrent` (both live swarm inspect and verified-metainfo inspect), plus 16 MiB gRPC server message limits (`internal/api/grpc_server.go`).
  * `SwarmEngine` selective piece allowlist isolation (`recordSelectiveAllowlistLocked`, `enforceSelectiveSwarmPieceIsolation`, `computeSelectiveKeepPieces`) zeroing priorities outside allowed file spans on selective streams (`internal/data/external_public.go`).
  * Hermetic unit and gRPC integration coverage in `internal/data/m27_selective_test.go` and `internal/api/m27_selective_test.go`.
* **Verification:** `TestM27FilterInspectTorrentFilesAudioOnlyPreservesIndices`, `TestM27ComputeSelectiveKeepPiecesMasksUnselectedDiscographyAlbums`, `TestM27DiscographyAudioOnlyInspectAndSelectiveStreamGRPC`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 28 (Core Repo): Debrid Selective Ingest Invariant & Shared-Swarm File Lifecycle
* **Goal:** Prove and lock the invariant that a Debrid public stream fetches, verifies, promotes, and reports only the file named by `file_index`, and make the shared per-`info_hash` swarm safe when one file's stream is closed or evicted while sibling files of the same torrent are still verifying or seeding.
* **Proto:** none — `OpenDebridPublicStreamRequest` keeps fields `1..9` and field `10` stays free; an `allowed_file_indices` copy is rejected as accepted-but-unused, and `file_ids` has no core meaning (provider-scoped).
* **Packages:** `internal/data/`, `internal/api/` (tests only for the latter).
* **Deliverables:**
  * Per-file stream close/eviction detaches its `debridRegion` from the shared `debridSwarm` in the same critical section that removes the stream, clears completion for pieces the remaining regions no longer cover, and stops advertising bytes it cannot read (`internal/data/debrid_ingest.go`).
  * `debridBlockCache.WaitDone` reports closed caches instead of blocking forever; coverage-based verification treats lost coverage as "skip piece", never as stream failure (`internal/data/debrid_ingest.go`).
  * Stream-cache eviction of one file reclaims its per-file cache directory even when sibling streams keep the swarm alive (`dropDebridStream`, `CleanStreamCache`).
  * Hermetic selective-ingest regression coverage in `internal/data/m28_debrid_selective_test.go` and `internal/api/m28_debrid_selective_test.go`.
* **Verification:** `TestM28DebridSharedSwarmReopenFileAfterClose`, `TestM28DebridSharedSwarmMultiFileTeardown`, `TestM28DebridClosedFileStateCleared`, `TestM28DebridEvictedSiblingReclaimsItsCache`, `TestM28DebridOpenFetchesOnlySelectedFileBytes`, `TestM28DebridPromotionScopeExcludesUnselectedFiles`, `TestM28DebridSelectionNeverLogsSource`, `TestM28OpenDebridPublicStreamSelectionValidation`, `TestM28OpenDebridPublicStreamLegacyRequestUnchanged`, `TestM28OpenDebridPublicStreamReopenAfterCloseGRPC`, `TestM28DebridSelectiveKeepsPublicReciprocity`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 28.1 (Core Repo): Stream-Cache Accounting for the Debrid Spill File
* **Goal:** Make the `stream_cache` budget see the sparse `storage/stream_cache/debrid/<info_hash>/data.spill` file, which `CleanStreamCache` currently ignores because it only sums per-file directories, so large discographies neither depend on a sparse-capable filesystem nor surprise a backup that materializes the file.
* **Packages:** `internal/storage/` (cache accounting and GC), `internal/data/` (spill lifecycle), `internal/api/` (diagnostics), `cmd/peerpolis-cli/` (`diag`).
* **Deliverables:**
  * Spill accounting included in the cache-size/eviction math: count allocated blocks where the platform exposes them, with an explicit documented fallback to apparent size when it does not.
  * Active-stream protection preserved: a spill file belonging to a live `debridSwarm` is never reclaimed, and reclaiming a dead one is idempotent.
  * Diagnostics expose the spill contribution separately from per-file debrid cache bytes so the total is explainable.
  * No change to provider behaviour, to the per-file cache layout, or to the public reciprocity invariants.
* **Verification:** `TestM28_1CacheAccountingIncludesDebridSpill`, `TestM28_1SpillAllocatedVsApparentSize`, `TestM28_1SpillNeverEvictedWhileActive`, `TestM28_1CacheBudgetReclaimDropsSpill`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 28.2 (Core Repo): Deterministic Out-of-Range Debrid `file_index`
* **Goal:** When torrent metainfo is already cached, `OpenDebridPublicStream` must reject an out-of-range `file_index` synchronously instead of returning a transfer that later surfaces `TransferStatus ERROR`; a failed stream must also stop being resolvable by hash, so a reader opened afterwards fails fast rather than blocking on blocks a stopped pump will never produce.
* **Packages:** `internal/data/` (`debrid_ingest.go`), `internal/api/` (error mapping), tests.
* **Deliverables:**
  * Up-front `file_index` validation against the torrent file list whenever the metainfo is available before the stream is registered, with a stable `InvalidArgument`-class error.
  * Failed streams are removed from the by-hash/by-index lookup maps in the same critical section that marks them failed, so `lookupDebridStream*` never returns a dead stream.
  * A reader opened against a failed or closed stream returns the stable error instead of waiting on a pump that is no longer running.
  * No behaviour change for valid indices, no provider call added, and the one-stream-one-file invariant untouched.
* **Verification:** `TestM28_2OpenRejectsOutOfRangeWithCachedMetainfo`, `TestM28_2FailedStreamNotResolvedByHash`, `TestM28_2ReaderOnFailedStreamReturnsError`, `TestM28_2OutOfRangeIsSynchronousGRPC`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 28.3 (Core Repo): Concurrent Open Cap per Debrid Swarm
* **Goal:** Bound how many files of one `info_hash` may be opened concurrently on a shared `debridSwarm`, so a local client cannot turn a torrent with thousands of entries into thousands of streams, goroutines, regions and cache directories; the refusal must be a stable, actionable `ResourceExhausted`.
* **Packages:** `internal/data/` (`debrid_ingest.go`), `internal/api/` (error mapping), tests.
* **Deliverables:**
  * A per-swarm concurrent-open cap (documented default, bounded, and reconciled with the client's per-album download shape) counted at open and released on close, cancellation, eviction and daemon shutdown.
  * `ResourceExhausted` on cap, never a hang or a partial stream; the caller can retry after a close.
  * A diagnostic counter (open streams per swarm, refusals) exposed through existing transfer telemetry rather than a new subsystem.
  * The cap is per `info_hash`; other torrents and the external public path are unaffected.
* **Verification:** `TestM28_3ConcurrentOpenCapPerSwarm`, `TestM28_3CapReleasesOnCloseAndEviction`, `TestM28_3CapErrorIsResourceExhausted`, `TestM28_3CapDoesNotAffectOtherTorrents`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 29 (Core Repo): YouTube Music Session Diagnostics & Public Playlist Resolution
* **Goal:** Make YouTube failures explainable and recoverable — the current source has no session/cookie handling at all — and expose batch resolution of arbitrary public `PL…` playlists so a client can import one without scraping.
* **Packages:** `internal/youtubesource/` (`innertube.go`, `binary.go`, `service.go`, store), `internal/api/` (RPC handlers), `proto/peerpolis/v1/api.proto` (additive), `cmd/peerpolis-cli/`, `internal/config/` (`[youtube]`).
* **Deliverables:**
  * A session/credential verdict with stable categories (binary missing, network, consent/age wall, private/unavailable, expired session) surfaced by the existing probe path and a new read-only status RPC; the renewal path is documented and configured through `[youtube]` (credential material is never logged, never returned to clients and never persisted in group state).
  * Additive RPC(s) resolving one public `PL…` playlist id into ordered items (video id, title, channel/artist, duration) with an explicit cap and opaque pagination cursor; resolution has no download side effect and never enqueues jobs.
  * Matching items to catalog tracks stays out of this milestone (the client already owns matching); the core returns raw ordered items plus enough identity to match.
  * CLI coverage (`peerpolis-cli youtube session|playlist`), hermetic fakes only (no live network in tests).
  * Exact field names, caps and error codes are frozen by the milestone plan before implementation.
* **Verification:** `TestM29SessionVerdictMatrix`, `TestM29SessionSecretNeverLoggedOrReturned`, `TestM29PlaylistResolutionCapAndPagination`, `TestM29PlaylistResolutionHasNoDownloadSideEffect`, `TestM29PlaylistPrivateAndAgeWalledCategories`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 30 (Core Repo): Library/Staging Audit and Self-Heal
* **Split note:** this umbrella is delivered in two parts. **M30.1** covers staging/temporary-file audit, the `library audit` command and its diagnostics. **M30.2** covers library-item reattachment, dangling refs, the scheduled background audit and the additive diagnostics counters. The umbrella's goal stays as stated below.

### Milestone 30.1 (Core Repo): Staging & Temporary-File Audit
* **Goal:** Detect and (with `--fix`) reclaim the temporary and dead-owner files that accumulate in a long-running staging area — promotion, storage and metainfo temporaries plus Debrid spill directories with no live owner — without ever touching a file an active reader/swarm owns or anything under a `ShareMount`.
* **Packages:** `internal/storage/` (audit engine over `stream_cache/`, the library staging root and the manifests dir), `internal/api/` (additive `AuditLibrary` RPC), `proto/peerpolis/v1/api.proto` (additive), `cmd/peerpolis-cli/` (`library audit [--fix] [--json]`), `internal/diag/` (Prometheus gauges), tests.
* **Deliverables:**
  * An audit pass that reports orphaned `.tmp` files by owner class (promotion/storage/metainfo), Debrid spill directories whose swarm no longer owns a stream, and the bytes they occupy; a configurable grace period protects freshly created temporaries.
  * Dry-run is the default and the report is machine-readable (`--json`); `--fix` deletes only what the pass classified as orphaned, is idempotent, and returns the same counters on a second run with zero deletions.
  * Active-owner protection: directories in `ActiveStorageSnapshot` (stream caches, pool dirs, dedup roots) and `ShareMount` paths are never scanned destructively; a protected path can appear in the report but is never deleted.
  * Diagnostics: last audit timestamp, orphans found/reclaimed and bytes reclaimed exposed as Prometheus gauges (no proto field in this part).
* **Verification:** `TestM30AuditDetectsOrphanedTemporaries`, `TestM30AuditFixIsIdempotent`, `TestM30AuditNeverDeletesActiveStreams`, `TestM30AuditSkipsShareMounts`, `TestM30AuditDiagnosticsAndPrometheus`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 30.2 (Core Repo): Library Reattachment, Refs and Scheduled Audit
* **Goal:** Complete the umbrella: reattach library items whose bytes moved, repair dangling pins/refs, run a bounded background audit on `[library]` schedule, and expose the counters in `GetDiagnosticsResponse`.
* **Packages:** `internal/library/` (re-attach by content identity, reuse of `VerifyRefs`/`Consolidate`), `internal/storage/` (scheduler state), `internal/config/` (`[library].audit_interval`), `internal/api/` (additive diagnostics fields), `proto/peerpolis/v1/api.proto` (additive), tests.
* **Deliverables:** reattachment by content hash where the bytes exist and an honest report where they do not; dangling pin/ref repair reusing the existing verifier; a bounded, overlap-safe background audit driven by `[library]`; additive `GetDiagnosticsResponse` counters (`last_audit_at`, `last_audit_orphans`, `last_audit_reclaimed_bytes`).
* **Verification:** `TestM30AuditReattachesMovedItems`, `TestM30AuditRepairsDanglingRefs`, `TestM30ScheduledAuditIsBoundedAndOverlapSafe`, `TestM30AuditDiagnosticsCounters`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 30 (Old umbrella — superseded by 30.1/30.2)
* **Goal:** Detect and repair the drift that accumulates in a long-running library and staging area — orphaned temporary files, items whose bytes moved or disappeared, stale pins and refs — and make the result observable, without ever touching user-owned share mounts or files a reader is using.
* **Packages:** `internal/storage/` (`gc.go`, storage audit), `internal/library/` (scan/refs/pins), `internal/api/` (additive RPC fields), `cmd/peerpolis-cli/` (`library audit …`), `internal/config/` (`[library]` audit interval).
* **Deliverables:**
  * `peerpolis-cli library audit [--fix] [--json]` reporting orphaned `.tmp` files (promotion, storage, metainfo temporaries and dead Debrid spill directories), missing/moved library items, dangling pins/refs and DB-vs-disk disagreement, with a dry-run default.
  * A scheduled, bounded background audit driven by `[library]`, reusing `ConsolidateLibrary`/`VerifyLibraryRefs` building blocks instead of a parallel implementation, and never deleting anything an active reader/swarm owns or anything under a `ShareMount`.
  * Self-heal semantics are idempotent and conservative: repair by re-scan/reattach where the bytes exist, report (never guess) where they do not, and leave user-visible state truthful.
  * Metrics (`peerpolis_library_audit_*`) plus counters in `GetDiagnosticsResponse`, with tests proving read-only behaviour when `--fix` is not requested.
* **Verification:** `TestM30AuditDetectsOrphanedTemporaries`, `TestM30AuditFixIsIdempotent`, `TestM30AuditNeverDeletesActiveStreams`, `TestM30AuditSkipsShareMounts`, `TestM30AuditReattachesMovedItems`, `TestM30AuditDiagnosticsAndPrometheus`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, and `make verify` pass.

### Milestone 31 (Core Repo): Discography Archive (ZIP) Strategy — Design Only
* **Goal:** Decide how the daemon serves discographies that a provider distributes as one `.zip` (notably archive.org items), today a whole-archive download followed by extraction, by evaluating the real alternatives against measured bytes, time-to-first-track and availability: **(A)** download the ZIP and extract, **(B)** read the ZIP central directory over HTTP `Range` and fetch only the members the user needs, **(C)** use archive.org per-file metadata and fetch individual files directly, **(D)** a hybrid that prefers C, falls back to B and only then A. The doc must recommend one and freeze the implementation contract for **M31.1**.
* **Evidence base (read-only):** the landed archive provider and its planner (`internal/archive/`, `internal/httpsource/`, the `archive.*` RPCs), the `ZipCaps`/extraction limits, the existing per-file `Range`/resume path, and the seed-matched torrent transport. Reuse those surfaces; do not propose a second HTTP stack or a new dependency unless the doc justifies it against `CGO_ENABLED=0` and maintenance cost.
* **Deliverables (design only):**
  * A decision matrix covering at least: bytes transferred to play track 1 of N, bytes to fetch one track, latency on a cold/warm item, server `Range` support and ZIP64/deflate/encryption handling, resume and partial-ZIP behaviour, availability when the item has no per-file metadata, seeding/reciprocity consequences, and failure modes (truncated ZIP, member > cap, provider rate limits).
  * A measurement plan anchored on one real archive.org discography fixture (identify it, do not embed bytes) and the exact instrumentation already available (`archive` job counters, HTTP range counters), stating what is measured versus estimated.
  * A recommendation with rejected alternatives and the reason each was rejected; the frozen M31.1 contract (packages, caps, additive RPC/config if any, error vocabulary, migration stance) and the M31.1 verification test names.
* **Review gates:** no new third-party dependency without a written justification; no blind/unreadable storage; every fetched member passes the existing size/`ZipCaps`/checksum checks; `ShareMount` stays read-only; the strategy must not turn a discography into N public-swarm downloads without seeding.
* **Verification:** design review against the invariants above and the frozen decision table; **no production code lands**. The document is `CORE_M31_DISCOGRAPHY_ZIP_PLAN.md` (or equivalent) reviewed by the architect, and it must end with a go/no-go recommendation and the registered M31.1 scope.



### Milestone 31.1 (Core Repo): Ranged ZIP Member Fetch
* **Goal:** Implement the strategy chosen by the M31 design (`CORE_M31_DISCOGRAPHY_ZIP_PLAN.md`): for ZIP-only archive items, read the ZIP central directory over bounded HTTP `Range` requests and fetch only the selected members, so playing one track of a large discography no longer downloads the whole archive. Per-file metadata (`http_file`) keeps absolute priority; the whole-ZIP download remains the fallback when Range is unsupported, the directory is malformed/oversized, an entry is encrypted, the selection covers essentially the whole archive, or the ZIP has a single member. The M31 measurement (2026-12-10) recorded 5.04 % of the full ZIP for one track, 99.56 % for the whole album and 1.0013× for a single-member control, which is why B is restricted to strict subsets.
* **Packages:** `internal/httpsource/` (new windowed `io.ReaderAt` over Range with block cache and readahead), `internal/archive/` (`zip_range.go`, planner option, service execution), `internal/config/` (`[archive] zip_range_*` caps), `proto/peerpolis/v1/api.proto` (additive transport enum value only), tests.
* **Deliverables:**
  * `NewRangeReaderAt` with 64 KiB blocks, 8 MiB cache, 1 MiB readahead, mutex-serialised `ReadAt`, cancellation and counters; reuse of the existing validators/resume/`ErrRangeUnsupported`.
  * `OpenZipRange`/`Members`/`OpenMember` validating the existing `ZipCaps` (entries, member/total size, ratio, central-directory cap, depth), rejecting encrypted entries and unsupported methods, verifying CRC on full member reads; members stream into `_staging` and are ingested with `IngestStaged` (content dedupe unchanged).
  * A `TransportHTTPZipRange` plan option with truthful `Reason` (`range_supported`, `range_unsupported`, `central_dir_invalid`, `selection_covers_archive`) and recommendation order **C → B → A**; the M20.1 matched-HTTP seeding path is preserved per member.
  * Stable errors: `zip_range_unsupported`, `zip_range_central_dir_invalid`, `zip_range_too_large`, `zip_member_not_found`, `zip_member_encrypted`, `zip_member_unsupported_method`, `zip_member_checksum_mismatch`. No migration.
  * The M31 measurement gate: the M31.1 change description records central-directory bytes/requests, member bytes/requests, first-track latency and CRC result for one fixture, and must satisfy the design's acceptance bound (first-track bytes ≤ 60 % of the full ZIP for a ZIP ≥ 5× the track size).
* **Verification:** `TestM31ZipRangeReadsCentralDirectoryOnly`, `TestM31ZipRangeFetchesOnlySelectedMembers`, `TestM31ZipRangeFallsBackToFullZipWhenRangeUnsupported`, `TestM31ZipRangeRejectsEncryptedAndOversizedEntries`, `TestM31ZipRangeResumeAndCancellation`, `TestM31ZipRangeMatchedSeedingStillWorks`, `TestM31ZipRangePlanPrefersPerFileWhenAvailable`, the existing ZIP/plan/service suites, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.


### Milestone 32 (Core Repo): Swarm Peer Detail Telemetry
* **Goal:** Make the P2P transfer surface first-class in clients by exposing a read-only, per-swarm view of the peers a transfer is exchanging bytes with — address (sanitized like `PeerConnectionInfo`), client name when the remote announces it, progress percentage, download/upload rates, seed/leech role and relay flags — so a Transfers view can show what qBittorrent/Tixati show. Aggregates already exist (`SwarmBottleneckSummary`, `PeerConnectionInfo`); this milestone adds the per-swarm peer list. No controls (ban/kick/limit) in this milestone.
* **Packages:** `proto/peerpolis/v1/api.proto` (additive `ListSwarmPeers` + `SwarmPeerDetail`), `internal/data/` (peer stats from the torrent client, keyed by swarm), `internal/api/` (handler + gRPC mapping), `cmd/peerpolis-cli/` (`swarm peers`), tests.
* **Deliverables:**
  * Additive `ListSwarmPeersRequest{group_id, info_hash_v2_hex, limit}` → `SwarmPeerDetail{peer_id_short, addr_sanitized, client, progress_permille, download_rate_bps, upload_rate_bps, downloaded_bytes, uploaded_bytes, seeder, relayed, encrypted, connected_at}`; unknown swarms return an empty list, not an error.
  * Caps: default 100 peers, max 200; sorted by download rate then peer id for deterministic output; no remote IP beyond the sanitized address policy already used by `PeerConnectionInfo`.
  * The private/public client plane is reported per swarm and never merged; isolated swarms never appear in public results.
  * CLI `peerpolis-cli swarm peers <group> <info_hash>` with `--json`.
* **Verification:** `TestM32SwarmPeersDetailAndCaps`, `TestM32SwarmPeersEmptyForUnknownSwarm`, `TestM32SwarmPeersRespectsPlaneIsolation`, `TestM32SwarmPeersSortedAndRedacted`, `TestM32SwarmPeersGRPC`, CLI build; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.


### Milestone 33 (Core Repo): P2P Network Controls & Transfer Governance
* **Goal:** Give users the controls every mature BitTorrent client offers, without weakening the dual-plane isolation or reciprocity: per-transfer/per-peer speed limits, a wait queue when a swarm reaches the M28.3 open cap, seed ratio/time goals with pause-on-goal, SOCKS5/HTTP proxy for both client planes, an IP allow/deny filter, and a fail-closed kill switch.
* **Packages:** `internal/config/` (`[network]`, `[transfer]`), `internal/data/` (limiters, queue, proxy dialer, IP filter, kill-switch state), `internal/api/` + `proto/peerpolis/v1/api.proto` (additive effective-policy and counters), `cmd/peerpolis-cli/` (`network ...`), tests.
* **Deliverables:** per-transfer and per-peer limits that compose with the global caps/schedules (the stricter wins); a bounded FIFO wait queue for `ResourceExhausted` opens with fair wake-up and cancellation; seed goals (ratio and/or time) that pause a swarm without dropping it, reported truthfully; SOCKS5/HTTP proxy for trackers and peer TCP on both planes with credentials redacted (mainline DHT and uTP are UDP-only, cannot traverse a TCP tunnel, and are therefore disabled rather than leaked unproxied); IP filter (CIDR list) applied before dial/accept; kill switch that fails closed (no direct fallback) when the proxy is unavailable; diagnostics counters and CLI.
* **Non-goals:** no change to swarm visibility rules, no bypass of `allow_public_swarm_bridge`, no per-peer banning UI (private swarm auth stays authoritative). Per-transfer speed caps are enforced wherever the daemon owns the byte path; `anacrolix/torrent` v1.63.0 exposes only client-wide rate limiters, so a per-torrent cap on the public BitTorrent piece pipeline is reported as not enforced (`NetworkStatus.per_transfer_enforced_on_public_plane = false`) and is an upstream follow-up, never a silent claim. Inbound peer TCP, relayed inbound and the daemon's own Debrid/archive/YouTube HTTPS are not proxied and are enumerated in the plan's traffic table.
* **Verification:** `TestM33PerTransferLimitComposesWithGlobal`, `TestM33WaitQueueFairAndCancellable`, `TestM33SeedGoalPausesWithoutDropping`, `TestM33ProxyTransportFailsClosed`, `TestM33IPFilterBlocksBeforeDial`, `TestM33KillSwitchNeverFallsBackToDirect`, `TestM33PolicyIsRedactedInDiagnostics`, CLI build; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 34 (Core Repo): Media Server Interop (DLNA/UPnP AV & Subsonic-compatible API)
* **Goal:** Let the unified library be consumed by other local devices and players — a TV, a phone, another music app — without moving bytes through a client fork: opt-in, local-network-only, token-authenticated, read-only DLNA/UPnP AV discovery and a Subsonic-compatible API subset.
* **Packages:** `internal/api/` (new media-server listener reusing the loopback Range proxy), `internal/library/` (browse projection), `internal/config/` (`[mediaserver]`), `internal/diag/`, tests.
* **Deliverables:** SSDP/UPnP AV ContentDirectory browse + resource URLs with Range; Subsonic subset (`ping`, `getArtists`, `getArtist`, `getAlbum`, `getSong`, `stream`, `getCoverArt`) with token/salt auth and no plaintext password storage; local-network bind by default, explicit opt-in, a single disable switch, path-traversal and SSRF rejection, per-client request caps; no library mutation and no share-mount exposure.
* **Landed (Core M34, `0.53.0`):** the implemented subset adds `getLicense`, `getMusicFolders` and a defensive `getOpenSubsonicExtensions` (Feishin/Amperfy probe them at startup), serves album-directory artwork with a generated placeholder fallback (embedded `APIC`/FLAC `PICTURE`/MP4 `covr` were delivered in Core M36), advertises Subsonic API `1.16.1` with unknown methods answering error `70`, and adds migration `015` (`library_items.duration_ms` + an album ordering index) so DIDL `res@duration` and Subsonic `song.duration` need no re-probe. Because Subsonic token auth is `md5(password + client_salt)`, the dedicated credential is stored **reversibly** under AES-256-GCM with a `0600` key file (`v1:` sealed blob), never as a one-way hash; the residual host-level risk is documented and rotation is an offline `peerpolis-cli mediaserver credential` action. Every failure path is read-only: a missing library file is `404`/`70`, never a swarm fetch, and no route accepts a filesystem path.
* **Verification:** `TestM34DLNABrowseAndRange`, `TestM34SubsonicAuthAndStreaming`, `TestM34RejectsTraversalAndNonLocalPeers`, `TestM34DisabledByDefault`, `TestM34CapsPerClient`; `CGO_ENABLED=0`, `-race`, `make version-check`, `make verify`.

### Milestone 34.1 (Core Repo): Cast-compatible Media CORS
* **Goal:** Let Chromecast/Google TV receivers and browser-based cast senders fetch library media and artwork from the M34 read-only faces without tripping CORS, while the server stays opt-in, LAN-only and credential-free on those routes.
* **Packages:** `internal/api/` (`/media/` and `/art/` CORS responses plus `OPTIONS` preflight), tests.
* **Deliverables:** `Access-Control-Allow-Origin: *`, `Access-Control-Allow-Methods: GET, HEAD, OPTIONS`, `Access-Control-Allow-Headers: Range, If-Range, Accept, Content-Type`, `Access-Control-Expose-Headers: Accept-Ranges, Content-Length, Content-Range, ETag`, `Access-Control-Max-Age: 600` and `Cross-Origin-Resource-Policy: cross-origin` on `/media/` and `/art/` (including 404/405/429 responses); `OPTIONS` answers `204` without acquiring a stream slot and without requiring the object to exist; `/rest/` (credentialed query parameters) keeps no CORS; the LAN peer guard still applies to preflight; no new configuration, no library mutation and no filesystem path input.
* **Verification:** `TestM34_1MediaCORSHeaders`, `TestM34_1Preflight`, `TestM34_1RestStaysWithoutCORS`; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 34.2 (Core Repo): Casting-ready Media Server Defaults
* **Goal:** Make the media server usable by the desktop client's Chromecast path without a manual `[mediaserver]` edit: enabled and LAN-bound by default, still read-only, LAN-gated and fully disableable with one switch.
* **Packages:** `internal/config/` (defaults and docs), `pkg/node/` (skip when no library root), tests.
* **Deliverables:** `[mediaserver] enabled = true`, `allow_lan = true`, `bind = "0.0.0.0:0"` (ephemeral port so several daemons on one host never collide; the status RPC reports the bound port), `dlna = false` (Chromecast needs only the HTTP media/art faces) and `subsonic = true` by default; a daemon with no configured library root skips the server with a warning instead of failing startup; `enabled = false` still turns the whole surface off; the LAN/CIDR gate, read-only media/art faces, CORS contract and credential handling are unchanged.
* **Verification:** `TestM34DefaultEnabledForCasting`, `TestM34ConfigBackwardCompatibility`, `TestM34ConfigValidationMatrix`, the full M34 API suite, `CGO_ENABLED=0`, `-race`, `make version-check`, `make verify`.

### Milestone 34.3 (Core Repo): Cast Stream Proxy for Non-Library Tracks
* **Goal:** Let the LAN media server hand a cast receiver the track that is currently playing locally even when it is not in the shared library (YouTube/torrent/external sources), without exposing arbitrary URLs.
* **Packages:** `proto/peerpolis/v1/api.proto` (additive `RegisterCastStream`), `internal/api/` (token registry and `/cast/<token>` Range proxy), `pkg/node/` (passes the loopback stream base), tests.
* **Deliverables:** `RegisterCastStream(stream_url, content_type)` returns an unguessable `/cast/<token>` path and expiry; the proxy accepts only `http://<daemon-stream-base>/stream/...` URLs, passes Range/HEAD through with the media CORS contract, enforces a 2 h TTL and a 64-entry cap, and answers `404` for unknown/expired tokens; no arbitrary loopback/admin URL and no breaking proto change.
* **Verification:** `TestM34_3CastStreamProxyRangeAndExpiry`, `TestM34_3CastStreamRejectsForeignURLs`, the full M34 suite, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 34.4 (Core Repo): Cast Proxy Streaming, Track Artwork & LAN Interface Ordering
* **Goal:** Eliminate mid-track cast stream cutoffs on `/cast/<token>`, expose album artwork by track object ID and for non-library cast streams with full media CORS, and rank physical LAN interfaces ahead of virtual bridges in `LANURLs()`.
* **Packages:** `proto/peerpolis/v1/api.proto` (additive `art_bytes = 4`, `art_mime = 5` on `RegisterCastStreamRequest` and `art_path = 3` on `RegisterCastStreamResponse`), `internal/api/` (`mediaserver.go`, `mediaserver_cast.go`, `mediaserver_media.go`, `grpc_server.go`), tests. **No migration.**
* **Deliverables:** remove the 30-second total body timeout on `castClient` and `handleCastStream` (use `ResponseHeaderTimeout: 15s`, `DialContext` timeout `5s`, `r.Context()` + the existing 90 s `mediaServerStallWriter` so full-length non-library tracks never truncate at 30 s, while stalled upstreams still abort); support `/art/tr<hash>` in `handleArt` (resolving the track's album and serving its real/embedded/placeholder art with the M34.1 CORS contract); add bounded `/cast-art/<token>` serving for optional `art_bytes` registered via `RegisterCastStream` (magic-byte validated JPEG/PNG/WebP, hard cap 512 KiB, 2 h TTL, 64-entry cap, media CORS, LAN peer guard, never a filesystem path or URL); rank physical/routable IPv4 interfaces ahead of virtual bridges (`docker*`, `virbr*`, `br-*`, `veth*`, `cni*`, `tailscale*`, `wg*`) in `MediaServer.LANURLs()`.
* **Verification:** `TestM34_4CastStreamProxyDoesNotAbortAfterHeaderTimeout`, `TestM34_4CastStreamAllowsParallelRangeProbes`, `TestM34_4TrackObjectIDServesAlbumArtWithCORS`, `TestM34_4CastArtValidatesMagicCapsAndCORS`, `TestM34_4LANURLsPrefersPhysicalOverVirtualInterfaces`, the full M34 suite, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 35 (Core Repo): Remote Control API & Headless Web UI
* **Goal:** Make a headless daemon inspectable and controllable from a phone browser on the LAN: a token-authenticated HTTP JSON API for daemon status, the read-only library, live transfers and short-lived stream tickets, plus a minimal static web UI whose play/pause/next/seek/volume are browser-local over those tickets, without exposing the daemon remotely by default. The daemon owns no playback state; controlling another device's player is explicitly out of scope.
* **Packages:** `internal/api/` (control listener, stream tickets, embedded assets), `internal/config/` (`[remote]`), `internal/storage/` (token + audit tables), `cmd/peerpolisd/`, `cmd/peerpolis-cli/`, `internal/diag/`, tests.
* **Deliverables:** bearer tokens created/listed/revoked by CLI (SHA-256 hashed at rest, never logged, never returned after creation), loopback bind by default with an explicit LAN opt-in warning, a token-authenticated JSON API with CSRF-safe POST-only mutations, request/body/auth rate limits, endpoints for status, library browse/search, transfers and transfer close, short-lived stream tickets served with Range, and a small accessible web UI served from embedded assets that plays the library in the browser; no file-system browsing, no token/key management in the UI and no library mutation.
* **Verification:** `TestM35TokenAuthAndRotation`, `TestM35LoopbackDefaultAndLANOptIn`, `TestM35StreamTicketsAndBrowserPlayback`, `TestM35RejectsCSRFAndOversizedBodies`, `TestM35NoFilesystemEndpoints`; `CGO_ENABLED=0`, `-race`, `make version-check`, `make verify`.

### Milestone 36 (Core Repo): Library Curation & Portable Backup
* **Goal:** Make the library curatable and portable **without rewriting media bytes**: curate tags and artwork in the library's own metadata projection, detect and conservatively merge duplicates, and export/import a versioned, media-free library manifest that rebuilds curation and retention on another install once the media is present there. Playlist export stays client-owned (UI M67) — core has no playlist domain.
* **Packages:** `internal/indexer/` (embedded-picture **reader** only), `internal/library/` (metadata edit, artwork policy, duplicate merge, manifest), `internal/api/` + `proto/peerpolis/v1/api.proto` (additive `EditLibraryMetadata`, `SetLibraryArtwork`, `MergeLibraryDuplicates`, `ExportLibraryManifest`, `ImportLibraryManifest`), `cmd/peerpolis-cli/`, `pkg/node/`, tests. **No new dependency, no migration.**
* **Deliverables:** metadata-only curation (library DB columns + album sidecar; atomic, fsync'd, mode-preserving sidecar writes) that a re-scan or scheduled audit never undoes, keeps `content_id`/`pieces_root`/`size_bytes`/seeding intact and never touches media bytes; artwork served from an album-directory image and, as a fallback, extracted from embedded `FLAC PICTURE` / ID3 `APIC` / MP4 `covr` with size caps, magic-byte validation and the deterministic placeholder, plus `upnp:albumArtURI` in DIDL and an atomic artwork replace/remove that writes only a convention image; duplicate detection (redundant byte copies and same-metadata different-encoding tracks) with dry-run default, deterministic canonical selection, pins repointed **before** any deletion, deletion only at zero refs/pins and never for an active reader/seed or under a `ShareMount`; manifest v1 (versioned JSON, stable ordering, content ids, pieces roots, POSIX rel paths, size, curated tags, pin kinds/scopes, origins, `media_included:false`), paged export, and an import that validates, reattaches/adopts present bytes, restores pins only for present content, reports matched/reattached/conflicted/missing and never deletes. The contract states the limitation: the manifest is an index, not a media backup.
* **Verification:** `TestM36TagEditAtomicAndVerified`, `TestM36TagEditNeverRewritesMediaBytes`, `TestM36ShareMountNeverWritten`, `TestM36DuplicateMergeRepointsRefsAndPins`, `TestM36ManifestExportImportRoundTrip`, `TestM36ImportNeverDeletesOnConflict`, `TestM36RescanPreservesEditedMetadata`, `TestM36EmbeddedArtworkServedAndCapped`, `TestM36DIDLAlbumArtURI`; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 37 (Core Repo): Cross-Device Continuity — Design Only
* **Goal:** Evaluate Tier 0 continuity between devices sharing the same `UserKey`: hand off the current track/position/queue so playback can resume on another device, reusing `SELF_BACKUP` events and the existing library identity. Deliver a design with a go/no-go and, if go, the frozen follow-up contract.
* **Deliverables (design only):** state model (queue/position/device presence), conflict rules (two devices playing), transport (DAG events vs new stream), privacy (no server), failure modes (offline device, stale position, revoked device), latency/cost, and the M37.1 implementation contract if approved. No production code.
* **Verification:** design review against the Tier 0 invariants and the secret-hygiene rules; no code lands.


### Milestone 37.1 (Core Repo): Durable Cross-Device Continuity
* **Goal:** Implement the M37 design (`CORE_M37_CROSS_DEVICE_CONTINUITY_DESIGN.md`): publish a bounded, encrypted `CONTINUITY_STATE` event in the Tier 0 self-group on pause/stop/track change, expose the latest state per device through an additive RPC, and apply it on the client's launch prompt — so a user can continue the queue and position on another device with the same `UserKey`, without a server and without silent takeover.
* **Packages:** `proto/peerpolis/v1/core.proto` (additive `ContinuityStateV1`/`ContinuityQueueItem` messages), `internal/control/` (publish/subscribe/read the self-group event, retention), `internal/api/` + `api.proto` (additive `GetContinuityState`), `cmd/peerpolis-cli/` (`continuity status`), tests.
* **Deliverables:** `event_type="CONTINUITY_STATE"` (string, no enum change) with the frozen payload (device id/name, revision, playing, content id/pieces root/MBID, bounded title/artist, position, queue kind/index/count, ≤200 queue items, ≤256 KiB total); publish on pause/stop/track change/seek settle, throttled to one event per device per 60 s while playing and never under 3 s position; `GetContinuityState` returns the latest per device sorted by `updated_at_ms`, drops states older than 30 days, omits revoked devices, and never exposes the raw event or secrets; no migration.
* **Non-goals:** no live handoff stream (M37.2, deferred), no remote control of the other device, no media-byte sync, no server.
* **Verification:** `TestM37ContinuityStatePublishedOnPauseAndTrackChange`, `TestM37ContinuityStateThrottledAndBounded`, `TestM37ContinuityLatestPerDeviceAndExpiry`, `TestM37ContinuityRevokedDeviceOmitted`, `TestM37ContinuityNoSecretsInPayload`, `TestM37ContinuityGRPC`, CLI build; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 38 (Core Repo): Remote Player Registry & Command Stream (daemon half of UI M70)
* **Goal:** Turn the M35 console from a browser-local player into a proxy for the desktop players attached to the daemon: accept one long-lived bidirectional player stream, keep a bounded in-memory registry of connected players with capabilities, consent and a single-controller lease, and expose consented, leased, expiring commands over the existing token-authenticated console — without a second credential, a second listener or a persistent store.
* **Packages:** `proto/peerpolis/v1/api.proto` (additive `AttachRemotePlayer` bidi stream + `ListRemotePlayers`, player/consent/command messages, `RemoteControlStatus` counters 15–19), `internal/api/` (`remote_players.go` registry, `remote_player_stream.go`, `remote_player_api.go`, console handlers, token-revoke hook, embedded console Players view), `pkg/node/` (wiring and lifecycle), `internal/diag/` (counters and metric families), tests. **No migration.**
* **Deliverables:** a player registry fed by a bidi stream — hello with device id/name/version/capabilities/state/grants, 5 s heartbeat, 15 s offline timeout, 10 min tombstone, duplicate `device_id` supersedes the older session and carries its bounded queue; consent grants per controller token (scopes `transport` and `volume`) announced by the client, cached by the daemon and enforced at the proxy (`403 consent_required` / `scope_denied`), with prompts rate-limited to one per 60 s per controller, five pending per player and a 10 min suppression after a denial; typed commands `play`/`pause`/`play_pause`/`next`/`prev`/`seek`/`set_volume` with a server-minted command id, `client_command_id` idempotency (64-entry LRU, 5 min), a per-instance monotonic `seq`, a TTL clamped to 60 s, single-flight per player, per-player 5/s burst 10 and terminal statuses `applied`, `rejected:<code>`, `expired`, `timeout` and `superseded`; one lease per player (20 s TTL) with explicit takeover and immediate owner-input preemption plus a 20 s owner cooldown; a bounded offline queue (8 commands, 60 s TTL, `pause`/`set_volume` only) flushed FIFO on reconnect, where expired entries are reported (`410 expired`), audited and never written to the player; console routes `GET /api/v1/players`, `GET /api/v1/players/{id}`, `POST …/consent-requests`, `DELETE …/consent`, `POST …/commands`, `GET …/commands/{id}` and `POST …/lease/takeover`, plus a `Players` view in the embedded console (CSP-safe, no inline script, "This browser" label kept on the M35 footer player); audit actions `player.command`, `player.consent.*` and `player.lease.*` with the player id as the opaque target and no title/artist/position; `RemoteControlStatus` player counters, diagnostics fields and `peerpolis_remote_players_online` / `peerpolis_remote_player_*` metrics. The daemon keeps **no** player state in its database and never becomes the player.
* **Non-goals:** cross-daemon player federation or a merged multi-console list; CORS; a browser-side command channel; a playback engine in the daemon (M35's browser footer player stays); token-less stream authentication (the local-socket trust boundary is unchanged); controlling a player that has not consented; persisted consent or queue.
* **Verification:** `TestM70PlayerPresenceAndCapabilities`, `TestM70ConsentRequiredBeforeCommand`, `TestM70OwnerPreemptsController`, `TestM70OfflineQueueExpires`, `TestM70NoCommandWithoutLease`, `TestM70DuplicateCommandIdempotent`, `TestM70PlayerReconnectSupersedesDuplicate`, `TestM70ReconnectFlushesUnexpiredQueue`, `TestM70HeartbeatTimeoutMarksOffline`, `TestM70ConsentRevocationDropsLease`, `TestM70TokenRevokeDropsController`, `TestM70QueueDropsNonIdempotentActions`, `TestM70QueueFull`, `TestM70SameTokenIsOneController`, `TestM70UnsupportedActionRejected`, `TestM70SeekOutOfRangeRejected`, `TestM70PlayerDisconnectMidCommand`, `TestM70RegistryRestartIsEmpty`, `TestM70CommandCapsAndValidation`, `TestM70ConsolePlayersViewAssets`; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 39 (Core Repo): Dual-Stack IPv6/IPv4 Preference
* **Goal:** Make address-family behavior deliberate for CGNAT users: a configurable preference (`auto`, `ipv4`, `ipv6`) that shapes libp2p listen/announce addresses, dial ordering/fallback and tracker/direct-connection choices, with honest reachability diagnostics instead of silent family assumptions.
* **Packages:** `internal/config/` (`[network] ip_preference` + validation), `internal/control/host.go` (listen/announce/dial options), `pkg/node/` (wiring), `internal/diag/` (current families and fallback counters), `cmd/peerpolis-cli/` (`network status`), tests. **No migration.**
* **Deliverables:** persisted `auto|ipv4|ipv6` preference with restart semantics documented; `auto` prefers a usable global IPv6 while falling back per-connection to IPv4; explicit preference filters listen/announce families and documents the tradeoff; no startup failure when the preferred family is absent; diagnostics show active listen/dial families, fallback counts and CGNAT/IPv6 hints; the preference never changes disk/library behavior.
* **Verification:** `TestM39IPPreferenceValidation`, `TestM39ListenAnnounceFamilies`, `TestM39DialFallback`, `TestM39MissingFamilyDegrades`, `TestM39DiagnosticsFamilies`, CLI `network status`; `CGO_ENABLED=0`, `-race`, `make version-check`, `make verify`.

### Milestone 40 (Core Repo): Swarm Bottleneck Display Metadata
* **Goal:** Let group/pool content be identifiable when the local index cannot resolve it: additive `display_title`, `display_artist` and `display_album` on `SwarmBottleneckSummary`, merged by the client only when the local index has no match, without enabling "Open album" without an MBID.
* **Packages:** `proto/peerpolis/v1/api.proto` (additive fields on `SwarmBottleneckSummary`), `internal/storage/` (bounded batch manifest lookup), `internal/diag/` (projection, precedence, redaction), `pkg/node/` (wire the lookup), `internal/api/` (contract and wiring tests). **No migration.**
* **Deliverables:** stable additive fields; values derived only from already-published display metadata (never a filesystem path, URL or secret); empty when unavailable; client adoption documented; "Open album" still requires a real MBID.
* **Verification:** `TestM40SwarmBottleneckDisplayFields`, `TestM40DisplayFieldsBoundedAndRedacted`, proto compatibility check; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.
* **Decision (landed in `0.63.0`):** exactly three additive fields (`display_title = 14`, `display_artist = 15`, `display_album = 16`); no `identity_source` (field 17 stays free for a future `display_metadata_source`). Values come only from the already-published `ContentManifest` of the exact `(group_id, info_hash_v2)` pair (`MANIFEST_PUBLISH` or `CHANNEL_RELEASE`): `ContentManifest.title`, then a single-file `tags["title"]`, then a multi-file unanimous `tags["album"]`; artist and album require unanimous tags. The library album sidecar is **not** a source. Resolution is one bounded batch lookup per diagnostics snapshot (`rowid DESC LIMIT 256`, at most 8 groups and 64 swarms, 250 ms budget) with a small positive/negative TTL cache; every value is redacted (no path, URL, control character, hash or filename shape) and filled only when the manifest visibility matches the running swarm's visibility and plane. Display-only: no MBID, no navigation, no "Open album". Client adoption (local index wins; `core_manifest` at low confidence; `can_open_album=false`) is a separate client milestone after the proto re-pin.

### Milestone 36.1 (Core Repo): Optional Tag Write-Back (M36 Decision B2)
* **Goal:** Finish the M36 curation model with an explicit, opt-in write-back that updates real file tags without ever mutating the seeded original in place.
* **Packages:** `internal/indexer/` (writers/readers), `internal/library/` (staged copy, atomic replace, identity/repoint), `internal/api/` (opt-in RPC), tests. **No migration.**
* **Deliverables:** staged copy with FLAC Vorbis+`PICTURE`, ID3v2.3/2.4, Ogg/Opus and MP4 `ilst`; re-verify after write; atomic replace; recompute `content_id`/`pieces_root`; repoint refs/pins; explicit warning that seeding of the old bytes stops; rollback on any verification failure; DB-only curation remains the default.
* **Verification:** `TestM361TagWriteBackAtomicAndVerified`, `TestM361TagWriteBackRecomputesIdentityAndRepoints`, `TestM361TagWriteBackRollsBackOnFailure`, `TestM361WriteBackNeverMutatesSeededFile`, `CGO_ENABLED=0`, `-race`, `make verify`.

### Milestone 36.2 (Core Repo): Split-Album Consolidation
* **Goal:** Consolidate albums split across directories (same `album_artist`+`album`) instead of only reporting `split_album`.
* **Packages:** `internal/library/` (move/relink/sidecar), `internal/api/` (dry-run/apply), tests. **No migration.**
* **Deliverables:** dry-run plan with per-file origin/destination, collision and active-reader safety, sidecar updates, refs/pins preserved, reversible report, no move under a ShareMount.
* **Verification:** `TestM362SplitAlbumDryRun`, `TestM362ConsolidationMovesAndRelinks`, `TestM362ConsolidationRefusesActiveReaders`, `CGO_ENABLED=0`, `-race`, `make verify`.

### Milestone 36.3 (Core Repo): Ogg/Opus Embedded Artwork
* **Goal:** Extract embedded `METADATA_BLOCK_PICTURE` (base64 Vorbis comment) from Ogg/Opus so artwork no longer falls back to the convention image.
* **Packages:** `internal/indexer/` (Vorbis comment picture decode, size/type caps), `internal/library/` (artwork cache/serving), tests.
* **Deliverables:** bounded base64 decode, MIME/size validation, cached artwork by content id, placeholder on malformed data, no external fetch.
* **Verification:** `TestM363OggOpusEmbeddedArtwork`, `TestM363MalformedPictureFallsBack`, `CGO_ENABLED=0`, `-race`, `make verify`.

### Milestone 36.4 (Core Repo): Genre Field & Curation
* **Goal:** Add a first-class `genre` to the library and expose it in curation/search/browse.
* **Packages:** migration (new `library_items.genre`), `internal/library/` (store/scan/sidecar), `internal/api/` (curation field), tests.
* **Deliverables:** additive migration with backfill from sidecar/tags where available, editable via metadata-only curation, indexed for filtering, no content-id change.
* **Verification:** `TestM364GenreMigrationAndBackfill`, `TestM364GenreEditableAndFilterable`, `CGO_ENABLED=0`, `-race`, `make verify`.

### Milestone 41 (Core Repo): Verification Load-Flake Hardening
* **Goal:** Remove the two known load-sensitive test flakes so `make verify` is trustworthy on a busy machine: the YouTube rate-limit redaction test must not depend on wall-clock scheduling, and the external public RPC range test must not race the parallel package load.
* **Packages:** `internal/youtubesource/` tests/clock seam, `internal/api/external_public_integration_test.go` (deterministic timeout/step), tests.
* **Deliverables:** injectable clock/rate-limiter seam with no production behavior change, explicit synchronization instead of sleeps, both tests pass repeatedly under `-count=10` and under `make verify` load; no skipping.
* **Verification:** `TestM41YouTubeRateLimitDeterministic`, `TestM41PublicRPCRangeDeterministic`, repeated `-count` runs, `CGO_ENABLED=0`, `-race`, `make verify`.

### Milestone 42 (Core Repo): Cross-Device Library Inventory State
* **Goal:** Let a client show what another device of the same user actually reports as available offline, without inventing protocol or promising unverified availability: each device publishes a bounded, sanitized inventory of its verified offline library into the Tier 0 self-group, and any device reads the latest inventory per device.
* **Packages:** `proto/peerpolis/v1/api.proto` (additive `LibraryInventoryEntryV1`/`LibraryInventoryStateV1` messages and `PublishLibraryInventoryState`/`GetLibraryInventoryState` RPCs), `internal/control/library_inventory.go` (validation, throttling, publish, latest-per-device selection), `internal/api/library_inventory.go`, tests. **No migration.**
* **Deliverables:** `event_type="LIBRARY_INVENTORY_STATE"` with a frozen payload (device id/name, revision, generated-at, `truncated`, `total_tracks`, `total_bytes`, ≤ 2 000 entries, ≤ 512 KiB); every entry carries only display metadata, size, codec/bitrate/sample rate/bit depth/channels, pin kind, version count and verification time — never a path, URL, magnet, token, info hash or pieces root; daemon-owned identity and revision are overwritten on publish; duplicate track keys, control characters, URLs, paths and out-of-range values are rejected; a repeated identical snapshot inside 30 s is throttled; `GetLibraryInventoryState` returns the latest state per device sorted newest first, drops states older than the requested window (default 30 days, max 365), omits revoked devices, and re-validates stored payloads before returning them.
* **Verification:** `TestM42LibraryInventoryValidation`, `TestM42LibraryInventoryLatestPerDeviceAndExpiry`, `TestM42LibraryInventoryRevokedDeviceOmitted`, `TestM42LibraryInventoryNoSecretsInPayload`, `TestM42LibraryInventoryGRPC`, `TestM42LibraryInventoryThrottledAndValidated`; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 43 (Core Repo): Download Integrity, Concurrency Isolation & Promotion Hash Verification
* **Goal:** Eliminate file-corruption races across concurrent torrent/HTTP/archive downloads and enforce strict cryptographic and structural integrity verification before any file enters the unified library or can be shared on the PeerPolis P2P network.
* **Plan:** `ALBUM_DOWNLOAD_INTEGRITY_AND_PLAYBACK_SYNC_PLAN.md` (workspace root; not tracked by this repository).
* **Packages:** `internal/data/external_public.go` (single-flight per-hash open barrier `openingExternal` eliminating concurrent `os.RemoveAll(cacheDir)` storage wipes), `internal/httpsource/source.go` (per-destination lock table + strict `written == expectedSize` completeness gate before `.part` → `dest` rename), `internal/archive/zip_range.go` (temp-file + size verification + atomic `os.Rename`), `internal/data/fill_promotion.go` (on-disk piece/BEP-52 re-verification via `VerifyDataContext` / Merkle root before promoting external fills, never trusting in-memory `MapPieceCompletion` alone), `internal/library/service.go` & `internal/library/verify.go` (single-pass SHA-256 `ContentID` + BEP 52 `PiecesRoot` verification rejecting mismatches with `ErrPiecesRootMismatch`, pre-move expected-size & audio container sanity validation rejecting zero-filled/corrupt/HTML-error files before `moveIntoPlace`), tests. **No proto change, no migration.**
* **Deliverables:** concurrent `OpenExternalPublicStream` calls for the same info-hash coalesce onto a single storage owner and never delete an active torrent's `cacheDir`; concurrent `httpsource.Client.Download` calls to the same `DestPath` serialize cleanly and reject truncated reads; `archive/zip_range.go` extracts atomically; `fill_promotion.go` re-verifies on-disk pieces before linking/copying into library staging; `library.Service.Promote` validates BEP 52 `PiecesRoot` whenever supplied, rejects empty/all-zero/corrupt audio containers before moving into the canonical library root, and never indexes corrupted bytes under a trusted `PiecesRoot` or exposes them to group sharing; public BitTorrent upload reciprocity (`DisallowDataUpload: false`) remains invariant.
* **Verification:** `TestM43ConcurrentExternalOpenNeverWipesCacheDir`, `TestM43HTTPSourceSerializesSameDestinationPart`, `TestM43ZipRangeExtractsAtomically`, `TestM43PromoteRejectsPiecesRootMismatchAndCorruptAudio`, `TestM43ExternalFillPromotionVerifiesOnDiskBeforePromoting`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 44 (Core Repo): Download Source Provenance, Zero-Copy External Reciprocal Seeding & Library Source Stats
* **Goal:** Preserve sanitized download source provenance on canonical library items, keep downloaded BitTorrent v1/v2/hybrid files seeding reciprocally directly from the unified library across `stream_cache` evictions and daemon restarts (zero file copy), allow v1 external torrent pinning in `PinLibraryItems`, and expose per-source library & seeding statistics.
* **Depends on:** Core M43 (download integrity & promotion hash verification).
* **Plan:** `DOWNLOAD_PROVENANCE_SEEDING_AND_SOURCE_ANALYTICS_PLAN.md` (workspace root; not tracked by this repository).
* **Packages:** `internal/storage/migrations/017_library_provenance_seeding.sql` (append-only tables `library_item_provenance` and `library_seed_links` with `ON DELETE CASCADE`), `proto/peerpolis/v1/api.proto` (additive `LibraryProvenanceHint`, `provenance` fields on `OpenExternalPublicStreamRequest` #6 / `OpenDebridPublicStreamRequest` #11 / `PinLibraryItemsRequest` #6, `provenance`/`seeding_active`/`uploaded_bytes`/`seed_links_count` #24–27 on `LibraryItemInfo`, and read-only `GetLibrarySourceStats` RPC), `internal/library/` (provenance sanitization/persistence, seed-link CRUD & periodic counter flush, `GetSourceStats` aggregation), `internal/data/library_seed_storage.go` & `internal/data/external_seed_reconcile.go` (zero-copy read-only `libraryBackedSeedStorage` over canonical library files supporting BitTorrent v1/v2/hybrid with lazy file FDs, `DisallowDataDownload: true`, `DisallowDataUpload: false`, bounded active-seed concurrency cap, `SeedGoalPolicy` integration, and startup/post-promotion/post-unpin reconciliation), `internal/data/fill_promotion.go`, `internal/archive/`, `internal/api/library.go`, `pkg/node/`, tests. **Migration: `017_library_provenance_seeding.sql`; additive proto bump.**
* **Deliverables:** sanitized provenance (`provider_kind`, `provider_name`, `delivery`, `debrid_provider`, `release_title` — stripped of URLs, paths, query strings, passkeys, and control chars) persisted on promote/pin and returned on `LibraryItemInfo`; every promoted external/debrid/archive torrent file (v1 40-char OR v2/hybrid 64-char hash) records a durable `library_seed_links` entry, retains its verified metainfo in `manifests/`, and is mounted read-only on `publicClient` via `libraryBackedSeedStorage` with zero duplication into `stream_cache`, surviving both `CleanStreamCache` and full daemon restart; boundary pieces overlapping unheld sibling files remain incomplete and are never downloaded or advertised; reciprocal `uploaded_bytes` and `seed_seconds` flush periodically and on clean shutdown to `library_seed_links` and obey `SeedGoalPolicy`; `PinLibraryItems` accepts 40-char v1 external `info_hash` + `file_index`; `GetLibrarySourceStats` returns redacted per-source counts, bytes, lossless/lossy breakdown, average bitrate, active seeding count, and total `uploaded_bytes`; unpin/GC cleanly drops dead seed links and unmounts the public seeder torrent.
* **Verification:** `TestM44LibraryProvenancePersistedAndSanitized`, `TestM44ExternalV1AndV2LibrarySeedLinksSurviveRestartAndCacheClean`, `TestM44PersistedSeedCountersAndGoalEnforcement`, `TestM44PinLibraryItemsAcceptsExternalV1Hash`, `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Milestone 45 (Core Repo): YouTube Music Automix Radio (`RDAMVM`) RPC
* **Goal:** Expose YouTube Music's InnerTube `WEB_REMIX` automix queue (`RDAMVM<seed video id>`) as an additive daemon RPC so the desktop client can offer opt-in YouTube Music radio suggestions for a track seed without any client-side scraping or API-key handling.
* **Depends on:** Core M24/M29 pure-Go InnerTube `WEB_REMIX` client (`internal/youtubesource/innertube.go`); adopted by UI M94 after a client proto re-pin.
* **Plan:** `UI_M94_STATISTICAL_AUTO_RADIO_PLAN.md` (workspace root; not tracked by this repository).
* **Packages:** `proto/peerpolis/v1/api.proto` (additive `GetYouTubeAutomix` RPC, `GetYouTubeAutomixRequest`, `GetYouTubeAutomixResponse`), `internal/youtubesource/automix.go` + `innertube.go` helpers + hermetic tests, `internal/api/youtube.go`, optional `cmd/peerpolis-cli/youtube.go` parity command, tests. **No SQLite migration, no new config keys, no new dependency.**
* **Deliverables:** `GetYouTubeAutomix(video_id, limit)` validates the video id (`InvalidArgument` on malformed input), clamps `limit` to default 25 / max 100, gates on `YouTubeConfig.enabled` (`FailedPrecondition` when disabled), and calls the pure-Go InnerTube `POST /youtubei/v1/next?prettyPrint=false` endpoint with the M24 `WEB_REMIX` context, `{videoId, playlistId: "RDAMVM" + videoId, isAudioOnly: true, enablePersistentPlaylistPanel: true}`, reusing the existing rate limiter, 4 MiB response cap and injected test HTTP base (`WithYouTubeMusicHTTP`). It parses `singleColumnWatchNextResults.playlist.playlist.contents[]` (`playlistPanelVideoRenderer`) into ordered `YouTubeCandidate` items (video id, title, artist, album, album id, duration, thumbnail, video type, official flag), skipping the seed video id and malformed/control-character entries, and returns `playlist_id` plus a sanitized `warning` (empty tracks + warning instead of an error when InnerTube returns no radio panel). Errors carry no URLs, cookies or tokens. When innerTube auth is unavailable (e.g. Web client does not use cookies), returns `Unimplemented`/`Unavailable` status instead of panicking, and the path requires no `yt-dlp` binary.
* **Non-goals:** no download job or streaming changes, no catalog/library writes, no `RDAMVM` caching in SQLite, no yt-dlp radio fallback, no changes to search/browse/playlist/stream behavior, no client code in this repository.
* **Verification:** `TestM45YouTubeAutomixParsesRadioPanelAndFiltersSeed`, `TestM45YouTubeAutomixCapsLimitAndRejectsInvalidVideoID`, `TestM45YouTubeAutomixDisabledAndHTTPErrorMapping`, `TestM45YouTubeAutomixEmptyPanelReturnsWarningWithoutLeak`, `TestM45YouTubeAutomixGRPCContract`; `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.

### Core Milestone 46: Library Origin-Torrent Verification & Piece-Level Repair
* **Goal:** Add an additive `VerifyLibraryContent` RPC that verifies a canonical library file against its stored SHA-256 `content_id`/BEP 52 `pieces_root` and, when a durable `library_seed_links` origin torrent exists, against that torrent's piece hashes; with `repair=true` it recovers only corrupted pieces from the reciprocal origin public swarm into a library staging copy and atomically replaces the canonical file only after the full file proves its identity.
* **Depends on:** Core M44 (`library_seed_links`, verified metainfo cache, zero-copy library seed mounts; landed `0.66.0`). Additive proto only; **no migration**; no change to pin/lease semantics, reciprocal seeding invariants or content_id on successful repair. Human approval for this milestone (registration + `peerpolis/` edits) granted 2026-12-17.
* **Plan:** `UI_M97_LIBRARY_VERIFY_REPAIR_PROMPT.md` (workspace root; not tracked by this repository; client half registered as UI M97 in `peerpolis-music/SPEC.md` §8).
* **Packages:** `proto/peerpolis/v1/api.proto` (`rpc VerifyLibraryContent` + `VerifyLibraryContentRequest/Response`, regenerated `pkg/protocol/v1/`), `internal/library/provenance.go` (`Service.ListSeedLinksForContent` exposing the existing per-content query, enabled links), `internal/library/verify_torrent.go` (content identity + piece-hash verification helpers, BEP 52 root check), `internal/api/library.go` (GRPCServer handler: validates key, empty/invalid key → `InvalidArgument`; clamps `timeout_ms`; updates `last_verified_at` only on verified/repaired; maps states), `internal/data/library_verify.go` + `library_seed_storage.go` (piece-layout verification for single/multi-file torrents incl. padding; repair-capable storage over a staging copy with local valid pieces pre-marked complete and fetched pieces written/verified; publicClient reciprocal swarm ownership coordinated under `librarySeedMu` with existing seed mounts; staging cleanup on failure), `internal/library`/`internal/data`/`internal/api` tests.
* **Deliverables:** `VerifyLibraryContent` states `verified` (content hash matched and, if `has_torrent_origin`, all origin pieces/file root valid), `corrupt` (mismatch; no repair requested/possible), `repaired` (bad pieces recovered; final canonical file matches stored `content_id`/`pieces_root`; content_id, pins, refs, seed links unchanged; seed mount reconciled to the new inode), `repair_incomplete` (repair attempted but not all bad pieces recovered: `no_peers`/`timeout`/`write_failed`/`unsupported_piece_span`; canonical file untouched, staging removed), `missing` (not auto-downloaded), `failed` (`metainfo_unavailable`, `unreadable`, `unsupported`; no false claim); `verified_at` set only on `verified`/`repaired`; no path/URL/token in the response; reciprocal upload remains enabled on publicClient.
* **Verification:** `TestM46VerifyDetectsCorruptPieceAgainstOriginTorrent`, `TestM46RepairRecoversOnlyCorruptPiecesAndKeepsContentID`, `TestM46RepairLeavesCanonicalUntouchedWhenPeersMissingOrTimeout`, `TestM46VerifyWithoutSeedLinkReportsNoTorrentOrigin`, `TestM46VerifyRejectsMetainfoMissingHonestly`, `TestM46VerifyHandlesMultifileSpanningPieces`, plus `CGO_ENABLED=0`, `-race`, `make proto-check`, `make version-check`, `make verify`.
