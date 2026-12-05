# M18 — Debrid Source Peer: Phase 0 Proposal, Protocol Design & Go/No-Go

## 0. Metadata & Status

| Field | Value |
| :--- | :--- |
| Document | `docs/debrid-gateway/m18-phase0-design.md` (Core M18 design record) |
| Milestone | **Core M18 — Debrid Gateway Role, Proposal & Protocol Design (Phase 0)** |
| Revision | **R2 — revised 2026-12-05 after the owner clarified the intended model** (R1 had analysed a third-party/shared-account gateway; that reading is superseded) |
| Basis | `peerpolis/SPEC.md:1029-1038` (§8 M18); workspace `TODO.md:3`; `peerpolis-music/SPEC.md:594-599` (UI M26, provisional, blocked on this document) |
| Author | System architect (AI agent, root session) for the PeerPolis workspace |
| Date | 2026-12-05 (America/Sao_Paulo) |
| Repositories inspected | `peerpolis/` `main` @ `faec102`, `VERSION` 0.16.0; `peerpolis-music/` `main` @ `f23ab87`, `VERSION` 0.12.0; `peerpolis-17/` worktree `milestone/17-diagnostics-telemetry` @ `8fe638b`, `VERSION` 0.17.0 (unrelated) |
| Phase | **Phase 0 — design and evaluation only. No production code, no `.proto` edits, no migrations, no new dependencies, no `VERSION` bump.** |
| Recommendation | **GO for a narrow variant (Option D2 — "Debrid Source Peer", owner-account, public-swarm data plane).** No provider-authorization gate is required by the owner's decision; residual provider risk is documented in §13 and accepted by the owner as a personal-use interpretation. |
| Approval state | **NOT IMPLEMENTED. Design approved-for-construction only after the human signs G1–G4 (§16).** |
| Write scope (Phase 0) | Exactly one design file; no production code, `.proto`, migration, dependency or `VERSION` bump. Implementation landed separately under Core M18 (0.18.0). |

### 0.1 The clarification that drove R2 (owner, 2026-12-05, verbatim)

> "O usuário 'superpeer-debrid' não vai compartilhar a sua conta do debrid. O que realmente acontece é que ele baixa no próprio dispositivo o conteúdo solicitado por outro usuário. Portanto, o uso da conta de debrid é para si mesmo. Com os dados já no próprio computador (parcialmente ou integralmente), então é feito o envio desses dados para o peer solicitante. O debrid passa a ser apenas mais uma fonte no ecossistema torrent, tal como uma fonte http, prevista no protocolo. Portanto, não há necessidade de nenhum tipo de aceite contratual: O necessário é apenas ativar uma configuração opcional ao cadastrar o novo serviço ou chave de API de debrid (servir de gateway-debrid é uma opção a ser ativada individualmente por serviço/chave de API)."

In English: *the super-peer does not share its Debrid account. It downloads on its own device the content another user requested; the account use is for itself; once the data is on its own computer (partially or fully), it sends that data to the requesting peer. Debrid becomes just another source in the torrent ecosystem, like an HTTP source already contemplated by the protocol. Therefore no contractual acceptance is required: only an optional setting, enabled per service/API key, to act as a Debrid gateway/source.*

R2 takes this as the design input. It changes the threat/legal framing and the data plane; it does **not** change the technical invariants (no credentials in the daemon, no requester-supplied URLs, requester-side verification, public reciprocity, group isolation).

### 0.2 Typographic conventions

* **[EXISTING]** — verified in the current tree, with `path:line`.
* **[PROPOSAL]** — this document's design. Not implemented, not approved for code yet.
* **[REJECTED]** — considered and rejected, with the reason inline.
* **[ASSUMPTION]** — believed but **not verified**; must be validated before the relevant gate.
* **[OPEN]** — a question for the human (§19).
* **[DRAFT]** — wire-format sketch. **NON-NORMATIVE DRAFT — must not become a `.proto` before explicit human approval.**

### 0.3 One-paragraph summary

A peer whose client holds a Debrid key can opt in, **per provider/key**, to act as a *source*: another peer asks for a hash, the owner's own client mints a provider link for its own account, the owner's daemon fetches the torrent on its own device, verifies it against BEP 52 hashes, and seeds it on the normal public BitTorrent plane. The requester then consumes it through the **existing** external-public-stream path as just another source — no account sharing, no credential or signed-link transfer, no new streaming data plane, and byte-level verification stays where it already is: in BitTorrent. This document specifies the small control protocol that turns "please materialise this hash" into that flow, the per-key opt-in and budgets that keep the owner's provider usage bounded, and the residual provider-terms risk that the owner has decided to accept.

---

## 1. Executive Summary & Recommendation

### 1.1 Verdict

**Go/No-Go: GO for the narrow "Debrid Source Peer" variant (D2). No-go for any shared-account, requester-credential, or relayed-byte gateway.**

| Decision | Outcome |
| :--- | :--- |
| Chosen option | **Option D2 — owner-account Debrid source peer, public-swarm data plane.** Opt-in per provider/API key; client-held credentials; daemon fetches, verifies, seeds; requester downloads through normal BitTorrent. |
| Explicitly recommended against | **Option C — requester-credential gateway.** That is genuine account sharing: the requester's signed link (or token) would reach another machine. |
| Also rejected | **Option A** (provider client + credential store in the daemon) and **Option B** (credential sidecar) for this milestone: both keep credentials closer to the daemon than the current architecture allows, and neither is needed for D2. |
| Optional fallback | **Option E — no source role** if the owner's provider risk assessment changes or the technical gates fail. |
| Deferred | **Option D1 — direct relayed byte stream** (private, no public-swarm exposure). Larger attack surface, new streaming protocol; not needed for the first version. Recorded as a future privacy-oriented variant. |
| Deferred/rejected | Remote search proxy. The source model only needs hash-based requests; search stays client-side (§7.5). |

### 1.2 Why R2 is materially different from R1

| Dimension | R1 (superseded) | R2 (this document) |
| :--- | :--- | :--- |
| Account | One account shared with other users | **One owner's account, never shared**; no other person logs in or receives a link/token |
| Credential flow | Options debated; sharing risk central | **Token stays in the owner's client**; only a loopback-minted URL is used by the owner's daemon, exactly as today |
| Data plane | New relayed libp2p byte stream | **Existing public BitTorrent swarm**; the gateway is "just another source", and the requester uses the existing external-public-stream path |
| Verification | Custom piece verification in the relay | **BitTorrent's own BEP 52 verification on both sides**; no new trust anchor |
| Legal gate | Required written provider permission → no-go | **No contract gate** (owner decision): residual provider risk is documented in §13 and accepted per opt-in |
| Configuration | Global gateway role | **Per provider / per API key toggle** in the client, off by default |
| Search | Remote search was evaluated | **Rejected**; not needed for the source model |
| No-leech | Cross-user contribution was unverifiable → rejected | **Satisfied by public reciprocity**: both daemons keep `publicClient` uploading; the requester seeds the content back as any BT peer must |

### 1.3 What the owner is enabling (exact model)

1. The owner registers a Debrid provider/key in the client, as today (`peerpolis-music/go/internal/config/settings.go:98-106`).
2. The owner flips **"Serve as Debrid source"** for that specific provider/key (§15.1).
3. A remote requester asks the owner's peer, by `info_hash`, to materialise the content.
4. The owner's **client** (which holds the key) mints the provider link for the owner's own account and hands it to the owner's daemon over local IPC — today's flow (`debrid.go:430-566`; `api.proto:1065-1075`).
5. The owner's daemon fetches on the owner's device, verifies BEP 52 pieces (`debrid_ingest.go:836-1005`), and seeds on `publicClient` with `NoUpload=false` (`swarm_engine.go:319-337`).
6. The requester joins the public swarm as for any external torrent and streams via the existing `OpenExternalPublicStream` + loopback HTTP Range path (`grpc_server.go:622-660`; `http_stream.go:291-370`).
7. Nothing about the account, the key, or the signed URL leaves the owner's host.

### 1.4 Top constraints (the design must not violate these)

1. **No credentials in the daemon.** Provider keys remain in the client; the daemon only receives a short-lived signed URL over loopback (constraint 1 of the milestone brief).
2. **No requester-supplied URL, host, header, tracker or magnet.** Requests are hash-first, plus an optional hash-verified metainfo blob (§9).
3. **No provider URL, signed link, or token to any peer.** Peers only learn a swarm address and status categories.
4. **Requester-side verification is mandatory and native.** The gateway is never a trust anchor; BitTorrent verifies pieces.
5. **Public reciprocity.** Both the gateway and the requester keep `publicClient` uploading (`NoUpload=false`, `Seed=true`); no leech-only path.
6. **Group isolation.** The source role never receives `GroupSecret`, group IDs, catalogues or membership; requests are hash-only. The hash itself may become visible in the public swarm — accepted trade-off, analysed in §12.4.
7. **Off by default, per-provider opt-in, bounded.** Budgets, queues and caps keep the owner's provider spend predictable; the owner can disable instantly.

### 1.5 What would change this recommendation

| # | Trigger | Current position |
| :--- | :--- | :--- |
| T1 | The owner's provider issues a warning/suspension attributable to source usage | Disable the feature for that provider; re-open the decision. |
| T2 | A legal review concludes that remote-triggered fetches are not "personal use" under the owner's provider terms (§13) | Fall back to owner-initiated fills only (Option E+pre-cache) or stop. |
| T3 | The public-swarm privacy exposure is judged unacceptable | Build the deferred D1 relay variant instead, with its own review. |
| T4 | The fill path cannot keep provider calls bounded (budgets/queue untestable) | Do not ship; the owner's account is the risk bearer. |
| T5 | Cache/seed retention cannot be reconciled with the existing TTL/LRU GC without breaking serving | Ship with explicit retention semantics first (Phase 2 gate). |

---

## 2. Verified State of the World

All claims in this section were re-derived from the current trees. Absence claims are backed by commands. Anything unverified is moved to §19.

### 2.1 Today's client-mediated Debrid flow (verified, condensed)

| # | Step | Evidence |
| :--- | :--- | :--- |
| 1 | Client stores provider config and token; token never logged/returned to QML; settings file written `0600`; **no encryption at rest** in the client. | `peerpolis-music/go/internal/config/settings.go:98-106, 490-507, 583`; `paths.go:113` |
| 2 | Provider adapters call the provider with `Authorization: Bearer <token>`, map status to category errors, and rate-limit to ~1 req/s (burst 2) per provider. | `peerpolis-music/go/internal/resolvers/debrid_providers.go:67-81, 92-109, 207-228, 246-300` |
| 3 | Client mints a provider link: direct HTTPS URL + required headers; the type documents "URL is a secret". | `debrid_providers.go:57-63`; `debrid.go:430-566` |
| 4 | Client calls `OpenDebridPublicStream` over **local** gRPC with `info_hash`, `magnet_uri`, `trackers`, `file_index`, `file_path`, `size_bytes`, `https_url`, `mime_type`, `http_headers`. | `peerpolis/proto/peerpolis/v1/api.proto:1065-1075`; `peerpolis/internal/api/grpc_server.go:1777-1813` |
| 5 | The local gRPC listener is a unix socket (0600) or loopback TCP with **no application-layer auth**; it is a same-user trust boundary. | `grpc_server.go:150-198`; `SPEC.md:379-390` |
| 6 | Daemon URL/header hygiene: HTTPS required (loopback HTTP only in tests), no embedded credentials, header grammar/denylist, redirect chain bounded, cross-origin sensitive headers stripped. | `peerpolis/internal/data/debrid_ingest.go:1980-2018, 2041-2073, 2110-2143` |
| 7 | Daemon probes size, streams into `storage/stream_cache/debrid/<info_hash>/<file_index>/data.bin`, 64 KiB blocks, 2 fetch workers, head/tail priority, 2 MiB read-ahead, 5-attempt block budget. | `debrid_ingest.go:33-47, 334-342, 440-478, 570-640, 642-716, 1751-1768` |
| 8 | Torrent is added **only** to `publicClient`; `NoUpload=false` and `Seed=true` are non-negotiable. `privateClient` is `NoDHT`/no trackers/no PEX/`DisableWebseeds` and accepts only authenticated `ISOLATED` transports. | `debrid_ingest.go:160-165, 330-332`; `swarm_engine.go:101-102, 160-171, 286-345, 377, 800-804` |
| 9 | Pieces are verified against BEP 52 hashes as they land; missing v2 piece layers are derived from the fully ingested file after matching the file root; only then `markSeeding`. | `debrid_ingest.go:836-929, 934-1005, 1046-1065` |
| 10 | Playback is a **loopback** HTTP Range endpoint `/stream/external/{info_hash}/{file_index}`; non-loopback binds are refused. | `http_stream.go:67-100, 106-155`; `grpc_server.go:1805` |
| 11 | Transfer lifecycle (status, cancel, cache reclamation) exists; cache defaults 512 MiB / 1800 s; `CleanStreamCache` evicts expired then LRU; `.peerpolis-storage` marker protects managed roots. | `transfer_close.go:324-361`; `config.go:19-22, 311-314`; `streamer.go:535-624`; `gc.go:310-390`; `storage_layout.go:17-18` |
| 12 | `peer_accounting` credits uploads **only** through pool leases for group swarms; external/Debrid uploads earn nothing. | `migrations/001_init.sql:149-157`; `contract/engine.go:1574-1612`; `accounting.go:176-247` |
| 13 | The daemon is provider-neutral: zero provider names, clients, domains or credential store. | `grep -rniE "real-debrid\|realdebrid\|torbox\|alldebrid" peerpolis/internal peerpolis/pkg peerpolis/proto peerpolis/cmd` → **0 hits** |

### 2.2 The "just another source" data plane already exists

This is the load-bearing technical insight of R2: **the protocol already knows how to consume a torrent from untrusted sources, including HTTP webseeds and explicit peer addresses.**

| Capability | Evidence |
| :--- | :--- |
| A verified Debrid ingest **already seeds the content reciprocally to the public swarm**. Once `markSeeding` runs, any BitTorrent peer (including a PeerPolis peer) can download it with no Debrid gateway protocol at all. | `debrid_ingest.go:1046-1065`; `swarm_engine.go:319-337` |
| The requester already has an **external public stream** path: join a public torrent and serve a local Range stream with head/tail priority and read-ahead. | `peerpolis/internal/data/external_public.go:275-520`; `grpc_server.go:622-660`; `http_stream.go:291-370` |
| The external torrent spec supports **HTTP webseeds** (the "HTTP source" analogy) and copies them into the torrent spec; only `privateClient` disables webseeds. | `external_public.go:1160-1179`; `swarm_engine.go:291` |
| The engine can be pointed at a **direct peer** via a magnet `x.pe` peer address; this is parsed and tested. | `external_public.go:912-994` (magnet parse); `external_public_test.go:82-84, 375`; `SWARM_VISIBILITY` semantics in `SPEC.md:62-90` |
| `GetNodeStatusResponse` exposes the public BT listen address, which a gateway can hand to a requester as a swarm hint. | `api.proto:480-499` (`public_bt_addr = 10`) |
| Metainfo can be pre-seeded from a local manifests file, so a fill does not depend on DHT availability once metainfo is known. | `debrid_ingest.go:1385-1414` (`loadDebridMetaInfo`) |

**Consequence:** R2 does **not** need a byte-relay protocol, a new streaming format, or new requester-side verification code. It needs (a) a small control-plane request, (b) a client-assisted fill, (c) per-provider opt-in and budgets, and (d) a retention/eviction fix so a seeding source is not garbage-collected out from under remote peers.

### 2.3 What does not exist yet

| Gap | Verification |
| :--- | :--- |
| No way for a peer to ask another peer to materialise a hash on demand | No such p2p protocol; only four protocols registered (`AGENTS.md:66-70`) and none is Debrid/source-related |
| No per-provider "serve as source" setting | Client settings have provider entries but no serving policy (`settings.go:100-113`) |
| No client↔daemon bridge for "an external peer asked for this hash, please fill it" | No RPC/event exists; the daemon cannot mint a provider link by itself |
| No gateway discovery | Manual configuration would be required; no DHT/PEX capability advertisement exists |
| No accounting for external uploads | §2.1 #12 |
| No retention semantics for a *served* cache | `CleanStreamCache` protects local readers (`streamReaders`) and treats idle Debrid streams as evictable after the TTL; remote BT uploaders are not counted (`streamer.go:535-624`) |
| No `peerpolis/docs/` | `ls peerpolis/docs` → ENOENT |
| No gateway RPC/proto | 67 `rpc` declarations in `api.proto`; `grep -ni gateway proto/*.proto` → 0 hits |
| UI M26 is provisional/blocked | `peerpolis-music/SPEC.md:594-599` |

### 2.4 What the design can reuse

* The entire **client credential + link-mint** path (`debrid.go:430-566`), unchanged.
* The entire **ingest + verify + public-seed** path (`debrid_ingest.go:836-1065`), unchanged.
* The entire **requester streaming** path (`external_public.go:275-520`; `http_stream.go`), unchanged.
* Framing precedent for the small control protocol: uvarint length + protobuf, 4 MiB cap (`dag_sync.go:29, 53-69`).
* Device identity for request authentication: `DeviceCertificate` (`core.proto:11-21`), verified the same way group sync does (`dag_sync.go:170-210`).
* Signed, expiring out-of-band tokens for optional allowlisting: invite-token pattern (`invite.go:21-66`).
* Cache ownership markers, GC protection and transfer cancellation (`storage_layout.go:17-18`; `gc.go:310-390`; `transfer_close.go:324-361`).

---

## 3. Problem Statement & User Stories

### 3.1 The backlog idea, as clarified

The backlog (`TODO.md:3`) asks that a peer with a configured Debrid provider optionally act as a gateway/super-peer: cache requested content and send it to requesting peers; possibly answer search requests from the provider. R2 keeps the **cache-and-serve** part, treats the Debrid account as strictly personal, and drops the search-proxy part (§7.5).

### 3.2 Personas

| Persona | Scenario | Does the source role help? | Status |
| :--- | :--- | :--- | :--- |
| **P1 — Owner/seedbox** | Alice has a Debrid key on a home machine that is online most of the day. She opts in, per key, to fetch and seed content other peers request. She pays a bounded amount of provider quota and bandwidth. | Yes: her existing provider subscription becomes useful to the network, without sharing anything. | **Primary persona.** |
| **P2 — Requester** | Bob finds an album in a public indexer that has no seeders. He asks Alice's peer (manually configured) to materialise it; once Alice's daemon verifies it, Bob streams it via the normal swarm path and seeds it back. | Yes: turns a dead torrent into a live source. | **Primary persona.** |
| **P3 — Household/friend sharing** | Several people share one account. | Not supported and not the model; account sharing is out. | **Rejected (§13).** |
| **P4 — Reseller** | Someone operates a public provider gateway on a VPS. | Out of scope and explicitly discouraged (provider terms, deployment bans). | **Rejected.** |

### 3.3 What breaks today

1. A dead/hard-to-find torrent cannot benefit from another user's provider subscription without that user manually playing it first and hoping it stays cached.
2. Provider-ingested cache is ephemeral (512 MiB / 30 min defaults) and is not intentionally kept alive as a source.
3. There is no way to ask a provider-enabled peer for a specific hash; every user needs their own key for provider-speed access.
4. There is no requester UX to prefer/prefer-not a "Debrid source" peer vs the open swarm.

### 3.4 Non-goals

* Sharing an account, a key, a signed URL, or provider capacity with another person.
* Reselling, white-labelling, or running a public VPS gateway.
* Remote search or provider catalogue browsing by requesters.
* Provider clients or credential stores in the daemon.
* Group-scoped gateway authorization or any access to `GroupSecret`/catalogues.
* A new streaming/relay protocol in this first version.
* Any change to `VERSION`, `.proto`, migrations, or dependencies in this milestone.

---

## 4. Options Analysis

### 4.1 Option A — Provider clients inside the daemon

**Architecture [REJECTED].** Provider adapters + token store in `peerpolisd`; the daemon mints links itself.

| Dimension | Assessment |
| :--- | :--- |
| Credential flow | Token in daemon config/DB → requires an encrypted secret store and violates constraint 1; local compromise leaks every key. |
| Benefit for D2 | None: D2 works with the client-held key and the existing local RPC. |
| Cost | High (three adapters, secret store, migrations, API churn). |
| Verdict | **Reject.** Adds risk without adding capability. |

### 4.2 Option B — Credential sidecar

**Architecture [REJECTED for now].** A separate `peerpolis-debridd` process owns keys and mints links; daemon/client call it over loopback.

| Dimension | Assessment |
| :--- | :--- |
| Credential flow | Better isolation than A; tokens never in the daemon. But a new privileged process, new IPC, new packaging, new lifecycle, and the loopback API still accepts/hands URLs. |
| Benefit for D2 | Solves "client must be online for fills"; otherwise unnecessary complexity. |
| Cost | Very high (supervision, secret store, installers, updates). |
| Verdict | **Reject now.** Revisit only if headless/seedbox operation becomes a requirement; then the sidecar is the right shape. |

### 4.3 Option C — Requester-credential gateway

**Architecture [REJECTED — the exact thing R2 forbids].** The requester mints the provider link with *its* key and sends it to the gateway; the gateway fetches with the requester's account.

| Dimension | Assessment |
| :--- | :--- |
| Credential flow | The requester's signed URL (a bearer capability) travels to another machine → **account sharing** in substance, plus credential reflection risk. |
| Provider terms | Violates every provider's sharing/access clauses; R2 explicitly rejects this. |
| Verdict | **Never build.** |

### 4.4 Option D — Owner-account source peer (chosen family)

Both sub-variants keep the account private to the owner; they differ in the **data plane**.

#### D1 — Direct relayed byte stream (deferred)

**Architecture [DEFERRED].** A `/peerpolis/debrid/1.0.0` stream relays bytes directly from the owner's verified cache to the authorized requester, with credit-based backpressure and custom framing.

| Dimension | Assessment |
| :--- | :--- |
| Credential flow | Same as D2: owner's client only; no URL/token to peers. |
| Privacy | Better than D2: the requester does not join a public swarm; only the two peers see the transfer. |
| Security | Larger surface: new byte stream, framing, flow control, cancellation, per-requester authorization, custom verification path (and the requester must verify, because the gateway is untrusted). |
| Cost | High (new protocol + streaming + tests); duplicates BitTorrent's verification and transport. |
| Verdict | **Defer.** The privacy gain may justify it later; it is not needed for the feature's first version. |

#### D2 — Public-swarm source peer (recommended)

**Architecture [RECOMMENDED].** A small control request asks the owner's peer to materialise a hash. The owner's client mints the link for its own account; the daemon ingests, verifies, and seeds on the public plane; the requester downloads via the existing external-public-stream path. "Debrid becomes just another source, like an HTTP source."

| Dimension | Assessment |
| :--- | :--- |
| Credential flow | Token and URL never leave the owner's host; the only cross-host message is a hash request. |
| Trust boundary | Both sides are normal BitTorrent peers; verification is native; the gateway cannot poison (hash check). |
| Privacy | Weakest point: the requester joins a public swarm, revealing IP+hash to DHT/trackers/peers (same as any public torrent), and the owner sees the requester's `UserID`/IP on the control stream. Documented in §12. |
| Provider risk | The owner's account fetches content because another peer asked; the owner's interpretation (personal download on own device, ordinary seeding afterwards) is recorded in §13, with residual risk noted. |
| Cost | **Lowest**: no new data plane, no new verification, minimal protocol, reuses M11/M14 components. |
| Verdict | **Chosen.** |

### 4.5 Option E — No source role

**Architecture [FALLBACK].** Keep today's flow; do not add request/opt-in/fill. The backlog item is not delivered.

| Dimension | Assessment |
| :--- | :--- |
| Risk | Lowest. |
| Value | None for the backlog. |
| Verdict | **Fallback only**, if T1–T5 in §1.5 occur. |

### 4.6 Credential-flow summary

| Option | Who holds the key | Where the signed URL travels | What a malicious peer can extract |
| :--- | :--- | :--- | :--- |
| A daemon client | Daemon (new secret store) | Inside daemon | Everything the daemon holds on local compromise |
| B sidecar | Sidecar store | Sidecar → daemon over loopback | Loopback/local compromise only |
| C requester-credential | Requester's client | **Requester → gateway → provider** | **The requester's account capability** |
| D1/D2 owner source | **Owner's client** | Owner's client → owner's daemon (loopback) | Nothing account-related; at most a hash request |
| E none | Owner's client | Loopback only | Nothing |

---

## 5. Decision Matrix

Weights are judgment calls; scores are 1 (worst) to 5. **Option E is the safe fallback but fails the required capability, so the matrix selects among build options; E is shown for comparison.**

| Criterion | Weight | A daemon client | B sidecar | C requester-cred | D1 relay | D2 swarm source | E no source |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Provider-terms exposure | 20 | 3 | 3 | 1 | 3 | 3 | **5** |
| Privacy & group isolation | 15 | 3 | 3 | 1 | 4 | 3 | **5** |
| Public reciprocity / no-leech | 15 | 3 | 3 | 1 | 3 | **5** | **5** |
| Security (secrets, SSRF, verification) | 15 | 1 | 3 | 1 | 3 | **4** | **5** |
| Simplicity / cost (5 = cheapest) | 15 | 2 | 1 | 2 | 2 | **5** | **5** |
| Delivers the requested capability | 10 | 3 | 3 | 2 | 3 | **4** | 1 |
| Operational burden (5 = lowest) | 10 | 3 | 2 | 1 | 2 | **4** | **5** |
| **Weighted score** | **100** | **2.55** | **2.60** | **1.25** | **2.90** | **3.95** | **4.60** |

**Justification.** D2 wins among buildable options because it reuses the existing verified data plane and therefore scores highest on reciprocity, security and simplicity; its weakness is that the requester joins a public swarm (privacy 3) and the owner still bears provider risk (3). D1 is more private but duplicates transport and verification for a first version. E is risk-free but does not deliver the backlog capability the owner has asked to design. Option C is the floor.

**Cost estimate (rough, no code):** D2 = new client settings + one client↔daemon bridge + one small p2p control protocol + fill coordinator + budgets/queue + retention fix + UI + tests. D1 adds a byte-stream protocol, flow control, and a requester-side verification path (roughly +70 % on top of D2).

---

## 6. Recommended Architecture

### 6.1 Roles and trust boundaries

```
 OWNER HOST (trusted, single user)                                   REQUESTER HOST (trusted, single user)
 ┌──────────────────────────────────────────────────────────────┐    ┌──────────────────────────────────────────────┐
 │ peerpolis-music (client)                                     │    │ peerpolis-music (client)                     │
 │   ├ provider keys + per-key "serve" toggle + budgets         │    │   ├ manual source-peer list                  │
 │   ├ provider adapters / link mint (existing)                 │    │   └ "request this hash from peer" action     │
 │   │                                                          │    │                                              │
 │   ▼ local gRPC (loopback; existing + new bridge)             │    │   ▼ local gRPC (existing + request RPC)      │
 │ peerpolisd                                                   │    │ peerpolisd                                   │
 │   ├ fill coordinator + policy + budgets + queue              │    │   ├ source-request client                     │
 │   ├ existing Debrid ingest → verify → publicClient seed      │    │   ├ existing external-public-stream path     │
 │   └ existing transfer/cache/GC                               │    │   └ existing transfer/cache/GC                │
 └───────────────┬──────────────────────────────────────────────┘    └───────────────┬──────────────────────────────┘
                 │  /peerpolis/debrid/1.0.0 (small control stream: hash request/status/cancel)                 │
                 └──────────────────────────────────────────────────────────────────────────────────────────────┘
                 │  public BitTorrent data plane (publicClient, NoUpload=false)  ── hash ▸ requester verifies ▸ seeds back
                 ▼
        provider HTTPS (owner's account, owner's IP only)
```

**Trust boundary.** Cross-host communication is (a) a hash-only control stream and (b) ordinary public BitTorrent. Neither carries credentials, provider URLs, account data, group IDs, or a custom byte format. The only privileged trust is the existing local one between client and daemon on each host.

### 6.2 Fill flow (the core sequence)

```
Requester client          Requester daemon             Owner daemon                    Owner client                 Provider
     │                          │                          │                               │                          │
     │--play/request hash------>│                          │                               │                          │
     │                          │--SourceRequest(hash,---->│                               │                          │
     │                          │  file_index, metainfo?,  │--policy/budget/dedupe check   │                          │
     │                          │  nonce, cert)            │                               │                          │
     │                          │                          │--fill event (local RPC)------>│                          │
     │                          │                          │                               │--per-key toggle on?      │
     │                          │                          │                               │--mint link (own key)---->│
     │                          │                          │<--OpenDebridPublicStream(URL)--│                          │
     │                          │                          │--ingest + verify pieces------>│                          │
     │                          │<--SourceStatus(queued/---│--publicClient seed (NoUpload) │                          │
     │                          │   fetching/verified)     │                               │                          │
     │                          │--OpenExternalPublicStream(hash, x.pe=owner public BT addr) │                          │
     │                          │<========= public BitTorrent bytes (verified by BT) ========│                          │
     │<--loopback HTTP Range----│                          │                               │                          │
```

### 6.3 What runs where

| Component | Host | New? |
| :--- | :--- | :--- |
| Provider adapters, link mint, per-key toggle | Client | Toggle is new; adapters exist |
| Fill coordinator, policy, budgets, queue, dedupe | Daemon | **New** |
| Client↔daemon fill bridge (owner side) | Both | **New local RPC/event** (draft) |
| Request protocol `/peerpolis/debrid/1.0.0` | Daemons | **New** (draft §7) |
| Ingest / verify / public seed | Daemon | Existing (`debrid_ingest.go`) |
| Data plane | Daemon | Existing public BitTorrent (`publicClient`) |
| Requester external stream | Daemon | Existing (`external_public.go`) |
| Retention/eviction for served sources | Daemon | **New behaviour** (§11.5) |
| UI (owner toggle, requester request) | Client | **New** (UI M26, §15) |

### 6.4 Dual-client / isolation interaction (D6)

* The fill always uses `publicClient` only, exactly like today's M11 ingest (`debrid_ingest.go:160-165, 330-332`); `privateClient` is never touched.
* The requester's external stream is also `publicClient` only (`external_public.go:275-520`).
* No `GroupSecret`, group ID, channel data or membership is exchanged; the request is hash-only. The source peer does not join the requester's groups.
* **Accepted trade-off (explicit):** the hash and both peers' IPs become visible in the public swarm, exactly as for any public torrent, and the same kind of trade-off is already documented for hybrid bridges in `SPEC.md:88-90`. The source role does not create a new class of leak, but it does make public-swarm participation *on demand* easy; §12 records it.

### 6.5 Why not a byte relay in v1

A relay would avoid the public-swarm exposure but requires: a new streaming protocol, credit-based flow control, cancellation propagation, per-requester authorization, and a requester-side BEP 52 verifier — duplicating what BitTorrent already does. It is the right direction **if** privacy becomes the dominant requirement (Option D1), and this document keeps it as the deferred Phase 4 (§16). For the clarified model ("Debrid as just another source"), D2 is strictly simpler and reuses tested code.

---

## 7. Control Protocol Design (NON-NORMATIVE DRAFT — must not become a `.proto` before approval)

> **Status: DRAFT.** No message may be added to `peerpolis/proto/peerpolis/v1/`, no RPC registered, and no stream handler installed before G1 (§16). The data plane is **not** part of this protocol: bytes travel over the ordinary public BitTorrent swarm.

### 7.1 Scope

| In scope (proposed) | Out of scope (rejected) |
| :--- | :--- |
| Ask a peer to materialise a specific `info_hash` from its Debrid source; receive queued/fetching/verified/expired status; cancel. | Byte relay, streaming, range requests, flow control (BitTorrent owns these). |
| Optional hash-verified metainfo so the owner can verify/seed offline. | Requester-supplied URL, host, header, tracker, magnet, group ID, search query. |
| DeviceCertificate authentication; optional allowlist grants. | Account/credential/key exchange in any direction. |
| Request limits, budgets, queue, dedupe, error categories. | Provider identity, plan, quota, or URL disclosure. |

### 7.2 Transport, framing, version negotiation

* **Stream ID:** `/peerpolis/debrid/1.0.0` **[PROPOSAL]**, registered alongside the four existing protocols (`peerpolis/AGENTS.md:66-70`) only after approval.
* **Framing:** `uvarint(payload_len) || payload`, hard cap **4 MiB** per frame (same shape as `dag_sync.go:29, 53-69`). Control messages are capped at **64 KiB**; the optional metainfo message is capped at **2 MiB**.
* **Payload:** a JSON `SourceMessage` envelope (`{"t":<type>,"p":<payload>}`). The sync plane already uses JSON inside its framed envelope (`dag_sync.go:62-79`), so the source role needs no new protobuf schema; fields below are a sketch.
* **Version negotiation:** `Hello.versions[]`; the responder picks the highest common version and echoes it. No overlap → `PROTOCOL_VERSION_UNSUPPORTED`. Unknown message types close the stream.
* **No compression, no encryption at this layer.** libp2p already provides an authenticated, encrypted channel; compressing before verification is a decompression-bomb risk.
* **Metainfo is data, not trust:** it is accepted only after its infohash matches the request (§9.6). The control stream never carries provider URLs or file contents.

### 7.3 Authentication

1. The requester sends `Hello{versions, requester_device_cert, optional_grant, client_nonce, issued_at_ms}`.
2. The owner's daemon verifies the `DeviceCertificate` (user signature over device fields, node key equals the libp2p peer key, device not expired) using the same checks as sync (`dag_sync.go:170-210`; `core.proto:11-21`), and derives `requester_user_id`.
3. If the owner's policy is `allowlist`, an owner-signed grant (§9.2) must name `requester_user_id`, be unexpired, and cover the request. If the policy is `open`, the certificate alone is sufficient.
4. The owner replies `HelloAck{version, session_id, gateway_peer_id, policy{max_file_bytes, max_concurrent, max_requests_per_min, budget_remaining_hint}, server_nonce}`. No provider, account, plan, URL or quota figure beyond the budget hint.
5. **Anti-replay:** `client_nonce` (16 bytes) plus `issued_at_ms`; reject `|now − issued_at| > 10 min` (precedent `maxPrivatePEXClockSkew`, `group_manager.go:31`). Each `SourceRequest` carries `request_id` (16 random bytes) and is bound to the session nonce.
6. **No group secret, no envelope.** The channel is libp2p-authenticated; the source role is not a group role.
7. **Limitation [ASSUMPTION]:** the owner's daemon cannot check global device revocation (it has no group revocation list; cf. `dag_sync.go:182-190`). Short sessions and the owner's ability to disable/deny compensate; if this is unacceptable, authorization needs a different design.

### 7.4 Message set (sketch)

| Message | Dir. | Fields | Cap | Semantics |
| :--- | :--- | :--- | ---: | :--- |
| `Hello` | R→O | `versions[]`, `requester_device_cert`, `grant` (optional), `client_nonce`, `issued_at_ms` | 16 KiB | Open session, prove identity (+ authorization). |
| `HelloAck` | O→R | `version`, `session_id`, `gateway_peer_id`, `policy{...}`, `server_nonce` | 4 KiB | Negotiated limits; never provider data. |
| `SourceRequest` | R→O | `request_id`, `info_hash` (40/64 lowercase hex), **`file_index` (required)**, `expected_size` (optional), `metainfo` (optional), `signature` | 2 MiB | Ask the owner to materialise one file of this hash. |
| `SourceAccepted` | O→R | `request_id`, `state = QUEUED`, `queue_position`, `eta_ms` | 1 KiB | Accepted into the bounded queue. |
| `SourceRejected` | O→R | `request_id`, `reason`, `retry_after_ms` | 1 KiB | Category only. |
| `SourceStatus` | O→R | `request_id`, `state`, `verified_bytes` (optional), `swarm_hint{peer_addrs[]}` (optional), `metainfo` (optional) | 2 MiB | QUEUED / FETCHING / VERIFIED / SEEDING / EXPIRED / FAILED / CANCELLED; optional metainfo echo for a cold requester. |
| `CancelSource` | R→O | `request_id` | 256 B | Requester withdraws interest. |
| `Close` | both | `session_id` | 256 B | Graceful close. |

`state` values: `QUEUED`, `FETCHING`, `VERIFIED` (all wholly-inside pieces verified; seeding), `SEEDING` (same as VERIFIED when uploads are observed), `EXPIRED` (retention/TTL), `FAILED`, `CANCELLED`, `REJECTED`.

**`swarm_hint.peer_addrs`** contains the owner daemon's own public BitTorrent listen address(es) (e.g. from `GetNodeStatusResponse.public_bt_addr`, `api.proto:490`), so the requester can build a magnet with `x.pe=<addr>` (parsed and tested at `external_public.go:912-994`; `external_public_test.go:375`). It may be empty when NAT traversal is unavailable; the requester then relies on DHT/trackers/PEX. The hint is **not** a tracker and is validated by the requester (public address only, never loopback/private).

### 7.5 Search proxy — REJECTED

The clarified model only needs hash-based source requests; remote search is not part of it.

| Reason | Evidence / argument |
| :--- | :--- |
| Results are unauthenticated | Existing search returns publisher-signed `ContentManifest` stubs (`core.proto:123-140, 249-255`); a source peer cannot truthfully sign "the provider has this", so it could fabricate availability. |
| Provider API budget | Remote queries would spend the owner's provider rate limits (RD 250 req/min; TorBox 300 req/min + 60 uncached creates/hour; AllDebrid 12 req/s — §13). |
| Interest leak | Queries are sensitive; the owner would learn what requesters want. |
| Already covered client-side | The client merges local/group/Torznab/Stremio/subprocess candidates and provider availability (`peerpolis-music/go/internal/resolvers/debrid.go:430-566`). |
| Not needed | The requester already has a hash from its own search; it asks for that hash. |

**Rejected alternatives:** hashes-only results (fabricable), gateway-signed availability stubs (proves speech, not truth), provider-API relay (automated multi-user access). If the owner later wants a *super-peer search*, it must be a separate opt-in design with its own privacy and rate-limit review.

### 7.6 State machine

```
             Hello               SourceRequest            accepted
  INIT ─────────────► AUTHED ───────────────► REQUESTED ─────────────► QUEUED
    │                   │                        │                       │
    │ reject            │ reject                 │ reject                │ fill starts
    ▼                   ▼                        ▼                       ▼
  FAILED ◄──────────────┴────────────────────────┴────────────────── FETCHING
    ▲                                                                     │
    │                                             all pieces verified     ▼
    └──────── Error / timeout / cancel / GC ◄──────────────────────── VERIFIED/SEEDING
                                                                          │
                                                           retention/TTL  ▼
                                                                       EXPIRED
```

Server-side invariants:

* One active `SourceRequest` per session at a time; one fill per `(info_hash, file_index)` globally (dedupe); additional requesters attach to the same fill. Multi-file content (e.g. an album) is requested as one session per file, bounded by the client's concurrency.
* The queue is bounded; the budget is checked **before** enqueueing.
* `SourceStatus` is pushed on transitions and at least every 5 s while `FETCHING`.
* `CancelSource` is idempotent; a fill with no remaining requesters may continue if the owner wants it retained, otherwise it is cancelled after the grace period.

### 7.7 Timeouts & cancellation

| Timer | Default | On expiry |
| :--- | ---: | :--- |
| Handshake | 10 s | Reset stream. |
| Request acknowledgement | 10 s | `SourceRejected{INTERNAL}`. |
| Queue residence | 10 min | `SourceStatus{EXPIRED}` before any provider call. |
| Fill (provider fetch to verified) | 30 min | Cancel ingest, `SourceStatus{FAILED}`. |
| Status heartbeat | 5 s | Requester may close; owner continues/aborts per policy. |
| Cancel grace | 5 s | Force close (mirrors the 5 s teardown wait in `debrid_ingest.go:2489-2505`). |
| Session lifetime | 60 min | Close; requester reopens. |
| Timestamp skew | ±10 min | `UNAUTHORIZED`. |

Cancellation semantics: cancelling the **request** stops interest, not necessarily the fill. The fill is cancelled when no requester remains **and** the owner's retention policy does not keep it. Provider calls already in flight are cancelled through the existing ingest context, which frees the provider connection and block workers (`debrid_ingest.go:480-501, 2443-2530`).

### 7.8 Error taxonomy

Category-only, never provider identity: `UNAUTHORIZED`, `POLICY_DENIED`, `QUOTA_EXCEEDED`, `BUDGET_EXHAUSTED`, `INVALID_HASH`, `INVALID_METAINFO`, `FILE_TOO_LARGE`, `QUEUE_FULL`, `SOURCE_OWNER_OFFLINE`, `PROVIDER_UNAVAILABLE`, `PROVIDER_RATE_LIMITED`, `PROVIDER_NO_CACHE`, `TIMEOUT`, `CANCELLED`, `INTERNAL`.

Text must never contain a provider name, host, base URL, signed URL, account label/plan, remaining provider quota, or response body. This mirrors `safeDebridErrorMessage` (`debrid_ingest.go:2146-2172`) and prevents provider/account probing by requesters.

### 7.9 Wire sketch (pseudocode, not a schema)

```text
// NON-NORMATIVE. JSON body inside one uvarint-length frame.
// {"t":"hello","p":{"versions":[1],"device_cert":"<b64>","client_nonce":"<b64>","issued_at_ms":0}}
// {"t":"hello_ack","p":{"version":1,"session_id":"...","peer_id":"...","max_file_bytes":0,"peer_addrs":[]}}
// {"t":"request","p":{"request_id":"...","info_hash":"<40|64 hex>","file_index":0,"expected_size":0,"metainfo":"<b64>"}}
// {"t":"accepted","p":{"request_id":"...","queue_position":0}}
// {"t":"rejected","p":{"request_id":"...","reason":"CATEGORY","retry_after_ms":0}}
// {"t":"status","p":{"request_id":"...","state":"VERIFIED","verified_bytes":0,"peer_addrs":[],"metainfo":"<b64>"}}
// {"t":"cancel","p":{"request_id":"..."}}
// NO url, host, header, tracker, magnet, group_id, file_path, mime, search fields.
```

---

## 8. Content Verification & Trust (D4)

### 8.1 Two verifiers, no trust anchor

1. **Owner-side (before seeding):** the existing ingest verifies every piece against the torrent metainfo and only marks/upload pieces that verify (`debrid_ingest.go:836-1065`). For v2 torrents without piece layers it derives the Merkle roots from the fully ingested file after matching the file root; until then it does not claim those pieces (`debrid_ingest.go:934-1005`).
2. **Requester-side (during download):** the ordinary BitTorrent engine verifies every piece against the metainfo it holds; a wrong byte is rejected by the protocol before the player can read it. The requester never trusts the source peer.

**The gateway is never a trust anchor.** There is no "trusted source" mode, no bypass, and no custom verification in the control protocol.

### 8.2 What the requester must have

* The metainfo (`info_hash` + piece hashes). It may come from the requester's own search/indexer, from DHT, or from the owner's `SourceStatus`/metainfo message. In every case the requester **recomputes the infohash** and rejects a mismatch, so metainfo is verifiable data, not a credential.
* A file selection (`file_index`) and expected size, as today for external streams (`api.proto:618-633`).
* Public-swarm reachability: DHT/trackers, or the `x.pe` hint, or both.

### 8.3 What can go wrong, and what detects it

| Failure | Detection | Result |
| :--- | :--- | :--- |
| Wrong bytes / poisoning | BT piece hash | Piece rejected; peer dropped by the torrent engine; fallback to another source. Cannot be masked by the owner's verification. |
| Wrong metainfo | Infohash mismatch | Request rejected by the requester (`INVALID_METAINFO` locally); no download. |
| Truncation / partial file | BT piece accounting | Missing pieces remain missing; playback cannot read them; source unhelpful, not unsafe. |
| Owner claims verified but is still fetching | `SourceStatus` state | The requester may start downloading immediately; BT simply waits for pieces. Status is advisory, not trusted. |
| Owner serves a different file under the hash | Impossible: hash is the identity | n/a |
| Owner censors/stalls/refuses | Status `FAILED`/`EXPIRED` or no pieces | Fallback to another source. |
| Provider file disagrees with torrent size | Existing `ErrDebridSizeMismatch` (`debrid_ingest.go:369-371`) | Owner-side fill fails; requester gets `FAILED`. |

### 8.4 Partial progress and streaming

Because the owner's ingest verifies pieces incrementally and the torrent is live on `publicClient`, the requester can start downloading as soon as pieces verify. The requester's existing external-public-stream logic applies head/tail priority and read-ahead (`external_public.go:275-520`; `http_stream.go:291-370`), so playback starts on the first verified range. For v2-only torrents without piece layers, early piece verification is not possible until the full file is ingested and the layer is derived; in that case the fill completes before the source can serve verified pieces — a known v2 limitation, not a trust problem.

### 8.5 What verification does *not* prove

It proves what the bytes are, not that the owner behaved well: the owner can still log the request, correlate it with its provider usage, censor specific hashes, or time transfers. Those are privacy/policy risks (§12), not cryptographic ones.

---

## 9. Authorization & Request Surface (D2, D3)

### 9.1 Who may request

| Policy | Behaviour | Default |
| :--- | :--- | :--- |
| `off` | Source role disabled; no listener/policy active | **Yes (feature off)** |
| `open` | Any PeerPolis peer presenting a valid `DeviceCertificate`, subject to per-requester and global budgets | Default once the owner enables the role |
| `allowlist` | Only owner-signed grants naming a `requester_user_id`; narrower caps per grant | Optional, for owners who want tight control |

**Group membership authorization is [REJECTED]:** verifying a group envelope requires `GroupSecret`, which would make the source peer learn the catalogue/membership it must never see (constraint 6); a non-member cannot verify membership at all.

### 9.2 Optional grant (allowlist mode)

```text
SourceGrant {
  version = 1
  owner_user_id, owner_peer_id
  requester_user_id
  scope { max_file_bytes, max_requests_per_day, max_concurrent }
  issued_at, not_after, grant_id
  owner_signature   // Ed25519 over canonical fields
}
```

Exchanged out of band (pairing/invite-style string, reusing the M7 UX precedent `api.proto:63-71`). Grants carry no provider information and can be revoked locally.

### 9.3 What the owner learns about the requester (privacy floor)

**Learns:** `UserID`, device certificate (device name / public keys), libp2p PeerID, IP/transport address, requested `info_hash`, optional file index/size, timing, and request counts.

**Does not learn:** group ID/tier, catalogue, channels, membership, `GroupSecret`, provider URL/key, the requester's other activity, or whether the requester belongs to any particular group.

This floor is intrinsic to any peer that serves a request; R2 does not remove it. It is recorded for the approval.

### 9.4 Request surface (complete allowlist)

| Field | Type | Why it is safe |
| :--- | :--- | :--- |
| `version` | uint32 | Negotiation |
| `request_id`, `client_nonce`, `session_id` | 16 bytes | Correlation/anti-replay only |
| `info_hash` | 40/64 lowercase hex | Opaque identity; the owner looks it up locally |
| `file_index` | int32 (optional) | Prioritises a file inside the torrent; no path |
| `expected_size` | uint64 (optional) | Fast mismatch detection; advisory |
| `metainfo` | bytes ≤ 2 MiB (optional) | Self-authenticating via infohash (§9.6) |
| `signature` | Ed25519 (optional) | Binds the request to the device key when required |

### 9.5 SSRF boundary proof

1. The owner's daemon makes **no requester-chosen outbound connection**. Its network calls are: provider HTTPS (URL minted by the owner's client, §6.2), public BitTorrent (normal swarm traffic to peers/trackers/DHT), and the libp2p reply to the requester.
2. The request has no `url`, `host`, `header`, `tracker`, `magnet`, `path` or `group_id` field; the decoder rejects unknown body fields.
3. A tracker URL supplied by a requester would be a network destination (announce request) → SSRF, and would also collide with the M14 tracker-merge guard for existing swarms (`milestone14_guard_test.go:64-80`; `debrid_ingest.go:1347-1358`). **Trackers are never accepted.**
4. A magnet can embed `tr=` trackers, `xs=` sources and `x.pe=` peer addresses → also banned as requester-supplied.
5. The `swarm_hint` travels **owner → requester** and contains the owner's own addresses; the requester validates them as public unicast addresses (never loopback/RFC1918/link-local) before adding them to its torrent.
6. Metainfo is bytes, parsed in-process, hash-verified, size-capped, and written to the daemon's manifests dir only after verification (dedupe by hash); it creates no connection by itself.

**If the team ever relaxes this** (it should not), the minimum would be: a per-provider domain allowlist (violates provider neutrality), a dialer that resolves and pins IPs then denies private/loopback/link-local, header allowlisting, and a tracker denylist. Even then the peer becomes an authenticated proxy for arbitrary destinations. **Decision: never accept requester URLs/trackers/magnets.**

### 9.6 Metainfo as data (why it is safe)

Metainfo's hash **is** the identity. If the requester supplies it, the owner recomputes the v1/v2 infohash and rejects a mismatch; a mismatch produces `INVALID_METAINFO`. This lets the owner verify/seed when DHT is unavailable (pre-seeding `manifests/` is already supported by `loadDebridMetaInfo`, `debrid_ingest.go:1385-1414`) without creating a trust relationship or a network-destination surface. Disk safety: ≤ 2 MiB, one file per hash, never overwrite an existing different file, and refuse when the manifests dir would exceed its cap.

### 9.7 Disabling and revocation

* Turning the per-provider toggle off stops new sessions immediately; queued fills for that provider are rejected.
* An in-flight fill is cancelled on owner action or naturally ends; the owner's client can also kill the local transfer.
* Allowlist grants are revoked locally; no gossip (the source peer is not a group service and must not publish its allowlist).

---

## 10. Quotas, Backpressure, Abuse & DoS (D8)

### 10.1 Default limits (proposals; configurable)

| Limit | Default | Rationale |
| :--- | ---: | :--- |
| Source role | **off** | No provider spend until the owner opts in per key |
| Max concurrent fills (global) | 4 | Bounded provider calls, workers and disk |
| Request queue | 32 hashes | Bounded memory/status |
| Per requester concurrent requests | 2 | Prevents monopolisation |
| Per requester requests/minute | 2 (burst 4) | Anti-flood |
| Per requester requests/day | 60 | Budget fairness |
| Max file/torrent size served | 8 GiB | Provider/disk bound |
| Metainfo size | 2 MiB | Disk/parse safety |
| Daily provider budget (per provider/key) | e.g. 20 GiB **and** 50 fills | Caps account exposure; owner-configurable |
| Fill timeout | 30 min | Frees provider connections |
| Source retention | 24 h idle / per-provider bytes cap | Keeps serving without unbounded disk |
| Provider API rate | Existing client limiter (~1 req/s) | Never exceed published limits |

### 10.2 Backpressure & queueing

* The control protocol is low-volume; backpressure is queue admission + `SourceAccepted`/`QUEUE_FULL`.
* The **data plane** backpressure is BitTorrent's own (the requester's engine requests pieces; the owner's engine uploads as capacity allows). No custom credits are needed.
* Fill order: FIFO within the queue, with dedupe (one fill per `(info_hash, file_index)`) and per-requester fairness (one active request per requester when the queue is busy).

### 10.3 Cancellation and disconnect

* Requester `CancelSource`/disconnect → its interest is removed; the fill continues only if another requester is attached or the owner's retention policy keeps it.
* Owner disables the provider toggle → queued fills rejected; in-flight fills cancelled.
* Provider call timeouts are already bounded (`debridProbeTimeout`, block retries; `debrid_ingest.go:40, 570-640`); a fill that fails releases its provider connection and queue slot.

### 10.4 Abuse & DoS

| Abuse | Mitigation |
| :--- | :--- |
| Request flooding | Per-requester rate + queue cap + early `POLICY_DENIED`/`QUEUE_FULL` |
| Draining the provider budget | Global daily budget per key; `open` mode is still budget-bounded; optional allowlist |
| Disk filling via metainfo | 2 MiB cap, hash dedupe, manifests cap, verified-only writes |
| Sensitive/illegal content requests | Owner's account downloads it; budgets + allowlist + per-requester identity; owner can disable/deny; content responsibility is the owner's (§13) |
| Sybil identities | Limits are keyed to `UserID` (DeviceCert), not PeerID; global budget is the backstop; allowlist for strict owners |
| Provider probing | Category-only errors; no provider identity/URLs; no search |
| Swarm DoS | Public BitTorrent's normal peer management; no special exposure beyond being a seeder |

### 10.5 Residual abuse risk

An `open` source peer accepts budget spend from any PeerPolis peer. That is the owner's explicit choice; the daily budget is the hard bound. An owner who wants no strangers must choose `allowlist`. There is no way to verify a requester's *intent* beyond identity and quotas.

---

## 11. Accounting, Reciprocity & Cache Lifecycle (D7, D9)

### 11.1 Existing accounting facts

* `peer_accounting` is keyed by `(group_id, user_id)`; uploads are credited **only** through pool leases for group swarms (`migrations/001_init.sql:149-157`; `contract/engine.go:1574-1612`).
* External and Debrid uploads are **not** credited. R2 does not add accounting for them: the source role is an owner-funded gift, not a market.
* The Public Reciprocity Principle is a data-plane invariant: every torrent on `publicClient` must upload (`NoUpload=false`, `Seed=true`; `swarm_engine.go:319-337`; `peerpolis/AGENTS.md:23-25`).

### 11.2 No credit, and why the no-leech invariant is still satisfied

The milestone brief forbids a leech-only path. In R2, consumption is **ordinary public BitTorrent consumption**:

* The requester downloads from the public swarm and, by construction of its own daemon, keeps `publicClient` uploading (`NoUpload=false`) — it becomes a seeder of the content it consumed. That is the same defined contribution every PeerPolis public transfer already requires.
* The owner's daemon also keeps seeding the same content.
* No new credit is minted, so there is nothing to farm and no cross-group ledger change. A colluding pair gains nothing: fake requests only consume the owner's budget.

This is deliberately different from R1: the contribution is not "credits paid to the gateway", it is **reciprocal public seeding**, which the protocol already enforces locally on both daemons. A modified/malicious client can cheat this, exactly as any public-swarm peer can; that is a limitation of all BitTorrent reciprocity, not a new hole created by the source role.

### 11.3 Cache lifecycle

**What is cached.** The existing ingest cache: `storage/stream_cache/debrid/<info_hash>/<file_index>/data.bin` (0750 dirs / 0600 files, `debrid_ingest.go:334-342`) plus the swarm spill under the same root. Verified metainfo may be persisted to `manifests/<hash>.torrent` (the path already read by `loadDebridMetaInfo`, `debrid_ingest.go:1385-1414`).

**Not `group_pool`.** Provider-ingested content has unknown provenance/licence, was not consented to by any group, and is not represented by a group-signed `ContentManifest`; putting it in the donated pool would violate the Collective Benefit Principle (`peerpolis/AGENTS.md:19-22`; `SPEC.md:357-379`). The source cache is owner-local and ephemeral.

**Retention vs the current GC.** Today `CleanStreamCache` evicts idle Debrid streams after the idle TTL (default 1800 s) based on **local** readers (`streamReaders`), not remote BitTorrent uploaders (`streamer.go:535-624`). A source peer must not be evicted while it is serving remote peers. **Required design change [PROPOSAL]:** mark source-retained entries and exclude them from idle eviction until `source_retention_seconds` or the per-provider byte cap is reached; use the swarm's uploaded-byte activity (`Stats().BytesUploaded`) to defer eviction when uploads are recent. This is a small, testable change in the GC/eviction path and a Phase 2 exit criterion.

**Provider quota exhaustion.** The client surfaces the categorized provider error (rate limited/unavailable/no cache) and the fill fails with a category; the budget/cooldown prevents retry storms. No remote peer can force repeated provider calls beyond the budget.

**Restart behaviour [ASSUMPTION/limitation].** The Debrid ingest state is process-local; after a daemon restart the cached bytes remain on disk but the swarm is not re-adopted automatically. v1 behaviour: existing fills/seeding stop at restart; a requester re-requests and the owner re-fills (the daemon may reuse the verified local file only if a future resume path is built — not in this milestone). Documented in §14 and §19.

**Crash safety.** `stream_cache` and `manifests` carry the `.peerpolis-storage` marker; GC refuses unowned roots; closing tombstones prevent resurrection (`storage_layout.go:17-18, 50, 69`; `gc.go:310-390`; `debrid_ingest.go:199-206, 2443-2530`).

**Licensing/consent.** The owner is responsible for what their account fetches and seeds; the project does not donate this content to groups and does not pool it. The owner can delete the cache at any time (existing close/GC).

---

## 12. Privacy & Threat Model

### 12.1 Adversary table

| Adversary | Goal | Capability | Leak / attack | Mitigation | Residual risk |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Malicious requester** | Free provider capacity; drain budget; probe; inject data | Any PeerPolis peer with a DeviceCertificate (open mode) or an allowlist grant | Request flooding; budget exhaustion; disk filling via metainfo; probing which providers exist; requesting illegal content that the owner's account then downloads; forcing public announcement of a hash | Per-requester/per-user quotas and a global daily budget (§10); 2 MiB metainfo cap; category-only errors; hash-only requests; owner can switch to `allowlist` or off; off by default | An `open` owner will spend its budget on whoever asks first; content legality risk lands on the owner. |
| **Malicious source owner** | Censor, log, lie, fingerprint | Controls the fill and the seeding | Refusing/stalling specific hashes; logging requester IP/UserID/hash/timing; lying about `SourceStatus`; timing analysis; serving *nothing* (not poisoning — BT hashes prevent that) | Requester-side BT verification; status is advisory only; requester falls back; no trust anchor; identity of source peers is manual and revocable | The owner can always log/censor. Verification cannot prevent observation. |
| **Sybil requester** | Multiply free capacity | Many cheap identities | Split budgets across new `UserID`s/peers | Quotas keyed to `UserID` (DeviceCert) not PeerID; global daily budget is the hard cap; allowlist for strict owners | Sybil can still consume the global budget; that is the owner's chosen exposure. |
| **Colluding pair** | Farm credit, wash-trade | Source owner + requester | Fake fills; repeated requests; manufactured "contribution" | No credit exists for source traffic, so there is no economic gain; fake fills only burn the owner's provider budget; no accounting change | None beyond budget waste, which is self-inflicted by the pair. |
| **Network observer** | Correlate peers, content, provider account | Sees public-swarm IP/hash/timing; sees control-stream endpoints | **R2's main privacy cost:** the requester joins a public torrent, so its IP and the hash are visible to DHT/trackers/swarm peers; correlation of the owner's provider usage with request timing; long-term profiles | Public-swarm exposure is the same as any public torrent (accepted model); the control stream carries no content; no DHT advertisement of the *role*; optional future D1 relay for privacy-sensitive use | Traffic analysis remains; a public-swarm model cannot hide the hash/IP from swarm participants. |
| **Provider** | Enforce terms, audit, rate-limit | Sees the owner's account/IP and fetched content | Detects remote-triggered usage patterns; rate limits; suspension; audit logs | Owner opts in per key; daily budget; no account sharing; home-host deployment guidance; no credential/URL exposure; §13 risk labels | Provider may still classify remote-triggered fetch as non-personal use; the owner bears that risk. |
| **Group peer** | Learn that a member used a source peer or what content | Is a member of a group; sees group traffic | Must not learn that a member requested content from a source peer | Requests carry no group ID and use a direct libp2p stream; the source peer never joins groups; no PrivatePEX/GroupSecret involvement; content hash may be public by nature of the provider source | If the hash is also `ISOLATED` in the requester's group, the group's privacy is not leaked by the request itself, but the hash may become publicly served; the already-accepted `SPEC.md:88-90` trade-off applies. |
| **Compromised client** | Extract credentials, abuse account | Full control of the client process | Today: token theft and signed-link theft; in R2 the requester never receives either, so a compromised requester client cannot steal the owner's account; a compromised owner client is equivalent to today | Token remains in the client (unchanged blast radius); no credential crosses the network; the source role adds only a request API to the owner's daemon | A compromised owner host loses the provider key exactly as today; no new cross-user credential exposure. |

### 12.2 STRIDE (source role)

| STRIDE | Surface | Control |
| :--- | :--- | :--- |
| **S**poofing | Requester identity | `DeviceCertificate` + libp2p Noise; optional owner-signed grant. |
| **T**ampering | Metainfo, status, bytes | Infohash check for metainfo; BT piece hashes for bytes; libp2p AEAD for control frames. |
| **R**epudiation | "I asked / I served" | No credit/receipt; nothing economic to repudiate; local logs minimal. |
| **I**nformation disclosure | Provider identity, account, group data, request history | Category-only errors; hash-only requests; no provider fields; no group IDs; minimal metrics. |
| **D**enial of service | Queue, provider budget, disk, swarm | Bounded queue, budgets, size caps, rate limits, cancel; BT's own peer management. |
| **E**levation of privilege | Group plane / provider plane | Source peer never holds `GroupSecret`, never touches `privateClient`, never exposes provider clients; token stays in the client. |

### 12.3 Data-leak matrix

Legend: **—** never; **✓** yes by design; **~** conditional; **n/a** not applicable.

| Data item | Requester client | Source owner | Group peers | Provider | Public swarm / DHT | Local OS |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| Requester IP / PeerID | ✓ (own) | ✓ | — | — | ✓ (joins swarm) | ✓ |
| Requester `UserID` / device cert | ✓ (own) | ✓ | ✓ (if group member, existing) | — | — | ✓ |
| Requested `info_hash` | ✓ | ✓ | — (unless same hash is group content) | — | ✓ (public swarm) | ✓ |
| Source owner provider identity/account | — | ✓ (own client) | — | ✓ | — | ✓ (owner host) |
| Provider signed URL | — | — (daemon transiently; never to peers) | — | ✓ | — | ~ (owner daemon memory) |
| Provider key | — | — (never in daemon) | — | ~ | — | ✓ (owner client) |
| `GroupSecret` / group catalogue / membership | own groups | — | own groups | — | — | ✓ |
| Source-role participation history | ~ (its requests) | ✓ | — | ~ (usage) | ~ (traffic timing) | ✓ |

**The two unavoidable disclosures** are: the owner sees *who asked for what and when*, and the public swarm sees the requester's IP and the hash. R2 accepts both as the cost of the "Debrid as just another source" model. If either becomes unacceptable, the deferred D1 relay is the alternative, at a much higher implementation cost.

### 12.4 Group isolation analysis

* The control request carries no group ID and no group envelope; the owner cannot learn which group (if any) the requester belongs to.
* The owner never holds `GroupSecret`, never joins a requester's group, never touches `privateClient`.
* The only group-relevant leak is indirect: if a requester asks for a hash that a group also treats as `ISOLATED`, the hash may become public-source content. Two mitigations/limits: (a) the provider can only serve content that exists as a public torrent, so genuinely private group-only material cannot be materialised this way; (b) the requester already knows the hash, and the existing hybrid-bridge trade-off (`SPEC.md:88-90`) documents that a hash can become publicly derivable. The source role must **not** be extended to accept group manifests or group IDs; that is a G3 review item.

### 12.5 Privacy floor and approval

The owner is a third party that learns requester identities, content interest and timing; the public swarm learns requester IP/hash. This is a product-level privacy statement, not a bug; it belongs in the UI copy (§15) and in the G1 approval, not only in this table.

---

## 13. Legal / ToS Assessment (D12)

> **Risk assessment, not legal advice.** Quotes fetched 2026-12-05; terms change without notice. The R2 model eliminates *account sharing* and *credential/link sharing*, but it does **not** eliminate the provider's "personal use" and "file-sharing service" clauses. Per the owner's decision, there is **no provider-authorization gate**; the residual risk is recorded here so the owner can accept it with open eyes. The project must not claim provider authorization that it does not have.

### 13.1 What R2 fixes relative to a shared-account gateway

| Concern | Shared-account gateway | R2 source peer |
| :--- | :--- | :--- |
| Account sharing | Other people's traffic on one account | **Eliminated**: only the owner's own client uses the account |
| Credential/link transfer | Signed URL/token to another peer | **Eliminated**: token and URL stay on the owner's host |
| Automated access on behalf of third parties | Yes | **Reduced but not zero**: the owner's client fetches because a peer asked (see 13.3) |
| "Serving generated links to others" (RD clause) | Yes | **No**: links are never shared |
| VPS/cloud deployment | Common | **Discouraged**: home device only (see 13.4) |

### 13.2 Provider quotes relevant to the remaining risk

| Provider | Personal-use / distribution language | Rate/abuse limits |
| :--- | :--- | :--- |
| **Real-Debrid** | "The User's account is for personal use only. Only the individual who holds the account is allowed to connect on it." / "The use of this service is reserved to a strictly personal and private use." / "not allowed to resell any Premium account nor managing it for somebody else without our explicit permission." | API 250 req/min; over-limit 429 counts; "reasonable use" clause (https://real-debrid.com/terms; https://real-debrid.com/legal; https://api.real-debrid.com/, accessed 2026-12-05) |
| **TorBox** | ToS §5: no "share, or provide access to your Account, API keys, access tokens, Service capacity"; AUP §6(6): no "use the Service as a public distribution, file-sharing, piracy, indexing, discovery, or content-promotion service"; API Terms §4(8): no "file-sharing service, public download service, public streaming service, public indexing service, public content-discovery service"; Terms §2: "TorBox is not a file-sharing service and is not designed to publish, promote, or distribute content to the public." (https://torbox.app/terms, last updated 2026-11-28; https://torbox.app/policies/acceptable-use; https://torbox.app/policies/api-developer-terms) | 300 req/min per token; 60 uncached creates/hour; abuse thresholds 5/10/20/30 TB per month by plan, 15-day rolling, 3 warnings then ban; "mass account sharing"/"unauthorised reselling" flagged (https://api-docs.torbox.app/docs/rate-limits; https://support.torbox.app/en/articles/10336778) |
| **AllDebrid** | "The user account is subject to a personal use only. Only the physical owner of the account is authorized to log to the user account." / "dedicated servers / proxy / VPS / cloud service / company network are not allowed on our service." (https://alldebrid.com/tos/) | 12 req/s, 600 req/min; geo/IP blocks and new-location verification (https://docs.alldebrid.com/) |

### 13.3 The honest personal-use question

**Owner's interpretation (recorded, adopted):** the owner downloads the content onto their own device with their own account; that is the personal use. Sending the resulting bytes to another peer is ordinary BitTorrent uploading, which the provider does not govern; Debrid is only the acquisition source, like an HTTP webseed. On this reading no provider permission is required and no account is shared.

**Contrary reading (must be recorded):** the fetch is *triggered by another person's request*, so the provider can argue the account is being used to operate a file-sharing/download service for third parties — which is exactly TorBox's explicit prohibition ("not designed to … distribute content to the public"; no "public streaming service" via the API) and sits uneasily with Real-Debrid's "strictly personal and private use" and AllDebrid's "personal use only". The fact that the bytes are downloaded to the owner's disk first does not change the causal chain; a provider reviewing traffic would see repeated remote-driven fetches.

**Resolution for this milestone:** the owner has decided to treat the first reading as controlling and to accept the residual risk. This document therefore does **not** gate on provider permission, but it does not claim the providers authorise it either. Risk by provider:

| Provider | Residual risk | Recommended posture |
| :--- | :--- | :--- |
| **TorBox** | **Highest** — explicit "file-sharing service / public streaming service" clause, "distribute content to the public", plus abuse flags for mass usage | Ship the toggle with a stronger warning; default budget low; consider disabling TorBox from the source role by default until the owner explicitly accepts the specific clause. |
| **Real-Debrid** | **Medium** — personal/private-use language and anti-resale "managing for somebody else"; rate limits | Home device only; low budgets; no VPS; no link sharing (already true). |
| **AllDebrid** | **Medium** — "personal use only" plus a VPS/proxy/cloud ban | Home device only; never on a VPS; low budgets. |

### 13.4 Deployment constraints (non-negotiable for this design)

1. **Home/user device only** for the source role. Running it on a VPS/cloud host conflicts with AllDebrid's explicit ban and Real-Debrid's Remote Traffic add-on requirement; it also makes the "personal use" claim weaker.
2. **No account/key sharing, ever** — the toggle does not accept another user's key, and the protocol has no field for one.
3. **No signed links or tokens on the wire** — already enforced by the architecture.
4. **Budgets on by default** — the owner must consciously raise them.
5. **TorBox warning** at enablement; the owner must acknowledge the file-sharing-service clause before enabling TorBox specifically.

### 13.5 Copyright and operator exposure

Redistributing provider-fetched content is the same act as seeding any torrent after downloading it; the project already does this in M11. The source role makes it on demand and therefore more visible. The owner is the distributor; PeerPolis is GPLv3 software and cannot indemnify the owner. This is the same posture as running a seedbox and is recorded here so the UI can say it plainly.

### 13.6 What the project must not do

* Must not claim that providers permit this.
* Must not advertise "free Debrid access" or a resale/white-label service.
* Must not enable the source role by default or hide the risk copy.
* Must not accept requester credentials or provider links.
* Must not run the role on VPS/cloud infrastructure in documented setups.

---

## 14. Failure Modes & Operations

### 14.1 Failure matrix

| Failure | Detection | Behaviour | Requester experience | Owner action |
| :--- | :--- | :--- | :--- | :--- |
| Provider down / 5xx | `ErrDebridUnavailable` during fill (`debrid_providers.go:20-25`) | Fill `FAILED`; no cache entry; no retry storm | Fallback to swarm/other source | Retry later |
| Provider rate limited | `ErrDebridRateLimited` / 429 | Fill `FAILED` with cooldown; budget preserved | Fallback | Wait |
| Provider quota/plan exhausted | Categorized provider error | Fill fails; budget cooldown | Fallback | Renew/wait |
| Provider link expired mid-fill | Upstream 401/403 (`ErrDebridUpstream`) | Ingest fails; partial cache left to GC | Fallback | Re-request later |
| **Owner client not running** | Fill event unanswered / timeout | `SOURCE_OWNER_OFFLINE` (or `UNAUTHORIZED`/`INTERNAL`) | Fallback | Start client; or use Option B sidecar later |
| Owner daemon restarted mid-fill | Session disappears; requester timeout | Fill lost; partial bytes on disk; no auto-resume in v1 | Re-request (may re-fetch) | None |
| Cache evicted while serving | Retention/GC | Source stops serving; requester stalls/falls back | Fallback | Increase retention/budget |
| Queue full | Admission check | `QUEUE_FULL` | Retry later | Raise queue/concurrency |
| Budget exhausted | Budget check | `BUDGET_EXHAUSTED` until reset | Fallback | Raise budget or wait |
| Metainfo invalid | Infohash mismatch | `INVALID_METAINFO`; no fetch | Local error | None |
| Metainfo too large / disk full | Size caps / write errors | `INVALID_METAINFO`/`FAILED` | Fallback | Free disk |
| Swarm unreachable (NAT) | No peers/pieces | Requester times out on the external stream; `swarm_hint` may be empty | Fallback | Improve NAT traversal; the signalled addr may help when public |
| Fill timeout | 30 min watchdog | Cancel ingest, `FAILED` | Fallback | Raise timeout if legitimate |
| Requester disconnects | Stream close | Interest removed; fill continues only if others/retention | n/a | None |
| Hash mismatch at requester | BT piece hash | Peer dropped by torrent engine; not the owner's trust failure | Fallback | Investigate if recurring |
| Clock skew / replay | Timestamp/nonce checks | `UNAUTHORIZED` | Retry | None |
| Version mismatch | No common version | `PROTOCOL_VERSION_UNSUPPORTED` | Upgrade | Keep IDs versioned |
| Frame flood | Length/over-cap | Reset stream | Retry | libp2p limits |
| Feature disabled per provider | Toggle off | New requests `POLICY_DENIED`; queued rejected | Fallback | Re-enable |

### 14.2 Operational posture

* The source role is **inert by default**; one per-key toggle activates it.
* Metrics: fills queued/completed/failed by category, bytes verified/seeded, budget consumed, queue depth — no per-requester content history.
* No persistent request log by default; optional bounded local log with hashes only (never content).
* Runbook: disable a provider, revoke an allowlist grant, lower budgets, clear the source cache, rotate a key (client-side), explain a failed fill.
* Deployment guidance: home device; not VPS/cloud; keep the client running for fills (or wait for a future sidecar).

---

## 15. Client UX Contract (UI M26)

> UI M26 is currently **provisional and blocked** (`peerpolis-music/SPEC.md:594-599`). R2 gives it a concrete, smaller scope. The exact fields below are the contract the client would implement; the feature is **off by default**.

### 15.1 Owner side — per-provider "Debrid source" settings

| Field | Type / default | Copy (draft) |
| :--- | :--- | :--- |
| `debrid.providers[i].serve_as_source` | bool / **false** | "Use my own Debrid account to fetch content other peers request, so my device can seed it. My key and links never leave this device. Off by default." |
| `debrid.providers[i].source_budget_gb_per_day` | number / e.g. 20 | "Daily transfer budget for this provider. Fills stop when it is reached." |
| `debrid.providers[i].source_max_fills_per_day` | number / e.g. 50 | "Daily fill cap." |
| `debrid.providers[i].source_policy` | `open` \| `allowlist` / `open` | "Who may ask: any PeerPolis peer, or only people you grant." |
| `debrid.providers[i].source_allowlist[]` | entries: `user_id`, label, caps, expiry | "Each grant is signed by you, expiring, and revocable." |
| `debrid.providers[i].source_retention_hours` | number / 24 | "How long fetched content is kept available to seed after the last request." |
| `debrid.providers[i].source_status` | read-only | queue depth, active fills, bytes today, budget used, last error category |
| TorBox-specific acknowledgement | checkbox | "TorBox's terms describe their service as not designed for public distribution; I accept the risk for my account." |

**Never exposed on the owner side:** the requester's group IDs, catalogue or channel names; the provider URL/token; other users' content history; per-requester IPs (show a label/count only).

### 15.2 Requester side — using a source peer

| Field | Type / default | Copy |
| :--- | :--- | :--- |
| `sources.debrid_peers[]` | manual: peer ID/multiaddr, optional imported grant | "Add a peer you trust as a Debrid source. There is no automatic discovery." |
| `sources.prefer_debrid_source` | bool / false | "Try the Debrid source peer before the open swarm for this hash." |
| `sources.request_hash` | action | "Ask this peer to fetch and seed this content. It decides using its own account and budget." |
| request status | read-only | queued / fetching / verified / seeding / failed (category only) |
| Search routing | **absent** | No remote search exists; the UI must not imply it. |

**Never exposed on the requester side:** the owner's provider name/kind/plan/quota; any provider URL or link; the owner's account identity; group data.

### 15.3 States to mock-test

Feature off (default), no source peers configured, peer unreachable, request queued, fetching, verified/seeding, failed (each category), budget exhausted, hash not available from provider, cache expired, owner disabled the provider, allowlist grant expired, offline daemon, NAT/no swarm peers.

### 15.4 Consent and honesty

The owner copy must say: *"Your Debrid account will fetch content because another peer asked. You pay the provider quota and bandwidth. Your key and links never leave this device. Some providers' terms restrict using the service to personal use and may consider this outside them; you are responsible for your account."* This is the minimum honest disclosure the model requires, and it is the UI counterpart of §13.3.

---

## 16. Phased Plan (construction starts only after G1)

> This milestone (M18) delivers **this document only**. The phases below are the implementation plan that a later milestone would execute. There is **no provider-authorization gate** (owner decision); the gates are design, security/privacy, and verification gates.

### Phase 0 — This document (current milestone)

| Item | Definition |
| :--- | :--- |
| Scope | R2 design: model, options, protocol draft, verification, quotas, cache, threat model, legal risk, UX contract, phases. **No code.** |
| Exit criteria | Document present; D1–D12 answered; §13 records the owner's decision and the contrary clauses; §4 constraints checked (Appendix E); this session's write set is only this document. |
| Gate | **G1** (§16.5). |

### Phase 1 — Opt-in configuration + request protocol skeleton + policy/budget/queue

| Item | Definition |
| :--- | :--- |
| Scope | Per-provider `serve_as_source` setting (client) and budgets; `/peerpolis/debrid/1.0.0` framing and handshake; `SourceRequest` validation (hash, optional metainfo, size caps); policy (`open`/`allowlist`), per-requester limits, global daily budget, dedupe, bounded queue; status/cancel; category-only errors. **A test fill returns a canned `VERIFIED` without calling any provider.** |
| Exit criteria | (a) feature off means no listener/policy accepts requests; (b) requests with URL/header/tracker/magnet fields are rejected at decode; (c) metainfo with wrong infohash is rejected; (d) over-budget/over-queue requests are rejected with the right category; (e) duplicate hashes attach to one queue entry; (f) budgets reset per day; (g) allowlist mode rejects unlisted users and accepts a valid grant. |
| Named tests | `TestSourceRoleOffRejectsAll`, `TestSourceRequestSchemaHasNoURLorTracker`, `TestSourceMetainfoHashMismatchRejected`, `TestSourceBudgetExhausted`, `TestSourceQueueFull`, `TestSourceDedupeAttaches`, `TestSourceAllowlistGrant`, `TestSourceRateLimit`, `TestSourceFrameCap`, `TestSourceReplayRejected`. |
| Gate | **G2** — protocol/policy implementation review before Phase 2 starts. |

### Phase 2 — Client-assisted fill + verification + public seeding + retention

| Item | Definition |
| :--- | :--- |
| Scope | Owner-side bridge: daemon emits a fill event; client (with the key and per-provider toggle) constructs the candidate, mints the link for its own account, and calls the existing `OpenDebridPublicStream`; daemon ingests, verifies, seeds on `publicClient`; status transitions; budget accounting; metainfo persistence from a hash-verified request; retention/eviction change so a served source is not GC'd while remote peers are downloading. |
| Exit criteria | (a) a fake provider end-to-end fill results in verified pieces and reciprocal seeding; (b) no provider URL/key appears in daemon logs, status, or wire messages; (c) a source entry is not evicted while it has recent BT uploads; (d) budget stops further fills at the cap; (e) fill failure categories map correctly; (f) owner toggle off cancels queued fills; (g) restart behaviour is documented and deterministic (no zombie sessions). |
| Named tests | `TestSourceFillEndToEndFakeProvider`, `TestSourceNoProviderLeakInLogsOrStatus`, `TestSourceRetentionProtectsServingCache`, `TestSourceBudgetStopsFills`, `TestSourceToggleOffCancelsQueue`, `TestSourceFailureCategories`, `TestSourceNoRequesterURLUsed` (fake dialer asserts no requester-controlled host is contacted). |
| Gate | **G3** — security/privacy review: SSRF boundary, no credential/URL leakage, isolation, quotas, retention. |

### Phase 3 — Requester consume path + streaming + diagnostics + hardening

| Item | Definition |
| :--- | :--- |
| Scope | Requester UI/daemon: manual source-peer list, request action, status; join the public swarm using the existing external-public-stream path (DHT/trackers and/or `x.pe` hint); stream via loopback HTTP Range; seed back; fallback to open swarm; diagnostics counters; rate-limit/abuse hardening; optional allowlist UX. |
| Exit criteria | (a) a requester can request a hash and stream after pieces verify; (b) it falls back when the source peer is offline/expired; (c) it verifies via BT (poison test); (d) `x.pe` hint validation rejects loopback/private addresses; (e) it seeds back after consumption (NoUpload=false); (f) no provider identity/URL is exposed to the requester; (g) no group ID/secret is exchanged; (h) budget/queue metrics visible. |
| Named tests | `TestRequesterSourceRequestAndStream`, `TestRequesterFallsBackWhenSourceOffline`, `TestRequesterRejectsPoisonedPiece` (BT-level), `TestRequesterValidatesPeerHint`, `TestRequesterSeedsBack`, `TestRequesterNoProviderLeak`, `TestRequesterNoGroupIdentifiers` (schema allowlist + fuzz), `TestSourceDiagnosticsCounters`. |
| Gate | **G4** — verification/soak + adversarial review (§18) + deployment-risk copy review (home-only, TorBox warning). |

### Phase 4 (deferred) — D1 relay for privacy-sensitive use

Only if T3 (§1.5) triggers: add the direct relayed byte stream, credit-based backpressure, requester-side custom verification, and per-requester authorization. This is a separate design+approval cycle; it is explicitly **not** in the first implementation.

### 16.5 Gate G1 — what the human signs before Phase 1 code

1. [ ] **Model accepted:** owner-account source peer; no account/key/link sharing; per-provider opt-in; off by default.
2. [ ] **Provider-risk decision recorded:** the owner accepts the residual risk described in §13, including the explicit TorBox "file-sharing/public streaming service" clause; no provider permission is claimed.
3. [ ] **Deployment constraint accepted:** home/user device only; no VPS/cloud; client must run for fills.
4. [ ] **Privacy cost accepted:** source owner learns requester identity/hash/timing; requester's IP+hash are public in the swarm; no group data crosses.
5. [ ] **Request surface frozen:** hash + optional hash-verified metainfo only; no URL/host/header/tracker/magnet; schema-allowlist test is a merge blocker.
6. [ ] **Secret hygiene:** key stays in the client; daemon receives only the loopback-minted URL; no provider fields on the wire.
7. [ ] **Verification:** BT-native on both sides; no "trusted source" mode; metainfo infohash check.
8. [ ] **Budgets/queue/limits** defaults approved (§10.1).
9. [ ] **Retention/GC change** approved (§11.3) and scoped as a Phase 2 exit criterion.
10. [ ] **Landing plan** for the implementation milestone (branch/worktree, tests, docs, CHANGELOG, `VERSION` bump only when code ships).

If any box is unticked, Phase 1 does not start.

---

## 17. Landing Plan for This Milestone

### 17.1 What lands now

M18 remains **design-only**: this file at the workspace root. No code, `.proto`, migration, dependency, `VERSION` bump, tag, or push. In a future doc-only landing, the design may be committed under `peerpolis/docs/` (doc-only `*.md` commits are exempt from the branch guard, `peerpolis/AGENTS.md` §4.1).

### 17.2 `SPEC.md` — proposed M18 amendment (GO variant)

`peerpolis/SPEC.md` ends at §8 (`SPEC.md:841-1038`). Proposed replacement for the trailing bullet block `SPEC.md:1030-1038` (keep the heading and goal line):

```markdown
### Milestone 18 (Core Repo): Debrid Gateway Role — Proposal & Protocol Design (Phase 0)
* **Goal:** Evaluate and specify an optional "Debrid gateway" role in which a peer with provider credentials caches content and serves it (and search results) to other authorized peers, without violating reciprocity, privacy, or provider terms.
* **Outcome (Phase 0, recommended variant):** Design delivered as `docs/debrid-gateway/m18-phase0-design.md`. The recommended variant is a **Debrid Source Peer**: the owner's client keeps the provider key and mints links for the owner's own account; the owner's daemon fetches on the owner's device, verifies BEP 52 pieces, and seeds on `publicClient`; requesters ask by `info_hash` over `/peerpolis/debrid/1.0.0` and consume the content through the existing external-public-stream path. No account, credential, signed URL, tracker or group data crosses peers. The role is **off by default and opt-in per provider/API key**, with daily budgets, a bounded fill queue, and optional allowlisting. Remote search is rejected; a direct relayed byte-stream variant is deferred.
* **Constraints preserved:** no provider client or credential store in the daemon; no requester-supplied URL/header/host/tracker; requester-side BEP 52 verification is native; both sides keep public `NoUpload=false`; no production code or protocol lands in this milestone.
* **Verification:** design review against the no-leech-only, collective-benefit, isolation, and secret-hygiene invariants; three-repository `git status` clean; no `.proto` edit, no RPC, no migration, no dependency, no `VERSION` bump.
```

Optional new normative §9 "Debrid Source Policy" (same caveat as R1: adding a section is itself a spec change requiring approval):

```markdown
## 9. Debrid Source Policy

A peer may opt in, per Debrid provider and API key, to act as a Debrid source: its client keeps the key and mints links only for the owner's own account; its daemon fetches on the owner's device, verifies BEP 52 pieces, and seeds them on the public BitTorrent plane. Requesting peers send only an `info_hash` (plus optional hash-verified metainfo) and consume the content as ordinary public BitTorrent. No account, key, signed URL, tracker, group identifier or `GroupSecret` is ever exchanged. The role is off by default, bounded by daily budgets and a queue, and may be restricted to an allowlist. Remote search is not part of the role. The owner is responsible for the provider-terms risk documented in `docs/debrid-gateway/m18-phase0-design.md` §13.
```

### 17.3 `docs/` files to create (future doc-only landing)

```
peerpolis/docs/debrid-gateway/
├── README.md                     # status: Phase 0 R2 — GO (narrow source variant); links; review date
├── m18-phase0-design.md          # this document, committed nearly verbatim
├── threat-model.md               # §12 extracted
└── source-role-operations.md     # §14 + deployment guidance (home-only) + §13 risk checklist
```

No standalone protocol file: the draft stays inside the design document behind the NON-NORMATIVE banner.

### 17.4 `CHANGELOG.md` — `[Unreleased]` entry, no version bump

Docs-only milestone: no `VERSION` bump (`peerpolis/AGENTS.md` §4.2, "Tooling-only changes"). Exact proposed `peerpolis/CHANGELOG.md` entry under the existing `## [Unreleased]` (`CHANGELOG.md:7`):

```markdown
### Added

- Phase 0 design for the Core M18 Debrid source role
  (`docs/debrid-gateway/`): an opt-in, per-provider "Debrid source peer"
  where the owner's client keeps the key and mints links for its own account,
  the daemon verifies BEP 52 pieces and seeds on `publicClient`, and requesters
  ask by `info_hash` and consume through the existing external-public-stream
  path. No account/credential/URL/tracker/group data crosses peers; remote
  search is rejected; the direct relay variant is deferred. No code, RPC,
  `.proto`, migration or dependency lands; the protocol is non-normative.
```

If UI M26 is re-scoped as recommended, `peerpolis-music/CHANGELOG.md` gets a matching `[Unreleased]` note (docs-only):

```markdown
### Changed

- UI M26 scope aligned with Core M18 R2: per-provider "serve as Debrid source"
  opt-in with budgets/allowlist, plus a requester-side manual source-peer list
  and request status. No remote search, no credential/URL exposure.
```

### 17.5 `TODO.md` — exact narrowing (proposed, not edited by this milestone)

The item stays `[ ]` because no implementation landed. Append (preserving the author's wording and language):

```text
[ ] (core M18 — design) opcionalmente para cada servico/api de debrid configurada, o par pode se tornar um gateway para aquele serviço de debrid, baixando o conteúdo (fazer cache) e enviando para outros pares que fizerem a requisição. Avaliar a possibilidade de, se o par que tem o debrid configurado irá servir como um superpar, que recebe uma requisição de busca, faz a busca no debrid e repassa as respostas para o par que fez a requisição. Fazer uma boa análise e desenvolver uma proposta em torno dessa ideia, avaliando suas vantagens e possíveis limitações. — (core M18) Phase 0 R2 concluída em M18_DEBRID_GATEWAY_DESIGN.md: variante recomendada é "Debrid Source Peer" (conta do próprio dono, sem compartilhamento), opt-in por provedor/chave, orçamento diário, fila limitada e allowlist opcional; requester pede por info_hash e consome pelo swarm público normal (sem relay). Busca remota rejeitada. Implementação pendente de G1–G4.
```

Follow-up items to add:

```text
[ ] (core M18 follow-up) Implementar o papel "Debrid Source Peer" conforme M18_DEBRID_GATEWAY_DESIGN.md R2 (Fases 1–3), com testes de orçamento, fila, retenção de cache e verificação BEP 52 nos dois lados.
[ ] (core M18 follow-up) Avaliar relay direto (variante D1) somente se a exposição de IP/info_hash no swarm público for considerada inaceitável.
[ ] (UI M26) Reduzir o escopo para: toggle por provedor "servir como fonte Debrid" com orçamentos/allowlist; lista manual de source peers no lado requisitante; status de pedido; sem busca remota.
```

### 17.6 No `VERSION` bump — repository cleanliness

* Design-only: versions stay `peerpolis` 0.16.0 and `peerpolis-music` 0.12.0; `peerpolis-17` is a separate worktree at 0.17.0 and is untouched.
* `git -C peerpolis status --short` and `git -C peerpolis-music status --short` are empty at completion.
* `peerpolis-17/` is **not part of this milestone's write set**. At completion it shows an in-progress M17 rebase/merge (detached `HEAD`, staged M17 changes, one unmerged `CHANGELOG.md`); this session never wrote to that worktree and must not interfere with it. The M17 operator owns that state.

### 17.7 Follow-up register

| Follow-up | Owner | Trigger |
| :--- | :--- | :--- |
| Implement Phases 1–3 after G1 | Core | Design acceptance |
| Retention/GC change so a serving source is not evicted | Core | Phase 2 |
| TorBox-specific warning/allowance and low default budget | UI/Core | Phase 3 |
| Home-only deployment guidance and no-VPS check in docs | Docs | Landing |
| Optional allowlist UX and grant import | UI | Phase 3 |
| D1 relay only if public-swarm exposure is rejected | Core | T3 |
| Annual review of provider terms (§13) | Maintainer | Terms change |

---

## 18. Adversarial Review — Top Ways R2 Could Be Wrong

| # | How it could be wrong | Detection | Mitigation |
| ---: | :--- | :--- | :--- |
| 1 | **The personal-use interpretation is wrong** and remote-triggered fetches are treated as serving third parties | Provider warning/suspension; legal review | Budgets off by default; TorBox acknowledgement; §13 records the contrary reading; fall back to owner-initiated fills or E. |
| 2 | **Public-swarm exposure is unacceptable** to users (IP+hash visible) | User feedback; privacy review | Documented in UI; optional D1 relay later; allow per-hash "prefer relay" if built. |
| 3 | **Provider budget drain via `open` mode** | Budget metrics exhausted quickly | Daily budget is the hard cap; allowlist option; per-user rate limits; owner sees usage. |
| 4 | **Owner client offline makes fills unusable** | `SOURCE_OWNER_OFFLINE` rate | UI shows it; future sidecar (Option B) for headless; keep client running guidance. |
| 5 | **GC evicts a serving source** | Requesters stall after ~30 min | Retention change + upload-activity-aware eviction (Phase 2 exit criterion; test). |
| 6 | **Metainfo injection/disk fill** | Manifests dir growth; invalid hash alerts | 2 MiB cap; infohash verification; dedupe; manifests cap; no overwrite. |
| 7 | **`x.pe` hint used for SSRF/port scanning** | Address validation test fails | Requester validates public unicast only; never trusts the hint; DHT fallback. |
| 8 | **Provider rate-limit/abuse flags from fills** | 429/403; warnings | Existing client limiter; queue concurrency 4; budgets; no retry storm. |
| 9 | **No accounting means no verifiable reciprocity** | Reviewer objection | BT-native reciprocity is the defined contribution; both sides `NoUpload=false`; no credit minted; state it explicitly (§11.2). |
| 10 | **Restart loses seeding** | Fills vanish after daemon restart | v1 documents it; re-request works; optional resume path later (Phase 3/19). |
| 11 | **Protocol drifts into code without a gate** | CI grep for `SourceMessage`/`/peerpolis/debrid/` in `proto/` and `internal/` | Draft stays in this doc; G1 before Phase 1; review checklist. |
| 12 | **Illegal/sensitive content requested** | Owner reports; abuse | Owner responsibility, budgets, allowlist, disable; no content filtering promise (the owner's account sees the content). |
| 13 | **Duplicate fills race** | Two fills for the same `(info_hash, file_index)` | Global dedupe by that pair; single queue entry; attach requesters. |
| 14 | **Sybil splits quotas** | Per-user limits bypassed by new identities | Global budget plus optional allowlist; identity cost is DeviceCert creation. |

**Decision-level honesty:** item 1 is the one an external reviewer is most likely to challenge; the document does not claim the providers authorise the role. Item 2 is the strongest reason to build D1 later.

---

## 19. Open Questions (only what needs the human)

| # | Question | Recommended default |
| :--- | :--- | :--- |
| Q1 | Default policy when the owner enables a provider: `open` or `allowlist`? | **`open`** with a daily budget (matches "just a toggle"), with `allowlist` one click away. |
| Q2 | Default daily budgets | **20 GiB / 50 fills per provider**, owner-adjustable; TorBox lower until acknowledged. |
| Q3 | Enable TorBox by default? | **No** — require the explicit acknowledgement checkbox first. |
| Q4 | Default retention for a source | **24 h idle**, capped by per-provider bytes; adjust after usage data. |
| Q5 | Implement restart re-seeding in v1? | **No** — document re-request; evaluate resume in a follow-up. |
| Q6 | Build D1 relay now? | **No** — deferred unless public-swarm privacy is rejected. |
| Q7 | Keep remote search out of scope? | **Yes** — source model needs only hash requests. |
| Q8 | Where does the toggle live? | **Per provider/API key**, exactly as the owner requested; no global override except "disable all". |
| Q9 | Content policy for illegal requests | Owner responsibility; budgets/allowlist/disable; no content filtering in v1. |
| Q10 | Add accounting/credit for source uploads? | **No** — owner-funded gift; public reciprocity carries the no-leech invariant. |

---

## 20. Appendices

### Appendix A — Sequence diagrams

**A.1 Fill + stream (happy path)**

```
Requester client        Requester daemon          Owner daemon                  Owner client              Provider
     │                        │                        │                             │                       │
     │--request hash--------->│                        │                             │                       │
     │                        │--SourceRequest(hash)--->│                             │                       │
     │                        │                        │--policy/budget/dedupe       │                       │
     │                        │                        │--fill event---------------->│                       │
     │                        │                        │                             │--key+toggle? yes     │
     │                        │                        │                             │--mint link (own key)->│
     │                        │                        │<--OpenDebridPublicStream-----│                       │
     │                        │                        │--ingest/verify pieces------>│                       │
     │                        │<--Status(FETCHING)-----│--publicClient seed          │                       │
     │                        │                        │                             │                       │
     │                        │<--Status(VERIFIED, swarm_hint)                        │                       │
     │                        │--OpenExternalPublicStream(hash, x.pe=hint)            │                       │
     │                        │<================ public BitTorrent (verified) ========│                       │
     │<--loopback HTTP Range--│                        │                             │                       │
     │                        │--seed back (NoUpload=false)                          │                       │
```

**A.2 Provider failure / cancel**

```
Requester daemon          Owner daemon                  Owner client              Provider
     │                        │                             │                       │
     │--SourceRequest-------->│--budget ok, queue---------->│                       │
     │<--Status(QUEUED)-------│                             │--mint link----------->│
     │                        │                             │<--429 rate limited----│
     │<--Status(FAILED, PROVIDER_RATE_LIMITED)              │                       │
     │--CancelSource--------->│--interest removed; fill ends                         │
     │  fallback: public swarm / another source             │                       │
```

### Appendix B — Message and grant sketches

```text
Hello {
  versions = [1]
  requester_device_cert = <DeviceCertificate bytes>
  grant = <base64url SourceGrant | empty>
  client_nonce = <16 random bytes>
  issued_at_ms = <unix ms>
}
SourceRequest {
  request_id = <16 random bytes>
  info_hash = <40 or 64 lowercase hex>
  file_index = <int32, optional>
  expected_size = <uint64, optional>
  metainfo = <bytes ≤2 MiB, optional, hash-verified>
  signature = <Ed25519 over canonical fields, optional>
}
SourceGrant {
  v=1; owner_user=…; owner_peer=…; requester_user=…
  scope={max_file=8GiB, per_day=10, concurrent=1}
  iat=…; exp=…; gid=<16 bytes>; sig=<Ed25519(owner)>
}
```

### Appendix C — Glossary

| Term | Meaning |
| :--- | :--- |
| **Debrid provider** | Commercial service (Real-Debrid, TorBox, AllDebrid) that unrestricts links/caches torrents. |
| **Source peer / superpeer-debrid** | A peer that opts in to materialise and seed requested hashes from its own provider account. |
| **Signed URL / direct link** | Short-lived provider HTTPS bearer URL; never leaves the owner's host in R2. |
| **Fill** | The owner-side process of fetching, verifying and seeding one requested hash. |
| **Public-swarm data plane** | Ordinary BitTorrent on `publicClient` with mandatory reciprocal upload. |
| **`x.pe`** | Magnet peer-address hint used to dial a known seeder directly; parsed by the external torrent engine. |
| **Tier 0 / `GROUP_TIER_SELF`** | Same `UserID` across the user's own devices; always `ISOLATED`. |
| **Public Reciprocity Principle** | Never download from public swarms without uploading back; `NoUpload=false`. |
| **Collective Benefit Principle** | Donated pool storage holds only group-readable shared content. |
| **Privacy floor** | The metadata a source peer necessarily learns (requester identity, hash, timing). |

### Appendix D — Decision index (D1–D12)

| Decision | Answer | Section |
| :--- | :--- | :--- |
| D1 Role model | D2 owner-account source peer (public swarm); C/A/B rejected for now; D1 relay deferred; E fallback | §4, §5 |
| D2 Authorization | DeviceCertificate + `open`/`allowlist`; group membership rejected | §9.1–9.3 |
| D3 Request surface / SSRF | Hash + optional hash-verified metainfo; no URL/header/host/tracker/magnet; peer hint validated | §9.4–9.6 |
| D4 Content trust | BT-native verification on both sides; gateway never a trust anchor | §8 |
| D5 Search proxy | **REJECTED**; source model needs only hash requests | §7.5 |
| D6 Streaming transport | Public swarm + existing external-public-stream path; relay deferred | §6.4, §6.5 |
| D7 Reciprocity & accounting | No credit; public reciprocal seeding satisfies no-leech | §11.1–11.2 |
| D8 Quotas / abuse / DoS | Per-user and global budgets, bounded queue, rate limits, cancel, sybil controls | §10 |
| D9 Cache lifecycle | Reuse `stream_cache/debrid`; retention/eviction fix; never `group_pool` | §11.3 |
| D10 Discovery | Manual source-peer list; no DHT/PEX role advertisement | §15.2 |
| D11 Wire protocol | Non-normative draft: framing, messages, states, timeouts, errors | §7 |
| D12 Legal / ToS | No account/link sharing; residual personal-use/file-sharing risk recorded and owner-accepted | §13 |

### Appendix E — Constraint checklist (milestone brief §4)

| # | Constraint | R2 | Where satisfied |
| ---: | :--- | :---: | :--- |
| 1 | No credentials in the daemon unless a secret-store milestone exists | ✅ | Key stays in the client; loopback-minted URL only (§6.2, §9.5) |
| 2 | No requester-supplied URL/header/host | ✅ | Hash + hash-verified metainfo only; schema-allowlist test (§9.4–9.6) |
| 3 | No provider URL/link/token leaves the gateway | ✅ | Never on the wire; category-only status/errors (§7.8, §9.3) |
| 4 | Requester-side hash verification mandatory; no trust anchor | ✅ | BT-native on both sides (§8) |
| 5 | No leech-only path | ✅ | Both daemons keep `publicClient` `NoUpload=false`; requester seeds back (§11.2) |
| 6 | Isolation: no group catalogue/`GroupSecret`/membership/`ISOLATED` hash | ✅ (hash may become public — documented) | No group fields; direct stream; §12.3–12.4 |
| 7 | No production code, `.proto`, migration, dependency | ✅ | Design-only (§17) |
| 8 | No new RPC before approval; draft clearly labeled | ✅ | §7 banner; no RPC registered |
| 9 | Provider neutrality in the daemon | ✅ | Daemon has zero provider code; client adapters only (§2.1 #13) |
| 10 | Backpressure and cancellation first-class | ✅ | BT backpressure + bounded queue + cancel (§10.2–10.3) |

### Appendix F — Evidence index

| Claim | Evidence |
| :--- | :--- |
| Client holds key; no credential in daemon | `peerpolis-music/go/internal/config/settings.go:98-106`; `peerpolis/internal/data/debrid_ingest.go:68-81` |
| Link mint and local handoff | `debrid.go:430-566`; `peerpolis/proto/peerpolis/v1/api.proto:1065-1075` |
| URL/header hygiene | `debrid_ingest.go:1980-2018, 2041-2073, 2110-2143` |
| Verification + public seeding | `debrid_ingest.go:836-1065`; `swarm_engine.go:319-337` |
| Requester external stream | `internal/data/external_public.go:275-520`; `grpc_server.go:622-660`; `http_stream.go:291-370` |
| `x.pe` / webseed support | `external_public.go:912-994, 1160-1179`; `external_public_test.go:375` |
| Direct peer hint source | `api.proto:490` (`public_bt_addr`) |
| Cache defaults / GC | `config.go:19-22, 311-314`; `streamer.go:535-624`; `gc.go:310-390` |
| Accounting only for pool leases | `migrations/001_init.sql:149-157`; `contract/engine.go:1574-1612` |
| Framing precedent | `dag_sync.go:29, 53-69` |
| Device cert / sync verification | `core.proto:11-21`; `dag_sync.go:170-210` |
| Invite/grant precedent | `invite.go:21-66` |
| Four protocols only / no gateway RPC | `AGENTS.md:66-70`; 67 `rpc` lines, `grep -ni gateway proto/` → 0 |
| UI M26 blocked | `peerpolis-music/SPEC.md:594-599` |
| Provider terms | §13 URLs, accessed 2026-12-05 |

### Appendix G — Self-check

| Check | Status |
| :--- | :--- |
| D1–D12 answered with rejected alternatives | ✅ Appendix D |
| Recommended and rejected options explicit | ✅ D2 recommended; C rejected; A/B deferred/rejected |
| Threat model covers all required adversaries | ✅ §12.1 (8 rows) |
| Account-sharing question answered honestly per provider | ✅ §13.2–13.3 |
| Phases have gates, exit criteria, named tests | ✅ §16 + G1 checklist |
| Landing plan and no `VERSION` bump | ✅ §17 |
| §4 constraints checked against the design | ✅ Appendix E |
| No code/proto/dependency/migration; `peerpolis` and `peerpolis-music` clean | ✅ §17.6; `peerpolis-17` untouched (external M17 work) |
| English, self-contained, ≤ ~1,500 lines | ✅ (1,240 lines) |

---

*End of document — Phase 0 R2. Recommendation: GO for the narrow owner-account Debrid Source Peer (D2). No implementation approved until G1.*

---

## Postscript — Milestone 18.1 supersedes parts of this record

Core M18.1 (0.20.0) completes the contract described above without changing the
approved model:

* §7.7 cancellation and §14 restart behaviour are superseded: the requester now
  sends `CancelSource`, the owner stops the daemon-side transfer through the
  existing `CloseTransfer` path when no requester remains and the fill is not
  retained, and cancellation outcomes are reported honestly. The lifecycle is
  persisted (migration `009`) and a restart marks in-flight rows
  `FAILED`/`INTERRUPTED` instead of silently continuing or spending.
* The fill event now carries the daemon-resolved file identity, and
  `InspectExternalTorrent` accepts hash-verified metainfo, removing the
  public-swarm-metadata dependency for metainfo-bearing fills.
* `VERIFIED` is now emitted only after `TRANSFER_STATE_SEEDING`; a completed but
  unverified ingest ends `FAILED`/`UNVERIFIED`. Provider budget is charged with
  the bytes actually fetched on every disposition.

The rest of this document (model, threat model, provider-terms assessment,
deferred relay, remote-search rejection) remains authoritative.
