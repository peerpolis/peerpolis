# AGENTS.md — PeerPolis Engineering & Agent Guidelines

This document defines the architecture guardrails, engineering conventions, verification loops, and milestone workflow for AI coding agents (including Antigravity) working on **PeerPolis**.

---

## 1. Source of Truth & Scope

* **Canonical Specification:** `SPEC.md` (v1.2.0-draft) is the single source of truth for protocols, wire schemas, SQLite tables, interfaces, and milestones.
* **Spec-First Changes:** Never silently alter Protobuf schemas, cryptographic primitives, SQLite table structures, or contract semantics. If an implementation constraint requires changing `SPEC.md`, stop, explain the trade-off, and propose the spec diff before modifying code.
* **Language (Strict English Output):** All code, comments, identifiers, Protobuf definitions, commit messages, tests, and documentation must be written in **English**, regardless of the language used in user prompts.

---

## 2. Non-Negotiable Architectural Invariants

Agents must strictly preserve these design invariants across all milestones:

1. **The Collective Benefit Principle (No Blind / Private Storage on Other Peers):**
   * Donated storage (`group_pool/`) in any multi-user group (Tier 1, Tier N, Public) must **only** store **group-readable, shared content**, turning every receiving peer into an active seeder for the collective.
   * **NEVER** implement "Blind Encrypted Vault" features or offload private, unreadable backups onto other users' disks.
   * Personal backups and multi-device sync exist **exclusively** within **Tier 0 (`GROUP_TIER_SELF`)** across devices sharing the same `UserKey`.
2. **The Public Reciprocity Principle (No Leech-Only Public Swarms):**
   * PeerPolis must **never** download from public BitTorrent swarms (Mainline DHT, public PEX, public trackers) while refusing to upload/seed back to public peers.
   * Every torrent running under `SWARM_VISIBILITY_HYBRID_RECIPROCAL` or `SWARM_VISIBILITY_PUBLIC_OPEN` must keep reciprocal uploading enabled (`NoUpload: false`) on `publicClient`.
3. **Dual-Client Swarm Isolation & Contract Lock (`allow_public_swarm_bridge`):**
   * `SwarmEngine` must maintain two physically separated `anacrolix/torrent` instances:
     * `privateClient`: Handles `SWARM_VISIBILITY_ISOLATED` exclusively (`NoDHT: true`, `DisableTrackers: true`, `DisablePEX: true`, no LSD; gated by `SwarmAuthToken` and/or authenticated `/peerpolis/bt/1.0.0` libp2p streams).
     * `publicClient`: Handles `SWARM_VISIBILITY_HYBRID_RECIPROCAL` and `SWARM_VISIBILITY_PUBLIC_OPEN` exclusively (standard reciprocal BitTorrent + `PrivatePEX` group peer injection).
   * Always enforce `GroupContract.allow_public_swarm_bridge` before indexing, publishing, or joining a swarm. `GROUP_TIER_SELF` is permanently locked to `SWARM_VISIBILITY_ISOLATED`.
   * Never announce `SWARM_VISIBILITY_ISOLATED` `info_hash_v2` values on public trackers or unauthenticated Mainline DHT, and never leak `GroupSecret` or private group membership into `publicClient`.
4. **Strict Control Plane / Data Plane Separation:**
   * **Control Plane (`internal/control`, `go-libp2p`):** Identity, trust circles, ACLs, contracts, Merkle-DAG event sync, GossipSub messaging, PrivatePEX, push channels, and search discovery.
   * **Data Plane (`internal/data`, `anacrolix/torrent`):** Bulk file/directory transfers over BitTorrent v2 (BEP 52, plus optional v1+v2 hybrid for public/hybrid swarms), cross-swarm deduplication by SHA-256 `pieces_root`, and sequential media streaming.
   * Packages must communicate through the interfaces defined in `SPEC.md` Section 6.2. Avoid circular imports between `internal/control`, `internal/contract`, and `internal/data`.
5. **Zero CGo Compatibility (`CGO_ENABLED=0`):**
   * Production binaries (`peerpolisd`, `peerpolis-cli`) must always compile cleanly with `CGO_ENABLED=0`.
   * Use `modernc.org/sqlite` (never `mattn/go-sqlite3`) and pure-Go cryptographic/networking/piece-completion libraries.
6. **Cryptographic Discipline:**
   * Stick strictly to audited primitives: `Ed25519` (identities & signatures), `X25519` (key rotation envelopes), `XChaCha20-Poly1305` (group AEAD), `SHA-256` / `HMAC-SHA256` (hashes, Merkle trees, tokens, HRW), and `Argon2id` (local key encryption).
   * **Deterministic Protobuf Signing:** Before computing any signature, `event_id`, or `manifest_id`, zero out the `signature` field and marshal using `proto.MarshalOptions{Deterministic: true}`.

---

## 3. Repository Layout & Package Ownership

Follow the exact module structure (`github.com/peerpolis/peerpolis`) defined in `SPEC.md`:

| Path | Responsibility |
| :--- | :--- |
| `proto/peerpolis/v1/` | Canonical `.proto` sources (`core.proto`, `api.proto`). |
| `pkg/protocol/v1/` | **Generated code only** (`pbv1`). Never hand-edit files here. |
| `cmd/peerpolisd/` | Main background P2P daemon entrypoint & lifecycle wiring. |
| `cmd/peerpolis-cli/` | CLI client talking to `peerpolisd` via local gRPC. |
| `internal/config/` | XDG-compliant paths and TOML configuration. |
| `internal/crypto/` | Keypair management, `DeviceCertificate`, AEAD envelopes, HMAC tokens, HRW ranking. |
| `internal/storage/` | SQLite3 repository (WAL + FTS5), sequential migrations, manifest & pool file management. |
| `internal/control/` | `go-libp2p` host, DHT/mDNS discovery, `GroupManager`, PrivatePEX, DAG sync, `ChannelService`. |
| `internal/contract/` | `ContractEngine`, visibility policy validator, HRW proactive Push-to-Pool placement, healer, GC, audits. |
| `internal/data/` | Dual `anacrolix/torrent` wrapper (`privateClient` + `publicClient`), `SwarmAuthToken` dialer/bridge, `dedup_store`, `streamer`. |
| `internal/search/` | Local multi-group SQLite FTS5 search and Public Group Ultrapeer routing. |
| `internal/indexer/` | `fsnotify` mount watcher, BEP 52 / hybrid metainfo hashing, media tag extraction (FLAC/MP3/Opus/Ogg). |
| `internal/api/` | Local gRPC control server and HTTP Range streaming proxy (`127.0.0.1:17420`). |
| `pkg/node/` | Embeddable pure-Go daemon lifecycle API used by cmd/peerpolisd and future mobile/FFI wrappers (must remain CGO_ENABLED=0). |

### Registered Custom libp2p Stream Protocols
* `/peerpolis/sync/1.0.0` — Merkle-DAG `GroupEvent` delta synchronization.
* `/peerpolis/search/1.0.0` — Federated Ultrapeer search for large/Public groups.
* `/peerpolis/bt/1.0.0` — Authenticated BitTorrent v2 transport bridge over libp2p streams (`ISOLATED` swarms).
* `/peerpolis/audit/1.0.0` — Lightweight Proof-of-Storage challenge/response for collective pool leases.
* `/peerpolis/reach/1.0.0` — Authenticated peer-assisted port reachability self-test (M16.1).

---

## 4. Build, Codegen & Verification Commands

Run these commands to validate every change before declaring a task complete.

```bash
# Regenerate Protobuf & gRPC Go bindings (required after any edit in proto/)
make proto

# Verify generated bindings match proto/ without writing to the tree (CI/agents)
make proto-check

# Verify the single version source and all version-bearing files agree
make version-check

# Regenerate internal/version/version_gen.go after editing VERSION
make version

# Verify Zero-CGo compilation of all binaries and packages (MANDATORY)
CGO_ENABLED=0 go build ./...

# Rebuild local testable binaries in bin/ (also rebuilt by the landing build)
make bin

# Full verification loop + artifacts; writes the landing marker consumed by milestone.sh finish
# Must run on a clean, committed tree.
make verify

# Run full unit & integration test suite under Zero-CGo
CGO_ENABLED=0 go test -count=1 ./...

# Run race detector on concurrency-heavy packages (requires CGo on dev host)
go test -race -count=1 ./internal/... ./cmd/...

# Static analysis & formatting check
gofmt -s -w .
go vet ./...

# Verify parallel milestone branch/worktree automation & hooks offline
make workflow-test

# Milestone branch + sibling worktree lifecycle
make milestone-start ID=<id> SLUG=<slug>
make milestone-status
make milestone-finish ID=<id>
```

> **Note on `-race` vs. `CGO_ENABLED=0`:** Go's `-race` detector requires CGo at test time. Always run **both** `CGO_ENABLED=0 go build ./...` (to guarantee zero-CGo portability) and `go test -race ./...` (to catch data races in goroutines, libp2p handlers, and swarm state).

### 4.1. Automated Commit & Merge Gates (Git Hooks)

The repository ships versioned Git hooks in `.githooks/`. Install them once per clone (every linked `git worktree` inherits `core.hooksPath` automatically):

```bash
./scripts/install-git-hooks.sh    # sets core.hooksPath=.githooks
```

* **`pre-commit` → `scripts/branch-guard.sh` + `scripts/proto-gate.sh --hook`:**
  * `branch-guard.sh` blocks accidental direct non-doc commits onto `main` so `main` stays permanently clean as the integration branch for parallel milestone worktrees (doc-only commits `*.md`, real merges, and explicit human override `PEERPOLIS_ALLOW_MAIN_COMMIT=1` are allowed).
  * `proto-gate.sh --hook` guarantees `pkg/protocol/v1/` is always generated from `proto/peerpolis/v1/`. If the bindings are stale, the gate runs `make proto` and stages the regenerated files, so a protocol edit can never land without its generated code.
* **`post-merge` → `scripts/post-commit-build.sh` (landing build):** the only automatic build: rebuilds `bin/peerpolisd`, `bin/peerpolis-cli`, `bin/peerpolis-relay`, and `bin/peerpolis-tui` with `CGO_ENABLED=0` on `main` immediately after a fast-forward milestone landing (`./scripts/milestone.sh finish <id>` / `git merge --ff-only`). Log: `bin/post-commit-build.log`.
* **No `post-commit` hook:** commits, amends, and rebase replays do not build. Git fires `post-commit` once per replayed commit during a rebase (and on amend), which multiplies rebuilds for identical content; run `make verify` at milestone readiness instead.
* **`make proto-check`** runs the same bindings/source comparison hermetically (temporary `protoc` output diffed against the tree) without writing. Use it in CI and during agent self-verification.
* **Never bypass the gates** with `git commit --no-verify` unless a human explicitly asks; fix the root cause instead. `PEERPOLIS_SKIP_VERIFY_GATE=1` (skip the verification gate) and `PEERPOLIS_SKIP_POST_COMMIT_BUILD=1` (skip the landing build) are reserved for emergencies (e.g., a host without the toolchain) and must be reported.
* The build uses a **shared workspace cache** (`../.gocache`, `../.ccache`) across sibling worktrees, so later milestones reuse compiled packages; `bin/` and cache directories are gitignored. Do not point `GOCACHE`/`CCACHE_DIR` at per-milestone directories. If `GOCACHE` is not writable (sandbox/CI), the build script falls back to the workspace cache.

### 4.2. Versioning & Release Hygiene (M15)

* **Single source:** `VERSION` at the repository root is the only program-version source. `internal/version/version_gen.go` is generated from it; never hand-edit that file.
* **Bump procedure:** edit `VERSION`, run `make version`, update `packaging/arch/PKGBUILD` `pkgver` and `CHANGELOG.md`, then run `make version-check`. All of those changes belong in the milestone/fix commit.
* **Pre-1.0 policy (hard):** `VERSION` stays `0.x` until a human explicitly starts stabilization. The next milestone is always `0.(MINOR+1).0` and a fix-only release is `0.MINOR.(PATCH+1)`; use `scripts/next-version.sh minor|patch` instead of choosing a number. **Never infer or land `1.0.0` from a completed milestone**; a major bump requires explicit human instruction plus `PEERPOLIS_RELEASE_STAGE=stable` for that landing. `scripts/version-check.sh` and `scripts/milestone.sh finish` enforce this.
* **One minor per landed milestone:** every milestone that changes shipped behavior increments `VERSION` by one minor in **landing order** (`0.<n+1>.0`) and adds exactly one `CHANGELOG.md` section for it (Milestone link to `SPEC.md` §8, Added, Changed, Fixed, Verification). Patch releases cover fixes only. Never bundle two milestones into a single bump and never land a milestone with no version record.
* **Deferral and catch-up:** the bump/changelog/packaging update may be deferred **only** while parallel milestones are in flight in separate worktrees; reconcile it inside the worktree during `git rebase main` and include it in the landing. If a milestone already landed without its record, the next landing MUST add one retrospective `## [x.y.z] - YYYY-MM-DD (retroactive, untagged)` section per missed milestone, in landing order, before adding its own section.
* **Backlog reconciliation:** in the same landing, update the workspace-root `../TODO.md` for every backlog item this milestone closes, invalidates, or narrows, following the workspace `AGENTS.md` "Living Documentation & Backlog Hygiene" rule. `TODO.md` belongs to neither repository and is untracked, so this cross-repo-looking edit is explicitly permitted, edited directly, and never committed.
* **Gate limit:** `make version-check` proves that `VERSION`, `CHANGELOG.md`, `PKGBUILD`, and generated files agree; it cannot detect a milestone that landed without any bump. That is a process violation repaired by the catch-up rule above, not something the gate will catch.
* **Tooling-only changes:** hooks, scripts, CI, and docs do not bump `VERSION`; they land with a `## [Unreleased]` entry in `CHANGELOG.md`. Use the fast gate `make verify-tooling` and land with `PEERPOLIS_TOOLING_ONLY=1` — `milestone.sh finish` then enforces that every changed path is `scripts/`, docs, `Makefile`, `.githooks/`, or `.github/` and runs the offline version/tooling checks instead of the full build/UI suite. Never use that env for code changes.
* **Development vs release:** plain `go build`/`make bin` report `<version>+dev`; only `scripts/release.sh` (and the Arch package) inject the bare release version. Release artifacts require a human-created tag matching `VERSION`.
* **Tags are human-only:** agents never create, move, delete, or push tags, and never publish releases. `scripts/release.sh --require-tag` is the release-workflow guard, not an agent action.

---

## 5. Go Engineering Conventions

* **Go Version:** Target Go `1.23+`.
* **Context Propagation:** Every network, database, swarm, and long-running function must accept `ctx context.Context` as its first parameter and respect cancellation promptly.
* **Error Handling:** Always wrap errors with actionable context (`fmt.Errorf("group %s: publish event: %w", groupID, err)`). Never silently discard errors (`_ = ...`) except on deferred best-effort `Close()` calls where explicitly justified.
* **Concurrency & Shutdown:** Manage daemon subsystems (`libp2p` host, `anacrolix/torrent` private & public clients, `ContractEngine`, gRPC/HTTP servers) with `golang.org/x/sync/errgroup`. Ensure `SIGINT`/`SIGTERM` cleanly cancels contexts, stops swarms, and checkpoints SQLite WAL.
* **Logging:** Use standard library `log/slog` with structured key-value fields (`group_id`, `peer_id`, `info_hash`, `event_id`, `visibility`). Never log raw `GroupSecret` bytes or private keys.
* **SQLite Hygiene:**
  * Always initialize connections with `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;`.
  * Use parameterized queries exclusively (`?` placeholders); never interpolate strings into SQL.
  * Keep migrations sequential and idempotent in `internal/storage/migrations/` embedded via `//go:embed`. Never rewrite an already-shipped migration file when evolving the schema; add the next numbered migration instead.
  * Never touch user-owned shared directories destructively; `ShareMounts` are strictly **read-only** from the daemon's perspective.
* **Dependencies:** Prefer the Go standard library first. Before adding a new third-party dependency to `go.mod`, verify it is actively maintained, compatible with `CGO_ENABLED=0`, and justified by the active milestone.

---

## 6. Agent Execution Workflow (Milestone-Driven, Branch + Worktree Isolated)

Follow this disciplined loop for every task or milestone so multiple milestones can execute in parallel without file collisions or dirty `main` checkouts:

1. **Start Every Milestone in an Isolated Branch + Direct Sibling Worktree:**
   * Keep the primary `peerpolis/` checkout **permanently clean on `main`** (the integration branch). Never develop milestone code directly inside `peerpolis/` on `main`.
   * Start each milestone from clean `main` using `./scripts/milestone.sh start <id> [slug]` (or `make milestone-start ID=<id> SLUG=<slug>`), which creates branch `milestone/<id>[-<slug>]` checked out in the direct sibling directory `../peerpolis-<id>` and ensures `.githooks` are installed.
   * Run all edits, builds, tests, and milestone commits exclusively inside `../peerpolis-<id>`.
   * Inspect active worktrees anytime with `./scripts/milestone.sh status` (`make milestone-status`).
2. **Scope to One Milestone at a Time:**
   * Work strictly within the active milestone defined in `SPEC.md` Section 8.
   * Do not prematurely implement future milestones or leave speculative dead code behind.
3. **Plan Before Coding:**
   * Before writing code for a milestone or multi-file refactor, output a concise implementation plan listing:
     * Exact files to create or modify.
     * Interfaces and Protobuf/SQLite touchpoints.
     * Concrete unit and multi-node integration tests that will prove the milestone's verification criteria.
   * Keep changes modular and reviewable.
4. **Implement & Self-Verify Inside the Worktree:**
   * After writing code, run `go mod tidy` (if dependencies changed) and execute all verification commands from Section 4 inside the milestone worktree.
   * Fix every compiler error, `go vet` warning, race condition, or failing test before concluding.
5. **Milestone Exit Gate:**
   * A milestone is **not done** until its specific **Verification** scenario in `SPEC.md` passes via an automated Go test (not just manual reasoning).
6. **Parallel Hotspot Discipline, Rebase & Fast-Forward Landing:**
   * When multiple milestones run concurrently, defer `VERSION` / `internal/version/version_gen.go` / `packaging/arch/PKGBUILD` / `CHANGELOG.md` bumps and reconcile sequential SQLite migration numbering (`internal/storage/migrations/`) during the final rebase onto `main` inside the worktree so parallel branches never collide on shared counters.
   * Inside the milestone worktree, verify `git status` and `git diff --stat` contain no untracked temporary artifacts (`.db`, `.db-wal`, keys, or compiled binaries), run `make version-check` if version-bearing files changed, stage all milestone files (`git add -A`), and commit using Conventional Commits (e.g., `feat(<id>): ...`). The installed `pre-commit` hook runs automatically; never pass `--no-verify`.
   * Run the full Section 4 verification loop on the committed tree and record it with `make verify` (runs `make check` + `make bin` and writes the marker that `scripts/milestone.sh finish` requires). Re-run `make verify` after any rebase that changed content.
   * If `main` advanced while you worked, rebase inside the worktree (`git rebase main`), resolve any conflicts/migrations/version bumps there, and **re-run the Section 4 verification suite** before landing.
   * Land onto `main` via `./scripts/milestone.sh finish <id>` (or `make milestone-finish ID=<id>`). This verifies clean worktree & clean `main`, requires fast-forward eligibility (`git merge --ff-only`), refuses to land without a fresh `make verify` marker (emergency override: `PEERPOLIS_SKIP_VERIFY_GATE=1`, human-approved only), triggers `.githooks/post-merge` to rebuild fresh `bin/*` binaries on `main` (the landing build), removes the sibling worktree, and safely deletes the merged branch (`git branch -d`).
   * Never run `git push` automatically; leave remote pushes to the human maintainer after manual diff inspection.

---

## 7. Testing Strategy

* **Hermetic & Parallel-Safe:** All tests must use `t.TempDir()` for SQLite databases, keys, and storage pools, and bind to ephemeral ports (`127.0.0.1:0` / `/ip4/127.0.0.1/tcp/0` / `/ip4/127.0.0.1/udp/0/quic-v1`). Never touch `~/.local/share/peerpolis/` during tests, and never rely on external internet trackers or public DHT bootstrap nodes in automated unit/integration tests.
* **Deterministic Crypto & Placement Tests:** Write table-driven tests for `DeviceCertificate` validation, `XChaCha20-Poly1305` tamper rejection, `SwarmAuthToken` derivation, deterministic Protobuf signatures, `SwarmVisibility` policy validation, and HRW (`placement.go`) peer selection stability.
* **Multi-Node Integration Tests:** Build in-process multi-node test harnesses for milestone verification:
  * **M1:** 2-node group creation, offline Node B catch-up via `/peerpolis/sync/1.0.0`, deterministic SQLite convergence.
  * **M2:** (a) 3-node `ISOLATED` test proving Group 1 download succeeds while unauthorized Node C (with raw `info_hash_v2`) is rejected at handshake; (b) `allow_public_swarm_bridge = false` contract lock rejection test; (c) `HYBRID_RECIPROCAL` transfer test with an external plain BitTorrent peer verifying active reciprocal seeding without exposing group control plane metadata.
  * **M3:** Cross-group SQLite FTS5 search and multi-maintainer `ChannelReleaseEvent` delivery.
  * **M4:** 4-node group with `proactive_seed_target = 2`, publisher Node A shut down after pool seeding completes, Node D downloads full content from collective pool seeders; verify TTL/LRU pool eviction and Proof-of-Storage audit failure handling.
  * **M5:** HTTP `Range` streaming test verifying sub-second initial byte delivery and valid seeking over an active BEP 52 swarm.

---

## 8. Hard Guardrails (Do Not Violate)

* **DO NOT** develop or commit milestone code directly on `main`; always create an isolated branch and direct sibling worktree via `./scripts/milestone.sh start <id> [slug]` and land via `./scripts/milestone.sh finish <id>`.
* **DO NOT** hand-edit generated files under `pkg/protocol/v1/`. Always edit `proto/peerpolis/v1/*.proto` and run `make proto`.
* **DO NOT** bypass the commit gates (`git commit --no-verify`) or leave a failing verification or landing build unaddressed without explicit human approval.
* **DO NOT** introduce CGo dependencies.
* **DO NOT** weaken or bypass `SwarmAuthToken`, signature checks, `allow_public_swarm_bridge` enforcement, or `GroupSecret` encryption—even temporarily in production code paths (use test fixtures with real generated keys instead).
* **DO NOT** implement a "public leech-only" mode or disable reciprocal uploading on `publicClient`.
* **DO NOT** route `SWARM_VISIBILITY_ISOLATED` torrents through `publicClient`, or announce isolated `info_hash_v2` values on public DHT/trackers.
* **DO NOT** implement blind/unreadable external storage or break the Collective Benefit Principle.
* **DO NOT** commit generated keys, `.db` / `.db-wal` / `.db-shm` files, compiled binaries, or large binary media files to Git (keep `.gitignore` clean).
* **DO NOT** run `git push`, `git reset --hard`, or rewrite published Git history without explicit human confirmation.
* **DO NOT** leave `TODO` stubs in critical security or error-handling paths without explicitly surfacing them to the user.
