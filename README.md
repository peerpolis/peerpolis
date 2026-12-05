# PeerPolis

**A decentralized peer-to-peer protocol and pure-Go daemon for sharing files, streaming
media, and pooling storage with the people and communities you choose.**

> **Status: early development (alpha).**
> PeerPolis is **not ready for general use**. Wire formats, database schemas, storage
> layouts, configuration keys, and RPCs still change without notice. Expect bugs, rough
> edges, and possible data loss. Do not put irreplaceable data on it yet, and do not
> expose its local APIs to untrusted networks.
>
> **Developers and advanced users are very welcome** to build it, test it, break it,
> report bugs, and request improvements. That feedback is how the project gets better.

---

## Vision

PeerPolis is intentionally a **counterpoint to the commercial streaming industry**.

Today, most music and media flow through a handful of platforms that own the catalog,
rent access back to listeners, rank culture through opaque recommendation engines, and
treat the people who create and share as inputs to an advertising or subscription
business. PeerPolis starts from a different premise: **people can organize their own
collaboration**. Knowledge and culture can be shared directly, person to person, without
a central gatekeeper deciding what exists, who may access it, or what it costs.

The project believes in:

- **Direct collaboration between people**, not intermediation by platforms.
- **Sharing knowledge and culture peer to peer**, in groups that define their own rules.
- **Decentralized power**: no single server, company, or administrator owns the network.
- **Autonomy**: every person and group decides what they share, with whom, and under
  which conditions.
- **Collective collaboration**: storage and bandwidth can be donated to a group so that
  content stays available for everyone in it, even when the original publisher is offline.

### The name: Peer + Polis

**Peer** is the equal: a participant with the same standing as any other, connecting
directly rather than through a hierarchy.

**Polis** (Greek *πόλις*) is the city — the community of citizens who govern their own
shared space. It is the root of *politics* and *policy*: the idea that a community can
make its own rules instead of receiving them from above.

Together, **PeerPolis** describes a network of equals who form self-governed communities:
groups that decide their own membership, contracts, visibility, and reciprocity. No
global administrator owns the community; the community owns itself.

This is a statement about power: **decentralized infrastructure, local autonomy, and
collective collaboration** are viable alternatives to centralized ownership of culture.

---

## What PeerPolis is

PeerPolis is not a website or a service. It is a **protocol** plus a **daemon**
(`peerpolisd`) that implements it:

- **Control plane** (`go-libp2p`): identity, trust circles, contracts, access control,
  encrypted event synchronization, federated search, and publication channels.
- **Data plane** (BitTorrent v2 / BEP 52, with optional v1+v2 hybrid): file and directory
  transfers, media streaming, cross-swarm deduplication, and swarm isolation.

The daemon exposes a **local-only** gRPC control API and an HTTP Range streaming proxy.
A CLI, a terminal monitor, a relay binary, an embeddable Go package, and a graphical
client ([`peerpolis-music`](https://github.com/peerpolis/peerpolis-music)) build on it.

### Core concepts

| Concept | Meaning |
| :--- | :--- |
| **Group** | The single primitive for every sharing scope. Tiers: `SELF` (your own devices), `DYADIC` (two users), `PRIVATE` (invite-only community), `PUBLIC` (open to the network). |
| **GroupContract** | Signed group rules: storage quotas, proactive seeding targets, redundancy, retention, eviction policy, ratio policy, audit cadence, and whether public-swarm bridging is allowed. |
| **Swarm visibility** | `ISOLATED` (no public leak; authenticated private swarm), `HYBRID_RECIPROCAL` (private control plane, reciprocal public swarm), `PUBLIC_OPEN` (fully open). |
| **Collective Storage Pool** | Disks donated to a group. Pooled data is always **readable, group-shared content**, so every receiving peer becomes an active seeder. There are no blind encrypted vaults and no private backups on other people's disks. |
| **Push-to-Pool** | When a publisher releases content, a deterministic ranking (highest random weight) selects peers that immediately pull and seed it, before anyone presses play. |
| **Public reciprocity** | Content may be consumed from public swarms only while uploading back to them. There is no leech-only mode. |
| **Channels** | Multi-maintainer publication feeds bound to one or more groups, with signed releases and subscription options. |
| **GroupEvent DAG** | Every control-plane change is a signed, causally linked event. Offline peers catch up by exchanging Merkle-DAG frontiers. |
| **Ultrapeer search** | Large and public groups use federated query routing instead of replicating every manifest everywhere. |
| **Device certificate** | A user key delegates each device key; devices sharing a user identity join the `SELF` tier automatically. |
| **SwarmAuthToken** | HMAC-derived token that gates `ISOLATED` swarms even if an info hash leaks. |
| **Transfers** | Live telemetry for group, external, and Debrid-hybrid transfers, including buffer readiness and cancel/close semantics. |

### How a transfer works, briefly

1. A share is indexed into a BEP 52 manifest (`pieces_root` per file) and published as a
   signed group event.
2. Peers discover each other through encrypted group rendezvous, mDNS, and the DHT.
3. `ISOLATED` swarms run on a private BitTorrent client with DHT, trackers, and PEX
   disabled, gated by `SwarmAuthToken` and authenticated libp2p streams.
4. `HYBRID_RECIPROCAL` and `PUBLIC_OPEN` swarms run on a separate public client with
   reciprocal uploading permanently enabled.
5. Media streams are served over HTTP Range with head/tail prioritization and sequential
   read-ahead, while completed pieces are also seeded back to the swarm.

---

## Repository layout

```text
peerpolis/
├── proto/peerpolis/v1/      # Canonical protocol definitions (core.proto, api.proto)
├── pkg/protocol/v1/         # Generated protobuf/gRPC stubs (never hand-edited)
├── pkg/node/                # Embeddable pure-Go daemon lifecycle API
├── cmd/peerpolisd/          # The daemon
├── cmd/peerpolis-cli/       # Developer/power-user CLI
├── cmd/peerpolis-relay/     # Circuit Relay v2 / bootstrap node
├── cmd/peerpolis-tui/       # Headless terminal monitor
├── internal/                # config, crypto, storage, control, contract, data,
│                            # search, indexer, api, identity, network, diag, session
├── testbed/                 # Hermetic multi-node and network-chaos test harnesses
├── packaging/               # Arch PKGBUILD, systemd units
├── scripts/                 # proto gate, versioning, releases, hooks
└── SPEC.md                  # Protocol and implementation specification
```

---

## Requirements

- **Go**: the toolchain version declared in `go.mod` (currently Go 1.26.6).
- **protoc** plus `protoc-gen-go` and `protoc-gen-go-grpc` (only needed for
  `make proto`; generated stubs are committed).
- **make**, **git**.
- **Docker** (optional) for the network-chaos testbed.
- Linux, macOS, or Windows. Production binaries are pure Go (`CGO_ENABLED=0`).

## Build

```bash
git clone https://github.com/peerpolis/peerpolis.git
cd peerpolis

# 1. Regenerate protocol bindings if you changed proto/
make proto

# 2. Build everything (zero-CGo, mandatory)
CGO_ENABLED=0 go build ./...

# 3. Build runnable binaries into bin/
make bin

# Full verification loop (build, tests, race detector, vet, version check)
make check
```

Useful targets:

| Target | What it does |
| :--- | :--- |
| `make proto` | Regenerate `pkg/protocol/v1/` from `proto/` |
| `make proto-check` | Verify generated bindings without writing (CI/agents) |
| `make version` / `make version-check` | Regenerate / verify the single-source version |
| `make test` | `CGO_ENABLED=0 go test ./...` |
| `make test-race` | Race detector on internal packages |
| `make cross-check` | Cross-compile all binaries for linux/amd64, linux/arm64, windows/amd64, darwin/arm64 |
| `make release-build` | Reproducible archives in `dist/` (see `RELEASING.md`) |
| `make chaos-test` / `make chaos-docker` | Network-chaos testbed |
| `make verify` | Full verification loop + artifacts (`make check` + `make bin`); writes the marker `milestone.sh finish` requires (clean committed tree) |
| `make hooks-install` | Install the versioned pre-commit/post-merge hooks |

---

## Quick start

```bash
# 0. Build the binaries once (see the Build section above).
make bin

# 1. Start the daemon. The passphrase protects the encrypted user key.
export PEERPOLIS_PASSPHRASE='a long passphrase you will not lose'
./bin/peerpolisd

# 2. In another terminal, check that it is alive.
./bin/peerpolis-cli ping
./bin/peerpolis-cli status
```

By default the daemon stores state under `$XDG_DATA_HOME/peerpolis`
(`~/.local/share/peerpolis`), listens for gRPC on
`unix://$XDG_RUNTIME_DIR/peerpolis.sock` (or `127.0.0.1:17421` when no runtime
directory exists), and serves streams on `http://127.0.0.1:17420`.

Both endpoints are **local-only by design**. Do not expose them to a network.

### Create a group, share a folder, search

```bash
# Create a private, invite-only group.
./bin/peerpolis-cli group create --name "jazz_collectors" --tier private

# Produce an invite for another person, then have them join.
./bin/peerpolis-cli group invite --group <group_id> --ttl 24h
./bin/peerpolis-cli group join '<invite_token>'

# Share a local folder with that group.
./bin/peerpolis-cli share add --group <group_id> --path "$HOME/Music/jazz"

# Search the group catalogs joined by this peer.
./bin/peerpolis-cli search "Miles Davis"

# Get a loopback HTTP Range URL for a tracked file.
./bin/peerpolis-cli stream-url <group_id> <pieces_root_hex>
```

### Other areas of the CLI

```text
transfers list|watch|close        # live transfer telemetry and cancellation
global-share add|list|remove|override
storage get|set|reset             # daemon-owned pool/cache directories
bandwidth get|set                 # global and scheduled rate limits
diag                              # DHT/NAT/swarm diagnostics
gc run                            # storage garbage collection
audit run                         # piece-integrity audit and repair
device pair|join|confirm|list|revoke
identity export-mnemonic|recover|social-split|social-recover
session join|leave|status|cmd|watch   # synchronized listening sessions
stremio url                       # opt-in loopback Stremio addon bridge
```

Run `peerpolis-cli --help` for the full command list.

### Other binaries

- `peerpolis-relay` — Circuit Relay v2 / bootstrap node for peers behind NAT or CGNAT.
- `peerpolis-tui` — terminal monitor for headless seedboxes.
- `peerpolisd --headless` (or `--seedbox`) — 24/7 server profile.
- `pkg/node` — embed the daemon inside another Go program or mobile app.

---

## Configuration

`config.toml` lives in the data directory. If it is absent, built-in defaults apply;
commands such as `storage set` persist changes there. It covers listen addresses,
data-plane limits, bandwidth windows, seedbox behavior, optional metrics, the Stremio
bridge, and `[data_plane] extra_trackers` (an optional, operator-supplied fallback list;
no tracker domains ship with the project).

Operational notes:

- `SIGINT`/`SIGTERM` shut down cleanly, stop swarms, and checkpoint the SQLite WAL.
- Keys live under `identity/`; never commit them and never share them.
- The daemon is headless by design; use the CLI, TUI, or a client such as
  `peerpolis-music`.

---

## Tests

All automated tests are hermetic: temporary directories, ephemeral loopback ports, and
no public DHT or trackers.

```bash
CGO_ENABLED=0 go test -count=1 ./...
go test -race -count=1 ./internal/... ./cmd/...
make chaos-test        # multi-node resilience scenarios
make chaos-docker      # containerized chaos testbed (requires Docker)
```

---

## Roadmap and changelog

The authoritative roadmap lives in [`SPEC.md`](SPEC.md) (Section 8). Milestones cover
identity and cryptography, the control plane, the dual-client data plane, search and
channels, the collective pool and contract engine, the local API and streaming proxy,
multi-device pairing, NAT traversal, sessions, packaging, Debrid ingestion, global
shares, tracker interoperability, transfer lifecycle control, and release hygiene.

Release notes are tracked in [`CHANGELOG.md`](CHANGELOG.md); the release procedure is in
[`RELEASING.md`](RELEASING.md).

---

## Contributing

The project is early and moving quickly. Useful contributions right now:

- **Bug reports** with reproduction steps, logs (redact secrets), OS, and version.
- **Feature requests** describing the community problem, not only the implementation.
- **Protocol review** and adversarial testing of isolation, reciprocity, and contracts.
- **Documentation**, translations, packaging, and integration tests.

Engineering rules for contributors and AI agents live in [`AGENTS.md`](AGENTS.md):
spec-first changes, strict English in code/comments/docs, `CGO_ENABLED=0`, hermetic
tests, no hand-edited generated code, and no pushes or history rewrites without human
approval. Install the commit hooks with `make hooks-install`.

Please do not report security-sensitive issues in a public issue; contact the
maintainers privately first.

---

## Legal and ethical note

PeerPolis is neutral infrastructure: it ships no content, no catalog, and no tracker
domains. It is built for sharing material people have the right to share. Running the
software does not grant rights to any work; users and communities are responsible for
what they share and for complying with the laws that apply to them.

The project exists to support direct, consent-based collaboration — not to build a
surveillance or monetization platform on top of other people's work.

---

## License

PeerPolis is free software released under the **GNU General Public License v3.0 or
later**. See [`LICENSE`](LICENSE).

External dependencies retain their own licenses; see `go.mod` and `go.sum` for the
full dependency graph.
