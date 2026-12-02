# PeerPolis Milestone 10 — Chaos Network Testbed

The testbed validates resilient behaviour under hostile networking without weakening any
production guardrail: every binary remains `CGO_ENABLED=0`, the private swarm stays
`ISOLATED`, and loopback-only HTTP/gRPC listeners are preserved inside each container.

## 1. Hermetic Go chaos suite (no Docker required)

The fastest and CI-friendly entry point is a pure-Go multi-node suite that uses
`pkg/node.Node`, an in-process `peerpolis-relay`, `connmgr.ConnectionGater`, ephemeral
loopback ports, and `t.TempDir()`:

```bash
# Standard zero-CGo run
CGO_ENABLED=0 go test -count=1 -v ./testbed/chaos/

# Race-detector run (requires CGo on the developer host)
go test -race -count=1 -v ./testbed/chaos/

# Through the Makefile
make chaos-test
```

Scenarios:

| Test | What it proves |
| :--- | :--- |
| `TestChaos_PartitionReconnectAndConvergence` | A node is stopped, concurrent DAG writes and a catalog manifest are published, then the node restarts and converges on the exact application event set, indexes FTS5, and serves SHA-256-verified HTTP `200` + `206` Range responses. |
| `TestChaos_SymmetricNATRelayFailover` | A connection gater rejects every direct dial/accept between two peers; only `/p2p-circuit` survives. Group DAG sync and an isolated BEP 52 payload are transferred over Circuit Relay v2, verified by relay byte/circuit counters and SHA-256. |
| `TestChaos_AbruptKillPoolHealingAndPartyHandoff` | Four peers with a proactive storage pool and an active Listening Party lose the publisher/host and one pool seeder abruptly; the healer restores `target_redundancy_factor=2` through a `REDUNDANCY_HEAL` lease and survivors deterministically elect a new party host after the heartbeat TTL. |
| `TestChaos_ConcurrentPeerChurn` | Concurrent join / publish / disconnect / reconnect cycles run cleanly under `-race` and every tagged write converges into the hub's DAG. |

## 2. Docker Compose + `tc netem` harness

### Requirements

* Docker Engine 24+ with the Compose v2 plugin.
* Linux host kernel with `sch_netem`, `iptables`, and permission to create `NET_ADMIN`
  containers (rootful Docker or an equivalent rootless configuration).
* No host ports are published; all payload traffic stays inside the Docker networks.

### Topology

```
                 public-net 10.90.0.0/24
   relay (10.90.0.10)      seedbox (10.90.0.11)
        |                        |
   nat-gw-a (10.90.0.2)    nat-gw-b (10.90.0.3)
        |  nat-a 10.91.1.0/24    |  nat-b 10.91.2.0/24
   peer-a (10.91.1.10)    peer-b (10.91.2.10)
```

* `nat-a` and `nat-b` are Docker `internal: true` networks with no shared bridge.
* Each gateway performs `MASQUERADE --random-fully` (endpoint-dependent port
  randomization) and drops all lateral traffic between the two private subnets and the
  other gateway. Direct peer-a ↔ peer-b dials and hole punching therefore fail.
* `NET_ADMIN` is granted only to `nat-gw-a`, `nat-gw-b`, `peer-a`, and `peer-b`.

### Run

```bash
# All three scenarios (netem, symmetric NAT/relay, SIGKILL/heal)
./testbed/run-chaos.sh --scenario all

# Individual scenarios
./testbed/run-chaos.sh --scenario netem
./testbed/run-chaos.sh --scenario nat-relay
./testbed/run-chaos.sh --scenario sigkill-heal

# Through the Makefile
make chaos-docker
```

`run-chaos.sh` installs an `EXIT`/`INT`/`TERM` trap that tears down
`docker compose down -v --remove-orphans` and clears the queued `tc` rules with the
containers. Exit code `0` means every requested scenario passed; non-zero means a
verifier failed.

### Verifier (`chaos-runner`)

`testbed/cmd/chaos-runner` is a pure-Go verifier with deterministic exit codes:

```bash
chaos-runner wait-ready     --addr 127.0.0.1:17421 --group <gid> --members 3
chaos-runner verify-stream  --addr 127.0.0.1:17421 --group <gid> --query payload.bin \
                            --sha256 <hex> --range-bytes 65536
chaos-runner verify-relay   --metrics-url http://127.0.0.1:17423/metrics \
                            --min-bytes 1 --min-circuits 1 --min-reservations 1
chaos-runner verify-healing --addr 127.0.0.1:17421 --group <gid> --members 2 --min-leases 0
```

### Manual impairment

```bash
# Apply / clear netem on a container interface
docker compose -f testbed/docker-compose.yml exec -T nat-gw-a \
  /opt/chaos/impair.sh netem --interface eth1 --delay 120ms --jitter 30ms --loss 5%
docker compose -f testbed/docker-compose.yml exec -T nat-gw-a \
  /opt/chaos/impair.sh netem --interface eth1 --clear

# Abruptly SIGKILL a peer daemon
docker compose -f testbed/docker-compose.yml exec -T peer-b \
  /opt/chaos/impair.sh kill --process peerpolisd
```

### Security notes

* The daemon keeps its gRPC (`unix://` on Unix, `127.0.0.1:17421` on Windows) and HTTP
  Range (`127.0.0.1:17420`) listeners loopback-only. The runner queries them with
  `docker compose exec`, never through a published host port.
* `testbed/scripts/impair.sh` is only effective for containers explicitly granted
  `NET_ADMIN`; `relay` and `seedbox` run without it.
