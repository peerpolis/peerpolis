#!/usr/bin/env bash
# End-to-end Docker Compose chaos runner for the PeerPolis network testbed.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE=(docker compose -f "${SCRIPT_DIR}/docker-compose.yml")
SCENARIO="all"

log() { printf '[run-chaos] %s\n' "$*"; }
die() { printf '[run-chaos] ERROR: %s\n' "$*" >&2; exit 1; }

usage() {
	cat <<'USAGE'
Usage: testbed/run-chaos.sh [--scenario all|netem|nat-relay|sigkill-heal]

Scenarios:
  netem        Inject tc netem latency/jitter/loss and verify catalog + HTTP Range continuity.
  nat-relay    Force peer-a/peer-b through symmetric NAT and Circuit Relay v2, then verify transfer.
  sigkill-heal SIGKILL the publisher/host and verify pool/catalog survival and party host handoff.
  all          Run netem, nat-relay, then sigkill-heal (default).
USAGE
}

while [[ $# -gt 0 ]]; do
	case "$1" in
		--scenario) SCENARIO="${2:?}"; shift 2 ;;
		-h|--help|help) usage; exit 0 ;;
		*) die "unknown argument: $1" ;;
	esac
done

case "$SCENARIO" in
	all|netem|nat-relay|sigkill-heal) ;;
	*) die "invalid --scenario: $SCENARIO" ;;
esac

cleanup() {
	log "tearing down testbed containers, networks, and volumes"
	"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

dc() { "${COMPOSE[@]}" "$@"; }

wait_daemon() {
	local container="$1"
	for _ in $(seq 1 90); do
		if dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 ping >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	die "peerpolisd in $container did not become ready"
}

new_group() {
	local container="$1" name="$2"
	local out
	out="$(dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 group create --name "$name" --tier private --pool-cap 67108864)"
	printf '%s\n' "$out" | awk '/^created group /{print $3}'
}

new_invite() {
	local container="$1" group="$2"
	dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 group invite --group "$group" --ttl 1h
}

join_group() {
	local container="$1" token="$2"
	dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 group join "$token"
}

wait_members() {
	local container="$1" group="$2" members="$3"
	dc exec -T "$container" chaos-runner wait-ready --addr 127.0.0.1:17421 --group "$group" --members "$members" --timeout 120s
}

wait_relayed() {
	local container="$1"
	for _ in $(seq 1 90); do
		if dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 diag 2>/dev/null | grep -q 'nat_reachability=NAT_REACHABILITY_RELAYED'; then
			return 0
		fi
		sleep 1
	done
	die "$container did not obtain a Circuit Relay v2 reservation"
}

make_payload() {
	local container="$1" size_kib="${2:-256}"
	dc exec -T "$container" sh -c "mkdir -p /data/share && dd if=/dev/urandom of=/data/share/payload.bin bs=1024 count=${size_kib} status=none"
	dc exec -T "$container" sha256sum /data/share/payload.bin | awk '{print $1}'
}

add_payload_share() {
	local container="$1" group="$2" proactive="${3:-false}"
	local out
	if [[ "$proactive" == "true" ]]; then
		out="$(dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 share add --group "$group" --path /data/share --title chaos-payload --visibility isolated --proactive-seed)"
	else
		out="$(dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 share add --group "$group" --path /data/share --title chaos-payload --visibility isolated)"
	fi
	printf '%s\n' "$out" | sed -n 's/.*info_hash_v2=\([0-9a-fA-F]*\).*/\1/p'
}

download_payload() {
	local container="$1" group="$2" info_hash="$3"
	dc exec -T "$container" peerpolis-cli --addr 127.0.0.1:17421 download --group "$group" --info-hash "$info_hash" --dest /data/download --wait
}

verify_stream() {
	local container="$1" group="$2" hash="$3"
	dc exec -T "$container" chaos-runner verify-stream --addr 127.0.0.1:17421 --group "$group" --query payload.bin --sha256 "$hash" --range-bytes 65536 --timeout 180s
}

bootstrap_topology() {
	dc build
	dc up -d relay

	local relay_peer=""
	for _ in $(seq 1 60); do
		relay_peer="$(dc logs relay 2>&1 | sed -n 's/.*peer_id=\([A-Za-z0-9]*\).*/\1/p' | tail -n1 || true)"
		if [[ -n "$relay_peer" ]]; then
			break
		fi
		sleep 1
	done
	[[ -n "$relay_peer" ]] || die "could not discover peerpolis-relay PeerID"

	export RELAY_ADDR="/ip4/10.90.0.10/tcp/4001/p2p/${relay_peer}"
	log "relay peer id: ${relay_peer}"
	dc up -d --no-deps seedbox nat-gw-a nat-gw-b peer-a peer-b

	wait_daemon seedbox
	wait_daemon peer-a
	wait_daemon peer-b
}

scenario_netem() {
	log "=== Scenario 1: latency & packet loss (tc netem) ==="
	local group invite hash info_hash
	group="$(new_group seedbox chaos-netem)"
	invite="$(new_invite seedbox "$group")"
	join_group peer-a "$invite"
	join_group peer-b "$invite"
	wait_members peer-a "$group" 3

	hash="$(make_payload seedbox 256)"
	info_hash="$(add_payload_share seedbox "$group" false)"
	[[ -n "$info_hash" ]] || die "failed to resolve info_hash_v2 for the netem share"
	log "share info_hash_v2=${info_hash} sha256=${hash}"

	log "injecting delay 120ms 30ms loss 5% on both NAT gateways"
	dc exec -T nat-gw-a /opt/chaos/impair.sh netem --interface eth1 --delay 120ms --jitter 30ms --loss 5%
	dc exec -T nat-gw-a /opt/chaos/impair.sh netem --interface eth0 --delay 120ms --jitter 30ms --loss 5%
	dc exec -T nat-gw-b /opt/chaos/impair.sh netem --interface eth1 --delay 120ms --jitter 30ms --loss 5%
	dc exec -T nat-gw-b /opt/chaos/impair.sh netem --interface eth0 --delay 120ms --jitter 30ms --loss 5%

	download_payload peer-a "$group" "$info_hash"
	wait_members peer-b "$group" 3
	verify_stream peer-a "$group" "$hash"
	log "scenario netem PASSED"
}

scenario_nat_relay() {
	log "=== Scenario 2: symmetric NAT & Circuit Relay v2 failover ==="
	local group invite_a invite_seedbox hash info_hash
	group="$(new_group peer-a chaos-nat-relay)"
	wait_relayed peer-a
	invite_a="$(new_invite peer-a "$group")"

	# Seedbox joins through peer-a's relay reservation, then peer-a dials the seedbox
	# directly outbound so the public seedbox can bridge encrypted GossipSub traffic.
	join_group seedbox "$invite_a"
	invite_seedbox="$(new_invite seedbox "$group")"
	join_group peer-a "$invite_seedbox"

	# peer-b joins through peer-a's /p2p-circuit address: direct dialing is impossible.
	join_group peer-b "$invite_a"
	wait_members peer-a "$group" 3
	wait_members peer-b "$group" 3

	# peer-a publishes the payload; peer-b must retrieve it over Circuit Relay v2.
	hash="$(make_payload peer-a 128)"
	info_hash="$(add_payload_share peer-a "$group" false)"
	[[ -n "$info_hash" ]] || die "failed to resolve info_hash_v2 for the relay share"

	download_payload peer-b "$group" "$info_hash"
	verify_stream peer-b "$group" "$hash"
	dc exec -T relay chaos-runner verify-relay --metrics-url http://127.0.0.1:17423/metrics --min-bytes 1 --min-circuits 1 --min-reservations 1
	log "scenario nat-relay PASSED"
}

scenario_sigkill_heal() {
	log "=== Scenario 3: abrupt SIGKILL & healing/host handoff ==="
	local group invite hash info_hash dead_peer host=""
	group="$(new_group seedbox chaos-sigkill)"
	invite="$(new_invite seedbox "$group")"
	join_group peer-a "$invite"
	join_group peer-b "$invite"
	wait_members peer-a "$group" 3

	hash="$(make_payload seedbox 128)"
	info_hash="$(add_payload_share seedbox "$group" false)"
	download_payload peer-a "$group" "$info_hash"
	download_payload peer-b "$group" "$info_hash"

	# Start a Listening Party with the seedbox as host, then kill it abruptly.
	dc exec -T seedbox peerpolis-cli --addr 127.0.0.1:17421 session join --group "$group" --name chaos-host
	dc exec -T peer-a peerpolis-cli --addr 127.0.0.1:17421 session join --group "$group" --name peer-a
	dc exec -T peer-b peerpolis-cli --addr 127.0.0.1:17421 session join --group "$group" --name peer-b
	dead_peer="$(dc exec -T seedbox peerpolis-cli --addr 127.0.0.1:17421 status | sed -n 's/.*peer_id=\([A-Za-z0-9]*\).*/\1/p')"
	log "SIGKILLing publisher/host peer ${dead_peer}"
	dc exec -T seedbox /opt/chaos/impair.sh kill --process peerpolisd || true

	for _ in $(seq 1 60); do
		host="$(dc exec -T peer-a peerpolis-cli --addr 127.0.0.1:17421 session status --group "$group" | sed -n 's/.*host=\([A-Za-z0-9]*\).*/\1/p' || true)"
		if [[ -n "$host" && "$host" != "$dead_peer" ]]; then
			break
		fi
		sleep 1
	done
	[[ -n "$host" && "$host" != "$dead_peer" ]] || die "Listening Party did not hand off the host role after SIGKILL"
	log "party host handed off to ${host}"

	dc exec -T peer-b chaos-runner verify-healing --addr 127.0.0.1:17421 --group "$group" --members 2 --min-leases 0 --timeout 120s
	verify_stream peer-b "$group" "$hash"
	log "scenario sigkill-heal PASSED"
}

bootstrap_topology

case "$SCENARIO" in
	netem) scenario_netem ;;
	nat-relay) scenario_nat_relay ;;
	sigkill-heal) scenario_sigkill_heal ;;
	all)
		scenario_netem
		scenario_nat_relay
		scenario_sigkill_heal
		;;
esac

log "all requested chaos scenarios PASSED"
