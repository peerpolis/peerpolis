#!/usr/bin/env bash
# PeerPolis chaos impairment helper: symmetric NAT gateways, tc netem, and abrupt SIGKILL.
set -euo pipefail

log() { printf '[impair] %s\n' "$*" >&2; }
die() { printf '[impair] ERROR: %s\n' "$*" >&2; exit 1; }

usage() {
	cat >&2 <<'USAGE'
Usage: impair.sh <command> [flags]

Commands:
  nat-gateway --public-if IF --nat-if IF --peer-subnet CIDR \
              [--other-subnet CIDR] [--other-gateway IP]
      Configure endpoint-dependent (symmetric) MASQUERADE and strict FORWARD isolation,
      then sleep forever.

  netem --interface IF [--delay 120ms] [--jitter 30ms] [--loss 5%] [--clear]
      Apply or clear a deterministic tc qdisc netem rule.

  kill [--process peerpolisd] [--pattern REGEX]
      Send SIGKILL to the target process (abrupt peer termination).
USAGE
}

require_root() {
	if [[ ${EUID:-$(id -u)} -ne 0 ]]; then
		die "must run as root (NET_ADMIN is required)"
	fi
}

cmd_nat_gateway() {
	local public_if="" nat_if="" peer_subnet="" other_subnet="" other_gateway=""
	while [[ $# -gt 0 ]]; do
		case "$1" in
			--public-if) public_if="${2:?}"; shift 2 ;;
			--nat-if) nat_if="${2:?}"; shift 2 ;;
			--peer-subnet) peer_subnet="${2:?}"; shift 2 ;;
			--other-subnet) other_subnet="${2:-}"; shift 2 ;;
			--other-gateway) other_gateway="${2:-}"; shift 2 ;;
			*) die "unknown nat-gateway flag: $1" ;;
		esac
	done
	[[ -n "$public_if" && -n "$nat_if" && -n "$peer_subnet" ]] || die "nat-gateway requires --public-if, --nat-if, and --peer-subnet"
	require_root

	log "ip_forward=1 (public=$public_if nat=$nat_if peer_subnet=$peer_subnet)"
	sysctl -w net.ipv4.ip_forward=1 >/dev/null

	iptables -t nat -F POSTROUTING || true
	if ! iptables -t nat -A POSTROUTING -o "$public_if" -j MASQUERADE --random-fully 2>/dev/null; then
		log "iptables --random-fully unsupported; falling back to plain MASQUERADE"
		iptables -t nat -A POSTROUTING -o "$public_if" -j MASQUERADE
	fi

	iptables -F FORWARD || true
	iptables -P FORWARD DROP
	iptables -A FORWARD -i "$nat_if" -o "$public_if" -j ACCEPT
	iptables -A FORWARD -i "$public_if" -o "$nat_if" -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT

	# Deterministically prevent any lateral path between the two private NAT subnets.
	if [[ -n "$other_subnet" ]]; then
		iptables -A FORWARD -s "$peer_subnet" -d "$other_subnet" -j DROP
		iptables -A FORWARD -s "$other_subnet" -d "$peer_subnet" -j DROP
	fi
	if [[ -n "$other_gateway" ]]; then
		iptables -A FORWARD -s "$peer_subnet" -d "$other_gateway" -j DROP
		iptables -A FORWARD -d "$other_gateway" -s "$peer_subnet" -j DROP
	fi

	log "symmetric NAT gateway ready; keeping container alive"
	exec sleep infinity
}

cmd_netem() {
	local interface="" delay="120ms" jitter="30ms" loss="5%" clear="0"
	while [[ $# -gt 0 ]]; do
		case "$1" in
			--interface) interface="${2:?}"; shift 2 ;;
			--delay) delay="${2:?}"; shift 2 ;;
			--jitter) jitter="${2:?}"; shift 2 ;;
			--loss) loss="${2:?}"; shift 2 ;;
			--clear) clear="1"; shift ;;
			*) die "unknown netem flag: $1" ;;
		esac
	done
	[[ -n "$interface" ]] || die "netem requires --interface"
	require_root
	command -v tc >/dev/null 2>&1 || die "tc (iproute2) is not installed"

	if [[ "$clear" == "1" ]]; then
		tc qdisc del dev "$interface" root 2>/dev/null || true
		log "cleared netem on $interface"
		return 0
	fi

	tc qdisc del dev "$interface" root 2>/dev/null || true
	tc qdisc add dev "$interface" root netem delay "$delay" "$jitter" loss "$loss"
	log "applied netem on $interface: delay=$delay jitter=$jitter loss=$loss"
	tc qdisc show dev "$interface"
}

cmd_kill() {
	local process="peerpolisd" pattern=""
	while [[ $# -gt 0 ]]; do
		case "$1" in
			--process) process="${2:?}"; shift 2 ;;
			--pattern) pattern="${2:?}"; shift 2 ;;
			*) die "unknown kill flag: $1" ;;
		esac
	done
	if [[ -n "$pattern" ]]; then
		pkill -KILL -f "$pattern" || die "no process matched pattern $pattern"
		log "SIGKILL sent to pattern $pattern"
		return 0
	fi
	pkill -KILL -x "$process" || die "no process named $process"
	log "SIGKILL sent to $process"
}

main() {
	[[ $# -gt 0 ]] || { usage; exit 2; }
	local cmd="$1"
	shift
	case "$cmd" in
		nat-gateway) cmd_nat_gateway "$@" ;;
		netem) cmd_netem "$@" ;;
		kill) cmd_kill "$@" ;;
		-h|--help|help) usage ;;
		*) die "unknown command: $cmd" ;;
	esac
}

main "$@"
