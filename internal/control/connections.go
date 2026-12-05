package control

import (
	"math"
	"sort"
	"strings"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Milestone 17 connection-inventory bounds.
const (
	// maxConnectionSnapshots bounds one ConnectionSnapshots call. Sorting happens before
	// truncation, so the retained subset is deterministic across calls.
	maxConnectionSnapshots = 1000
	// maxConnectionProtocols caps the per-connection open-stream protocol list.
	maxConnectionProtocols = 16
	// shortPeerIDLength is the display width used by peer_id_short and /p2p/<short>.
	shortPeerIDLength = 8

	connectionDirectionInbound  = "inbound"
	connectionDirectionOutbound = "outbound"
	discoverySourceUnknown      = "unknown"
)

// ConnectionEntry mirrors diag.ConnectionTelemetryEntry exactly: it is the control-plane
// view of one live libp2p connection, converted to the frozen diagnostics type by the
// caller that wires Host as a ConnectionsTelemetryProvider.
//
// LastActivityAt is best-effort: it is the newest of the connection open time and the
// open time of its newest still-open stream. It is not an idle heuristic and must not be
// presented as one.
type ConnectionEntry struct {
	PeerID          string
	PeerIDShort     string
	UserID          string
	Direction       string // "inbound" | "outbound"
	Transport       string // "tcp" | "quic" | "webtransport" | "other"
	Relayed         bool
	RemoteAddr      string
	OpenedAt        int64
	LastActivityAt  int64
	Protocols       []string
	ActiveStreams   uint32
	BytesIn         uint64
	BytesOut        uint64
	RateInBps       uint64
	RateOutBps      uint64
	DiscoverySource string // "inbound"|"mdns"|"dht"|"private_pex"|"manual"|"unknown"
	Limited         bool
}

// liveConnSnapshot is the libp2p-free extraction of one live connection. Keeping it a
// plain value lets tests exercise classification, timestamp selection, sorting, and
// bounding deterministically without constructing a real host.
type liveConnSnapshot struct {
	PeerID         string
	Direction      string
	Transport      string
	Relayed        bool
	RemoteAddr     string
	OpenedAt       int64
	LastActivityAt int64
	Protocols      []string
	ActiveStreams  uint32
	Limited        bool
}

// peerConnTelemetry carries the per-peer values gathered once per snapshot: the resolved
// authenticated UserID, the recorded discovery source (empty when there is no record), and
// the cumulative/rolling libp2p bandwidth counters.
type peerConnTelemetry struct {
	UserID     string
	Source     string
	BytesIn    uint64
	BytesOut   uint64
	RateInBps  uint64
	RateOutBps uint64
}

// ConnectionSnapshots returns a bounded, deterministic, point-in-time view of every live
// libp2p connection. It performs no network I/O and no blocking dials: it only reads the
// swarm's local connection table, the local bandwidth counter, the bounded discovery-source
// registry, and (when registered) the local authenticated-user resolver.
func (h *Host) ConnectionSnapshots() []ConnectionEntry {
	if h == nil || h.raw == nil {
		return nil
	}

	conns := h.raw.Network().Conns()
	if len(conns) == 0 {
		return nil
	}

	snaps := make([]liveConnSnapshot, 0, len(conns))
	peerIDs := make([]peer.ID, 0, len(conns))
	seenPeers := make(map[peer.ID]struct{}, len(conns))
	for _, conn := range conns {
		if conn == nil {
			continue
		}
		pid := conn.RemotePeer()
		if pid == "" {
			continue
		}
		snaps = append(snaps, snapshotLiveConn(conn))
		if _, ok := seenPeers[pid]; !ok {
			seenPeers[pid] = struct{}{}
			peerIDs = append(peerIDs, pid)
		}
	}
	if len(snaps) == 0 {
		return nil
	}

	// Resolve all user IDs in one bulk call and read all discovery sources in one lock
	// acquisition; neither happens while a libp2p network lock is held.
	userIDs := h.resolvePeerUserIDs(peerIDs)
	sources := h.peerSourcesFor(peerIDs)

	telemetry := make(map[string]peerConnTelemetry, len(peerIDs))
	for _, pid := range peerIDs {
		tel := peerConnTelemetry{
			UserID: userIDs[pid.String()],
			Source: sources[pid],
		}
		if h.bwCounter != nil {
			bandwidth := h.bwCounter.GetBandwidthForPeer(pid)
			tel.BytesIn = clampNonNegativeInt64(bandwidth.TotalIn)
			tel.BytesOut = clampNonNegativeInt64(bandwidth.TotalOut)
			tel.RateInBps = clampRateToUint64(bandwidth.RateIn)
			tel.RateOutBps = clampRateToUint64(bandwidth.RateOut)
		}
		telemetry[pid.String()] = tel
	}

	return buildConnectionEntries(snaps, telemetry)
}

// snapshotLiveConn extracts the libp2p-free telemetry of one live connection.
func snapshotLiveConn(conn network.Conn) liveConnSnapshot {
	if conn == nil {
		return liveConnSnapshot{}
	}

	stats := conn.Stat()
	remoteAddr := ""
	if maddr := conn.RemoteMultiaddr(); maddr != nil {
		remoteAddr = shortenP2PComponents(maddr.String())
	}

	lastActivity := stats.Opened
	streams := conn.GetStreams()
	protocols := make([]string, 0, len(streams))
	for _, stream := range streams {
		if stream == nil {
			continue
		}
		if opened := stream.Stat().Opened; opened.After(lastActivity) {
			lastActivity = opened
		}
		if proto := strings.TrimSpace(string(stream.Protocol())); proto != "" {
			protocols = append(protocols, proto)
		}
	}

	activeStreams := stats.NumStreams
	if activeStreams < 0 {
		activeStreams = 0
	}

	return liveConnSnapshot{
		PeerID:         conn.RemotePeer().String(),
		Direction:      classifyConnectionDirection(stats.Direction),
		Transport:      classifyConnectionTransport(remoteAddr),
		Relayed:        strings.Contains(remoteAddr, "/p2p-circuit"),
		RemoteAddr:     remoteAddr,
		OpenedAt:       stats.Opened.Unix(),
		LastActivityAt: lastActivity.Unix(),
		Protocols:      normalizeConnectionProtocols(protocols),
		ActiveStreams:  uint32(activeStreams),
		Limited:        stats.Limited,
	}
}

// buildConnectionEntries merges the pure connection extraction with per-peer telemetry,
// applies the direction-based discovery-source fallback, sorts deterministically by
// (PeerID, RemoteAddr, Direction) ascending, and then applies the 1000-entry bound.
func buildConnectionEntries(snaps []liveConnSnapshot, telemetry map[string]peerConnTelemetry) []ConnectionEntry {
	if len(snaps) == 0 {
		return nil
	}

	entries := make([]ConnectionEntry, 0, len(snaps))
	for _, snap := range snaps {
		tel := telemetry[snap.PeerID]
		source := tel.Source
		if source == "" {
			// A recorded source always wins; otherwise inbound connections are attributed
			// to the inbound path (the remote dialed us) and everything else is unknown.
			if snap.Direction == connectionDirectionInbound {
				source = connectionDirectionInbound
			} else {
				source = discoverySourceUnknown
			}
		}
		entries = append(entries, ConnectionEntry{
			PeerID:          snap.PeerID,
			PeerIDShort:     shortPeerID(snap.PeerID),
			UserID:          tel.UserID,
			Direction:       snap.Direction,
			Transport:       snap.Transport,
			Relayed:         snap.Relayed,
			RemoteAddr:      snap.RemoteAddr,
			OpenedAt:        snap.OpenedAt,
			LastActivityAt:  snap.LastActivityAt,
			Protocols:       append([]string(nil), snap.Protocols...),
			ActiveStreams:   snap.ActiveStreams,
			BytesIn:         tel.BytesIn,
			BytesOut:        tel.BytesOut,
			RateInBps:       tel.RateInBps,
			RateOutBps:      tel.RateOutBps,
			DiscoverySource: source,
			Limited:         snap.Limited,
		})
	}

	sort.SliceStable(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.PeerID != b.PeerID {
			return a.PeerID < b.PeerID
		}
		if a.RemoteAddr != b.RemoteAddr {
			return a.RemoteAddr < b.RemoteAddr
		}
		return a.Direction < b.Direction
	})
	if len(entries) > maxConnectionSnapshots {
		entries = entries[:maxConnectionSnapshots]
	}
	return entries
}

// resolvePeerUserIDs resolves peerIDs through the registered bulk resolver in one call.
// It returns nil when no resolver is registered, so Host remains fully functional in
// unauthenticated/test configurations (user IDs are simply empty).
func (h *Host) resolvePeerUserIDs(peerIDs []peer.ID) map[string]string {
	if h == nil || len(peerIDs) == 0 {
		return nil
	}
	h.mu.RLock()
	resolver := h.peerUserIDResolver
	h.mu.RUnlock()
	if resolver == nil {
		return nil
	}
	requested := make([]string, len(peerIDs))
	for i, pid := range peerIDs {
		requested[i] = pid.String()
	}
	return resolver(requested)
}

// SetPeerUserIDResolver registers the bulk authenticated-user resolver used by
// ConnectionSnapshots. The resolver receives the distinct remote peer ID strings of one
// snapshot and must return a PeerID -> UserID map; missing keys mean unauthenticated.
// Passing nil clears it. Host keeps working without a resolver.
func (h *Host) SetPeerUserIDResolver(fn func([]string) map[string]string) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.peerUserIDResolver = fn
	h.mu.Unlock()
}

// classifyConnectionDirection maps libp2p's direction enum to the frozen diagnostics
// vocabulary, classifying outbound only for DirOutbound and inbound otherwise.
func classifyConnectionDirection(direction network.Direction) string {
	if direction == network.DirOutbound {
		return connectionDirectionOutbound
	}
	return connectionDirectionInbound
}

// classifyConnectionTransport maps a remote multiaddr string to the frozen diagnostics
// transport vocabulary. WebTransport multiaddrs also carry /quic-v1, so they are matched
// first and reported as the more specific transport.
func classifyConnectionTransport(addr string) string {
	switch {
	case strings.Contains(addr, "/webtransport"):
		return "webtransport"
	case strings.Contains(addr, "/quic-v1") || strings.Contains(addr, "/quic"):
		return "quic"
	case strings.Contains(addr, "/tcp"):
		return "tcp"
	default:
		return "other"
	}
}

// shortenP2PComponents rewrites every /p2p/<peer-id> component of a multiaddr string to
// the first shortPeerIDLength characters of the peer ID, preserving all other components
// (including trailing components such as /p2p-circuit).
func shortenP2PComponents(addr string) string {
	if !strings.Contains(addr, "/p2p/") {
		return addr
	}
	parts := strings.Split(addr, "/")
	for i := 0; i+1 < len(parts); i++ {
		if parts[i] != "p2p" {
			continue
		}
		if id := parts[i+1]; len(id) > shortPeerIDLength {
			parts[i+1] = id[:shortPeerIDLength]
		}
		i++ // skip the ID component that was just rewritten
	}
	return strings.Join(parts, "/")
}

// normalizeConnectionProtocols trims, deduplicates, sorts ascending, and caps the protocol
// IDs of the open streams of one connection.
func normalizeConnectionProtocols(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	protocols := make([]string, 0, len(raw))
	for _, proto := range raw {
		proto = strings.TrimSpace(proto)
		if proto == "" {
			continue
		}
		if _, dup := seen[proto]; dup {
			continue
		}
		seen[proto] = struct{}{}
		protocols = append(protocols, proto)
	}
	if len(protocols) == 0 {
		return nil
	}
	sort.Strings(protocols)
	if len(protocols) > maxConnectionProtocols {
		protocols = protocols[:maxConnectionProtocols]
	}
	return protocols
}

// shortPeerID returns the display form of a peer ID (first 8 characters).
func shortPeerID(pid string) string {
	if len(pid) > shortPeerIDLength {
		return pid[:shortPeerIDLength]
	}
	return pid
}

// clampNonNegativeInt64 converts a monotonic byte counter to the diagnostics uint64
// vocabulary, clamping negative values to zero.
func clampNonNegativeInt64(value int64) uint64 {
	if value <= 0 {
		return 0
	}
	return uint64(value)
}

// clampRateToUint64 converts a float64 bytes-per-second rate to uint64, clamping negative,
// NaN, and out-of-range values.
func clampRateToUint64(rate float64) uint64 {
	if math.IsNaN(rate) || rate <= 0 {
		return 0
	}
	if rate >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(rate)
}
