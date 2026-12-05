package diag

import (
	"sort"
	"strings"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Milestone 17 bounds. Providers already cap their own output; these constants are a
// second, defensive bound so a misbehaving provider can never make a diagnostics
// snapshot grow without limit. They are applied after deterministic sorting, so the
// retained subset is stable across calls.
const (
	maxConnectionSnapshotEntries   = 1000
	maxTrackerSnapshotEntries      = 2048
	maxConnectionProtocolsPerEntry = 16
	maxProtocolConnectionCounters  = 32
)

// normalizePageOptions clamps request limits to their allowed range and keeps offsets.
func normalizePageOptions(opts PageOptions) PageOptions {
	out := opts
	out.ConnectionsLimit = clampPageLimit(opts.ConnectionsLimit, DefaultConnectionsLimit, MaxConnectionsLimit)
	out.TrackersLimit = clampPageLimit(opts.TrackersLimit, DefaultTrackersLimit, MaxTrackersLimit)
	return out
}

// clampPageLimit maps zero to the default and clamps oversized values to max.
func clampPageLimit(limit, defaultValue, maxValue uint32) uint32 {
	switch {
	case limit == 0:
		return defaultValue
	case limit > maxValue:
		return maxValue
	default:
		return limit
	}
}

// prepareConnections normalizes protocol lists, sorts deterministically, and applies the
// defensive full-set bound. Sorting happens before truncation so the result is stable.
func prepareConnections(raw []ConnectionTelemetryEntry) []ConnectionTelemetryEntry {
	if len(raw) == 0 {
		return nil
	}
	out := make([]ConnectionTelemetryEntry, len(raw))
	for i, entry := range raw {
		entry.Protocols = normalizeProtocolList(entry.Protocols)
		out[i] = entry
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.PeerID != b.PeerID {
			return a.PeerID < b.PeerID
		}
		if a.RemoteAddr != b.RemoteAddr {
			return a.RemoteAddr < b.RemoteAddr
		}
		return a.Direction < b.Direction
	})
	if len(out) > maxConnectionSnapshotEntries {
		out = out[:maxConnectionSnapshotEntries]
	}
	return out
}

// normalizeProtocolList sorts, deduplicates, and caps the open-stream protocol IDs of one
// connection entry.
func normalizeProtocolList(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, protocolID := range raw {
		protocolID = strings.TrimSpace(protocolID)
		if protocolID == "" {
			continue
		}
		if _, dup := seen[protocolID]; dup {
			continue
		}
		seen[protocolID] = struct{}{}
		out = append(out, protocolID)
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	if len(out) > maxConnectionProtocolsPerEntry {
		out = out[:maxConnectionProtocolsPerEntry]
	}
	return out
}

// prepareTrackers sorts trackers deterministically and applies the defensive full-set bound.
func prepareTrackers(raw []TrackerTelemetryEntry) []TrackerTelemetryEntry {
	if len(raw) == 0 {
		return nil
	}
	out := make([]TrackerTelemetryEntry, len(raw))
	copy(out, raw)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.InfoHashHex != b.InfoHashHex {
			return a.InfoHashHex < b.InfoHashHex
		}
		if a.Tier != b.Tier {
			return a.Tier < b.Tier
		}
		if a.Host != b.Host {
			return a.Host < b.Host
		}
		return a.TrackerID < b.TrackerID
	})
	if len(out) > maxTrackerSnapshotEntries {
		out = out[:maxTrackerSnapshotEntries]
	}
	return out
}

// paginateConnections applies offset/limit after sorting. It returns an empty, non-nil
// page when offset is past the end, and never returns more than limit entries.
func paginateConnections(full []ConnectionTelemetryEntry, offset, limit uint32) []ConnectionTelemetryEntry {
	start := uint64(offset)
	if start >= uint64(len(full)) {
		return []ConnectionTelemetryEntry{}
	}
	end := start + uint64(limit)
	if end > uint64(len(full)) {
		end = uint64(len(full))
	}
	return append([]ConnectionTelemetryEntry(nil), full[int(start):int(end)]...)
}

// paginateTrackers applies offset/limit after sorting with the same semantics as
// paginateConnections.
func paginateTrackers(full []TrackerTelemetryEntry, offset, limit uint32) []TrackerTelemetryEntry {
	start := uint64(offset)
	if start >= uint64(len(full)) {
		return []TrackerTelemetryEntry{}
	}
	end := start + uint64(limit)
	if end > uint64(len(full)) {
		end = uint64(len(full))
	}
	return append([]TrackerTelemetryEntry(nil), full[int(start):int(end)]...)
}

// buildConnectionSummary computes totals, protocol counters, plane counters, and
// discovery-source counters over the FULL bounded connection set (never over a page).
func buildConnectionSummary(conns []ConnectionTelemetryEntry, swarms []SwarmTelemetryEntry) *pbv1.ConnectionSummary {
	summary := &pbv1.ConnectionSummary{}

	protocolCounters := make(map[string]*pbv1.ProtocolConnectionCounter)
	discoveryCounts := make(map[pbv1.PeerDiscoverySource]uint32)

	for _, conn := range conns {
		summary.Total++
		direction := peerConnectionDirectionToProto(conn.Direction)
		switch direction {
		case pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_INBOUND:
			summary.Inbound++
		case pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_OUTBOUND:
			summary.Outbound++
		}
		if conn.Relayed {
			summary.Relayed++
		}
		summary.BytesInTotal += conn.BytesIn
		summary.BytesOutTotal += conn.BytesOut

		for _, protocolID := range conn.Protocols {
			if protocolID == "" {
				continue
			}
			counter := protocolCounters[protocolID]
			if counter == nil {
				counter = &pbv1.ProtocolConnectionCounter{Protocol: protocolID}
				protocolCounters[protocolID] = counter
			}
			counter.Connections++
			switch direction {
			case pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_INBOUND:
				counter.Inbound++
			case pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_OUTBOUND:
				counter.Outbound++
			}
		}

		if source := peerDiscoverySourceToProto(conn.DiscoverySource); source != pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_UNSPECIFIED {
			discoveryCounts[source]++
		}
	}

	if len(protocolCounters) > 0 {
		protocols := make([]string, 0, len(protocolCounters))
		for protocolID := range protocolCounters {
			protocols = append(protocols, protocolID)
		}
		sort.Strings(protocols)
		if len(protocols) > maxProtocolConnectionCounters {
			protocols = protocols[:maxProtocolConnectionCounters]
		}
		summary.ByProtocol = make([]*pbv1.ProtocolConnectionCounter, 0, len(protocols))
		for _, protocolID := range protocols {
			summary.ByProtocol = append(summary.ByProtocol, protocolCounters[protocolID])
		}
	}

	// by_plane is fixed-order private, public, derived from existing swarm telemetry.
	planePrivate := &pbv1.PlaneConnectionCounter{Plane: "private"}
	planePublic := &pbv1.PlaneConnectionCounter{Plane: "public"}
	for _, swarm := range swarms {
		var plane *pbv1.PlaneConnectionCounter
		switch swarm.ClientPlane {
		case "private":
			plane = planePrivate
		case "public":
			plane = planePublic
		default:
			continue
		}
		plane.ActivePeers += swarm.ActivePeers
		plane.ConnectedSeeders += swarm.ConnectedSeeders
		plane.BytesUploaded += swarm.BytesUploaded
		plane.BytesDownloaded += swarm.BytesDownloaded
	}
	summary.ByPlane = []*pbv1.PlaneConnectionCounter{planePrivate, planePublic}

	if len(discoveryCounts) > 0 {
		sources := make([]pbv1.PeerDiscoverySource, 0, len(discoveryCounts))
		for source := range discoveryCounts {
			sources = append(sources, source)
		}
		sort.Slice(sources, func(i, j int) bool { return sources[i] < sources[j] })
		summary.ByDiscovery = make([]*pbv1.DiscoverySourceCounter, 0, len(sources))
		for _, source := range sources {
			summary.ByDiscovery = append(summary.ByDiscovery, &pbv1.DiscoverySourceCounter{
				Source: source,
				Peers:  discoveryCounts[source],
			})
		}
	}

	return summary
}

// trackerStateOrder is the deterministic reporting order for per-state tracker counters
// (it matches the TrackerState enum's zero-to-four declaration order).
var trackerStateOrder = []string{"active", "idle", "error", "disabled"}

// buildTrackerStateCounters counts trackers per state over the FULL bounded tracker set.
func buildTrackerStateCounters(trackers []TrackerTelemetryEntry) []TrackerStateCounter {
	if len(trackers) == 0 {
		return nil
	}
	counts := make(map[string]uint32, len(trackerStateOrder))
	for _, tracker := range trackers {
		switch tracker.State {
		case "active", "idle", "error", "disabled":
			counts[tracker.State]++
		}
	}
	out := make([]TrackerStateCounter, 0, len(counts))
	for _, state := range trackerStateOrder {
		if count, ok := counts[state]; ok {
			out = append(out, TrackerStateCounter{State: state, Count: count})
		}
	}
	return out
}

func peerConnectionDirectionToProto(direction string) pbv1.PeerConnectionDirection {
	switch strings.ToLower(strings.TrimSpace(direction)) {
	case "inbound":
		return pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_INBOUND
	case "outbound":
		return pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_OUTBOUND
	default:
		return pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_UNSPECIFIED
	}
}

func peerTransportToProto(transport string) pbv1.PeerTransport {
	switch strings.ToLower(strings.TrimSpace(transport)) {
	case "tcp":
		return pbv1.PeerTransport_PEER_TRANSPORT_TCP
	case "quic":
		return pbv1.PeerTransport_PEER_TRANSPORT_QUIC
	case "webtransport":
		return pbv1.PeerTransport_PEER_TRANSPORT_WEBTRANSPORT
	case "other":
		return pbv1.PeerTransport_PEER_TRANSPORT_OTHER
	default:
		return pbv1.PeerTransport_PEER_TRANSPORT_UNSPECIFIED
	}
}

func peerDiscoverySourceToProto(source string) pbv1.PeerDiscoverySource {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "inbound":
		return pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_INBOUND
	case "mdns":
		return pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_MDNS
	case "dht":
		return pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_DHT
	case "private_pex":
		return pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_PRIVATE_PEX
	case "manual":
		return pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_MANUAL
	case "unknown":
		return pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_UNKNOWN
	default:
		return pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_UNSPECIFIED
	}
}

func trackerProtocolToProto(protocol string) pbv1.TrackerProtocol {
	switch strings.ToLower(strings.TrimSpace(protocol)) {
	case "http":
		return pbv1.TrackerProtocol_TRACKER_PROTOCOL_HTTP
	case "https":
		return pbv1.TrackerProtocol_TRACKER_PROTOCOL_HTTPS
	case "udp":
		return pbv1.TrackerProtocol_TRACKER_PROTOCOL_UDP
	case "ws":
		return pbv1.TrackerProtocol_TRACKER_PROTOCOL_WS
	case "wss":
		return pbv1.TrackerProtocol_TRACKER_PROTOCOL_WSS
	case "other":
		return pbv1.TrackerProtocol_TRACKER_PROTOCOL_OTHER
	default:
		return pbv1.TrackerProtocol_TRACKER_PROTOCOL_UNSPECIFIED
	}
}

func trackerOriginToProto(origin string) pbv1.TrackerOrigin {
	switch strings.ToLower(strings.TrimSpace(origin)) {
	case "metainfo":
		return pbv1.TrackerOrigin_TRACKER_ORIGIN_METAINFO
	case "magnet":
		return pbv1.TrackerOrigin_TRACKER_ORIGIN_MAGNET
	case "request":
		return pbv1.TrackerOrigin_TRACKER_ORIGIN_REQUEST
	case "config":
		return pbv1.TrackerOrigin_TRACKER_ORIGIN_CONFIG
	default:
		return pbv1.TrackerOrigin_TRACKER_ORIGIN_UNSPECIFIED
	}
}

func trackerStateToProto(state string) pbv1.TrackerState {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "active":
		return pbv1.TrackerState_TRACKER_STATE_ACTIVE
	case "idle":
		return pbv1.TrackerState_TRACKER_STATE_IDLE
	case "error":
		return pbv1.TrackerState_TRACKER_STATE_ERROR
	case "disabled":
		return pbv1.TrackerState_TRACKER_STATE_DISABLED
	default:
		return pbv1.TrackerState_TRACKER_STATE_UNSPECIFIED
	}
}
