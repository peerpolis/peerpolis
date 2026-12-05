package diag

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type fakeConnectionsProvider struct {
	entries []ConnectionTelemetryEntry
}

func (f fakeConnectionsProvider) ConnectionSnapshots() []ConnectionTelemetryEntry {
	return f.entries
}

type fakeTrackersProvider struct {
	entries []TrackerTelemetryEntry
}

func (f fakeTrackersProvider) TrackerStatusSnapshots() []TrackerTelemetryEntry {
	return f.entries
}

type fakeSwarmsProvider struct {
	entries []SwarmTelemetryEntry
}

func (f fakeSwarmsProvider) SwarmTelemetrySnapshots() []SwarmTelemetryEntry {
	return f.entries
}

func m17ConnectionFixture() []ConnectionTelemetryEntry {
	return []ConnectionTelemetryEntry{
		{
			PeerID:          "peer-b",
			PeerIDShort:     "peer-b",
			UserID:          "user-2",
			Direction:       "outbound",
			Transport:       "quic",
			RemoteAddr:      "/ip4/10.0.0.2/udp/4001/quic-v1",
			OpenedAt:        100,
			LastActivityAt:  250,
			Protocols:       []string{"/peerpolis/sync/1.0.0", "/peerpolis/search/1.0.0", "/peerpolis/sync/1.0.0"},
			ActiveStreams:   2,
			BytesIn:         100,
			BytesOut:        200,
			RateInBps:       11,
			RateOutBps:      22,
			DiscoverySource: "dht",
			Limited:         true,
		},
		{
			PeerID:          "peer-a",
			PeerIDShort:     "peer-a",
			Direction:       "inbound",
			Transport:       "tcp",
			Relayed:         true,
			RemoteAddr:      "/ip4/10.0.0.1/tcp/4001/p2p/12D3KooWShort",
			OpenedAt:        50,
			LastActivityAt:  60,
			Protocols:       []string{"/peerpolis/bt/1.0.0"},
			ActiveStreams:   1,
			BytesIn:         1000,
			BytesOut:        2000,
			DiscoverySource: "inbound",
		},
		{
			PeerID:          "peer-a",
			PeerIDShort:     "peer-a",
			Direction:       "outbound",
			Transport:       "webtransport",
			RemoteAddr:      "/ip4/10.0.0.3/udp/4001/webtransport",
			OpenedAt:        70,
			Protocols:       nil,
			DiscoverySource: "manual",
		},
		{
			PeerID:          "peer-c",
			PeerIDShort:     "peer-c",
			Direction:       "inbound",
			Transport:       "other",
			RemoteAddr:      "/ip6/::1/tcp/9000",
			OpenedAt:        80,
			Protocols:       []string{"/peerpolis/audit/1.0.0"},
			DiscoverySource: "private_pex",
			Limited:         false,
		},
	}
}

func m17SwarmFixture() []SwarmTelemetryEntry {
	return []SwarmTelemetryEntry{
		{GroupID: "g-private", InfoHashV2Hex: "aa", ClientPlane: "private", ActivePeers: 2, ConnectedSeeders: 1, BytesUploaded: 10, BytesDownloaded: 20},
		{GroupID: "g-public", InfoHashV2Hex: "bb", ClientPlane: "public", ActivePeers: 3, ConnectedSeeders: 2, BytesUploaded: 30, BytesDownloaded: 40},
		{GroupID: "g-public-2", InfoHashV2Hex: "cc", ClientPlane: "public", ActivePeers: 4, ConnectedSeeders: 0, BytesUploaded: 50, BytesDownloaded: 60},
	}
}

func TestM17ConnectionsProto(t *testing.T) {
	t.Parallel()

	collector := NewCollector(CollectorConfig{
		Connections: fakeConnectionsProvider{entries: m17ConnectionFixture()},
		Data:        fakeSwarmsProvider{entries: m17SwarmFixture()},
	})
	snap, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	// Deterministic ordering by (PeerID, RemoteAddr, Direction).
	if snap.ConnectionsTotal != 4 {
		t.Fatalf("ConnectionsTotal = %d, want 4", snap.ConnectionsTotal)
	}
	gotOrder := make([]string, 0, len(snap.Connections))
	for _, entry := range snap.Connections {
		gotOrder = append(gotOrder, entry.PeerID+"|"+entry.RemoteAddr+"|"+entry.Direction)
	}
	wantOrder := []string{
		"peer-a|/ip4/10.0.0.1/tcp/4001/p2p/12D3KooWShort|inbound",
		"peer-a|/ip4/10.0.0.3/udp/4001/webtransport|outbound",
		"peer-b|/ip4/10.0.0.2/udp/4001/quic-v1|outbound",
		"peer-c|/ip6/::1/tcp/9000|inbound",
	}
	if strings.Join(gotOrder, "\n") != strings.Join(wantOrder, "\n") {
		t.Fatalf("connection order = %v, want %v", gotOrder, wantOrder)
	}

	// Protocols are sorted, deduplicated, and capped.
	second := snap.Connections[2]
	if strings.Join(second.Protocols, ",") != "/peerpolis/search/1.0.0,/peerpolis/sync/1.0.0" {
		t.Fatalf("normalized protocols = %v", second.Protocols)
	}

	summary := snap.ConnectionSummary
	if summary == nil {
		t.Fatal("ConnectionSummary is nil")
	}
	if summary.Total != 4 || summary.Inbound != 2 || summary.Outbound != 2 || summary.Relayed != 1 {
		t.Fatalf("summary totals = total:%d inbound:%d outbound:%d relayed:%d",
			summary.Total, summary.Inbound, summary.Outbound, summary.Relayed)
	}
	if summary.BytesInTotal != 1100 || summary.BytesOutTotal != 2200 {
		t.Fatalf("summary bytes = in:%d out:%d", summary.BytesInTotal, summary.BytesOutTotal)
	}
	if len(summary.ByProtocol) != 4 {
		t.Fatalf("by_protocol len = %d, want 4: %+v", len(summary.ByProtocol), summary.ByProtocol)
	}
	wantProtocols := []string{
		"/peerpolis/audit/1.0.0",
		"/peerpolis/bt/1.0.0",
		"/peerpolis/search/1.0.0",
		"/peerpolis/sync/1.0.0",
	}
	for i, counter := range summary.ByProtocol {
		if counter.Protocol != wantProtocols[i] {
			t.Fatalf("by_protocol[%d] = %q, want %q", i, counter.Protocol, wantProtocols[i])
		}
		if counter.Connections != 1 {
			t.Fatalf("by_protocol[%d].connections = %d, want 1", i, counter.Connections)
		}
	}
	if summary.ByProtocol[1].Inbound != 1 || summary.ByProtocol[1].Outbound != 0 {
		t.Fatalf("bt counter = %+v", summary.ByProtocol[1])
	}
	if summary.ByProtocol[3].Outbound != 1 {
		t.Fatalf("sync counter = %+v", summary.ByProtocol[3])
	}

	// by_plane is fixed order private, public and sums swarm telemetry.
	if len(summary.ByPlane) != 2 {
		t.Fatalf("by_plane len = %d", len(summary.ByPlane))
	}
	if summary.ByPlane[0].Plane != "private" || summary.ByPlane[1].Plane != "public" {
		t.Fatalf("by_plane order = %q,%q", summary.ByPlane[0].Plane, summary.ByPlane[1].Plane)
	}
	if summary.ByPlane[0].ActivePeers != 2 || summary.ByPlane[0].ConnectedSeeders != 1 ||
		summary.ByPlane[0].BytesUploaded != 10 || summary.ByPlane[0].BytesDownloaded != 20 {
		t.Fatalf("private plane = %+v", summary.ByPlane[0])
	}
	if summary.ByPlane[1].ActivePeers != 7 || summary.ByPlane[1].ConnectedSeeders != 2 ||
		summary.ByPlane[1].BytesUploaded != 80 || summary.ByPlane[1].BytesDownloaded != 100 {
		t.Fatalf("public plane = %+v", summary.ByPlane[1])
	}

	// by_discovery is sorted by enum value and counts peers.
	wantDiscovery := []pbv1.PeerDiscoverySource{
		pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_INBOUND,
		pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_DHT,
		pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_PRIVATE_PEX,
		pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_MANUAL,
	}
	if len(summary.ByDiscovery) != len(wantDiscovery) {
		t.Fatalf("by_discovery len = %d: %+v", len(summary.ByDiscovery), summary.ByDiscovery)
	}
	for i, counter := range summary.ByDiscovery {
		if counter.Source != wantDiscovery[i] || counter.Peers != 1 {
			t.Fatalf("by_discovery[%d] = %+v, want source %s peers 1", i, counter, wantDiscovery[i])
		}
	}

	// Enum mapping in the protobuf projection.
	resp := snap.ToProto()
	first := resp.GetConnections()[0]
	if first.GetDirection() != pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_INBOUND {
		t.Fatalf("direction = %s", first.GetDirection())
	}
	if first.GetTransport() != pbv1.PeerTransport_PEER_TRANSPORT_TCP {
		t.Fatalf("transport = %s", first.GetTransport())
	}
	if first.GetDiscoverySource() != pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_INBOUND {
		t.Fatalf("discovery = %s", first.GetDiscoverySource())
	}
	if !first.GetRelayed() || first.GetPeerId() != "peer-a" {
		t.Fatalf("first connection = %+v", first)
	}
	if resp.GetConnections()[2].GetTransport() != pbv1.PeerTransport_PEER_TRANSPORT_QUIC {
		t.Fatalf("quic transport = %s", resp.GetConnections()[2].GetTransport())
	}
	if resp.GetConnections()[2].GetLimited() != true {
		t.Fatal("limited flag not mapped")
	}
	if resp.GetConnections()[1].GetTransport() != pbv1.PeerTransport_PEER_TRANSPORT_WEBTRANSPORT {
		t.Fatalf("webtransport = %s", resp.GetConnections()[1].GetTransport())
	}
	if resp.GetConnections()[3].GetTransport() != pbv1.PeerTransport_PEER_TRANSPORT_OTHER {
		t.Fatalf("other transport = %s", resp.GetConnections()[3].GetTransport())
	}
	if resp.GetConnectionsTotal() != 4 || resp.GetConnectionsLimit() != DefaultConnectionsLimit {
		t.Fatalf("totals/limits = %d/%d", resp.GetConnectionsTotal(), resp.GetConnectionsLimit())
	}
}

func TestM17PaginationClamps(t *testing.T) {
	t.Parallel()

	conns := make([]ConnectionTelemetryEntry, 250)
	for i := range conns {
		conns[i] = ConnectionTelemetryEntry{
			PeerID:     "peer-" + strings.Repeat("a", i%7) + string(rune('a'+i%26)) + "-" + itoa(i),
			RemoteAddr: "/ip4/10.0.0.1/tcp/" + itoa(1000+i),
			Direction:  "inbound",
		}
	}
	trackers := make([]TrackerTelemetryEntry, 600)
	for i := range trackers {
		trackers[i] = TrackerTelemetryEntry{
			InfoHashHex: "hash-" + itoa(i),
			TrackerID:   "id-" + itoa(i),
			Host:        "https://tracker.example:443",
			State:       "idle",
		}
	}
	collector := NewCollector(CollectorConfig{
		Connections: fakeConnectionsProvider{entries: conns},
		Trackers:    fakeTrackersProvider{entries: trackers},
	})

	cases := []struct {
		name          string
		opts          PageOptions
		wantConnLen   int
		wantTrackLen  int
		wantConnLimit uint32
		wantTrkLimit  uint32
	}{
		{name: "zero limits select defaults", opts: PageOptions{}, wantConnLen: 50, wantTrackLen: 100, wantConnLimit: 50, wantTrkLimit: 100},
		{name: "oversized limits clamp to max", opts: PageOptions{ConnectionsLimit: 999, TrackersLimit: 9999}, wantConnLen: 200, wantTrackLen: 500, wantConnLimit: 200, wantTrkLimit: 500},
		{name: "offset past end returns empty page", opts: PageOptions{ConnectionsOffset: 1000, TrackersOffset: 1000}, wantConnLen: 0, wantTrackLen: 0, wantConnLimit: 50, wantTrkLimit: 100},
		{name: "partial page is bounded", opts: PageOptions{ConnectionsOffset: 240, ConnectionsLimit: 20, TrackersOffset: 550, TrackersLimit: 100}, wantConnLen: 10, wantTrackLen: 50, wantConnLimit: 20, wantTrkLimit: 100},
		{name: "page never exceeds max", opts: PageOptions{ConnectionsOffset: 0, ConnectionsLimit: 500, TrackersOffset: 0, TrackersLimit: 500}, wantConnLen: 200, wantTrackLen: 500, wantConnLimit: 200, wantTrkLimit: 500},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			snap, err := collector.SnapshotPage(context.Background(), tc.opts)
			if err != nil {
				t.Fatalf("SnapshotPage: %v", err)
			}
			if len(snap.Connections) != tc.wantConnLen {
				t.Fatalf("connections page len = %d, want %d", len(snap.Connections), tc.wantConnLen)
			}
			if len(snap.Trackers) != tc.wantTrackLen {
				t.Fatalf("trackers page len = %d, want %d", len(snap.Trackers), tc.wantTrackLen)
			}
			if snap.ConnectionsTotal != 250 || snap.TrackersTotal != 600 {
				t.Fatalf("totals = %d/%d, want 250/600", snap.ConnectionsTotal, snap.TrackersTotal)
			}
			if snap.ConnectionsLimit != tc.wantConnLimit || snap.TrackersLimit != tc.wantTrkLimit {
				t.Fatalf("limits = %d/%d, want %d/%d",
					snap.ConnectionsLimit, snap.TrackersLimit, tc.wantConnLimit, tc.wantTrkLimit)
			}
			resp := snap.ToProto()
			if resp.GetConnectionsLimit() != tc.wantConnLimit || resp.GetTrackersLimit() != tc.wantTrkLimit {
				t.Fatalf("proto limits = %d/%d", resp.GetConnectionsLimit(), resp.GetTrackersLimit())
			}
		})
	}
}

func TestM17TrackerStateCounters(t *testing.T) {
	t.Parallel()

	states := []string{
		"active", "active", "active", "active", "active",
		"idle", "idle",
		"error", "error",
		"disabled",
	}
	trackers := make([]TrackerTelemetryEntry, len(states))
	for i, state := range states {
		trackers[i] = TrackerTelemetryEntry{
			InfoHashHex: "hash-" + itoa(i),
			TrackerID:   "tracker-" + itoa(i),
			Host:        "https://tracker.example:443",
			State:       state,
		}
	}
	collector := NewCollector(CollectorConfig{
		Trackers: fakeTrackersProvider{entries: trackers},
	})
	snap, err := collector.SnapshotPage(context.Background(), PageOptions{TrackersLimit: 3})
	if err != nil {
		t.Fatalf("SnapshotPage: %v", err)
	}
	if len(snap.Trackers) != 3 {
		t.Fatalf("tracker page len = %d, want 3", len(snap.Trackers))
	}
	if snap.TrackersTotal != uint32(len(states)) {
		t.Fatalf("TrackersTotal = %d", snap.TrackersTotal)
	}
	want := []TrackerStateCounter{
		{State: "active", Count: 5},
		{State: "idle", Count: 2},
		{State: "error", Count: 2},
		{State: "disabled", Count: 1},
	}
	if len(snap.TrackerStates) != len(want) {
		t.Fatalf("TrackerStates = %+v", snap.TrackerStates)
	}
	var sum uint32
	for i, counter := range snap.TrackerStates {
		if counter != want[i] {
			t.Fatalf("TrackerStates[%d] = %+v, want %+v", i, counter, want[i])
		}
		sum += counter.Count
	}
	if sum != uint32(len(states)) {
		t.Fatalf("state counter sum = %d, want %d", sum, len(states))
	}
}

func TestM17NilProvidersBackwardCompatible(t *testing.T) {
	t.Parallel()

	collector := NewCollector(CollectorConfig{})
	snap, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.NATReachability != pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN {
		t.Fatalf("M16 field changed: nat_reachability = %s", snap.NATReachability)
	}
	if len(snap.Connections) != 0 || len(snap.Trackers) != 0 {
		t.Fatalf("connections/trackers = %d/%d, want empty", len(snap.Connections), len(snap.Trackers))
	}
	if snap.ConnectionSummary != nil {
		t.Fatalf("ConnectionSummary = %+v, want nil", snap.ConnectionSummary)
	}
	if snap.TrackerStates != nil {
		t.Fatalf("TrackerStates = %+v, want nil", snap.TrackerStates)
	}
	if snap.ConnectionsTotal != 0 || snap.TrackersTotal != 0 {
		t.Fatalf("totals = %d/%d, want 0/0", snap.ConnectionsTotal, snap.TrackersTotal)
	}
	if snap.ConnectionsLimit != DefaultConnectionsLimit || snap.TrackersLimit != DefaultTrackersLimit {
		t.Fatalf("limits = %d/%d", snap.ConnectionsLimit, snap.TrackersLimit)
	}

	resp := snap.ToProto()
	if len(resp.GetConnections()) != 0 || len(resp.GetTrackers()) != 0 {
		t.Fatalf("proto connections/trackers = %d/%d", len(resp.GetConnections()), len(resp.GetTrackers()))
	}
	if resp.GetConnectionSummary() != nil {
		t.Fatalf("proto ConnectionSummary = %+v", resp.GetConnectionSummary())
	}
	if resp.GetNatReachability() != pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN {
		t.Fatalf("proto M16 field changed")
	}
}

func TestM17NoSecretsInResponse(t *testing.T) {
	t.Parallel()

	const (
		fixturePasskey   = "SUPERSECRETPASSKEY123"
		fixtureUserinfo  = "alice:hunter2"
		isolatedInfoHash = "5f4dcc3b5aa765d61d8327deb882cf995f4dcc3b5aa765d61d8327deb882cf99"
	)

	// The provider contract exposes only sanitized fields: no raw URL is ever handed to
	// diag. This fixture deliberately carries a redacted host for the private tracker.
	collector := NewCollector(CollectorConfig{
		Trackers: fakeTrackersProvider{entries: []TrackerTelemetryEntry{
			{
				InfoHashHex: "ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34",
				TrackerID:   "0123456789abcdef",
				Host:        "https://tracker.example:443",
				Protocol:    "https",
				Origin:      "metainfo",
				State:       "active",
			},
			{
				InfoHashHex: "ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34",
				TrackerID:   "fedcba9876543210",
				Host:        "https://[redacted]",
				Protocol:    "https",
				Origin:      "metainfo",
				State:       "error",
				LastError:   "timeout",
				Private:     true,
			},
		}},
		Connections: fakeConnectionsProvider{entries: []ConnectionTelemetryEntry{{
			PeerID:          "12D3KooWPeerOne",
			PeerIDShort:     "12D3KooW",
			Direction:       "inbound",
			Transport:       "tcp",
			RemoteAddr:      "/ip4/127.0.0.1/tcp/4001",
			Protocols:       []string{"/peerpolis/bt/1.0.0"},
			DiscoverySource: "inbound",
		}}},
	})
	snap, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(snap.ToProto())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	serialized := string(raw)
	for _, secret := range []string{fixturePasskey, fixtureUserinfo, isolatedInfoHash, "PASSKEY", "hunter2"} {
		if strings.Contains(serialized, secret) {
			t.Fatalf("serialized response leaks %q", secret)
		}
	}
	for _, tracker := range snap.Trackers {
		if strings.ContainsAny(tracker.Host, "@?#") {
			t.Fatalf("unsanitized tracker host %q", tracker.Host)
		}
	}
}

func TestM17DeterministicAcrossCalls(t *testing.T) {
	t.Parallel()

	collector := NewCollector(CollectorConfig{
		Connections: fakeConnectionsProvider{entries: m17ConnectionFixture()},
		Data:        fakeSwarmsProvider{entries: m17SwarmFixture()},
		Trackers: fakeTrackersProvider{entries: []TrackerTelemetryEntry{
			{InfoHashHex: "bb", TrackerID: "id-2", Host: "https://b.example:443", Tier: 1, State: "idle"},
			{InfoHashHex: "aa", TrackerID: "id-1", Host: "https://a.example:443", Tier: 0, State: "error", LastError: "dns"},
		}},
	})
	opts := PageOptions{ConnectionsLimit: 2, TrackersLimit: 1}
	first, err := collector.SnapshotPage(context.Background(), opts)
	if err != nil {
		t.Fatalf("first SnapshotPage: %v", err)
	}
	second, err := collector.SnapshotPage(context.Background(), opts)
	if err != nil {
		t.Fatalf("second SnapshotPage: %v", err)
	}
	marshalOpts := proto.MarshalOptions{Deterministic: true}
	firstRaw, err := marshalOpts.Marshal(first.ToProto())
	if err != nil {
		t.Fatalf("marshal first: %v", err)
	}
	secondRaw, err := marshalOpts.Marshal(second.ToProto())
	if err != nil {
		t.Fatalf("marshal second: %v", err)
	}
	if string(firstRaw) != string(secondRaw) {
		t.Fatal("two snapshots of the same fake state are not byte-identical")
	}
	if !proto.Equal(first.ToProto(), second.ToProto()) {
		t.Fatal("two snapshots of the same fake state are not proto-equal")
	}
}

// itoa is a tiny local integer formatter to keep fixtures allocation-simple and
// independent of date/time formatting helpers.
func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	negative := v < 0
	if negative {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if negative {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
