package api

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// m17FakeConnections is a deterministic ConnectionsTelemetryProvider fixture.
type m17FakeConnections struct {
	entries []diag.ConnectionTelemetryEntry
}

func (f *m17FakeConnections) ConnectionSnapshots() []diag.ConnectionTelemetryEntry {
	return f.entries
}

// m17FakeTrackers is a deterministic TrackerTelemetryProvider fixture.
type m17FakeTrackers struct {
	entries []diag.TrackerTelemetryEntry
}

func (f *m17FakeTrackers) TrackerStatusSnapshots() []diag.TrackerTelemetryEntry {
	return f.entries
}

// m17FakeSwarmData is a deterministic DataTelemetryProvider fixture.
type m17FakeSwarmData struct {
	entries []diag.SwarmTelemetryEntry
}

func (f *m17FakeSwarmData) SwarmTelemetrySnapshots() []diag.SwarmTelemetryEntry {
	return f.entries
}

// startM17DiagnosticsServer mirrors startTestDaemon but attaches a diagnostics collector
// before Serve so GetDiagnostics is fully wired.
func startM17DiagnosticsServer(t *testing.T, collector *diag.Collector) pbv1.DaemonServiceClient {
	t.Helper()
	ctx := context.Background()

	id, err := ppcrypto.GenerateIdentity("m17-diag", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	repo := storage.NewRepository(db)

	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/quic-v1", "/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("NewHost: %v", err)
	}

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{
		AutoEnsureSelfGroup: true,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager: %v", err)
	}

	srv, err := NewGRPCServer("127.0.0.1:0", h, gm)
	if err != nil {
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGRPCServer: %v", err)
	}
	srv.AttachDiagnostics(collector)

	srvCtx, srvCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(srvCtx)
	}()

	conn, err := grpc.NewClient("passthrough:///"+srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srvCancel()
		<-serveDone
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("grpc.NewClient: %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
		srvCancel()
		<-serveDone
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
	})
	return pbv1.NewDaemonServiceClient(conn)
}

// TestM17GetDiagnosticsPagination proves GetDiagnostics paginates connections and trackers
// while totals, limits, and the M16 fields keep their full-set/pre-pagination semantics.
func TestM17GetDiagnosticsPagination(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	connections := &m17FakeConnections{entries: []diag.ConnectionTelemetryEntry{
		{PeerID: "peer-d", PeerIDShort: "peer-d", Direction: "outbound", Transport: "quic", RemoteAddr: "/ip4/198.51.100.4/tcp/4001", Protocols: []string{"/peerpolis/sync/1.0.0"}, BytesIn: 400, BytesOut: 4000, DiscoverySource: "dht"},
		{PeerID: "peer-b", PeerIDShort: "peer-b", Direction: "outbound", Transport: "tcp", RemoteAddr: "/ip4/198.51.100.2/tcp/4001", Protocols: []string{"/peerpolis/search/1.0.0"}, BytesIn: 200, BytesOut: 2000, DiscoverySource: "mdns"},
		{PeerID: "peer-a", PeerIDShort: "peer-a", Direction: "inbound", Transport: "quic", RemoteAddr: "/ip4/198.51.100.1/udp/4001/quic-v1", Protocols: []string{"/peerpolis/sync/1.0.0", "/peerpolis/audit/1.0.0"}, BytesIn: 100, BytesOut: 1000, DiscoverySource: "private_pex"},
		{PeerID: "peer-c", PeerIDShort: "peer-c", Direction: "inbound", Transport: "tcp", RemoteAddr: "/ip4/198.51.100.3/tcp/4001", Protocols: []string{"/peerpolis/bt/1.0.0"}, BytesIn: 300, BytesOut: 3000, DiscoverySource: "inbound"},
	}}
	trackers := &m17FakeTrackers{entries: []diag.TrackerTelemetryEntry{
		{InfoHashHex: "cccccccccccccccccccccccccccccccccccccccc", TrackerID: "cc", Host: "https://tracker-c.example:443", Protocol: "https", Tier: 0, Origin: "metainfo", State: "error", SwarmSeeders: 1, SwarmPeers: 2},
		{InfoHashHex: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", TrackerID: "aa", Host: "https://tracker-a.example:443", Protocol: "https", Tier: 0, Origin: "magnet", State: "active", LastResultAt: 1765000000, SwarmSeeders: 12, SwarmPeers: 40},
		{InfoHashHex: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", TrackerID: "bb", Host: "http://tracker-b.example:80", Protocol: "http", Tier: 1, Origin: "config", State: "idle", SwarmSeeders: 3, SwarmPeers: 9},
	}}
	swarms := &m17FakeSwarmData{entries: []diag.SwarmTelemetryEntry{
		{GroupID: "group-1", InfoHashV2Hex: "abc", Visibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, ClientPlane: "public", ActivePeers: 2, ConnectedSeeders: 1, BytesUploaded: 10, BytesDownloaded: 20, TotalBytes: 100, CompletedBytes: 100, Complete: true},
	}}

	collector := diag.NewCollector(diag.CollectorConfig{
		Connections: connections,
		Trackers:    trackers,
		Data:        swarms,
	})
	client := startM17DiagnosticsServer(t, collector)

	// Page 1 of connections: offset 1, limit 2 over the PeerID-sorted full set
	// (peer-a, peer-b, peer-c, peer-d) must yield peer-b and peer-c.
	// Page 2 of trackers: offset 1, limit 1 over the info-hash-sorted full set
	// (aaaa..., bbbb..., cccc...) must yield bbbb...
	resp, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{
		ConnectionsOffset: 1,
		ConnectionsLimit:  2,
		TrackersOffset:    1,
		TrackersLimit:     1,
	})
	if err != nil {
		t.Fatalf("GetDiagnostics(page): %v", err)
	}
	if got, want := len(resp.GetConnections()), 2; got != want {
		t.Fatalf("connections page length = %d, want %d", got, want)
	}
	if got, want := resp.GetConnections()[0].GetPeerId(), "peer-b"; got != want {
		t.Fatalf("connections page[0].peer_id = %q, want %q", got, want)
	}
	if got, want := resp.GetConnections()[1].GetPeerId(), "peer-c"; got != want {
		t.Fatalf("connections page[1].peer_id = %q, want %q", got, want)
	}
	if got, want := resp.GetConnectionsTotal(), uint32(4); got != want {
		t.Fatalf("connections_total = %d, want %d (full pre-pagination count)", got, want)
	}
	if got, want := resp.GetConnectionsLimit(), uint32(2); got != want {
		t.Fatalf("connections_limit = %d, want %d", got, want)
	}
	if got, want := resp.GetTrackersTotal(), uint32(3); got != want {
		t.Fatalf("trackers_total = %d, want %d", got, want)
	}
	if got, want := resp.GetTrackersLimit(), uint32(1); got != want {
		t.Fatalf("trackers_limit = %d, want %d", got, want)
	}
	if got, want := len(resp.GetTrackers()), 1; got != want {
		t.Fatalf("trackers page length = %d, want %d", got, want)
	}
	if got, want := resp.GetTrackers()[0].GetInfoHashHex(), "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"; got != want {
		t.Fatalf("trackers page[0].info_hash_hex = %q, want %q", got, want)
	}

	// The connection summary is always computed over the full bounded set, never the page.
	summary := resp.GetConnectionSummary()
	if summary.GetTotal() != 4 {
		t.Fatalf("connection_summary.total = %d, want 4 (full set)", summary.GetTotal())
	}
	if summary.GetInbound() != 2 || summary.GetOutbound() != 2 {
		t.Fatalf("connection_summary inbound/outbound = %d/%d, want 2/2", summary.GetInbound(), summary.GetOutbound())
	}
	if summary.GetBytesInTotal() != 1000 || summary.GetBytesOutTotal() != 10000 {
		t.Fatalf("connection_summary bytes in/out = %d/%d, want 1000/10000", summary.GetBytesInTotal(), summary.GetBytesOutTotal())
	}

	// M16 fields keep their behavior (no network provider => unknown reachability).
	if got := resp.GetNatReachability(); got != pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN {
		t.Fatalf("nat_reachability = %s, want NAT_REACHABILITY_UNKNOWN", got)
	}

	// Zero limits must select and echo the server defaults while returning the full sets.
	defaults, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
	if err != nil {
		t.Fatalf("GetDiagnostics(defaults): %v", err)
	}
	if got, want := defaults.GetConnectionsLimit(), uint32(diag.DefaultConnectionsLimit); got != want {
		t.Fatalf("default connections_limit = %d, want %d", got, want)
	}
	if got, want := defaults.GetTrackersLimit(), uint32(diag.DefaultTrackersLimit); got != want {
		t.Fatalf("default trackers_limit = %d, want %d", got, want)
	}
	if got, want := len(defaults.GetConnections()), 4; got != want {
		t.Fatalf("default connections page length = %d, want %d", got, want)
	}
	if got, want := len(defaults.GetTrackers()), 3; got != want {
		t.Fatalf("default trackers page length = %d, want %d", got, want)
	}
	if got, want := defaults.GetConnectionsTotal(), uint32(4); got != want {
		t.Fatalf("default connections_total = %d, want %d", got, want)
	}
	if got, want := defaults.GetTrackersTotal(), uint32(3); got != want {
		t.Fatalf("default trackers_total = %d, want %d", got, want)
	}
}
