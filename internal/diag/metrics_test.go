package diag

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestMetricsServerRejectsNonLoopback(t *testing.T) {
	t.Parallel()

	renderer := func(context.Context) (string, error) { return "", nil }
	badAddrs := []string{
		"",
		":0",
		"0.0.0.0:0",
		"[::]:0",
		"192.0.2.10:17422",
		"10.0.0.5:9090",
		"example.com:9090",
	}
	for _, addr := range badAddrs {
		srv, err := NewMetricsServer(MetricsConfig{
			ListenAddr: addr,
			Renderer:   renderer,
		})
		if err == nil {
			_ = srv.Shutdown(context.Background())
			t.Fatalf("NewMetricsServer(%q) succeeded, want loopback validation error", addr)
		}
	}
}

func TestMetricsServerLoopbackPrometheusExposition(t *testing.T) {
	t.Parallel()

	snap := &DiagnosticsSnapshot{
		NATReachability:          pbv1.NATReachability_NAT_REACHABILITY_RELAYED,
		ActiveRelayAddrs:         []string{"/ip4/127.0.0.1/tcp/4001/p2p/12D3KooWTest/p2p-circuit"},
		DCUtRUpgradesTotal:       7,
		DHTRoutingTableSize:      42,
		DHTAvgLookupMS:           18.5,
		UltrapeerHitRate:         0.75,
		StreamCacheBytes:         123456,
		GroupPoolBytes:           987654,
		LastGCAt:                 1700000100,
		LastGCReclaimedBytes:     4096,
		LastAuditAt:              1700000200,
		LastAuditCorruptedChunks: 2,
		LastAuditRepairedChunks:  2,
		BandwidthPolicy: &pbv1.BandwidthPolicy{
			EffectiveUploadBps:   65536,
			EffectiveDownloadBps: 131072,
		},
		ActiveSwarms: []*pbv1.SwarmBottleneckSummary{
			{ClientPlane: "private", BytesUploaded: 5000, BytesDownloaded: 9000},
			{ClientPlane: "public", BytesUploaded: 2000, BytesDownloaded: 3000},
		},
		HeadlessSeedbox: true,
		Connections: []ConnectionTelemetryEntry{
			{Direction: "inbound", Transport: "quic", Relayed: false, Protocols: []string{"/peerpolis/sync/1.0.0"}},
			{Direction: "outbound", Transport: "tcp", Relayed: true, Protocols: []string{"/peerpolis/search/1.0.0"}},
		},
		ConnectionSummary: &pbv1.ConnectionSummary{BytesInTotal: 4096, BytesOutTotal: 8192},
		TrackerStates: []TrackerStateCounter{
			{State: "active", Count: 2},
			{State: "idle", Count: 1},
		},
	}

	srv, err := NewMetricsServer(MetricsConfig{
		ListenAddr: "127.0.0.1:0",
		Renderer: func(context.Context) (string, error) {
			return RenderNodeMetrics(snap), nil
		},
	})
	if err != nil {
		t.Fatalf("NewMetricsServer(127.0.0.1:0): %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ctx)
	}()
	defer func() {
		cancel()
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("MetricsServer.Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("MetricsServer shutdown timed out")
		}
	}()

	httpTransport := &http.Transport{DisableKeepAlives: true}
	httpClient := &http.Client{Transport: httpTransport, Timeout: 5 * time.Second}
	defer httpTransport.CloseIdleConnections()

	// Verify /healthz.
	healthResp, err := httpClient.Get("http://" + srv.Addr() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_, _ = io.Copy(io.Discard, healthResp.Body)
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", healthResp.StatusCode)
	}

	// Verify /metrics Prometheus 0.0.4 exposition.
	resp, err := httpClient.Get(srv.URL())
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("Content-Type = %q, want text/plain", ct)
	}
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	body := string(bodyBytes)

	expectedLines := []string{
		"# TYPE peerpolis_nat_reachability gauge",
		`peerpolis_nat_reachability{state="relayed"} 1`,
		`peerpolis_nat_reachability{state="public"} 0`,
		"peerpolis_active_relays 1",
		"peerpolis_dcutr_upgrades_total 7",
		"peerpolis_dht_routing_table_size 42",
		"peerpolis_dht_avg_lookup_ms 18.5",
		"peerpolis_ultrapeer_hit_rate 0.75",
		"peerpolis_bandwidth_cap_upload_bps 65536",
		"peerpolis_bandwidth_cap_download_bps 131072",
		"peerpolis_storage_stream_cache_bytes 123456",
		"peerpolis_storage_group_pool_bytes 987654",
		"peerpolis_storage_gc_last_reclaimed_bytes 4096",
		"peerpolis_storage_audit_last_corrupted_chunks 2",
		"peerpolis_storage_audit_last_repaired_chunks 2",
		`peerpolis_active_swarms{plane="private"} 1`,
		`peerpolis_active_swarms{plane="public"} 1`,
		"peerpolis_swarm_upload_bytes_total 7000",
		"peerpolis_swarm_download_bytes_total 12000",
		"peerpolis_headless_seedbox 1",
		"# TYPE peerpolis_libp2p_connections gauge",
		`peerpolis_libp2p_connections{direction="inbound",transport="quic",relayed="false"} 1`,
		`peerpolis_libp2p_connections{direction="outbound",transport="tcp",relayed="true"} 1`,
		"# TYPE peerpolis_libp2p_streams gauge",
		`peerpolis_libp2p_streams{protocol="/peerpolis/search/1.0.0"} 1`,
		`peerpolis_libp2p_streams{protocol="/peerpolis/sync/1.0.0"} 1`,
		"# TYPE peerpolis_libp2p_bytes_total counter",
		`peerpolis_libp2p_bytes_total{direction="in"} 4096`,
		`peerpolis_libp2p_bytes_total{direction="out"} 8192`,
		"# TYPE peerpolis_trackers gauge",
		`peerpolis_trackers{state="active"} 2`,
		`peerpolis_trackers{state="idle"} 1`,
	}
	for _, want := range expectedLines {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics output missing %q\nfull body:\n%s", want, body)
		}
	}

	// Verify RenderRelayMetrics output format as well.
	relayOut := RenderRelayMetrics(ppnet.RelayServerStats{
		ConnectedPeers:      5,
		DHTRoutingTableSize: 12,
		ActiveReservations:  3,
		TotalReservations:   10,
		ActiveCircuits:      2,
		TotalCircuits:       8,
		BytesRelayedTotal:   65536,
	})
	for _, want := range []string{
		"peerpolis_relay_connected_peers 5",
		"peerpolis_relay_reservations_active 3",
		"peerpolis_relay_circuits_total 8",
		"peerpolis_relay_bytes_transferred_total 65536",
	} {
		if !strings.Contains(relayOut, want) {
			t.Fatalf("RenderRelayMetrics missing %q\nfull:\n%s", want, relayOut)
		}
	}
}

// TestM17MetricsBoundedLabels proves the connection/tracker exposition uses only bounded
// label names with deterministic ordering and aggregates over the full-set snapshot fields.
func TestM17MetricsBoundedLabels(t *testing.T) {
	t.Parallel()

	snap := &DiagnosticsSnapshot{
		Connections: []ConnectionTelemetryEntry{
			{PeerID: "peer-z", Direction: "inbound", Transport: "quic", Relayed: false, Protocols: []string{"/peerpolis/sync/1.0.0", "/peerpolis/audit/1.0.0"}},
			{PeerID: "peer-a", Direction: "inbound", Transport: "quic", Relayed: false, Protocols: []string{"/peerpolis/sync/1.0.0"}},
			{PeerID: "peer-m", Direction: "outbound", Transport: "tcp", Relayed: true, Protocols: []string{"/peerpolis/bt/1.0.0"}},
		},
		ConnectionSummary: &pbv1.ConnectionSummary{BytesInTotal: 10, BytesOutTotal: 20},
		TrackerStates: []TrackerStateCounter{
			{State: "disabled", Count: 1},
			{State: "active", Count: 4},
		},
	}
	out := RenderNodeMetrics(snap)

	for _, want := range []string{
		"# TYPE peerpolis_libp2p_connections gauge",
		`peerpolis_libp2p_connections{direction="inbound",transport="quic",relayed="false"} 2`,
		`peerpolis_libp2p_connections{direction="outbound",transport="tcp",relayed="true"} 1`,
		"# TYPE peerpolis_libp2p_streams gauge",
		`peerpolis_libp2p_streams{protocol="/peerpolis/audit/1.0.0"} 1`,
		`peerpolis_libp2p_streams{protocol="/peerpolis/bt/1.0.0"} 1`,
		`peerpolis_libp2p_streams{protocol="/peerpolis/sync/1.0.0"} 2`,
		"# TYPE peerpolis_libp2p_bytes_total counter",
		`peerpolis_libp2p_bytes_total{direction="in"} 10`,
		`peerpolis_libp2p_bytes_total{direction="out"} 20`,
		"# TYPE peerpolis_trackers gauge",
		`peerpolis_trackers{state="active"} 4`,
		`peerpolis_trackers{state="disabled"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("RenderNodeMetrics missing %q\nfull output:\n%s", want, out)
		}
	}

	// Fixed-order tracker states: active before disabled regardless of snapshot order.
	activeIdx := strings.Index(out, `peerpolis_trackers{state="active"}`)
	disabledIdx := strings.Index(out, `peerpolis_trackers{state="disabled"}`)
	if activeIdx < 0 || disabledIdx < 0 || activeIdx > disabledIdx {
		t.Fatalf("tracker states are not in fixed order (active=%d disabled=%d)\n%s", activeIdx, disabledIdx, out)
	}

	// No high-cardinality identifiers may appear anywhere, label or otherwise.
	for _, forbidden := range []string{"peer_id", "tracker_host", "info_hash", "group_id"} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("metrics output leaks forbidden identifier %q\n%s", forbidden, out)
		}
	}

	// Every sample label name must belong to the bounded label vocabulary.
	allowed := map[string]struct{}{
		"state":     {},
		"plane":     {},
		"verdict":   {},
		"direction": {},
		"transport": {},
		"relayed":   {},
		"protocol":  {},
		"kind":      {},
		// M16.1: histogram bucket bound labels are fixed (ReachabilityDurationBucketBounds)
		// and prober request results are the fixed served/rejected/rate_limited set.
		"le":     {},
		"result": {},
	}
	for _, line := range strings.Split(out, "\n") {
		if line == "" || strings.HasPrefix(line, "#") || !strings.Contains(line, "{") {
			continue
		}
		start := strings.Index(line, "{")
		end := strings.Index(line, "}")
		if start < 0 || end <= start {
			continue
		}
		for _, pair := range strings.Split(line[start+1:end], ",") {
			name := pair
			if eq := strings.Index(pair, "="); eq >= 0 {
				name = pair[:eq]
			}
			if _, ok := allowed[name]; !ok {
				t.Fatalf("unbounded label name %q in line %q", name, line)
			}
		}
	}
}

// TestM17MetricsDeterministic proves repeated renders of the same M17 snapshot are
// byte-identical and that an empty snapshot still emits the new TYPE headers.
func TestM17MetricsDeterministic(t *testing.T) {
	t.Parallel()

	empty := RenderNodeMetrics(&DiagnosticsSnapshot{})
	for _, want := range []string{
		"# TYPE peerpolis_libp2p_connections gauge",
		"# TYPE peerpolis_libp2p_streams gauge",
		"# TYPE peerpolis_libp2p_bytes_total counter",
		"# TYPE peerpolis_trackers gauge",
		`peerpolis_libp2p_bytes_total{direction="in"} 0`,
		`peerpolis_libp2p_bytes_total{direction="out"} 0`,
	} {
		if !strings.Contains(empty, want) {
			t.Fatalf("empty RenderNodeMetrics missing %q", want)
		}
	}
	if strings.Contains(empty, `peerpolis_libp2p_connections{`) {
		t.Fatalf("empty RenderNodeMetrics must not emit connection samples:\n%s", empty)
	}
	if strings.Contains(empty, `peerpolis_trackers{`) {
		t.Fatalf("empty RenderNodeMetrics must not emit tracker samples:\n%s", empty)
	}

	snap := &DiagnosticsSnapshot{
		Connections: []ConnectionTelemetryEntry{
			{PeerID: "p3", Direction: "outbound", Transport: "webtransport", Protocols: []string{"/peerpolis/search/1.0.0", "/peerpolis/sync/1.0.0"}},
			{PeerID: "p1", Direction: "inbound", Transport: "quic", Relayed: true, Protocols: []string{"/peerpolis/bt/1.0.0"}},
			{PeerID: "p2", Direction: "inbound", Transport: "tcp", Protocols: []string{"/peerpolis/sync/1.0.0"}},
		},
		ConnectionSummary: &pbv1.ConnectionSummary{BytesInTotal: 123456, BytesOutTotal: 654321},
		TrackerStates: []TrackerStateCounter{
			{State: "error", Count: 1},
			{State: "idle", Count: 2},
			{State: "active", Count: 3},
		},
	}
	first := RenderNodeMetrics(snap)
	for i := 0; i < 5; i++ {
		if again := RenderNodeMetrics(snap); again != first {
			t.Fatalf("RenderNodeMetrics is not deterministic on render %d\nfirst:\n%s\nagain:\n%s", i+1, first, again)
		}
	}
}
