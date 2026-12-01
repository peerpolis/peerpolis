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
