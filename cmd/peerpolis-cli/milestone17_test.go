package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// fakeM17DiagClient records the GetDiagnostics request and returns a fixed response.
type fakeM17DiagClient struct {
	pbv1.DaemonServiceClient
	resp    *pbv1.GetDiagnosticsResponse
	lastReq *pbv1.GetDiagnosticsRequest
}

func (f *fakeM17DiagClient) GetDiagnostics(_ context.Context, req *pbv1.GetDiagnosticsRequest, _ ...grpc.CallOption) (*pbv1.GetDiagnosticsResponse, error) {
	f.lastReq = req
	return f.resp, nil
}

func m17DiagFixture() *pbv1.GetDiagnosticsResponse {
	return &pbv1.GetDiagnosticsResponse{
		NatReachability:   pbv1.NATReachability_NAT_REACHABILITY_PRIVATE,
		InternetReachable: true,
		// Full-set counts exceed the page sizes, proving "(showing X of Y)" uses totals.
		ConnectionsTotal: 34,
		ConnectionsLimit: 20,
		Connections: []*pbv1.PeerConnectionInfo{
			{
				PeerId:          "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678",
				PeerIdShort:     "a1b2c3d4",
				Direction:       pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_INBOUND,
				Transport:       pbv1.PeerTransport_PEER_TRANSPORT_QUIC,
				Relayed:         false,
				ActiveStreams:   2,
				BytesIn:         1258291, // 1.2 MiB
				BytesOut:        4718592, // 4.5 MiB
				DiscoverySource: pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_PRIVATE_PEX,
			},
			{
				PeerId:          "ffffffffffffffffffffffffffffffffffffffff",
				PeerIdShort:     "ffffffff",
				Direction:       pbv1.PeerConnectionDirection_PEER_CONNECTION_DIRECTION_OUTBOUND,
				Transport:       pbv1.PeerTransport_PEER_TRANSPORT_TCP,
				Relayed:         true,
				ActiveStreams:   1,
				BytesIn:         512,
				BytesOut:        0,
				DiscoverySource: pbv1.PeerDiscoverySource_PEER_DISCOVERY_SOURCE_DHT,
			},
		},
		ConnectionSummary: &pbv1.ConnectionSummary{Total: 34, Inbound: 20, Outbound: 14},
		TrackersTotal:     3,
		TrackersLimit:     20,
		Trackers: []*pbv1.TrackerStatusInfo{
			{
				InfoHashHex:  "ab12cd34eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
				TrackerId:    "ab12cd34",
				TrackerHost:  "https://tracker.example:443",
				Protocol:     pbv1.TrackerProtocol_TRACKER_PROTOCOL_HTTPS,
				Origin:       pbv1.TrackerOrigin_TRACKER_ORIGIN_METAINFO,
				State:        pbv1.TrackerState_TRACKER_STATE_ACTIVE,
				LastResultAt: 1765000000, // exactly 60s before the overridden cliNow => "1m ago"
				SwarmSeeders: 12,
				SwarmPeers:   40,
			},
			{
				InfoHashHex: "cd34ab12eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
				TrackerId:   "cd34ab12",
				TrackerHost: "udp://tracker2.example:6969",
				Protocol:    pbv1.TrackerProtocol_TRACKER_PROTOCOL_UDP,
				Origin:      pbv1.TrackerOrigin_TRACKER_ORIGIN_MAGNET,
				State:       pbv1.TrackerState_TRACKER_STATE_IDLE,
				// LastResultAt 0 => "never".
			},
		},
	}
}

func TestM17CLIDiagConnectionsAndTrackers(t *testing.T) {
	origNow := cliNow
	cliNow = func() time.Time { return time.Unix(1765000060, 0).UTC() }
	t.Cleanup(func() { cliNow = origNow })

	client := &fakeM17DiagClient{resp: m17DiagFixture()}

	var out bytes.Buffer
	if err := runDiagCommand(context.Background(), client, nil, false, &out); err != nil {
		t.Fatalf("runDiagCommand: %v", err)
	}
	text := out.String()

	// The default CLIENT page limit is 20 and must be part of the request.
	if client.lastReq == nil {
		t.Fatal("GetDiagnostics request was not captured")
	}
	if got, want := client.lastReq.GetConnectionsLimit(), uint32(20); got != want {
		t.Fatalf("default requested connections_limit = %d, want %d", got, want)
	}
	if got, want := client.lastReq.GetTrackersLimit(), uint32(20); got != want {
		t.Fatalf("default requested trackers_limit = %d, want %d", got, want)
	}

	wantSubstrings := []string{
		// M16 text output must keep every existing line.
		"nat_reachability=",
		"internet_reachability=",
		"storage stream_cache_bytes=",
		// Header and connection page.
		"CONNECTIONS (showing 2 of 34)",
		"PEER       DIR       TRANSPORT  RELAY  STREAMS  IN/OUT            DISCOVERED",
		"a1b2c3d4   inbound   quic       no     2        1.2 MiB/4.5 MiB   private_pex",
		// Tracker page.
		"TRACKERS (showing 2 of 3)",
		"INFO_HASH        HOST                          ORIGIN    STATE   SEED/PEER  LAST",
		"ab12cd34…        https://tracker.example:443   metainfo  active  12/40      1m ago",
		"cd34ab12…        udp://tracker2.example:6969   magnet    idle    0/0        never",
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(text, want) {
			t.Fatalf("diag output missing %q\nfull output:\n%s", want, text)
		}
	}

	// Explicit flags must pass through to the request.
	out.Reset()
	if err := runDiagCommand(context.Background(), client, []string{"--connections-limit", "2", "--trackers-limit", "1"}, false, &out); err != nil {
		t.Fatalf("runDiagCommand(flags): %v", err)
	}
	if got, want := client.lastReq.GetConnectionsLimit(), uint32(2); got != want {
		t.Fatalf("requested connections_limit = %d, want %d", got, want)
	}
	if got, want := client.lastReq.GetTrackersLimit(), uint32(1); got != want {
		t.Fatalf("requested trackers_limit = %d, want %d", got, want)
	}

	// Oversized flags clamp client-side to the server maxima (200 / 500).
	out.Reset()
	if err := runDiagCommand(context.Background(), client, []string{"--connections-limit", "999", "--trackers-limit", "999"}, false, &out); err != nil {
		t.Fatalf("runDiagCommand(clamped flags): %v", err)
	}
	if got, want := client.lastReq.GetConnectionsLimit(), uint32(200); got != want {
		t.Fatalf("clamped connections_limit = %d, want %d", got, want)
	}
	if got, want := client.lastReq.GetTrackersLimit(), uint32(500); got != want {
		t.Fatalf("clamped trackers_limit = %d, want %d", got, want)
	}

	// Empty inventory renders the compact empty sections (no table header/rows).
	emptyClient := &fakeM17DiagClient{resp: &pbv1.GetDiagnosticsResponse{}}
	out.Reset()
	if err := runDiagCommand(context.Background(), emptyClient, nil, false, &out); err != nil {
		t.Fatalf("runDiagCommand(empty): %v", err)
	}
	emptyText := out.String()
	for _, want := range []string{"CONNECTIONS (0)\n", "TRACKERS (0)\n"} {
		if !strings.Contains(emptyText, want) {
			t.Fatalf("empty diag output missing %q\nfull output:\n%s", want, emptyText)
		}
	}
	if strings.Contains(emptyText, "DISCOVERED") || strings.Contains(emptyText, "SEED/PEER") {
		t.Fatalf("empty diag output must not include table headers:\n%s", emptyText)
	}

	// JSON mode returns the full response untouched, including the new fields.
	out.Reset()
	if err := runDiagCommand(context.Background(), client, nil, true, &out); err != nil {
		t.Fatalf("runDiagCommand(json): %v", err)
	}
	var decoded pbv1.GetDiagnosticsResponse
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if got, want := decoded.GetConnectionsTotal(), uint32(34); got != want {
		t.Fatalf("JSON connections_total = %d, want %d", got, want)
	}
	if got, want := len(decoded.GetConnections()), 2; got != want {
		t.Fatalf("JSON connections length = %d, want %d", got, want)
	}
	if got, want := len(decoded.GetTrackers()), 2; got != want {
		t.Fatalf("JSON trackers length = %d, want %d", got, want)
	}
}
