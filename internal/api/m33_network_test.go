package api

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/diag"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	m33TestProxyUser     = "m33-alice"
	m33TestProxyPassword = "m33-super-secret-password"
)

// m33TestServer builds a GRPCServer wired to real M33 controls with a proxy that
// has credentials configured.
func m33TestServer(t *testing.T, logSink *bytes.Buffer) (*GRPCServer, *NetworkControls) {
	t.Helper()
	var handler slog.Handler
	if logSink != nil {
		handler = slog.NewTextHandler(logSink, &slog.HandlerOptions{Level: slog.LevelDebug})
	} else {
		handler = slog.DiscardHandler
	}
	logger := slog.New(handler)

	proxy, err := ppnet.NewProxy(ppnet.ProxyConfig{
		Enabled:            true,
		URL:                "socks5://127.0.0.1:1080",
		Username:           m33TestProxyUser,
		Password:           m33TestProxyPassword,
		KillSwitch:         true,
		AutoRecover:        true,
		DisableIPv6Targets: true,
		Logger:             logger,
	})
	if err != nil {
		t.Fatalf("m33 new proxy: %v", err)
	}
	prefixes, err := ppnet.ParseCIDRs([]string{"203.0.113.0/24"})
	if err != nil {
		t.Fatalf("m33 parse cidrs: %v", err)
	}
	filter, err := ppnet.NewFilter(ppnet.FilterDeny, prefixes, "inline", nil)
	if err != nil {
		t.Fatalf("m33 new filter: %v", err)
	}
	gov, err := ppnet.NewBandwidthGovernor(ppnet.BandwidthGovernorConfig{Logger: logger})
	if err != nil {
		t.Fatalf("m33 bandwidth governor: %v", err)
	}
	limits := ppnet.NewLimits(gov, ppnet.Policy{}, logger)
	controls := &NetworkControls{
		Proxy:             proxy,
		Filter:            filter,
		Limits:            limits,
		Counters:          &ppnet.Counters{},
		OpenQueueMaxWait:  5 * time.Second,
		OpenQueueMaxDepth: 64,
		ProxyConfigured:   true,
		ProxyAllowInbound: false,
		ProxyUsername:     m33TestProxyUser,
	}
	server := &GRPCServer{networkControls: controls, bandwidthGov: gov}
	return server, controls
}

func TestM33PolicyIsRedactedInDiagnostics(t *testing.T) {
	var logs bytes.Buffer
	server, _ := m33TestServer(t, &logs)

	policy := server.networkPolicy()
	if policy.GetProxy() == nil {
		t.Fatal("m33 policy has no proxy section")
	}
	if !policy.GetProxy().GetCredentialsConfigured() {
		t.Fatal("m33 policy should report credentials_configured=true")
	}
	if got := policy.GetProxy().GetUrl(); got != "socks5://127.0.0.1:1080" {
		t.Fatalf("m33 proxy url = %q, want the redacted scheme://host:port form", got)
	}
	if policy.GetProxy().Password != nil {
		t.Fatal("m33 proxy password must never be returned by a read RPC")
	}

	// Neither the protobuf bytes nor a rendered diagnostics snapshot may contain
	// the credential or an inline-userinfo URL shape.
	encoded, err := proto.Marshal(policy)
	if err != nil {
		t.Fatalf("m33 marshal policy: %v", err)
	}
	for _, needle := range []string{m33TestProxyPassword, m33TestProxyUser + ":" + m33TestProxyPassword, "@127.0.0.1"} {
		if bytes.Contains(encoded, []byte(needle)) {
			t.Fatalf("m33 GetNetworkPolicy wire bytes leaked %q", needle)
		}
	}

	collector := diag.NewCollector(diag.CollectorConfig{})
	collector.SetNetworkControls(server)
	server.AttachDiagnostics(collector)
	resp, err := server.GetDiagnostics(context.Background(), &pbv1.GetDiagnosticsRequest{ConnectionsLimit: 1, TrackersLimit: 1})
	if err != nil {
		t.Fatalf("m33 get diagnostics: %v", err)
	}
	if resp.GetNetworkPolicy() == nil || resp.GetNetworkStatus() == nil {
		t.Fatal("m33 diagnostics must expose network policy fields 36/37")
	}
	diagBytes, err := proto.Marshal(resp)
	if err != nil {
		t.Fatalf("m33 marshal diagnostics: %v", err)
	}
	if bytes.Contains(diagBytes, []byte(m33TestProxyPassword)) {
		t.Fatal("m33 GetDiagnostics leaked the proxy password")
	}

	// Prometheus text must be redacted too.
	snap, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("m33 collect snapshot: %v", err)
	}
	metrics := diag.RenderNodeMetrics(snap)
	for _, needle := range []string{m33TestProxyPassword, m33TestProxyUser, "127.0.0.1:1080"} {
		if strings.Contains(metrics, needle) {
			t.Fatalf("m33 metrics leaked %q", needle)
		}
	}
	if !strings.Contains(metrics, "peerpolis_network_proxy_state{state=") {
		t.Fatalf("m33 metrics missing the proxy state family:\n%s", metrics)
	}

	// A failing proxy logs an error category, never the credential or the URL.
	server.networkControls.Proxy.RecordFailure("transport")
	if strings.Contains(logs.String(), m33TestProxyPassword) {
		t.Fatalf("m33 logs leaked the proxy password: %s", logs.String())
	}
	if strings.Contains(logs.String(), m33TestProxyUser) {
		t.Fatalf("m33 logs leaked the proxy username: %s", logs.String())
	}
}

func TestM33PolicyLiveApplication(t *testing.T) {
	server, _ := m33TestServer(t, nil)
	ctx := context.Background()

	// per-transfer and per-peer caps apply through SetNetworkPolicy.
	resp, err := server.SetNetworkPolicy(ctx, &pbv1.SetNetworkPolicyRequest{Policy: &pbv1.NetworkPolicy{
		Bandwidth: &pbv1.BandwidthPolicy{
			PerTransferUploadBps:   128 * 1024,
			PerTransferDownloadBps: 64 * 1024,
			PerPeerUploadBps:       32 * 1024,
			PerPeerDownloadBps:     16 * 1024,
		},
		Proxy: &pbv1.ProxyPolicy{
			Enabled:     true,
			KillSwitch:  false,
			AutoRecover: true,
		},
		IpFilter: &pbv1.IPFilterPolicy{
			Mode:  string(ppnet.FilterAllow),
			Cidrs: []string{"198.51.100.0/24"},
		},
	}})
	if err != nil {
		t.Fatalf("m33 set network policy: %v", err)
	}
	if got := resp.GetPolicy().GetBandwidth().GetPerPeerDownloadBps(); got != 16*1024 {
		t.Fatalf("m33 live per-peer download = %d, want 16384", got)
	}
	if got := resp.GetPolicy().GetIpFilter().GetMode(); got != string(ppnet.FilterAllow) {
		t.Fatalf("m33 live filter mode = %q, want allow", got)
	}
	if got := resp.GetPolicy().GetProxy().GetKillSwitch(); got {
		t.Fatal("m33 kill switch should be disarmed by the live update")
	}

	// A sub-floor upload cap is rejected, not silently clamped.
	if _, err := server.SetNetworkPolicy(ctx, &pbv1.SetNetworkPolicyRequest{Policy: &pbv1.NetworkPolicy{
		Bandwidth: &pbv1.BandwidthPolicy{PerPeerUploadBps: 1024},
	}}); err == nil {
		t.Fatal("m33 sub-floor per-peer upload cap was accepted")
	}

	// proxy.enabled is restart-only: toggling it is refused instead of ignored.
	if _, err := server.SetNetworkPolicy(ctx, &pbv1.SetNetworkPolicyRequest{Policy: &pbv1.NetworkPolicy{
		Proxy: &pbv1.ProxyPolicy{Enabled: false},
	}}); err == nil {
		t.Fatal("m33 live proxy.enabled change should be rejected")
	}

	// The write-only password is accepted and never read back.
	if _, err := server.SetNetworkPolicy(ctx, &pbv1.SetNetworkPolicyRequest{Policy: &pbv1.NetworkPolicy{
		Proxy: &pbv1.ProxyPolicy{
			Enabled:     true,
			Url:         "socks5://127.0.0.1:1080",
			Username:    proto.String("m33-bob"),
			Password:    proto.String("m33-rotated-secret"),
			KillSwitch:  true,
			AutoRecover: true,
		},
	}}); err != nil {
		t.Fatalf("m33 set write-only password: %v", err)
	}
	current, err := server.GetNetworkPolicy(ctx, &pbv1.GetNetworkPolicyRequest{})
	if err != nil {
		t.Fatalf("m33 get network policy: %v", err)
	}
	if current.GetPolicy().GetProxy().Password != nil {
		t.Fatal("m33 password was read back")
	}
	encoded, _ := proto.Marshal(current.GetPolicy())
	if bytes.Contains(encoded, []byte("m33-rotated-secret")) {
		t.Fatal("m33 rotated password leaked through GetNetworkPolicy")
	}
	if !current.GetPolicy().GetProxy().GetCredentialsConfigured() {
		t.Fatal("m33 credentials_configured should stay true after a rotation")
	}
}

// TestM33QueueAndSeedGoalSurface checks the additive diagnostics fields are
// populated from a real engine surface without requiring a live swarm.
func TestM33QueueAndSeedGoalSurface(t *testing.T) {
	server, controls := m33TestServer(t, nil)
	_ = controls
	if status := server.networkStatus(); status == nil {
		t.Fatal("m33 network status is nil")
	}
	status := server.networkStatus()
	if status.GetProxyState() == "" {
		t.Fatal("m33 proxy state should never be empty")
	}
	if !status.GetPerTransferEnforcedOnPublicPlane() && data.PerTransferEnforcedOnPublicPlane() {
		t.Fatal("m33 per-transfer enforcement flag disagrees with the engine")
	}
	if status.GetPerTransferEnforcedOnPublicPlane() {
		t.Fatal("m33 must not claim public-plane per-transfer enforcement")
	}
	// The policy always reports an explicit open-queue and filter contract.
	policy := server.networkPolicy()
	if policy.GetIpFilter().GetAppliesTo() != "new_connections" {
		t.Fatalf("m33 filter applies_to = %q, want new_connections", policy.GetIpFilter().GetAppliesTo())
	}
}
