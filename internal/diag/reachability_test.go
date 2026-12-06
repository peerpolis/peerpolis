package diag

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type fakeReachabilityProvider struct {
	result  *ppnet.ReachabilityTestResult
	metrics ppnet.ReachabilityMetrics
}

func (f *fakeReachabilityProvider) PortReachabilityTestSnapshot() (*ppnet.ReachabilityTestResult, map[string]uint64) {
	return f.result, f.metrics.VerdictTotals
}

func (f *fakeReachabilityProvider) PortReachabilityMetrics() ppnet.ReachabilityMetrics {
	return f.metrics
}

func (f *fakeReachabilityProvider) Supported() bool { return true }

func TestM161DiagReachabilitySnapshotAndProto(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	result := &ppnet.ReachabilityTestResult{
		Verdict:        ppnet.ReachabilityVerdictOpen,
		ExternalIP:     netipMust("203.0.113.7"),
		TestedAt:       now,
		ValidUntil:     now.Add(ppnet.ReachabilityResultTTL),
		Elapsed:        1500 * time.Millisecond,
		ProberPeerID:   "12D3KooWAbCdEfGh",
		RemediationKey: ppnet.ReachabilityRemediationNone,
		MappingState:   ppnet.PortMappingStateActive,
		Targets: []ppnet.ReachabilityTargetResult{{
			Endpoint: ppnet.ReachabilityEndpoint{
				Transport:    ppnet.ReachabilityTransportLibp2pTCP,
				Purpose:      "libp2p",
				InternalPort: 4001,
				ExternalPort: 4001,
				ExternalIP:   netipMust("203.0.113.7"),
				MappingState: ppnet.PortMappingEntryActive,
			},
			State:    ppnet.ReachabilityTargetOpen,
			Evidence: ppnet.ReachabilityEvidenceLibp2pHandshake,
			Latency:  42 * time.Millisecond,
		}},
	}
	provider := &fakeReachabilityProvider{
		result: result,
		metrics: ppnet.ReachabilityMetrics{
			VerdictTotals:        map[string]uint64{"open": 2, "cooldown": 1},
			DurationCount:        3,
			DurationSumSeconds:   2.5,
			DurationBucketCounts: make([]uint64, len(ppnet.ReachabilityDurationBucketBounds)+1),
		},
	}
	collector := NewCollector(CollectorConfig{Reachability: provider})
	snap, err := collector.SnapshotPage(t.Context(), PageOptions{})
	if err != nil {
		t.Fatalf("SnapshotPage: %v", err)
	}
	if snap.ReachabilityTest == nil || snap.ReachabilityTest.Verdict != ppnet.ReachabilityVerdictOpen {
		t.Fatalf("snapshot reachability = %+v", snap.ReachabilityTest)
	}
	if !snap.ReachabilityTestSupported {
		t.Fatal("supported = false")
	}
	resp := snap.ToProto()
	if resp.GetLastReachabilityTest().GetVerdict() != pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_OPEN {
		t.Fatalf("proto verdict = %v", resp.GetLastReachabilityTest().GetVerdict())
	}
	if !resp.GetReachabilityTestSupported() {
		t.Fatal("proto supported = false")
	}
	if resp.GetLastReachabilityTest().GetElapsedMs() != 1500 {
		t.Fatalf("proto elapsed = %d", resp.GetLastReachabilityTest().GetElapsedMs())
	}
	if len(resp.GetLastReachabilityTest().GetTargets()) != 1 {
		t.Fatalf("proto targets = %+v", resp.GetLastReachabilityTest().GetTargets())
	}

	text := RenderNodeMetrics(snap)
	for _, want := range []string{
		`peerpolis_port_reachability_test_total{verdict="open"} 2`,
		`peerpolis_port_reachability_test_total{verdict="cooldown"} 1`,
		"peerpolis_port_reachability_last_test_timestamp_seconds ",
		"peerpolis_port_reachability_test_duration_seconds_count 3",
		`peerpolis_port_reachability_prober_requests_total{result="served"} 0`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics missing %q:\n%s", want, text)
		}
	}
}

func TestM161DiagReachabilityNilProvider(t *testing.T) {
	collector := NewCollector(CollectorConfig{})
	snap, err := collector.SnapshotPage(t.Context(), PageOptions{})
	if err != nil {
		t.Fatalf("SnapshotPage: %v", err)
	}
	if snap.ReachabilityTestSupported || snap.ReachabilityTest != nil {
		t.Fatalf("unexpected reachability state: %+v", snap.ReachabilityTest)
	}
	if snap.ToProto().GetLastReachabilityTest() != nil {
		t.Fatal("nil provider should not expose a last result")
	}
}

func netipMust(raw string) netip.Addr {
	return netip.MustParseAddr(raw)
}
