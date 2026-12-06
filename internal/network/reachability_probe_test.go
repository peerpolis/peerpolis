package network_test

import (
	"net/netip"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func m161Snapshot(now time.Time, mappings ...ppnet.PortMapping) ppnet.PortMappingSnapshot {
	return ppnet.PortMappingSnapshot{
		Enabled:    true,
		Mode:       ppnet.PortMappingModeAuto,
		State:      ppnet.PortMappingStateActive,
		ExternalIP: netip.MustParseAddr("203.0.113.7"),
		Mappings:   mappings,
		UpdatedAt:  now,
	}
}

func m161Mapping(plane ppnet.MappingPlane, transport ppnet.MappingTransport, internal, external uint16, state ppnet.PortMappingEntryState, lease time.Time) ppnet.PortMapping {
	return ppnet.PortMapping{
		Target:         ppnet.PortMappingTarget{Plane: plane, Transport: transport, InternalPort: internal},
		ExternalPort:   external,
		ExternalIP:     netip.MustParseAddr("203.0.113.7"),
		State:          state,
		LeaseExpiresAt: lease,
	}
}

func TestM161NormalizeTransports(t *testing.T) {
	got, err := ppnet.NormalizeReachabilityTransports([]ppnet.ReachabilityTestTransport{
		ppnet.ReachabilityTransportLibp2pTCP,
		ppnet.ReachabilityTransportLibp2pTCP,
		ppnet.ReachabilityTransportPublicBTTCP,
	})
	if err != nil {
		t.Fatalf("NormalizeReachabilityTransports: %v", err)
	}
	if len(got) != 2 || got[0] != ppnet.ReachabilityTransportLibp2pTCP || got[1] != ppnet.ReachabilityTransportPublicBTTCP {
		t.Fatalf("normalized = %+v", got)
	}
	if _, err := ppnet.NormalizeReachabilityTransports([]ppnet.ReachabilityTestTransport{"bogus"}); err == nil {
		t.Fatal("expected error for unknown transport")
	}
	empty, err := ppnet.NormalizeReachabilityTransports(nil)
	if err != nil || empty != nil {
		t.Fatalf("empty = %v, %v", empty, err)
	}
}

func TestM161ClampTimeout(t *testing.T) {
	cases := []struct {
		in, want time.Duration
	}{
		{0, ppnet.DefaultReachabilityTimeout},
		{500 * time.Millisecond, ppnet.MinReachabilityTimeout},
		{5 * time.Second, 5 * time.Second},
		{90 * time.Second, ppnet.MaxReachabilityTimeout},
	}
	for _, tc := range cases {
		if got := ppnet.ClampReachabilityTimeout(tc.in); got != tc.want {
			t.Fatalf("clamp(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestM161PlanDisabled(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		reason ppnet.DisabledReason
		code   string
	}{
		{ppnet.PortMappingDisabledOff, ppnet.ReachabilityErrDisabledOff},
		{ppnet.PortMappingDisabledNATDisabled, ppnet.ReachabilityErrDisabledNAT},
		{ppnet.PortMappingDisabledForcedPrivate, ppnet.ReachabilityErrDisabledForcedPrivate},
	} {
		snap := m161Snapshot(now)
		snap.Enabled = false
		snap.DisabledReason = tc.reason
		snap.State = ppnet.PortMappingStateDisabled
		plan := ppnet.PlanReachabilityTest(snap, nil, now)
		if plan.Verdict != ppnet.ReachabilityVerdictDisabled || plan.ErrorCode != tc.code {
			t.Fatalf("reason %q => %+v", tc.reason, plan)
		}
	}
}

func TestM161PlanCGNAT(t *testing.T) {
	now := time.Now()
	snap := m161Snapshot(now, m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, 4001, ppnet.PortMappingEntryActive, time.Time{}))
	snap.ExternalIP = netip.MustParseAddr("100.64.10.20")
	snap.CGNATSuspected = true
	plan := ppnet.PlanReachabilityTest(snap, nil, now)
	if plan.Verdict != ppnet.ReachabilityVerdictCGNAT || plan.ErrorCode != ppnet.ReachabilityErrCGNATExternalIP {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestM161PlanNoMapping(t *testing.T) {
	now := time.Now()
	snap := m161Snapshot(now,
		m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, 4001, ppnet.PortMappingEntryError, time.Time{}),
		m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4002, 4002, ppnet.PortMappingEntryActive, now.Add(-time.Second)),
	)
	plan := ppnet.PlanReachabilityTest(snap, nil, now)
	if plan.Verdict != ppnet.ReachabilityVerdictNoMapping || plan.ErrorCode != ppnet.ReachabilityErrNoActiveMapping {
		t.Fatalf("plan = %+v", plan)
	}
	if len(plan.Endpoints) != 0 {
		t.Fatalf("endpoints = %+v", plan.Endpoints)
	}
}

func TestM161PlanExplicitMissingTransport(t *testing.T) {
	now := time.Now()
	snap := m161Snapshot(now,
		m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, 4001, ppnet.PortMappingEntryActive, time.Time{}),
	)
	plan := ppnet.PlanReachabilityTest(snap, []ppnet.ReachabilityTestTransport{
		ppnet.ReachabilityTransportLibp2pTCP,
		ppnet.ReachabilityTransportPublicBTTCP,
	}, now)
	if plan.Verdict != ppnet.ReachabilityVerdictNoMapping || len(plan.Missing) != 1 || plan.Missing[0] != ppnet.ReachabilityTransportPublicBTTCP {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestM161PlanSelectionAndTruncation(t *testing.T) {
	now := time.Now()
	var mappings []ppnet.PortMapping
	mappings = append(mappings,
		m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, 4001, ppnet.PortMappingEntryActive, time.Time{}),
		m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportUDP, 4001, 4001, ppnet.PortMappingEntryActive, time.Time{}),
		m161Mapping(ppnet.MappingPlanePublicBT, ppnet.MappingTransportTCP, 42000, 42000, ppnet.PortMappingEntryActive, time.Time{}),
		m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4101, 4101, ppnet.PortMappingEntryActive, time.Time{}),
		m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4102, 4102, ppnet.PortMappingEntryActive, time.Time{}),
	)
	snap := m161Snapshot(now, mappings...)
	plan := ppnet.PlanReachabilityTest(snap, nil, now)
	if plan.Verdict != "" {
		t.Fatalf("unexpected verdict %q", plan.Verdict)
	}
	if len(plan.Endpoints) != ppnet.MaxReachabilityTargets {
		t.Fatalf("endpoints = %d, want %d", len(plan.Endpoints), ppnet.MaxReachabilityTargets)
	}
	if !plan.Truncated {
		t.Fatal("expected truncated plan")
	}
	if plan.Endpoints[0].Transport != ppnet.ReachabilityTransportLibp2pTCP || plan.Endpoints[0].InternalPort != 4001 {
		t.Fatalf("first endpoint = %+v", plan.Endpoints[0])
	}
}

func TestM161PlanExternalIPMissing(t *testing.T) {
	now := time.Now()
	m := m161Mapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, 4001, ppnet.PortMappingEntryActive, time.Time{})
	m.ExternalIP = netip.Addr{}
	snap := m161Snapshot(now, m)
	snap.ExternalIP = netip.Addr{}
	plan := ppnet.PlanReachabilityTest(snap, nil, now)
	if plan.Verdict != ppnet.ReachabilityVerdictUnsupported || plan.ErrorCode != ppnet.ReachabilityErrExternalIPMissing {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestM161AggregateVerdict(t *testing.T) {
	ep := ppnet.ReachabilityEndpoint{Transport: ppnet.ReachabilityTransportLibp2pTCP}
	open := ppnet.ReachabilityTargetResult{Endpoint: ep, State: ppnet.ReachabilityTargetOpen, Evidence: ppnet.ReachabilityEvidenceLibp2pHandshake}
	closed := ppnet.ReachabilityTargetResult{Endpoint: ep, State: ppnet.ReachabilityTargetClosed, ErrorCode: ppnet.ReachabilityErrIdentityMismatch}
	timeout := ppnet.ReachabilityTargetResult{Endpoint: ep, State: ppnet.ReachabilityTargetTimeout, ErrorCode: ppnet.ReachabilityErrDialTimeout}
	unsupported := ppnet.ReachabilityTargetResult{Endpoint: ep, State: ppnet.ReachabilityTargetUnsupported, ErrorCode: ppnet.ReachabilityErrBTListenerUntraced}

	v, code := ppnet.AggregateReachabilityVerdict([]ppnet.ReachabilityTargetResult{open})
	if v != ppnet.ReachabilityVerdictOpen || code != "" {
		t.Fatalf("open aggregate = %v %q", v, code)
	}
	v, code = ppnet.AggregateReachabilityVerdict([]ppnet.ReachabilityTargetResult{open, timeout, closed})
	if v != ppnet.ReachabilityVerdictClosed || code != ppnet.ReachabilityErrIdentityMismatch {
		t.Fatalf("closed precedence = %v %q", v, code)
	}
	v, code = ppnet.AggregateReachabilityVerdict([]ppnet.ReachabilityTargetResult{open, timeout})
	if v != ppnet.ReachabilityVerdictTimeout || code != ppnet.ReachabilityErrDialTimeout {
		t.Fatalf("timeout precedence = %v %q", v, code)
	}
	v, code = ppnet.AggregateReachabilityVerdict([]ppnet.ReachabilityTargetResult{open, unsupported})
	if v != ppnet.ReachabilityVerdictUnsupported || code != ppnet.ReachabilityErrBTListenerUntraced {
		t.Fatalf("unsupported precedence = %v %q", v, code)
	}
	if v, _ := ppnet.AggregateReachabilityVerdict(nil); v != ppnet.ReachabilityVerdictUnsupported {
		t.Fatalf("empty aggregate = %v", v)
	}
}

func TestM161RemediationKey(t *testing.T) {
	cases := []struct {
		verdict ppnet.ReachabilityTestVerdict
		code    string
		want    string
	}{
		{ppnet.ReachabilityVerdictOpen, "", ppnet.ReachabilityRemediationNone},
		{ppnet.ReachabilityVerdictCGNAT, ppnet.ReachabilityErrCGNATExternalIP, ppnet.ReachabilityRemediationCGNAT},
		{ppnet.ReachabilityVerdictNoPeer, ppnet.ReachabilityErrNoAuthenticatedPeer, ppnet.ReachabilityRemediationConnectPeer},
		{ppnet.ReachabilityVerdictCooldown, ppnet.ReachabilityErrCooldown, ppnet.ReachabilityRemediationRetryLater},
		{ppnet.ReachabilityVerdictDisabled, ppnet.ReachabilityErrDisabledForcedPrivate, ppnet.ReachabilityRemediationForcedPrivate},
		{ppnet.ReachabilityVerdictDisabled, ppnet.ReachabilityErrDisabledNAT, ppnet.ReachabilityRemediationEnableNAT},
		{ppnet.ReachabilityVerdictNoMapping, ppnet.ReachabilityErrNoActiveMapping, ppnet.ReachabilityRemediationEnableMapping},
		{ppnet.ReachabilityVerdictClosed, ppnet.ReachabilityErrIdentityMismatch, ppnet.ReachabilityRemediationRouterIdentity},
		{ppnet.ReachabilityVerdictClosed, ppnet.ReachabilityErrAcceptNotObserved, ppnet.ReachabilityRemediationPortConflict},
		{ppnet.ReachabilityVerdictClosed, ppnet.ReachabilityErrDialRefused, ppnet.ReachabilityRemediationEnableUPnP},
		{ppnet.ReachabilityVerdictUnsupported, ppnet.ReachabilityErrBTListenerUntraced, ppnet.ReachabilityRemediationUnsupported},
	}
	for _, tc := range cases {
		if got := ppnet.RemediationKey(tc.verdict, tc.code); got != tc.want {
			t.Fatalf("RemediationKey(%s,%s) = %s, want %s", tc.verdict, tc.code, got, tc.want)
		}
	}
}

func TestM161ResultStaleAndProto(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	ep := ppnet.ReachabilityEndpoint{
		Transport:    ppnet.ReachabilityTransportLibp2pTCP,
		Purpose:      "libp2p",
		InternalPort: 4001,
		ExternalPort: 4001,
		ExternalIP:   netip.MustParseAddr("203.0.113.7"),
		MappingState: ppnet.PortMappingEntryActive,
	}
	res := &ppnet.ReachabilityTestResult{
		Verdict:        ppnet.ReachabilityVerdictOpen,
		Targets:        []ppnet.ReachabilityTargetResult{{Endpoint: ep, State: ppnet.ReachabilityTargetOpen, Evidence: ppnet.ReachabilityEvidenceLibp2pHandshake, Latency: 42 * time.Millisecond}},
		ExternalIP:     ep.ExternalIP,
		TestedAt:       now,
		ValidUntil:     now.Add(ppnet.ReachabilityResultTTL),
		Elapsed:        1200 * time.Millisecond,
		ProberPeerID:   "12D3KooWAbCdEfGhIjKlMnOpQrStUvWxYz",
		RemediationKey: ppnet.ReachabilityRemediationNone,
		MappingState:   ppnet.PortMappingStateActive,
	}
	if res.Stale(now) || res.Stale(now.Add(ppnet.ReachabilityResultTTL)) == false {
		t.Fatal("stale computation mismatch")
	}
	proto := ppnet.ReachabilityTestResultToProto(res, now)
	if proto.GetVerdict() != pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_OPEN {
		t.Fatalf("proto verdict = %v", proto.GetVerdict())
	}
	if proto.GetElapsedMs() != 1200 || proto.GetTargets()[0].GetLatencyMs() != 42 {
		t.Fatalf("proto timings = %+v", proto)
	}
	if proto.GetProberPeerIdShort() != "12D3KooW" {
		t.Fatalf("short peer id = %q", proto.GetProberPeerIdShort())
	}
	if proto.GetStale() != false {
		t.Fatal("fresh result marked stale")
	}
	if ppnet.ReachabilityTestResultToProto(nil, now) != nil {
		t.Fatal("nil result should convert to nil")
	}
}
