package reach

import (
	"context"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

type fakeMappingProvider struct {
	mu    sync.Mutex
	snap  ppnet.PortMappingSnapshot
	calls int
}

func (f *fakeMappingProvider) PortMappingSnapshot() ppnet.PortMappingSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.snap
}

func (f *fakeMappingProvider) set(snap ppnet.PortMappingSnapshot) {
	f.mu.Lock()
	f.snap = snap
	f.mu.Unlock()
}

func (f *fakeMappingProvider) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func newReachHost(t *testing.T) (*control.Host, *ppcrypto.Identity) {
	t.Helper()
	id, err := ppcrypto.GenerateIdentity("reach-test", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	h, err := control.NewHost(context.Background(), id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0", "/ip4/127.0.0.1/udp/0/quic-v1"},
		EnableMDNS:  false,
		EnableDHT:   false,
		EnableNAT:   false,
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h, id
}

func testService(t *testing.T, host *control.Host, id *ppcrypto.Identity, mapping *fakeMappingProvider, accepts AcceptObserver, mutators ...func(*Config)) *Service {
	t.Helper()
	cfg := Config{
		Host:                    host,
		Identity:                id,
		PortMapping:             mapping,
		Accepts:                 accepts,
		Logger:                  slog.New(slog.DiscardHandler),
		ProberEnabled:           true,
		AllowNonGlobalForTests:  true,
		Cooldown:                time.Minute,
		Timeout:                 5 * time.Second,
		HandshakeTimeout:        2 * time.Second,
		DialTimeout:             2 * time.Second,
		ResultHoldTimeout:       time.Second,
		ProberRequestsPerMinute: 600,
		ProberPerPeerPerMinute:  600,
	}
	for _, mutate := range mutators {
		mutate(&cfg)
	}
	svc, err := New(cfg)
	if err != nil {
		t.Fatalf("reach.New: %v", err)
	}
	svc.Start()
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func connectHosts(t *testing.T, dialer, listener *control.Host) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := dialer.Raw().Connect(ctx, peer.AddrInfo{ID: listener.PeerID(), Addrs: listener.Raw().Addrs()}); err != nil {
		t.Fatalf("connect hosts: %v", err)
	}
}

func waitProberProtocol(t *testing.T, requester, prober *control.Host) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		supported, err := requester.Raw().Peerstore().SupportsProtocols(prober.PeerID(), ProtocolID)
		if err == nil && len(supported) > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("prober protocol was not identified by the requester")
}

func hostTCPPort(t *testing.T, h *control.Host) uint16 {
	t.Helper()
	for _, addr := range h.Raw().Network().ListenAddresses() {
		for _, comp := range addr {
			if comp.Protocol().Code == ma.P_TCP && len(comp.RawValue()) == 2 {
				return uint16(comp.RawValue()[0])<<8 | uint16(comp.RawValue()[1])
			}
		}
	}
	t.Fatal("host has no TCP listener")
	return 0
}

func loopbackSnapshot(now time.Time, mappings ...ppnet.PortMapping) ppnet.PortMappingSnapshot {
	return ppnet.PortMappingSnapshot{
		Enabled:    true,
		Mode:       ppnet.PortMappingModeAuto,
		State:      ppnet.PortMappingStateActive,
		ExternalIP: netip.MustParseAddr("127.0.0.1"),
		Mappings:   mappings,
		UpdatedAt:  now,
	}
}

func loopbackMapping(plane ppnet.MappingPlane, transport ppnet.MappingTransport, port uint16) ppnet.PortMapping {
	return ppnet.PortMapping{
		Target:       ppnet.PortMappingTarget{Plane: plane, Transport: transport, InternalPort: port},
		ExternalPort: port,
		ExternalIP:   netip.MustParseAddr("127.0.0.1"),
		State:        ppnet.PortMappingEntryActive,
	}
}

func requireVerdict(t *testing.T, res *ppnet.ReachabilityTestResult, want ppnet.ReachabilityTestVerdict) {
	t.Helper()
	if res == nil {
		t.Fatal("nil reachability result")
	}
	if res.Verdict != want {
		t.Fatalf("verdict = %s (%s), want %s", res.Verdict, res.ErrorCode, want)
	}
}

func TestM161ReachabilityProbeOpen(t *testing.T) {
	requesterHost, requesterID := newReachHost(t)
	proberHost, proberID := newReachHost(t)
	port := hostTCPPort(t, requesterHost)
	mapping := &fakeMappingProvider{snap: loopbackSnapshot(time.Now(),
		loopbackMapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, port),
	)}
	requester := testService(t, requesterHost, requesterID, mapping, nil)
	prober := testService(t, proberHost, proberID, &fakeMappingProvider{snap: loopbackSnapshot(time.Now())}, nil)

	connectHosts(t, requesterHost, proberHost)
	requesterHost.SetPeerUserIDResolver(func(ids []string) map[string]string {
		out := make(map[string]string, len(ids))
		for _, id := range ids {
			if id == proberHost.PeerID().String() {
				out[id] = "user-prober"
			}
		}
		return out
	})
	waitProberProtocol(t, requesterHost, proberHost)

	res, err := requester.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportLibp2pTCP}})
	if err != nil {
		t.Fatalf("RunTest: %v", err)
	}
	requireVerdict(t, res, ppnet.ReachabilityVerdictOpen)
	if len(res.Targets) != 1 {
		t.Fatalf("targets = %+v", res.Targets)
	}
	target := res.Targets[0]
	if target.State != ppnet.ReachabilityTargetOpen {
		t.Fatalf("target state = %s (%s)", target.State, target.ErrorCode)
	}
	if target.Evidence != ppnet.ReachabilityEvidenceLibp2pHandshake {
		t.Fatalf("evidence = %s", target.Evidence)
	}
	if res.ProberPeerID != proberHost.PeerID().String() {
		t.Fatalf("prober peer id = %s", res.ProberPeerID)
	}
	if res.ValidUntil.Sub(res.TestedAt) != ppnet.ReachabilityResultTTL {
		t.Fatalf("valid_until = %v (tested %v)", res.ValidUntil, res.TestedAt)
	}
	if res.Elapsed <= 0 {
		t.Fatalf("elapsed = %v", res.Elapsed)
	}
	if got := mapping.callCount(); got == 0 {
		t.Fatal("mapping snapshot was not read")
	}
	_ = prober
}

func TestM161ReachabilityProbeClosed(t *testing.T) {
	requesterHost, requesterID := newReachHost(t)
	proberHost, proberID := newReachHost(t)
	closedPort := freeTCPPort(t)
	mapping := &fakeMappingProvider{snap: loopbackSnapshot(time.Now(),
		loopbackMapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, closedPort),
	)}
	requester := testService(t, requesterHost, requesterID, mapping, nil)
	_ = testService(t, proberHost, proberID, &fakeMappingProvider{snap: loopbackSnapshot(time.Now())}, nil)
	connectHosts(t, requesterHost, proberHost)
	requesterHost.SetPeerUserIDResolver(allowPeer(proberHost.PeerID()))
	waitProberProtocol(t, requesterHost, proberHost)

	res, err := requester.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportLibp2pTCP}})
	if err != nil {
		t.Fatalf("RunTest: %v", err)
	}
	requireVerdict(t, res, ppnet.ReachabilityVerdictClosed)
	if len(res.Targets) != 1 || res.Targets[0].State != ppnet.ReachabilityTargetClosed {
		t.Fatalf("targets = %+v", res.Targets)
	}
}

func TestM161ReachabilityProbeTimeout(t *testing.T) {
	requesterHost, requesterID := newReachHost(t)
	proberHost, proberID := newReachHost(t)
	port := hostTCPPort(t, requesterHost)
	mapping := &fakeMappingProvider{snap: loopbackSnapshot(time.Now(),
		loopbackMapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, port),
	)}
	requester := testService(t, requesterHost, requesterID, mapping, nil)
	_ = testService(t, proberHost, proberID, &fakeMappingProvider{snap: loopbackSnapshot(time.Now())}, nil,
		func(c *Config) {
			c.DialerFactory = func() (ProbeDialer, error) { return fakeTimeoutDialer{}, nil }
		})
	connectHosts(t, requesterHost, proberHost)
	requesterHost.SetPeerUserIDResolver(allowPeer(proberHost.PeerID()))
	waitProberProtocol(t, requesterHost, proberHost)

	res, err := requester.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportLibp2pTCP}})
	if err != nil {
		t.Fatalf("RunTest: %v", err)
	}
	requireVerdict(t, res, ppnet.ReachabilityVerdictTimeout)
	if len(res.Targets) != 1 || res.Targets[0].ErrorCode != ppnet.ReachabilityErrDialTimeout {
		t.Fatalf("targets = %+v", res.Targets)
	}
}

func TestM161ReachabilityProbeDisabled(t *testing.T) {
	host, id := newReachHost(t)
	for _, tc := range []struct {
		reason ppnet.DisabledReason
		code   string
	}{
		{ppnet.PortMappingDisabledNATDisabled, ppnet.ReachabilityErrDisabledNAT},
		{ppnet.PortMappingDisabledForcedPrivate, ppnet.ReachabilityErrDisabledForcedPrivate},
		{ppnet.PortMappingDisabledOff, ppnet.ReachabilityErrDisabledOff},
	} {
		snap := loopbackSnapshot(time.Now())
		snap.Enabled = false
		snap.State = ppnet.PortMappingStateDisabled
		snap.DisabledReason = tc.reason
		svc := testService(t, host, id, &fakeMappingProvider{snap: snap}, nil)
		res, err := svc.RunTest(context.Background(), Request{})
		if err != nil {
			t.Fatalf("RunTest: %v", err)
		}
		requireVerdict(t, res, ppnet.ReachabilityVerdictDisabled)
		if res.ErrorCode != tc.code {
			t.Fatalf("reason %q code = %q, want %q", tc.reason, res.ErrorCode, tc.code)
		}
		if len(res.Targets) != 0 {
			t.Fatalf("targets = %+v", res.Targets)
		}
	}
}

func TestM161ReachabilityProbeCGNAT(t *testing.T) {
	host, id := newReachHost(t)
	res := runWithSnapshot(t, host, id, ppnet.PortMappingSnapshot{
		Enabled:        true,
		State:          ppnet.PortMappingStateActive,
		ExternalIP:     netip.MustParseAddr("100.64.1.2"),
		CGNATSuspected: true,
		Mappings: []ppnet.PortMapping{{
			Target:       ppnet.PortMappingTarget{Plane: ppnet.MappingPlaneLibp2p, Transport: ppnet.MappingTransportTCP, InternalPort: 4001},
			ExternalPort: 4001,
			ExternalIP:   netip.MustParseAddr("100.64.1.2"),
			State:        ppnet.PortMappingEntryActive,
		}},
	}, func(c *Config) { c.AllowNonGlobalForTests = false })
	requireVerdict(t, res, ppnet.ReachabilityVerdictCGNAT)
	if res.ErrorCode != ppnet.ReachabilityErrCGNATExternalIP {
		t.Fatalf("code = %q", res.ErrorCode)
	}
}

func TestM161ReachabilityProbeNoMapping(t *testing.T) {
	host, id := newReachHost(t)
	res := runWithSnapshot(t, host, id, loopbackSnapshot(time.Now(),
		ppnet.PortMapping{
			Target:       ppnet.PortMappingTarget{Plane: ppnet.MappingPlaneLibp2p, Transport: ppnet.MappingTransportTCP, InternalPort: 4001},
			ExternalPort: 4001,
			ExternalIP:   netip.MustParseAddr("127.0.0.1"),
			State:        ppnet.PortMappingEntryError,
		}))
	requireVerdict(t, res, ppnet.ReachabilityVerdictNoMapping)
	if res.ErrorCode != ppnet.ReachabilityErrNoActiveMapping {
		t.Fatalf("code = %q", res.ErrorCode)
	}
}

func TestM161ReachabilityProbeNoPeer(t *testing.T) {
	host, id := newReachHost(t)
	port := hostTCPPort(t, host)
	res := runWithSnapshot(t, host, id, loopbackSnapshot(time.Now(),
		loopbackMapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, port)))
	requireVerdict(t, res, ppnet.ReachabilityVerdictNoPeer)
	if res.ErrorCode != ppnet.ReachabilityErrNoAuthenticatedPeer {
		t.Fatalf("code = %q", res.ErrorCode)
	}
}

func TestM161ReachabilityProbeCooldown(t *testing.T) {
	requesterHost, requesterID := newReachHost(t)
	proberHost, proberID := newReachHost(t)
	port := hostTCPPort(t, requesterHost)
	mapping := &fakeMappingProvider{snap: loopbackSnapshot(time.Now(),
		loopbackMapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, port),
	)}
	requester := testService(t, requesterHost, requesterID, mapping, nil, func(c *Config) {
		c.Cooldown = 400 * time.Millisecond
	})
	_ = testService(t, proberHost, proberID, &fakeMappingProvider{snap: loopbackSnapshot(time.Now())}, nil)
	connectHosts(t, requesterHost, proberHost)
	requesterHost.SetPeerUserIDResolver(allowPeer(proberHost.PeerID()))
	waitProberProtocol(t, requesterHost, proberHost)

	first, err := requester.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportLibp2pTCP}})
	if err != nil {
		t.Fatalf("first RunTest: %v", err)
	}
	requireVerdict(t, first, ppnet.ReachabilityVerdictOpen)

	second, err := requester.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportLibp2pTCP}})
	if err != nil {
		t.Fatalf("second RunTest: %v", err)
	}
	requireVerdict(t, second, ppnet.ReachabilityVerdictCooldown)
	if second.RetryAfter <= 0 || second.RetryAfter > 400*time.Millisecond {
		t.Fatalf("retry_after = %v", second.RetryAfter)
	}
}

func TestM161ReachabilityProbePublicBTCorroborated(t *testing.T) {
	inner, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	trace := data.NewBTListenerTrace(inner)
	t.Cleanup(func() { _ = trace.Close() })
	go func() {
		for {
			conn, aerr := trace.Accept()
			if aerr != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	btPort := uint16(inner.Addr().(*net.TCPAddr).Port)

	requesterHost, requesterID := newReachHost(t)
	proberHost, proberID := newReachHost(t)
	mapping := &fakeMappingProvider{snap: loopbackSnapshot(time.Now(),
		loopbackMapping(ppnet.MappingPlanePublicBT, ppnet.MappingTransportTCP, btPort),
	)}
	requester := testService(t, requesterHost, requesterID, mapping, trace)
	_ = testService(t, proberHost, proberID, &fakeMappingProvider{snap: loopbackSnapshot(time.Now())}, nil)
	connectHosts(t, requesterHost, proberHost)
	requesterHost.SetPeerUserIDResolver(allowPeer(proberHost.PeerID()))
	waitProberProtocol(t, requesterHost, proberHost)

	res, err := requester.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportPublicBTTCP}})
	if err != nil {
		t.Fatalf("RunTest: %v", err)
	}
	requireVerdict(t, res, ppnet.ReachabilityVerdictOpen)
	if res.Targets[0].Evidence != ppnet.ReachabilityEvidenceTCPConnectCorroborated {
		t.Fatalf("evidence = %s", res.Targets[0].Evidence)
	}

	// The same endpoint without a trace must never be claimed open.
	time.Sleep(150 * time.Millisecond) // stay outside the prober's per-peer rate window
	requesterNoTrace := testService(t, requesterHost, requesterID, mapping, nil)
	res, err = requesterNoTrace.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportPublicBTTCP}})
	if err != nil {
		t.Fatalf("RunTest without trace: %v", err)
	}
	requireVerdict(t, res, ppnet.ReachabilityVerdictUnsupported)
	if res.ErrorCode != ppnet.ReachabilityErrBTListenerUntraced {
		t.Fatalf("code = %q", res.ErrorCode)
	}
}

func TestM161ReachabilityProbeTargetValidation(t *testing.T) {
	p := &prober{cfg: Config{AllowNonGlobalForTests: true}}
	observed := netip.MustParseAddr("127.0.0.1")
	if _, code := p.validateTargets([]wireTarget{{Kind: "libp2p_tcp", IP: "127.0.0.2", Port: 4001}}, observed); code != ppnet.ReachabilityErrTargetIPMismatch {
		t.Fatalf("foreign ip code = %q", code)
	}
	if _, code := p.validateTargets([]wireTarget{{Kind: "libp2p_tcp", IP: "127.0.0.1", Port: 80}}, observed); code != ppnet.ReachabilityErrInvalidRequest {
		t.Fatalf("privileged port code = %q", code)
	}
	if _, code := p.validateTargets([]wireTarget{
		{Kind: "libp2p_tcp", IP: "127.0.0.1", Port: 4001},
		{Kind: "libp2p_tcp", IP: "127.0.0.1", Port: 4002},
	}, observed); code != ppnet.ReachabilityErrInvalidRequest {
		t.Fatalf("duplicate kind code = %q", code)
	}
	if _, code := p.validateTargets(make([]wireTarget, 5), observed); code != ppnet.ReachabilityErrInvalidRequest {
		t.Fatalf("oversize code = %q", code)
	}
	valid, code := p.validateTargets([]wireTarget{{Kind: "public_bt_tcp", IP: "127.0.0.1", Port: 42000}}, observed)
	if code != "" || len(valid) != 1 || valid[0].transport != ppnet.ReachabilityTransportPublicBTTCP {
		t.Fatalf("valid targets = %+v, code %q", valid, code)
	}
}

func TestM161ReachabilityMetricsAndSnapshot(t *testing.T) {
	requesterHost, requesterID := newReachHost(t)
	proberHost, proberID := newReachHost(t)
	port := hostTCPPort(t, requesterHost)
	mapping := &fakeMappingProvider{snap: loopbackSnapshot(time.Now(),
		loopbackMapping(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, port),
	)}
	requester := testService(t, requesterHost, requesterID, mapping, nil)
	_ = testService(t, proberHost, proberID, &fakeMappingProvider{snap: loopbackSnapshot(time.Now())}, nil)
	connectHosts(t, requesterHost, proberHost)
	requesterHost.SetPeerUserIDResolver(allowPeer(proberHost.PeerID()))
	waitProberProtocol(t, requesterHost, proberHost)

	if _, err := requester.RunTest(context.Background(), Request{Transports: []ppnet.ReachabilityTestTransport{ppnet.ReachabilityTransportLibp2pTCP}}); err != nil {
		t.Fatalf("RunTest: %v", err)
	}
	last, totals := requester.PortReachabilityTestSnapshot()
	if last == nil || last.Verdict != ppnet.ReachabilityVerdictOpen {
		t.Fatalf("last result = %+v", last)
	}
	if totals["open"] != 1 {
		t.Fatalf("verdict totals = %+v", totals)
	}
	metrics := requester.PortReachabilityMetrics()
	if metrics.DurationCount != 1 || len(metrics.DurationBucketCounts) != len(ppnet.ReachabilityDurationBucketBounds)+1 {
		t.Fatalf("metrics = %+v", metrics)
	}
}

type fakeTimeoutDialer struct{}

func (fakeTimeoutDialer) DialLibp2p(context.Context, netip.Addr, uint16, ppnet.ReachabilityTestTransport, peer.ID) ProbeDialResult {
	return ProbeDialResult{State: ppnet.ReachabilityTargetTimeout, ErrorCode: ppnet.ReachabilityErrDialTimeout}
}

func (fakeTimeoutDialer) DialTCP(context.Context, netip.Addr, uint16) ProbeDialResult {
	return ProbeDialResult{State: ppnet.ReachabilityTargetTimeout, ErrorCode: ppnet.ReachabilityErrDialTimeout}
}

func (fakeTimeoutDialer) Close() error { return nil }

func allowPeer(expected peer.ID) func([]string) map[string]string {
	return func(ids []string) map[string]string {
		out := make(map[string]string, len(ids))
		for _, id := range ids {
			if id == expected.String() {
				out[id] = "user-prober"
			}
		}
		return out
	}
}

func freeTCPPort(t *testing.T) uint16 {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := uint16(l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()
	return port
}

func runWithSnapshot(t *testing.T, host *control.Host, id *ppcrypto.Identity, snap ppnet.PortMappingSnapshot, mutators ...func(*Config)) *ppnet.ReachabilityTestResult {
	t.Helper()
	svc := testService(t, host, id, &fakeMappingProvider{snap: snap}, nil, mutators...)
	res, err := svc.RunTest(context.Background(), Request{})
	if err != nil {
		t.Fatalf("RunTest: %v", err)
	}
	return res
}

func TestM161ProberRateLimitAndGlobalEligibility(t *testing.T) {
	svc := &Service{cfg: Config{ProberRequestsPerMinute: 1, ProberPerPeerPerMinute: 1, MaxConcurrentPerPeer: 1}}
	p := newProber(svc)
	pid := peer.ID("reach-rate-test-peer")
	if allowed, _ := p.allow(pid); !allowed {
		t.Fatal("first request was rate limited")
	}
	if allowed, retry := p.allow(pid); allowed || retry <= 0 {
		t.Fatalf("second request not rate limited (retry %v)", retry)
	}
	if !p.acquirePeer(pid) {
		t.Fatal("first concurrent request rejected")
	}
	if p.acquirePeer(pid) {
		t.Fatal("second concurrent request accepted for the same peer")
	}
	p.releasePeer(pid)

	strict := &prober{cfg: Config{}}
	if _, code := strict.validateTargets([]wireTarget{{Kind: "libp2p_tcp", IP: "127.0.0.1", Port: 4001}}, netip.MustParseAddr("127.0.0.1")); code != ppnet.ReachabilityErrTargetIPMismatch {
		t.Fatalf("production policy accepted a non-global target (code %q)", code)
	}
}
