package node

import (
	"context"
	"io"
	"log/slog"
	"net/netip"
	"testing"
	"time"

	ma "github.com/multiformats/go-multiaddr"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/network/portmappingtest"
)

func m16Targets() []ppnet.PortMappingTarget {
	return []ppnet.PortMappingTarget{
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportUDP, 4001, "192.0.2.10"),
		portmappingtest.Target(ppnet.MappingPlanePublicBT, ppnet.MappingTransportTCP, 42000, "192.0.2.10"),
	}
}

func withFakePortMapping(t *testing.T, discoverers ...ppnet.Discoverer) {
	t.Helper()
	original := newPortMappingSupervisor
	newPortMappingSupervisor = func(cfg ppnet.SupervisorConfig) (*ppnet.Supervisor, error) {
		cfg.Targets = portmappingtest.NewFakeTargetSource(m16Targets()...)
		cfg.Discoverers = discoverers
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
		return ppnet.NewSupervisor(cfg)
	}
	t.Cleanup(func() { newPortMappingSupervisor = original })
}

func newM16Node(t *testing.T, mutate func(*Config)) *Node {
	t.Helper()
	cfg := Config{
		DataDir:                 t.TempDir(),
		GRPCAddr:                "127.0.0.1:0",
		HTTPStreamAddr:          "127.0.0.1:0",
		P2PAddrs:                []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:       "127.0.0.1:0",
		PublicListenAddr:        "127.0.0.1:0",
		DeviceName:              "m16-node",
		Passphrase:              "m16-test-passphrase",
		DisableMDNS:             true,
		DisableDHT:              true,
		PortMapping:             "auto",
		PortMappingLeaseSeconds: 120,
		DisablePublicBTNetwork:  true,
		Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if mutate != nil {
		mutate(&cfg)
	}
	n, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("node.New: %v", err)
	}
	if err := n.Start(context.Background()); err != nil {
		_ = n.Stop(context.Background())
		t.Fatalf("node.Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = n.Stop(ctx)
	})
	return n
}

func waitNodeMapping(t *testing.T, n *Node, what string, cond func(ppnet.PortMappingSnapshot) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond(n.portMapper.PortMappingSnapshot()) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s: %+v", what, n.portMapper.PortMappingSnapshot())
}

func TestM16NodePortMappingLifecycle(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	withFakePortMapping(t, portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil))
	n := newM16Node(t, nil)

	waitNodeMapping(t, n, "active mappings", func(snap ppnet.PortMappingSnapshot) bool {
		return snap.Enabled && snap.State == ppnet.PortMappingStateActive && len(snap.Mappings) == len(m16Targets())
	})
	tel := n.host.NATTelemetry()
	if !tel.PortMapping.Enabled || tel.PortMapping.State != ppnet.PortMappingStateActive {
		t.Fatalf("host telemetry mapping = %+v", tel.PortMapping)
	}
	if tel.InternetReachable {
		t.Fatalf("internet_reachable=true from mapping-only evidence")
	}
	if tel.InternetReachability != ppnet.InternetReachabilityMappedUnverified &&
		tel.InternetReachability != ppnet.InternetReachabilityRelayedOnly &&
		tel.InternetReachability != ppnet.InternetReachabilityUnknown {
		t.Fatalf("unexpected reachability verdict %s", tel.InternetReachability)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := len(gw.DeleteCalls()); got != len(m16Targets()) {
		t.Fatalf("released %d mappings, want %d", got, len(m16Targets()))
	}
}

func TestM16NodeDisableNATNoDiscovery(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	withFakePortMapping(t, disc)
	n := newM16Node(t, func(cfg *Config) { cfg.DisableNAT = true })

	time.Sleep(150 * time.Millisecond)
	snap := n.portMapper.PortMappingSnapshot()
	if snap.Enabled || snap.State != ppnet.PortMappingStateDisabled || snap.DisabledReason != ppnet.PortMappingDisabledNATDisabled {
		t.Fatalf("disabled snapshot = %+v", snap)
	}
	if disc.Calls() != 0 || len(gw.AddCalls()) != 0 {
		t.Fatalf("mapping traffic while --disable-nat: discovery=%d adds=%d", disc.Calls(), len(gw.AddCalls()))
	}
}

func TestM16NodeForcedPrivateNoDiscovery(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	withFakePortMapping(t, disc)
	n := newM16Node(t, func(cfg *Config) {
		cfg.ForceReachability = ppnet.ReachabilityPrivate
	})

	time.Sleep(150 * time.Millisecond)
	snap := n.portMapper.PortMappingSnapshot()
	if snap.Enabled || snap.DisabledReason != ppnet.PortMappingDisabledForcedPrivate {
		t.Fatalf("forced-private snapshot = %+v", snap)
	}
	if disc.Calls() != 0 || len(gw.AddCalls()) != 0 {
		t.Fatalf("mapping traffic while forced private: discovery=%d adds=%d", disc.Calls(), len(gw.AddCalls()))
	}
}

func TestM16TargetSourceExcludesPrivate(t *testing.T) {
	listeners := []ma.Multiaddr{
		ma.StringCast("/ip4/0.0.0.0/tcp/4001"),
		ma.StringCast("/ip4/0.0.0.0/udp/4001/quic-v1"),
		ma.StringCast("/ip4/127.0.0.1/tcp/17421"), // gRPC/loopback must never qualify
		ma.StringCast("/ip4/127.0.0.1/tcp/41000"), // private direct listener must never qualify
		ma.StringCast("/ip6/::/tcp/5000"),
	}
	src := newPortMappingTargetSourceFromFuncs(
		func() []ma.Multiaddr { return listeners },
		func() (netip.AddrPort, bool) { return netip.MustParseAddrPort("0.0.0.0:42000"), true },
		true,
	)
	targets, err := src.Targets(context.Background())
	if err != nil {
		t.Fatalf("Targets: %v", err)
	}
	if len(targets) != 3 {
		t.Fatalf("targets = %+v, want 3 (two libp2p + public BT)", targets)
	}
	for _, target := range targets {
		if target.InternalPort == 17421 || target.InternalPort == 41000 {
			t.Fatalf("private/loopback listener was selected: %+v", target)
		}
		if target.Plane != ppnet.MappingPlaneLibp2p && target.Plane != ppnet.MappingPlanePublicBT {
			t.Fatalf("unexpected target plane %q", target.Plane)
		}
	}
}
