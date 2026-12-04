package network_test

import (
	"context"
	"io"
	"log/slog"
	"net/netip"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/network/portmappingtest"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testConfig(targets ppnet.TargetSource, discoverers ...ppnet.Discoverer) ppnet.SupervisorConfig {
	return ppnet.SupervisorConfig{
		Mode:              ppnet.PortMappingModeAuto,
		Targets:           targets,
		Discoverers:       discoverers,
		Lease:             800 * time.Millisecond,
		DiscoveryRetry:    20 * time.Millisecond,
		DiscoveryRetryMax: 100 * time.Millisecond,
		MappingRetry:      10 * time.Millisecond,
		MappingRetryMax:   50 * time.Millisecond,
		RenewFloor:        50 * time.Millisecond,
		ExpiryGrace:       50 * time.Millisecond,
		RescanInterval:    20 * time.Millisecond,
		ExternalIPRefresh: 100 * time.Millisecond,
		ReleaseTimeout:    100 * time.Millisecond,
		CloseGrace:        500 * time.Millisecond,
		Logger:            discardLogger(),
	}
}

func startSupervisor(t *testing.T, cfg ppnet.SupervisorConfig) (*ppnet.Supervisor, context.CancelFunc) {
	t.Helper()
	sup, err := ppnet.NewSupervisor(cfg)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = sup.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer closeCancel()
		_ = sup.Close(closeCtx)
		<-done
	})
	return sup, cancel
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func threeTargets() *portmappingtest.FakeTargetSource {
	return portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportUDP, 4001, "192.0.2.10"),
		portmappingtest.Target(ppnet.MappingPlanePublicBT, ppnet.MappingTransportTCP, 42000, "192.0.2.10"),
	)
}

func TestPortMappingSupervisorLifecycle(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	sup, _ := startSupervisor(t, testConfig(threeTargets(), disc))

	waitFor(t, 2*time.Second, "active state", func() bool {
		snap := sup.PortMappingSnapshot()
		return snap.Enabled && snap.State == ppnet.PortMappingStateActive && len(snap.Mappings) == 3
	})
	snap := sup.PortMappingSnapshot()
	if snap.ExternalIP.String() != "203.0.113.7" {
		t.Fatalf("external IP = %q, want 203.0.113.7", snap.ExternalIP)
	}
	if snap.RenewalsTotal != 0 {
		t.Fatalf("unexpected renewals before any renewal: %d", snap.RenewalsTotal)
	}
	if len(gw.AddCalls()) != 3 {
		t.Fatalf("add calls = %d, want 3", len(gw.AddCalls()))
	}

	if err := sup.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := len(gw.DeleteCalls()); got != 3 {
		t.Fatalf("delete calls = %d, want 3", got)
	}
}

func TestPortMappingRenewalCadence(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	gw.SetLease(400 * time.Millisecond)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	sup, _ := startSupervisor(t, testConfig(src, disc))

	waitFor(t, 2*time.Second, "at least one renewal", func() bool {
		return len(gw.AddCalls()) >= 2
	})
	snap := sup.PortMappingSnapshot()
	if snap.RenewalsTotal == 0 {
		t.Fatalf("renewals_total = 0 after refresh")
	}
	if len(snap.Mappings) != 1 || snap.Mappings[0].State != ppnet.PortMappingEntryActive {
		t.Fatalf("unexpected mappings: %+v", snap.Mappings)
	}
}

func TestPortMappingLeaseTruthfulness(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	gw.SetLease(300 * time.Millisecond)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	sup, _ := startSupervisor(t, testConfig(src, disc))
	waitFor(t, 2*time.Second, "active", func() bool {
		return sup.PortMappingSnapshot().State == ppnet.PortMappingStateActive
	})
	if lease := sup.PortMappingSnapshot().Mappings[0].LeaseExpiresAt; lease.IsZero() {
		t.Fatalf("gateway-reported lease was not reflected in lease_expires_at")
	}

	gw.SetAddError(ppnet.ErrGatewayUnreachable)
	waitFor(t, 2*time.Second, "entry demoted after failed renewal", func() bool {
		snap := sup.PortMappingSnapshot()
		for _, m := range snap.Mappings {
			if m.State == ppnet.PortMappingEntryActive {
				return false
			}
		}
		return snap.State != ppnet.PortMappingStateActive
	})
}

func TestPortMappingDisabledNoDiscovery(t *testing.T) {
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP), nil)
	cfg := testConfig(threeTargets(), disc)
	cfg.DisabledReason = ppnet.PortMappingDisabledNATDisabled
	sup, _ := startSupervisor(t, cfg)

	time.Sleep(100 * time.Millisecond)
	snap := sup.PortMappingSnapshot()
	if snap.Enabled {
		t.Fatalf("expected disabled snapshot")
	}
	if snap.State != ppnet.PortMappingStateDisabled || snap.DisabledReason != ppnet.PortMappingDisabledNATDisabled {
		t.Fatalf("unexpected snapshot: state=%s reason=%s", snap.State, snap.DisabledReason)
	}
	if disc.Calls() != 0 {
		t.Fatalf("disabled mapping performed %d discovery calls", disc.Calls())
	}
}

func TestPortMappingTargetDisappears(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportUDP, 4001, "192.0.2.10"),
	)
	sup, _ := startSupervisor(t, testConfig(src, disc))
	waitFor(t, 2*time.Second, "two active mappings", func() bool {
		return len(sup.PortMappingSnapshot().Mappings) == 2
	})

	src.Set(portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"))
	waitFor(t, 2*time.Second, "stale mapping removed", func() bool {
		return len(sup.PortMappingSnapshot().Mappings) == 1 && len(gw.DeleteCalls()) >= 1
	})
}

func TestM16NoMappableListeners(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	sup, _ := startSupervisor(t, testConfig(portmappingtest.NewFakeTargetSource(), disc))

	waitFor(t, 2*time.Second, "unavailable/no_mappable", func() bool {
		snap := sup.PortMappingSnapshot()
		return snap.State == ppnet.PortMappingStateUnavailable && snap.LastError == "no_mappable_listeners"
	})
	if disc.Calls() != 0 {
		t.Fatalf("discovery ran with no mappable listeners: %d calls", disc.Calls())
	}
}

func TestM16ShutdownDeadGateway(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	block := make(chan struct{})
	gw.BlockAdd = block
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	cfg := testConfig(src, disc)
	cfg.CloseGrace = 100 * time.Millisecond
	sup, _ := startSupervisor(t, cfg)
	time.Sleep(50 * time.Millisecond) // let the loop enter the blocked add

	start := time.Now()
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	err := sup.Close(closeCtx)
	cancel()
	if err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Close took %v, want bounded", elapsed)
	}
	if got := len(gw.DeleteCalls()); got != 0 {
		t.Fatalf("Close deleted %d mappings concurrently with an in-flight add", got)
	}
	close(block)
}

func TestM16AutoProtocolFallback(t *testing.T) {
	natpmpGW := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolNATPMP)
	natpmpGW.SetAddError(ppnet.ErrUnsupported)
	upnpGW := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	natpmpDisc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolNATPMP, natpmpGW, nil)
	upnpDisc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, upnpGW, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportUDP, 4001, "192.0.2.10"),
	)
	sup, _ := startSupervisor(t, testConfig(src, natpmpDisc, upnpDisc))

	waitFor(t, 3*time.Second, "UPnP fallback active", func() bool {
		snap := sup.PortMappingSnapshot()
		return snap.State == ppnet.PortMappingStateActive && snap.Protocol == ppnet.PortMappingProtocolUPnP
	})
	if upnpDisc.Calls() == 0 {
		t.Fatalf("UPnP was not tried after NAT-PMP mapping failures")
	}
}

func TestPortMappingExternalIPChange(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	gw.SetLease(5 * time.Second)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	sup, _ := startSupervisor(t, testConfig(src, disc))
	waitFor(t, 2*time.Second, "active", func() bool {
		return sup.PortMappingSnapshot().State == ppnet.PortMappingStateActive
	})
	before := len(gw.AddCalls())
	gw.SetExternalIP(netip.MustParseAddr("203.0.113.9"))
	waitFor(t, 2*time.Second, "external IP change applied", func() bool {
		return sup.PortMappingSnapshot().ExternalIP.String() == "203.0.113.9"
	})
	waitFor(t, 2*time.Second, "mappings re-added on WAN IP change", func() bool {
		return len(gw.AddCalls()) > before
	})
}

func TestPortMappingConflictUsesAlternativePort(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	gw.AddErrorsByPort = map[uint16]error{4001: ppnet.ErrPortConflict}
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	sup, _ := startSupervisor(t, testConfig(src, disc))
	waitFor(t, 2*time.Second, "active via alternative port", func() bool {
		snap := sup.PortMappingSnapshot()
		return snap.State == ppnet.PortMappingStateActive && len(snap.Mappings) == 1 &&
			snap.Mappings[0].ExternalPort == 5001
	})
}

func TestPortMappingPermanentLease(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	gw.SetLease(0)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	cfg := testConfig(src, disc)
	cfg.Lease = 200 * time.Millisecond
	sup, _ := startSupervisor(t, cfg)
	waitFor(t, 2*time.Second, "permanent mapping active", func() bool {
		snap := sup.PortMappingSnapshot()
		return snap.State == ppnet.PortMappingStateActive && len(snap.Mappings) == 1 && snap.Mappings[0].LeaseExpiresAt.IsZero()
	})
	waitFor(t, 2*time.Second, "permanent mapping renewed on config cadence", func() bool {
		return len(gw.AddCalls()) >= 2
	})
	if err := sup.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(gw.DeleteCalls()) != 1 {
		t.Fatalf("permanent mapping was not deleted on shutdown")
	}
}

func TestM16OwnershipUnsupportedLeavesMapping(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolNATPMP)
	gw.OwnershipUnsupported = true
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolNATPMP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	sup, _ := startSupervisor(t, testConfig(src, disc))
	waitFor(t, 2*time.Second, "active", func() bool {
		return sup.PortMappingSnapshot().State == ppnet.PortMappingStateActive
	})
	if err := sup.Close(context.Background()); err != nil {
		t.Fatalf("Close returned error for unverifiable release: %v", err)
	}
}

func TestPortMappingGatewayLossRediscovers(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	gw.SetLease(250 * time.Millisecond)
	disc := portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil)
	src := portmappingtest.NewFakeTargetSource(
		portmappingtest.Target(ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, "192.0.2.10"),
	)
	cfg := testConfig(src, disc)
	cfg.MappingRetry = 20 * time.Millisecond
	cfg.MappingRetryMax = 20 * time.Millisecond
	sup, _ := startSupervisor(t, cfg)
	waitFor(t, 2*time.Second, "active", func() bool {
		return sup.PortMappingSnapshot().State == ppnet.PortMappingStateActive
	})

	gw.SetAddError(ppnet.ErrGatewayUnreachable)
	waitFor(t, 3*time.Second, "gateway dropped and rediscovered", func() bool {
		return gw.Closed() && disc.Calls() >= 2
	})

	gw.SetAddError(nil)
	waitFor(t, 3*time.Second, "mapping restored after recovery", func() bool {
		return sup.PortMappingSnapshot().State == ppnet.PortMappingStateActive
	})
}
