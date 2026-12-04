package network_test

import (
	"net/netip"
	"testing"

	ma "github.com/multiformats/go-multiaddr"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

func mustMultiaddr(t *testing.T, s string) ma.Multiaddr {
	t.Helper()
	addr, err := ma.NewMultiaddr(s)
	if err != nil {
		t.Fatalf("NewMultiaddr(%q): %v", s, err)
	}
	return addr
}

func TestPortMappingTargetSelection(t *testing.T) {
	libp2pAddrs := []ma.Multiaddr{
		mustMultiaddr(t, "/ip4/0.0.0.0/tcp/4001"),
		mustMultiaddr(t, "/ip4/0.0.0.0/udp/4001/quic-v1"),
		mustMultiaddr(t, "/ip4/192.0.2.10/tcp/4002"),
		mustMultiaddr(t, "/ip4/127.0.0.1/tcp/9999"),
		mustMultiaddr(t, "/ip4/127.0.0.1/udp/9999/quic-v1"),
		mustMultiaddr(t, "/ip6/::/tcp/5000"),
		mustMultiaddr(t, "/ip6/2001:db8::1/udp/5001/quic-v1"),
		mustMultiaddr(t, "/ip4/0.0.0.0/tcp/0"),
	}
	btAddrs := []netip.AddrPort{
		netip.MustParseAddrPort("0.0.0.0:42000"),
		netip.MustParseAddrPort("127.0.0.1:42001"),
		netip.MustParseAddrPort("[::]:42002"),
		netip.MustParseAddrPort("[2001:db8::2]:42003"),
	}

	targets, skipped := ppnet.SelectTargets(libp2pAddrs, btAddrs, true)
	if len(targets) != 5 {
		t.Fatalf("targets = %+v, want 5", targets)
	}
	// Deterministic order: plane, transport, port.
	want := []struct {
		plane ppnet.MappingPlane
		tr    ppnet.MappingTransport
		port  uint16
		ip    string
	}{
		{ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4001, ""},
		{ppnet.MappingPlaneLibp2p, ppnet.MappingTransportTCP, 4002, "192.0.2.10"},
		{ppnet.MappingPlaneLibp2p, ppnet.MappingTransportUDP, 4001, ""},
		{ppnet.MappingPlanePublicBT, ppnet.MappingTransportTCP, 42000, ""},
		{ppnet.MappingPlanePublicBT, ppnet.MappingTransportTCP, 42002, ""},
	}
	for i, w := range want {
		got := targets[i]
		if got.Plane != w.plane || got.Transport != w.tr || got.InternalPort != w.port {
			t.Fatalf("target[%d] = (%s,%s,%d), want (%s,%s,%d)", i, got.Plane, got.Transport, got.InternalPort, w.plane, w.tr, w.port)
		}
		if w.ip == "" {
			if got.InternalIP.IsValid() {
				t.Fatalf("target[%d] internal IP = %s, want wildcard", i, got.InternalIP)
			}
		} else if got.InternalIP.String() != w.ip {
			t.Fatalf("target[%d] internal IP = %s, want %s", i, got.InternalIP, w.ip)
		}
	}
	// The unified target replaces wildcard with a concrete listener IP when
	// both exist for the same (transport, port) only; 4001 stays wildcard.
	reasons := make(map[string]int)
	for _, sk := range skipped {
		reasons[sk.Reason]++
	}
	for _, wantReason := range []string{"loopback", "ipv6_not_supported", "unbound_port"} {
		if reasons[wantReason] == 0 {
			t.Fatalf("missing skip reason %q in %+v", wantReason, skipped)
		}
	}
}

func TestPortMappingTargetSelectionPublicBTDisabled(t *testing.T) {
	targets, skipped := ppnet.SelectTargets(nil, []netip.AddrPort{netip.MustParseAddrPort("0.0.0.0:42000")}, false)
	if len(targets) != 0 {
		t.Fatalf("targets = %+v, want none when public BT network is disabled", targets)
	}
	if len(skipped) != 1 || skipped[0].Reason != "public_bt_disabled" {
		t.Fatalf("skipped = %+v, want public_bt_disabled", skipped)
	}
}

func TestPortMappingTargetSelectionDeduplicatesAndPrefersConcreteIP(t *testing.T) {
	libp2pAddrs := []ma.Multiaddr{
		mustMultiaddr(t, "/ip4/0.0.0.0/tcp/4001"),
		mustMultiaddr(t, "/ip4/192.0.2.10/tcp/4001"),
	}
	targets, _ := ppnet.SelectTargets(libp2pAddrs, nil, false)
	if len(targets) != 1 {
		t.Fatalf("targets = %+v, want 1 deduplicated target", targets)
	}
	if targets[0].InternalIP.String() != "192.0.2.10" {
		t.Fatalf("internal IP = %s, want concrete listener IP", targets[0].InternalIP)
	}
}

func TestPortMappingTargetSelectionLoopbackOnlyBT(t *testing.T) {
	targets, skipped := ppnet.SelectTargets(nil, []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:42000")}, true)
	if len(targets) != 0 || len(skipped) != 1 || skipped[0].Reason != "loopback" {
		t.Fatalf("targets=%+v skipped=%+v, want loopback refusal", targets, skipped)
	}
}
