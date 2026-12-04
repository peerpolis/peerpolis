package diag

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type fakeNetworkTelemetry struct {
	nat ppnet.NATTelemetry
}

func (f fakeNetworkTelemetry) NATTelemetry() ppnet.NATTelemetry { return f.nat }
func (f fakeNetworkTelemetry) DHTRoutingTableSize() int         { return 0 }
func (f fakeNetworkTelemetry) DHTAvgLookupMS() float64          { return 0 }

func TestM16DiagPortMappingProto(t *testing.T) {
	now := time.Now()
	nat := ppnet.NATTelemetry{
		Reachability:         pbv1.NATReachability_NAT_REACHABILITY_RELAYED,
		ActiveRelayAddrs:     []string{"/ip4/127.0.0.1/tcp/4001/p2p/12D3KooWTest/p2p-circuit"},
		InternetReachability: ppnet.InternetReachabilityMappedUnverified,
		InternetReachable:    false,
		ReachabilityForced:   false,
		PortMapping: ppnet.PortMappingSnapshot{
			Enabled:        true,
			Mode:           ppnet.PortMappingModeAuto,
			Protocol:       ppnet.PortMappingProtocolUPnP,
			State:          ppnet.PortMappingStateActive,
			ExternalIP:     netip.MustParseAddr("203.0.113.7"),
			RenewalsTotal:  7,
			FailuresTotal:  2,
			AttemptCount:   9,
			LastSuccessAt:  now,
			UpdatedAt:      now,
			CGNATSuspected: false,
			Mappings: []ppnet.PortMapping{{
				Target: ppnet.PortMappingTarget{
					Plane: ppnet.MappingPlaneLibp2p, Transport: ppnet.MappingTransportTCP,
					InternalPort: 4001, Description: ppnet.PortMappingDescription,
				},
				Protocol:       ppnet.PortMappingProtocolUPnP,
				ExternalPort:   4001,
				ExternalIP:     netip.MustParseAddr("203.0.113.7"),
				State:          ppnet.PortMappingEntryActive,
				LeaseExpiresAt: now.Add(time.Hour),
				RenewedAt:      now,
				UpdatedAt:      now,
				Attempts:       1,
			}},
		},
	}
	snap, err := NewCollector(CollectorConfig{Network: fakeNetworkTelemetry{nat: nat}}).Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.InternetReachability != pbv1.InternetReachability_INTERNET_REACHABILITY_MAPPED_UNVERIFIED {
		t.Fatalf("snapshot internet reachability = %s", snap.InternetReachability)
	}
	if snap.InternetReachable {
		t.Fatalf("snapshot internet_reachable = true from mapping-only evidence")
	}
	proto := snap.ToProto()
	if proto.GetInternetReachability() != pbv1.InternetReachability_INTERNET_REACHABILITY_MAPPED_UNVERIFIED {
		t.Fatalf("proto internet_reachability = %s", proto.GetInternetReachability())
	}
	if proto.GetInternetReachable() {
		t.Fatalf("proto internet_reachable = true from mapping-only evidence")
	}
	pm := proto.GetPortMapping()
	if pm == nil || !pm.GetEnabled() || pm.GetMode() != pbv1.PortMappingMode_PORT_MAPPING_MODE_AUTO {
		t.Fatalf("proto port_mapping = %+v", pm)
	}
	if pm.GetProtocol() != pbv1.PortMappingProtocol_PORT_MAPPING_PROTOCOL_UPNP || pm.GetState() != pbv1.PortMappingState_PORT_MAPPING_STATE_ACTIVE {
		t.Fatalf("proto port_mapping protocol/state = (%s,%s)", pm.GetProtocol(), pm.GetState())
	}
	if pm.GetExternalIp() != "203.0.113.7" || len(pm.GetMappings()) != 1 {
		t.Fatalf("proto port_mapping external/mappings = (%q,%d)", pm.GetExternalIp(), len(pm.GetMappings()))
	}
	entry := pm.GetMappings()[0]
	if entry.GetPurpose() != "libp2p" || entry.GetTransport() != "tcp" || entry.GetInternalPort() != 4001 {
		t.Fatalf("proto mapping entry = %+v", entry)
	}
	if pm.GetRenewalsTotal() != 7 || pm.GetFailuresTotal() != 2 || pm.GetAttemptCount() != 9 {
		t.Fatalf("proto mapping counters = (%d,%d,%d)", pm.GetRenewalsTotal(), pm.GetFailuresTotal(), pm.GetAttemptCount())
	}
	// Existing fields 1-17 remain intact.
	if len(proto.GetActiveRelayAddrs()) != 1 || proto.GetNatReachability() != pbv1.NATReachability_NAT_REACHABILITY_RELAYED {
		t.Fatalf("existing diagnostics fields changed: %+v", proto)
	}
}

func TestM16MetricsPortMapping(t *testing.T) {
	now := time.Now()
	snap := &DiagnosticsSnapshot{
		InternetReachability: pbv1.InternetReachability_INTERNET_REACHABILITY_REACHABLE_DIRECT,
		InternetReachable:    true,
		PortMapping: &pbv1.PortMappingStatus{
			Enabled:       true,
			State:         pbv1.PortMappingState_PORT_MAPPING_STATE_ACTIVE,
			FailuresTotal: 3,
			RenewalsTotal: 5,
			UpdatedAt:     now.Unix(),
			Mappings: []*pbv1.PortMappingInfo{{
				State: pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_ACTIVE,
			}},
		},
	}
	text := RenderNodeMetrics(snap)
	for _, want := range []string{
		"peerpolis_port_mapping_state{state=\"active\"} 1",
		"peerpolis_port_mapping_active_mappings 1",
		"peerpolis_port_mapping_failures_total 3",
		"peerpolis_internet_reachable 1",
		"peerpolis_internet_reachability{verdict=\"reachable_direct\"} 1",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("metrics missing %q\n%s", want, text)
		}
	}
}
