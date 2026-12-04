package network_test

import (
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func activeSnapshot(port uint16) ppnet.PortMappingSnapshot {
	now := time.Now()
	return ppnet.PortMappingSnapshot{
		Enabled:   true,
		Mode:      ppnet.PortMappingModeAuto,
		State:     ppnet.PortMappingStateActive,
		UpdatedAt: now,
		Mappings: []ppnet.PortMapping{{
			Target:         ppnet.PortMappingTarget{Plane: ppnet.MappingPlaneLibp2p, Transport: ppnet.MappingTransportTCP, InternalPort: port},
			Protocol:       ppnet.PortMappingProtocolUPnP,
			ExternalPort:   port,
			State:          ppnet.PortMappingEntryActive,
			LeaseExpiresAt: now.Add(time.Hour),
		}},
	}
}

func TestPortMappingModeResolution(t *testing.T) {
	cases := []struct {
		raw      string
		natOff   bool
		force    ppnet.ReachabilityMode
		wantMode ppnet.PortMappingMode
		wantRea  ppnet.DisabledReason
		wantErr  bool
	}{
		{"", false, ppnet.ReachabilityAuto, ppnet.PortMappingModeAuto, "", false},
		{"AUTO", false, ppnet.ReachabilityAuto, ppnet.PortMappingModeAuto, "", false},
		{" upnp ", false, ppnet.ReachabilityAuto, ppnet.PortMappingModeUPnP, "", false},
		{"natpmp", false, ppnet.ReachabilityAuto, ppnet.PortMappingModeNATPMP, "", false},
		{"off", false, ppnet.ReachabilityAuto, ppnet.PortMappingModeOff, ppnet.PortMappingDisabledOff, false},
		{"auto", true, ppnet.ReachabilityAuto, ppnet.PortMappingModeAuto, ppnet.PortMappingDisabledNATDisabled, false},
		{"auto", false, ppnet.ReachabilityPrivate, ppnet.PortMappingModeAuto, ppnet.PortMappingDisabledForcedPrivate, false},
		{"off", true, ppnet.ReachabilityPrivate, ppnet.PortMappingModeOff, ppnet.PortMappingDisabledForcedPrivate, false},
		{"bogus", false, ppnet.ReachabilityAuto, "", "", true},
	}
	for _, tc := range cases {
		mode, reason, err := ppnet.ResolvePortMappingMode(tc.raw, tc.natOff, tc.force)
		if tc.wantErr {
			if err == nil || !strings.Contains(err.Error(), "port_mapping") {
				t.Fatalf("ResolvePortMappingMode(%q) error = %v, want port_mapping validation error", tc.raw, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("ResolvePortMappingMode(%q): %v", tc.raw, err)
		}
		if mode != tc.wantMode || reason != tc.wantRea {
			t.Fatalf("ResolvePortMappingMode(%q) = (%s,%s), want (%s,%s)", tc.raw, mode, reason, tc.wantMode, tc.wantRea)
		}
	}
}

func TestM16ReachabilityVerdictTable(t *testing.T) {
	active := activeSnapshot(4001)
	permanent := activeSnapshot(4001)
	permanent.Mappings[0].LeaseExpiresAt = time.Time{}
	cgnat := activeSnapshot(4001)
	cgnat.CGNATSuspected = true

	cases := []struct {
		name      string
		nat       pbv1.NATReachability
		force     ppnet.ReachabilityMode
		relay     int
		snapshot  ppnet.PortMappingSnapshot
		verdict   ppnet.InternetReachability
		reachable bool
		forced    bool
	}{
		{"forced-private-no-relay", pbv1.NATReachability_NAT_REACHABILITY_PRIVATE, ppnet.ReachabilityPrivate, 0, active, ppnet.InternetReachabilityUnknown, false, true},
		{"forced-private-relayed", pbv1.NATReachability_NAT_REACHABILITY_PRIVATE, ppnet.ReachabilityPrivate, 2, active, ppnet.InternetReachabilityRelayedOnly, false, true},
		{"forced-public", pbv1.NATReachability_NAT_REACHABILITY_PUBLIC, ppnet.ReachabilityPublic, 0, active, ppnet.InternetReachabilityReachableDirect, true, true},
		{"autonat-public", pbv1.NATReachability_NAT_REACHABILITY_PUBLIC, ppnet.ReachabilityAuto, 0, active, ppnet.InternetReachabilityReachableDirect, true, false},
		{"cgnat-with-mapping", pbv1.NATReachability_NAT_REACHABILITY_PRIVATE, ppnet.ReachabilityAuto, 0, cgnat, ppnet.InternetReachabilityCGNATSuspected, false, false},
		{"relayed", pbv1.NATReachability_NAT_REACHABILITY_RELAYED, ppnet.ReachabilityAuto, 1, active, ppnet.InternetReachabilityRelayedOnly, false, false},
		{"mapped-only", pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN, ppnet.ReachabilityAuto, 0, active, ppnet.InternetReachabilityMappedUnverified, false, false},
		{"permanent-mapped-only", pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN, ppnet.ReachabilityAuto, 0, permanent, ppnet.InternetReachabilityMappedUnverified, false, false},
		{"nothing", pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN, ppnet.ReachabilityAuto, 0, ppnet.PortMappingSnapshot{}, ppnet.InternetReachabilityUnknown, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verdict, reachable, forced := ppnet.DeriveReachability(tc.nat, tc.force, tc.relay, tc.snapshot)
			if verdict != tc.verdict || reachable != tc.reachable || forced != tc.forced {
				t.Fatalf("DeriveReachability = (%s,%t,%t), want (%s,%t,%t)",
					verdict, reachable, forced, tc.verdict, tc.reachable, tc.forced)
			}
			if reachable && verdict != ppnet.InternetReachabilityReachableDirect {
				t.Fatalf("internet_reachable=true with verdict %s", verdict)
			}
		})
	}
}

func TestPortMappingClassifyExternalIP(t *testing.T) {
	cases := []struct {
		ip     string
		global bool
		cgnat  bool
	}{
		{"203.0.113.7", true, false},
		{"192.168.1.5", false, true},
		{"10.0.0.1", false, true},
		{"172.16.0.1", false, true},
		{"100.64.0.1", false, true},
		{"100.127.255.254", false, true},
		{"127.0.0.1", false, false},
		{"169.254.1.1", false, false},
		{"0.0.0.0", false, false},
		{"not-an-ip", false, false},
	}
	for _, tc := range cases {
		addr, err := netip.ParseAddr(tc.ip)
		if tc.ip == "not-an-ip" {
			addr = netip.Addr{}
		} else if err != nil {
			t.Fatalf("parse %s: %v", tc.ip, err)
		}
		global, cgnat := ppnet.ClassifyExternalIP(addr)
		if global != tc.global || cgnat != tc.cgnat {
			t.Fatalf("ClassifyExternalIP(%s) = (%t,%t), want (%t,%t)", tc.ip, global, cgnat, tc.global, tc.cgnat)
		}
	}
}

func TestPortMappingErrorSanitization(t *testing.T) {
	raw := "SOAP fault http://user:secret@192.0.2.1:5000/control\u0000\x07 bad\tline\n" + strings.Repeat("x", 500)
	clean := ppnet.SanitizeErrorText(raw)
	if len(clean) > 200 {
		t.Fatalf("sanitized error length = %d, want <=200", len(clean))
	}
	for _, leaked := range []string{"http://", "user:secret", "\x00", "\x07", "\t", "\n"} {
		if strings.Contains(clean, leaked) {
			t.Fatalf("sanitized error still contains %q: %q", leaked, clean)
		}
	}
}

func TestPortMappingErrorCategory(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{ppnet.ErrNoGateway, "no_gateway"},
		{ppnet.ErrAuthRequired, "auth_required"},
		{ppnet.ErrPortConflict, "port_conflict"},
		{ppnet.ErrGatewayUnreachable, "gateway_unreachable"},
		{ppnet.ErrUnsupported, "unsupported"},
		{ppnet.ErrOwnershipUnsupported, "unsupported"},
		{ppnet.ErrPermanentLeaseRequired, "gateway_rejected"},
		{errors.New("Non-zero result code 2 (Not Authorized/Refused)"), "auth_required"},
		{errors.New("Non-zero result code 5 (Unsupported opcode)"), "unsupported"},
		{errors.New("dial tcp 192.0.2.1: connect: connection refused"), "gateway_unreachable"},
		{errors.New("something odd"), "gateway_error"},
	}
	for _, tc := range cases {
		if got := ppnet.ErrorCategory(tc.err); got != tc.want {
			t.Fatalf("ErrorCategory(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
