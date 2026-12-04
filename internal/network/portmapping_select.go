package network

import (
	"encoding/binary"
	"net/netip"
	"sort"

	ma "github.com/multiformats/go-multiaddr"
)

// SelectTargets derives the deterministic list of map-worthy targets from the
// daemon's live listeners. Only IPv4 TCP/UDP libp2p listeners and the public
// BitTorrent TCP listener qualify; loopback, IPv6, and unknown transports are
// skipped. Private/isolated transports never reach this function.
func SelectTargets(libp2pAddrs []ma.Multiaddr, btAddrs []netip.AddrPort, btEnabled bool) ([]PortMappingTarget, []TargetSkip) {
	var targets []PortMappingTarget
	var skipped []TargetSkip

	seen := make(map[string]int) // key: transport+port -> index in targets
	add := func(t PortMappingTarget) {
		key := string(t.Transport) + "/" + itoa16(t.InternalPort)
		if idx, ok := seen[key]; ok {
			// Prefer a concrete internal IP over a wildcard and libp2p over BT.
			existing := &targets[idx]
			if (!existing.InternalIP.IsValid() || existing.InternalIP.IsUnspecified()) && t.InternalIP.IsValid() && !t.InternalIP.IsUnspecified() {
				existing.InternalIP = t.InternalIP
			}
			if existing.Plane == MappingPlanePublicBT && t.Plane == MappingPlaneLibp2p {
				existing.Plane = t.Plane
			}
			return
		}
		seen[key] = len(targets)
		targets = append(targets, t)
	}

	for _, addr := range libp2pAddrs {
		if addr == nil {
			continue
		}
		t, skip, ok := selectLibp2pTarget(addr)
		if !ok {
			if skip != nil {
				skipped = append(skipped, *skip)
			}
			continue
		}
		add(t)
	}

	for _, bt := range btAddrs {
		t, skip, ok := selectPublicBTTarget(bt, btEnabled)
		if !ok {
			if skip != nil {
				skipped = append(skipped, *skip)
			}
			continue
		}
		add(t)
	}

	sort.SliceStable(targets, func(i, j int) bool {
		if targets[i].Plane != targets[j].Plane {
			return targets[i].Plane == MappingPlaneLibp2p
		}
		if targets[i].Transport != targets[j].Transport {
			return targets[i].Transport == MappingTransportTCP
		}
		return targets[i].InternalPort < targets[j].InternalPort
	})
	sort.SliceStable(skipped, func(i, j int) bool {
		if skipped[i].Plane != skipped[j].Plane {
			return skipped[i].Plane == MappingPlaneLibp2p
		}
		if skipped[i].Transport != skipped[j].Transport {
			return skipped[i].Transport < skipped[j].Transport
		}
		return skipped[i].Port < skipped[j].Port
	})
	return targets, skipped
}

func selectLibp2pTarget(addr ma.Multiaddr) (PortMappingTarget, *TargetSkip, bool) {
	if len(addr) == 0 {
		return PortMappingTarget{}, nil, false
	}
	var (
		ip        netip.Addr
		port      uint16
		transport MappingTransport
		isUDP     bool
		quic      bool
	)
	for _, comp := range addr {
		switch comp.Protocol().Code {
		case ma.P_IP4:
			if a, ok := netip.AddrFromSlice(comp.RawValue()); ok {
				ip = a
			}
		case ma.P_IP6:
			if a, ok := netip.AddrFromSlice(comp.RawValue()); ok {
				ip = a.Unmap()
			}
		case ma.P_TCP:
			if len(comp.RawValue()) == 2 {
				port = binary.BigEndian.Uint16(comp.RawValue())
			}
			transport = MappingTransportTCP
		case ma.P_UDP:
			if len(comp.RawValue()) == 2 {
				port = binary.BigEndian.Uint16(comp.RawValue())
			}
			transport = MappingTransportUDP
			isUDP = true
		case ma.P_QUIC, ma.P_QUIC_V1:
			quic = true
		}
	}
	skip := func(reason string) (PortMappingTarget, *TargetSkip, bool) {
		return PortMappingTarget{}, &TargetSkip{Plane: MappingPlaneLibp2p, Transport: transport, Port: port, Reason: reason}, false
	}
	if !ip.IsValid() {
		return PortMappingTarget{}, nil, false // relays/other non-ip listeners
	}
	if ip.Is6() {
		return skip("ipv6_not_supported")
	}
	if ip.IsLoopback() {
		return skip("loopback")
	}
	if port == 0 {
		return skip("unbound_port")
	}
	if transport == "" {
		return skip("unsupported_transport")
	}
	if isUDP && !quic {
		return skip("unsupported_transport")
	}
	target := PortMappingTarget{
		Plane:        MappingPlaneLibp2p,
		Transport:    transport,
		InternalPort: port,
		Description:  PortMappingDescription,
	}
	if !ip.IsUnspecified() {
		target.InternalIP = ip
	}
	return target, nil, true
}

func selectPublicBTTarget(addr netip.AddrPort, enabled bool) (PortMappingTarget, *TargetSkip, bool) {
	skip := func(reason string) (PortMappingTarget, *TargetSkip, bool) {
		port := uint16(0)
		if addr.IsValid() {
			port = addr.Port()
		}
		return PortMappingTarget{}, &TargetSkip{Plane: MappingPlanePublicBT, Transport: MappingTransportTCP, Port: port, Reason: reason}, false
	}
	if !enabled {
		return skip("public_bt_disabled")
	}
	if !addr.IsValid() || addr.Port() == 0 {
		return skip("unbound_port")
	}
	ip := addr.Addr().Unmap()
	switch {
	case ip.Is4() && ip.IsLoopback():
		return skip("loopback")
	case ip.Is4() && ip.IsUnspecified():
		// wildcard IPv4
	case ip.Is4():
		// concrete IPv4
	case ip.Is6() && ip.IsLoopback():
		return skip("loopback")
	case ip.Is6() && ip.IsUnspecified():
		// dual-stack wildcard socket; map the numeric port
	case ip.Is6():
		return skip("ipv6_not_supported")
	default:
		return skip("invalid_address")
	}
	target := PortMappingTarget{
		Plane:        MappingPlanePublicBT,
		Transport:    MappingTransportTCP,
		InternalPort: addr.Port(),
		Description:  PortMappingDescription,
	}
	if ip.Is4() && !ip.IsUnspecified() {
		target.InternalIP = ip
	}
	return target, nil, true
}

func itoa16(v uint16) string {
	const digits = "0123456789"
	if v == 0 {
		return "0"
	}
	var buf [5]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = digits[v%10]
		v /= 10
	}
	return string(buf[i:])
}
