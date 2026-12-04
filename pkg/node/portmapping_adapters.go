package node

import (
	"context"
	"net/netip"

	ma "github.com/multiformats/go-multiaddr"
	"github.com/peerpolis/peerpolis/internal/control"
	"github.com/peerpolis/peerpolis/internal/data"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// portMappingTargetSource adapts live daemon listeners to the port-mapping
// supervisor. It only ever sees libp2p listeners and the public BitTorrent TCP
// endpoint; it never references the private SwarmAuthToken transport, gRPC,
// HTTP streaming, or metrics listeners.
type portMappingTargetSource struct {
	listenAddrs     func() []ma.Multiaddr
	publicBTAddr    func() (netip.AddrPort, bool)
	publicBTEnabled bool
}

// newPortMappingTargetSource wires the production listener sources.
func newPortMappingTargetSource(host *control.Host, swarm *data.SwarmEngine, publicBTEnabled bool) ppnet.TargetSource {
	return newPortMappingTargetSourceFromFuncs(
		func() []ma.Multiaddr {
			if host == nil || host.Raw() == nil {
				return nil
			}
			return host.Raw().Network().ListenAddresses()
		},
		func() (netip.AddrPort, bool) {
			if swarm == nil {
				return netip.AddrPort{}, false
			}
			return swarm.PublicTCPAddr()
		},
		publicBTEnabled,
	)
}

// newPortMappingTargetSourceFromFuncs is the unit-testable constructor.
func newPortMappingTargetSourceFromFuncs(listenAddrs func() []ma.Multiaddr, publicBTAddr func() (netip.AddrPort, bool), publicBTEnabled bool) ppnet.TargetSource {
	if listenAddrs == nil {
		listenAddrs = func() []ma.Multiaddr { return nil }
	}
	if publicBTAddr == nil {
		publicBTAddr = func() (netip.AddrPort, bool) { return netip.AddrPort{}, false }
	}
	return &portMappingTargetSource{
		listenAddrs:     listenAddrs,
		publicBTAddr:    publicBTAddr,
		publicBTEnabled: publicBTEnabled,
	}
}

// Targets returns the current deterministic mapping target list.
func (s *portMappingTargetSource) Targets(ctx context.Context) ([]ppnet.PortMappingTarget, error) {
	if s == nil {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var btAddrs []netip.AddrPort
	if addr, ok := s.publicBTAddr(); ok {
		btAddrs = append(btAddrs, addr)
	}
	targets, _ := ppnet.SelectTargets(s.listenAddrs(), btAddrs, s.publicBTEnabled)
	return targets, nil
}
