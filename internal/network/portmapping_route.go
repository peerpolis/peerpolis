package network

import (
	"context"
	"fmt"
	"net"
	"net/netip"

	"github.com/libp2p/go-netroute"
)

// netrouteResolver resolves the IPv4 default route with go-netroute.
type netrouteResolver struct{}

// NewNetrouteResolver returns the production RouteResolver backed by go-netroute.
func NewNetrouteResolver() RouteResolver {
	return netrouteResolver{}
}

// DefaultRoute returns the IPv4 default gateway and preferred source address.
func (netrouteResolver) DefaultRoute(_ context.Context) (gateway netip.Addr, source netip.Addr, err error) {
	router, err := netroute.New()
	if err != nil {
		return netip.Addr{}, netip.Addr{}, fmt.Errorf("default route: open resolver: %w", err)
	}
	_, gw, src, err := router.Route(net.IPv4zero)
	if err != nil {
		return netip.Addr{}, netip.Addr{}, fmt.Errorf("default route: %w", err)
	}
	gateway = ipToAddr(gw)
	source = ipToAddr(src)
	if !gateway.IsValid() || gateway.IsUnspecified() {
		return netip.Addr{}, netip.Addr{}, fmt.Errorf("default route: no IPv4 gateway")
	}
	return gateway, source, nil
}

func ipToAddr(ip net.IP) netip.Addr {
	if ip == nil {
		return netip.Addr{}
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return netip.Addr{}
	}
	return addr.Unmap()
}

// resolveInternalIP returns the concrete internal address for a target: the
// target's own concrete address when set, else the default-route source.
func resolveInternalIP(target PortMappingTarget, routeSource netip.Addr) (netip.Addr, error) {
	if target.InternalIP.IsValid() && !target.InternalIP.IsUnspecified() {
		return target.InternalIP, nil
	}
	if routeSource.IsValid() && !routeSource.IsUnspecified() && !routeSource.IsLoopback() {
		return routeSource, nil
	}
	return netip.Addr{}, fmt.Errorf("no routable IPv4 source address for %s/%d", target.Transport, target.InternalPort)
}
