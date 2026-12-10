package network

import (
	"log/slog"
	"net"
	"net/netip"
	"sync/atomic"

	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/control"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// Counters aggregates the M33 network-control counters shared by the libp2p
// gater and the BitTorrent connection seams.
type Counters struct {
	FilteredInbound  atomic.Uint64
	FilteredOutbound atomic.Uint64
	KillSwitchBlocks atomic.Uint64
}

// FilteredInboundTotal reports connections refused because of the IP filter.
func (c *Counters) FilteredInboundTotal() uint64 {
	if c == nil {
		return 0
	}
	return c.FilteredInbound.Load()
}

// FilteredOutboundTotal reports dials refused because of the IP filter or an
// unsupported proxy target.
func (c *Counters) FilteredOutboundTotal() uint64 {
	if c == nil {
		return 0
	}
	return c.FilteredOutbound.Load()
}

// KillSwitchBlocksTotal reports dials and accepts refused by the kill switch.
func (c *Counters) KillSwitchBlocksTotal() uint64 {
	if c == nil {
		return 0
	}
	return c.KillSwitchBlocks.Load()
}

// GuardedGater applies the M33 IP filter and kill switch to the libp2p control
// plane and delegates everything else to an optional inner gater, so an
// embedder-supplied policy is preserved.
type GuardedGater struct {
	inner    connmgr.ConnectionGater
	filter   *Filter
	proxy    *Proxy
	counters *Counters
	logger   *slog.Logger
}

// NewGuardedGater builds the gater. filter and proxy may be nil.
func NewGuardedGater(inner connmgr.ConnectionGater, filter *Filter, proxy *Proxy, counters *Counters, logger *slog.Logger) *GuardedGater {
	if logger == nil {
		logger = slog.Default()
	}
	return &GuardedGater{inner: inner, filter: filter, proxy: proxy, counters: counters, logger: logger}
}

// InterceptPeerDial is consulted before dialing a peer at all.
func (g *GuardedGater) InterceptPeerDial(p peer.ID) bool {
	if g == nil {
		return true
	}
	if g.proxy != nil && g.proxy.Engaged() {
		if g.counters != nil {
			g.counters.KillSwitchBlocks.Add(1)
		}
		g.logger.Debug("libp2p dial blocked by kill switch", "peer_id", p.String())
		return false
	}
	if g.inner != nil && !g.inner.InterceptPeerDial(p) {
		return false
	}
	return true
}

// InterceptAddrDial applies the kill switch and the IP filter to one address.
func (g *GuardedGater) InterceptAddrDial(p peer.ID, addr ma.Multiaddr) bool {
	if g == nil {
		return true
	}
	if g.proxy != nil && g.proxy.Engaged() {
		if g.counters != nil {
			g.counters.KillSwitchBlocks.Add(1)
		}
		return false
	}
	if g.filter != nil && g.filter.Active() {
		if ip, ok := multiaddrIP(addr); ok && !g.filter.Allowed(ip) {
			if g.counters != nil {
				g.counters.FilteredOutbound.Add(1)
			}
			g.logger.Debug("libp2p dial blocked by ip filter",
				"peer_id", p.String(), "error_category", "ip_filter")
			return false
		}
	}
	if g.inner != nil && !g.inner.InterceptAddrDial(p, addr) {
		return false
	}
	return true
}

// InterceptAccept refuses an inbound control-plane connection immediately when
// the kill switch is engaged or the remote address is filtered.
func (g *GuardedGater) InterceptAccept(cm libp2pnet.ConnMultiaddrs) bool {
	if g == nil || cm == nil {
		return true
	}
	if g.proxy != nil && g.proxy.Engaged() {
		if g.counters != nil {
			g.counters.KillSwitchBlocks.Add(1)
		}
		return false
	}
	if g.filter != nil && g.filter.Active() {
		if ip, ok := multiaddrIP(cm.RemoteMultiaddr()); ok && !g.filter.Allowed(ip) {
			if g.counters != nil {
				g.counters.FilteredInbound.Add(1)
			}
			return false
		}
	}
	if g.inner != nil && !g.inner.InterceptAccept(cm) {
		return false
	}
	return true
}

// InterceptSecured keeps the decision made at accept/dial time.
func (g *GuardedGater) InterceptSecured(dir libp2pnet.Direction, p peer.ID, cm libp2pnet.ConnMultiaddrs) bool {
	if g == nil {
		return true
	}
	if g.inner != nil && !g.inner.InterceptSecured(dir, p, cm) {
		return false
	}
	return true
}

// InterceptUpgraded keeps the decision made at accept/dial time.
func (g *GuardedGater) InterceptUpgraded(c libp2pnet.Conn) (bool, control.DisconnectReason) {
	if g == nil {
		return true, 0
	}
	if g.inner != nil {
		return g.inner.InterceptUpgraded(c)
	}
	return true, 0
}

// multiaddrIP extracts the IP from a /ip4/.../tcp/... or /ip6/... multiaddr.
func multiaddrIP(addr ma.Multiaddr) (netip.Addr, bool) {
	if addr == nil {
		return netip.Addr{}, false
	}
	netAddr, err := manet.ToNetAddr(addr)
	if err != nil {
		return netAddrAddr(netAddr)
	}
	return netAddrAddr(netAddr)
}

// netAddrAddr normalizes a net.Addr to a netip.Addr.
func netAddrAddr(netAddr addrLike) (netip.Addr, bool) {
	switch typed := netAddr.(type) {
	case *net.TCPAddr:
		return normalizeIP(typed.IP)
	case *net.UDPAddr:
		return normalizeIP(typed.IP)
	case *net.IPAddr:
		return normalizeIP(typed.IP)
	}
	if netAddr == nil {
		return netip.Addr{}, false
	}
	host, _, splitErr := net.SplitHostPort(netAddr.String())
	if splitErr != nil {
		host = netAddr.String()
	}
	parsed, parseErr := netip.ParseAddr(host)
	if parseErr != nil {
		return netip.Addr{}, false
	}
	if parsed.Is4In6() {
		parsed = parsed.Unmap()
	}
	return parsed, true
}

// addrLike mirrors net.Addr without importing net twice in the type switch.
type addrLike interface {
	Network() string
	String() string
}

func normalizeIP(ip net.IP) (netip.Addr, bool) {
	if ip == nil {
		return netip.Addr{}, false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return netip.Addr{}, false
	}
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	return addr, true
}

var _ connmgr.ConnectionGater = (*GuardedGater)(nil)
