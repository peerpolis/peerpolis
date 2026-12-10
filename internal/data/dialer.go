package data

import (
	"context"
	"net"
	"net/netip"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// dialContextFunc adapts a function to anacrolix/torrent's dialer.WithContext
// interface, which is what torrent.NetworkDialer expects.
type dialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

func (f dialContextFunc) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return f(ctx, network, addr)
}

// dialPublicPeer dials one public-swarm peer through the proxy and paces the
// connection with the composed per-peer / per-plane / global limits.
//
// There is deliberately no direct branch: when the proxy is enabled and the kill
// switch is engaged, DialContext returns ErrProxyUnavailable and no socket to the
// peer is created.
func (e *SwarmEngine) dialPublicPeer(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := e.proxy.DialContext(ctx, network, addr)
	if err != nil {
		if e.netCounters != nil {
			e.netCounters.FilteredOutbound.Add(1)
		}
		return nil, err
	}
	if e.networkLimits == nil {
		return conn, nil
	}
	pacer := e.networkLimits.NewConnPacer(ppnet.ClassPeer, ppnet.PlanePublic)
	return pacer.Wrap(conn), nil
}

// allowInboundPeer applies the Core M33 inbound gate to a just-accepted public
// BitTorrent connection: the kill switch first, then the CIDR filter.
func (e *SwarmEngine) allowInboundPeer(ip netip.Addr) bool {
	if e == nil {
		return true
	}
	if e.proxy != nil && e.proxy.Engaged() {
		if e.netCounters != nil {
			e.netCounters.KillSwitchBlocks.Add(1)
		}
		return false
	}
	if e.ipFilter != nil && e.ipFilter.Active() && !e.ipFilter.Allowed(ip) {
		if e.netCounters != nil {
			e.netCounters.FilteredInbound.Add(1)
		}
		return false
	}
	return true
}

// wrapInboundPeer paces one accepted public connection.
func (e *SwarmEngine) wrapInboundPeer(conn net.Conn) net.Conn {
	if e == nil || e.networkLimits == nil || conn == nil {
		return conn
	}
	return e.networkLimits.NewConnPacer(ppnet.ClassPeer, ppnet.PlanePublic).Wrap(conn)
}

// EgressAllowed reports whether the daemon may start network work on a plane.
// It is the single guard used by every swarm-open entry point so the kill switch
// fails closed for new work as well as for individual dials.
func (e *SwarmEngine) EgressAllowed() error {
	if e == nil || e.proxy == nil || !e.proxy.Enabled() {
		return nil
	}
	if e.proxy.Engaged() {
		if e.netCounters != nil {
			e.netCounters.KillSwitchBlocks.Add(1)
		}
		return ppnet.ErrProxyUnavailable
	}
	return nil
}
