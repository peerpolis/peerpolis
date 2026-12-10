package network

import (
	"context"
	"errors"
	"net"
	"strings"

	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/transport"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	"github.com/libp2p/go-libp2p/p2p/transport/tcpreuse"
	ma "github.com/multiformats/go-multiaddr"
)

// ErrProxyTransportDisabled indicates a proxied transport was built without an
// active proxy. It is a programming error, never a runtime fallback path.
var ErrProxyTransportDisabled = errors.New("network: proxy transport requires an enabled proxy")

// ProxyTransportDialer returns the exclusive tcp.DialerForAddr option that
// forces every libp2p TCP dial through the proxy.
//
// go-libp2p documents WithDialerForAddr as "the ONLY dialer used"
// (go-libp2p@v0.52.0/p2p/transport/tcp/tcp.go:121-127), which is what makes the
// control plane fail closed: when the proxy is down and the kill switch is
// engaged, the dialer returns ErrProxyUnavailable and no socket is created.
func ProxyTransportDialer(p *Proxy) (tcp.DialerForAddr, error) {
	if p == nil || !p.Enabled() {
		return nil, ErrProxyTransportDisabled
	}
	return func(raddr ma.Multiaddr) (tcp.ContextDialer, error) {
		if raddr == nil {
			return nil, ErrProxyTargetUnsupported
		}
		return proxyContextDialer{proxy: p}, nil
	}, nil
}

// ProxyTransportOption is the ready-to-use tcp.Option for a proxied host.
func ProxyTransportOption(p *Proxy) (tcp.Option, error) {
	dialer, err := ProxyTransportDialer(p)
	if err != nil {
		return nil, err
	}
	return tcp.WithDialerForAddr(dialer), nil
}

// proxyContextDialer adapts *Proxy to libp2p's ContextDialer interface.
type proxyContextDialer struct {
	proxy *Proxy
}

func (d proxyContextDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return d.proxy.DialContext(ctx, network, address)
}

// ProxiedTCPTransport builds a plain go-libp2p TCP transport whose only dialer is
// the proxy. It is the no-governor variant used when the control plane is built
// without bandwidth wrapping.
func ProxiedTCPTransport(p *Proxy) (func(transport.Upgrader, libp2pnet.ResourceManager, *tcpreuse.ConnMgr) (transport.Transport, error), error) {
	opt, err := ProxyTransportOption(p)
	if err != nil {
		return nil, err
	}
	return func(upgrader transport.Upgrader, rcmgr libp2pnet.ResourceManager, sharedTCP *tcpreuse.ConnMgr) (transport.Transport, error) {
		return tcp.NewTCPTransport(upgrader, rcmgr, sharedTCP, opt)
	}, nil
}

// WrapProxiedTCPTransport is the rate-limited, proxy-dialed TCP transport used
// when a BandwidthGovernor is present.
func (g *BandwidthGovernor) WrapProxiedTCPTransport(p *Proxy) (func(transport.Upgrader, libp2pnet.ResourceManager, *tcpreuse.ConnMgr) (transport.Transport, error), error) {
	opt, err := ProxyTransportOption(p)
	if err != nil {
		return nil, err
	}
	return func(upgrader transport.Upgrader, rcmgr libp2pnet.ResourceManager, sharedTCP *tcpreuse.ConnMgr) (transport.Transport, error) {
		return g.WrapTCPTransport(upgrader, rcmgr, sharedTCP, opt)
	}, nil
}

// ProxyCompatibleListenAddrs drops every UDP/QUIC listener when a proxy is
// active: UDP cannot traverse the tunnel, so advertising one would invite direct
// traffic the proxy cannot carry.
func ProxyCompatibleListenAddrs(addrs []string) []string {
	out := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		lower := strings.ToLower(addr)
		if strings.Contains(lower, "/udp/") || strings.Contains(lower, "quic") {
			continue
		}
		out = append(out, addr)
	}
	return out
}
