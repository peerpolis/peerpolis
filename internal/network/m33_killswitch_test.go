package network

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

// TestM33KillSwitchNeverFallsBackToDirect proves the fail-closed contract on
// every plane surface the network package owns: the BitTorrent-style dialer, the
// libp2p gater's dial and accept decisions, and the transport/listen set.
func TestM33KillSwitchNeverFallsBackToDirect(t *testing.T) {
	// A proxy address with nothing listening: every probe and dial fails.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("m33 reserve dead addr: %v", err)
	}
	deadAddr := dead.Addr().String()
	_ = dead.Close()

	// peerDials counts only peer-directed dials; reaching the proxy itself (at
	// whatever address it currently has) is the one legitimate direct dial.
	var peerDials atomic.Int32
	var proxyAddr atomic.Value
	proxyAddr.Store(deadAddr)
	direct := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if current, _ := proxyAddr.Load().(string); addr != current {
			peerDials.Add(1)
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	proxy, err := NewProxy(ProxyConfig{
		Enabled:          true,
		URL:              "socks5://" + deadAddr,
		KillSwitch:       true,
		FailureThreshold: 1,
		HealthTimeout:    200 * time.Millisecond,
		DirectDial:       direct,
		Logger:           slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("m33 new dead proxy: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Startup ordering: the first bounded probe fails, so no plane may dial.
	if err := proxy.ProbeOnce(ctx); err == nil {
		t.Fatal("m33 dead proxy probe should fail")
	}
	if !proxy.Engaged() {
		t.Fatal("m33 kill switch should engage after the startup probe fails")
	}

	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()
	if _, err := proxy.DialContext(ctx, "tcp", echoAddr); !errors.Is(err, ErrProxyUnavailable) {
		t.Fatalf("m33 dial under the kill switch = %v, want ErrProxyUnavailable", err)
	}

	counters := &Counters{}
	filter, err := NewFilter(FilterOff, nil, "test", nil)
	if err != nil {
		t.Fatalf("m33 filter: %v", err)
	}
	gater := NewGuardedGater(nil, filter, proxy, counters, slog.New(slog.DiscardHandler))
	peerID := peer.ID("m33-test-peer")
	if gater.InterceptPeerDial(peerID) {
		t.Fatal("m33 libp2p InterceptPeerDial must deny while the kill switch is engaged")
	}
	addr := ma.StringCast("/ip4/203.0.113.9/tcp/6881")
	if gater.InterceptAddrDial(peerID, addr) {
		t.Fatal("m33 libp2p InterceptAddrDial must deny while the kill switch is engaged")
	}
	if gater.InterceptAccept(testConnMultiaddrs{remote: ma.StringCast("/ip4/203.0.113.10/tcp/4000")}) {
		t.Fatal("m33 libp2p InterceptAccept must deny while the kill switch is engaged")
	}
	if peerDials.Load() != 0 {
		t.Fatalf("m33 direct dialer invoked %d times, want 0", peerDials.Load())
	}
	if got := counters.KillSwitchBlocksTotal(); got < 3 {
		t.Fatalf("m33 kill switch counter = %d, want >= 3", got)
	}

	// Recovery: a healthy proxy behind the same handle releases the gate.
	healthyAddr, _, stopHealthy := startFakeSOCKS5(t, false)
	defer stopHealthy()
	proxyAddr.Store(healthyAddr)
	if err := proxy.SetTarget("socks5://"+healthyAddr, "", ""); err != nil {
		t.Fatalf("m33 set target: %v", err)
	}
	if err := proxy.ProbeOnce(ctx); err != nil {
		t.Fatalf("m33 healthy probe: %v", err)
	}
	if proxy.Engaged() {
		t.Fatal("m33 kill switch must release after a successful probe")
	}
	if got := proxy.State(); got != ProxyStateHealthy {
		t.Fatalf("m33 state after recovery = %q, want %q", got, ProxyStateHealthy)
	}
	conn, err := proxy.DialContext(ctx, "tcp", echoAddr)
	if err != nil {
		t.Fatalf("m33 dial after recovery: %v", err)
	}
	_ = conn.Close()
	if peerDials.Load() != 0 {
		t.Fatalf("m33 peer direct dialer invoked %d times after recovery, want 0", peerDials.Load())
	}
}

// TestM33KillSwitchOffIsBypassNotFallback: without the kill switch the daemon
// still never dials a peer directly; it just keeps attempting the proxy per dial.
func TestM33KillSwitchOffIsBypassNotFallback(t *testing.T) {
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("m33 reserve dead addr: %v", err)
	}
	deadAddr := dead.Addr().String()
	_ = dead.Close()

	var peerDials atomic.Int32
	proxy, err := NewProxy(ProxyConfig{
		Enabled:          true,
		URL:              "socks5://" + deadAddr,
		KillSwitch:       false,
		FailureThreshold: 1,
		HealthTimeout:    200 * time.Millisecond,
		DirectDial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr != deadAddr {
				peerDials.Add(1)
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("m33 new bypass proxy: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := proxy.ProbeOnce(ctx); err == nil {
		t.Fatal("m33 dead proxy probe should fail")
	}
	if proxy.Engaged() {
		t.Fatal("m33 kill switch must not engage when it is disarmed")
	}
	if got := proxy.State(); got != ProxyStateBypass {
		t.Fatalf("m33 state = %q, want %q", got, ProxyStateBypass)
	}
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()
	if _, err := proxy.DialContext(ctx, "tcp", echoAddr); err == nil {
		t.Fatal("m33 dial through a dead proxy should fail")
	}
	if peerDials.Load() != 0 {
		t.Fatalf("m33 direct dialer invoked %d times without the kill switch, want 0", peerDials.Load())
	}
}

// testConnMultiaddrs stubs libp2p's ConnMultiaddrs.
type testConnMultiaddrs struct{ remote ma.Multiaddr }

func (t testConnMultiaddrs) LocalMultiaddr() ma.Multiaddr {
	return ma.StringCast("/ip4/127.0.0.1/tcp/1")
}
func (t testConnMultiaddrs) RemoteMultiaddr() ma.Multiaddr { return t.remote }
