package network

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/host"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/muxer/yamux"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	ma "github.com/multiformats/go-multiaddr"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// directBlockGater blocks all direct (non-/p2p-circuit) dials and inbound secured connections
// with configured blocked peers, proving two isolated NATed peers can only reach each other
// through Circuit Relay v2.
type directBlockGater struct {
	mu      sync.RWMutex
	blocked map[peer.ID]struct{}
}

var _ connmgr.ConnectionGater = (*directBlockGater)(nil)

func newDirectBlockGater() *directBlockGater {
	return &directBlockGater{blocked: make(map[peer.ID]struct{})}
}

func (g *directBlockGater) BlockPeer(pid peer.ID) {
	g.mu.Lock()
	g.blocked[pid] = struct{}{}
	g.mu.Unlock()
}

func (g *directBlockGater) isBlocked(pid peer.ID) bool {
	g.mu.RLock()
	_, ok := g.blocked[pid]
	g.mu.RUnlock()
	return ok
}

func hasCircuitProtocol(addr ma.Multiaddr) bool {
	if addr == nil {
		return false
	}
	_, err := addr.ValueForProtocol(ma.P_CIRCUIT)
	return err == nil
}

func (g *directBlockGater) InterceptPeerDial(peer.ID) bool {
	return true
}

func (g *directBlockGater) InterceptAddrDial(p peer.ID, addr ma.Multiaddr) bool {
	if g.isBlocked(p) && !hasCircuitProtocol(addr) {
		return false
	}
	return true
}

func (g *directBlockGater) InterceptAccept(libp2pnet.ConnMultiaddrs) bool {
	return true
}

func (g *directBlockGater) InterceptSecured(_ libp2pnet.Direction, p peer.ID, addrs libp2pnet.ConnMultiaddrs) bool {
	if g.isBlocked(p) && !hasCircuitProtocol(addrs.RemoteMultiaddr()) {
		return false
	}
	return true
}

func (g *directBlockGater) InterceptUpgraded(libp2pnet.Conn) (bool, control.DisconnectReason) {
	return true, 0
}

func TestMilestone8_ThreeNodeCircuitRelayConnectivity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// 1. Start in-process peerpolis-relay server (Circuit Relay v2 + AutoNAT v2 + Kademlia DHT).
	keyPath := filepath.Join(t.TempDir(), "relay.key")
	relaySrv, err := NewRelayServer(ctx, RelayServerConfig{
		ListenAddrs:       []string{"/ip4/127.0.0.1/tcp/0"},
		IdentityKeyPath:   keyPath,
		MaxReservations:   16,
		MaxCircuits:       8,
		CircuitDataBytes:  1 << 20,
		CircuitDuration:   time.Minute,
		AllowPrivateAddrs: true,
		Logger:            discardLogger,
	})
	if err != nil {
		t.Fatalf("NewRelayServer: %v", err)
	}
	t.Cleanup(func() { _ = relaySrv.Close() })

	relayAddrs := relaySrv.FullAddrs()
	if len(relayAddrs) == 0 {
		t.Fatal("expected relay server to bind at least one listen multiaddr")
	}
	relayAddr := relayAddrs[0]

	// 2. Construct Peer A and Peer B with NAT/Relay/DCUtR enabled and direct dials between them blocked.
	gaterA := newDirectBlockGater()
	gaterB := newDirectBlockGater()

	type peerParts struct {
		host         host.Host
		tracker      *HolePunchTracker
		staticRelays []peer.AddrInfo
		natCfg       NATConfig
	}

	newIsolatedPeer := func(gater *directBlockGater) peerParts {
		natCfg := NATConfig{
			EnableNAT:         true,
			RelayAddrs:        []string{relayAddr},
			ForceReachability: ReachabilityPrivate,
			Logger:            discardLogger,
		}
		natOpts, tracker, staticRelays := BuildLibp2pNATOptions(natCfg)
		opts := []libp2p.Option{
			libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
			libp2p.Transport(tcp.NewTCPTransport),
			libp2p.Security(noise.ID, noise.New),
			libp2p.Muxer(yamux.ID, yamux.DefaultTransport),
			libp2p.ConnectionGater(gater),
		}
		opts = append(opts, natOpts...)
		h, err := libp2p.New(opts...)
		if err != nil {
			t.Fatalf("libp2p.New: %v", err)
		}
		return peerParts{host: h, tracker: tracker, staticRelays: staticRelays, natCfg: natCfg}
	}

	partsA := newIsolatedPeer(gaterA)
	defer func() { _ = partsA.host.Close() }()
	partsB := newIsolatedPeer(gaterB)
	defer func() { _ = partsB.host.Close() }()

	hostA := partsA.host
	hostB := partsB.host

	// Block all direct (non-relayed) dials and inbound connections between Peer A and Peer B.
	gaterA.BlockPeer(hostB.ID())
	gaterB.BlockPeer(hostA.ID())

	// 3. Prove direct dial from Peer A to Peer B's direct TCP address fails under isolation.
	directDialCtx, directCancel := context.WithTimeout(ctx, 3*time.Second)
	err = hostA.Connect(directDialCtx, peer.AddrInfo{ID: hostB.ID(), Addrs: hostB.Addrs()})
	directCancel()
	if err == nil {
		t.Fatal("expected direct dial from Peer A to Peer B to fail when direct connections are blocked")
	}

	// 4. Attach NATRelayManager on both peers (starts static relay reservation loops) and wait for NAT_REACHABILITY_RELAYED.
	natA, err := NewNATRelayManager(hostA, partsA.tracker, partsA.staticRelays, partsA.natCfg)
	if err != nil {
		t.Fatalf("NewNATRelayManager(A): %v", err)
	}
	defer natA.Close()

	natB, err := NewNATRelayManager(hostB, partsB.tracker, partsB.staticRelays, partsB.natCfg)
	if err != nil {
		t.Fatalf("NewNATRelayManager(B): %v", err)
	}
	defer natB.Close()

	waitForRelayed := func(name string, mgr *NATRelayManager) NATTelemetry {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			snap := mgr.Snapshot()
			if snap.Reachability == pbv1.NATReachability_NAT_REACHABILITY_RELAYED && len(snap.ActiveRelayAddrs) > 0 {
				return snap
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s to achieve NAT_REACHABILITY_RELAYED (got %+v)", name, mgr.Snapshot())
		return NATTelemetry{}
	}

	snapA := waitForRelayed("Peer A", natA)
	snapB := waitForRelayed("Peer B", natB)

	var peerBCircuitAddr string
	for _, a := range snapB.ActiveRelayAddrs {
		if strings.Contains(a, "/p2p-circuit") && strings.Contains(a, relaySrv.PeerID().String()) {
			peerBCircuitAddr = a
			break
		}
	}
	if peerBCircuitAddr == "" {
		t.Fatalf("expected Peer B active relay addr with /p2p-circuit via %s, got %v", relaySrv.PeerID(), snapB.ActiveRelayAddrs)
	}
	if len(snapA.ActiveRelayAddrs) == 0 || !strings.Contains(snapA.ActiveRelayAddrs[0], "/p2p-circuit") {
		t.Fatalf("expected Peer A active relay addr with /p2p-circuit, got %v", snapA.ActiveRelayAddrs)
	}

	// 5. Register echo protocol on Peer B and connect Peer A -> Peer B exclusively via /p2p-circuit.
	const testProto protocol.ID = "/peerpolis/test-relay/1.0.0"
	payload := []byte("peerpolis-milestone8-circuit-relay-v2-payload")
	reply := []byte("peerpolis-milestone8-circuit-relay-v2-ack")

	hostB.SetStreamHandler(testProto, func(s libp2pnet.Stream) {
		defer func() { _ = s.Close() }()
		buf := make([]byte, len(payload))
		if _, rerr := io.ReadFull(s, buf); rerr != nil {
			return
		}
		if bytes.Equal(buf, payload) {
			_, _ = s.Write(reply)
		}
	})

	circuitInfo, err := peer.AddrInfoFromString(peerBCircuitAddr)
	if err != nil {
		t.Fatalf("AddrInfoFromString(%q): %v", peerBCircuitAddr, err)
	}
	if err := hostA.Connect(ctx, *circuitInfo); err != nil {
		t.Fatalf("relayed Connect Peer A -> Peer B (%s): %v", peerBCircuitAddr, err)
	}

	// Verify connection between Peer A and Peer B is strictly relayed (limited + /p2p-circuit).
	conns := hostA.Network().ConnsToPeer(hostB.ID())
	if len(conns) == 0 {
		t.Fatal("expected active relayed connection from Peer A to Peer B")
	}
	relayedVerified := false
	for _, c := range conns {
		if c.Stat().Limited && hasCircuitProtocol(c.RemoteMultiaddr()) {
			relayedVerified = true
			break
		}
	}
	if !relayedVerified {
		t.Fatalf("expected limited /p2p-circuit connection to Peer B, got %d conns", len(conns))
	}

	streamCtx := libp2pnet.WithAllowLimitedConn(ctx, "test-relay")
	s, err := hostA.NewStream(streamCtx, hostB.ID(), testProto)
	if err != nil {
		t.Fatalf("NewStream over circuit relay: %v", err)
	}
	if _, err := s.Write(payload); err != nil {
		_ = s.Reset()
		t.Fatalf("write relayed stream: %v", err)
	}
	_ = s.CloseWrite()

	gotReply, err := io.ReadAll(s)
	_ = s.Close()
	if err != nil {
		t.Fatalf("read relayed stream reply: %v", err)
	}
	if !bytes.Equal(gotReply, reply) {
		t.Fatalf("relayed reply mismatch: got %q want %q", gotReply, reply)
	}

	// 6. Verify RelayServer telemetry counters recorded reservations, circuits, and relayed bytes.
	stats := relaySrv.Stats()
	if stats.TotalReservations < 2 {
		t.Fatalf("relay TotalReservations = %d, want >= 2", stats.TotalReservations)
	}
	if stats.TotalCircuits < 1 {
		t.Fatalf("relay TotalCircuits = %d, want >= 1", stats.TotalCircuits)
	}
	if stats.BytesRelayedTotal == 0 {
		t.Fatalf("relay BytesRelayedTotal = 0, want > 0")
	}

	// 7. Verify DCUtR HolePunchTracker telemetry increments flow into NATRelayManager.Snapshot().
	natA.tracker.Trace(&holepunch.Event{Type: holepunch.StartHolePunchEvtT})
	natA.tracker.Trace(&holepunch.Event{
		Type: holepunch.EndHolePunchEvtT,
		Evt:  &holepunch.EndHolePunchEvt{Success: true},
	})
	natA.tracker.Trace(&holepunch.Event{
		Type: holepunch.EndHolePunchEvtT,
		Evt:  &holepunch.EndHolePunchEvt{Success: false},
	})
	natA.tracker.Trace(&holepunch.Event{
		Type: holepunch.DirectDialEvtT,
		Evt:  &holepunch.DirectDialEvt{Success: true},
	})
	afterSnap := natA.Snapshot()
	if afterSnap.DCUtRUpgradesTotal != 2 || afterSnap.DCUtRAttemptsTotal != 1 || afterSnap.DCUtRFailuresTotal != 1 {
		t.Fatalf("unexpected DCUtR telemetry: %+v", afterSnap)
	}

	// 8. Verify RelayServer persistent Ed25519 identity key reload yields the exact same PeerID.
	origRelayPeerID := relaySrv.PeerID()
	if err := relaySrv.Close(); err != nil {
		t.Fatalf("relaySrv.Close: %v", err)
	}
	reloadedRelay, err := NewRelayServer(ctx, RelayServerConfig{
		ListenAddrs:       []string{"/ip4/127.0.0.1/tcp/0"},
		IdentityKeyPath:   keyPath,
		DisableDHT:        true,
		AllowPrivateAddrs: true,
		Logger:            discardLogger,
	})
	if err != nil {
		t.Fatalf("reloaded NewRelayServer: %v", err)
	}
	defer func() { _ = reloadedRelay.Close() }()
	if reloadedRelay.PeerID() != origRelayPeerID {
		t.Fatalf("reloaded relay PeerID = %s, want %s", reloadedRelay.PeerID(), origRelayPeerID)
	}
}
