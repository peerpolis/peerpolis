package control

import (
	"crypto/rand"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
)

// fakeNetworkStream implements only the network.Stream methods consumed by
// snapshotLiveConn; the embedded interface supplies the remaining stubs.
type fakeNetworkStream struct {
	network.Stream
	protocolID protocol.ID
	opened     time.Time
}

func (s *fakeNetworkStream) Protocol() protocol.ID { return s.protocolID }
func (s *fakeNetworkStream) Stat() network.Stats   { return network.Stats{Opened: s.opened} }

// fakeNetworkConn implements only the network.Conn methods consumed by snapshotLiveConn;
// the embedded interface supplies the remaining stubs.
type fakeNetworkConn struct {
	network.Conn
	remotePeer peer.ID
	remoteAddr ma.Multiaddr
	stats      network.ConnStats
	streams    []network.Stream
}

func (c *fakeNetworkConn) RemotePeer() peer.ID           { return c.remotePeer }
func (c *fakeNetworkConn) RemoteMultiaddr() ma.Multiaddr { return c.remoteAddr }
func (c *fakeNetworkConn) Stat() network.ConnStats       { return c.stats }
func (c *fakeNetworkConn) GetStreams() []network.Stream  { return c.streams }

func mustM17Multiaddr(t *testing.T, addr string) ma.Multiaddr {
	t.Helper()
	maddr, err := ma.NewMultiaddr(addr)
	if err != nil {
		t.Fatalf("multiaddr %q: %v", addr, err)
	}
	return maddr
}

// newM17TestPeerID generates a syntactically valid peer ID so test multiaddrs pass
// go-multiaddr's /p2p multihash validation.
func newM17TestPeerID(t *testing.T) peer.ID {
	t.Helper()
	priv, _, err := libp2pcrypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatalf("generate test peer key: %v", err)
	}
	pid, err := peer.IDFromPrivateKey(priv)
	if err != nil {
		t.Fatalf("derive test peer ID: %v", err)
	}
	return pid
}

func TestM17TransportAndDirectionClassification(t *testing.T) {
	t.Parallel()

	opened := time.Unix(1_700_000_000, 0)
	relayPeerID := newM17TestPeerID(t)
	targetPeerID := newM17TestPeerID(t)

	type connCase struct {
		name           string
		addr           string
		direction      network.Direction
		limited        bool
		wantTransport  string
		wantDirection  string
		wantRelayed    bool
		wantRemoteAddr string
	}

	cases := []connCase{
		{
			name:           "tcp inbound",
			addr:           "/ip4/127.0.0.1/tcp/4001",
			direction:      network.DirInbound,
			wantTransport:  "tcp",
			wantDirection:  "inbound",
			wantRemoteAddr: "/ip4/127.0.0.1/tcp/4001",
		},
		{
			name:           "quic-v1 outbound",
			addr:           "/ip4/127.0.0.1/udp/4001/quic-v1",
			direction:      network.DirOutbound,
			wantTransport:  "quic",
			wantDirection:  "outbound",
			wantRemoteAddr: "/ip4/127.0.0.1/udp/4001/quic-v1",
		},
		{
			name:           "legacy quic outbound",
			addr:           "/ip4/127.0.0.1/udp/4001/quic",
			direction:      network.DirOutbound,
			wantTransport:  "quic",
			wantDirection:  "outbound",
			wantRemoteAddr: "/ip4/127.0.0.1/udp/4001/quic",
		},
		{
			name:           "webtransport inbound",
			addr:           "/ip4/127.0.0.1/udp/4001/quic-v1/webtransport/certhash/uEgNmb28",
			direction:      network.DirInbound,
			wantTransport:  "webtransport",
			wantDirection:  "inbound",
			wantRemoteAddr: "/ip4/127.0.0.1/udp/4001/quic-v1/webtransport/certhash/uEgNmb28",
		},
		{
			name:           "relay circuit inbound shortened",
			addr:           fmt.Sprintf("/ip4/10.0.0.9/tcp/4001/p2p/%s/p2p-circuit", relayPeerID),
			direction:      network.DirInbound,
			limited:        true,
			wantTransport:  "tcp",
			wantDirection:  "inbound",
			wantRelayed:    true,
			wantRemoteAddr: fmt.Sprintf("/ip4/10.0.0.9/tcp/4001/p2p/%s/p2p-circuit", relayPeerID.String()[:shortPeerIDLength]),
		},
		{
			name:           "other transport unknown direction",
			addr:           "/ip6/::1/udp/9000",
			direction:      network.DirUnknown,
			wantTransport:  "other",
			wantDirection:  "inbound", // only DirOutbound maps to outbound
			wantRemoteAddr: "/ip6/::1/udp/9000",
		},
		{
			name:          "multiple p2p components all shortened",
			addr:          fmt.Sprintf("/ip4/10.0.0.1/tcp/1234/p2p/%s/p2p-circuit/p2p/%s", relayPeerID, targetPeerID),
			direction:     network.DirOutbound,
			wantTransport: "tcp",
			wantDirection: "outbound",
			wantRelayed:   true,
			wantRemoteAddr: fmt.Sprintf("/ip4/10.0.0.1/tcp/1234/p2p/%s/p2p-circuit/p2p/%s",
				relayPeerID.String()[:shortPeerIDLength], targetPeerID.String()[:shortPeerIDLength]),
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			pid := peer.ID("12D3KooWTestPeerAlpha")
			conn := &fakeNetworkConn{
				remotePeer: pid,
				remoteAddr: mustM17Multiaddr(t, tc.addr),
				stats: network.ConnStats{
					Stats: network.Stats{
						Direction: tc.direction,
						Opened:    opened,
						Limited:   tc.limited,
					},
				},
			}

			snap := snapshotLiveConn(conn)
			if snap.PeerID != pid.String() {
				t.Fatalf("PeerID = %q, want %q", snap.PeerID, pid.String())
			}
			if snap.Transport != tc.wantTransport {
				t.Fatalf("Transport = %q, want %q", snap.Transport, tc.wantTransport)
			}
			if snap.Direction != tc.wantDirection {
				t.Fatalf("Direction = %q, want %q", snap.Direction, tc.wantDirection)
			}
			if snap.Relayed != tc.wantRelayed {
				t.Fatalf("Relayed = %v, want %v", snap.Relayed, tc.wantRelayed)
			}
			if snap.RemoteAddr != tc.wantRemoteAddr {
				t.Fatalf("RemoteAddr = %q, want %q", snap.RemoteAddr, tc.wantRemoteAddr)
			}
			if snap.Limited != tc.limited {
				t.Fatalf("Limited = %v, want %v", snap.Limited, tc.limited)
			}
			if snap.OpenedAt != opened.Unix() {
				t.Fatalf("OpenedAt = %d, want %d", snap.OpenedAt, opened.Unix())
			}
		})
	}

	t.Run("nil connection", func(t *testing.T) {
		t.Parallel()
		if snap := snapshotLiveConn(nil); !reflect.DeepEqual(snap, liveConnSnapshot{}) {
			t.Fatalf("snapshotLiveConn(nil) = %+v, want zero value", snap)
		}
	})

	t.Run("last activity uses newest open stream", func(t *testing.T) {
		t.Parallel()

		connOpened := time.Unix(1_700_000_000, 0)
		streams := []network.Stream{
			&fakeNetworkStream{protocolID: protocol.ID("/peerpolis/sync/1.0.0"), opened: connOpened.Add(5 * time.Second)},
			&fakeNetworkStream{protocolID: protocol.ID("/peerpolis/search/1.0.0"), opened: connOpened.Add(10 * time.Second)},
			&fakeNetworkStream{protocolID: protocol.ID("/peerpolis/bt/1.0.0"), opened: connOpened.Add(time.Second)},
			nil, // closed/garbage-collected stream entries are skipped
		}
		conn := &fakeNetworkConn{
			remotePeer: peer.ID("12D3KooWTimePeerAlpha"),
			remoteAddr: mustM17Multiaddr(t, "/ip4/127.0.0.1/tcp/4001"),
			stats: network.ConnStats{
				Stats:      network.Stats{Direction: network.DirOutbound, Opened: connOpened},
				NumStreams: len(streams),
			},
			streams: streams,
		}

		snap := snapshotLiveConn(conn)
		want := connOpened.Add(10 * time.Second).Unix()
		if snap.LastActivityAt != want {
			t.Fatalf("LastActivityAt = %d, want newest stream open time %d", snap.LastActivityAt, want)
		}
		if snap.OpenedAt != connOpened.Unix() {
			t.Fatalf("OpenedAt = %d, want %d", snap.OpenedAt, connOpened.Unix())
		}
		if snap.ActiveStreams != uint32(len(streams)) {
			t.Fatalf("ActiveStreams = %d, want %d", snap.ActiveStreams, len(streams))
		}

		// When every stream predates the connection open time, LastActivityAt stays at
		// the connection open time.
		older := &fakeNetworkConn{
			remotePeer: peer.ID("12D3KooWTimePeerBeta"),
			remoteAddr: mustM17Multiaddr(t, "/ip4/127.0.0.1/tcp/4002"),
			stats:      network.ConnStats{Stats: network.Stats{Opened: connOpened}},
			streams: []network.Stream{
				&fakeNetworkStream{protocolID: protocol.ID("/peerpolis/sync/1.0.0"), opened: connOpened.Add(-time.Minute)},
			},
		}
		if got := snapshotLiveConn(older).LastActivityAt; got != connOpened.Unix() {
			t.Fatalf("LastActivityAt with older streams = %d, want %d", got, connOpened.Unix())
		}
	})

	t.Run("protocols trimmed deduped sorted capped", func(t *testing.T) {
		t.Parallel()

		trimStreams := []network.Stream{
			&fakeNetworkStream{protocolID: protocol.ID("/peerpolis/sync/1.0.0")},
			&fakeNetworkStream{protocolID: protocol.ID(" /peerpolis/sync/1.0.0 ")},
			&fakeNetworkStream{protocolID: protocol.ID("/peerpolis/search/1.0.0")},
			&fakeNetworkStream{protocolID: protocol.ID("   ")},
		}
		trimConn := &fakeNetworkConn{
			remotePeer: peer.ID("12D3KooWProtoPeerAlpha"),
			remoteAddr: mustM17Multiaddr(t, "/ip4/127.0.0.1/tcp/4001"),
			streams:    trimStreams,
		}
		wantTrimmed := []string{"/peerpolis/search/1.0.0", "/peerpolis/sync/1.0.0"}
		if got := snapshotLiveConn(trimConn).Protocols; !reflect.DeepEqual(got, wantTrimmed) {
			t.Fatalf("Protocols = %v, want %v", got, wantTrimmed)
		}

		capStreams := make([]network.Stream, 0, 20)
		for i := 0; i < 20; i++ {
			capStreams = append(capStreams, &fakeNetworkStream{protocolID: protocol.ID(fmt.Sprintf("/m17/proto/%02d", i))})
		}
		capConn := &fakeNetworkConn{
			remotePeer: peer.ID("12D3KooWProtoPeerBeta"),
			remoteAddr: mustM17Multiaddr(t, "/ip4/127.0.0.1/tcp/4001"),
			streams:    capStreams,
		}
		gotCapped := snapshotLiveConn(capConn).Protocols
		if len(gotCapped) != maxConnectionProtocols {
			t.Fatalf("capped Protocols length = %d, want %d", len(gotCapped), maxConnectionProtocols)
		}
		for i, got := range gotCapped {
			want := fmt.Sprintf("/m17/proto/%02d", i)
			if got != want {
				t.Fatalf("capped Protocols[%d] = %q, want %q", i, got, want)
			}
		}
	})
}

func TestM17ShortenP2PComponents(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "no p2p component", in: "/ip4/1.2.3.4/tcp/4001", want: "/ip4/1.2.3.4/tcp/4001"},
		{name: "long id shortened", in: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooWLongPeerID", want: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooW"},
		{name: "trailing component preserved", in: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooWLongPeerID/p2p-circuit", want: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooW/p2p-circuit"},
		{name: "every p2p component shortened", in: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooWRelayID/p2p-circuit/p2p/12D3KooWTargetID", want: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooW/p2p-circuit/p2p/12D3KooW"},
		{name: "exactly eight chars unchanged", in: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooW", want: "/ip4/1.2.3.4/tcp/4001/p2p/12D3KooW"},
		{name: "short id unchanged", in: "/ip4/1.2.3.4/tcp/4001/p2p/12D3", want: "/ip4/1.2.3.4/tcp/4001/p2p/12D3"},
		{name: "empty string", in: "", want: ""},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := shortenP2PComponents(tc.in); got != tc.want {
				t.Fatalf("shortenP2PComponents(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}

	// shortPeerID mirrors the /p2p truncation width for peer_id_short.
	if got := shortPeerID("12D3KooWLongPeerID"); got != "12D3KooW" {
		t.Fatalf("shortPeerID long = %q, want %q", got, "12D3KooW")
	}
	if got := shortPeerID("peer"); got != "peer" {
		t.Fatalf("shortPeerID short = %q, want %q", got, "peer")
	}
}

func TestM17DiscoverySourcePriority(t *testing.T) {
	t.Parallel()

	t.Run("priority upgrades without downgrades", func(t *testing.T) {
		t.Parallel()

		h := &Host{}
		pid := peer.ID("12D3KooWSourcePeerAlpha")
		if got := h.peerSource(pid); got != "" {
			t.Fatalf("peerSource before any write = %q, want empty", got)
		}

		steps := []struct {
			source string
			want   string
		}{
			{"mdns", "mdns"},
			{"dht", "dht"},
			{"mdns", "dht"}, // weaker source must not downgrade
			{"private_pex", "private_pex"},
			{"dht", "private_pex"},
			{"manual", "manual"},
			{"private_pex", "manual"},
			{"mdns", "manual"},
			{"bogus-source", "manual"}, // unknown source strings are ignored
			{"", "manual"},
		}
		for _, step := range steps {
			h.recordPeerSource(pid, step.source)
			if got := h.peerSource(pid); got != step.want {
				t.Fatalf("after recordPeerSource(%q): peerSource = %q, want %q", step.source, got, step.want)
			}
		}

		inboundPeer := peer.ID("12D3KooWInboundPeerAlpha")
		h.recordPeerSource(inboundPeer, "inbound")
		if got := h.peerSource(inboundPeer); got != "inbound" {
			t.Fatalf("recorded inbound source = %q, want %q", got, "inbound")
		}
	})

	t.Run("direction fallback and recorded source precedence", func(t *testing.T) {
		t.Parallel()

		snaps := []liveConnSnapshot{
			{PeerID: "peer-inbound-recorded", Direction: connectionDirectionInbound, RemoteAddr: "/ip4/10.0.0.1/tcp/1"},
			{PeerID: "peer-inbound-unknown", Direction: connectionDirectionInbound, RemoteAddr: "/ip4/10.0.0.2/tcp/1"},
			{PeerID: "peer-outbound-unknown", Direction: connectionDirectionOutbound, RemoteAddr: "/ip4/10.0.0.3/tcp/1"},
			{PeerID: "peer-outbound-recorded", Direction: connectionDirectionOutbound, RemoteAddr: "/ip4/10.0.0.4/tcp/1"},
		}
		telemetry := map[string]peerConnTelemetry{
			"peer-inbound-recorded":  {Source: "mdns"},
			"peer-outbound-recorded": {Source: "inbound"},
		}

		got := make(map[string]string, len(snaps))
		for _, entry := range buildConnectionEntries(snaps, telemetry) {
			got[entry.PeerID] = entry.DiscoverySource
		}
		want := map[string]string{
			"peer-inbound-recorded":  "mdns",
			"peer-inbound-unknown":   "inbound",
			"peer-outbound-unknown":  "unknown",
			"peer-outbound-recorded": "inbound", // a recorded source always wins over fallback
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("discovery sources = %v, want %v", got, want)
		}
	})

	t.Run("registry hard cap", func(t *testing.T) {
		t.Parallel()

		h := &Host{}
		const peerCount = 5001
		for i := 0; i < peerCount; i++ {
			pid := peer.ID(fmt.Sprintf("12D3KooW-bound-%d", i))
			source := "mdns"
			if i%2 == 0 {
				source = "dht"
			}
			h.recordPeerSource(pid, source)
		}

		h.peerSourcesMu.Lock()
		size := len(h.peerSources)
		h.peerSourcesMu.Unlock()
		if size > maxPeerSourceRecords {
			t.Fatalf("registry size after %d inserts = %d, want <= %d", peerCount, size, maxPeerSourceRecords)
		}
		if size == 0 {
			t.Fatal("registry unexpectedly empty")
		}
	})

	t.Run("concurrent record and read", func(t *testing.T) {
		t.Parallel()

		h := &Host{}
		var wg sync.WaitGroup
		for worker := 0; worker < 8; worker++ {
			worker := worker
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					pid := peer.ID(fmt.Sprintf("12D3KooW-race-%d-%d", worker, i%64))
					h.recordPeerSource(pid, "dht")
					_ = h.peerSource(pid)
				}
			}()
		}
		wg.Wait()
	})
}

func TestM17ConnectionSnapshotBounded(t *testing.T) {
	t.Parallel()

	const generated = 1200
	snaps := make([]liveConnSnapshot, 0, generated)
	for i := generated - 1; i >= 0; i-- {
		pid := fmt.Sprintf("peer-%04d", i)
		snaps = append(snaps, liveConnSnapshot{
			PeerID:         pid,
			Direction:      connectionDirectionInbound,
			Transport:      "tcp",
			RemoteAddr:     fmt.Sprintf("/ip4/10.0.0.%d/tcp/%d", i%250, 4000+i),
			OpenedAt:       int64(1_700_000_000 + i),
			LastActivityAt: int64(1_700_000_100 + i),
			Protocols:      []string{"/peerpolis/sync/1.0.0"},
		})
	}

	first := buildConnectionEntries(snaps, nil)
	second := buildConnectionEntries(snaps, nil)

	if len(first) != maxConnectionSnapshots {
		t.Fatalf("snapshot length = %d, want %d", len(first), maxConnectionSnapshots)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("two snapshots of the same synthetic connection set differ")
	}
	for i := 1; i < len(first); i++ {
		a, b := first[i-1], first[i]
		outOfOrder := a.PeerID > b.PeerID ||
			(a.PeerID == b.PeerID && a.RemoteAddr > b.RemoteAddr) ||
			(a.PeerID == b.PeerID && a.RemoteAddr == b.RemoteAddr && a.Direction > b.Direction)
		if outOfOrder {
			t.Fatalf("entries not sorted at index %d: (%q,%q,%q) > (%q,%q,%q)",
				i, a.PeerID, a.RemoteAddr, a.Direction, b.PeerID, b.RemoteAddr, b.Direction)
		}
	}
	// Sorting before truncation retains the lexicographically first 1000 peers.
	if first[0].PeerID != "peer-0000" {
		t.Fatalf("first retained PeerID = %q, want %q", first[0].PeerID, "peer-0000")
	}
	if last := first[len(first)-1]; last.PeerID != "peer-0999" {
		t.Fatalf("last retained PeerID = %q, want %q", last.PeerID, "peer-0999")
	}
	if first[0].PeerIDShort != "peer-000" {
		t.Fatalf("PeerIDShort = %q, want %q", first[0].PeerIDShort, "peer-000")
	}
	// Inbound entries with no recorded discovery source fall back to "inbound".
	for _, entry := range first {
		if entry.DiscoverySource != connectionDirectionInbound {
			t.Fatalf("DiscoverySource for %q = %q, want %q", entry.PeerID, entry.DiscoverySource, connectionDirectionInbound)
		}
	}

	// Nil receiver and a host without an initialised libp2p host are both safe and empty.
	var nilHost *Host
	if got := nilHost.ConnectionSnapshots(); got != nil {
		t.Fatalf("nil host ConnectionSnapshots = %v, want nil", got)
	}
	if got := (&Host{}).ConnectionSnapshots(); got != nil {
		t.Fatalf("host without raw libp2p host ConnectionSnapshots = %v, want nil", got)
	}
}

func TestM17PeerUserIDResolverSeam(t *testing.T) {
	t.Parallel()

	h := &Host{}
	peerIDs := []peer.ID{newM17TestPeerID(t), newM17TestPeerID(t), newM17TestPeerID(t)}
	requested := peerIDs
	wantIDs := []string{peerIDs[0].String(), peerIDs[1].String(), peerIDs[2].String()}
	if got := h.resolvePeerUserIDs(requested); got != nil {
		t.Fatalf("resolvePeerUserIDs without resolver = %v, want nil", got)
	}

	calls := 0
	var gotIDs []string
	h.SetPeerUserIDResolver(func(ids []string) map[string]string {
		calls++
		gotIDs = append([]string(nil), ids...)
		return map[string]string{wantIDs[0]: "user-1", wantIDs[2]: "user-3"}
	})
	resolved := h.resolvePeerUserIDs(requested)
	if calls != 1 {
		t.Fatalf("resolver calls = %d, want exactly 1 bulk call", calls)
	}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("resolver received %v, want all peer IDs", gotIDs)
	}
	want := map[string]string{wantIDs[0]: "user-1", wantIDs[2]: "user-3"}
	if !reflect.DeepEqual(resolved, want) {
		t.Fatalf("resolved user IDs = %v, want %v", resolved, want)
	}

	h.SetPeerUserIDResolver(nil)
	if got := h.resolvePeerUserIDs(requested); got != nil {
		t.Fatalf("resolvePeerUserIDs after clearing resolver = %v, want nil", got)
	}
}
