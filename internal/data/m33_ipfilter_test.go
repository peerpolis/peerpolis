package data

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// recordingDialer records every address anacrolix asks to dial.
type recordingDialer struct {
	mu    sync.Mutex
	addrs []string
}

func (d *recordingDialer) DialContext(_ context.Context, network, addr string) (net.Conn, error) {
	d.mu.Lock()
	d.addrs = append(d.addrs, addr)
	d.mu.Unlock()
	return nil, &net.OpError{Op: "dial", Net: network, Err: errM33Refused}
}

func (d *recordingDialer) seen(addr string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, candidate := range d.addrs {
		if candidate == addr {
			return true
		}
	}
	return false
}

func (d *recordingDialer) total() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.addrs)
}

type m33RefusedError struct{}

func (m33RefusedError) Error() string   { return "m33 test: dial refused" }
func (m33RefusedError) Timeout() bool   { return false }
func (m33RefusedError) Temporary() bool { return false }

var errM33Refused = m33RefusedError{}

// TestM33IPFilterBlocksBeforeDial proves the CIDR filter is enforced by the
// anacrolix blocklist hook before any outbound dial: a denied peer is never
// dialed, while an allowed peer on the same client is.
func TestM33IPFilterBlocksBeforeDial(t *testing.T) {
	// A loopback listener gives the "allowed" peer a real, dialable address.
	allowedLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("m33 allowed listener: %v", err)
	}
	defer func() { _ = allowedLis.Close() }()
	allowedAddr := allowedLis.Addr().String()

	// A TEST-NET-3 address is a denied peer that must never be dialed.
	deniedAddr := "203.0.113.7:6881"

	prefixes, err := ppnet.ParseCIDRs([]string{"203.0.113.0/24"})
	if err != nil {
		t.Fatalf("m33 parse cidrs: %v", err)
	}
	filter, err := ppnet.NewFilter(ppnet.FilterDeny, prefixes, "test", nil)
	if err != nil {
		t.Fatalf("m33 new filter: %v", err)
	}

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableUTP = true
	cfg.DisableTCP = true
	cfg.DisableIPv6 = true
	cfg.DisableWebseeds = true
	cfg.NoDefaultPortForwarding = true
	cfg.ListenPort = 0
	cfg.AlwaysWantConns = true
	cfg.DialForPeerConns = false
	cfg.IPBlocklist = newIPFilterRanger(filter)
	client, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("m33 torrent client: %v", err)
	}
	t.Cleanup(func() { client.Close() })

	recorder := &recordingDialer{}
	client.AddDialer(torrent.NetworkDialer{Network: "tcp", Dialer: recorder})

	info := metainfo.Info{PieceLength: 16 * 1024, Name: "m33-filter.flac", Length: 512 * 1024}
	info.Pieces = make([]byte, 20*(512*1024/16384))
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("m33 bencode info: %v", err)
	}
	metaInfo := &metainfo.MetaInfo{InfoBytes: infoBytes}
	tt, _, err := client.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(metaInfo))
	if err != nil {
		t.Fatalf("m33 add torrent: %v", err)
	}
	select {
	case <-tt.GotInfo():
	case <-time.After(5 * time.Second):
		t.Fatal("m33 torrent never got info")
	}

	tt.DownloadAll()
	tt.AddPeers([]torrent.PeerInfo{
		{Addr: &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 6881}},
		{Addr: mustTCPAddr(t, allowedAddr)},
	})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if recorder.seen(allowedAddr) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if recorder.seen(deniedAddr) {
		t.Fatalf("m33 filter dialed a denied peer %s (dials: %v)", deniedAddr, recorder.addrs)
	}
	if !recorder.seen(allowedAddr) {
		t.Fatalf("m33 allowed peer was never dialed (dials: %v)", recorder.addrs)
	}

	// The filter counter also reflects the denial decisions it made.
	if filter.DeniedTotal() == 0 {
		t.Fatal("m33 filter reported no denials for a blocked peer")
	}

	// Live reload: allow the previously denied range and the client honours it
	// without being recreated.
	empty, err := ppnet.ParseCIDRs(nil)
	if err != nil {
		t.Fatalf("m33 parse empty cidrs: %v", err)
	}
	if err := filter.Replace(ppnet.FilterOff, empty, "reload"); err != nil {
		t.Fatalf("m33 filter reload: %v", err)
	}
	tt.AddPeers([]torrent.PeerInfo{{Addr: &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 6882}}})
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if recorder.seen("203.0.113.7:6882") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("m33 live filter reload did not admit the previously denied range (dials: %v)", recorder.addrs)
}

func mustTCPAddr(t *testing.T, addr string) *net.TCPAddr {
	t.Helper()
	resolved, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		t.Fatalf("m33 resolve %q: %v", addr, err)
	}
	return resolved
}

// TestM33IPFilterRangerLookup covers the Ranger adapter directly, including the
// nil-filter case that keeps pre-M33 behaviour intact.
func TestM33IPFilterRangerLookup(t *testing.T) {
	if ranger := newIPFilterRanger(nil); ranger != nil {
		t.Fatal("m33 nil filter must not install a blocklist")
	}
	prefixes, _ := ppnet.ParseCIDRs([]string{"203.0.113.0/24"})
	filter, err := ppnet.NewFilter(ppnet.FilterDeny, prefixes, "test", nil)
	if err != nil {
		t.Fatalf("m33 new filter: %v", err)
	}
	ranger := newIPFilterRanger(filter)
	if ranger.NumRanges() != 1 {
		t.Fatalf("m33 ranger ranges = %d, want 1", ranger.NumRanges())
	}
	denied := netip.MustParseAddr("203.0.113.9").AsSlice()
	if _, blocked := ranger.Lookup(denied); !blocked {
		t.Fatal("m33 ranger did not block a denied address")
	}
	allowed := netip.MustParseAddr("198.51.100.9").AsSlice()
	if _, blocked := ranger.Lookup(allowed); blocked {
		t.Fatal("m33 ranger blocked an allowed address")
	}
	// Loopback must always pass: the private plane maps peers onto 127.x.
	if _, blocked := ranger.Lookup(netip.MustParseAddr("127.0.0.5").AsSlice()); blocked {
		t.Fatal("m33 ranger blocked a loopback peer")
	}
}
