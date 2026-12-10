package data

import (
	"context"
	"strings"
	"testing"
)

// Core M32: the peer list is sanitized, sorted, capped and bounded; an unknown
// swarm yields an empty page instead of an error.

func TestM32SwarmPeersDetailAndCaps(t *testing.T) {
	samples := []peerSample{
		{PeerIDShort: "aaaaaaaa", Addr: "203.0.113.10:1111", Client: "qBittorrent", Pieces: 10, DownloadRateBps: 10, UploadRateBps: 1},
		{PeerIDShort: "bbbbbbbb", Addr: "203.0.113.20:2222", Client: "Transmission", Pieces: 4, DownloadRateBps: 300, UploadRateBps: 2},
		{PeerIDShort: "cccccccc", Addr: "203.0.113.30:3333", Client: "", Pieces: 0, DownloadRateBps: 50},
	}
	var connected uint32
	peers := mapPeerSamples(samples, 10, 2, &connected)
	if connected != 3 {
		t.Fatalf("connected = %d, want 3", connected)
	}
	if len(peers) != 2 {
		t.Fatalf("peers = %d, want cap 2", len(peers))
	}
	if peers[0].PeerIDShort != "bbbbbbbb" || peers[1].PeerIDShort != "cccccccc" {
		t.Fatalf("order = %s,%s", peers[0].PeerIDShort, peers[1].PeerIDShort)
	}
	if peers[0].ProgressPermille != 400 || peers[0].Seeder {
		t.Fatalf("progress/seeder = %d/%t", peers[0].ProgressPermille, peers[0].Seeder)
	}
	if peers[0].Addr != "203.0.113.x:2222" {
		t.Fatalf("addr not sanitized: %q", peers[0].Addr)
	}
}

func TestM32SwarmPeersSortedAndRedacted(t *testing.T) {
	cases := map[string]string{
		"203.0.113.42:6881":           "203.0.113.x:6881",
		"[2001:db8:1:2:3:4:5:6]:6881": "[2001:db8:1:2::x]:6881",
		"tracker.example.com:80":      "tracker.x:80",
		"":                            "",
	}
	for in, want := range cases {
		if got := sanitizePeerAddr(in); got != want {
			t.Fatalf("sanitizePeerAddr(%q) = %q, want %q", in, got, want)
		}
	}
	samples := []peerSample{
		{PeerIDShort: "bbbbbbbb", Addr: "203.0.113.20:2222", DownloadRateBps: 100},
		{PeerIDShort: "aaaaaaaa", Addr: "203.0.113.10:1111", DownloadRateBps: 100},
		{PeerIDShort: "cccccccc", Addr: "203.0.113.30:3333", DownloadRateBps: 900},
	}
	peers := mapPeerSamples(samples, 0, 10, nil)
	want := []string{"cccccccc", "aaaaaaaa", "bbbbbbbb"}
	for i, id := range want {
		if peers[i].PeerIDShort != id {
			t.Fatalf("peer %d = %s, want %s (stable tie-break by address)", i, peers[i].PeerIDShort, id)
		}
	}
}

func TestM32SwarmPeersEmptyForUnknownSwarm(t *testing.T) {
	engine := &SwarmEngine{}
	snap, err := engine.SwarmPeers(context.Background(), "group-1", make([]byte, 32), 0)
	if err != nil {
		t.Fatalf("unknown swarm error = %v", err)
	}
	if len(snap.Peers) != 0 || snap.Connected != 0 {
		t.Fatalf("unknown swarm returned peers: %+v", snap)
	}
	if snap.GroupID != "group-1" || !strings.HasPrefix(snap.InfoHashV2Hex, "0000") {
		t.Fatalf("snapshot identity lost: %+v", snap)
	}
	if _, err := engine.SwarmPeers(context.Background(), "group-1", []byte{1, 2}, 0); err == nil {
		t.Fatal("short info_hash must be rejected")
	}
}
