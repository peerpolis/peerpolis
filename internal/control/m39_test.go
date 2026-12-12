package control

import (
	"testing"

	ma "github.com/multiformats/go-multiaddr"
)

func TestM39ListenFamilyFiltering(t *testing.T) {
	addrs := []string{
		"/ip4/0.0.0.0/udp/0/quic-v1",
		"/ip6/::/udp/0/quic-v1",
		"/ip4/0.0.0.0/tcp/0",
		"/ip6/::/tcp/0",
	}
	got, fallback := filterListenAddrsByPreference(addrs, "ipv6")
	if fallback || len(got) != 2 || got[0] != addrs[1] || got[1] != addrs[3] {
		t.Fatalf("ipv6 filter = %v fallback=%t", got, fallback)
	}
	got, fallback = filterListenAddrsByPreference(addrs, "ipv4")
	if fallback || len(got) != 2 || got[0] != addrs[0] || got[1] != addrs[2] {
		t.Fatalf("ipv4 filter = %v fallback=%t", got, fallback)
	}
	got, fallback = filterListenAddrsByPreference([]string{addrs[0], addrs[2]}, "ipv6")
	if !fallback || len(got) != 2 {
		t.Fatalf("missing family must fall back to all addrs, got %v fallback=%t", got, fallback)
	}
	if _, fallback := filterListenAddrsByPreference(addrs, "auto"); fallback {
		t.Fatal("auto must not report a fallback")
	}
}

func TestM39DialRankingPrefersFamily(t *testing.T) {
	v4, _ := ma.NewMultiaddr("/ip4/192.0.2.10/tcp/4001")
	v6, _ := ma.NewMultiaddr("/ip6/2001:db8::10/tcp/4001")
	ranked := preferMultiaddrsByFamily([]ma.Multiaddr{v4, v6}, "ipv6")
	if len(ranked) != 2 || multiaddrFamily(ranked[0]) != "ipv6" {
		t.Fatalf("ipv6 ranking = %v", ranked)
	}
	ranked = preferMultiaddrsByFamily([]ma.Multiaddr{v6, v4}, "ipv4")
	if len(ranked) != 2 || multiaddrFamily(ranked[0]) != "ipv4" {
		t.Fatalf("ipv4 ranking = %v", ranked)
	}
}

func TestM39FamiliesAreDistinctAndSorted(t *testing.T) {
	v4, _ := ma.NewMultiaddr("/ip4/192.0.2.10/tcp/4001")
	v6, _ := ma.NewMultiaddr("/ip6/2001:db8::10/tcp/4001")
	families := MultiaddrFamilies([]ma.Multiaddr{v6, v4, v6})
	if len(families) != 2 || families[0] != "ipv4" || families[1] != "ipv6" {
		t.Fatalf("families = %v", families)
	}
}

func TestM39NormalizePreference(t *testing.T) {
	for in, want := range map[string]string{"": "auto", "AUTO": "auto", " IPv4 ": "ipv4", "ipv6": "ipv6", "bogus": "auto"} {
		if got := normalizeIPPreference(in); got != want {
			t.Fatalf("normalize(%q) = %q, want %q", in, got, want)
		}
	}
}
