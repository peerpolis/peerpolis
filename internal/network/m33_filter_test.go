package network

import (
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func mustAddr(t *testing.T, raw string) netip.Addr {
	t.Helper()
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		t.Fatalf("parse addr %q: %v", raw, err)
	}
	return addr
}

func TestM33IPFilterBlocksBeforeDial(t *testing.T) {
	// deny: a listed range is refused, everything else passes.
	denyPrefixes, err := ParseCIDRs([]string{"203.0.113.0/24", "2001:db8::/32"})
	if err != nil {
		t.Fatalf("m33 parse cidrs: %v", err)
	}
	filter, err := NewFilter(FilterDeny, denyPrefixes, "inline", nil)
	if err != nil {
		t.Fatalf("m33 new deny filter: %v", err)
	}
	if filter.Allowed(mustAddr(t, "203.0.113.7")) {
		t.Fatal("m33 deny filter admitted a listed address")
	}
	if !filter.Allowed(mustAddr(t, "198.51.100.7")) {
		t.Fatal("m33 deny filter blocked an unlisted address")
	}
	if filter.Allowed(mustAddr(t, "2001:db8::1")) {
		t.Fatal("m33 deny filter admitted a listed IPv6 address")
	}

	// Loopback is always allowed: ISOLATED peers are mapped onto 127.x and the
	// local control surfaces are loopback.
	if !filter.Allowed(mustAddr(t, "127.0.0.1")) || !filter.Allowed(mustAddr(t, "::1")) {
		t.Fatal("m33 filter must never block loopback")
	}
	// An IPv4-mapped IPv6 form cannot dodge a v4 rule.
	if filter.Allowed(netip.MustParseAddr("::ffff:203.0.113.7")) {
		t.Fatal("m33 filter did not unmap an IPv4-mapped IPv6 address")
	}

	// allow mode: only the listed range passes (loopback excepted).
	allowPrefixes, err := ParseCIDRs([]string{"198.51.100.0/24"})
	if err != nil {
		t.Fatalf("m33 parse allow cidrs: %v", err)
	}
	allow, err := NewFilter(FilterAllow, allowPrefixes, "inline", nil)
	if err != nil {
		t.Fatalf("m33 new allow filter: %v", err)
	}
	if !allow.Allowed(mustAddr(t, "198.51.100.9")) {
		t.Fatal("m33 allow filter blocked a listed address")
	}
	if allow.Allowed(mustAddr(t, "203.0.113.9")) {
		t.Fatal("m33 allow filter admitted an unlisted address")
	}
	if !allow.Allowed(mustAddr(t, "127.0.0.1")) {
		t.Fatal("m33 allow filter blocked loopback")
	}

	// AllowedIP is the exact predicate the anacrolix blocklist Ranger delegates to.
	if filter.AllowedIP(mustAddr(t, "203.0.113.7").AsSlice()) {
		t.Fatal("m33 AllowedIP admitted a denied address")
	}
	if !filter.AllowedIP(mustAddr(t, "198.51.100.7").AsSlice()) {
		t.Fatal("m33 AllowedIP blocked an allowed address")
	}
	if !filter.AllowedIP(mustAddr(t, "127.0.0.1").AsSlice()) {
		t.Fatal("m33 AllowedIP blocked loopback")
	}

	// The libp2p gater applies the same policy to the control plane.
	counters := &Counters{}
	gater := NewGuardedGater(nil, filter, nil, counters, slog.New(slog.DiscardHandler))
	blocked := ma.StringCast("/ip4/203.0.113.7/tcp/6881")
	allowed := ma.StringCast("/ip4/198.51.100.7/tcp/6881")
	pid := peer.ID("m33-filter-peer")
	if gater.InterceptAddrDial(pid, blocked) {
		t.Fatal("m33 gater allowed a filtered outbound address")
	}
	if !gater.InterceptAddrDial(pid, allowed) {
		t.Fatal("m33 gater blocked an allowed outbound address")
	}
	if gater.InterceptAccept(testConnMultiaddrs{remote: blocked}) {
		t.Fatal("m33 gater allowed a filtered inbound address")
	}
	if !gater.InterceptAccept(testConnMultiaddrs{remote: allowed}) {
		t.Fatal("m33 gater blocked an allowed inbound address")
	}
	if counters.FilteredOutboundTotal() == 0 || counters.FilteredInboundTotal() == 0 {
		t.Fatalf("m33 filter counters = out:%d in:%d, want both > 0",
			counters.FilteredOutboundTotal(), counters.FilteredInboundTotal())
	}
}

func TestM33FilterLiveReload(t *testing.T) {
	filter, err := NewFilter(FilterDeny, nil, "inline", nil)
	if err != nil {
		t.Fatalf("m33 new filter: %v", err)
	}
	target := mustAddr(t, "203.0.113.7")
	if !filter.Allowed(target) {
		t.Fatal("m33 empty deny filter should allow everything")
	}
	prefixes, _ := ParseCIDRs([]string{"203.0.113.0/24"})
	if err := filter.Replace(FilterDeny, prefixes, "live"); err != nil {
		t.Fatalf("m33 filter replace: %v", err)
	}
	if filter.Allowed(target) {
		t.Fatal("m33 live reload did not take effect")
	}
	if got := len(filter.Snapshot().Entries); got != 1 {
		t.Fatalf("m33 snapshot entries = %d, want 1", got)
	}

	// An invalid reload keeps the previous snapshot: a half-applied list must
	// never admit an address.
	prefixes2, _ := ParseCIDRs([]string{"10.0.0.0/8"})
	if err := filter.Replace(FilterDeny, prefixes2, "good"); err != nil {
		t.Fatalf("m33 filter replace 2: %v", err)
	}
	// Simulate an unparsable mode: Replace must reject and keep 10.0.0.0/8 active.
	if err := filter.Replace(FilterMode("bogus"), prefixes2, "bad"); err == nil {
		t.Fatal("m33 invalid mode should be rejected")
	}
	if !filter.Allowed(mustAddr(t, "203.0.113.7")) {
		t.Fatal("m33 filter kept a stale deny after a rejected reload")
	}
	if filter.Allowed(mustAddr(t, "10.1.2.3")) {
		t.Fatal("m33 filter lost its previous snapshot after a rejected reload")
	}
	if snap := filter.Snapshot(); snap.LastError == "" {
		t.Fatal("m33 rejected reload should be reported in last_error")
	}
}

func TestM33IPFilterConfigValidation(t *testing.T) {
	if _, err := ParseFilterMode("bogus"); err == nil {
		t.Fatal("m33 invalid filter mode accepted")
	}
	if _, err := ParseCIDRs([]string{"not-a-cidr"}); err == nil {
		t.Fatal("m33 invalid CIDR accepted")
	}
	if _, err := ParseCIDRs([]string{"10.0.0.0/8", "10.0.0.0/8", "10.0.0.0/8", "10.0.0.0/8"}); err != nil {
		t.Fatalf("m33 valid CIDRs rejected: %v", err)
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "filter.txt")
	content := "# comment line\n\n192.0.2.0/24  # trailing comment\n198.51.100.0/24\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("m33 write cidr file: %v", err)
	}
	prefixes, err := LoadCIDRFile(path)
	if err != nil {
		t.Fatalf("m33 load cidr file: %v", err)
	}
	if len(prefixes) != 2 {
		t.Fatalf("m33 cidr file entries = %d, want 2", len(prefixes))
	}
	if _, err := LoadCIDRFile(filepath.Join(dir, "missing.txt")); err == nil {
		t.Fatal("m33 missing cidr file should fail closed")
	}
	badPath := filepath.Join(dir, "bad.txt")
	if err := os.WriteFile(badPath, []byte("999.1.1.1/40\n"), 0o600); err != nil {
		t.Fatalf("m33 write bad cidr file: %v", err)
	}
	if _, err := LoadCIDRFile(badPath); err == nil {
		t.Fatal("m33 unparsable cidr file should fail closed")
	}
}
