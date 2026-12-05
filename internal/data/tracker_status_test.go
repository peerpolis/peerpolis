package data

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
)

// m17TimeoutError is a hermetic net.Error whose Timeout() is true.
type m17TimeoutError struct{}

func (m17TimeoutError) Error() string   { return "i/o timeout" }
func (m17TimeoutError) Timeout() bool   { return true }
func (m17TimeoutError) Temporary() bool { return false }

// m17DialStub returns a fixed result without touching the network.
func m17DialStub(conn net.Conn, err error) func(context.Context, string, string) (net.Conn, error) {
	return func(context.Context, string, string) (net.Conn, error) {
		return conn, err
	}
}

// m17FixedClock returns an engine whose clock (and tracker registry clock) is frozen
// so snapshot values are exactly reproducible.
func m17FixedClock(t *testing.T, fixed time.Time) *SwarmEngine {
	t.Helper()
	engine := newM13Engine(t, nil, true)
	clock := func() time.Time { return fixed }
	engine.clock = clock
	engine.trackerStatus.clock = clock
	return engine
}

func TestM17NormalizeTrackerURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		raw            string
		wantScheme     string
		wantNormalized string
	}{
		{
			name:           "lowercases scheme and host and strips http default port",
			raw:            "HTTP://Tracker.Example:80/announce",
			wantScheme:     "http",
			wantNormalized: "http://tracker.example",
		},
		{
			name:           "strips https default port and drops query and fragment",
			raw:            "https://Tracker.Example:443/announce?x=1#frag",
			wantScheme:     "https",
			wantNormalized: "https://tracker.example",
		},
		{
			name:           "keeps non-default port",
			raw:            "https://Tracker.Example:8443/announce",
			wantScheme:     "https",
			wantNormalized: "https://tracker.example:8443",
		},
		{
			name:           "udp tracker",
			raw:            "UDP://Tracker.Example:6969/announce",
			wantScheme:     "udp",
			wantNormalized: "udp://tracker.example:6969",
		},
		{
			name:           "ws tracker strips ws default port",
			raw:            "WS://tracker.example:80/socket",
			wantScheme:     "ws",
			wantNormalized: "ws://tracker.example",
		},
		{
			name:           "wss tracker strips wss default port",
			raw:            "wss://tracker.example:443/socket",
			wantScheme:     "wss",
			wantNormalized: "wss://tracker.example",
		},
		{
			name:           "brackets IPv6 literal and strips default port",
			raw:            "http://[2001:DB8::1]:80/announce",
			wantScheme:     "http",
			wantNormalized: "http://[2001:db8::1]",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tracked := NormalizeTrackerURL(tc.raw)
			if tracked.Scheme != tc.wantScheme {
				t.Fatalf("Scheme = %q, want %q", tracked.Scheme, tc.wantScheme)
			}
			if tracked.Normalized != tc.wantNormalized {
				t.Fatalf("Normalized = %q, want %q", tracked.Normalized, tc.wantNormalized)
			}
			if tracked.Host != tc.wantNormalized {
				t.Fatalf("Host = %q, want %q", tracked.Host, tc.wantNormalized)
			}
			if tracked.Private {
				t.Fatalf("Private = true for non-credential tracker %q", tc.raw)
			}
			if strings.Contains(tracked.Normalized, "/announce") || strings.Contains(tracked.Normalized, "?") {
				t.Fatalf("Normalized retained path/query: %q", tracked.Normalized)
			}
			if len(tracked.ID) != 16 {
				t.Fatalf("ID length = %d, want 16 (%q)", len(tracked.ID), tracked.ID)
			}
			if strings.ToLower(tracked.ID) != tracked.ID || strings.Trim(tracked.ID, "0123456789abcdef") != "" {
				t.Fatalf("ID is not lowercase hex: %q", tracked.ID)
			}
			if again := NormalizeTrackerURL(tc.raw); again.ID != tracked.ID {
				t.Fatalf("ID is not stable: %q vs %q", tracked.ID, again.ID)
			}
		})
	}

	t.Run("ID is stable across case, default port, and query normalization", func(t *testing.T) {
		t.Parallel()
		a := NormalizeTrackerURL("HTTP://Tracker.Example:80/announce?x=1")
		b := NormalizeTrackerURL("http://tracker.example/announce")
		if a.ID != b.ID {
			t.Fatalf("normalized IDs differ: %q vs %q", a.ID, b.ID)
		}
	})

	t.Run("malformed and unsupported inputs are safe and redacted", func(t *testing.T) {
		t.Parallel()
		for _, raw := range []string{"", "   ", "not a tracker url", "://bad", "ftp://tracker.example/announce", "http://", "http://tracker.example:notaport/announce"} {
			tracked := NormalizeTrackerURL(raw)
			if tracked.Scheme != "other" {
				t.Fatalf("%q: Scheme = %q, want other", raw, tracked.Scheme)
			}
			if tracked.Host != "[redacted]" {
				t.Fatalf("%q: Host = %q, want [redacted]", raw, tracked.Host)
			}
			if !tracked.Private {
				t.Fatalf("%q: Private = false, want true", raw)
			}
			if len(tracked.ID) != 16 {
				t.Fatalf("%q: ID length = %d, want 16", raw, len(tracked.ID))
			}
			trimmed := strings.TrimSpace(raw)
			if trimmed != "" && strings.Contains(tracked.Normalized, trimmed) {
				t.Fatalf("%q leaked into Normalized %q", raw, tracked.Normalized)
			}
			if again := NormalizeTrackerURL(raw); again.ID != tracked.ID {
				t.Fatalf("%q: ID is not stable: %q vs %q", raw, tracked.ID, again.ID)
			}
		}
	})
}

func TestM17PrivateTrackerRedaction(t *testing.T) {
	t.Parallel()

	const (
		userinfoURL = "https://alice:s3cret@private.example/announce"
		passkeyPath = "https://private.example/announce/AAAA1111BBBB2222CCCC3333"
		queryToken  = "https://private.example/announce?passkey=deadbeefdeadbeef"
	)
	userinfo := NormalizeTrackerURL(userinfoURL)
	if !userinfo.Private {
		t.Fatal("userinfo tracker must be Private")
	}
	if userinfo.Scheme != "https" {
		t.Fatalf("Scheme = %q, want https", userinfo.Scheme)
	}
	if userinfo.Host != "https://[redacted]" {
		t.Fatalf("Host = %q, want https://[redacted]", userinfo.Host)
	}
	if len(userinfo.ID) != 16 {
		t.Fatalf("ID length = %d, want 16", len(userinfo.ID))
	}
	if again := NormalizeTrackerURL(userinfoURL); again.ID != userinfo.ID {
		t.Fatalf("userinfo tracker ID is not stable: %q vs %q", userinfo.ID, again.ID)
	}
	for _, leaked := range []string{"alice", "s3cret", "private.example/announce"} {
		if strings.Contains(userinfo.Normalized, leaked) || strings.Contains(userinfo.Host, leaked) {
			t.Fatalf("TrackedURL leaked %q: %+v", leaked, userinfo)
		}
	}

	pathTracked := NormalizeTrackerURL(passkeyPath)
	if !pathTracked.Private {
		t.Fatal("passkey-in-path tracker must be Private")
	}
	if pathTracked.Host != "https://private.example" {
		t.Fatalf("passkey-in-path Host = %q, want https://private.example", pathTracked.Host)
	}
	if again := NormalizeTrackerURL(passkeyPath); again.ID != pathTracked.ID {
		t.Fatalf("passkey-in-path tracker ID is not stable: %q vs %q", pathTracked.ID, again.ID)
	}

	queryTracked := NormalizeTrackerURL(queryToken)
	if !queryTracked.Private {
		t.Fatal("passkey query tracker must be Private")
	}

	// Recorded snapshots must never contain the raw URL, userinfo, or credentials.
	engine := newM13Engine(t, nil, true)
	mi := buildM13Metainfo(t, nil)
	hash := mi.HashInfoBytes().HexString()
	engine.recordTrackers(hash, [][]string{{userinfoURL, passkeyPath, queryToken}}, "metainfo", false)
	snapshots := engine.TrackerStatusSnapshots()
	if len(snapshots) != 3 {
		t.Fatalf("snapshot entries = %d, want 3 (%+v)", len(snapshots), snapshots)
	}
	for _, entry := range snapshots {
		if !entry.Private {
			t.Fatalf("entry not marked Private: %+v", entry)
		}
		for _, leaked := range []string{
			"alice", "s3cret", "AAAA1111BBBB2222CCCC3333", "deadbeefdeadbeef", "https://private.example/announce",
		} {
			for _, field := range []string{entry.InfoHashHex, entry.TrackerID, entry.Host, entry.Protocol, entry.Origin, entry.LastError} {
				if strings.Contains(field, leaked) {
					t.Fatalf("snapshot leaked %q in field %q: %+v", leaked, field, entry)
				}
			}
		}
		if entry.NextAnnounceEstimate != 0 {
			t.Fatalf("NextAnnounceEstimate = %d, want 0", entry.NextAnnounceEstimate)
		}
	}
}

func TestM17CategorizeTrackerError(t *testing.T) {
	t.Parallel()

	certVerificationErr := &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{name: "dns", err: &net.DNSError{Err: "no such host", Name: "tracker.invalid"}, want: "dns"},
		{name: "dns wrapped", err: fmt.Errorf("announce: %w", &net.DNSError{Err: "no such host", Name: "tracker.invalid"}), want: "dns"},
		{name: "context deadline", err: context.DeadlineExceeded, want: "timeout"},
		{name: "context deadline wrapped", err: fmt.Errorf("announce: %w", context.DeadlineExceeded), want: "timeout"},
		{name: "net timeout", err: m17TimeoutError{}, want: "timeout"},
		{name: "connection refused sentinel", err: syscall.ECONNREFUSED, want: "refused"},
		{name: "connection refused op error", err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, want: "refused"},
		{name: "connection refused syscall error", err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}, want: "refused"},
		{name: "tls record header", err: tls.RecordHeaderError{Msg: "first record does not look like a TLS handshake"}, want: "tls"},
		{name: "tls certificate verification", err: certVerificationErr, want: "tls"},
		{name: "x509 unknown authority", err: x509.UnknownAuthorityError{}, want: "tls"},
		{name: "url error wrapping x509 hostname error", err: &url.Error{Op: "Get", URL: "https://tracker.invalid", Err: x509.HostnameError{Certificate: &x509.Certificate{}, Host: "tracker.invalid"}}, want: "tls"},
		{name: "typed http status error", err: &TrackerHTTPStatusError{Code: 503}, want: "http_error"},
		{name: "http status text marker", err: errors.New("tracker announce returned HTTP status 503 Service Unavailable"), want: "http_error"},
		{name: "status code text marker", err: errors.New("unexpected status code 403"), want: "http_error"},
		{name: "unknown error", err: errors.New("some weird announce failure"), want: "unsupported"},
	}
	vocabulary := map[string]struct{}{"": {}, "dns": {}, "timeout": {}, "refused": {}, "tls": {}, "http_error": {}, "unsupported": {}}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := CategorizeTrackerError(tc.err)
			if got != tc.want {
				t.Fatalf("CategorizeTrackerError(%v) = %q, want %q", tc.err, got, tc.want)
			}
			if _, ok := vocabulary[got]; !ok {
				t.Fatalf("category %q is outside the fixed vocabulary", got)
			}
			if tc.err != nil && got != "" && strings.Contains(got, tc.err.Error()) {
				t.Fatalf("category %q leaked raw error text", got)
			}
		})
	}
}

func TestM17DialHookPreservesError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	engine := newM13Engine(t, nil, true)
	mi := buildM13Metainfo(t, nil)
	hash := mi.HashInfoBytes().HexString()
	engine.recordTrackers(hash, [][]string{{"http://tracker.example:6969/announce"}}, "metainfo", false)

	const rawAddr = "tracker.example:6969"
	sentinel := errors.New("dial tracker.example:6969 failed: token=top-secret")
	dialCalls := 0
	conn, err := engine.dialAndRecord(ctx, "tcp", rawAddr, func(context.Context, string, string) (net.Conn, error) {
		dialCalls++
		return nil, sentinel
	})
	if dialCalls != 1 {
		t.Fatalf("dial calls = %d, want 1", dialCalls)
	}
	if err != sentinel {
		t.Fatalf("dialAndRecord error = %v, want the exact sentinel object", err)
	}
	if conn != nil {
		t.Fatalf("dialAndRecord conn = %v, want nil", conn)
	}
	if got := engine.trackerStatus.dialObservationCount(); got != 1 {
		t.Fatalf("dial observations = %d, want exactly 1", got)
	}
	if hosts := engine.trackerStatus.dialObservationHosts(); len(hosts) != 1 || hosts[0] != "tracker.example" {
		t.Fatalf("dial observation hosts = %v, want [tracker.example] (host only, no port)", hosts)
	}

	snapshots := engine.TrackerStatusSnapshots()
	if len(snapshots) != 1 {
		t.Fatalf("snapshot entries = %d, want 1 (%+v)", len(snapshots), snapshots)
	}
	entry := snapshots[0]
	if entry.LastError != "unsupported" {
		t.Fatalf("LastError = %q, want unsupported", entry.LastError)
	}
	if entry.State != "error" {
		t.Fatalf("State = %q, want error", entry.State)
	}
	if entry.LastResultAt == 0 {
		t.Fatal("LastResultAt = 0, want the dial observation time")
	}
	for _, field := range []string{entry.InfoHashHex, entry.TrackerID, entry.Host, entry.Protocol, entry.Origin, entry.LastError} {
		for _, leaked := range []string{"token=top-secret", "top-secret"} {
			if strings.Contains(field, leaked) {
				t.Fatalf("snapshot leaked %q in field %q: %+v", leaked, field, entry)
			}
		}
	}
	// The raw dial address must never be stored as an observation; only the redacted
	// display host (scheme + host + port) is retained and the raw error text is absent.
	if strings.Contains(entry.LastError, rawAddr) {
		t.Fatalf("LastError leaked the raw dial address: %q", entry.LastError)
	}

	// A successful dial records a success observation without fabricating an announce.
	pipeClient, pipeServer := net.Pipe()
	defer func() { _ = pipeClient.Close() }()
	defer func() { _ = pipeServer.Close() }()
	successConn, err := engine.dialAndRecord(ctx, "tcp", rawAddr, m17DialStub(pipeClient, nil))
	if err != nil {
		t.Fatalf("successful dialAndRecord error = %v, want nil", err)
	}
	if successConn != pipeClient {
		t.Fatal("successful dialAndRecord must return the underlying connection unchanged")
	}
	if got := engine.trackerStatus.dialObservationCount(); got != 1 {
		t.Fatalf("dial observations after success = %d, want 1 (replaced in place)", got)
	}
	snapshots = engine.TrackerStatusSnapshots()
	if len(snapshots) != 1 {
		t.Fatalf("snapshot entries after success = %d, want 1", len(snapshots))
	}
	if snapshots[0].LastError != "" {
		t.Fatalf("LastError after success = %q, want empty", snapshots[0].LastError)
	}
	if snapshots[0].State != "idle" {
		t.Fatalf("State after success = %q, want idle", snapshots[0].State)
	}
	if snapshots[0].NextAnnounceEstimate != 0 {
		t.Fatalf("NextAnnounceEstimate = %d, want 0 (unknown, never fabricated)", snapshots[0].NextAnnounceEstimate)
	}
	if snapshots[0].LastResultAt == 0 {
		t.Fatal("LastResultAt = 0 after success observation")
	}

	// Only HTTP(S) TCP tracker dials are observed; UDP never flows through the hook.
	if _, err := engine.dialAndRecord(ctx, "udp", rawAddr, m17DialStub(nil, sentinel)); err != sentinel {
		t.Fatalf("udp dialAndRecord error = %v, want the exact sentinel object", err)
	}
	if got := engine.trackerStatus.dialObservationCount(); got != 1 {
		t.Fatalf("dial observations after udp = %d, want 1 (udp not observed)", got)
	}
}

func TestM17IsolatedSwarmsHaveNoTrackers(t *testing.T) {
	t.Parallel()

	engine := newM13Engine(t, nil, false)
	mi := buildM13Metainfo(t, nil)
	hash := mi.HashInfoBytes().HexString()

	// ISOLATED group swarms live on privateClient; hash ownership is the defensive guard.
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
	}
	spec.Trackers = nil
	spec.DisallowDataDownload = true
	spec.DisallowDataUpload = false
	if _, _, err := engine.privateClient.AddTorrentSpec(spec); err != nil {
		t.Fatalf("add private torrent: %v", err)
	}

	engine.recordTrackers(hash, [][]string{{"http://tracker.example/announce"}}, "metainfo", false)
	engine.recordTrackers(strings.ToUpper(hash), [][]string{{"http://tracker.example/announce"}}, "magnet", false)
	engine.recordTrackers("", [][]string{{"http://tracker.example/announce"}}, "request", false)
	engine.recordTrackers(strings.Repeat("0", 40), [][]string{{"http://tracker.example/announce"}}, "config", true)
	engine.recordTrackers("not-a-hash", [][]string{{"http://tracker.example/announce"}}, "metainfo", false)

	if got := engine.trackerStatus.entryCount(); got != 0 {
		t.Fatalf("private/ISOLATED registry entries = %d, want 0", got)
	}
	if snapshots := engine.TrackerStatusSnapshots(); len(snapshots) != 0 {
		t.Fatalf("private/ISOLATED snapshots = %+v, want none", snapshots)
	}

	// A video external public/hybrid hash is recordable and derives honest state.
	externalHash := sha256.Sum256([]byte("m17-external-public-hash"))
	externalHex := hex.EncodeToString(externalHash[:])
	engine.recordTrackers(externalHex, [][]string{{"udp://public.example:6969/announce"}}, "magnet", false)
	snapshots := engine.TrackerStatusSnapshots()
	if len(snapshots) != 1 {
		t.Fatalf("external snapshots = %d, want 1 (%+v)", len(snapshots), snapshots)
	}
	entry := snapshots[0]
	if entry.InfoHashHex != externalHex {
		t.Fatalf("InfoHashHex = %q, want %q", entry.InfoHashHex, externalHex)
	}
	if entry.Origin != "magnet" || entry.Protocol != "udp" {
		t.Fatalf("entry origin/protocol = %q/%q, want magnet/udp", entry.Origin, entry.Protocol)
	}
	if entry.State != "idle" {
		t.Fatalf("State = %q, want idle", entry.State)
	}
	if entry.SwarmPeers != 0 || entry.SwarmSeeders != 0 {
		t.Fatalf("swarm counts = %d/%d, want 0/0", entry.SwarmPeers, entry.SwarmSeeders)
	}
	if entry.NextAnnounceEstimate != 0 {
		t.Fatalf("NextAnnounceEstimate = %d, want 0", entry.NextAnnounceEstimate)
	}
}

func TestM17TrackerStateDerivation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		disabled  bool
		lastError string
		peers     uint32
		want      string
	}{
		{name: "disabled injected fallback", disabled: true, want: "disabled"},
		{name: "disabled wins over error observation", disabled: true, lastError: "timeout", want: "disabled"},
		{name: "idle without peers or error", want: "idle"},
		{name: "active with peers", peers: 3, want: "active"},
		{name: "error without peers", lastError: "refused", want: "error"},
		{name: "active wins over stale error when peers exist", lastError: "refused", peers: 2, want: "active"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := deriveTrackerState(tc.disabled, tc.lastError, tc.peers); got != tc.want {
				t.Fatalf("deriveTrackerState(%v, %q, %d) = %q, want %q", tc.disabled, tc.lastError, tc.peers, got, tc.want)
			}
		})
	}
}

func TestM17TrackerEntryFieldsAndTiers(t *testing.T) {
	t.Parallel()

	fixed := time.Unix(1_700_000_000, 0).UTC()
	engine := m17FixedClock(t, fixed)
	hash := strings.Repeat("ab", 32) // 64-char v2 hex
	engine.recordTrackers(hash, [][]string{
		{"udp://tracker.example:6969/announce"},
		{"https://tier-one.example/announce"},
	}, "magnet", false)

	snapshots := engine.TrackerStatusSnapshots()
	if len(snapshots) != 2 {
		t.Fatalf("snapshot entries = %d, want 2 (%+v)", len(snapshots), snapshots)
	}
	first, second := snapshots[0], snapshots[1]
	if first.Tier != 0 || first.Protocol != "udp" || first.Host != "udp://tracker.example:6969" {
		t.Fatalf("tier 0 entry = %+v", first)
	}
	if second.Tier != 1 || second.Protocol != "https" || second.Host != "https://tier-one.example" {
		t.Fatalf("tier 1 entry = %+v", second)
	}
	for _, entry := range snapshots {
		if entry.InfoHashHex != hash {
			t.Fatalf("InfoHashHex = %q, want %q", entry.InfoHashHex, hash)
		}
		if entry.Origin != "magnet" {
			t.Fatalf("Origin = %q, want magnet", entry.Origin)
		}
		if entry.State != "idle" {
			t.Fatalf("State = %q, want idle", entry.State)
		}
		if entry.Injected || entry.Private {
			t.Fatalf("unexpected Injected/Private flags: %+v", entry)
		}
		if entry.LastResultAt != fixed.Unix() {
			t.Fatalf("LastResultAt = %d, want %d (config record time)", entry.LastResultAt, fixed.Unix())
		}
		if entry.NextAnnounceEstimate != 0 {
			t.Fatalf("NextAnnounceEstimate = %d, want 0", entry.NextAnnounceEstimate)
		}
	}
}

func TestM17TrackerSnapshotsBoundedSortedAndDeterministic(t *testing.T) {
	t.Parallel()

	fixed := time.Unix(1_700_000_000, 0).UTC()
	clock := func() time.Time { return fixed }

	registry := newTrackerStatusRegistry(clock)
	records := make([]trackerStatusRecord, 0, maxTrackerStatusEntries+300)
	sharedHash := strings.Repeat("cd", 32)
	for i := 0; i < maxTrackerStatusEntries+300; i++ {
		tracked := NormalizeTrackerURL(fmt.Sprintf("http://tracker-%04d.example/announce", i))
		records = append(records, trackerStatusRecord{
			entry: TrackerStatusEntry{
				InfoHashHex: sharedHash,
				TrackerID:   tracked.ID,
				Host:        tracked.Host,
				Protocol:    tracked.Scheme,
				Tier:        uint32(i % 4),
				Origin:      "metainfo",
			},
			recordedAt: fixed,
		})
	}
	registry.record(records, fixed)
	if got := registry.entryCount(); got != maxTrackerStatusEntries {
		t.Fatalf("bounded registry entries = %d, want %d", got, maxTrackerStatusEntries)
	}

	// Engine-level ordering is by (InfoHashHex, Tier, Host, TrackerID) and stable.
	engine := m17FixedClock(t, fixed)
	hashA := strings.Repeat("aa", 32)
	hashB := strings.Repeat("bb", 32)
	engine.recordTrackers(hashB, [][]string{{"http://b2.example/announce"}, {"http://b1.example/announce"}}, "config", true)
	engine.recordTrackers(hashA, [][]string{{"http://a1.example/announce"}}, "metainfo", false)
	engine.recordTrackers(hashA, [][]string{{"http://a0.example/announce"}}, "request", false)

	first := engine.TrackerStatusSnapshots()
	second := engine.TrackerStatusSnapshots()
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("snapshots are not deterministic:\nfirst=%+v\nsecond=%+v", first, second)
	}
	wantOrder := []struct {
		hash string
		host string
		tier uint32
	}{
		{hashA, "http://a0.example", 0},
		{hashA, "http://a1.example", 0},
		{hashB, "http://b2.example", 0},
		{hashB, "http://b1.example", 1},
	}
	if len(first) != len(wantOrder) {
		t.Fatalf("snapshot entries = %d, want %d (%+v)", len(first), len(wantOrder), first)
	}
	for i, want := range wantOrder {
		if first[i].InfoHashHex != want.hash || first[i].Host != want.host || first[i].Tier != want.tier {
			t.Fatalf("entry[%d] = %+v, want hash=%s host=%s tier=%d", i, first[i], want.hash, want.host, want.tier)
		}
	}
	for _, entry := range first {
		if entry.NextAnnounceEstimate != 0 {
			t.Fatalf("NextAnnounceEstimate = %d, want 0", entry.NextAnnounceEstimate)
		}
		if entry.LastResultAt != fixed.Unix() {
			t.Fatalf("LastResultAt = %d, want %d", entry.LastResultAt, fixed.Unix())
		}
	}

	// A fresh engine has no tracker entries.
	if snapshots := newM13Engine(t, nil, false).TrackerStatusSnapshots(); snapshots != nil {
		t.Fatalf("empty engine snapshots = %+v, want nil", snapshots)
	}
}

func TestM17TrackerStatusTTLEviction(t *testing.T) {
	t.Parallel()

	fixed := time.Unix(1_700_000_000, 0).UTC()
	clock := func() time.Time { return fixed }
	hash := strings.Repeat("ef", 32)
	tracked := NormalizeTrackerURL("http://ttl.example/announce")
	newRegistry := func() *trackerStatusRegistry {
		registry := newTrackerStatusRegistry(clock)
		registry.record([]trackerStatusRecord{{
			entry: TrackerStatusEntry{
				InfoHashHex: hash,
				TrackerID:   tracked.ID,
				Host:        tracked.Host,
				Protocol:    tracked.Scheme,
				Origin:      "metainfo",
			},
			recordedAt: fixed,
		}}, fixed)
		return registry
	}

	// Within the TTL the record is retained even without a live swarm.
	registry := newRegistry()
	if views := registry.snapshot(fixed.Add(trackerStatusTTL-time.Second), func(string) bool { return false }); len(views) != 1 {
		t.Fatalf("entry evicted before TTL: %+v", views)
	}
	// Past the TTL with no live swarm the record is evicted.
	if views := registry.snapshot(fixed.Add(trackerStatusTTL+time.Second), func(string) bool { return false }); len(views) != 0 {
		t.Fatalf("stale no-swarm entry survived TTL: %+v", views)
	}
	if got := registry.entryCount(); got != 0 {
		t.Fatalf("registry entries after TTL eviction = %d, want 0", got)
	}

	// Past the TTL with a live swarm the record is retained.
	liveRegistry := newRegistry()
	if views := liveRegistry.snapshot(fixed.Add(trackerStatusTTL+time.Second), func(string) bool { return true }); len(views) != 1 {
		t.Fatalf("live-swarm entry evicted: %+v", views)
	}
}

func TestM17ExternalTrackerOriginsAndSuppressedFallback(t *testing.T) {
	t.Parallel()

	const (
		fallbackURL = "http://127.0.0.1:1/fallback"
		requestURL  = "http://127.0.0.1:1/request"
	)
	engine := newM13Engine(t, []string{fallbackURL}, true)

	// Case 1: request trackers exist, so the configured fallback is suppressed and
	// must be recorded as injected + not applied ("disabled").
	requestMI := buildM13Metainfo(t, nil)
	requestHash := requestMI.HashInfoBytes().HexString()
	parsed, err := engine.parseExternalTorrentSpec(ExternalTorrentRequest{
		InfoHash: requestHash,
		Trackers: []string{requestURL},
	})
	if err != nil {
		t.Fatalf("parse request trackers: %v", err)
	}
	if len(parsed.suppressedFallbackTrackers) != 1 || parsed.suppressedFallbackTrackers[0] != fallbackURL {
		t.Fatalf("suppressedFallbackTrackers = %v, want [%s]", parsed.suppressedFallbackTrackers, fallbackURL)
	}
	if _, isNew, err := engine.addExternalPublicTorrent(parsed.spec, parsed); err != nil || !isNew {
		t.Fatalf("add request-tracker torrent: isNew=%v err=%v", isNew, err)
	}

	// Case 2: no request/spec trackers, so the configured fallback is applied and
	// recorded as injected config.
	fallbackMI := buildM13Metainfo(t, nil)
	fallbackHash := fallbackMI.HashInfoBytes().HexString()
	parsedFallback, err := engine.parseExternalTorrentSpec(ExternalTorrentRequest{InfoHash: fallbackHash})
	if err != nil {
		t.Fatalf("parse fallback: %v", err)
	}
	if len(parsedFallback.fallbackTrackerTiers) != 1 || parsedFallback.fallbackTrackerTiers[0][0] != fallbackURL {
		t.Fatalf("fallbackTrackerTiers = %v, want [%s]", parsedFallback.fallbackTrackerTiers, fallbackURL)
	}
	if _, isNew, err := engine.addExternalPublicTorrent(parsedFallback.spec, parsedFallback); err != nil || !isNew {
		t.Fatalf("add fallback torrent: isNew=%v err=%v", isNew, err)
	}

	snapshots := engine.TrackerStatusSnapshots()
	if len(snapshots) != 3 {
		t.Fatalf("snapshot entries = %d, want 3 (%+v)", len(snapshots), snapshots)
	}
	byKey := make(map[string]TrackerStatusEntry, len(snapshots))
	for _, entry := range snapshots {
		byKey[entry.InfoHashHex+"|"+entry.Host+"|"+entry.Origin] = entry
	}
	const sanitizedLocalHost = "http://127.0.0.1:1"
	requestEntry, ok := byKey[requestHash+"|"+sanitizedLocalHost+"|request"]
	if !ok {
		t.Fatalf("missing request-origin tracker entry: %+v", snapshots)
	}
	if requestEntry.Injected || requestEntry.Private {
		t.Fatalf("request entry flags = %+v", requestEntry)
	}
	disabledEntry, ok := byKey[requestHash+"|"+sanitizedLocalHost+"|config"]
	if !ok {
		t.Fatalf("missing disabled fallback entry: %+v", snapshots)
	}
	if !disabledEntry.Injected {
		t.Fatalf("suppressed fallback must be Injected: %+v", disabledEntry)
	}
	if disabledEntry.State != "disabled" {
		t.Fatalf("suppressed fallback State = %q, want disabled", disabledEntry.State)
	}
	if disabledEntry.LastError != "" {
		t.Fatalf("disabled fallback LastError = %q, want empty", disabledEntry.LastError)
	}
	appliedEntry, ok := byKey[fallbackHash+"|"+sanitizedLocalHost+"|config"]
	if !ok {
		t.Fatalf("missing applied fallback entry: %+v", snapshots)
	}
	if !appliedEntry.Injected {
		t.Fatalf("applied fallback must be Injected: %+v", appliedEntry)
	}
	switch appliedEntry.State {
	case "idle", "active", "error":
	default:
		t.Fatalf("applied fallback State = %q, outside active/idle/error", appliedEntry.State)
	}
}
