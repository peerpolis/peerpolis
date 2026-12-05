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
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
)

// Milestone 17 tracker diagnostics: a bounded, sanitized registry of the trackers
// configured for external public / hybrid swarms. The registry never stores raw
// tracker URLs, paths, query strings, userinfo, credentials, or raw error text:
// entries only carry a redacted display host, a stable truncated SHA-256 tracker
// ID, the announce scheme, and a fixed transport-error vocabulary.

const (
	// maxTrackerStatusEntries is the hard upper bound of the diagnostics tracker
	// set exposed by TrackerStatusSnapshots (matches the protobuf page bound).
	maxTrackerStatusEntries = 2048
	// trackerStatusTTL bounds how long a tracker observation is retained after its
	// swarm disappeared. Entries with a live swarm are never TTL-evicted.
	trackerStatusTTL = time.Hour
	// maxTrackerDialObservations bounds the host-keyed dial-observation cache.
	maxTrackerDialObservations = 2048
)

// TrackerStatusEntry mirrors diag.TrackerTelemetryEntry exactly (same fields,
// order, and types) so node wiring can adapt the two without reflection.
//
// NextAnnounceEstimate is ALWAYS 0 in Milestone 17: anacrolix/torrent v1.63.0
// exposes no announce scheduler, and the milestone contract forbids fabricating
// an estimate. LastError is limited to the CategorizeTrackerError vocabulary.
// State is derived at snapshot time from sanitized observations plus swarm-level
// peer counts; it is never persisted as a raw client state.
type TrackerStatusEntry struct {
	InfoHashHex          string
	TrackerID            string
	Host                 string
	Protocol             string // "http"|"https"|"udp"|"ws"|"wss"|"other"
	Tier                 uint32
	Origin               string // "metainfo"|"magnet"|"request"|"config"
	State                string // "active"|"idle"|"error"|"disabled"
	LastResultAt         int64
	LastError            string
	NextAnnounceEstimate int64
	SwarmSeeders         uint32
	SwarmPeers           uint32
	Private              bool
	Injected             bool
}

// TrackedURL is the offline, sanitized classification of one tracker announce URL.
//
//   - Normalized is scheme://host[:port] only (lowercase scheme/host, default port
//     removed, no path/query/fragment, never userinfo).
//   - Scheme is "http"|"https"|"udp"|"ws"|"wss"|"other".
//   - Host is the operator-facing display form scheme://host[:port]; when userinfo
//     is present it is scheme://[redacted] and Private is true.
//   - ID is hex(SHA-256(canonical))[:16] where canonical is scheme://host[:port] +
//     path-without-query (default-port normalized). It is stable for the same
//     tracker across requests and never contains the raw URL or a credential.
//   - Private is true when userinfo is present or the URL carries a credential-like
//     token (credential query key or a >= 16-character alphanumeric path segment,
//     the typical announce passkey form).
type TrackedURL struct {
	Normalized string
	Scheme     string
	Host       string
	ID         string
	Private    bool
}

// trackerDefaultPorts lists the default ports stripped from Normalized/Host. UDP
// trackers conventionally carry an explicit port and have no default here.
var trackerDefaultPorts = map[string]string{
	"http":  "80",
	"https": "443",
	"ws":    "80",
	"wss":   "443",
}

// trackerCredentialQueryKeys are query keys that carry announce credentials.
var trackerCredentialQueryKeys = map[string]struct{}{
	"passkey": {},
	"token":   {},
	"key":     {},
	"auth":    {},
	"api_key": {},
	"apikey":  {},
}

// trackerIDPrefix is the sanitized canonical form used for inputs that cannot be
// safely parsed into scheme://host[:port]. Every malformed/unsupported tracker maps
// to this stable ID and never echoes its own text.
const trackerIDPrefix = "other://[redacted]"

// NormalizeTrackerURL classifies a raw tracker announce URL without any network,
// DNS, or dial side effect, and without retaining the raw URL, path, query,
// userinfo, or token. Malformed, empty, and unsupported inputs never panic and are
// returned as Scheme "other", Host "[redacted]", Private true with a stable ID.
func NormalizeTrackerURL(raw string) TrackedURL {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, "\x00\r\n") {
		return malformedTrackedURL()
	}
	u, err := url.Parse(trimmed)
	if err != nil || u == nil {
		return malformedTrackedURL()
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	hostname := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if !isSupportedTrackerScheme(scheme) || hostname == "" {
		return malformedTrackedURL()
	}

	port := strings.TrimSpace(u.Port())
	if def, ok := trackerDefaultPorts[scheme]; ok && port == def {
		port = ""
	}
	authority := trackerAuthority(hostname, port)

	private := u.User != nil
	if !private {
		private = trackerURLHasCredentialLikeToken(u)
	}

	normalized := scheme + "://" + authority
	displayHost := normalized
	canonicalHost := authority
	if u.User != nil {
		// Never retain userinfo anywhere: redact it in both the display and the
		// canonical form used for the stable ID.
		displayHost = scheme + "://[redacted]"
		canonicalHost = "[redacted]"
	}
	canonical := scheme + "://" + canonicalHost + canonicalTrackerPath(u)

	return TrackedURL{
		Normalized: normalized,
		Scheme:     scheme,
		Host:       displayHost,
		ID:         trackerIDForCanonical(canonical),
		Private:    private,
	}
}

func malformedTrackedURL() TrackedURL {
	return TrackedURL{
		Normalized: trackerIDPrefix,
		Scheme:     "other",
		Host:       "[redacted]",
		ID:         trackerIDForCanonical(trackerIDPrefix),
		Private:    true,
	}
}

func isSupportedTrackerScheme(scheme string) bool {
	switch scheme {
	case "http", "https", "udp", "ws", "wss":
		return true
	default:
		return false
	}
}

// trackerAuthority renders a lowercase host[:port] authority, bracketing IPv6
// literals and omitting an empty/default port.
func trackerAuthority(hostname, port string) string {
	if port != "" {
		return net.JoinHostPort(hostname, port)
	}
	if strings.Contains(hostname, ":") {
		return "[" + hostname + "]"
	}
	return hostname
}

// canonicalTrackerPath returns the escaped path without query/fragment. An empty
// or root path canonicalizes to no suffix so "http://host" and "http://host/" are
// the same tracker.
func canonicalTrackerPath(u *url.URL) string {
	if u == nil {
		return ""
	}
	p := u.EscapedPath()
	if p == "" || p == "/" {
		return ""
	}
	return p
}

// trackerURLHasCredentialLikeToken reports whether a tracker URL carries a
// credential-like token in its query or path. Only the boolean is retained; the
// token itself is never stored.
func trackerURLHasCredentialLikeToken(u *url.URL) bool {
	if u == nil {
		return false
	}
	for key := range u.Query() {
		if _, ok := trackerCredentialQueryKeys[strings.ToLower(strings.TrimSpace(key))]; ok {
			return true
		}
	}
	for _, segment := range strings.Split(u.Path, "/") {
		segment = strings.TrimSpace(segment)
		if len(segment) < 16 {
			continue
		}
		alnum := true
		for i := 0; i < len(segment); i++ {
			c := segment[i]
			if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
				alnum = false
				break
			}
		}
		if alnum {
			return true
		}
	}
	return false
}

// trackerIDForCanonical hashes a sanitized canonical form into a stable 16-character
// lowercase hex tracker ID.
func trackerIDForCanonical(canonical string) string {
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:])[:16]
}

// Fixed tracker transport-error vocabulary. The raw error text is never exposed.
const (
	trackerErrorDNS         = "dns"
	trackerErrorTimeout     = "timeout"
	trackerErrorRefused     = "refused"
	trackerErrorTLS         = "tls"
	trackerErrorHTTP        = "http_error"
	trackerErrorUnsupported = "unsupported"
)

// TrackerHTTPStatusError is the typed HTTP announce status failure classified as
// "http_error". Its text may include the numeric status code but the diagnostics
// registry only ever stores the fixed category.
type TrackerHTTPStatusError struct {
	Code int
}

// Error implements error.
func (e *TrackerHTTPStatusError) Error() string {
	return fmt.Sprintf("tracker announce failed with http status %d", e.Code)
}

var trackerHTTPStatusCodePattern = regexp.MustCompile(`\b[45][0-9]{2}\b`)

// trackerHTTPStatusMarkers are case-insensitive textual markers of an HTTP status
// failure produced by arbitrary tracker/transport implementations.
var trackerHTTPStatusMarkers = []string{
	"http status",
	"status code",
	"unexpected status",
	"bad status",
	"response status",
	"http error",
	"non-2xx",
	"non-200",
}

// CategorizeTrackerError maps a tracker dial/announce error to the fixed Milestone
// 17 vocabulary: "dns", "timeout", "refused", "tls", "http_error", "unsupported",
// or "" for nil. The raw error text is classified internally and never returned.
func CategorizeTrackerError(err error) string {
	if err == nil {
		return ""
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return trackerErrorDNS
	}

	if errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) {
		return trackerErrorTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return trackerErrorTimeout
	}

	if errors.Is(err, syscall.ECONNREFUSED) {
		return trackerErrorRefused
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && errors.Is(opErr.Err, syscall.ECONNREFUSED) {
		return trackerErrorRefused
	}

	if isTrackerTLSError(err) {
		return trackerErrorTLS
	}

	if isTrackerHTTPStatusError(err) {
		return trackerErrorHTTP
	}

	return trackerErrorUnsupported
}

// isTrackerTLSError detects TLS handshake and certificate-verification failures,
// including those wrapped by *url.Error or *tls.CertificateVerificationError.
func isTrackerTLSError(err error) bool {
	var certVerificationErr *tls.CertificateVerificationError
	if errors.As(err, &certVerificationErr) {
		return true
	}
	var recordHeaderErr tls.RecordHeaderError
	if errors.As(err, &recordHeaderErr) {
		return true
	}
	var unknownAuthority x509.UnknownAuthorityError
	if errors.As(err, &unknownAuthority) {
		return true
	}
	var certificateInvalid x509.CertificateInvalidError
	if errors.As(err, &certificateInvalid) {
		return true
	}
	var hostnameErr x509.HostnameError
	if errors.As(err, &hostnameErr) {
		return true
	}
	var systemRootsErr x509.SystemRootsError
	if errors.As(err, &systemRootsErr) {
		return true
	}
	var insecureAlgorithm x509.InsecureAlgorithmError
	if errors.As(err, &insecureAlgorithm) {
		return true
	}
	var constraintViolation x509.ConstraintViolationError
	if errors.As(err, &constraintViolation) {
		return true
	}
	var unhandledCriticalExtension x509.UnhandledCriticalExtension
	if errors.As(err, &unhandledCriticalExtension) {
		return true
	}
	return false
}

// isTrackerHTTPStatusError detects tracker announce HTTP status failures either via
// the typed TrackerHTTPStatusError or via textual HTTP status markers.
func isTrackerHTTPStatusError(err error) bool {
	var statusErr *TrackerHTTPStatusError
	if errors.As(err, &statusErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range trackerHTTPStatusMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return strings.Contains(msg, "status") && trackerHTTPStatusCodePattern.MatchString(msg)
}

// trackerStatusRecordKey is the registry identity of one tracker entry.
type trackerStatusRecordKey struct {
	infoHashHex string
	trackerID   string
}

// trackerStatusRecord is the sanitized stored state of one tracker configuration.
type trackerStatusRecord struct {
	entry      TrackerStatusEntry
	recordedAt time.Time
	// disabled marks an injected fallback that was intentionally not applied.
	disabled bool
}

// trackerDialObservation is one sanitized dial result keyed by hostname only.
type trackerDialObservation struct {
	at  time.Time
	err string // fixed CategorizeTrackerError vocabulary; "" on success
}

// trackerStatusView is one snapshot record with dial observations merged but
// swarm-level stats still pending.
type trackerStatusView struct {
	entry    TrackerStatusEntry
	disabled bool
}

// trackerStatusRegistry is the bounded, race-safe tracker status registry owned by
// SwarmEngine. It stores sanitized entries only (never raw URLs or raw errors).
type trackerStatusRegistry struct {
	mu      sync.Mutex
	clock   func() time.Time
	entries map[trackerStatusRecordKey]*trackerStatusRecord
	dials   map[string]trackerDialObservation
}

func newTrackerStatusRegistry(clock func() time.Time) *trackerStatusRegistry {
	if clock == nil {
		clock = time.Now
	}
	return &trackerStatusRegistry{
		clock:   clock,
		entries: make(map[trackerStatusRecordKey]*trackerStatusRecord),
		dials:   make(map[string]trackerDialObservation),
	}
}

// trackerConfigurableOrigins is the closed set of tracker provenance values.
var trackerConfigurableOrigins = map[string]struct{}{
	"metainfo": {},
	"magnet":   {},
	"request":  {},
	"config":   {},
}

// normalizeTrackerOrigin clamps provenance to the closed vocabulary.
func normalizeTrackerOrigin(origin string) string {
	origin = strings.ToLower(strings.TrimSpace(origin))
	if _, ok := trackerConfigurableOrigins[origin]; ok {
		return origin
	}
	return "metainfo"
}

// recordTrackers records the trackers of one external public swarm tier list,
// sanitized and deduplicated by (info_hash_hex, tracker_id). Empty/zero info hashes
// and hashes owned by privateClient (ISOLATED/private group swarms) are rejected.
func (e *SwarmEngine) recordTrackers(infoHashHex string, tiers [][]string, origin string, injected bool) {
	e.recordTrackersWithState(infoHashHex, tiers, origin, injected, true)
}

// recordTrackersWithState is the internal variant. applied=false marks an injected
// fallback that was intentionally skipped; such entries derive State "disabled" so
// operators can see why a configured fallback was not used.
func (e *SwarmEngine) recordTrackersWithState(infoHashHex string, tiers [][]string, origin string, injected, applied bool) {
	if e == nil || e.trackerStatus == nil {
		return
	}
	hash := normalizeTrackerInfoHashHex(infoHashHex)
	if hash == "" {
		return
	}
	// Defensive guard: never record trackers for a hash owned by privateClient
	// (ISOLATED/private group swarms), mirroring parseExternalTorrentSpec.
	if e.trackerHashOwnedByPrivateClient(hash) {
		return
	}
	origin = normalizeTrackerOrigin(origin)
	now := e.trackerStatus.clock()

	records := make([]trackerStatusRecord, 0, len(tiers))
	for tierIndex, tier := range tiers {
		for _, raw := range tier {
			tracked := NormalizeTrackerURL(raw)
			if tracked.ID == "" {
				continue
			}
			records = append(records, trackerStatusRecord{
				entry: TrackerStatusEntry{
					InfoHashHex:          hash,
					TrackerID:            tracked.ID,
					Host:                 tracked.Host,
					Protocol:             tracked.Scheme,
					Tier:                 uint32(tierIndex),
					Origin:               origin,
					State:                "",
					LastResultAt:         0,
					LastError:            "",
					NextAnnounceEstimate: 0,
					SwarmSeeders:         0,
					SwarmPeers:           0,
					Private:              tracked.Private,
					Injected:             injected,
				},
				recordedAt: now,
				disabled:   !applied,
			})
		}
	}
	if len(records) == 0 {
		return
	}
	e.trackerStatus.record(records, now)
}

// record inserts or refreshes sanitized records and enforces the hard bound. An
// existing (info_hash, tracker_id) entry keeps its first-seen identity metadata
// (host/protocol/tier/origin/injected/private) and refreshes the observation time.
func (r *trackerStatusRegistry) record(records []trackerStatusRecord, now time.Time) {
	if r == nil || len(records) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.entries == nil {
		r.entries = make(map[trackerStatusRecordKey]*trackerStatusRecord)
	}
	if now.IsZero() {
		now = r.clock()
	}
	for i := range records {
		rec := records[i]
		key := trackerStatusRecordKey{infoHashHex: rec.entry.InfoHashHex, trackerID: rec.entry.TrackerID}
		if prev, ok := r.entries[key]; ok {
			prev.recordedAt = now
			prev.disabled = rec.disabled
			continue
		}
		copied := rec
		r.entries[key] = &copied
	}
	for len(r.entries) > maxTrackerStatusEntries {
		r.evictOldestLocked()
	}
}

// evictOldestLocked drops the oldest record, with a deterministic key tie-break.
func (r *trackerStatusRegistry) evictOldestLocked() {
	var oldestKey trackerStatusRecordKey
	var oldestAt time.Time
	found := false
	for key, rec := range r.entries {
		if rec == nil {
			delete(r.entries, key)
			continue
		}
		if !found || rec.recordedAt.Before(oldestAt) ||
			(rec.recordedAt.Equal(oldestAt) && trackerStatusRecordKeyLess(key, oldestKey)) {
			oldestKey = key
			oldestAt = rec.recordedAt
			found = true
		}
	}
	if found {
		delete(r.entries, oldestKey)
	}
}

// evictTrackerStatusByInfoHash drops every tracker record for one info hash.
func (r *trackerStatusRegistry) evictInfoHash(infoHashHex string) {
	if r == nil {
		return
	}
	hash := strings.ToLower(strings.TrimSpace(infoHashHex))
	if hash == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for key := range r.entries {
		if key.infoHashHex == hash {
			delete(r.entries, key)
		}
	}
}

// noteDial stores one sanitized dial observation keyed by hostname. The raw
// host:port, URL, and raw error text are never retained.
func (r *trackerStatusRegistry) noteDial(host, category string, at time.Time) {
	if r == nil || host == "" {
		return
	}
	if category != "" {
		switch category {
		case trackerErrorDNS, trackerErrorTimeout, trackerErrorRefused,
			trackerErrorTLS, trackerErrorHTTP, trackerErrorUnsupported:
		default:
			category = trackerErrorUnsupported
		}
	}
	if at.IsZero() {
		at = r.clock()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dials == nil {
		r.dials = make(map[string]trackerDialObservation)
	}
	r.dials[host] = trackerDialObservation{at: at, err: category}
	for len(r.dials) > maxTrackerDialObservations {
		r.evictOldestDialLocked()
	}
}

// evictOldestDialLocked bounds the dial-observation cache.
func (r *trackerStatusRegistry) evictOldestDialLocked() {
	oldestHost := ""
	var oldestAt time.Time
	found := false
	for host, obs := range r.dials {
		if !found || obs.at.Before(oldestAt) || (obs.at.Equal(oldestAt) && host < oldestHost) {
			oldestHost = host
			oldestAt = obs.at
			found = true
		}
	}
	if found {
		delete(r.dials, oldestHost)
	}
}

// snapshot returns every retained record with dial observations merged and expired
// observations pruned. It evicts entries that (a) have no live swarm and (b) are
// older than trackerStatusTTL, then drops expired dial observations. The isLive
// callback must be a non-blocking lookup.
func (r *trackerStatusRegistry) snapshot(now time.Time, isLive func(string) bool) []trackerStatusView {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	for host, obs := range r.dials {
		if now.Sub(obs.at) >= trackerStatusTTL {
			delete(r.dials, host)
		}
	}
	for key, rec := range r.entries {
		if rec == nil {
			delete(r.entries, key)
			continue
		}
		if now.Sub(rec.recordedAt) < trackerStatusTTL {
			continue
		}
		if isLive != nil && isLive(key.infoHashHex) {
			continue
		}
		delete(r.entries, key)
	}
	if len(r.entries) == 0 {
		return nil
	}

	views := make([]trackerStatusView, 0, len(r.entries))
	for _, rec := range r.entries {
		if rec == nil {
			continue
		}
		entry := rec.entry
		// Milestone 17 contract: the announce estimate is unknown, never fabricated.
		entry.NextAnnounceEstimate = 0
		lastObserved := rec.recordedAt
		if !rec.disabled {
			if dialHost := trackerEntryDialHost(entry.Host); dialHost != "" {
				if obs, ok := r.dials[dialHost]; ok {
					entry.LastError = obs.err
					if obs.at.After(lastObserved) {
						lastObserved = obs.at
					}
				}
			}
		}
		if !lastObserved.IsZero() {
			entry.LastResultAt = lastObserved.Unix()
			if entry.LastResultAt < 0 {
				entry.LastResultAt = 0
			}
		}
		views = append(views, trackerStatusView{entry: entry, disabled: rec.disabled})
	}
	return views
}

// entryCount reports the retained record count. Test-only helper.
func (r *trackerStatusRegistry) entryCount() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

// dialObservationCount reports the retained dial observation count. Test-only helper.
func (r *trackerStatusRegistry) dialObservationCount() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.dials)
}

// dialObservationHosts returns the sanitized host keys of the dial observation
// cache. Test-only helper.
func (r *trackerStatusRegistry) dialObservationHosts() []string {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	hosts := make([]string, 0, len(r.dials))
	for host := range r.dials {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)
	return hosts
}

// defaultTrackerDialContext is the real tracker dial used by the public client hook.
func defaultTrackerDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, addr)
}

// dialAndRecord dials through dialFn and records exactly one sanitized tracker
// observation for HTTP(S) TCP tracker dials. The result and error are returned
// UNCHANGED so the hook can never alter public client behavior.
func (e *SwarmEngine) dialAndRecord(ctx context.Context, network, addr string, dialFn func(context.Context, string, string) (net.Conn, error)) (net.Conn, error) {
	if dialFn == nil {
		dialFn = defaultTrackerDialContext
	}
	conn, err := dialFn(ctx, network, addr)
	if e != nil && e.trackerStatus != nil && isTrackerHTTPDial(network) {
		e.noteTrackerDialResult(addr, err)
	}
	return conn, err
}

// noteTrackerDialResult records the categorized result of one tracker dial keyed by
// the sanitized host. Only the fixed vocabulary and observation time are stored.
func (e *SwarmEngine) noteTrackerDialResult(host string, err error) {
	if e == nil || e.trackerStatus == nil {
		return
	}
	sanitized := sanitizeTrackerDialHost(host)
	if sanitized == "" {
		return
	}
	e.trackerStatus.noteDial(sanitized, CategorizeTrackerError(err), e.trackerStatus.clock())
}

// isTrackerHTTPDial reports whether a tracker dial network is TCP (HTTP/HTTPS).
// UDP tracker announces never flow through TrackerDialContext.
func isTrackerHTTPDial(network string) bool {
	switch strings.ToLower(strings.TrimSpace(network)) {
	case "tcp", "tcp4", "tcp6":
		return true
	default:
		return false
	}
}

// sanitizeTrackerDialHost reduces a dial address to a lowercase hostname. It returns
// "" for anything that is not a plain host[:port] so no raw URL, userinfo, path, or
// token can ever enter the registry.
func sanitizeTrackerDialHost(addr string) string {
	s := strings.TrimSpace(addr)
	if s == "" {
		return ""
	}
	if strings.ContainsAny(s, "\x00\r\n /?#@\\") {
		return ""
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		s = host
	}
	s = strings.Trim(s, "[]")
	if s == "" {
		return ""
	}
	if strings.ContainsAny(s, "\x00\r\n /?#@") {
		return ""
	}
	return strings.ToLower(s)
}

// trackerEntryDialHost extracts the lowercase hostname from an entry display host so
// dial observations can be matched. Private/redacted display hosts never match.
func trackerEntryDialHost(hostField string) string {
	s := strings.TrimSpace(hostField)
	if s == "" {
		return ""
	}
	u, err := url.Parse(s)
	if err != nil || u == nil || u.User != nil || u.Hostname() == "" {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// normalizeTrackerInfoHashHex validates a 40-char (v1) or 64-char (v2) lowercase hex
// info hash and rejects empty/all-zero values.
func normalizeTrackerInfoHashHex(raw string) string {
	hash := strings.ToLower(strings.TrimSpace(raw))
	if len(hash) != 40 && len(hash) != 64 {
		return ""
	}
	decoded, err := hex.DecodeString(hash)
	if err != nil {
		return ""
	}
	for _, b := range decoded {
		if b != 0 {
			return hash
		}
	}
	return ""
}

// trackerHashOwnedByPrivateClient reports whether privateClient owns the info hash,
// i.e. the hash belongs to an ISOLATED/private group swarm. This mirrors the
// parseExternalTorrentSpec fallback guard.
func (e *SwarmEngine) trackerHashOwnedByPrivateClient(infoHashHex string) bool {
	if e == nil || e.privateClient == nil {
		return false
	}
	decoded, err := hex.DecodeString(infoHashHex)
	if err != nil {
		return false
	}
	switch len(decoded) {
	case 20:
		var hash metainfo.Hash
		copy(hash[:], decoded)
		if _, ok := e.privateClient.Torrent(hash); ok {
			return true
		}
	case 32:
		var hash infohash_v2.T
		copy(hash[:], decoded)
		if _, ok := e.privateClient.Torrent(*hash.ToShort()); ok {
			return true
		}
	}
	return false
}

// deriveTrackerState derives the diagnostics state from sanitized observations and
// swarm-level peer counts. It is pure and deterministic:
//   - "disabled" for an injected fallback that was intentionally not applied;
//   - "active" when the entry's swarm has live peers;
//   - "error" when the last dial failed and the swarm has no peers;
//   - "idle" otherwise.
func deriveTrackerState(disabled bool, lastError string, swarmPeers uint32) string {
	if disabled {
		return "disabled"
	}
	if swarmPeers > 0 {
		return "active"
	}
	if lastError != "" {
		return "error"
	}
	return "idle"
}

// clampTrackerPeerCount converts a torrent.Stats() count to uint32, clamped >= 0.
func clampTrackerPeerCount(value int) uint32 {
	if value <= 0 {
		return 0
	}
	return uint32(value)
}

// TrackerStatusSnapshots returns a bounded, deterministic, read-only view of the
// trackers configured for external public/hybrid swarms. It performs no network I/O,
// never returns raw URLs or raw errors, sorts by (InfoHashHex, Tier, Host, TrackerID),
// caps at 2048 entries, and returns nil when empty.
//
// SwarmPeers/SwarmSeeders are swarm-level values (not per-tracker) read from the
// existing torrent.Stats() path. Entries are TTL-evicted once their info hash has no
// live external/debrid swarm for trackerStatusTTL.
func (e *SwarmEngine) TrackerStatusSnapshots() []TrackerStatusEntry {
	if e == nil || e.trackerStatus == nil {
		return nil
	}
	now := e.clock()
	torrentsByAlias, liveHashes := e.liveTrackerSwarmSnapshotLocked()
	views := e.trackerStatus.snapshot(now, func(infoHashHex string) bool {
		_, ok := liveHashes[infoHashHex]
		return ok
	})
	if len(views) == 0 {
		return nil
	}

	statsByHash := make(map[string]trackerSwarmStats, len(views))
	out := make([]TrackerStatusEntry, 0, len(views))
	for _, view := range views {
		entry := view.entry
		stats, ok := statsByHash[entry.InfoHashHex]
		if !ok {
			stats = readTrackerSwarmStats(torrentsByAlias[entry.InfoHashHex])
			statsByHash[entry.InfoHashHex] = stats
		}
		entry.SwarmPeers = stats.peers
		entry.SwarmSeeders = stats.seeders
		entry.State = deriveTrackerState(view.disabled, entry.LastError, entry.SwarmPeers)
		out = append(out, entry)
	}

	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.InfoHashHex != b.InfoHashHex {
			return a.InfoHashHex < b.InfoHashHex
		}
		if a.Tier != b.Tier {
			return a.Tier < b.Tier
		}
		if a.Host != b.Host {
			return a.Host < b.Host
		}
		return a.TrackerID < b.TrackerID
	})
	if len(out) > maxTrackerStatusEntries {
		out = out[:maxTrackerStatusEntries]
	}
	return out
}

// trackerSwarmStats is the swarm-level peer telemetry attached to each tracker entry.
type trackerSwarmStats struct {
	peers   uint32
	seeders uint32
}

// readTrackerSwarmStats reads swarm-level counts from the existing torrent.Stats()
// path. It must be called without holding SwarmEngine.mu.
func readTrackerSwarmStats(t *torrent.Torrent) trackerSwarmStats {
	if t == nil {
		return trackerSwarmStats{}
	}
	stats := t.Stats()
	return trackerSwarmStats{
		peers:   clampTrackerPeerCount(stats.ActivePeers),
		seeders: clampTrackerPeerCount(stats.ConnectedSeeders),
	}
}

// liveTrackerSwarmSnapshotLocked copies live external/debrid swarm torrent pointers
// and info-hash aliases under a read lock. The returned maps are engine-local copies:
// callers must release the engine lock (as this helper does) before torrent.Stats().
func (e *SwarmEngine) liveTrackerSwarmSnapshotLocked() (map[string]*torrent.Torrent, map[string]struct{}) {
	torrentsByAlias := make(map[string]*torrent.Torrent)
	liveHashes := make(map[string]struct{})

	e.mu.RLock()
	for _, swarm := range e.externalSwarms {
		if swarm == nil || swarm.torrent == nil {
			continue
		}
		if swarm.canonicalHash != "" {
			torrentsByAlias[swarm.canonicalHash] = swarm.torrent
			liveHashes[swarm.canonicalHash] = struct{}{}
		}
		for _, alias := range swarm.aliases {
			if alias == "" {
				continue
			}
			torrentsByAlias[alias] = swarm.torrent
			liveHashes[alias] = struct{}{}
		}
	}
	debridSwarms := make([]*debridSwarm, 0, len(e.debridSwarms))
	for _, swarm := range e.debridSwarms {
		if swarm != nil {
			debridSwarms = append(debridSwarms, swarm)
		}
	}
	e.mu.RUnlock()

	for _, swarm := range debridSwarms {
		swarm.mu.RLock()
		t := swarm.torrent
		keys := make([]string, 0, len(swarm.keys)+1)
		for key := range swarm.keys {
			if key != "" {
				keys = append(keys, key)
			}
		}
		if swarm.canonical != "" {
			keys = append(keys, swarm.canonical)
		}
		swarm.mu.RUnlock()
		if t == nil {
			continue
		}
		for _, key := range keys {
			key = strings.ToLower(key)
			torrentsByAlias[key] = t
			liveHashes[key] = struct{}{}
		}
	}
	return torrentsByAlias, liveHashes
}

// trackerStatusRecordKeyLess is the deterministic tie-break ordering for eviction.
func trackerStatusRecordKeyLess(a, b trackerStatusRecordKey) bool {
	if a.infoHashHex != b.infoHashHex {
		return a.infoHashHex < b.infoHashHex
	}
	return a.trackerID < b.trackerID
}

// trackerRecordInfoHashHex picks the canonical recording hash for a parsed external
// request: prefer the v2 info hash when present, else the v1 hash.
func trackerRecordInfoHashHex(parsed *parsedExternalTorrent) string {
	if parsed == nil {
		return ""
	}
	if parsed.hasV2 {
		return parsed.v2Hash.HexString()
	}
	if parsed.hasV1 {
		return parsed.v1Hash.HexString()
	}
	return normalizeTrackerInfoHashHex(parsed.requestedHash)
}
