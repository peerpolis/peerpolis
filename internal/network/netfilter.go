package network

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// FilterMode selects how the CIDR list is interpreted.
type FilterMode string

const (
	// FilterOff disables the filter entirely (the default; preserves M0-M32 behaviour).
	FilterOff FilterMode = "off"
	// FilterDeny blocks every address inside the list and allows the rest.
	FilterDeny FilterMode = "deny"
	// FilterAllow allows only addresses inside the list and blocks the rest.
	FilterAllow FilterMode = "allow"
)

// MaxFilterEntries bounds the CIDR list so diagnostics stay small and matching
// stays cheap.
const MaxFilterEntries = 4096

var (
	// ErrInvalidFilterMode indicates a mode other than off/deny/allow.
	ErrInvalidFilterMode = errors.New("network filter: invalid mode")
	// ErrInvalidFilterCIDR indicates an unparsable prefix.
	ErrInvalidFilterCIDR = errors.New("network filter: invalid CIDR")
	// ErrFilterTooLarge indicates more than MaxFilterEntries prefixes.
	ErrFilterTooLarge = errors.New("network filter: too many CIDRs")
)

// FilterSnapshot is an immutable view of the active filter.
type FilterSnapshot struct {
	Mode      FilterMode
	Entries   []netip.Prefix
	Source    string
	LoadedAt  time.Time
	LastError string
}

// Filter is a CIDR allow/deny filter with atomic live reload.
//
// Allowed is safe for concurrent use and is evaluated on every connection
// decision, so swapping the snapshot changes behaviour immediately without
// recreating an anacrolix/torrent client (the blocklist Ranger and the libp2p
// connection gater both read through this pointer).
type Filter struct {
	clock func() time.Time

	snap atomic.Pointer[FilterSnapshot]

	mu       sync.Mutex
	lastErr  string
	denied   atomic.Uint64
	allowed  atomic.Uint64
	reloads  uint64
	loadedAt time.Time
}

// ParseFilterMode normalizes and validates a mode.
func ParseFilterMode(mode string) (FilterMode, error) {
	switch FilterMode(strings.ToLower(strings.TrimSpace(mode))) {
	case FilterOff, "":
		return FilterOff, nil
	case FilterDeny:
		return FilterDeny, nil
	case FilterAllow:
		return FilterAllow, nil
	default:
		return "", fmt.Errorf("%w: %q (expected off, deny, or allow)", ErrInvalidFilterMode, mode)
	}
}

// ParseCIDRs parses and normalizes CIDR strings. IPv4-mapped IPv6 prefixes are
// unmapped so a v4 peer cannot dodge a v4 rule.
func ParseCIDRs(raw []string) ([]netip.Prefix, error) {
	if len(raw) > MaxFilterEntries {
		return nil, fmt.Errorf("%w: %d > %d", ErrFilterTooLarge, len(raw), MaxFilterEntries)
	}
	out := make([]netip.Prefix, 0, len(raw))
	for i, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(trimmed)
		if err != nil {
			return nil, fmt.Errorf("%w: entry %d %q: %v", ErrInvalidFilterCIDR, i, trimmed, err)
		}
		out = append(out, normalizePrefix(prefix))
	}
	return out, nil
}

func normalizePrefix(p netip.Prefix) netip.Prefix {
	addr := p.Addr()
	if addr.Is4In6() {
		addr = addr.Unmap()
		p = netip.PrefixFrom(addr, p.Bits()-96)
	}
	return p.Masked()
}

// LoadCIDRFile reads a CIDR list: one prefix per line, '#' starts a comment,
// blank lines are ignored.
func LoadCIDRFile(path string) ([]netip.Prefix, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("network filter: open %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	var raw []string
	scanner := bufio.NewScanner(f)
	line := 0
	for scanner.Scan() {
		line++
		text := scanner.Text()
		if idx := strings.IndexByte(text, '#'); idx >= 0 {
			text = text[:idx]
		}
		text = strings.TrimSpace(text)
		if text == "" {
			continue
		}
		if len(raw) >= MaxFilterEntries {
			return nil, fmt.Errorf("%w: more than %d prefixes in %q", ErrFilterTooLarge, MaxFilterEntries, path)
		}
		raw = append(raw, text)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("network filter: read %q: %w", path, err)
	}
	prefixes, err := ParseCIDRs(raw)
	if err != nil {
		return nil, fmt.Errorf("network filter: %q: %w", path, err)
	}
	return prefixes, nil
}

// NewFilter builds a filter from mode and prefixes. An invalid CIDR is an error
// (fail-closed: a daemon must not start with a filter it cannot parse).
func NewFilter(mode FilterMode, prefixes []netip.Prefix, source string, clock func() time.Time) (*Filter, error) {
	if clock == nil {
		clock = time.Now
	}
	if _, err := ParseFilterMode(string(mode)); err != nil {
		return nil, err
	}
	if len(prefixes) > MaxFilterEntries {
		return nil, fmt.Errorf("%w: %d > %d", ErrFilterTooLarge, len(prefixes), MaxFilterEntries)
	}
	f := &Filter{clock: clock}
	normalized := make([]netip.Prefix, 0, len(prefixes))
	for _, p := range prefixes {
		normalized = append(normalized, normalizePrefix(p))
	}
	now := clock().UTC()
	f.snap.Store(&FilterSnapshot{Mode: mode, Entries: normalized, Source: source, LoadedAt: now})
	f.loadedAt = now
	return f, nil
}

// Replace swaps the active snapshot atomically. On error the previous snapshot
// stays active and the error is retained for diagnostics; live connections are
// never affected because only future decisions read the snapshot.
func (f *Filter) Replace(mode FilterMode, prefixes []netip.Prefix, source string) error {
	if f == nil {
		return nil
	}
	if _, err := ParseFilterMode(string(mode)); err != nil {
		f.noteError(err)
		return err
	}
	if len(prefixes) > MaxFilterEntries {
		err := fmt.Errorf("%w: %d > %d", ErrFilterTooLarge, len(prefixes), MaxFilterEntries)
		f.noteError(err)
		return err
	}
	normalized := make([]netip.Prefix, 0, len(prefixes))
	for _, p := range prefixes {
		normalized = append(normalized, normalizePrefix(p))
	}
	now := f.clock().UTC()
	f.snap.Store(&FilterSnapshot{Mode: mode, Entries: normalized, Source: source, LoadedAt: now})
	f.mu.Lock()
	f.lastErr = ""
	f.loadedAt = now
	f.reloads++
	f.mu.Unlock()
	return nil
}

func (f *Filter) noteError(err error) {
	if f == nil || err == nil {
		return
	}
	f.mu.Lock()
	f.lastErr = err.Error()
	f.mu.Unlock()
}

// Snapshot returns the active immutable filter view.
func (f *Filter) Snapshot() FilterSnapshot {
	if f == nil {
		return FilterSnapshot{Mode: FilterOff}
	}
	snap := f.snap.Load()
	if snap == nil {
		return FilterSnapshot{Mode: FilterOff}
	}
	f.mu.Lock()
	lastErr := f.lastErr
	f.mu.Unlock()
	out := FilterSnapshot{
		Mode:      snap.Mode,
		Entries:   append([]netip.Prefix(nil), snap.Entries...),
		Source:    snap.Source,
		LoadedAt:  snap.LoadedAt,
		LastError: lastErr,
	}
	return out
}

// Mode returns the active mode.
func (f *Filter) Mode() FilterMode {
	if f == nil {
		return FilterOff
	}
	snap := f.snap.Load()
	if snap == nil {
		return FilterOff
	}
	return snap.Mode
}

// Active reports whether any decision is made by the filter.
func (f *Filter) Active() bool {
	return f.Mode() != FilterOff
}

// Allowed reports whether addr may connect. Loopback is always allowed and
// cannot be denied: the private plane maps remote peers onto 127.x virtual
// addresses (auth_transport.go:257-266) and the local control surfaces are
// loopback, so a filter that could block loopback would silently break
// ISOLATED transfers and the daemon's own IPC.
func (f *Filter) Allowed(addr netip.Addr) bool {
	if f == nil {
		return true
	}
	if !addr.IsValid() {
		// Unknown address: fail closed only when filtering is active.
		return !f.Active()
	}
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	if addr.IsLoopback() {
		return true
	}
	snap := f.snap.Load()
	if snap == nil || snap.Mode == FilterOff {
		return true
	}
	inside := false
	for _, prefix := range snap.Entries {
		if prefix.Contains(addr) {
			inside = true
			break
		}
	}
	allowed := inside == (snap.Mode == FilterAllow)
	if allowed {
		f.allowed.Add(1)
	} else {
		f.denied.Add(1)
	}
	return allowed
}

// AllowedIP is the net.IP form used by the anacrolix blocklist adapter.
func (f *Filter) AllowedIP(ip net.IP) bool {
	if f == nil || !f.Active() {
		return true
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	return f.Allowed(addr)
}

// DeniedTotal reports how many decisions were negative (diagnostics/tests).
func (f *Filter) DeniedTotal() uint64 {
	if f == nil {
		return 0
	}
	return f.denied.Load()
}

// AllowedTotal reports how many decisions were positive (diagnostics/tests).
func (f *Filter) AllowedTotal() uint64 {
	if f == nil {
		return 0
	}
	return f.allowed.Load()
}
