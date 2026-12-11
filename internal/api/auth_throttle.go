package api

import (
	"sync"
	"time"
)

const (
	// defaultAuthFailureLimit is the per-IP failure budget inside the window.
	defaultAuthFailureLimit = 10
	// defaultAuthFailureWindow is the default throttle window.
	defaultAuthFailureWindow = time.Minute
)

// authFailureThrottle is a per-source-IP failure budget shared by the Core M34
// media server and the Core M35 remote-control console. It performs no
// cryptographic work once an address is throttled, so a guessing client cannot
// turn an authenticated listener into an oracle.
type authFailureThrottle struct {
	mu      sync.Mutex
	now     func() time.Time
	limit   int
	window  time.Duration
	entries map[string]*authFailureEntry
}

type authFailureEntry struct {
	count   int
	resetAt time.Time
}

// newAuthFailureThrottle builds a throttle with explicit policy bounds.
func newAuthFailureThrottle(limit int, window time.Duration, now func() time.Time) *authFailureThrottle {
	if limit <= 0 {
		limit = defaultAuthFailureLimit
	}
	if window <= 0 {
		window = defaultAuthFailureWindow
	}
	if now == nil {
		now = time.Now
	}
	return &authFailureThrottle{
		now:     now,
		limit:   limit,
		window:  window,
		entries: make(map[string]*authFailureEntry),
	}
}

// allow reports whether ip may attempt a login right now.
func (t *authFailureThrottle) allow(ip string) bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[ip]
	if !ok {
		return true
	}
	if !t.now().Before(entry.resetAt) {
		delete(t.entries, ip)
		return true
	}
	return entry.count < t.limit
}

// noteFailure records one authentication failure for ip.
func (t *authFailureThrottle) noteFailure(ip string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	entry, ok := t.entries[ip]
	if !ok || !now.Before(entry.resetAt) {
		t.entries[ip] = &authFailureEntry{count: 1, resetAt: now.Add(t.window)}
		return
	}
	entry.count++
}

// reset clears the budget for ip after a successful login.
func (t *authFailureThrottle) reset(ip string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.entries, ip)
}
