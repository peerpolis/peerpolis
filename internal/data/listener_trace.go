// Package data: Milestone 16.1 public BitTorrent TCP accept trace.
//
// The public BitTorrent TCP listener is the only mapped endpoint that is not a
// libp2p listener, so there is no peer identity to prove reachability with.
// The M16.1 probe therefore correlates the prober's TCP connect with a real
// local accept on this listener: the daemon owns the listener, wraps it with
// BTListenerTrace, and injects the wrapper into anacrolix/torrent via
// Client.AddListener. Only (time, remote IP, remote port, local port) is
// retained; no payload, peer identity or info-hash ever reaches this ring.
package data

import (
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	// btListenerTraceCapacity bounds the in-memory accept ring.
	btListenerTraceCapacity = 256
	// btListenerTraceRetention bounds how long an accept can be correlated.
	btListenerTraceRetention = 60 * time.Second
)

// BTListenerAccept is one observed inbound TCP accept on the public BT
// listener. The probe matches it against the prober's reported source port and
// observed IP; a match is what upgrades "the prober says it connected" to
// "this daemon accepted that connection".
type BTListenerAccept struct {
	At         time.Time
	RemoteIP   netip.Addr
	RemotePort uint16
	LocalPort  uint16
}

// BTListenerTrace wraps a TCP listener and records a bounded accept ring.
// It satisfies net.Listener (and therefore anacrolix/torrent.Listener), so the
// exact socket that serves the public BT swarm is the one observed here.
type BTListenerTrace struct {
	inner net.Listener
	now   func() time.Time

	mu      sync.Mutex
	records []BTListenerAccept // ring
	next    int
	size    int
}

// NewBTListenerTrace wraps inner. The caller keeps ownership of inner and must
// close the trace (which closes inner) during engine shutdown.
func NewBTListenerTrace(inner net.Listener) *BTListenerTrace {
	return NewBTListenerTraceWithClock(inner, time.Now)
}

// NewBTListenerTraceWithClock is the testable constructor.
func NewBTListenerTraceWithClock(inner net.Listener, now func() time.Time) *BTListenerTrace {
	if now == nil {
		now = time.Now
	}
	return &BTListenerTrace{
		inner:   inner,
		now:     now,
		records: make([]BTListenerAccept, btListenerTraceCapacity),
	}
}

// Accept records the accepted connection's endpoints, then returns it
// unchanged. Recording happens before anacrolix can reject or close the
// connection, so a completed TCP handshake is observable even when the BT
// client itself is not interested in the peer.
func (t *BTListenerTrace) Accept() (net.Conn, error) {
	conn, err := t.inner.Accept()
	if err != nil {
		return conn, err
	}
	if conn != nil {
		t.record(conn)
	}
	return conn, nil
}

// Close closes the underlying listener.
func (t *BTListenerTrace) Close() error {
	if t == nil || t.inner == nil {
		return nil
	}
	return t.inner.Close()
}

// Addr returns the underlying listener address.
func (t *BTListenerTrace) Addr() net.Addr {
	if t == nil || t.inner == nil {
		return nil
	}
	return t.inner.Addr()
}

// AcceptsSince returns a copy of the accepts observed at or after since,
// oldest first. The ring is bounded and prunes by age, so the result is also
// bounded.
func (t *BTListenerTrace) AcceptsSince(since time.Time) []BTListenerAccept {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pruneLocked()
	out := make([]BTListenerAccept, 0, t.size)
	start := (t.next - t.size + btListenerTraceCapacity) % btListenerTraceCapacity
	for i := 0; i < t.size; i++ {
		rec := t.records[(start+i)%btListenerTraceCapacity]
		if rec.At.Before(since) {
			continue
		}
		out = append(out, rec)
	}
	return out
}

func (t *BTListenerTrace) record(conn net.Conn) {
	rec := BTListenerAccept{At: t.now()}
	if tcp, ok := conn.RemoteAddr().(*net.TCPAddr); ok && tcp != nil {
		if ip, ok := netip.AddrFromSlice(tcp.IP); ok {
			rec.RemoteIP = ip.Unmap()
		}
		rec.RemotePort = uint16(tcp.Port)
	}
	if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok && tcp != nil {
		rec.LocalPort = uint16(tcp.Port)
	}
	if !rec.RemoteIP.IsValid() || rec.RemotePort == 0 || rec.LocalPort == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.records[t.next] = rec
	t.next = (t.next + 1) % btListenerTraceCapacity
	if t.size < btListenerTraceCapacity {
		t.size++
	}
}

func (t *BTListenerTrace) pruneLocked() {
	cutoff := t.now().Add(-btListenerTraceRetention)
	for t.size > 0 {
		start := (t.next - t.size + btListenerTraceCapacity) % btListenerTraceCapacity
		if t.records[start].At.After(cutoff) {
			return
		}
		t.size--
	}
}
