package control

import (
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

const (
	// maxPeerSourceRecords hard-caps the discovery-source registry so peer churn (mDNS
	// announcements, PrivatePEX advertisements, DHT rendezvous results) can never grow it
	// without bound.
	maxPeerSourceRecords = 4096
	// peerSourceTTL is how long a recorded discovery source remains authoritative. Expired
	// records are evicted on write and on read/snapshot.
	peerSourceTTL = time.Hour
)

// peerSourcePriority ranks the discovery sources from weakest to strongest. A later write
// may only replace a record of equal or lower priority, so a weaker source can never
// downgrade a stronger attribution.
var peerSourcePriority = map[string]int{
	"unknown":     0,
	"inbound":     1,
	"mdns":        2,
	"dht":         3,
	"private_pex": 4,
	"manual":      5,
}

// peerSourceRecord is one bounded discovery-source attribution entry.
type peerSourceRecord struct {
	source    string
	updatedAt time.Time
}

// recordPeerSource records how remote peer pid was discovered. Writes never downgrade a
// stronger existing attribution and refresh the timestamp whenever the source is applied.
// Unknown source strings are ignored. It is intentionally cheap and non-blocking for the
// libp2p network path: it takes only the dedicated peerSourcesMu.
func (h *Host) recordPeerSource(pid peer.ID, source string) {
	if h == nil || pid == "" {
		return
	}
	priority, known := peerSourcePriority[source]
	if !known {
		return
	}

	now := time.Now()
	h.peerSourcesMu.Lock()
	defer h.peerSourcesMu.Unlock()

	h.evictExpiredPeerSourcesLocked(now)
	if existing, ok := h.peerSources[pid]; ok && peerSourcePriority[existing.source] > priority {
		return
	}
	if h.peerSources == nil {
		h.peerSources = make(map[peer.ID]peerSourceRecord, maxPeerSourceRecords)
	}
	if _, exists := h.peerSources[pid]; !exists && len(h.peerSources) >= maxPeerSourceRecords {
		h.evictOldestPeerSourceLocked()
	}
	h.peerSources[pid] = peerSourceRecord{source: source, updatedAt: now}
}

// peerSource returns the recorded discovery source for pid, or "" when there is no live
// record. ConnectionSnapshots applies the direction-based fallback for the empty case.
func (h *Host) peerSource(pid peer.ID) string {
	if h == nil || pid == "" {
		return ""
	}
	now := time.Now()
	h.peerSourcesMu.Lock()
	defer h.peerSourcesMu.Unlock()
	h.evictExpiredPeerSourcesLocked(now)
	record, ok := h.peerSources[pid]
	if !ok {
		return ""
	}
	return record.source
}

// peerSourcesFor returns the recorded discovery sources for peerIDs in ONE lock
// acquisition, evicting expired records as a side effect. It is the bulk read used by
// ConnectionSnapshots so a snapshot never takes the registry lock once per connection.
func (h *Host) peerSourcesFor(peerIDs []peer.ID) map[peer.ID]string {
	if h == nil || len(peerIDs) == 0 {
		return nil
	}
	now := time.Now()
	h.peerSourcesMu.Lock()
	defer h.peerSourcesMu.Unlock()
	h.evictExpiredPeerSourcesLocked(now)
	out := make(map[peer.ID]string, len(peerIDs))
	for _, pid := range peerIDs {
		if record, ok := h.peerSources[pid]; ok && record.source != "" {
			out[pid] = record.source
		}
	}
	return out
}

// evictExpiredPeerSourcesLocked drops every record older than peerSourceTTL.
// peerSourcesMu must be held.
func (h *Host) evictExpiredPeerSourcesLocked(now time.Time) {
	for pid, record := range h.peerSources {
		if now.Sub(record.updatedAt) > peerSourceTTL {
			delete(h.peerSources, pid)
		}
	}
}

// evictOldestPeerSourceLocked removes the least recently updated record to keep the
// registry at its hard cap. peerSourcesMu must be held.
func (h *Host) evictOldestPeerSourceLocked() {
	var oldestPID peer.ID
	var oldestAt time.Time
	found := false
	for pid, record := range h.peerSources {
		if !found || record.updatedAt.Before(oldestAt) {
			oldestPID = pid
			oldestAt = record.updatedAt
			found = true
		}
	}
	if found {
		delete(h.peerSources, oldestPID)
	}
}
