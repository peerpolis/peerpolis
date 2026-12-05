package data

import (
	"fmt"
	"strings"
	"time"
)

// Source retention keeps a verified Debrid source cache seeding after the last
// local reader. The stream cache GC consults this registry before evicting an
// idle Debrid stream: a retained entry survives until its deadline (bounded by
// source.retention_seconds in the daemon config), then becomes evictable again.

// sourceRetentionKey is the canonical key shared with debridStream.requestKey.
func sourceRetentionKey(infoHashHex string, fileIndex int) string {
	return strings.ToLower(strings.TrimSpace(infoHashHex)) + "|" + fmt.Sprintf("%d", fileIndex)
}

// RetainDebridSource marks a verified Debrid stream as retained until the given
// deadline. An empty hash or a non-positive deadline is rejected.
func (e *SwarmEngine) RetainDebridSource(infoHashHex string, fileIndex int, until time.Time) error {
	hash := strings.ToLower(strings.TrimSpace(infoHashHex))
	if hash == "" {
		return fmt.Errorf("retain debrid source: empty info hash")
	}
	if fileIndex < 0 {
		return fmt.Errorf("retain debrid source: negative file index %d", fileIndex)
	}
	if until.IsZero() || !until.After(e.clock().UTC()) {
		return fmt.Errorf("retain debrid source: retention deadline must be in the future")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return fmt.Errorf("retain debrid source: swarm engine closed")
	}
	if e.sourceRetention == nil {
		e.sourceRetention = make(map[string]time.Time)
	}
	e.sourceRetention[sourceRetentionKey(hash, fileIndex)] = until.UTC()
	return nil
}

// ReleaseDebridSource removes a retention marker, making the entry evictable.
func (e *SwarmEngine) ReleaseDebridSource(infoHashHex string, fileIndex int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.sourceRetention, sourceRetentionKey(infoHashHex, fileIndex))
}

// IsDebridSourceRetained reports whether the (hash,file_index) source cache is
// currently retained. Expired markers are pruned on read.
func (e *SwarmEngine) IsDebridSourceRetained(infoHashHex string, fileIndex int) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.debridSourceRetainedLocked(sourceRetentionKey(infoHashHex, fileIndex), e.clock().UTC())
}

// debridSourceRetainedReadLocked reports retention without mutating the map; it
// is used by readers that hold e.mu.RLock (e.g. CleanStreamCache).
func (e *SwarmEngine) debridSourceRetainedReadLocked(key string, now time.Time) bool {
	if e.sourceRetention == nil {
		return false
	}
	until, ok := e.sourceRetention[key]
	return ok && now.Before(until)
}

// debridSourceRetainedLocked reports retention with e.mu held, pruning an
// expired marker when encountered.
func (e *SwarmEngine) debridSourceRetainedLocked(key string, now time.Time) bool {
	if e.sourceRetention == nil {
		return false
	}
	until, ok := e.sourceRetention[key]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(e.sourceRetention, key)
		return false
	}
	return true
}

// SweepSourceRetention removes expired markers and reports how many were pruned.
func (e *SwarmEngine) SweepSourceRetention(now time.Time) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	pruned := 0
	for key, until := range e.sourceRetention {
		if !now.Before(until) {
			delete(e.sourceRetention, key)
			pruned++
		}
	}
	return pruned
}

// RetainedSourceCount reports the number of live retention markers.
func (e *SwarmEngine) RetainedSourceCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clock().UTC()
	count := 0
	for key, until := range e.sourceRetention {
		if now.Before(until) {
			count++
		} else {
			delete(e.sourceRetention, key)
		}
	}
	return count
}
