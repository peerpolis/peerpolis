package data

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// Core M33: bounded FIFO wait queue for the M28.3 per-swarm open-file cap.
//
// Before M33 a caller that hit the cap received codes.ResourceExhausted
// immediately (debrid_ingest.go:282). The queue lets a sequential album pinning
// client wait for a slot instead of failing, while keeping the M28.3 contract for
// every caller that does not ask to wait (wait_for_slot_ms = 0 or an engine
// without a configured wait).
const (
	// DefaultOpenQueueMaxWait is the daemon default bounded wait.
	DefaultOpenQueueMaxWait = 5 * time.Second
	// DefaultOpenQueueMaxDepth is the daemon default queue depth per torrent.
	DefaultOpenQueueMaxDepth = 64
	// MaxOpenQueueMaxWait bounds a configurable wait.
	MaxOpenQueueMaxWait = 120 * time.Second
	// MaxOpenQueueMaxDepth bounds a configurable depth.
	MaxOpenQueueMaxDepth = 1024
)

var (
	// ErrOpenQueueFull indicates the per-swarm wait queue is at capacity.
	ErrOpenQueueFull = errors.New("debrid: open queue is full for this torrent")
	// ErrOpenQueueTimeout indicates the bounded wait expired without a slot.
	ErrOpenQueueTimeout = errors.New("debrid: timed out waiting for an open slot")
)

// openWaiterState is guarded by debridSwarm.mu.
type openWaiterState int

const (
	openWaiterWaiting openWaiterState = iota
	openWaiterGranted
	openWaiterCancelled
)

// openWaiter is one queued caller. ch is closed exactly once when the slot is
// granted, so the caller never polls.
type openWaiter struct {
	ch         chan struct{}
	state      atomic.Int32
	enqueuedAt time.Time
}

func newOpenWaiter(now time.Time) *openWaiter {
	w := &openWaiter{ch: make(chan struct{}), enqueuedAt: now}
	w.state.Store(int32(openWaiterWaiting))
	return w
}

func (w *openWaiter) granted() bool {
	return openWaiterState(w.state.Load()) == openWaiterGranted
}

// openQueue is the per-swarm FIFO. All fields are guarded by debridSwarm.mu.
type openQueue struct {
	waiters []*openWaiter
	// granted counts slots handed to queued callers that have not yet committed
	// or released them; it is diagnostics only (pendingOpens is the authority).
	granted int
	// overflows, timeouts and waitedMS are sanitized counters for diagnostics.
	overflows uint64
	timeouts  uint64
	waitedMS  uint64
}

// queueDepth reports the current number of waiters.
func (swarm *debridSwarm) queueDepth() int {
	if swarm == nil {
		return 0
	}
	swarm.mu.RLock()
	defer swarm.mu.RUnlock()
	if swarm.queue == nil {
		return 0
	}
	return len(swarm.queue.waiters)
}

// enqueueWaiterLocked appends a waiter. The caller holds swarm.mu.
func (swarm *debridSwarm) enqueueWaiterLocked(now time.Time) *openWaiter {
	if swarm.queue == nil {
		swarm.queue = &openQueue{}
	}
	w := newOpenWaiter(now)
	swarm.queue.waiters = append(swarm.queue.waiters, w)
	return w
}

// removeWaiterLocked drops w from the queue if it is still waiting. The caller
// holds swarm.mu and must have observed state != granted.
func (swarm *debridSwarm) removeWaiterLocked(w *openWaiter) bool {
	if swarm == nil || swarm.queue == nil || w == nil {
		return false
	}
	for i, candidate := range swarm.queue.waiters {
		if candidate != w {
			continue
		}
		swarm.queue.waiters = append(swarm.queue.waiters[:i], swarm.queue.waiters[i+1:]...)
		w.state.Store(int32(openWaiterCancelled))
		return true
	}
	w.state.Store(int32(openWaiterCancelled))
	return false
}

// grantNextWaiterLocked hands a freed slot to the head waiter. The caller holds
// swarm.mu and has just removed one stream, so a slot is available unless a
// concurrent fast-path caller took it first; in that case the waiter stays at the
// head of the queue and is granted on the next release (FIFO, no starvation).
func (swarm *debridSwarm) grantNextWaiterLocked(limit int) {
	if swarm == nil || swarm.queue == nil || len(swarm.queue.waiters) == 0 {
		return
	}
	if limit <= 0 {
		limit = debridDefaultMaxOpenStreamsPerSwarm
	}
	if len(swarm.streams)+swarm.pendingOpens >= limit {
		return
	}
	for len(swarm.queue.waiters) > 0 {
		w := swarm.queue.waiters[0]
		swarm.queue.waiters = swarm.queue.waiters[1:]
		if openWaiterState(w.state.Load()) != openWaiterWaiting {
			continue
		}
		// Reserve the freed slot for the waiter so no newcomer can take it.
		swarm.pendingOpens++
		swarm.queue.granted++
		w.state.Store(int32(openWaiterGranted))
		close(w.ch)
		return
	}
}

// failWaitersLocked fails every queued caller (swarm teardown / engine close).
func (swarm *debridSwarm) failWaitersLocked() {
	if swarm == nil || swarm.queue == nil {
		return
	}
	for _, w := range swarm.queue.waiters {
		if openWaiterState(w.state.Load()) == openWaiterWaiting {
			w.state.Store(int32(openWaiterCancelled))
			close(w.ch)
		}
	}
	swarm.queue.waiters = nil
}

// acquireDebridOpenSlot waits for one open-file slot on swarm, bounded by maxWait
// and the caller's context. On success it returns held=true and the slot is
// reserved (pendingOpens incremented), so the caller must either pass it to
// createDebridStream (which commits or releases it) or call releaseDebridOpenSlot.
//
// maxWait <= 0 reproduces the exact M28.3 behaviour: an immediate
// ErrDebridStreamLimitReached when the cap is reached.
func (e *SwarmEngine) acquireDebridOpenSlot(ctx context.Context, swarm *debridSwarm, maxWait time.Duration, maxDepth int) (held bool, err error) {
	if e == nil || swarm == nil {
		return false, nil
	}
	limit := e.debridStreamLimit()
	clock := e.clock
	if maxDepth <= 0 {
		maxDepth = DefaultOpenQueueMaxDepth
	}
	if maxWait <= 0 {
		swarm.mu.Lock()
		defer swarm.mu.Unlock()
		open := len(swarm.streams) + swarm.pendingOpens
		if open >= limit {
			return false, fmt.Errorf("%w: %d of %d files open for this torrent",
				ErrDebridStreamLimitReached, open, limit)
		}
		swarm.pendingOpens++
		return true, nil
	}
	deadline := clock().Add(maxWait)
	for {
		swarm.mu.Lock()
		open := len(swarm.streams) + swarm.pendingOpens
		if open < limit {
			swarm.pendingOpens++
			swarm.mu.Unlock()
			return true, nil
		}
		if swarm.queue != nil && len(swarm.queue.waiters) >= maxDepth {
			swarm.queue.overflows++
			swarm.mu.Unlock()
			return false, fmt.Errorf("%w: %d waiters", ErrOpenQueueFull, maxDepth)
		}
		waiter := swarm.enqueueWaiterLocked(clock())
		swarm.mu.Unlock()

		remaining := time.Until(deadline)
		if remaining <= 0 {
			swarm.mu.Lock()
			swarm.removeWaiterLocked(waiter)
			if swarm.queue != nil {
				swarm.queue.timeouts++
			}
			swarm.mu.Unlock()
			return false, ErrOpenQueueTimeout
		}
		timer := time.NewTimer(remaining)
		select {
		case <-waiter.ch:
			timer.Stop()
			if waiter.granted() {
				// The grant reserved the slot; record the wait and return it.
				swarm.mu.Lock()
				waited := clock().Sub(waiter.enqueuedAt)
				if swarm.queue != nil {
					swarm.queue.waitedMS += uint64(waited.Milliseconds())
				}
				swarm.mu.Unlock()
				return true, nil
			}
			// Cancelled by teardown.
			return false, ErrDebridStreamClosing
		case <-ctx.Done():
			timer.Stop()
			swarm.mu.Lock()
			if waiter.granted() {
				// Cancelled after the grant: give the slot back to the queue.
				if swarm.pendingOpens > 0 {
					swarm.pendingOpens--
				}
				if swarm.queue != nil {
					swarm.queue.granted--
				}
				swarm.grantNextWaiterLocked(limit)
			} else {
				swarm.removeWaiterLocked(waiter)
			}
			swarm.mu.Unlock()
			return false, ctx.Err()
		case <-timer.C:
			swarm.mu.Lock()
			if waiter.granted() {
				// The grant won the race with the timeout: honour it rather than
				// leaking the reservation, so the caller gets a usable slot.
				swarm.mu.Unlock()
				return true, nil
			}
			swarm.removeWaiterLocked(waiter)
			if swarm.queue != nil {
				swarm.queue.timeouts++
			}
			swarm.mu.Unlock()
			return false, ErrOpenQueueTimeout
		}
	}
}

// releaseDebridOpenSlot drops a reservation that will never become a stream.
func (e *SwarmEngine) releaseDebridOpenSlot(swarm *debridSwarm) {
	if e == nil || swarm == nil {
		return
	}
	swarm.mu.Lock()
	swarm.releasePendingStreamSlotLocked()
	swarm.grantNextWaiterLocked(e.debridStreamLimit())
	swarm.mu.Unlock()
}

// releasePendingStreamSlotLocked is the lock-held form of releasePendingStreamSlot.
func (swarm *debridSwarm) releasePendingStreamSlotLocked() {
	if swarm == nil {
		return
	}
	if swarm.pendingOpens > 0 {
		swarm.pendingOpens--
	}
}

// OpenQueueSnapshot reports the per-swarm queue state for diagnostics (M33).
type OpenQueueSnapshot struct {
	InfoHash     string
	Open         int
	Pending      int
	Limit        int
	Waiting      int
	OldestWaitMS int64
	Overflows    uint64
	Timeouts     uint64
	WaitedMS     uint64
}

// snapshotOpenQueueLocked builds a snapshot; the caller holds swarm.mu.
func snapshotOpenQueueLocked(swarm *debridSwarm, now time.Time) (waiting int, oldestMS int64, overflows, timeouts, waitedMS uint64) {
	if swarm == nil || swarm.queue == nil {
		return 0, 0, 0, 0, 0
	}
	waiting = len(swarm.queue.waiters)
	if waiting > 0 {
		oldestMS = now.Sub(swarm.queue.waiters[0].enqueuedAt).Milliseconds()
		if oldestMS < 0 {
			oldestMS = 0
		}
	}
	return waiting, oldestMS, swarm.queue.overflows, swarm.queue.timeouts, swarm.queue.waitedMS
}
