package data

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// waitQueueDepth blocks until the swarm queue holds want waiters.
func waitQueueDepth(t *testing.T, swarm *debridSwarm, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if swarm.queueDepth() >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("m33 queue depth = %d, want >= %d", swarm.queueDepth(), want)
}

// m33Logger returns a silent logger for the M33 unit tests.
func m33Logger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// newQueueTestSwarm builds a debridSwarm with a controllable stream count.
func newQueueTestSwarm(engine *SwarmEngine, open int) *debridSwarm {
	swarm := &debridSwarm{
		engine:  engine,
		streams: make(map[int]*debridStream, open),
		regions: make(map[int]*debridRegion),
	}
	for i := 0; i < open; i++ {
		swarm.streams[i] = &debridStream{fileIndex: i, swarm: swarm}
	}
	return swarm
}

// releaseOneSlot simulates a stream close: it removes one stream, notifies the
// head waiter and returns whether a waiter was granted.
// commitGrant turns a granted reservation into an open stream.
func commitGrant(swarm *debridSwarm, idx int) {
	swarm.mu.Lock()
	if swarm.pendingOpens > 0 {
		swarm.pendingOpens--
	}
	swarm.streams[idx] = &debridStream{fileIndex: idx, swarm: swarm}
	swarm.mu.Unlock()
}

func releaseOneSlot(swarm *debridSwarm, limit int) bool {
	swarm.mu.Lock()
	if len(swarm.streams) == 0 {
		swarm.mu.Unlock()
		return false
	}
	for idx := range swarm.streams {
		delete(swarm.streams, idx)
		break
	}
	before := swarm.queue
	swarm.grantNextWaiterLocked(limit)
	granted := before != nil && before.granted > 0
	swarm.mu.Unlock()
	return granted
}

func TestM33WaitQueueFairAndCancellable(t *testing.T) {
	engine := &SwarmEngine{clock: time.Now, logger: m33Logger()}
	engine.debridMaxOpenStreams = 2
	swarm := newQueueTestSwarm(engine, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Three waiters arrive in order. Only the head may be granted a freed slot.
	type result struct {
		order int
		err   error
	}
	results := make(chan result, 3)
	var order atomic.Int32
	for i := 0; i < 3; i++ {
		go func() {
			n := int(order.Add(1))
			held, err := engine.acquireDebridOpenSlot(ctx, swarm, 10*time.Second, 8)
			if err == nil && !held {
				err = errors.New("acquire returned neither slot nor error")
			}
			results <- result{order: n, err: err}
		}()
		// Deterministic arrival order: wait until this waiter is actually queued
		// before starting the next one, so scheduler load cannot reorder them.
		waitQueueDepth(t, swarm, i+1)
	}
	if got := swarm.queueDepth(); got != 3 {
		t.Fatalf("m33 queue depth = %d, want 3", got)
	}

	// FIFO: one release admits the first arrival, not the last.
	releaseOneSlot(swarm, 2)
	first := <-results
	if first.err != nil {
		t.Fatalf("m33 first waiter: %v", first.err)
	}
	if first.order != 1 {
		t.Fatalf("m33 FIFO violated: waiter %d admitted first, want 1", first.order)
	}
	// The granted caller commits its reservation into a real stream, exactly like
	// createDebridStream does.
	commitGrant(swarm, 100)

	// Cancellation: the second waiter gives up and must not leak a reservation.
	secondCtx, secondCancel := context.WithCancel(ctx)
	var secondResult error
	var secondWG sync.WaitGroup
	secondWG.Add(1)
	go func() {
		defer secondWG.Done()
		// The second waiter was already queued above; this one re-queues after the
		// next release and then cancels mid-wait.
		_, err := engine.acquireDebridOpenSlot(secondCtx, swarm, 5*time.Second, 8)
		secondResult = err
	}()
	time.Sleep(20 * time.Millisecond)
	swarm.mu.RLock()
	pendingBefore := swarm.pendingOpens
	swarm.mu.RUnlock()
	secondCancel()
	secondWG.Wait()
	if !errors.Is(secondResult, context.Canceled) {
		t.Fatalf("m33 cancelled waiter error = %v, want context.Canceled", secondResult)
	}
	swarm.mu.RLock()
	pendingAfter := swarm.pendingOpens
	swarm.mu.RUnlock()
	if pendingAfter != pendingBefore {
		t.Fatalf("m33 cancelled waiter leaked a reservation: pending %d -> %d", pendingBefore, pendingAfter)
	}

	// Drain the remaining waiters so the goroutines finish: each release grants
	// exactly one waiter, which then commits its slot.
	releaseOneSlot(swarm, 2)
	commitGrant(swarm, 101)
	releaseOneSlot(swarm, 2)
	for i := 0; i < 2; i++ {
		select {
		case res := <-results:
			if res.err != nil && !errors.Is(res.err, ErrOpenQueueTimeout) {
				t.Fatalf("m33 waiter %d: %v", res.order, res.err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("m33 waiter did not complete (remaining %d)", swarm.queueDepth())
		}
	}
}

func TestM33WaitQueueBoundsAndTimeout(t *testing.T) {
	engine := &SwarmEngine{clock: time.Now, logger: m33Logger()}
	engine.debridMaxOpenStreams = 1
	swarm := newQueueTestSwarm(engine, 1)
	ctx := context.Background()

	// Depth cap: one waiting caller fits, the next is refused immediately.
	hold := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = engine.acquireDebridOpenSlot(ctx, swarm, 5*time.Second, 1)
		<-hold
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && swarm.queueDepth() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if swarm.queueDepth() != 1 {
		t.Fatalf("m33 queue depth = %d, want 1", swarm.queueDepth())
	}
	if _, err := engine.acquireDebridOpenSlot(ctx, swarm, time.Second, 1); !errors.Is(err, ErrOpenQueueFull) {
		t.Fatalf("m33 queue-full error = %v, want ErrOpenQueueFull", err)
	}

	// Timeout: bounded wait expires without leaking a reservation.
	start := time.Now()
	if _, err := engine.acquireDebridOpenSlot(ctx, swarm, 100*time.Millisecond, 8); !errors.Is(err, ErrOpenQueueTimeout) {
		t.Fatalf("m33 timeout error = %v, want ErrOpenQueueTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("m33 timeout took %s, want ~100ms", elapsed)
	}
	close(hold)
	wg.Wait()

	// Teardown fails every waiter with the closing sentinel.
	swarm2 := newQueueTestSwarm(engine, 1)
	var failed error
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, failed = engine.acquireDebridOpenSlot(ctx, swarm2, 5*time.Second, 8)
	}()
	for time.Now().Before(time.Now().Add(time.Second)) && swarm2.queueDepth() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	swarm2.mu.Lock()
	swarm2.failWaitersLocked()
	swarm2.mu.Unlock()
	wg.Wait()
	if !errors.Is(failed, ErrDebridStreamClosing) {
		t.Fatalf("m33 teardown error = %v, want ErrDebridStreamClosing", failed)
	}
}

// TestM33WaitQueueKeepsM283ImmediateRefusal: an engine with no configured wait
// (the pre-M33 zero value) must keep rejecting immediately.
func TestM33WaitQueueKeepsM283ImmediateRefusal(t *testing.T) {
	engine := &SwarmEngine{clock: time.Now, logger: m33Logger()}
	engine.debridMaxOpenStreams = 2
	swarm := newQueueTestSwarm(engine, 2)

	start := time.Now()
	_, err := engine.acquireDebridOpenSlot(context.Background(), swarm, 0, 8)
	if !errors.Is(err, ErrDebridStreamLimitReached) {
		t.Fatalf("m33 no-wait error = %v, want ErrDebridStreamLimitReached", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("m33 no-wait path blocked for %s", elapsed)
	}
}

// TestM33QueueDoesNotStarveOtherTorrents: a saturated queue on one swarm must
// not affect another swarm's capacity.
func TestM33QueueDoesNotStarveOtherTorrents(t *testing.T) {
	engine := &SwarmEngine{clock: time.Now, logger: m33Logger()}
	engine.debridMaxOpenStreams = 1
	saturated := newQueueTestSwarm(engine, 1)
	other := newQueueTestSwarm(engine, 0)

	hold := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = engine.acquireDebridOpenSlot(context.Background(), saturated, 3*time.Second, 8)
		<-hold
	}()
	for time.Now().Before(time.Now().Add(time.Second)) && saturated.queueDepth() == 0 {
		time.Sleep(5 * time.Millisecond)
	}

	start := time.Now()
	held, err := engine.acquireDebridOpenSlot(context.Background(), other, time.Second, 8)
	if err != nil || !held {
		t.Fatalf("m33 unrelated swarm acquire = (%t, %v), want (true, nil)", held, err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("m33 unrelated swarm acquire waited %s", elapsed)
	}
	close(hold)
	wg.Wait()
}
