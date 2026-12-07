package library

import (
	"sync"
	"testing"
)

func TestPromotionMetricsNormalizationSortingAndConcurrency(t *testing.T) {
	t.Parallel()
	m := NewPromotionMetrics()

	m.RecordPromoted(1024)
	m.RecordPromoted(2048)
	m.RecordDuplicate()
	m.RecordPreflightDedupe(4096)
	m.RecordSkip("file_cap")
	m.RecordSkip("policy_disabled")
	m.RecordSkip("unbounded-transfer-12345")
	m.RecordDeferred()
	m.RecordFailure("size_mismatch")
	m.RecordFailure("unexpected:/tmp/secret/path")
	m.RecordEviction(512)

	snap := m.Snapshot()
	if snap.PromotedItemsTotal != 2 || snap.PromotedBytesTotal != 3072 {
		t.Fatalf("promoted = %d/%d", snap.PromotedItemsTotal, snap.PromotedBytesTotal)
	}
	if snap.DuplicateItemsTotal != 1 {
		t.Fatalf("duplicate = %d", snap.DuplicateItemsTotal)
	}
	if snap.PreflightDedupeHitsTotal != 1 || snap.PreflightDedupeBytesTotal != 4096 {
		t.Fatalf("preflight = %d/%d", snap.PreflightDedupeHitsTotal, snap.PreflightDedupeBytesTotal)
	}
	if snap.SkippedItemsTotal != 3 || snap.DeferredItemsTotal != 1 || snap.FailedItemsTotal != 2 {
		t.Fatalf("skipped/deferred/failed = %d/%d/%d", snap.SkippedItemsTotal, snap.DeferredItemsTotal, snap.FailedItemsTotal)
	}
	if snap.EvictionsTotal != 1 || snap.EvictedBytesTotal != 512 {
		t.Fatalf("evictions = %d/%d", snap.EvictionsTotal, snap.EvictedBytesTotal)
	}

	// SkipsByReason must be sorted ascending and normalize unknown reasons to "other".
	wantSkips := []ReasonCount{
		{Reason: "file_cap", Count: 1},
		{Reason: "other", Count: 1},
		{Reason: "policy_disabled", Count: 1},
	}
	if len(snap.SkipsByReason) != len(wantSkips) {
		t.Fatalf("skips_by_reason = %+v, want %+v", snap.SkipsByReason, wantSkips)
	}
	for i := range wantSkips {
		if snap.SkipsByReason[i] != wantSkips[i] {
			t.Fatalf("skips_by_reason[%d] = %+v, want %+v", i, snap.SkipsByReason[i], wantSkips[i])
		}
	}

	wantFailures := []ReasonCount{
		{Reason: "other", Count: 1},
		{Reason: "size_mismatch", Count: 1},
	}
	if len(snap.FailuresByReason) != len(wantFailures) {
		t.Fatalf("failures_by_reason = %+v, want %+v", snap.FailuresByReason, wantFailures)
	}
	for i := range wantFailures {
		if snap.FailuresByReason[i] != wantFailures[i] {
			t.Fatalf("failures_by_reason[%d] = %+v, want %+v", i, snap.FailuresByReason[i], wantFailures[i])
		}
	}

	// Concurrent updates and snapshots must be race-free.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				m.RecordPromoted(10)
				m.RecordSkip("origin_filtered")
				m.RecordFailure("staging_missing")
				m.RecordEviction(5)
				_ = m.Snapshot()
			}
		}()
	}
	wg.Wait()
	final := m.Snapshot()
	if final.PromotedItemsTotal != 2+8*50 {
		t.Fatalf("concurrent promoted = %d, want %d", final.PromotedItemsTotal, 2+8*50)
	}
}
