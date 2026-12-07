package library

import (
	"sort"
	"strings"
	"sync"
)

// ReasonCount holds one bounded-cardinality outcome reason and its count.
type ReasonCount struct {
	Reason string
	Count  uint64
}

// PromotionCountersSnapshot is a point-in-time snapshot of verified-fill
// promotion, pre-flight dedupe, and auto_cache eviction counters.
type PromotionCountersSnapshot struct {
	PromotedItemsTotal        uint64
	PromotedBytesTotal        uint64
	DuplicateItemsTotal       uint64
	PreflightDedupeHitsTotal  uint64
	PreflightDedupeBytesTotal uint64
	SkippedItemsTotal         uint64
	DeferredItemsTotal        uint64
	FailedItemsTotal          uint64
	EvictionsTotal            uint64
	EvictedBytesTotal         uint64
	SkipsByReason             []ReasonCount // Sorted ascending by Reason
	FailuresByReason          []ReasonCount // Sorted ascending by Reason
}

// NormalizeSkipReason maps a promotion skip reason onto the bounded Milestone 19.4
// vocabulary so unexpected inputs can never inflate metric label cardinality.
func NormalizeSkipReason(reason string) string {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "policy_disabled",
		"origin_filtered",
		"file_cap",
		"album_cap",
		"auto_cache_budget",
		"insufficient_disk",
		"in_progress",
		"promotion_not_configured":
		return strings.ToLower(strings.TrimSpace(reason))
	default:
		return "other"
	}
}

// NormalizeFailureReason maps a promotion failure reason onto the bounded
// Milestone 19.4 vocabulary so unexpected inputs can never inflate label cardinality.
func NormalizeFailureReason(reason string) string {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "empty_staging_path",
		"staging_missing",
		"staging_unreadable",
		"not_a_regular_file",
		"empty_file",
		"size_mismatch",
		"capacity_check_failed",
		"stage_reserve_failed",
		"copy_failed",
		"ingest_failed",
		"ingest_empty",
		"library_rejected":
		return strings.ToLower(strings.TrimSpace(reason))
	default:
		return "other"
	}
}

// PromotionMetrics records thread-safe, bounded-label counters for verified-fill
// auto-promotion, pre-flight library dedupe, and auto_cache eviction.
type PromotionMetrics struct {
	mu                       sync.Mutex
	promotedItemsTotal       uint64
	promotedBytesTotal       uint64
	duplicateItemsTotal      uint64
	preflightDedupeHitsTotal uint64
	preflightDedupeBytes     uint64
	skippedItemsTotal        uint64
	deferredItemsTotal       uint64
	failedItemsTotal         uint64
	evictionsTotal           uint64
	evictedBytesTotal        uint64
	skipsByReason            map[string]uint64
	failuresByReason         map[string]uint64
}

// NewPromotionMetrics constructs a ready PromotionMetrics recorder.
func NewPromotionMetrics() *PromotionMetrics {
	return &PromotionMetrics{
		skipsByReason:    make(map[string]uint64),
		failuresByReason: make(map[string]uint64),
	}
}

// RecordPromoted increments the imported-fill counters by one item and bytes.
func (m *PromotionMetrics) RecordPromoted(bytes uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.promotedItemsTotal++
	m.promotedBytesTotal += bytes
	m.mu.Unlock()
}

// RecordDuplicate increments the ingest-time duplicate counter.
func (m *PromotionMetrics) RecordDuplicate() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.duplicateItemsTotal++
	m.mu.Unlock()
}

// RecordPreflightDedupe increments pre-flight ResolveByPiecesRoot dedupe counters.
func (m *PromotionMetrics) RecordPreflightDedupe(bytes uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.preflightDedupeHitsTotal++
	m.preflightDedupeBytes += bytes
	m.mu.Unlock()
}

// RecordSkip records one skipped fill under a normalized bounded reason.
func (m *PromotionMetrics) RecordSkip(reason string) {
	if m == nil {
		return
	}
	norm := NormalizeSkipReason(reason)
	m.mu.Lock()
	if m.skipsByReason == nil {
		m.skipsByReason = make(map[string]uint64)
	}
	m.skippedItemsTotal++
	m.skipsByReason[norm]++
	m.mu.Unlock()
}

// RecordDeferred increments the deferred-promotion counter (link_failed).
func (m *PromotionMetrics) RecordDeferred() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.deferredItemsTotal++
	m.mu.Unlock()
}

// RecordFailure records one failed promotion under a normalized bounded reason.
func (m *PromotionMetrics) RecordFailure(reason string) {
	if m == nil {
		return
	}
	norm := NormalizeFailureReason(reason)
	m.mu.Lock()
	if m.failuresByReason == nil {
		m.failuresByReason = make(map[string]uint64)
	}
	m.failedItemsTotal++
	m.failuresByReason[norm]++
	m.mu.Unlock()
}

// RecordEviction increments the auto_cache eviction counters.
func (m *PromotionMetrics) RecordEviction(bytes uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.evictionsTotal++
	m.evictedBytesTotal += bytes
	m.mu.Unlock()
}

// Snapshot returns a deterministic, sorted copy of all counters.
func (m *PromotionMetrics) Snapshot() PromotionCountersSnapshot {
	if m == nil {
		return PromotionCountersSnapshot{}
	}
	m.mu.Lock()
	snap := PromotionCountersSnapshot{
		PromotedItemsTotal:        m.promotedItemsTotal,
		PromotedBytesTotal:        m.promotedBytesTotal,
		DuplicateItemsTotal:       m.duplicateItemsTotal,
		PreflightDedupeHitsTotal:  m.preflightDedupeHitsTotal,
		PreflightDedupeBytesTotal: m.preflightDedupeBytes,
		SkippedItemsTotal:         m.skippedItemsTotal,
		DeferredItemsTotal:        m.deferredItemsTotal,
		FailedItemsTotal:          m.failedItemsTotal,
		EvictionsTotal:            m.evictionsTotal,
		EvictedBytesTotal:         m.evictedBytesTotal,
		SkipsByReason:             sortedReasonCounts(m.skipsByReason),
		FailuresByReason:          sortedReasonCounts(m.failuresByReason),
	}
	m.mu.Unlock()
	return snap
}

func sortedReasonCounts(src map[string]uint64) []ReasonCount {
	if len(src) == 0 {
		return nil
	}
	out := make([]ReasonCount, 0, len(src))
	for reason, count := range src {
		out = append(out, ReasonCount{Reason: reason, Count: count})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Reason < out[j].Reason
	})
	return out
}
