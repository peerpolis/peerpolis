package diag

import (
	"context"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/library"
)

type fakeLibraryTelemetryProvider struct {
	snap LibraryTelemetrySnapshot
}

func (f fakeLibraryTelemetryProvider) LibraryTelemetry(context.Context) (LibraryTelemetrySnapshot, error) {
	return f.snap, nil
}

func TestM194DiagnosticsAndPrometheusMetrics(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Unsorted origins and reasons, plus an unbounded reason string that must be clamped to "other".
	collector := NewCollector(CollectorConfig{
		Library: fakeLibraryTelemetryProvider{
			snap: LibraryTelemetrySnapshot{
				AutoPromote:               true,
				AutoPromoteOrigins:        []string{"external", "debrid"},
				AutoPromoteMaxFileBytes:   2 << 30,
				AutoPromoteMaxAlbumBytes:  10 << 30,
				AutoPromoteMaxTotalBytes:  20 << 30,
				AutoPromoteMinFreeBytes:   2 << 30,
				AutoPromoteMinFreePercent: 5,
				AutoPromotePinKind:        "auto_cache",
				Counters: library.PromotionCountersSnapshot{
					PromotedItemsTotal:        5,
					PromotedBytesTotal:        10240,
					DuplicateItemsTotal:       2,
					PreflightDedupeHitsTotal:  3,
					PreflightDedupeBytesTotal: 8192,
					SkippedItemsTotal:         4,
					DeferredItemsTotal:        1,
					FailedItemsTotal:          2,
					EvictionsTotal:            2,
					EvictedBytesTotal:         4096,
					SkipsByReason: []library.ReasonCount{
						{Reason: "file_cap", Count: 2},
						{Reason: "transfer-abc123-secret-path", Count: 1},
						{Reason: "album_cap", Count: 1},
					},
					FailuresByReason: []library.ReasonCount{
						{Reason: "staging_missing", Count: 1},
						{Reason: "/home/user/private.flac", Count: 1},
					},
				},
				LibraryItems:                    12,
				LibraryBytes:                    50000,
				LibraryDedupeHits:               4,
				LibraryDuplicatesPreventedBytes: 12000,
				LibraryAutoCachePins:            6,
			},
		},
	})

	snap, err := collector.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snap.LibraryPromotion == nil {
		t.Fatal("expected LibraryPromotion populated")
	}

	protoResp := snap.ToProto()
	lp := protoResp.GetLibraryPromotion()
	if lp == nil {
		t.Fatal("ToProto() omitted library_promotion")
	}
	if got := lp.GetAutoPromoteOrigins(); len(got) != 2 || got[0] != "debrid" || got[1] != "external" {
		t.Fatalf("origins not sorted: %v", got)
	}
	if lp.GetPromotedItemsTotal() != 5 || lp.GetPromotedBytesTotal() != 10240 ||
		lp.GetPreflightDedupeHitsTotal() != 3 || lp.GetEvictionsTotal() != 2 ||
		lp.GetLibraryItems() != 12 || lp.GetLibraryAutoCachePins() != 6 {
		t.Fatalf("unexpected proto counters: %+v", lp)
	}
	if skips := lp.GetSkipsByReason(); len(skips) != 3 || skips[0].GetReason() != "album_cap" || skips[1].GetReason() != "file_cap" {
		t.Fatalf("skips_by_reason not sorted ascending: %+v", skips)
	}

	metrics := RenderNodeMetrics(snap)
	for _, want := range []string{
		"peerpolis_library_auto_promote 1",
		"peerpolis_library_auto_cache_budget_bytes 21474836480",
		"peerpolis_library_items 12",
		"peerpolis_library_bytes 50000",
		"peerpolis_library_auto_cache_pins 6",
		"peerpolis_library_dedupe_hits_total 4",
		"peerpolis_library_duplicates_prevented_bytes_total 12000",
		`peerpolis_library_fill_promotions_total{status="imported"} 5`,
		`peerpolis_library_fill_promotions_total{status="duplicate"} 2`,
		`peerpolis_library_fill_promotions_total{status="skipped"} 4`,
		`peerpolis_library_fill_promotions_total{status="deferred"} 1`,
		`peerpolis_library_fill_promotions_total{status="failed"} 2`,
		"peerpolis_library_fill_promoted_bytes_total 10240",
		`peerpolis_library_fill_promotion_skips_total{reason="album_cap"} 1`,
		`peerpolis_library_fill_promotion_skips_total{reason="file_cap"} 2`,
		`peerpolis_library_fill_promotion_skips_total{reason="other"} 1`,
		`peerpolis_library_fill_promotion_failures_total{reason="other"} 1`,
		`peerpolis_library_fill_promotion_failures_total{reason="staging_missing"} 1`,
		"peerpolis_library_preflight_dedupe_hits_total 3",
		"peerpolis_library_preflight_dedupe_bytes_total 8192",
		"peerpolis_library_auto_cache_evictions_total 2",
		"peerpolis_library_auto_cache_evicted_bytes_total 4096",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, metrics)
		}
	}
	for _, forbidden := range []string{"transfer-abc123-secret-path", "/home/user/private.flac"} {
		if strings.Contains(metrics, forbidden) {
			t.Fatalf("metrics leaked high-cardinality label %q:\n%s", forbidden, metrics)
		}
	}

	// Nil LibraryTelemetryProvider leaves LibraryPromotion nil and emits no library metrics.
	nilSnap, err := NewCollector(CollectorConfig{}).Snapshot(ctx)
	if err != nil {
		t.Fatalf("nil collector Snapshot: %v", err)
	}
	if nilSnap.LibraryPromotion != nil {
		t.Fatal("expected nil LibraryPromotion when provider absent")
	}
	for _, line := range strings.Split(RenderNodeMetrics(nilSnap), "\n") {
		if strings.HasPrefix(line, "peerpolis_library_") && !strings.HasPrefix(line, "peerpolis_library_audit_") {
			t.Fatalf("unexpected peerpolis_library_ metric when provider absent: %s", line)
		}
	}
}
