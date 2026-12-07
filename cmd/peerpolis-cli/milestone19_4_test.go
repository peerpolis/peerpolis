package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
)

type fakeM194DiagClient struct {
	pbv1.DaemonServiceClient
	resp *pbv1.GetDiagnosticsResponse
}

func (f *fakeM194DiagClient) GetDiagnostics(_ context.Context, _ *pbv1.GetDiagnosticsRequest, _ ...grpc.CallOption) (*pbv1.GetDiagnosticsResponse, error) {
	return f.resp, nil
}

func TestM194CLIDiagLibraryPromotionTextAndJSON(t *testing.T) {
	client := &fakeM194DiagClient{
		resp: &pbv1.GetDiagnosticsResponse{
			NatReachability: pbv1.NATReachability_NAT_REACHABILITY_PRIVATE,
			LibraryPromotion: &pbv1.LibraryPromotionTelemetry{
				AutoPromote:               true,
				AutoPromoteOrigins:        []string{"debrid", "external"},
				AutoPromoteMaxTotalBytes:  20 << 30,
				PromotedItemsTotal:        7,
				PromotedBytesTotal:        123456,
				DuplicateItemsTotal:       2,
				PreflightDedupeHitsTotal:  3,
				PreflightDedupeBytesTotal: 654321,
				SkippedItemsTotal:         4,
				DeferredItemsTotal:        1,
				FailedItemsTotal:          1,
				EvictionsTotal:            2,
				EvictedBytesTotal:         4096,
				LibraryItems:              9,
				LibraryBytes:              999999,
				LibraryDedupeHits:         5,
				SkipsByReason: []*pbv1.ReasonCount{
					{Reason: "album_cap", Count: 1},
					{Reason: "file_cap", Count: 3},
				},
				FailuresByReason: []*pbv1.ReasonCount{
					{Reason: "size_mismatch", Count: 1},
				},
			},
		},
	}

	var out bytes.Buffer
	if err := runDiagCommand(context.Background(), client, nil, false, &out); err != nil {
		t.Fatalf("runDiagCommand text: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"library_promotion auto_promote=true max_total_bytes=21474836480 promoted_items=7 promoted_bytes=123456 duplicate_items=2 preflight_dedupe_hits=3 preflight_dedupe_bytes=654321 skipped=4 deferred=1 failed=1 evictions=2 evicted_bytes=4096 library_items=9 library_bytes=999999 library_dedupe_hits=5",
		"library_promotion_skip reason=album_cap count=1",
		"library_promotion_skip reason=file_cap count=3",
		"library_promotion_failure reason=size_mismatch count=1",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("diag text output missing %q:\n%s", want, text)
		}
	}

	out.Reset()
	if err := runDiagCommand(context.Background(), client, nil, true, &out); err != nil {
		t.Fatalf("runDiagCommand json: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("unmarshal diag json: %v\n%s", err, out.String())
	}
	if _, ok := decoded["library_promotion"]; !ok {
		t.Fatalf("diag json missing library_promotion: %s", out.String())
	}
}
