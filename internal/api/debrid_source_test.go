package api

import (
	"context"
	"errors"
	"testing"

	"github.com/peerpolis/peerpolis/internal/source"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDebridSourceRPCsRequireService(t *testing.T) {
	srv := &GRPCServer{}
	if _, err := srv.GetDebridSourceInfo(context.Background(), &pbv1.GetDebridSourceInfoRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetDebridSourceInfo code = %v", status.Code(err))
	}
	if _, err := srv.RequestDebridSource(context.Background(), &pbv1.RequestDebridSourceRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("RequestDebridSource code = %v", status.Code(err))
	}
	if _, err := srv.GetDebridSourceStatus(context.Background(), &pbv1.GetDebridSourceStatusRequest{RequestId: "x"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetDebridSourceStatus code = %v", status.Code(err))
	}
	if _, err := srv.ReportDebridSourceFill(context.Background(), &pbv1.ReportDebridSourceFillRequest{RequestId: "x"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ReportDebridSourceFill code = %v", status.Code(err))
	}
}

func TestMapDebridSourceErrorCategories(t *testing.T) {
	cases := []struct {
		err  error
		code codes.Code
	}{
		{&source.RejectedError{Reason: "UNAUTHORIZED"}, codes.Unauthenticated},
		{&source.RejectedError{Reason: "POLICY_DENIED"}, codes.PermissionDenied},
		{&source.RejectedError{Reason: "QUOTA_EXCEEDED"}, codes.ResourceExhausted},
		{&source.RejectedError{Reason: "INVALID_HASH"}, codes.InvalidArgument},
		{&source.RejectedError{Reason: "TIMEOUT"}, codes.DeadlineExceeded},
		{&source.RejectedError{Reason: "PROVIDER_UNAVAILABLE"}, codes.Unavailable},
		{errors.New("internal boom"), codes.Internal},
	}
	for _, tc := range cases {
		if got := status.Code(mapDebridSourceError("test", tc.err)); got != tc.code {
			t.Fatalf("mapDebridSourceError(%v) = %v, want %v", tc.err, got, tc.code)
		}
	}
}

func TestCancelOutcomesTerminalError(t *testing.T) {
	cancelled := &pbv1.DebridSourceCancelOutcome{
		State: pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED, AlreadyTerminal: true,
	}
	failed := &pbv1.DebridSourceCancelOutcome{
		State: pbv1.DebridSourceState_DEBRID_SOURCE_STATE_FAILED, AlreadyTerminal: true,
	}
	live := &pbv1.DebridSourceCancelOutcome{State: pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED}
	cases := []struct {
		name     string
		outcomes []*pbv1.DebridSourceCancelOutcome
		wantCode codes.Code
	}{
		{"empty", nil, codes.OK},
		{"first cancel", []*pbv1.DebridSourceCancelOutcome{live}, codes.OK},
		{"idempotent cancelled", []*pbv1.DebridSourceCancelOutcome{cancelled}, codes.OK},
		{"already failed", []*pbv1.DebridSourceCancelOutcome{failed}, codes.FailedPrecondition},
		{"mixed", []*pbv1.DebridSourceCancelOutcome{failed, live}, codes.OK},
	}
	for _, tc := range cases {
		err := cancelOutcomesTerminalError(tc.outcomes)
		if got := status.Code(err); got != tc.wantCode {
			t.Fatalf("%s: code = %v, want %v (err=%v)", tc.name, got, tc.wantCode, err)
		}
	}
}
