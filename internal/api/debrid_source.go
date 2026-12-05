package api

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/source"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WatchDebridSourceFills streams owner-side fill requests to the local client.
// The client holds the provider key, mints the link for its own account, and
// invokes OpenDebridPublicStream; the daemon never sees a credential or URL.
func (s *GRPCServer) WatchDebridSourceFills(_ *pbv1.WatchDebridSourceFillsRequest, stream pbv1.DaemonService_WatchDebridSourceFillsServer) error {
	if s.debridSource == nil {
		return status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	events, err := s.debridSource.WatchFills(stream.Context())
	if err != nil {
		return mapDebridSourceError("watch debrid source fills", err)
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

// ReportDebridSourceFill acknowledges a fill event. A false accepted value
// declines the fill with a category-only reason.
func (s *GRPCServer) ReportDebridSourceFill(ctx context.Context, req *pbv1.ReportDebridSourceFillRequest) (*pbv1.ReportDebridSourceFillResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	requestID := strings.TrimSpace(req.GetRequestId())
	if requestID == "" {
		return nil, status.Error(codes.InvalidArgument, "report debrid source fill: request_id is required")
	}
	if err := s.debridSource.ReportFill(requestID, req.GetAccepted(), req.GetReasonCode()); err != nil {
		return nil, mapDebridSourceError("report debrid source fill", err)
	}
	return &pbv1.ReportDebridSourceFillResponse{}, nil
}

// RequestDebridSource asks a configured source peer to materialise one file.
// The returned request id is polled with GetDebridSourceStatus.
func (s *GRPCServer) RequestDebridSource(ctx context.Context, req *pbv1.RequestDebridSourceRequest) (*pbv1.RequestDebridSourceResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	timeout := time.Duration(req.GetTimeoutMs()) * time.Millisecond
	requestID, state, err := s.debridSource.RequestSource(ctx, source.RequesterRequest{
		PeerID:       strings.TrimSpace(req.GetPeerId()),
		Multiaddr:    strings.TrimSpace(req.GetMultiaddr()),
		InfoHash:     strings.TrimSpace(req.GetInfoHash()),
		FileIndex:    req.GetFileIndex(),
		ExpectedSize: req.GetExpectedSize(),
		Metainfo:     req.GetMetainfo(),
		Timeout:      timeout,
	})
	if err != nil {
		var rejected *source.RejectedError
		if errors.As(err, &rejected) {
			return nil, status.Error(codes.PermissionDenied, "request debrid source: "+rejected.Reason)
		}
		return nil, mapDebridSourceError("request debrid source", err)
	}
	return &pbv1.RequestDebridSourceResponse{RequestId: requestID, State: state}, nil
}

// GetDebridSourceStatus returns the latest requester-side state for a request.
func (s *GRPCServer) GetDebridSourceStatus(ctx context.Context, req *pbv1.GetDebridSourceStatusRequest) (*pbv1.GetDebridSourceStatusResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	requestID := strings.TrimSpace(req.GetRequestId())
	if requestID == "" {
		return nil, status.Error(codes.InvalidArgument, "get debrid source status: request_id is required")
	}
	resp, ok := s.debridSource.GetSourceStatus(requestID)
	if !ok {
		return nil, status.Error(codes.NotFound, "debrid source request not found")
	}
	return resp, nil
}

// GetDebridSourceInfo returns owner-role configuration and counters.
func (s *GRPCServer) GetDebridSourceInfo(ctx context.Context, _ *pbv1.GetDebridSourceInfoRequest) (*pbv1.GetDebridSourceInfoResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	return s.debridSource.Info(), nil
}

func mapDebridSourceError(op string, err error) error {
	category := source.CategoryOf(err)
	switch category {
	case "UNAUTHORIZED":
		return status.Errorf(codes.Unauthenticated, "%s: %s", op, category)
	case "POLICY_DENIED":
		return status.Errorf(codes.PermissionDenied, "%s: %s", op, category)
	case "QUOTA_EXCEEDED", "BUDGET_EXHAUSTED", "QUEUE_FULL":
		return status.Errorf(codes.ResourceExhausted, "%s: %s", op, category)
	case "INVALID_HASH", "INVALID_METAINFO", "FILE_TOO_LARGE", "METAINFO_UNAVAILABLE":
		return status.Errorf(codes.InvalidArgument, "%s: %s", op, category)
	case "UNVERIFIED", "INTERRUPTED", "ALREADY_TERMINAL", "NOT_CANCELLABLE":
		return status.Errorf(codes.FailedPrecondition, "%s: %s", op, category)
	case "UNSUPPORTED":
		return status.Errorf(codes.Unimplemented, "%s: %s", op, category)
	case "TIMEOUT":
		return status.Errorf(codes.DeadlineExceeded, "%s: %s", op, category)
	case "CANCELLED":
		return status.Errorf(codes.Canceled, "%s: %s", op, category)
	case "SOURCE_OWNER_OFFLINE", "PROVIDER_UNAVAILABLE", "PROVIDER_RATE_LIMITED", "PROVIDER_NO_CACHE":
		return status.Errorf(codes.Unavailable, "%s: %s", op, category)
	default:
		return status.Errorf(codes.Internal, "%s: %s", op, category)
	}
}

// CancelDebridSource cancels the local requester request and/or owner fill for
// an id. The response is always built from the post-transition state; it never
// claims the owner stopped a fill that is still running.
func (s *GRPCServer) CancelDebridSource(ctx context.Context, req *pbv1.CancelDebridSourceRequest) (*pbv1.CancelDebridSourceResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	requestID := strings.TrimSpace(req.GetRequestId())
	if requestID == "" {
		return nil, status.Error(codes.InvalidArgument, "cancel debrid source: request_id is required")
	}
	role := req.GetRole()
	switch role {
	case pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_UNSPECIFIED,
		pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER,
		pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER:
	default:
		return nil, status.Error(codes.InvalidArgument, "cancel debrid source: invalid role")
	}
	outcomes, err := s.debridSource.CancelRequest(ctx, requestID, role)
	if err != nil {
		if errors.Is(err, source.ErrRequestNotFound) {
			return nil, status.Error(codes.NotFound, "cancel debrid source: request not found")
		}
		return nil, mapDebridSourceError("cancel debrid source", err)
	}
	if err := cancelOutcomesTerminalError(outcomes); err != nil {
		return nil, err
	}
	return &pbv1.CancelDebridSourceResponse{Outcomes: outcomes}, nil
}

// cancelOutcomesTerminalError maps "nothing was cancelled because every target
// was already terminal in a non-CANCELLED state" to FailedPrecondition. A
// repeated cancel of an already-CANCELLED target stays idempotent OK.
func cancelOutcomesTerminalError(outcomes []*pbv1.DebridSourceCancelOutcome) error {
	if len(outcomes) == 0 {
		return nil
	}
	for _, out := range outcomes {
		if !out.GetAlreadyTerminal() {
			return nil
		}
		if out.GetState() == pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED {
			return nil
		}
	}
	return status.Error(codes.FailedPrecondition, "cancel debrid source: ALREADY_TERMINAL")
}

// ListDebridSourceRequests returns persisted requester requests and/or owner
// fills with deterministic keyset pagination.
func (s *GRPCServer) ListDebridSourceRequests(ctx context.Context, req *pbv1.ListDebridSourceRequestsRequest) (*pbv1.ListDebridSourceRequestsResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	role := req.GetRole()
	var filterRole source.Role
	switch role {
	case pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_UNSPECIFIED:
	case pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER:
		filterRole = source.RoleRequester
	case pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER:
		filterRole = source.RoleOwner
	default:
		return nil, status.Error(codes.InvalidArgument, "list debrid source requests: invalid role")
	}
	states := make([]string, 0, len(req.GetStates()))
	for _, st := range req.GetStates() {
		name, ok := sourceStateName(st)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "list debrid source requests: invalid state")
		}
		states = append(states, name)
	}
	filter := source.ListFilter{
		Role:      filterRole,
		States:    states,
		Limit:     int(req.GetLimit()),
		PageToken: strings.TrimSpace(req.GetPageToken()),
	}
	if ms := req.GetUpdatedSinceMs(); ms > 0 {
		filter.UpdatedSince = time.UnixMilli(ms).UTC()
	}
	rows, next, err := s.debridSource.ListRequests(ctx, filter)
	if err != nil {
		if strings.Contains(err.Error(), "page token") {
			return nil, status.Error(codes.InvalidArgument, "list debrid source requests: invalid page_token")
		}
		return nil, mapDebridSourceError("list debrid source requests", err)
	}
	return &pbv1.ListDebridSourceRequestsResponse{Requests: rows, NextPageToken: next}, nil
}

// sourceStateName maps the wire enum to the canonical persisted state string.
func sourceStateName(st pbv1.DebridSourceState) (string, bool) {
	switch st {
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_QUEUED:
		return "QUEUED", true
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_FETCHING:
		return "FETCHING", true
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_VERIFIED:
		return "VERIFIED", true
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_SEEDING:
		return "SEEDING", true
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_EXPIRED:
		return "EXPIRED", true
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_FAILED:
		return "FAILED", true
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED:
		return "CANCELLED", true
	case pbv1.DebridSourceState_DEBRID_SOURCE_STATE_REJECTED:
		return "REJECTED", true
	default:
		return "", false
	}
}
