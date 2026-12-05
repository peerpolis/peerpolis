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
	case "INVALID_HASH", "INVALID_METAINFO", "FILE_TOO_LARGE":
		return status.Errorf(codes.InvalidArgument, "%s: %s", op, category)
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
