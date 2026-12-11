package api

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/peerpolis/peerpolis/internal/control"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M37.1: the API surface for durable cross-device continuity. Publishing is
// always into this daemon's Tier 0 self-group; the device identity is set by the
// daemon, never by the caller.

func (s *GRPCServer) PublishContinuityState(ctx context.Context, req *pbv1.PublishContinuityStateRequest) (*pbv1.PublishContinuityStateResponse, error) {
	if s.groups == nil {
		return nil, status.Error(codes.FailedPrecondition, "group manager is not initialized")
	}
	throttled, state, err := s.groups.PublishContinuityState(ctx, req.GetState())
	if err != nil {
		if errors.Is(err, control.ErrContinuityInvalid) {
			return nil, status.Errorf(codes.InvalidArgument, "publish continuity state: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "publish continuity state: %v", err)
	}
	return &pbv1.PublishContinuityStateResponse{
		Throttled:   throttled,
		Revision:    state.GetRevision(),
		UpdatedAtMs: state.GetUpdatedAtMs(),
	}, nil
}

func (s *GRPCServer) GetContinuityState(ctx context.Context, req *pbv1.GetContinuityStateRequest) (*pbv1.GetContinuityStateResponse, error) {
	if s.groups == nil {
		return nil, status.Error(codes.FailedPrecondition, "group manager is not initialized")
	}
	maxAge := time.Duration(req.GetMaxAgeDays()) * 24 * time.Hour
	states, err := s.groups.ListContinuityStates(ctx, maxAge)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get continuity state: %v", err)
	}
	return &pbv1.GetContinuityStateResponse{States: states}, nil
}
