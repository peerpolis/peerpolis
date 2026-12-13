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

// Core M42: the API surface for bounded cross-device library inventory.
// Publishing always targets this daemon's Tier 0 self-group; device identity and
// revision are set by the daemon, never trusted from the caller.

func (s *GRPCServer) PublishLibraryInventoryState(ctx context.Context, req *pbv1.PublishLibraryInventoryStateRequest) (*pbv1.PublishLibraryInventoryStateResponse, error) {
	if s.groups == nil {
		return nil, status.Error(codes.FailedPrecondition, "group manager is not initialized")
	}
	throttled, state, err := s.groups.PublishLibraryInventoryState(ctx, req.GetState())
	if err != nil {
		if errors.Is(err, control.ErrLibraryInventoryInvalid) {
			return nil, status.Errorf(codes.InvalidArgument, "publish library inventory: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "publish library inventory: %v", err)
	}
	return &pbv1.PublishLibraryInventoryStateResponse{
		Throttled:   throttled,
		Revision:    state.GetRevision(),
		UpdatedAtMs: state.GetUpdatedAtMs(),
	}, nil
}

func (s *GRPCServer) GetLibraryInventoryState(ctx context.Context, req *pbv1.GetLibraryInventoryStateRequest) (*pbv1.GetLibraryInventoryStateResponse, error) {
	if s.groups == nil {
		return nil, status.Error(codes.FailedPrecondition, "group manager is not initialized")
	}
	maxAge := time.Duration(req.GetMaxAgeDays()) * 24 * time.Hour
	states, err := s.groups.ListLibraryInventoryStates(ctx, maxAge)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get library inventory: %v", err)
	}
	return &pbv1.GetLibraryInventoryStateResponse{States: states}, nil
}
