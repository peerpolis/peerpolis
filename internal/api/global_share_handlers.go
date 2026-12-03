package api

import (
	"context"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AddGlobalShareMount registers a global default shared folder (Milestone 12).
func (s *GRPCServer) AddGlobalShareMount(ctx context.Context, req *pbv1.AddGlobalShareMountRequest) (*pbv1.AddGlobalShareMountResponse, error) {
	if s.globalShares == nil {
		return nil, status.Error(codes.FailedPrecondition, "global share reconciler is not initialized")
	}
	resp, err := s.globalShares.AddGlobalShare(ctx, req)
	if err != nil {
		return nil, mapGlobalShareError("add global share", err)
	}
	return resp, nil
}

// ListGlobalShareMounts returns global shares and their per-group materialization states.
func (s *GRPCServer) ListGlobalShareMounts(ctx context.Context, req *pbv1.ListGlobalShareMountsRequest) (*pbv1.ListGlobalShareMountsResponse, error) {
	if s.globalShares == nil {
		return nil, status.Error(codes.FailedPrecondition, "global share reconciler is not initialized")
	}
	resp, err := s.globalShares.ListGlobalShares(ctx, req.GetGlobalShareId(), req.GetGroupId())
	if err != nil {
		return nil, mapGlobalShareError("list global shares", err)
	}
	return resp, nil
}

// RemoveGlobalShareMount revokes manifests, drops swarms and deletes a global share.
func (s *GRPCServer) RemoveGlobalShareMount(ctx context.Context, req *pbv1.RemoveGlobalShareMountRequest) (*pbv1.RemoveGlobalShareMountResponse, error) {
	if s.globalShares == nil {
		return nil, status.Error(codes.FailedPrecondition, "global share reconciler is not initialized")
	}
	resp, err := s.globalShares.RemoveGlobalShare(ctx, req)
	if err != nil {
		return nil, mapGlobalShareError("remove global share", err)
	}
	return resp, nil
}

// SetGroupShareOverride enables, disables or clears a global share for one group.
func (s *GRPCServer) SetGroupShareOverride(ctx context.Context, req *pbv1.SetGroupShareOverrideRequest) (*pbv1.SetGroupShareOverrideResponse, error) {
	if s.globalShares == nil {
		return nil, status.Error(codes.FailedPrecondition, "global share reconciler is not initialized")
	}
	resp, err := s.globalShares.SetOverride(ctx, req)
	if err != nil {
		return nil, mapGlobalShareError("set group share override", err)
	}
	return resp, nil
}
