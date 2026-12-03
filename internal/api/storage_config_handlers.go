package api

import (
	"context"
	"errors"

	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GetStorageConfig reports active/configured storage roots, usage and ownership state.
func (s *GRPCServer) GetStorageConfig(ctx context.Context, _ *pbv1.GetStorageConfigRequest) (*pbv1.GetStorageConfigResponse, error) {
	if s.storageCfg == nil {
		return nil, status.Error(codes.FailedPrecondition, "storage config service is not initialized")
	}
	resp, err := s.storageCfg.Get(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get storage config: %v", err)
	}
	return resp, nil
}

// SetStorageConfig validates and persists new pool/cache roots without moving any data.
func (s *GRPCServer) SetStorageConfig(ctx context.Context, req *pbv1.SetStorageConfigRequest) (*pbv1.SetStorageConfigResponse, error) {
	if s.storageCfg == nil {
		return nil, status.Error(codes.FailedPrecondition, "storage config service is not initialized")
	}
	resp, err := s.storageCfg.Set(ctx, req)
	if err != nil {
		switch {
		case errors.Is(err, storage.ErrStoragePathInvalid), errors.Is(err, storage.ErrStoragePathOverlap):
			return nil, status.Errorf(codes.InvalidArgument, "set storage config: %v", err)
		case errors.Is(err, storage.ErrStorageRootForeign), errors.Is(err, storage.ErrStoragePathNotEmpty):
			return nil, status.Errorf(codes.FailedPrecondition, "set storage config: %v", err)
		default:
			return nil, status.Errorf(codes.Internal, "set storage config: %v", err)
		}
	}
	return resp, nil
}
