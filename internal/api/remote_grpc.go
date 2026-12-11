package api

import (
	"context"
	"errors"
	"fmt"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AttachRemoteControl wires the Core M35 token service and (optional) HTTP
// console into the gRPC server. The console may be nil when the listener is
// disabled; token lifecycle still works so the CLI can provision a token before
// the operator enables LAN exposure.
func (s *GRPCServer) AttachRemoteControl(tokens *RemoteTokenService, console *RemoteServer) {
	s.remoteTokens = tokens
	s.remoteControl = console
}

// AttachRemotePlayers wires the Core M38 player registry. The registry exists
// even when the console is disabled; AttachRemotePlayer then fails closed.
func (s *GRPCServer) AttachRemotePlayers(registry *RemotePlayerRegistry) {
	s.remotePlayers = registry
}

// AttachRemotePlayer serves one bidirectional remote player session.
func (s *GRPCServer) AttachRemotePlayer(stream pbv1.DaemonService_AttachRemotePlayerServer) error {
	if s == nil || s.remotePlayers == nil {
		return status.Error(codes.FailedPrecondition, "remote player control is not initialized")
	}
	if s.remoteControl == nil {
		return status.Error(codes.FailedPrecondition, "remote control console is disabled")
	}
	return s.remotePlayers.ServeStream(stream)
}

// ListRemotePlayers reports registered players and whether the console is on.
func (s *GRPCServer) ListRemotePlayers(ctx context.Context, req *pbv1.ListRemotePlayersRequest) (*pbv1.ListRemotePlayersResponse, error) {
	if s == nil || s.remotePlayers == nil {
		return &pbv1.ListRemotePlayersResponse{Enabled: false}, nil
	}
	return &pbv1.ListRemotePlayersResponse{
		Enabled: s.remoteControl != nil,
		Players: s.remotePlayers.ListInfos(),
	}, nil
}

// remoteControlStatus returns the redacted console status, or a disabled status
// that still reports token/audit counts.
func (s *GRPCServer) remoteControlStatus() RemoteStatus {
	if s == nil {
		return RemoteStatus{}
	}
	if s.remoteControl != nil {
		return s.remoteControl.Status()
	}
	st := RemoteStatus{Enabled: false}
	if s.remoteTokens != nil {
		stats := s.remoteTokens.Stats()
		st.TokensActive = uint32(stats.Active)
		st.TokensTotal = uint32(stats.Total)
		st.AuditRows = uint32(stats.AuditRows)
	}
	return st
}

// CreateRemoteToken issues a token and returns its secret exactly once.
func (s *GRPCServer) CreateRemoteToken(ctx context.Context, req *pbv1.CreateRemoteTokenRequest) (*pbv1.CreateRemoteTokenResponse, error) {
	if s.remoteTokens == nil {
		return nil, status.Error(codes.FailedPrecondition, "remote tokens are not initialized")
	}
	expiresSeconds := req.GetExpiresSeconds()
	if expiresSeconds < 0 {
		return nil, status.Error(codes.InvalidArgument, "create remote token: expires_seconds must not be negative")
	}
	if expiresSeconds > int64(maxRemoteTokenExpirySeconds) {
		return nil, status.Errorf(codes.InvalidArgument, "create remote token: expires_seconds must be <= %d", maxRemoteTokenExpirySeconds)
	}
	var expiresIn time.Duration
	if expiresSeconds > 0 {
		expiresIn = time.Duration(expiresSeconds) * time.Second
	}
	created, err := s.remoteTokens.Create(ctx, req.GetLabel(), expiresIn, req.GetReplaceTokenId())
	if err != nil {
		return nil, mapRemoteTokenGRPCError("create remote token", err)
	}
	return &pbv1.CreateRemoteTokenResponse{
		Token:  remoteTokenInfoToProto(created.Info),
		Secret: created.Secret,
	}, nil
}

// ListRemoteTokens returns every token without any secret material.
func (s *GRPCServer) ListRemoteTokens(_ context.Context, _ *pbv1.ListRemoteTokensRequest) (*pbv1.ListRemoteTokensResponse, error) {
	if s.remoteTokens == nil {
		return nil, status.Error(codes.FailedPrecondition, "remote tokens are not initialized")
	}
	infos := s.remoteTokens.List()
	out := make([]*pbv1.RemoteTokenInfo, 0, len(infos))
	for _, info := range infos {
		out = append(out, remoteTokenInfoToProto(info))
	}
	return &pbv1.ListRemoteTokensResponse{Tokens: out}, nil
}

// RevokeRemoteToken revokes one token idempotently.
func (s *GRPCServer) RevokeRemoteToken(ctx context.Context, req *pbv1.RevokeRemoteTokenRequest) (*pbv1.RevokeRemoteTokenResponse, error) {
	if s.remoteTokens == nil {
		return nil, status.Error(codes.FailedPrecondition, "remote tokens are not initialized")
	}
	revoked, already, err := s.remoteTokens.Revoke(ctx, req.GetTokenId())
	if err != nil {
		return nil, mapRemoteTokenGRPCError("revoke remote token", err)
	}
	return &pbv1.RevokeRemoteTokenResponse{Revoked: revoked, AlreadyRevoked: already}, nil
}

// GetRemoteControlInfo reports the redacted console status and the newest audit
// rows. It never returns a token, digest or stream ticket.
func (s *GRPCServer) GetRemoteControlInfo(ctx context.Context, _ *pbv1.GetRemoteControlInfoRequest) (*pbv1.GetRemoteControlInfoResponse, error) {
	resp := &pbv1.GetRemoteControlInfoResponse{Status: s.remoteControlStatus().ToProto()}
	if s.remoteTokens != nil {
		rows, err := s.remoteTokens.RecentAudit(ctx, 20)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "get remote control info: recent audit: %v", err)
		}
		for _, row := range rows {
			resp.RecentActions = append(resp.RecentActions, &pbv1.RemoteControlAuditEntry{
				OccurredAt: row.OccurredAt,
				TokenId:    row.TokenID,
				TokenLabel: row.TokenLabel,
				Action:     row.Action,
				Target:     row.Target,
				Result:     row.Result,
				ClientIp:   row.ClientIP,
			})
		}
	}
	return resp, nil
}

// maxRemoteTokenExpirySeconds bounds the proto-level expiry (365 days).
const maxRemoteTokenExpirySeconds = 365 * 24 * 60 * 60

func remoteTokenInfoToProto(info RemoteTokenInfo) *pbv1.RemoteTokenInfo {
	return &pbv1.RemoteTokenInfo{
		TokenId:    info.TokenID,
		Label:      info.Label,
		CreatedAt:  info.CreatedAt,
		LastUsedAt: info.LastUsedAt,
		ExpiresAt:  info.ExpiresAt,
		Revoked:    info.Revoked,
		Expired:    info.Expired,
	}
}

func mapRemoteTokenGRPCError(op string, err error) error {
	switch {
	case errors.Is(err, ErrRemoteTokenInvalid):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, ErrRemoteTokenNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, ErrRemoteTokenLimit):
		return status.Errorf(codes.ResourceExhausted, "%s: %v", op, err)
	case errors.Is(err, ErrRemoteTokensUnavailable):
		return status.Errorf(codes.FailedPrecondition, "%s: %v", op, err)
	case errors.Is(err, context.Canceled):
		return status.Errorf(codes.Canceled, "%s: %v", op, err)
	case errors.Is(err, context.DeadlineExceeded):
		return status.Errorf(codes.DeadlineExceeded, "%s: %v", op, err)
	default:
		return status.Error(codes.Internal, fmt.Sprintf("%s: %v", op, err))
	}
}
