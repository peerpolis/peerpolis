package api

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const daemonVersion = "0.1.0-m1"

// GRPCServer exposes the minimal Milestone 1 DaemonService Control API over local TCP or Unix socket.
type GRPCServer struct {
	pbv1.UnimplementedDaemonServiceServer

	host      *control.Host
	groups    *control.GroupManager
	startedAt time.Time
	server    *grpc.Server
	listener  net.Listener
	unixPath  string
}

// NewGRPCServer binds a local gRPC listener (127.0.0.1:<port> or unix:///path/to/sock)
// and registers the Milestone 1 DaemonService handlers.
func NewGRPCServer(addr string, host *control.Host, groups *control.GroupManager) (*GRPCServer, error) {
	if host == nil || groups == nil {
		return nil, errors.New("new grpc server: host and group manager are required")
	}
	if addr == "" {
		return nil, errors.New("new grpc server: empty listen address")
	}

	var (
		lis      net.Listener
		unixPath string
		err      error
	)
	if strings.HasPrefix(addr, "unix://") {
		unixPath = strings.TrimPrefix(addr, "unix://")
		_ = os.Remove(unixPath)
		lis, err = net.Listen("unix", unixPath)
		if err == nil {
			_ = os.Chmod(unixPath, 0o600)
		}
	} else {
		lis, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("listen grpc %q: %w", addr, err)
	}

	s := &GRPCServer{
		host:      host,
		groups:    groups,
		startedAt: time.Now().UTC(),
		server:    grpc.NewServer(),
		listener:  lis,
		unixPath:  unixPath,
	}
	pbv1.RegisterDaemonServiceServer(s.server, s)
	return s, nil
}

// Addr returns the bound listener address (useful with ephemeral port 127.0.0.1:0).
func (s *GRPCServer) Addr() string {
	return s.listener.Addr().String()
}

// Serve serves gRPC requests until ctx is canceled, then performs a graceful stop.
func (s *GRPCServer) Serve(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		s.Stop()
		return nil
	case err := <-errCh:
		return err
	}
}

// Stop gracefully stops the gRPC server (with a bounded timeout fallback to hard Stop).
func (s *GRPCServer) Stop() {
	done := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		s.server.Stop()
	}
	if s.unixPath != "" {
		_ = os.Remove(s.unixPath)
	}
}

func (s *GRPCServer) Ping(_ context.Context, _ *pbv1.PingRequest) (*pbv1.PingResponse, error) {
	return &pbv1.PingResponse{
		Version:       daemonVersion,
		UptimeSeconds: int64(time.Since(s.startedAt).Seconds()),
	}, nil
}

func (s *GRPCServer) GetIdentity(_ context.Context, _ *pbv1.GetIdentityRequest) (*pbv1.GetIdentityResponse, error) {
	id := s.host.Identity()
	return &pbv1.GetIdentityResponse{
		UserId:            id.UserID(),
		NodePeerId:        s.host.PeerID().String(),
		DeviceCertificate: id.DeviceCertificate(),
		ListenAddrs:       s.host.FullAddrs(),
	}, nil
}

func (s *GRPCServer) CreateGroup(ctx context.Context, req *pbv1.CreateGroupRequest) (*pbv1.CreateGroupResponse, error) {
	tier := req.GetTier()
	if tier == pbv1.GroupTier_GROUP_TIER_UNSPECIFIED {
		tier = pbv1.GroupTier_GROUP_TIER_PRIVATE
	}
	summary, err := s.groups.CreateGroup(ctx, req.GetName(), tier, req.GetLocalPoolCapBytes())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "create group: %v", err)
	}
	return &pbv1.CreateGroupResponse{Group: summary}, nil
}

func (s *GRPCServer) CreateInvite(ctx context.Context, req *pbv1.CreateInviteRequest) (*pbv1.CreateInviteResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	var ttl time.Duration
	if req.GetTtlSeconds() > 0 {
		ttl = time.Duration(req.GetTtlSeconds()) * time.Second
	}
	token, expiresAt, err := s.groups.CreateInvite(ctx, req.GetGroupId(), ttl)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "create invite: %v", err)
	}
	return &pbv1.CreateInviteResponse{
		InviteToken: token,
		ExpiresAt:   expiresAt,
	}, nil
}

func (s *GRPCServer) JoinGroup(ctx context.Context, req *pbv1.JoinGroupRequest) (*pbv1.JoinGroupResponse, error) {
	if req.GetInviteToken() == "" {
		return nil, status.Error(codes.InvalidArgument, "invite_token is required")
	}
	summary, err := s.groups.JoinGroupWithInvite(ctx, []byte(req.GetInviteToken()))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "join group: %v", err)
	}
	return &pbv1.JoinGroupResponse{Group: summary}, nil
}

func (s *GRPCServer) ListGroups(ctx context.Context, _ *pbv1.ListGroupsRequest) (*pbv1.ListGroupsResponse, error) {
	groups, err := s.groups.ListGroups(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list groups: %v", err)
	}
	return &pbv1.ListGroupsResponse{Groups: groups}, nil
}

func (s *GRPCServer) ListGroupEvents(ctx context.Context, req *pbv1.ListGroupEventsRequest) (*pbv1.ListGroupEventsResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	records, err := s.groups.ListEvents(ctx, req.GetGroupId(), req.GetHeadsOnly(), int(req.GetLimit()))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "list group events: %v", err)
	}
	out := make([]*pbv1.GroupEventRecord, 0, len(records))
	for _, rec := range records {
		out = append(out, &pbv1.GroupEventRecord{
			Event:        rec.Event,
			AuthorUserId: rec.AuthorUserID,
			IsHead:       rec.IsHead,
		})
	}
	return &pbv1.ListGroupEventsResponse{Events: out}, nil
}

func (s *GRPCServer) PublishGroupEvent(ctx context.Context, req *pbv1.PublishGroupEventRequest) (*pbv1.PublishGroupEventResponse, error) {
	if req.GetGroupId() == "" || req.GetEventType() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id and event_type are required")
	}
	ev, err := s.groups.PublishEvent(ctx, req.GetGroupId(), req.GetEventType(), req.GetPayload())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "publish group event: %v", err)
	}
	return &pbv1.PublishGroupEventResponse{Event: ev}, nil
}
