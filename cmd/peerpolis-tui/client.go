package main

import (
	"context"
	"fmt"
	"strings"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// EventStream abstracts the server-streaming WatchEvents gRPC stream for headless unit testing.
type EventStream interface {
	Recv() (*pbv1.WatchEvent, error)
}

// DaemonClient decouples the Bubble Tea TUI model from a live gRPC transport so Update() and View()
// can be tested headlessly without a TTY or network daemon.
type DaemonClient interface {
	GetNodeStatus(ctx context.Context) (*pbv1.GetNodeStatusResponse, error)
	GetDiagnostics(ctx context.Context) (*pbv1.GetDiagnosticsResponse, error)
	GetBandwidthPolicy(ctx context.Context) (*pbv1.BandwidthPolicy, error)
	ListGroups(ctx context.Context) ([]*pbv1.GroupSummary, error)
	GetContractStatus(ctx context.Context, groupID string) (*pbv1.GetContractStatusResponse, error)
	GetPeerAccounting(ctx context.Context, groupID string) ([]*pbv1.PeerAccountingInfo, error)
	GetGroupSessions(ctx context.Context) ([]*pbv1.SessionState, error)
	RunStorageGC(ctx context.Context, dryRun bool) (*pbv1.RunStorageGCResponse, error)
	RunIntegrityAudit(ctx context.Context, groupID string) (*pbv1.RunIntegrityAuditResponse, error)
	WatchEvents(ctx context.Context) (EventStream, error)
	Close() error
}

// GRPCClient implements DaemonClient over a Unix Domain Socket (unix://...) or loopback TCP gRPC link.
type GRPCClient struct {
	conn   *grpc.ClientConn
	client pbv1.DaemonServiceClient
}

// DialGRPC connects to peerpolisd at addr (unix:///path/to/sock or 127.0.0.1:17421).
func DialGRPC(addr string) (*GRPCClient, error) {
	target := strings.TrimSpace(addr)
	if !strings.HasPrefix(target, "unix://") &&
		!strings.HasPrefix(target, "dns:///") &&
		!strings.HasPrefix(target, "passthrough:///") {
		target = "passthrough:///" + target
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial peerpolisd %q: %w", addr, err)
	}
	return &GRPCClient{
		conn:   conn,
		client: pbv1.NewDaemonServiceClient(conn),
	}, nil
}

func (c *GRPCClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *GRPCClient) GetNodeStatus(ctx context.Context) (*pbv1.GetNodeStatusResponse, error) {
	return c.client.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
}

func (c *GRPCClient) GetDiagnostics(ctx context.Context) (*pbv1.GetDiagnosticsResponse, error) {
	return c.client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
}

func (c *GRPCClient) GetBandwidthPolicy(ctx context.Context) (*pbv1.BandwidthPolicy, error) {
	resp, err := c.client.GetBandwidthPolicy(ctx, &pbv1.GetBandwidthPolicyRequest{})
	if err != nil {
		return nil, err
	}
	return resp.GetPolicy(), nil
}

func (c *GRPCClient) ListGroups(ctx context.Context) ([]*pbv1.GroupSummary, error) {
	resp, err := c.client.ListGroups(ctx, &pbv1.ListGroupsRequest{})
	if err != nil {
		return nil, err
	}
	return resp.GetGroups(), nil
}

func (c *GRPCClient) GetContractStatus(ctx context.Context, groupID string) (*pbv1.GetContractStatusResponse, error) {
	return c.client.GetContractStatus(ctx, &pbv1.GetContractStatusRequest{GroupId: groupID})
}

func (c *GRPCClient) GetPeerAccounting(ctx context.Context, groupID string) ([]*pbv1.PeerAccountingInfo, error) {
	resp, err := c.client.GetPeerAccounting(ctx, &pbv1.GetPeerAccountingRequest{GroupId: groupID})
	if err != nil {
		return nil, err
	}
	return resp.GetRecords(), nil
}

func (c *GRPCClient) GetGroupSessions(ctx context.Context) ([]*pbv1.SessionState, error) {
	resp, err := c.client.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{})
	if err != nil {
		return nil, err
	}
	return resp.GetActiveSessions(), nil
}

func (c *GRPCClient) RunStorageGC(ctx context.Context, dryRun bool) (*pbv1.RunStorageGCResponse, error) {
	return c.client.RunStorageGC(ctx, &pbv1.RunStorageGCRequest{DryRun: dryRun})
}

func (c *GRPCClient) RunIntegrityAudit(ctx context.Context, groupID string) (*pbv1.RunIntegrityAuditResponse, error) {
	return c.client.RunIntegrityAudit(ctx, &pbv1.RunIntegrityAuditRequest{GroupId: groupID})
}

func (c *GRPCClient) WatchEvents(ctx context.Context) (EventStream, error) {
	return c.client.WatchEvents(ctx, &pbv1.WatchEventsRequest{
		IncludeSwarmProgress: true,
		SwarmPollIntervalMs:  2000,
	})
}
