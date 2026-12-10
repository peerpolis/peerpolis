package api

import (
	"context"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/data"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Core M32: the RPC validates its key, returns an empty page for an unknown swarm
// and fails closed when the data plane is not initialized.

func TestM32SwarmPeersGRPC(t *testing.T) {
	ctx := context.Background()

	if _, err := (&GRPCServer{}).ListSwarmPeers(ctx, &pbv1.ListSwarmPeersRequest{GroupId: "g"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("nil data plane = %v, want FailedPrecondition", err)
	}

	srv := &GRPCServer{swarm: &data.SwarmEngine{}}
	if _, err := srv.ListSwarmPeers(ctx, &pbv1.ListSwarmPeersRequest{GroupId: "g", InfoHashV2Hex: "zz"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad hash = %v, want InvalidArgument", err)
	}
	if _, err := srv.ListSwarmPeers(ctx, &pbv1.ListSwarmPeersRequest{InfoHashV2Hex: strings.Repeat("00", 32)}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing group = %v, want InvalidArgument", err)
	}

	resp, err := srv.ListSwarmPeers(ctx, &pbv1.ListSwarmPeersRequest{GroupId: "g", InfoHashV2Hex: strings.Repeat("ab", 32), Limit: 500})
	if err != nil {
		t.Fatalf("unknown swarm error = %v", err)
	}
	if len(resp.GetPeers()) != 0 || resp.GetConnectedPeers() != 0 {
		t.Fatalf("unknown swarm returned peers: %+v", resp)
	}
	if resp.GetGroupId() != "g" || resp.GetInfoHashV2Hex() != strings.Repeat("ab", 32) {
		t.Fatalf("identity not echoed: %+v", resp)
	}
}
