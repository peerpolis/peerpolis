package api

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/reach"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type fakeReachabilityRunner struct {
	result *ppnet.ReachabilityTestResult
	err    error
	calls  int
}

func (f *fakeReachabilityRunner) RunTest(_ context.Context, _ reach.Request) (*ppnet.ReachabilityTestResult, error) {
	f.calls++
	return f.result, f.err
}

func TestM161GRPCReachabilityPreconditions(t *testing.T) {
	srv := &GRPCServer{}
	if _, err := srv.RunPortReachabilityTest(context.Background(), &pbv1.RunPortReachabilityTestRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("nil service code = %v", status.Code(err))
	}

	runner := &fakeReachabilityRunner{}
	srv.AttachReachability(runner)
	if _, err := srv.RunPortReachabilityTest(context.Background(), &pbv1.RunPortReachabilityTestRequest{
		Transports: []pbv1.PortReachabilityTransport{pbv1.PortReachabilityTransport(99)},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown transport code = %v", status.Code(err))
	}
	if runner.calls != 0 {
		t.Fatalf("runner called %d times for invalid request", runner.calls)
	}

	runner.err = &ppnet.ReachabilityRequestError{Reason: "bad"}
	if _, err := srv.RunPortReachabilityTest(context.Background(), &pbv1.RunPortReachabilityTestRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("request error code = %v", status.Code(err))
	}
}

func TestM161GRPCReachabilitySuccess(t *testing.T) {
	runner := &fakeReachabilityRunner{result: &ppnet.ReachabilityTestResult{
		Verdict:        ppnet.ReachabilityVerdictOpen,
		Targets:        []ppnet.ReachabilityTargetResult{},
		ErrorCode:      "",
		RemediationKey: ppnet.ReachabilityRemediationNone,
		MappingState:   ppnet.PortMappingStateActive,
		ProberPeerID:   "12D3KooWAbCdEfGh",
	}}
	srv := &GRPCServer{}
	srv.AttachReachability(runner)

	resp, err := srv.RunPortReachabilityTest(context.Background(), &pbv1.RunPortReachabilityTestRequest{
		Transports: []pbv1.PortReachabilityTransport{
			pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_LIBP2P_TCP,
		},
		TimeoutMs: 2000,
	})
	if err != nil {
		t.Fatalf("RunPortReachabilityTest: %v", err)
	}
	if resp.GetResult().GetVerdict() != pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_OPEN {
		t.Fatalf("verdict = %v", resp.GetResult().GetVerdict())
	}
	if runner.calls != 1 {
		t.Fatalf("runner calls = %d", runner.calls)
	}
}
