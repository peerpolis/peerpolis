package node

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/network/portmappingtest"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func m161NodeClient(t *testing.T, n *Node) pbv1.DaemonServiceClient {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pbv1.NewDaemonServiceClient(conn)
}

func TestM161NodeReachabilityWiring(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	withFakePortMapping(t, portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil))
	n := newM16Node(t, nil)
	waitNodeMapping(t, n, "active mappings", func(snap ppnet.PortMappingSnapshot) bool {
		return snap.Enabled && snap.State == ppnet.PortMappingStateActive
	})
	client := m161NodeClient(t, n)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := client.RunPortReachabilityTest(ctx, &pbv1.RunPortReachabilityTestRequest{})
	if err != nil {
		t.Fatalf("RunPortReachabilityTest: %v", err)
	}
	// The node has no authenticated peers, so the self-test must report no_peer
	// (never a fabricated result) and must not touch the gateway.
	if got := resp.GetResult().GetVerdict(); got != pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_NO_PEER {
		t.Fatalf("verdict = %v (%s)", got, resp.GetResult().GetErrorCode())
	}
	if len(gw.DeleteCalls()) != 0 {
		t.Fatalf("self-test must never delete a mapping: %+v", gw.DeleteCalls())
	}

	diag, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
	if err != nil {
		t.Fatalf("GetDiagnostics: %v", err)
	}
	if !diag.GetReachabilityTestSupported() {
		t.Fatal("reachability_test_supported = false")
	}
	if diag.GetLastReachabilityTest() != nil {
		t.Fatalf("no_peer should not be stored as evidence: %+v", diag.GetLastReachabilityTest())
	}
}

func TestM161NodeReachabilityDisabled(t *testing.T) {
	gw := portmappingtest.NewFakeGateway(ppnet.PortMappingProtocolUPnP)
	withFakePortMapping(t, portmappingtest.NewFakeDiscoverer(ppnet.PortMappingProtocolUPnP, gw, nil))
	n := newM16Node(t, func(cfg *Config) {
		cfg.PortMapping = "off"
	})
	client := m161NodeClient(t, n)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := client.RunPortReachabilityTest(ctx, &pbv1.RunPortReachabilityTestRequest{})
	if err != nil {
		t.Fatalf("RunPortReachabilityTest: %v", err)
	}
	result := resp.GetResult()
	if got := result.GetVerdict(); got != pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_DISABLED {
		t.Fatalf("verdict = %v (%s)", got, result.GetErrorCode())
	}
	if result.GetErrorCode() != ppnet.ReachabilityErrDisabledOff {
		t.Fatalf("error_code = %q", result.GetErrorCode())
	}
	if len(gw.AddCalls()) != 0 || len(gw.DeleteCalls()) != 0 {
		t.Fatalf("disabled self-test touched the gateway: add=%+v delete=%+v", gw.AddCalls(), gw.DeleteCalls())
	}
}
