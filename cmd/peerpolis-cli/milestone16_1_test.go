package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"google.golang.org/grpc"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type fakeReachCLIClient struct {
	pbv1.DaemonServiceClient
	diag      *pbv1.GetDiagnosticsResponse
	reachResp *pbv1.RunPortReachabilityTestResponse
	reachErr  error
	captured  *pbv1.RunPortReachabilityTestRequest
}

func (f *fakeReachCLIClient) GetDiagnostics(context.Context, *pbv1.GetDiagnosticsRequest, ...grpc.CallOption) (*pbv1.GetDiagnosticsResponse, error) {
	return f.diag, nil
}

func (f *fakeReachCLIClient) RunPortReachabilityTest(_ context.Context, req *pbv1.RunPortReachabilityTestRequest, _ ...grpc.CallOption) (*pbv1.RunPortReachabilityTestResponse, error) {
	f.captured = req
	return f.reachResp, f.reachErr
}

func m161ReachabilityResult() *pbv1.PortReachabilityTestResult {
	return &pbv1.PortReachabilityTestResult{
		Verdict:           pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_OPEN,
		ExternalIp:        "203.0.113.7",
		TestedAt:          1764878000,
		ValidUntil:        1764878300,
		ElapsedMs:         1200,
		ProberPeerId:      "12D3KooWAbCdEfGhIjKl",
		ErrorCode:         "",
		RemediationKey:    "none",
		RetryAfterSeconds: 0,
		MappingState:      pbv1.PortMappingState_PORT_MAPPING_STATE_ACTIVE,
		Targets: []*pbv1.PortReachabilityTargetResult{{
			Transport:    pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_LIBP2P_TCP,
			Purpose:      "libp2p",
			InternalPort: 4001,
			ExternalPort: 4001,
			ExternalIp:   "203.0.113.7",
			State:        pbv1.PortReachabilityTargetState_PORT_REACHABILITY_TARGET_STATE_OPEN,
			Evidence:     "libp2p_handshake",
			LatencyMs:    42,
			MappingState: pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_ACTIVE,
		}},
	}
}

func TestM161CLIDiagTestReachability(t *testing.T) {
	client := &fakeReachCLIClient{reachResp: &pbv1.RunPortReachabilityTestResponse{Result: m161ReachabilityResult()}}
	var out bytes.Buffer
	if err := runDiagCommand(context.Background(), client,
		[]string{"test-reachability", "--transport", "libp2p_tcp,public_bt_tcp", "--timeout-ms", "5000"}, false, &out); err != nil {
		t.Fatalf("runDiagCommand: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"reachability_test verdict=open tested_at=1764878000",
		"external_ip=203.0.113.7",
		"prober_peer_id=12D3KooWAbCdEfGhIjKl",
		"remediation_key=none",
		"mapping_state=active",
		"reachability_test_target transport=libp2p_tcp purpose=libp2p internal_port=4001 external_port=4001",
		"state=open evidence=libp2p_handshake latency_ms=42",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("CLI output missing %q:\n%s", want, text)
		}
	}
	if got := client.captured.GetTimeoutMs(); got != 5000 {
		t.Fatalf("timeout_ms = %d", got)
	}
	if len(client.captured.GetTransports()) != 2 {
		t.Fatalf("transports = %+v", client.captured.GetTransports())
	}

	out.Reset()
	if err := runDiagCommand(context.Background(), client,
		[]string{"test-reachability"}, true, &out); err != nil {
		t.Fatalf("runDiagCommand(json): %v", err)
	}
	var decoded pbv1.RunPortReachabilityTestResponse
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if decoded.GetResult().GetVerdict() != pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_OPEN {
		t.Fatalf("JSON verdict = %v", decoded.GetResult().GetVerdict())
	}

	if err := runDiagCommand(context.Background(), client,
		[]string{"test-reachability", "--transport", "bogus"}, false, &out); err == nil {
		t.Fatal("expected error for unknown transport")
	}
}

func TestM161CLIDiagLastReachabilityTest(t *testing.T) {
	client := &fakeReachCLIClient{diag: &pbv1.GetDiagnosticsResponse{
		ReachabilityTestSupported: true,
		LastReachabilityTest:      m161ReachabilityResult(),
	}}
	var out bytes.Buffer
	if err := runDiagCommand(context.Background(), client, nil, false, &out); err != nil {
		t.Fatalf("runDiagCommand: %v", err)
	}
	text := out.String()
	if !strings.Contains(text, "reachability_test supported=true last_verdict=open tested_at=1764878000") {
		t.Fatalf("diag output missing last reachability test:\n%s", text)
	}
	if !strings.Contains(text, "stale=false") {
		t.Fatalf("diag output missing stale flag:\n%s", text)
	}

	// A daemon without the field still renders a stable "never" line.
	client.diag = &pbv1.GetDiagnosticsResponse{}
	out.Reset()
	if err := runDiagCommand(context.Background(), client, nil, false, &out); err != nil {
		t.Fatalf("runDiagCommand(legacy): %v", err)
	}
	if !strings.Contains(out.String(), "reachability_test supported=false last_verdict=never") {
		t.Fatalf("legacy diag output:\n%s", out.String())
	}
}
