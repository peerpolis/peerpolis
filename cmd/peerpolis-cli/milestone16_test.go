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

type fakeDiagClient struct {
	pbv1.DaemonServiceClient
	resp *pbv1.GetDiagnosticsResponse
	err  error
}

func (f *fakeDiagClient) GetDiagnostics(context.Context, *pbv1.GetDiagnosticsRequest, ...grpc.CallOption) (*pbv1.GetDiagnosticsResponse, error) {
	return f.resp, f.err
}

func TestM16CLIDiagPortMapping(t *testing.T) {
	resp := &pbv1.GetDiagnosticsResponse{
		NatReachability:       pbv1.NATReachability_NAT_REACHABILITY_RELAYED,
		InternetReachability:  pbv1.InternetReachability_INTERNET_REACHABILITY_MAPPED_UNVERIFIED,
		InternetReachable:     false,
		NatReachabilityForced: false,
		PortMapping: &pbv1.PortMappingStatus{
			Enabled:        true,
			Mode:           pbv1.PortMappingMode_PORT_MAPPING_MODE_AUTO,
			Protocol:       pbv1.PortMappingProtocol_PORT_MAPPING_PROTOCOL_UPNP,
			State:          pbv1.PortMappingState_PORT_MAPPING_STATE_ACTIVE,
			ExternalIp:     "203.0.113.7",
			RenewalsTotal:  14,
			FailuresTotal:  0,
			AttemptCount:   15,
			LastSuccessAt:  1764878000,
			UpdatedAt:      1764878100,
			CgnatSuspected: false,
			Mappings: []*pbv1.PortMappingInfo{{
				Protocol:       pbv1.PortMappingProtocol_PORT_MAPPING_PROTOCOL_UPNP,
				Transport:      "tcp",
				Purpose:        "libp2p",
				InternalPort:   4001,
				ExternalPort:   4001,
				ExternalIp:     "203.0.113.7",
				LeaseExpiresAt: 1764880000,
				State:          pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_ACTIVE,
				AttemptCount:   1,
				UpdatedAt:      1764878100,
			}},
		},
	}
	client := &fakeDiagClient{resp: resp}

	var out bytes.Buffer
	if err := runDiagCommand(context.Background(), client, nil, false, &out); err != nil {
		t.Fatalf("runDiagCommand: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"port_mapping enabled=true mode=auto protocol=upnp state=active external_ip=203.0.113.7 mappings=1",
		"mapping purpose=libp2p transport=tcp protocol=upnp internal_port=4001 external_port=4001",
		"internet_reachability=mapped_unverified internet_reachable=false nat_reachability_forced=false",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("diag output missing %q:\n%s", want, text)
		}
	}

	out.Reset()
	if err := runDiagCommand(context.Background(), client, nil, true, &out); err != nil {
		t.Fatalf("runDiagCommand(json): %v", err)
	}
	var decoded pbv1.GetDiagnosticsResponse
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	if decoded.GetInternetReachability() != pbv1.InternetReachability_INTERNET_REACHABILITY_MAPPED_UNVERIFIED {
		t.Fatalf("JSON internet_reachability = %s", decoded.GetInternetReachability())
	}
	if decoded.GetPortMapping().GetExternalIp() != "203.0.113.7" || len(decoded.GetPortMapping().GetMappings()) != 1 {
		t.Fatalf("JSON port_mapping = %+v", decoded.GetPortMapping())
	}
}
