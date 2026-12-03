package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
)

// m14FakeClient embeds the generated client interface and only implements the
// method exercised by `transfers close`.
type m14FakeClient struct {
	pbv1.DaemonServiceClient
	closedReq *pbv1.CloseTransferRequest
	resp      *pbv1.CloseTransferResponse
	err       error
}

func (f *m14FakeClient) CloseTransfer(_ context.Context, req *pbv1.CloseTransferRequest, _ ...grpc.CallOption) (*pbv1.CloseTransferResponse, error) {
	f.closedReq = req
	return f.resp, f.err
}

func TestM14CLITransfersCloseTextAndJSON(t *testing.T) {
	fake := &m14FakeClient{resp: &pbv1.CloseTransferResponse{
		InfoHash:          strings.Repeat("ab", 32),
		ClosedTransferIds: []string{"external:" + strings.Repeat("ab", 32) + ":0"},
		ClosedCount:       1,
		ReclaimedBytes:    4096,
		Warnings:          []string{"telemetry entry expired"},
	}}
	var out strings.Builder
	if err := runTransfersCommand(context.Background(), fake, []string{"close", "--info-hash", strings.Repeat("ab", 32), "--drop-cache"}, false, &out); err != nil {
		t.Fatalf("text close: %v", err)
	}
	if fake.closedReq.GetDropCache() != true || fake.closedReq.FileIndex != nil {
		t.Fatalf("unexpected request: %+v", fake.closedReq)
	}
	text := out.String()
	for _, want := range []string{"close: info_hash=", "closed_count=1", "reclaimed_bytes=4096", "already_closed=false", "warning: telemetry entry expired"} {
		if !strings.Contains(text, want) {
			t.Fatalf("text output missing %q: %q", want, text)
		}
	}

	fake = &m14FakeClient{resp: &pbv1.CloseTransferResponse{InfoHash: strings.Repeat("cd", 20), AlreadyClosed: true}}
	out.Reset()
	if err := runTransfersCommand(context.Background(), fake, []string{"close", "--transfer-id", "external:" + strings.Repeat("cd", 20) + ":0"}, true, &out); err != nil {
		t.Fatalf("json close: %v", err)
	}
	var decoded pbv1.CloseTransferResponse
	if err := json.Unmarshal([]byte(out.String()), &decoded); err != nil {
		t.Fatalf("json close output: %v", err)
	}
	if !decoded.GetAlreadyClosed() {
		t.Fatal("expected already_closed in JSON")
	}
	if fake.closedReq.GetTransferId() == "" || fake.closedReq.FileIndex != nil {
		t.Fatalf("unexpected request: %+v", fake.closedReq)
	}
}

func TestM14CLITransfersCloseFileIndexPresence(t *testing.T) {
	fake := &m14FakeClient{resp: &pbv1.CloseTransferResponse{}}
	var out strings.Builder
	if err := runTransfersCommand(context.Background(), fake,
		[]string{"close", "--info-hash", strings.Repeat("ef", 20), "--file-index", "0"}, true, &out); err != nil {
		t.Fatalf("file-index close: %v", err)
	}
	if fake.closedReq.FileIndex == nil || *fake.closedReq.FileIndex != 0 {
		t.Fatalf("file_index=0 presence not preserved: %+v", fake.closedReq)
	}
}

func TestM14CLITransfersCloseValidation(t *testing.T) {
	fake := &m14FakeClient{}
	var out strings.Builder
	cases := [][]string{
		{"close"},
		{"close", "--transfer-id", "x", "--info-hash", strings.Repeat("ab", 20)},
		{"close", "--info-hash", strings.Repeat("ab", 20), "--file-index", "-1"},
	}
	for _, args := range cases {
		if err := runTransfersCommand(context.Background(), fake, args, false, &out); err == nil {
			t.Fatalf("expected validation error for %v", args)
		}
	}
	if fake.closedReq != nil {
		t.Fatal("validation failures must not call the RPC")
	}
	if err := runTransfersCommand(context.Background(), fake, []string{"nope"}, false, &out); err == nil ||
		!strings.Contains(err.Error(), "close") {
		t.Fatalf("unknown subcommand error should mention close: %v", err)
	}
}
