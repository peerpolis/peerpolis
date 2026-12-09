package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
)

type m30AuditCLIClient struct {
	pbv1.DaemonServiceClient
	resp *pbv1.AuditLibraryResponse
	got  *pbv1.AuditLibraryRequest
}

func (c *m30AuditCLIClient) AuditLibrary(_ context.Context, req *pbv1.AuditLibraryRequest, _ ...grpc.CallOption) (*pbv1.AuditLibraryResponse, error) {
	c.got = req
	return c.resp, nil
}

func newM30AuditCLIClient() *m30AuditCLIClient {
	return &m30AuditCLIClient{
		resp: &pbv1.AuditLibraryResponse{
			Fixed:          true,
			ScannedFiles:   7,
			OrphanFiles:    2,
			OrphanBytes:    333,
			ReclaimedFiles: 2,
			ReclaimedBytes: 333,
			Samples: []*pbv1.AuditLibrarySample{
				{OwnerClass: "promotion", Bytes: 111, ModifiedUnix: 1},
				{OwnerClass: "storage", Bytes: 222, ModifiedUnix: 2},
			},
			Protected: []string{"metainfo"},
		},
	}
}

func TestM30LibraryAuditCLIHumanAndJSON(t *testing.T) {
	client := newM30AuditCLIClient()
	var out bytes.Buffer
	if err := runLibraryCommand(context.Background(), client, []string{"audit", "--fix", "--grace", "2m"}, false, &out); err != nil {
		t.Fatalf("library audit: %v", err)
	}
	if client.got.GetFix() != true || client.got.GetGraceSeconds() != 120 {
		t.Fatalf("request = fix %t grace %d, want true/120", client.got.GetFix(), client.got.GetGraceSeconds())
	}
	for _, want := range []string{
		"owner_class=promotion",
		"owner_class=storage",
		"protected_owner_class=metainfo",
		"orphan_files=2",
		"orphan_bytes=333",
		"reclaimed_files=2",
		"reclaimed_bytes=333",
		"fixed",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("human output missing %q:\n%s", want, out.String())
		}
	}

	client = newM30AuditCLIClient()
	out.Reset()
	if err := runLibraryCommand(context.Background(), client, []string{"audit", "--json"}, false, &out); err != nil {
		t.Fatalf("library audit --json: %v", err)
	}
	var decoded pbv1.AuditLibraryResponse
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode json: %v\n%s", err, out.String())
	}
	if decoded.GetOrphanFiles() != 2 || decoded.GetReclaimedBytes() != 333 {
		t.Fatalf("decoded response orphans=%d reclaimed=%d, want 2/333",
			decoded.GetOrphanFiles(), decoded.GetReclaimedBytes())
	}
}
