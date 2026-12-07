package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
)

type fakeM193LibraryClient struct {
	pbv1.DaemonServiceClient
	cfg     *pbv1.GetLibraryConfigResponse
	lastSet *pbv1.SetLibraryConfigRequest
}

func (f *fakeM193LibraryClient) GetLibraryConfig(_ context.Context, _ *pbv1.GetLibraryConfigRequest, _ ...grpc.CallOption) (*pbv1.GetLibraryConfigResponse, error) {
	return f.cfg, nil
}

func (f *fakeM193LibraryClient) SetLibraryConfig(_ context.Context, req *pbv1.SetLibraryConfigRequest, _ ...grpc.CallOption) (*pbv1.SetLibraryConfigResponse, error) {
	f.lastSet = req
	updated := &pbv1.GetLibraryConfigResponse{
		LibraryDir:                f.cfg.GetLibraryDir(),
		ActiveLibraryDir:          f.cfg.GetActiveLibraryDir(),
		MarkerState:               "ok",
		AutoPromote:               req.GetPolicy().GetAutoPromote(),
		AutoPromoteOrigins:        req.GetPolicy().GetAutoPromoteOrigins(),
		AutoPromoteMaxFileBytes:   req.GetPolicy().GetAutoPromoteMaxFileBytes(),
		AutoPromoteMaxAlbumBytes:  req.GetPolicy().GetAutoPromoteMaxAlbumBytes(),
		AutoPromoteMaxTotalBytes:  req.GetPolicy().GetAutoPromoteMaxTotalBytes(),
		AutoPromoteMinFreeBytes:   req.GetPolicy().GetAutoPromoteMinFreeBytes(),
		AutoPromoteMinFreePercent: req.GetPolicy().GetAutoPromoteMinFreePercent(),
		AutoPromotePinKind:        req.GetPolicy().GetAutoPromotePinKind(),
		Policy:                    req.GetPolicy(),
		AutoCacheMaxTotalBytes:    req.GetPolicy().GetAutoPromoteMaxTotalBytes(),
		AutoCacheBudgetAuthority:  "library",
		PolicyRestartRequired:     false,
	}
	f.cfg = updated
	return &pbv1.SetLibraryConfigResponse{
		Config:    updated,
		Persisted: true,
	}, nil
}

func TestM193CLILibraryConfigAndSetPolicy(t *testing.T) {
	client := &fakeM193LibraryClient{
		cfg: &pbv1.GetLibraryConfigResponse{
			LibraryDir:                "/srv/library",
			ActiveLibraryDir:          "/srv/library",
			FreeBytes:                 4096,
			MarkerState:               "ok",
			AutoPromote:               true,
			AutoPromoteOrigins:        []string{"debrid", "external"},
			AutoPromoteMaxFileBytes:   2 << 30,
			AutoPromoteMaxAlbumBytes:  10 << 30,
			AutoPromoteMaxTotalBytes:  20 << 30,
			AutoPromoteMinFreeBytes:   2 << 30,
			AutoPromoteMinFreePercent: 5,
			AutoPromotePinKind:        "auto_cache",
			AutoCacheMaxTotalBytes:    20 << 30,
			AutoCacheBudgetAuthority:  "library",
		},
	}

	var out bytes.Buffer
	if err := runLibraryCommand(context.Background(), client, []string{"config"}, false, &out); err != nil {
		t.Fatalf("library config: %v", err)
	}
	for _, want := range []string{"auto_cache_max_total_bytes=21474836480", "authority=library", "policy_restart_required=false"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("config output missing %q:\n%s", want, out.String())
		}
	}

	out.Reset()
	err := runLibraryCommand(context.Background(), client, []string{
		"set-policy",
		"--auto-promote=false",
		"--origins", "debrid",
		"--max-total-bytes", "16106127360",
	}, false, &out)
	if err != nil {
		t.Fatalf("library set-policy: %v", err)
	}
	if client.lastSet == nil || client.lastSet.GetPolicy() == nil {
		t.Fatal("SetLibraryConfig was not called with policy")
	}
	pol := client.lastSet.GetPolicy()
	if pol.GetAutoPromote() {
		t.Fatal("expected auto_promote=false")
	}
	if len(pol.GetAutoPromoteOrigins()) != 1 || pol.GetAutoPromoteOrigins()[0] != "debrid" {
		t.Fatalf("origins = %v", pol.GetAutoPromoteOrigins())
	}
	if pol.GetAutoPromoteMaxTotalBytes() != 16106127360 {
		t.Fatalf("max_total_bytes = %d", pol.GetAutoPromoteMaxTotalBytes())
	}
	// Unspecified flags preserve the existing effective policy values.
	if pol.GetAutoPromoteMaxAlbumBytes() != 10<<30 {
		t.Fatalf("expected existing max_album_bytes preserved, got %d", pol.GetAutoPromoteMaxAlbumBytes())
	}
	if !strings.Contains(out.String(), "persisted=true") || !strings.Contains(out.String(), "authority=library") {
		t.Fatalf("set-policy output:\n%s", out.String())
	}
}
