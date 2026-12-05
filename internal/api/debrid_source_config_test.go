package api

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/source"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDebridSourceConfigRequiresService(t *testing.T) {
	srv := &GRPCServer{}
	if _, err := srv.GetDebridSourceConfig(context.Background(), &pbv1.GetDebridSourceConfigRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("get code = %v", status.Code(err))
	}
	if _, err := srv.SetDebridSourceConfig(context.Background(), &pbv1.SetDebridSourceConfigRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("set code = %v", status.Code(err))
	}
}

func TestSetDebridSourceConfigPatchesFileAndRequiresRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("# keep me\n[storage]\npool_dir = \"/srv/pool\"\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	srv := &GRPCServer{}
	srv.AttachDebridSource(&source.Service{}, path)

	cfg := &pbv1.DebridSourceConfig{
		Enabled:            true,
		Policy:             "allowlist",
		Allowlist:          []string{"user-a"},
		MaxFileBytes:       1 << 30,
		MaxConcurrentFills: 2,
		QueueSize:          8,
		RequestsPerMinute:  3,
		MaxRequestsPerDay:  40,
		DailyBudgetBytes:   5 << 30,
		DailyMaxFills:      10,
		RetentionSeconds:   3600,
		MaxCacheBytes:      2 << 30,
		FillTimeoutSeconds: 600,
	}
	resp, err := srv.SetDebridSourceConfig(context.Background(), &pbv1.SetDebridSourceConfigRequest{Config: cfg})
	if err != nil {
		t.Fatalf("set: %v", err)
	}
	if !resp.GetRestartRequired() || len(resp.GetWarnings()) == 0 {
		t.Fatalf("set response = %+v", resp)
	}
	if resp.GetConfig().GetPolicy() != "allowlist" || !resp.GetConfig().GetEnabled() {
		t.Fatalf("normalized config = %+v", resp.GetConfig())
	}
	raw, _ := os.ReadFile(path)
	text := string(raw)
	if !strings.Contains(text, "# keep me") || !strings.Contains(text, "[storage]") || !strings.Contains(text, "enabled = true") {
		t.Fatalf("patched file lost content:\n%s", text)
	}
	get, err := srv.GetDebridSourceConfig(context.Background(), &pbv1.GetDebridSourceConfigRequest{})
	if err != nil || get.GetConfigPath() != path {
		t.Fatalf("get = %+v, %v", get, err)
	}

	bad := &pbv1.DebridSourceConfig{Policy: "bogus"}
	if _, err := srv.SetDebridSourceConfig(context.Background(), &pbv1.SetDebridSourceConfigRequest{Config: bad}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid policy code = %v", status.Code(err))
	}
	if _, err := srv.SetDebridSourceConfig(context.Background(), &pbv1.SetDebridSourceConfigRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing config code = %v", status.Code(err))
	}
}

func TestSetDebridSourceConfigRequiresPath(t *testing.T) {
	srv := &GRPCServer{}
	srv.AttachDebridSource(&source.Service{})
	_, err := srv.SetDebridSourceConfig(context.Background(), &pbv1.SetDebridSourceConfigRequest{Config: &pbv1.DebridSourceConfig{Policy: "open"}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %v", status.Code(err))
	}
}

func TestDebridSourceDiscoveryRequiresService(t *testing.T) {
	srv := &GRPCServer{}
	ctx := context.Background()
	if _, err := srv.GetDebridSourceDiscoveryConfig(ctx, &pbv1.GetDebridSourceDiscoveryConfigRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("get discovery code = %v", status.Code(err))
	}
	if _, err := srv.SetDebridSourceDiscoveryConfig(ctx, &pbv1.SetDebridSourceDiscoveryConfigRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("set discovery code = %v", status.Code(err))
	}
	if _, err := srv.ListDiscoveredSourcePeers(ctx, &pbv1.ListDiscoveredSourcePeersRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("list discovered code = %v", status.Code(err))
	}
	if _, err := srv.CreateSourcePeerGrant(ctx, &pbv1.CreateSourcePeerGrantRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("create grant code = %v", status.Code(err))
	}
	if _, err := srv.ImportSourcePeerGrant(ctx, &pbv1.ImportSourcePeerGrantRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("import grant code = %v", status.Code(err))
	}
}
