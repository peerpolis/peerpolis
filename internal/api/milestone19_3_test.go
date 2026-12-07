package api

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/archive"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func requireM193Code(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("grpc status code = %v (err=%v), want %v", got, err, want)
	}
}

func newM193APIFixture(t *testing.T, withArchive bool) (*GRPCServer, config.Paths, *library.Service) {
	t.Helper()
	ctx := context.Background()
	base := t.TempDir()
	paths, err := config.ResolvePaths(base)
	if err != nil {
		t.Fatalf("resolve paths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("ensure dirs: %v", err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library store: %v", err)
	}
	libSvc, err := library.New(paths.LibraryDir, libStore, library.Options{
		StoreUUID:  "m193-api-store",
		Clock:      time.Now,
		StagingTTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("library new: %v", err)
	}
	srv := &GRPCServer{}
	policy := config.DefaultLibraryConfig()
	srv.AttachLibrary(libSvc, paths.ConfigPath, policy)

	if withArchive {
		httpClient, herr := httpsource.New(httpsource.Config{
			UserAgent: "PeerPolisTest/0.0",
			Timeout:   5 * time.Second,
		})
		if herr != nil {
			t.Fatalf("http client: %v", herr)
		}
		archCfg := config.DefaultConfig().Archive
		archCfg.AutoCacheMaxTotalBytes = policy.AutoPromoteMaxTotalBytes
		archStore := archive.NewStore(db)
		archProvider := archive.NewProvider(httpClient, func() archive.RuntimeConfig {
			return archive.RuntimeConfig{DefaultTransport: archCfg.DefaultTransport}
		}, slog.Default())
		archSvc := archive.NewService(ctx, func() config.ArchiveConfig { return archCfg }, httpClient, archProvider, archStore, libSvc, paths, slog.Default(), nil).
			WithConfigApplier(func(next config.ArchiveConfig) { archCfg = next })
		t.Cleanup(archSvc.Close)
		srv.AttachArchive(archSvc, paths.ConfigPath)
	}
	return srv, paths, libSvc
}

func TestM193SetLibraryConfigPolicyAndValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, paths, _ := newM193APIFixture(t, true)

	initialTOML := "# Keep user comment\n[storage]\nlibrary_dir = \"" + paths.LibraryDir + "\"\n\n[library]\n# library comment\nauto_promote = true\n"
	if err := os.WriteFile(paths.ConfigPath, []byte(initialTOML), 0o600); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	// Empty request fails with InvalidArgument.
	_, err := srv.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{})
	requireM193Code(t, err, codes.InvalidArgument)

	// Invalid policy fields fail with InvalidArgument and never touch config.toml.
	invalidPolicies := []*pbv1.LibraryPromotionPolicy{
		{AutoPromote: true, AutoPromoteOrigins: []string{"torrent"}, AutoPromotePinKind: "auto_cache"},
		{AutoPromote: true, AutoPromoteOrigins: []string{"debrid"}, AutoPromotePinKind: "deliberate"},
		{AutoPromote: true, AutoPromoteMinFreePercent: 51},
		{AutoPromote: true, AutoPromoteMaxFileBytes: 500, AutoPromoteMaxAlbumBytes: 200, AutoPromoteMaxTotalBytes: 1000},
		{AutoPromote: true, AutoPromoteMaxFileBytes: 100, AutoPromoteMaxAlbumBytes: 500, AutoPromoteMaxTotalBytes: 200},
	}
	for _, bad := range invalidPolicies {
		_, err := srv.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
			LibraryDir:       filepath.Join(t.TempDir(), "should-not-write"),
			AcceptRelocation: true,
			Policy:           bad,
		})
		requireM193Code(t, err, codes.InvalidArgument)
	}
	rawAfterBad, _ := os.ReadFile(paths.ConfigPath)
	if string(rawAfterBad) != initialTOML {
		t.Fatalf("invalid SetLibraryConfig mutated config.toml:\n%s", rawAfterBad)
	}

	// Without a live policy applier, SetLibraryConfig succeeds, persists, and sets policy_restart_required=true.
	noApplierResp, err := srv.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		Policy: &pbv1.LibraryPromotionPolicy{
			AutoPromote:               false,
			AutoPromoteOrigins:        []string{"external"},
			AutoPromoteMaxFileBytes:   1 << 30,
			AutoPromoteMaxAlbumBytes:  3 << 30,
			AutoPromoteMaxTotalBytes:  6 << 30,
			AutoPromoteMinFreeBytes:   1 << 30,
			AutoPromoteMinFreePercent: 8,
			AutoPromotePinKind:        "auto_cache",
		},
	})
	if err != nil {
		t.Fatalf("SetLibraryConfig without applier: %v", err)
	}
	if !noApplierResp.GetPersisted() || !noApplierResp.GetConfig().GetPolicyRestartRequired() {
		t.Fatalf("expected persisted=true and policy_restart_required=true, got %+v", noApplierResp)
	}
	if len(noApplierResp.GetWarnings()) == 0 {
		t.Fatal("expected restart warning when live applier is absent")
	}

	// Install a live policy applier and apply combined relocation + policy update.
	var applied config.LibraryConfig
	srv.SetLibraryPolicyApplier(func(cfg config.LibraryConfig) error {
		applied = cfg
		return nil
	})
	relocated := filepath.Join(t.TempDir(), "new-lib")
	combinedResp, err := srv.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		LibraryDir:       relocated,
		AcceptRelocation: true,
		Policy: &pbv1.LibraryPromotionPolicy{
			AutoPromote:               true,
			AutoPromoteOrigins:        []string{"debrid", "external"},
			AutoPromoteMaxFileBytes:   512 << 20,
			AutoPromoteMaxAlbumBytes:  2 << 30,
			AutoPromoteMaxTotalBytes:  5 << 30,
			AutoPromoteMinFreeBytes:   512 << 20,
			AutoPromoteMinFreePercent: 4,
			AutoPromotePinKind:        "auto_cache",
		},
	})
	if err != nil {
		t.Fatalf("combined SetLibraryConfig: %v", err)
	}
	cfgResp := combinedResp.GetConfig()
	if cfgResp.GetPolicyRestartRequired() {
		t.Fatal("policy_restart_required must be false when live applier is attached")
	}
	if !cfgResp.GetRestartRequired() || cfgResp.GetLibraryDir() != relocated {
		t.Fatalf("expected library_dir relocation pending restart, got %+v", cfgResp)
	}
	if applied.AutoPromoteMaxTotalBytes != 5<<30 {
		t.Fatalf("applier got %d, want 5 GiB", applied.AutoPromoteMaxTotalBytes)
	}
	if cfgResp.GetAutoCacheMaxTotalBytes() != 5<<30 || cfgResp.GetAutoCacheBudgetAuthority() != "library" {
		t.Fatalf("unified budget visibility mismatch: %+v", cfgResp)
	}
	if cfgResp.GetPolicy() == nil || cfgResp.GetPolicy().GetAutoPromoteMaxTotalBytes() != 5<<30 {
		t.Fatalf("structured policy mirror mismatch: %+v", cfgResp.GetPolicy())
	}

	rawAfterGood, _ := os.ReadFile(paths.ConfigPath)
	if !strings.Contains(string(rawAfterGood), "# Keep user comment") || !strings.Contains(string(rawAfterGood), "# library comment") {
		t.Fatalf("comments were lost in config.toml:\n%s", rawAfterGood)
	}

	// GetLibraryConfig and GetArchiveConfig must both reflect the 5 GiB unified budget.
	gotLib, err := srv.GetLibraryConfig(ctx, &pbv1.GetLibraryConfigRequest{})
	if err != nil {
		t.Fatalf("GetLibraryConfig: %v", err)
	}
	if gotLib.GetAutoPromoteMaxTotalBytes() != 5<<30 || gotLib.GetAutoCacheMaxTotalBytes() != 5<<30 || gotLib.GetPolicyRestartRequired() {
		t.Fatalf("GetLibraryConfig mismatch: %+v", gotLib)
	}
	gotArch, err := srv.GetArchiveConfig(ctx, &pbv1.GetArchiveConfigRequest{})
	if err != nil {
		t.Fatalf("GetArchiveConfig: %v", err)
	}
	if gotArch.GetConfig().GetAutoCacheMaxTotalBytes() != 5<<30 {
		t.Fatalf("GetArchiveConfig budget = %d, want 5 GiB", gotArch.GetConfig().GetAutoCacheMaxTotalBytes())
	}

	// SetArchiveConfig attempting to split the budget must preserve the library budget and warn.
	archReq := gotArch.GetConfig()
	archReq.Enabled = true
	archReq.AutoCacheMaxTotalBytes = 99 << 30
	setArch, err := srv.SetArchiveConfig(ctx, &pbv1.SetArchiveConfigRequest{Config: archReq})
	if err != nil {
		t.Fatalf("SetArchiveConfig: %v", err)
	}
	if setArch.GetConfig().GetAutoCacheMaxTotalBytes() != 5<<30 {
		t.Fatalf("SetArchiveConfig split budget to %d, want 5 GiB", setArch.GetConfig().GetAutoCacheMaxTotalBytes())
	}
	if len(setArch.GetWarnings()) == 0 {
		t.Fatal("expected warning when SetArchiveConfig tries to override library auto_cache budget")
	}
}
