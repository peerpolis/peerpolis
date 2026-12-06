package api

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
)

// TestM191LibraryConfigReportsPromotionPolicy proves GetLibraryConfig exposes the
// running [library] auto-promotion policy without adding a writable RPC surface.
func TestM191LibraryConfigReportsPromotionPolicy(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	db, err := storage.Open(context.Background(), filepath.Join(base, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	store, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library store: %v", err)
	}
	svc, err := library.New(filepath.Join(base, "library"), store, library.Options{
		StoreUUID:  "m191-api-store",
		Clock:      time.Now,
		StagingTTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("library new: %v", err)
	}
	srv := &GRPCServer{}
	srv.AttachLibrary(svc, filepath.Join(base, "config.toml"), config.LibraryConfig{
		AutoPromote:               true,
		AutoPromoteOrigins:        []string{"debrid", "external"},
		AutoPromoteMaxFileBytes:   2 << 30,
		AutoPromoteMaxAlbumBytes:  10 << 30,
		AutoPromoteMaxTotalBytes:  20 << 30,
		AutoPromoteMinFreeBytes:   2 << 30,
		AutoPromoteMinFreePercent: 5,
		AutoPromotePinKind:        "auto_cache",
	})
	resp := srv.libraryConfigResponse(svc.Root())
	if !resp.GetAutoPromote() {
		t.Fatal("auto_promote not reported")
	}
	if got := resp.GetAutoPromoteOrigins(); len(got) != 2 || got[0] != "debrid" || got[1] != "external" {
		t.Fatalf("origins = %v", got)
	}
	if resp.GetAutoPromoteMaxFileBytes() != 2<<30 || resp.GetAutoPromoteMaxTotalBytes() != 20<<30 {
		t.Fatalf("caps = %d/%d", resp.GetAutoPromoteMaxFileBytes(), resp.GetAutoPromoteMaxTotalBytes())
	}
	if resp.GetAutoPromotePinKind() != "auto_cache" {
		t.Fatalf("pin kind = %q", resp.GetAutoPromotePinKind())
	}
}
