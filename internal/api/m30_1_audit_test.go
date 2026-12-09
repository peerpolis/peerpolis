package api

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Core M30.1: AuditLibrary maps the storage audit report onto the additive RPC,
// keeping dry run read-only and fix idempotent.
func TestM30AuditLibraryRPC(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()
	repo := storage.NewRepository(db)

	cacheDir := filepath.Join(tmp, "storage", "stream_cache")
	poolDir := filepath.Join(tmp, "storage", "group_pool")
	libraryDir := filepath.Join(tmp, "library")
	manifestsDir := filepath.Join(tmp, "storage", "manifests")
	for _, dir := range []string{cacheDir, poolDir, libraryDir, manifestsDir} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatalf("mkdir %q: %v", dir, err)
		}
	}
	gc, err := storage.NewStorageGC(repo, storage.GCConfig{
		GroupPoolDir:   poolDir,
		StreamCacheDir: cacheDir,
		LibraryDir:     libraryDir,
		ManifestsDir:   manifestsDir,
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}

	old := time.Now().Add(-time.Hour)
	promotion := filepath.Join(libraryDir, ".peerpolis-promote-rpc.tmp")
	storageOrphan := filepath.Join(poolDir, ".peerpolis-storage-rpc.tmp")
	for path, size := range map[string]int{promotion: 111, storageOrphan: 222} {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(path, make([]byte, size), 0o640); err != nil {
			t.Fatalf("write %q: %v", path, err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatalf("chtimes %q: %v", path, err)
		}
	}

	srv := &GRPCServer{}
	srv.AttachStorageHygiene(gc, nil)

	dry, err := srv.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{})
	if err != nil {
		t.Fatalf("AuditLibrary dry run: %v", err)
	}
	if dry.GetFixed() {
		t.Fatal("dry run reported fixed=true")
	}
	if dry.GetOrphanFiles() != 2 || dry.GetOrphanBytes() != 333 {
		t.Fatalf("dry orphans files=%d bytes=%d, want 2/333", dry.GetOrphanFiles(), dry.GetOrphanBytes())
	}
	if dry.GetReclaimedFiles() != 0 || dry.GetReclaimedBytes() != 0 {
		t.Fatalf("dry run reclaimed %d/%d, want zero", dry.GetReclaimedFiles(), dry.GetReclaimedBytes())
	}
	if len(dry.GetSamples()) != 2 {
		t.Fatalf("dry samples = %d, want 2", len(dry.GetSamples()))
	}
	for _, path := range []string{promotion, storageOrphan} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("dry run deleted %q: %v", path, err)
		}
	}

	fixed, err := srv.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{Fix: true})
	if err != nil {
		t.Fatalf("AuditLibrary fix: %v", err)
	}
	if !fixed.GetFixed() {
		t.Fatal("fix run reported fixed=false")
	}
	if fixed.GetReclaimedFiles() != 2 || fixed.GetReclaimedBytes() != 333 {
		t.Fatalf("fix reclaimed files=%d bytes=%d, want 2/333", fixed.GetReclaimedFiles(), fixed.GetReclaimedBytes())
	}

	second, err := srv.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{Fix: true})
	if err != nil {
		t.Fatalf("second fix: %v", err)
	}
	if second.GetReclaimedFiles() != 0 || second.GetReclaimedBytes() != 0 {
		t.Fatalf("second fix reclaimed files=%d bytes=%d, want zero", second.GetReclaimedFiles(), second.GetReclaimedBytes())
	}
}

func TestM30AuditLibraryRPCRejectsMissingGCAndHugeGrace(t *testing.T) {
	ctx := context.Background()
	srv := &GRPCServer{}
	if _, err := srv.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing gc error = %v, want FailedPrecondition", err)
	}

	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()
	gc, err := storage.NewStorageGC(storage.NewRepository(db), storage.GCConfig{
		GroupPoolDir:   filepath.Join(tmp, "pool"),
		StreamCacheDir: filepath.Join(tmp, "cache"),
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}
	withGC := &GRPCServer{}
	withGC.AttachStorageHygiene(gc, nil)
	if _, err := withGC.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{GraceSeconds: ^uint64(0)}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("huge grace error = %v, want InvalidArgument", err)
	}
}
