package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// Core M28.1: the sparse Debrid spill file must be counted at its allocated size in
// storage totals, and reported as an explicit breakdown of stream_cache bytes.
func TestM28_1DebridSpillAccountingUsesAllocatedBytes(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	db, err := Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()

	cacheDir := filepath.Join(tmp, "storage", "stream_cache")
	perFileDir := filepath.Join(cacheDir, "debrid", "hash1", "0")
	if err := os.MkdirAll(perFileDir, 0o750); err != nil {
		t.Fatalf("mkdir per-file dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(perFileDir, "data.bin"), make([]byte, 16*1024), 0o600); err != nil {
		t.Fatalf("write data.bin: %v", err)
	}

	const apparent = int64(32 << 20)
	spillPath := filepath.Join(cacheDir, "debrid", "hash1", "data.spill")
	spill, err := os.OpenFile(spillPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("open spill: %v", err)
	}
	if err := spill.Truncate(apparent); err != nil {
		_ = spill.Close()
		t.Fatalf("truncate spill: %v", err)
	}
	if _, err := spill.WriteAt([]byte("peerpolis-spill"), 0); err != nil {
		_ = spill.Close()
		t.Fatalf("write spill: %v", err)
	}
	if err := spill.Sync(); err != nil {
		_ = spill.Close()
		t.Fatalf("sync spill: %v", err)
	}
	if err := spill.Close(); err != nil {
		t.Fatalf("close spill: %v", err)
	}

	gc, err := NewStorageGC(NewRepository(db), GCConfig{
		StreamCacheDir:     cacheDir,
		DisableGracePeriod: true,
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}

	spillBytes := gc.DebridSpillBytes()
	if spillBytes == 0 {
		t.Fatal("DebridSpillBytes reported zero for a written spill file")
	}
	if spillBytes >= uint64(apparent) {
		t.Skipf("filesystem reports no sparse allocation (spill=%d apparent=%d)", spillBytes, apparent)
	}

	streamBytes, _ := gc.DiskUsage()
	if streamBytes < spillBytes {
		t.Fatalf("stream cache total %d is below its spill breakdown %d", streamBytes, spillBytes)
	}
	if streamBytes >= uint64(apparent) {
		t.Fatalf("stream cache total %d used the spill's apparent size, not allocated bytes", streamBytes)
	}

	// A dry run reports the same numbers, so diagnostics never need to mutate storage.
	res, err := gc.RunOnce(ctx, true)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if res.DebridSpillBytes != spillBytes {
		t.Fatalf("GCResult.DebridSpillBytes = %d, want %d", res.DebridSpillBytes, spillBytes)
	}
	if res.StreamCacheBytes != streamBytes {
		t.Fatalf("GCResult.StreamCacheBytes = %d, want %d", res.StreamCacheBytes, streamBytes)
	}
}

// The breakdown must not double count: an empty debrid tree reports zero spill bytes.
func TestM28_1DebridSpillBytesZeroWithoutSpill(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	db, err := Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()
	gc, err := NewStorageGC(NewRepository(db), GCConfig{
		StreamCacheDir:     filepath.Join(tmp, "storage", "stream_cache"),
		DisableGracePeriod: true,
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}
	if got := gc.DebridSpillBytes(); got != 0 {
		t.Fatalf("DebridSpillBytes = %d, want 0", got)
	}
}
