package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestStorageGCProtectsActiveDebridStreamCache proves StorageGC recognizes live Debrid stream
// cache directories reported through ActiveStorageTracker and never evicts in-flight files.
func TestStorageGCProtectsActiveDebridStreamCache(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	db, err := Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()
	repo := NewRepository(db)

	cacheDir := filepath.Join(tmp, "storage", "stream_cache")
	debridDir := filepath.Join(cacheDir, "debrid", "abc123", "0")
	if err := os.MkdirAll(debridDir, 0o750); err != nil {
		t.Fatalf("mkdir debrid dir: %v", err)
	}
	activeFile := filepath.Join(debridDir, "data.bin")
	if err := os.WriteFile(activeFile, []byte("active-debrid-bytes"), 0o600); err != nil {
		t.Fatalf("write active debrid file: %v", err)
	}
	// Ensure the file predates the GC grace period so the grace period cannot mask a bug.
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(activeFile, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	orphanDir := filepath.Join(cacheDir, "debrid", "deadbeef", "1")
	if err := os.MkdirAll(orphanDir, 0o750); err != nil {
		t.Fatalf("mkdir orphan dir: %v", err)
	}
	orphanFile := filepath.Join(orphanDir, "data.bin")
	if err := os.WriteFile(orphanFile, []byte("orphan"), 0o600); err != nil {
		t.Fatalf("write orphan: %v", err)
	}
	if err := os.Chtimes(orphanFile, old, old); err != nil {
		t.Fatalf("chtimes orphan: %v", err)
	}

	tracker := &fakeActiveTracker{
		snap: ActiveStorageSnapshot{
			ActiveStreamDirs: []string{debridDir},
		},
	}
	gc, err := NewStorageGC(repo, GCConfig{
		StreamCacheDir:     cacheDir,
		DisableGracePeriod: true,
		Tracker:            tracker,
		Logger:             nil,
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}
	if _, err := gc.RunOnce(ctx, false); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if _, err := os.Stat(activeFile); err != nil {
		t.Fatalf("active Debrid stream cache file was evicted: %v", err)
	}
	if _, err := os.Stat(orphanFile); !os.IsNotExist(err) {
		t.Fatalf("orphan Debrid cache file should have been reclaimed, stat err=%v", err)
	}
}
