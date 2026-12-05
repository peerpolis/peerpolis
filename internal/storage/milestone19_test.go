package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// openM19Repo opens a throwaway SQLite database and returns a repository bound to it.
func openM19Repo(t *testing.T) (*DB, *Repository) {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "m19.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	return db, NewRepository(db)
}

func createM19Group(t *testing.T, repo *Repository, groupID string) {
	t.Helper()
	ctx := context.Background()
	if err := repo.CreateGroup(ctx, GroupRecord{
		GroupID:           groupID,
		Name:              "M19 Collective",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:          1,
		GroupSecret:       bytes.Repeat([]byte{0x42}, 32),
		LocalPoolCapBytes: 10 * 1024 * 1024,
		CreatedAt:         1000,
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
}

func writeM19File(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatalf("mkdir %q: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte{0x5A}, size), 0o640); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}

func backdateM19(t *testing.T, path string) {
	t.Helper()
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatalf("chtimes %q: %v", path, err)
	}
}

func TestMilestone19StorageLeaseModesRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	_, repo := openM19Repo(t)
	createM19Group(t, repo, "grp-m19")

	infoHash := bytes.Repeat([]byte{0xA1}, 32)
	refRoot := bytes.Repeat([]byte{0xB1}, 32)
	copyRoot := bytes.Repeat([]byte{0xB2}, 32)
	libraryPath := filepath.Join(t.TempDir(), "library", "Artist", "Album", "track.flac")

	// Reference lease: library file seeded in place, no pool disk consumed.
	if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
		LeaseID: "lease-ref", GroupID: "grp-m19", InfoHashV2: infoHash, PiecesRoot: refRoot,
		LeaseType: LeaseTypeProactivePool, SizeBytes: 500, LocalDiskPath: libraryPath,
		Mode: LeaseModeReference, ContentID: "sha256:deadbeef",
		CreatedAt: 100, LastServedAt: 100,
	}); err != nil {
		t.Fatalf("UpsertStorageLease(reference): %v", err)
	}

	// Copy lease whose Mode is left empty must persist and read back as the copy default.
	copyPath := filepath.Join(t.TempDir(), "group_pool", "proactive", "track.flac")
	if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
		LeaseID: "lease-copy", GroupID: "grp-m19", InfoHashV2: infoHash, PiecesRoot: copyRoot,
		LeaseType: LeaseTypeRedundancyHeal, SizeBytes: 300, LocalDiskPath: copyPath,
		CreatedAt: 100, LastServedAt: 100,
	}); err != nil {
		t.Fatalf("UpsertStorageLease(copy): %v", err)
	}

	gotRef, err := repo.GetStorageLease(ctx, "lease-ref")
	if err != nil {
		t.Fatalf("GetStorageLease(reference): %v", err)
	}
	if gotRef.Mode != LeaseModeReference || gotRef.ContentID != "sha256:deadbeef" {
		t.Fatalf("reference lease = %+v, want mode=reference content_id=sha256:deadbeef", gotRef)
	}
	if gotRef.LocalDiskPath != filepath.Clean(libraryPath) {
		t.Fatalf("reference lease path = %q, want %q", gotRef.LocalDiskPath, filepath.Clean(libraryPath))
	}

	gotCopy, err := repo.GetStorageLease(ctx, "lease-copy")
	if err != nil {
		t.Fatalf("GetStorageLease(copy): %v", err)
	}
	if gotCopy.Mode != LeaseModeCopy || gotCopy.ContentID != "" {
		t.Fatalf("copy lease = %+v, want mode=copy with empty content_id", gotCopy)
	}

	// Every read path must surface mode/content_id.
	byRoot, err := repo.GetStorageLeasesByPiecesRoot(ctx, "grp-m19", refRoot)
	if err != nil || len(byRoot) != 1 || byRoot[0].Mode != LeaseModeReference {
		t.Fatalf("GetStorageLeasesByPiecesRoot = %+v err=%v, want one reference lease", byRoot, err)
	}
	byHash, err := repo.GetStorageLeasesByInfoHash(ctx, "grp-m19", infoHash)
	if err != nil || len(byHash) != 2 {
		t.Fatalf("GetStorageLeasesByInfoHash = %+v err=%v, want 2 leases", byHash, err)
	}
	modes := map[string]string{}
	for _, l := range byHash {
		modes[l.LeaseID] = l.Mode
	}
	if modes["lease-ref"] != LeaseModeReference || modes["lease-copy"] != LeaseModeCopy {
		t.Fatalf("by-info-hash modes = %v, want reference+copy", modes)
	}
	listed, err := repo.ListStorageLeases(ctx, "grp-m19", -1)
	if err != nil || len(listed) != 2 {
		t.Fatalf("ListStorageLeases = %+v err=%v, want 2 leases", listed, err)
	}
	for _, l := range listed {
		if l.Mode == "" {
			t.Fatalf("ListStorageLeases returned empty mode for %s", l.LeaseID)
		}
	}

	// Reference bytes never consume pool quota; copy bytes always do.
	poolBytes, err := repo.SumGroupPoolBytes(ctx, "grp-m19")
	if err != nil {
		t.Fatalf("SumGroupPoolBytes: %v", err)
	}
	if poolBytes != 300 {
		t.Fatalf("SumGroupPoolBytes = %d, want 300 (reference lease excluded)", poolBytes)
	}

	// Re-upserting the same lease id must update mode/content_id in place.
	if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
		LeaseID: "lease-copy", GroupID: "grp-m19", InfoHashV2: infoHash, PiecesRoot: copyRoot,
		LeaseType: LeaseTypeRedundancyHeal, SizeBytes: 300, LocalDiskPath: libraryPath,
		Mode: LeaseModeReference, ContentID: "sha256:cafebabe",
		CreatedAt: 100, LastServedAt: 100,
	}); err != nil {
		t.Fatalf("UpsertStorageLease(convert to reference): %v", err)
	}
	converted, err := repo.GetStorageLease(ctx, "lease-copy")
	if err != nil || converted.Mode != LeaseModeReference || converted.ContentID != "sha256:cafebabe" {
		t.Fatalf("converted lease = %+v err=%v, want reference/cafebabe", converted, err)
	}
}

func TestMilestone19StorageLayoutLibraryDir(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	_, repo := openM19Repo(t)

	// A fresh store has no observed layout until EnsureStoreUUID creates one.
	if _, err := repo.GetStorageLayout(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetStorageLayout on fresh DB = %v, want ErrNotFound", err)
	}
	storeUUID, err := EnsureStoreUUID(ctx, repo)
	if err != nil {
		t.Fatalf("EnsureStoreUUID: %v", err)
	}
	layout, err := repo.GetStorageLayout(ctx)
	if err != nil {
		t.Fatalf("GetStorageLayout: %v", err)
	}
	if layout.LibraryDir != "" {
		t.Fatalf("fresh layout library_dir = %q, want empty", layout.LibraryDir)
	}

	libraryDir := filepath.Join(t.TempDir(), "library")
	if err := repo.UpsertStorageLayout(ctx, StorageLayoutRecord{
		StoreUUID:  storeUUID,
		PoolDir:    "/data/group_pool",
		CacheDir:   "/data/stream_cache",
		LibraryDir: libraryDir,
	}); err != nil {
		t.Fatalf("UpsertStorageLayout: %v", err)
	}
	layout, err = repo.GetStorageLayout(ctx)
	if err != nil {
		t.Fatalf("GetStorageLayout(after upsert): %v", err)
	}
	if layout.LibraryDir != libraryDir {
		t.Fatalf("layout library_dir = %q, want %q", layout.LibraryDir, libraryDir)
	}

	// Updating the layout must rewrite library_dir, not only the pool/cache roots.
	relocated := filepath.Join(t.TempDir(), "library2")
	if err := repo.UpsertStorageLayout(ctx, StorageLayoutRecord{
		StoreUUID:  storeUUID,
		PoolDir:    "/data/group_pool",
		CacheDir:   "/data/stream_cache",
		LibraryDir: relocated,
	}); err != nil {
		t.Fatalf("UpsertStorageLayout(relocated): %v", err)
	}
	layout, err = repo.GetStorageLayout(ctx)
	if err != nil {
		t.Fatalf("GetStorageLayout(relocated): %v", err)
	}
	if layout.LibraryDir != relocated {
		t.Fatalf("relocated layout library_dir = %q, want %q", layout.LibraryDir, relocated)
	}
}

func TestMilestone19StorageGCDoesNotTouchLibrary(t *testing.T) {
	t.Parallel()

	const storeUUID = "store-m19"

	t.Run("reference lease path and library root are protected", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		_, repo := openM19Repo(t)
		createM19Group(t, repo, "grp-m19")

		tmp := t.TempDir()
		poolDir := filepath.Join(tmp, "group_pool")
		cacheDir := filepath.Join(tmp, "stream_cache")
		libraryDir := filepath.Join(tmp, "library")
		for _, dir := range []string{poolDir, cacheDir, libraryDir} {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				t.Fatalf("mkdir %q: %v", dir, err)
			}
		}
		if err := WriteStorageMarker(poolDir, StorageMarker{Kind: "pool", StoreUUID: storeUUID}); err != nil {
			t.Fatalf("WriteStorageMarker(pool): %v", err)
		}
		if err := WriteStorageMarker(cacheDir, StorageMarker{Kind: "cache", StoreUUID: storeUUID}); err != nil {
			t.Fatalf("WriteStorageMarker(cache): %v", err)
		}
		if err := WriteStorageMarker(libraryDir, StorageMarker{Kind: "library", StoreUUID: storeUUID}); err != nil {
			t.Fatalf("WriteStorageMarker(library): %v", err)
		}

		libraryFile := filepath.Join(libraryDir, "Artist", "Album", "track.flac")
		unleasedLibraryFile := filepath.Join(libraryDir, "Artist", "Album", "bonus.flac")
		orphanPath := filepath.Join(poolDir, "proactive", "grp-m19", "orphan.bin")
		writeM19File(t, libraryFile, 4096)
		writeM19File(t, unleasedLibraryFile, 2048)
		writeM19File(t, orphanPath, 1024)
		backdateM19(t, libraryFile)
		backdateM19(t, unleasedLibraryFile)
		backdateM19(t, orphanPath)

		if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
			LeaseID: "lease-m19-ref", GroupID: "grp-m19",
			InfoHashV2: bytes.Repeat([]byte{0xC1}, 32), PiecesRoot: bytes.Repeat([]byte{0xD1}, 32),
			LeaseType: LeaseTypeProactivePool, SizeBytes: 4096, LocalDiskPath: libraryFile,
			Mode: LeaseModeReference, ContentID: "sha256:m19", CreatedAt: 100, LastServedAt: 100,
		}); err != nil {
			t.Fatalf("UpsertStorageLease: %v", err)
		}

		gc, err := NewStorageGC(repo, GCConfig{
			GroupPoolDir:       poolDir,
			StreamCacheDir:     cacheDir,
			LibraryDir:         libraryDir,
			DisableGracePeriod: true,
			StoreUUID:          storeUUID,
			RequireMarker:      true,
		})
		if err != nil {
			t.Fatalf("NewStorageGC: %v", err)
		}
		res, err := gc.RunOnce(ctx, false)
		if err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if res.ReclaimedBytes != 1024 || res.ReclaimedFiles != 1 {
			t.Fatalf("GC reclaimed (%d bytes, %d files), want (1024, 1) for the pool orphan only",
				res.ReclaimedBytes, res.ReclaimedFiles)
		}
		if _, serr := os.Stat(orphanPath); !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("pool orphan %q was not reclaimed, stat err=%v", orphanPath, serr)
		}
		for _, kept := range []string{libraryFile, unleasedLibraryFile, StorageMarkerPath(libraryDir)} {
			if _, serr := os.Stat(kept); serr != nil {
				t.Fatalf("GC touched library content %q: %v", kept, serr)
			}
		}
	})

	t.Run("library root nested inside a sweep root is protected per-path", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		_, repo := openM19Repo(t)
		createM19Group(t, repo, "grp-m19")

		tmp := t.TempDir()
		poolDir := filepath.Join(tmp, "group_pool")
		libraryDir := filepath.Join(poolDir, "library")
		if err := os.MkdirAll(libraryDir, 0o750); err != nil {
			t.Fatalf("mkdir %q: %v", libraryDir, err)
		}
		if err := WriteStorageMarker(poolDir, StorageMarker{Kind: "pool", StoreUUID: storeUUID}); err != nil {
			t.Fatalf("WriteStorageMarker(pool): %v", err)
		}
		if err := WriteStorageMarker(libraryDir, StorageMarker{Kind: "library", StoreUUID: storeUUID}); err != nil {
			t.Fatalf("WriteStorageMarker(library): %v", err)
		}
		libraryFile := filepath.Join(libraryDir, "track.flac")
		orphanPath := filepath.Join(poolDir, "proactive", "orphan.bin")
		emptyLibDir := filepath.Join(libraryDir, "empty-album-dir")
		writeM19File(t, libraryFile, 4096)
		writeM19File(t, orphanPath, 1024)
		if err := os.MkdirAll(emptyLibDir, 0o750); err != nil {
			t.Fatalf("mkdir %q: %v", emptyLibDir, err)
		}
		backdateM19(t, libraryFile)
		backdateM19(t, orphanPath)

		gc, err := NewStorageGC(repo, GCConfig{
			GroupPoolDir:       poolDir,
			LibraryDir:         libraryDir,
			DisableGracePeriod: true,
			StoreUUID:          storeUUID,
			RequireMarker:      true,
		})
		if err != nil {
			t.Fatalf("NewStorageGC: %v", err)
		}
		res, err := gc.RunOnce(ctx, false)
		if err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if res.ReclaimedBytes != 1024 || res.ReclaimedFiles != 1 {
			t.Fatalf("overlapping GC reclaimed (%d bytes, %d files), want (1024, 1) for the pool orphan",
				res.ReclaimedBytes, res.ReclaimedFiles)
		}
		if _, serr := os.Stat(orphanPath); !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("pool orphan %q was not reclaimed, stat err=%v", orphanPath, serr)
		}
		for _, kept := range []string{libraryFile, StorageMarkerPath(libraryDir), emptyLibDir} {
			if _, serr := os.Stat(kept); serr != nil {
				t.Fatalf("overlap-protected GC touched %q: %v", kept, serr)
			}
		}
		// The library subtree keeps its directories intact even when it becomes empty.
		if _, serr := os.Stat(libraryDir); serr != nil {
			t.Fatalf("GC pruned the library root %q: %v", libraryDir, serr)
		}
	})

	t.Run("unmarked roots are still refused", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		_, repo := openM19Repo(t)

		poolDir := filepath.Join(t.TempDir(), "group_pool")
		orphanPath := filepath.Join(poolDir, "orphan.bin")
		writeM19File(t, orphanPath, 1024)
		backdateM19(t, orphanPath)

		gc, err := NewStorageGC(repo, GCConfig{
			GroupPoolDir:       poolDir,
			DisableGracePeriod: true,
			StoreUUID:          storeUUID,
			RequireMarker:      true,
		})
		if err != nil {
			t.Fatalf("NewStorageGC: %v", err)
		}
		if _, err := gc.RunOnce(ctx, false); err == nil {
			t.Fatal("RunOnce on an unmarked root = nil error, want a refusal error")
		} else if !strings.Contains(err.Error(), "refused") {
			t.Fatalf("RunOnce error = %v, want a sweep-refusal error", err)
		}
		if _, serr := os.Stat(orphanPath); serr != nil {
			t.Fatalf("refused GC touched %q: %v", orphanPath, serr)
		}
	})

	t.Run("sweep root inside the library is skipped entirely", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		_, repo := openM19Repo(t)

		libraryDir := filepath.Join(t.TempDir(), "library")
		poolDir := filepath.Join(libraryDir, "group_pool")
		if err := os.MkdirAll(poolDir, 0o750); err != nil {
			t.Fatalf("mkdir %q: %v", poolDir, err)
		}
		if err := WriteStorageMarker(poolDir, StorageMarker{Kind: "pool", StoreUUID: storeUUID}); err != nil {
			t.Fatalf("WriteStorageMarker(pool): %v", err)
		}
		orphanPath := filepath.Join(poolDir, "orphan.bin")
		writeM19File(t, orphanPath, 1024)
		backdateM19(t, orphanPath)

		gc, err := NewStorageGC(repo, GCConfig{
			GroupPoolDir:       poolDir,
			LibraryDir:         libraryDir,
			DisableGracePeriod: true,
			StoreUUID:          storeUUID,
			RequireMarker:      true,
		})
		if err != nil {
			t.Fatalf("NewStorageGC: %v", err)
		}
		res, err := gc.RunOnce(ctx, false)
		if err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if res.ReclaimedBytes != 0 || res.ReclaimedFiles != 0 {
			t.Fatalf("sweep root inside library reclaimed (%d bytes, %d files), want (0, 0)",
				res.ReclaimedBytes, res.ReclaimedFiles)
		}
		if _, serr := os.Stat(orphanPath); serr != nil {
			t.Fatalf("sweep root inside library was swept: %q missing (%v)", orphanPath, serr)
		}
	})
}
