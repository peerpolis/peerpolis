package storage

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type fakeStreamCleaner struct {
	called         int
	reclaimedBytes uint64
	evictedSwarms  int
}

func (f *fakeStreamCleaner) CleanStreamCache(_ context.Context, _ time.Duration, _ uint64) (uint64, int, error) {
	f.called++
	return f.reclaimedBytes, f.evictedSwarms, nil
}

type fakeActiveTracker struct {
	snap        ActiveStorageSnapshot
	activeRoots map[string]bool
}

func (f *fakeActiveTracker) ActiveStorageSnapshot() ActiveStorageSnapshot {
	return f.snap
}

func (f *fakeActiveTracker) IsDedupBlobActive(piecesRootHex string) bool {
	return f.activeRoots[piecesRootHex]
}

func TestStorageGCReclaimsOnlyOrphansAndExpiredCache(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tmp := t.TempDir()
	db, err := Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()
	repo := NewRepository(db)

	poolDir := filepath.Join(tmp, "storage", "group_pool")
	cacheDir := filepath.Join(tmp, "storage", "stream_cache")
	shareMountDir := filepath.Join(tmp, "user_music")
	for _, d := range []string{poolDir, cacheDir, shareMountDir} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatalf("mkdir %q: %v", d, err)
		}
	}

	// Seed group + ShareMount + active leases (PROACTIVE_POOL, USER_PIN, SELF_BACKUP).
	if err := repo.CreateGroup(ctx, GroupRecord{
		GroupID:           "grp-1",
		Name:              "Collective",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:          1,
		GroupSecret:       bytes.Repeat([]byte{0x11}, 32),
		LocalPoolCapBytes: 10 * 1024 * 1024,
		CreatedAt:         1000,
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	mountFile := filepath.Join(shareMountDir, "track.flac")
	if err := os.WriteFile(mountFile, bytes.Repeat([]byte("M"), 4096), 0o640); err != nil {
		t.Fatalf("write share mount: %v", err)
	}
	if err := repo.UpsertShareMount(ctx, ShareMountRecord{
		MountID:         "mnt-1",
		LocalPath:       shareMountDir,
		GroupID:         "grp-1",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		InfoHashV2:      bytes.Repeat([]byte{0xA1}, 32),
		LastIndexedAt:   1000,
	}); err != nil {
		t.Fatalf("UpsertShareMount: %v", err)
	}

	// Active dedup lease (PROACTIVE_POOL).
	activeRoot := bytes.Repeat([]byte{0x22}, 32)
	activeRootHex := hex.EncodeToString(activeRoot)
	activeBlobPath := filepath.Join(poolDir, ".dedup", activeRootHex[:2], activeRootHex+".blob")
	writeTestFile(t, activeBlobPath, 8192)
	if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
		LeaseID:       "lease-proactive",
		GroupID:       "grp-1",
		InfoHashV2:    bytes.Repeat([]byte{0xB1}, 32),
		PiecesRoot:    activeRoot,
		LeaseType:     LeaseTypeProactivePool,
		SizeBytes:     8192,
		LocalDiskPath: activeBlobPath,
		CreatedAt:     1000,
		LastServedAt:  1000,
	}); err != nil {
		t.Fatalf("UpsertStorageLease(proactive): %v", err)
	}

	// USER_PIN lease file in group_pool/proactive.
	userPinPath := filepath.Join(poolDir, "proactive", "grp-1", "pinned", "album.flac")
	writeTestFile(t, userPinPath, 6000)
	if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
		LeaseID:       "lease-user-pin",
		GroupID:       "grp-1",
		InfoHashV2:    bytes.Repeat([]byte{0xB2}, 32),
		PiecesRoot:    bytes.Repeat([]byte{0x23}, 32),
		LeaseType:     LeaseTypeUserPin,
		SizeBytes:     6000,
		LocalDiskPath: userPinPath,
		CreatedAt:     1000,
		LastServedAt:  1000,
	}); err != nil {
		t.Fatalf("UpsertStorageLease(user_pin): %v", err)
	}

	// SELF_BACKUP lease file in group_pool/self.
	selfBackupPath := filepath.Join(poolDir, "self", "grp-1", "backup", "notes.txt")
	writeTestFile(t, selfBackupPath, 2048)
	if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
		LeaseID:       "lease-self-backup",
		GroupID:       "grp-1",
		InfoHashV2:    bytes.Repeat([]byte{0xB3}, 32),
		PiecesRoot:    bytes.Repeat([]byte{0x24}, 32),
		LeaseType:     LeaseTypeSelfBackup,
		SizeBytes:     2048,
		LocalDiskPath: selfBackupPath,
		CreatedAt:     1000,
		LastServedAt:  1000,
	}); err != nil {
		t.Fatalf("UpsertStorageLease(self_backup): %v", err)
	}

	// Active in-memory stream_cache dir (protected by tracker).
	activeStreamDir := filepath.Join(cacheDir, "grp-1", "activehash")
	activeStreamFile := filepath.Join(activeStreamDir, "live.mp3")
	writeTestFile(t, activeStreamFile, 3000)

	// Unreferenced orphans that MUST be reclaimed:
	orphanRootHex := hex.EncodeToString(bytes.Repeat([]byte{0x99}, 32))
	orphanBlobPath := filepath.Join(poolDir, ".dedup", orphanRootHex[:2], orphanRootHex+".blob")
	writeTestFile(t, orphanBlobPath, 5000)

	orphanPoolFile := filepath.Join(poolDir, "proactive", "grp-1", "stale-dir", "orphan.bin")
	writeTestFile(t, orphanPoolFile, 7000)

	expiredCacheFile := filepath.Join(cacheDir, "grp-1", "oldhash", "stale.ogg")
	writeTestFile(t, expiredCacheFile, 4000)

	// Backdate all files so grace period test below is deterministic.
	oldTime := time.Now().Add(-2 * time.Hour)
	for _, p := range []string{orphanBlobPath, orphanPoolFile, expiredCacheFile, activeBlobPath, userPinPath, selfBackupPath, activeStreamFile} {
		_ = os.Chtimes(p, oldTime, oldTime)
	}

	// Also seed a brand-new orphan within the 5m grace period (must NOT be deleted while young!).
	freshOrphanPath := filepath.Join(poolDir, "proactive", "grp-1", "inflight", "fresh.tmp")
	writeTestFile(t, freshOrphanPath, 1500)

	now := time.Now()
	cleaner := &fakeStreamCleaner{reclaimedBytes: 1000, evictedSwarms: 1}
	tracker := &fakeActiveTracker{
		snap: ActiveStorageSnapshot{
			ActiveStreamDirs: []string{activeStreamDir},
		},
		activeRoots: map[string]bool{},
	}

	gc, err := NewStorageGC(repo, GCConfig{
		GroupPoolDir:   poolDir,
		StreamCacheDir: cacheDir,
		GracePeriod:    5 * time.Minute,
		Cleaner:        cleaner,
		Tracker:        tracker,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}

	// 1. Dry-run must count the 3 old orphans (5000+7000+4000 = 16000) without deleting anything.
	dryRes, err := gc.RunOnce(ctx, true)
	if err != nil {
		t.Fatalf("RunOnce(dryRun=true): %v", err)
	}
	if dryRes.ReclaimedBytes != 16000 || dryRes.ReclaimedFiles != 3 {
		t.Fatalf("dryRun = (%d bytes, %d files), want (16000, 3)", dryRes.ReclaimedBytes, dryRes.ReclaimedFiles)
	}
	if cleaner.called != 0 {
		t.Fatalf("dryRun unexpectedly invoked CleanStreamCache %d times", cleaner.called)
	}
	for _, p := range []string{orphanBlobPath, orphanPoolFile, expiredCacheFile} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("dryRun deleted file %q: %v", p, err)
		}
	}

	// 2. Live GC must reclaim the 3 old orphans + cleaner's 1000 bytes, while keeping freshOrphan + all protected files.
	liveRes, err := gc.RunOnce(ctx, false)
	if err != nil {
		t.Fatalf("RunOnce(dryRun=false): %v", err)
	}
	if liveRes.ReclaimedBytes != 17000 || liveRes.ReclaimedFiles != 4 {
		t.Fatalf("live GC = (%d bytes, %d files), want (17000, 4)", liveRes.ReclaimedBytes, liveRes.ReclaimedFiles)
	}
	for _, removed := range []string{orphanBlobPath, orphanPoolFile, expiredCacheFile} {
		if _, err := os.Stat(removed); !os.IsNotExist(err) {
			t.Fatalf("expected orphan %q to be deleted, stat err=%v", removed, err)
		}
	}
	for _, kept := range []string{mountFile, activeBlobPath, userPinPath, selfBackupPath, activeStreamFile, freshOrphanPath} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("protected/in-grace file %q must remain untouched: %v", kept, err)
		}
	}

	// Verify persisted telemetry in SQLite.
	st, err := repo.GetStorageHygieneState(ctx)
	if err != nil {
		t.Fatalf("GetStorageHygieneState: %v", err)
	}
	if st.LastGCAt == 0 || st.LastGCReclaimedBytes != 17000 || st.LastGCReclaimedFiles != 4 {
		t.Fatalf("persisted GC state = %+v, want reclaimed=17000 files=4", st)
	}

	// 3. Advance clock past grace period: freshOrphanPath is now reclaimed.
	now = now.Add(10 * time.Minute)
	cleaner.reclaimedBytes = 0
	cleaner.evictedSwarms = 0
	afterGrace, err := gc.RunOnce(ctx, false)
	if err != nil {
		t.Fatalf("RunOnce(after grace): %v", err)
	}
	if afterGrace.ReclaimedBytes != 1500 || afterGrace.ReclaimedFiles != 1 {
		t.Fatalf("after-grace GC = (%d bytes, %d files), want (1500, 1)", afterGrace.ReclaimedBytes, afterGrace.ReclaimedFiles)
	}
	if _, err := os.Stat(freshOrphanPath); !os.IsNotExist(err) {
		t.Fatalf("expected fresh orphan %q to be reclaimed after grace period", freshOrphanPath)
	}
}

func writeTestFile(t *testing.T, p string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
		t.Fatalf("mkdir %q: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, bytes.Repeat([]byte{0xAB}, size), 0o640); err != nil {
		t.Fatalf("write %q: %v", p, err)
	}
}
