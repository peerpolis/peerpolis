package library

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

func TestM192SweepCleansOrphanPromoteTemps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	base := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(base, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("store: %v", err)
	}

	now := time.Now().UTC()
	activeFile := ""
	svc, err := New(filepath.Join(base, "library"), store, Options{
		StoreUUID:  "m192-sweep-test",
		Clock:      func() time.Time { return now },
		StagingTTL: time.Hour,
		ActivePath: func(p string) bool { return activeFile != "" && filepath.Clean(p) == filepath.Clean(activeFile) },
		Logger:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("new library: %v", err)
	}

	// Create canonical item so its album directory exists.
	stage, err := svc.StageReserve(ctx, StageHint{TransferID: "t-real"})
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stage.Dir, "01.flac"), validFLACMagicForTest("01.flac", []byte("real-audio")), 0o640); err != nil {
		t.Fatalf("write real: %v", err)
	}
	rep, err := svc.IngestStaged(ctx, IngestRequest{
		TransferID: "t-real",
		Origin:     OriginExternal,
		Entries: []IngestEntry{{
			RelPath: "01.flac",
			Meta:    TrackMeta{Artist: "Artist", Album: "Album", Title: "Song", TrackNo: 1},
			PinKind: PinDeliberate,
		}},
	})
	if err != nil || len(rep.Results) != 1 || rep.Results[0].Status != "imported" {
		t.Fatalf("ingest real: %+v err=%v", rep, err)
	}
	canonicalDir := filepath.Dir(rep.Results[0].AbsPath)

	// Plant aged orphan temp in canonical album dir, aged orphan temp in staging,
	// fresh temp, and active-protected temp.
	oldTime := now.Add(-2 * time.Hour)
	agedCanonicalTmp := filepath.Join(canonicalDir, ".peerpolis-promote-orphan1.tmp")
	freshCanonicalTmp := filepath.Join(canonicalDir, ".peerpolis-promote-fresh.tmp")
	agedStagingDir := filepath.Join(svc.Root(), StagingDirName, "t-orphan")
	if err := os.MkdirAll(agedStagingDir, 0o750); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	agedStagingTmp := filepath.Join(agedStagingDir, ".peerpolis-promote-orphan2.tmp")
	activeCanonicalTmp := filepath.Join(canonicalDir, ".peerpolis-promote-active.tmp")
	activeFile = activeCanonicalTmp

	for _, p := range []string{agedCanonicalTmp, freshCanonicalTmp, agedStagingTmp, activeCanonicalTmp} {
		if err := os.WriteFile(p, []byte("tmp-bytes"), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}
	for _, p := range []string{agedCanonicalTmp, agedStagingTmp, activeCanonicalTmp} {
		if err := os.Chtimes(p, oldTime, oldTime); err != nil {
			t.Fatalf("chtimes %s: %v", p, err)
		}
	}
	// Keep agedStagingDir fresh so Sweep does not delete the directory itself, proving
	// WalkDir independently cleans aged orphan .peerpolis-promote-*.tmp files inside _staging.
	if err := os.Chtimes(agedStagingDir, now, now); err != nil {
		t.Fatalf("chtimes dir: %v", err)
	}

	dryRep, err := svc.Sweep(ctx, true)
	if err != nil {
		t.Fatalf("dry sweep: %v", err)
	}
	if dryRep.StagingDeleted != 2 {
		t.Fatalf("dry sweep StagingDeleted = %d, want 2", dryRep.StagingDeleted)
	}
	if _, err := os.Stat(agedCanonicalTmp); err != nil {
		t.Fatal("dry sweep deleted aged canonical temp")
	}

	sweepRep, err := svc.Sweep(ctx, false)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if sweepRep.StagingDeleted != 2 {
		t.Fatalf("sweep StagingDeleted = %d, want 2", sweepRep.StagingDeleted)
	}
	for _, removed := range []string{agedCanonicalTmp, agedStagingTmp} {
		if _, err := os.Stat(removed); !os.IsNotExist(err) {
			t.Fatalf("expected orphan %s removed, stat err=%v", removed, err)
		}
	}
	for _, kept := range []string{rep.Results[0].AbsPath, freshCanonicalTmp, activeCanonicalTmp} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("expected %s kept, stat err=%v", kept, err)
		}
	}
}

func TestM192MoveIntoPlaceAtomicCopyFallback(t *testing.T) {
	t.Parallel()
	svc := &Service{logger: slog.New(slog.DiscardHandler)}
	dir := t.TempDir()

	// Missing source must fail cleanly without leaving .peerpolis-promote-*.tmp behind.
	destDir := filepath.Join(dir, "dest")
	if err := os.MkdirAll(destDir, 0o750); err != nil {
		t.Fatalf("mkdir dest: %v", err)
	}
	if err := svc.moveIntoPlace(filepath.Join(dir, "missing.bin"), filepath.Join(destDir, "out.flac")); err == nil {
		t.Fatal("expected error for missing src")
	}
	entries, _ := os.ReadDir(destDir)
	if len(entries) != 0 {
		t.Fatalf("unexpected residue in destDir: %+v", entries)
	}

	// Simulate os.Rename failure by moving onto an existing directory path? Better:
	// copyFileAtomic directly into a valid dest and verify exact contents and no temp residue.
	src := filepath.Join(dir, "src.flac")
	payload := []byte("atomic-copy-payload-bytes")
	if err := os.WriteFile(src, payload, 0o640); err != nil {
		t.Fatalf("write src: %v", err)
	}
	dest := filepath.Join(destDir, "copied.flac")
	if err := copyFileAtomic(src, dest); err != nil {
		t.Fatalf("copyFileAtomic: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("dest content = %q err=%v", got, err)
	}
	entries, _ = os.ReadDir(destDir)
	if len(entries) != 1 || entries[0].Name() != "copied.flac" {
		t.Fatalf("unexpected residue alongside copied.flac: %+v", entries)
	}
}
