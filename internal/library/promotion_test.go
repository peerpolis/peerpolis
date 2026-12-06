package library

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

func newPromotionFixture(t *testing.T, active func(string) bool) (*Service, string) {
	t.Helper()
	base := t.TempDir()
	db, err := storage.Open(context.Background(), filepath.Join(base, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	root := filepath.Join(base, "library")
	svc, err := New(root, store, Options{
		StoreUUID:  "m191-library-store",
		Clock:      time.Now,
		StagingTTL: time.Hour,
		ActivePath: active,
	})
	if err != nil {
		t.Fatalf("new library: %v", err)
	}
	return svc, root
}

func TestTrackMetaFromTags(t *testing.T) {
	t.Parallel()
	meta := TrackMetaFromTags(map[string]string{
		"ARTIST":      "Test Artist",
		"album":       "Test Album",
		"TITLE":       "Track One",
		"TRACKNUMBER": "03/12",
		"disc":        "2",
		"DATE":        "2024-05-01",
	}, "fallback/track.flac", "audio/flac")
	if meta.Artist != "Test Artist" || meta.Album != "Test Album" || meta.Title != "Track One" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	if meta.TrackNo != 3 || meta.DiscNo != 2 || meta.Year != 2024 {
		t.Fatalf("unexpected numeric metadata: %+v", meta)
	}
	if meta.MIME != "audio/flac" {
		t.Fatalf("mime = %q", meta.MIME)
	}
	fallback := TrackMetaFromTags(nil, "fallback/track.flac", "")
	if fallback.Title != "" || fallback.MIME != "" {
		t.Fatalf("no-tags metadata = %+v (Promote falls back to Source.RelPath)", fallback)
	}
}

func TestSweepSkipsActiveStagingHandoff(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	activeDir := ""
	svc, root := newPromotionFixture(t, func(abs string) bool {
		return activeDir != "" && filepath.Clean(abs) == filepath.Clean(activeDir)
	})
	// Two stale staging transfers: one still being promoted (active), one orphaned.
	active, err := svc.StageReserve(ctx, StageHint{TransferID: "fillpromo-active"})
	if err != nil {
		t.Fatalf("stage reserve active: %v", err)
	}
	if err := os.WriteFile(filepath.Join(active.Dir, "payload.bin"), []byte("active"), 0o640); err != nil {
		t.Fatalf("write active: %v", err)
	}
	activeDir = active.Dir
	orphan, err := svc.StageReserve(ctx, StageHint{TransferID: "fillpromo-orphan"})
	if err != nil {
		t.Fatalf("stage reserve orphan: %v", err)
	}
	if err := os.WriteFile(filepath.Join(orphan.Dir, "payload.bin"), []byte("orphan"), 0o640); err != nil {
		t.Fatalf("write orphan: %v", err)
	}
	old := time.Now().Add(-2 * time.Hour)
	for _, dir := range []string{active.Dir, orphan.Dir} {
		if err := os.Chtimes(dir, old, old); err != nil {
			t.Fatalf("chtimes %q: %v", dir, err)
		}
	}
	report, err := svc.Sweep(ctx, false)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if _, err := os.Stat(active.Dir); err != nil {
		t.Fatalf("active staging handoff was swept: %v", err)
	}
	if _, err := os.Stat(orphan.Dir); !os.IsNotExist(err) {
		t.Fatalf("orphaned staging directory survived sweep: %v", err)
	}
	if report.StagingDeleted != 1 {
		t.Fatalf("staging deleted = %d, want 1", report.StagingDeleted)
	}
	_ = root
}

func TestPromotedAutoCachePinSurvivesSweepAndDeletesAfterUnpin(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, root := newPromotionFixture(t, nil)
	payload := []byte("fLaC\x00\x00\x00\x22promoted-fill-bytes")
	if err := os.MkdirAll(filepath.Join(root, StagingDirName, "fillpromo-1"), 0o750); err != nil {
		t.Fatalf("mkdir stage: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, StagingDirName, "fillpromo-1", "payload.bin"), payload, 0o640); err != nil {
		t.Fatalf("write staged: %v", err)
	}
	report, err := svc.IngestStaged(ctx, IngestRequest{
		TransferID: "fillpromo-1",
		Origin:     OriginDebrid,
		OriginRef:  "test-info-hash",
		Entries: []IngestEntry{{
			RelPath:   "payload.bin",
			Meta:      TrackMeta{Artist: "A", Album: "B", Title: "C", MIME: "audio/flac"},
			PinKind:   PinAutoCache,
			ScopeType: "debrid",
			ScopeID:   "test-info-hash",
		}},
	})
	if err != nil {
		t.Fatalf("ingest staged: %v", err)
	}
	if len(report.Results) != 1 || report.Results[0].Status != "imported" {
		t.Fatalf("unexpected ingest report: %+v", report.Results)
	}
	contentID := report.Results[0].ContentID
	abs := report.Results[0].AbsPath
	if _, err := svc.Sweep(ctx, false); err != nil {
		t.Fatalf("sweep pinned item: %v", err)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("pinned promoted item was swept: %v", err)
	}
	// DeleteContentIfUnreferenced must refuse while the auto_cache pin exists.
	if deleted, err := svc.DeleteContentIfUnreferenced(ctx, contentID); err != nil || deleted {
		t.Fatalf("deleted pinned item: deleted=%t err=%v", deleted, err)
	}
	if _, err := svc.UnpinByContent(ctx, []string{contentID}); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	if _, err := svc.Sweep(ctx, false); err != nil {
		t.Fatalf("sweep after unpin: %v", err)
	}
	if _, err := os.Stat(abs); !os.IsNotExist(err) {
		t.Fatalf("unpinned promoted item survived sweep: %v", err)
	}
}
