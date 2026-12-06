package archive

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

func TestSeedStorePersistsAndResumes(t *testing.T) {
	ctx := context.Background()
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close(ctx)
	store := NewStore(db)
	rec := SeedRecord{
		JobID: "job-1", Identifier: "item-1",
		InfoHash: "0123456789abcdef0123456789abcdef01234567", TorrentPath: "dir/track.flac",
		FileIndex: 0, OffsetBytes: 0, SizeBytes: 42, State: "seeding",
	}
	rec.ContentID = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if err := store.UpsertSeedFile(ctx, rec); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	got, ok, err := store.GetSeedFile(ctx, rec.ContentID, rec.InfoHash, 0)
	if err != nil || !ok || got.TorrentPath != rec.TorrentPath || got.SizeBytes != 42 {
		t.Fatalf("get = %+v ok=%v err=%v", got, ok, err)
	}
	list, err := store.ListSeedFiles(ctx, "seeding", 10)
	if err != nil || len(list) != 1 {
		t.Fatalf("list = %+v err=%v", list, err)
	}
	if err := store.SetSeedFileState(ctx, rec.ContentID, rec.InfoHash, 0, "failed", "test"); err != nil {
		t.Fatalf("state: %v", err)
	}
	got, _, _ = store.GetSeedFile(ctx, rec.ContentID, rec.InfoHash, 0)
	if got.State != "failed" || got.SeedError != "test" || got.UpdatedAt.IsZero() {
		t.Fatalf("state record = %+v", got)
	}
	n, err := store.DeleteSeedFilesByContentIDs(ctx, []string{rec.ContentID})
	if err != nil || n != 1 {
		t.Fatalf("delete n=%d err=%v", n, err)
	}
	_ = time.Now()
}
