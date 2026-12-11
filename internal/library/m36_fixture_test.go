package library

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

// m36Fixture is a hermetic M36 curation harness: a real temp SQLite database, a real
// temp library root, a fake clock and mutable share-mount/active-path seams.
type m36Fixture struct {
	t        *testing.T
	svc      *Service
	root     string
	store    *Store
	mounts   []string
	mountErr error
	activeFn func(string) bool
}

func newM36Fixture(t *testing.T) *m36Fixture {
	t.Helper()
	base := t.TempDir()
	ctx := context.Background()
	db, err := storage.Open(ctx, filepath.Join(base, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	store, err := NewStore(db)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	f := &m36Fixture{t: t, store: store}
	f.svc, err = New(filepath.Join(base, "library"), store, Options{
		StoreUUID:  "m36-test",
		Clock:      func() time.Time { return time.Unix(1765400000, 0).UTC() },
		StagingTTL: time.Hour,
		ActivePath: func(p string) bool { return f.activeFn != nil && f.activeFn(p) },
		ShareMounts: func(context.Context) ([]string, error) {
			return append([]string(nil), f.mounts...), f.mountErr
		},
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("new library: %v", err)
	}
	f.root = f.svc.Root()
	return f
}

// addItem writes a file with unique bytes and indexes it exactly like Promote would.
func (f *m36Fixture) addItem(rel string, meta TrackMeta, createdAt int64) *Item {
	f.t.Helper()
	abs := filepath.Join(f.root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o750); err != nil {
		f.t.Fatalf("mkdir: %v", err)
	}
	payload := []byte("m36-payload|" + rel)
	if err := os.WriteFile(abs, payload, 0o640); err != nil {
		f.t.Fatalf("write %s: %v", rel, err)
	}
	return f.indexFile(rel, abs, meta, createdAt)
}

func (f *m36Fixture) indexFile(rel, abs string, meta TrackMeta, createdAt int64) *Item {
	f.t.Helper()
	contentID, size, err := IdentityFile(abs)
	if err != nil {
		f.t.Fatalf("hash %s: %v", rel, err)
	}
	root := sha256.Sum256([]byte(rel))
	it := Item{
		ContentID:      contentID,
		PiecesRoot:     append([]byte(nil), root[:]...),
		RelPath:        rel,
		SizeBytes:      size,
		MIMEType:       "audio/flac",
		Artist:         meta.Artist,
		AlbumArtist:    meta.AlbumArtist,
		Album:          meta.Album,
		Title:          meta.Title,
		TrackNo:        meta.TrackNo,
		DiscNo:         meta.DiscNo,
		Year:           meta.Year,
		Origin:         OriginLegacyImport,
		State:          StatePresent,
		CreatedAt:      createdAt,
		LastVerifiedAt: createdAt,
	}
	if err := f.store.UpsertItem(context.Background(), it); err != nil {
		f.t.Fatalf("upsert %s: %v", rel, err)
	}
	if err := f.svc.writeAlbumSidecar(context.Background(), &it); err != nil {
		f.t.Fatalf("sidecar %s: %v", rel, err)
	}
	return &it
}

func (f *m36Fixture) mustItem(contentID string) *Item {
	f.t.Helper()
	it, err := f.store.GetItemByContentID(context.Background(), contentID)
	if err != nil {
		f.t.Fatalf("get item %s: %v", contentID, err)
	}
	return it
}

func (f *m36Fixture) pin(contentID string) string {
	f.t.Helper()
	results, err := f.svc.Pin(context.Background(), []PinRequest{{
		Key:       Key{ContentID: contentID},
		PinKind:   PinDeliberate,
		ScopeType: "album",
		ScopeID:   "rg-1",
	}})
	if err != nil || len(results) != 1 || !results[0].OK {
		f.t.Fatalf("pin: results=%+v err=%v", results, err)
	}
	return results[0].PinID
}

func (f *m36Fixture) fileHash(rel string) (string, int64, time.Time) {
	f.t.Helper()
	abs := filepath.Join(f.root, filepath.FromSlash(rel))
	data, err := os.ReadFile(abs)
	if err != nil {
		f.t.Fatalf("read %s: %v", rel, err)
	}
	sum := sha256.Sum256(data)
	info, err := os.Stat(abs)
	if err != nil {
		f.t.Fatalf("stat %s: %v", rel, err)
	}
	return fmt.Sprintf("%x", sum[:]), info.Size(), info.ModTime()
}

func strPtr(s string) *string { return &s }

func uintPtr(v uint32) *uint32 { return &v }
