package library

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent/merkle"
	"github.com/peerpolis/peerpolis/internal/storage"
)

// validFLACMagicForTest gives tiny synthetic .flac fixtures a valid container
// header while preserving their original length and content identity.
func validFLACMagicForTest(name string, data []byte) []byte {
	cp := append([]byte(nil), data...)
	if strings.EqualFold(filepath.Ext(name), ".flac") && len(cp) >= 4 && !bytes.HasPrefix(cp, []byte("fLaC")) {
		copy(cp[:4], "fLaC")
	}
	return cp
}

func testPiecesRootForBytes(data []byte) []byte {
	h := merkle.NewHash()
	_, _ = h.Write(data)
	return append([]byte(nil), h.Sum(nil)...)
}

type libFixture struct {
	t    *testing.T
	db   *storage.DB
	svc  *Service
	root string
	seq  atomic.Int32
}

func newLibFixture(t *testing.T) *libFixture {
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
		StoreUUID:  "test-store-uuid",
		Clock:      time.Now,
		StagingTTL: 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("new library: %v", err)
	}
	return &libFixture{t: t, db: db, svc: svc, root: root}
}

func (f *libFixture) ctx() context.Context { return context.Background() }

func (f *libFixture) stageFile(name string, data []byte) (string, string) {
	f.t.Helper()
	data = validFLACMagicForTest(name, data)
	id := fmt.Sprintf("transfer-%03d", f.seq.Add(1))
	st, err := f.svc.StageReserve(f.ctx(), StageHint{TransferID: id, Name: name, SizeBytes: int64(len(data))})
	if err != nil {
		f.t.Fatalf("stage reserve: %v", err)
	}
	path := filepath.Join(st.Dir, name)
	if err := os.WriteFile(path, data, 0o640); err != nil {
		f.t.Fatalf("write staged file: %v", err)
	}
	return id, path
}

func (f *libFixture) promote(name string, data []byte, meta TrackMeta, src Source) *Item {
	f.t.Helper()
	id, _ := f.stageFile(name, data)
	if src.RelPath == "" {
		src.RelPath = name
	}
	it, err := f.svc.Promote(f.ctx(), id, meta, src)
	if err != nil {
		f.t.Fatalf("promote: %v", err)
	}
	return it
}

func (f *libFixture) pin(it *Item, kind PinKind, scope string) PinResult {
	f.t.Helper()
	res, err := f.svc.Pin(f.ctx(), []PinRequest{{
		Key: Key{ContentID: it.ContentID}, PinKind: kind, ScopeType: "test", ScopeID: scope,
	}})
	if err != nil {
		f.t.Fatalf("pin: %v", err)
	}
	if len(res) != 1 || !res[0].OK {
		f.t.Fatalf("pin result = %+v", res)
	}
	return res[0]
}

func countMediaFiles(t *testing.T, root string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		if IsInternalRel(filepath.ToSlash(rel)) {
			return nil
		}
		n++
		return nil
	})
	if err != nil {
		t.Fatalf("walk root: %v", err)
	}
	return n
}

func TestM19SingleCopyAcrossPinCachePool(t *testing.T) {
	f := newLibFixture(t)
	data := []byte("unified content bytes")
	meta := TrackMeta{Artist: "A", AlbumArtist: "A", Album: "Album", Title: "Song", TrackNo: 1, Year: 2020}
	src := Source{Kind: OriginTorrent, TorrentName: "Album", RelPath: "song.flac"}
	it := f.promote("song.flac", data, meta, src)

	for _, kind := range []PinKind{PinDeliberate, PinAutoCache, PinPrefetch, PinPoolSeed} {
		f.pin(it, kind, "scope-"+string(kind))
	}
	if got := countMediaFiles(t, f.root); got != 1 {
		t.Fatalf("media files = %d, want 1", got)
	}

	// A second promotion of the same bytes (e.g. Debrid fill) must dedupe, never write.
	second := f.promote("song-again.flac", data, meta, Source{Kind: OriginDebrid, TorrentName: "Album", RelPath: "song-again.flac"})
	if second.ContentID != it.ContentID {
		t.Fatalf("dedupe returned different content id %s", second.ContentID)
	}
	if got := countMediaFiles(t, f.root); got != 1 {
		t.Fatalf("media files after dedupe = %d, want 1", got)
	}
	stats, err := f.svc.Stats(f.ctx())
	if err != nil {
		t.Fatal(err)
	}
	if stats.Items != 1 || stats.Bytes != uint64(len(data)) {
		t.Fatalf("stats items/bytes = %d/%d", stats.Items, stats.Bytes)
	}
	if stats.PinsDeliberate != 1 || stats.PinsAutoCache != 1 || stats.PinsPrefetch != 1 || stats.PinsPoolSeed != 1 {
		t.Fatalf("pin stats = %+v", stats)
	}
	if stats.DedupeHits == 0 {
		t.Fatalf("expected dedupe hits > 0, got %+v", stats)
	}
	refs, err := f.svc.Store().ListRefs(f.ctx(), it.ContentID)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) < 4 {
		t.Fatalf("refs = %v, want at least 4", refs)
	}
}

func TestM19CollisionSuffixCaseInsensitive(t *testing.T) {
	f := newLibFixture(t)
	meta := TrackMeta{Artist: "A", Album: "B", Title: "Song", TrackNo: 1}
	first := f.promote("song.flac", []byte("first"), meta, Source{RelPath: "song.flac"})
	second := f.promote("song.flac", []byte("second"), meta, Source{RelPath: "song.flac"})
	if first.RelPath == second.RelPath {
		t.Fatalf("collision reused rel path %q", first.RelPath)
	}
	if !strings.Contains(second.RelPath, " (2).flac") {
		t.Fatalf("collision path = %q, want (2) suffix", second.RelPath)
	}
	if got := countMediaFiles(t, f.root); got != 2 {
		t.Fatalf("media files = %d, want 2", got)
	}
}

func TestM19MoveWithinRootReattaches(t *testing.T) {
	f := newLibFixture(t)
	meta := TrackMeta{Artist: "Artist", AlbumArtist: "Artist", Album: "Album", Title: "Track", TrackNo: 1, Year: 1999}
	it := f.promote("track.flac", []byte("move me"), meta, Source{RelPath: "track.flac"})
	pin := f.pin(it, PinDeliberate, "user")

	oldDir := filepath.Dir(filepath.Join(f.root, filepath.FromSlash(it.RelPath)))
	newDir := filepath.Join(f.root, "Artist", "Renamed Album [1999]")
	if err := os.Rename(oldDir, newDir); err != nil {
		t.Fatalf("rename album dir: %v", err)
	}
	report, err := f.svc.ScanRoot(f.ctx(), false)
	if err != nil {
		t.Fatal(err)
	}
	if report.Reattached == 0 {
		t.Fatalf("scan did not reattach: %+v", report)
	}
	got, abs, ok, err := f.svc.Resolve(f.ctx(), Key{ContentID: it.ContentID})
	if err != nil || !ok {
		t.Fatalf("resolve after move: ok=%v err=%v", ok, err)
	}
	if !strings.Contains(got.RelPath, "Renamed Album [1999]") {
		t.Fatalf("rel path after move = %q", got.RelPath)
	}
	if _, serr := os.Stat(abs); serr != nil {
		t.Fatalf("resolved abs path missing: %v", serr)
	}
	pins, _, err := f.svc.ListPins(f.ctx(), "", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pins) != 1 || pins[0].PinID != pin.PinID {
		t.Fatalf("pins after move = %+v", pins)
	}
}

func TestM19MissingOutsideRoot(t *testing.T) {
	f := newLibFixture(t)
	meta := TrackMeta{Artist: "Artist", Album: "Album", Title: "Gone", TrackNo: 1}
	it := f.promote("gone.flac", []byte("gone bytes"), meta, Source{RelPath: "gone.flac"})
	f.pin(it, PinDeliberate, "user")
	abs, err := f.svc.AbsPath(it)
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "moved-outside.flac")
	if err := os.Rename(abs, outside); err != nil {
		t.Fatalf("move outside: %v", err)
	}
	report, err := f.svc.ScanRoot(f.ctx(), false)
	if err != nil {
		t.Fatal(err)
	}
	if report.Missing != 1 {
		t.Fatalf("scan missing = %d, want 1 (%+v)", report.Missing, report)
	}
	got, _, ok, err := f.svc.Resolve(f.ctx(), Key{ContentID: it.ContentID})
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("resolve reported missing content as present")
	}
	if got == nil || got.State != StateMissing {
		t.Fatalf("item state = %+v, want missing", got)
	}
	pins, _, err := f.svc.ListPins(f.ctx(), "", "", 10)
	if err != nil || len(pins) != 1 {
		t.Fatalf("pins after missing = %+v err=%v", pins, err)
	}
	// Moving it back must reattach, not duplicate.
	if err := os.Rename(outside, abs); err != nil {
		t.Fatalf("move back: %v", err)
	}
	if _, err := f.svc.ScanRoot(f.ctx(), false); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := f.svc.Resolve(f.ctx(), Key{ContentID: it.ContentID}); err != nil || !ok {
		t.Fatalf("resolve after move back: ok=%v err=%v", ok, err)
	}
	if got := countMediaFiles(t, f.root); got != 1 {
		t.Fatalf("media files after round trip = %d, want 1", got)
	}
}

func TestM19LegacyImportIdempotent(t *testing.T) {
	f := newLibFixture(t)
	legacyDir := t.TempDir()
	srcPath := filepath.Join(legacyDir, "legacy-track.flac")
	data := validFLACMagicForTest("legacy-track.flac", []byte("legacy offline bytes"))
	if err := os.WriteFile(srcPath, data, 0o640); err != nil {
		t.Fatal(err)
	}
	entry := ImportEntry{
		Path: srcPath, Artist: "Legacy Artist", AlbumArtist: "Legacy Artist",
		Album: "Legacy Album", Title: "Legacy Track", TrackNo: 2, Year: 1980,
		ScopeType: "album", ScopeID: "legacy-album", PinID: "legacy-pin-1",
	}
	results, err := f.svc.ImportLegacy(f.ctx(), []ImportEntry{entry})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Status != "imported" {
		t.Fatalf("import results = %+v", results)
	}
	if results[0].Item == nil || !strings.HasSuffix(results[0].AbsPath, "02 - Legacy Track.flac") {
		t.Fatalf("canonical path = %q", results[0].AbsPath)
	}
	if _, err := os.Stat(srcPath); err != nil {
		t.Fatalf("legacy source must not be deleted: %v", err)
	}

	again, err := f.svc.ImportLegacy(f.ctx(), []ImportEntry{entry})
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 1 || again[0].Status != "duplicate" {
		t.Fatalf("second import results = %+v", again)
	}
	if got := countMediaFiles(t, f.root); got != 1 {
		t.Fatalf("media files after idempotent import = %d, want 1", got)
	}
}

func TestM19StagingPromotionAtomic(t *testing.T) {
	f := newLibFixture(t)
	atomicData := []byte("fLaCic reader bytes")
	id, staged := f.stageFile("atomic.flac", atomicData)
	reader, err := os.Open(staged)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()

	meta := TrackMeta{Artist: "A", Album: "B", Title: "Atomic", TrackNo: 1}
	it, err := f.svc.Promote(f.ctx(), id, meta, Source{RelPath: "atomic.flac"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("open reader after rename: %v", err)
	}
	if string(data) != string(atomicData) {
		t.Fatalf("reader saw %q", data)
	}
	if _, err := os.Stat(staged); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged path still exists after promotion: %v", err)
	}
	abs, _ := f.svc.AbsPath(it)
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("canonical file missing: %v", err)
	}

	// Crash before promotion: the scan ignores staging and the TTL sweep reclaims it.
	crashID, crashPath := f.stageFile("crash.flac", []byte("recoverable"))
	if _, err := f.svc.ScanRoot(f.ctx(), false); err != nil {
		t.Fatal(err)
	}
	if got := countMediaFiles(t, f.root); got != 1 {
		t.Fatalf("scan indexed staging data: media files = %d", got)
	}
	old := time.Now().Add(-48 * time.Hour)
	_ = os.Chtimes(filepath.Dir(crashPath), old, old)
	rep, err := f.svc.Sweep(f.ctx(), false)
	if err != nil {
		t.Fatal(err)
	}
	if rep.StagingDeleted == 0 {
		t.Fatalf("stale staging was not swept: %+v", rep)
	}
	if _, err := os.Stat(filepath.Join(f.root, StagingDirName, crashID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale staging dir still exists: %v", err)
	}
}

func TestM19GCRefcountsAndRepin(t *testing.T) {
	f := newLibFixture(t)
	meta := TrackMeta{Artist: "A", Album: "B", Title: "GC", TrackNo: 1}
	it := f.promote("gc.flac", []byte("gc bytes"), meta, Source{RelPath: "gc.flac"})
	pin := f.pin(it, PinDeliberate, "user")

	if rep, err := f.svc.Sweep(f.ctx(), false); err != nil {
		t.Fatal(err)
	} else if rep.Deleted != 0 {
		t.Fatalf("sweep deleted a pinned item: %+v", rep)
	}
	if _, err := f.svc.Unpin(f.ctx(), []string{pin.PinID}); err != nil {
		t.Fatal(err)
	}
	rep, err := f.svc.Sweep(f.ctx(), false)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Deleted != 1 {
		t.Fatalf("sweep deletions = %d, want 1", rep.Deleted)
	}
	if got := countMediaFiles(t, f.root); got != 0 {
		t.Fatalf("files after zero-ref sweep = %d, want 0", got)
	}

	// Re-pin after deletion requires a fresh download (simulated by promotion).
	res, err := f.svc.Pin(f.ctx(), []PinRequest{{Key: Key{ContentID: it.ContentID}, PinKind: PinDeliberate}})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].OK || res[0].Item != nil && res[0].Item.State == StatePresent {
		t.Fatalf("pin of deleted content should require a download: %+v", res)
	}
	again := f.promote("gc.flac", []byte("gc bytes"), meta, Source{RelPath: "gc.flac"})
	if again.ContentID != it.ContentID {
		t.Fatalf("re-promotion changed content id")
	}
	res, err = f.svc.Pin(f.ctx(), []PinRequest{{Key: Key{ContentID: it.ContentID}, PinKind: PinDeliberate}})
	if err != nil {
		t.Fatal(err)
	}
	if !res[0].OK {
		t.Fatalf("re-pin failed: %+v", res)
	}
	if got := countMediaFiles(t, f.root); got != 1 {
		t.Fatalf("media files after re-pin = %d, want 1", got)
	}
}

func TestM19RefDriftRepair(t *testing.T) {
	f := newLibFixture(t)
	it := f.promote("drift.flac", []byte("drift bytes"), TrackMeta{Title: "Drift"}, Source{RelPath: "drift.flac"})
	pin := f.pin(it, PinDeliberate, "user")
	if _, err := f.db.SQL().Exec(`DELETE FROM library_refs WHERE content_id = ? AND ref_kind = 'pin' AND ref_id = ?`,
		it.ContentID, pin.PinID); err != nil {
		t.Fatal(err)
	}
	rep, err := f.svc.VerifyRefs(f.ctx(), false)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Drift != 1 {
		t.Fatalf("drift = %d, want 1 (%+v)", rep.Drift, rep)
	}
	rep, err = f.svc.VerifyRefs(f.ctx(), true)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Repaired != 1 {
		t.Fatalf("repaired = %d, want 1", rep.Repaired)
	}
	rep, err = f.svc.VerifyRefs(f.ctx(), false)
	if err != nil || rep.Drift != 0 {
		t.Fatalf("drift after repair = %+v err=%v", rep, err)
	}
}

func TestM19SidecarRecovery(t *testing.T) {
	f := newLibFixture(t)
	meta := TrackMeta{Artist: "Side", AlbumArtist: "Side", Album: "Car", Title: "Recovered", TrackNo: 4, Year: 2001, MIME: "audio/flac"}
	it := f.promote("recovered.flac", []byte("sidecar bytes"), meta, Source{RelPath: "recovered.flac"})
	f.pin(it, PinAutoCache, "album")

	albumDir := filepath.Dir(filepath.Join(f.root, filepath.FromSlash(it.RelPath)))
	if _, err := os.Stat(filepath.Join(albumDir, AlbumSidecarName)); err != nil {
		t.Fatalf("album sidecar missing: %v", err)
	}
	if err := f.svc.Store().DeleteItem(f.ctx(), it.ContentID); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := f.svc.Resolve(f.ctx(), Key{ContentID: it.ContentID}); err != nil || ok {
		t.Fatalf("resolve after row loss: ok=%v err=%v", ok, err)
	}
	report, err := f.svc.ScanRoot(f.ctx(), false)
	if err != nil {
		t.Fatal(err)
	}
	if report.Reattached == 0 {
		t.Fatalf("sidecar recovery not reported: %+v", report)
	}
	got, abs, ok, err := f.svc.Resolve(f.ctx(), Key{ContentID: it.ContentID})
	if err != nil || !ok {
		t.Fatalf("resolve after sidecar recovery: ok=%v err=%v", ok, err)
	}
	if got.Title != "Recovered" || got.Album != "Car" || got.Year != 2001 {
		t.Fatalf("recovered metadata = %+v", got)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatal(err)
	}
	pins, _, err := f.svc.ListPins(f.ctx(), "", "", 10)
	if err != nil || len(pins) != 1 {
		t.Fatalf("pins after recovery = %+v err=%v", pins, err)
	}
}

func TestM19LibraryRootGuards(t *testing.T) {
	base := t.TempDir()
	pool := filepath.Join(base, "pool")
	if err := os.MkdirAll(pool, 0o750); err != nil {
		t.Fatal(err)
	}
	db, err := storage.Open(context.Background(), filepath.Join(base, "db", "p.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	store, _ := NewStore(db)
	if _, err := New(filepath.Join(pool, "library"), store, Options{
		StoreUUID: "guard-store", ProtectedPaths: []string{pool},
	}); !errors.Is(err, ErrRootInvalid) {
		t.Fatalf("root inside pool error = %v, want ErrRootInvalid", err)
	}

	unmarked := filepath.Join(base, "unmarked")
	if err := os.MkdirAll(unmarked, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unmarked, "existing.flac"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := New(unmarked, store, Options{StoreUUID: "guard-store"}); !errors.Is(err, ErrRootUnowned) {
		t.Fatalf("unmarked non-empty root error = %v, want ErrRootUnowned", err)
	}
	if state := MarkerState(unmarked, "guard-store"); state != "missing" {
		t.Fatalf("marker state = %q, want missing", state)
	}
}

func TestM19ScanDryRunDoesNotMutate(t *testing.T) {
	f := newLibFixture(t)
	it := f.promote("dry.flac", []byte("dry bytes"), TrackMeta{Artist: "A", Album: "B", Title: "Dry", TrackNo: 1}, Source{RelPath: "dry.flac"})
	abs, _ := f.svc.AbsPath(it)
	outside := filepath.Join(t.TempDir(), "outside.flac")
	if err := os.Rename(abs, outside); err != nil {
		t.Fatal(err)
	}
	report, err := f.svc.ScanRoot(f.ctx(), true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Missing != 1 {
		t.Fatalf("dry-run missing = %d, want 1", report.Missing)
	}
	got, err := f.svc.Store().GetItemByContentID(f.ctx(), it.ContentID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StatePresent {
		t.Fatalf("dry-run mutated state to %q", got.State)
	}
}

func TestM19RefDriftRepairLeases(t *testing.T) {
	f := newLibFixture(t)
	it := f.promote("lease.flac", []byte("lease bytes"), TrackMeta{Title: "Lease"}, Source{RelPath: "lease.flac"})
	abs, err := f.svc.AbsPath(it)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.SQL().Exec(
		`INSERT INTO groups (group_id, name, tier, key_epoch, created_at) VALUES ('g1', 'g1', 3, 1, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.SQL().Exec(
		`INSERT INTO storage_leases (lease_id, group_id, info_hash_v2, pieces_root, lease_type, size_bytes,
		    local_disk_path, created_at, expires_at, last_served_at, channel_id, serve_count, mode, content_id)
		 VALUES ('lease-m19', 'g1', ?, ?, 1, ?, ?, 1, 0, 1, '', 0, 'reference', ?)`,
		[]byte("01234567890123456789012345678901"), make([]byte, 32), it.SizeBytes, abs, it.ContentID); err != nil {
		t.Fatal(err)
	}
	rep, err := f.svc.VerifyRefs(f.ctx(), false)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Drift != 1 {
		t.Fatalf("lease drift = %d, want 1 (%+v)", rep.Drift, rep)
	}
	rep, err = f.svc.VerifyRefs(f.ctx(), true)
	if err != nil || rep.Repaired != 1 {
		t.Fatalf("lease repair = %+v err=%v", rep, err)
	}
	rep, err = f.svc.VerifyRefs(f.ctx(), false)
	if err != nil || rep.Drift != 0 {
		t.Fatalf("lease drift after repair = %+v err=%v", rep, err)
	}

	// An orphan lease ref (no lease row) is also drift and is removed on repair.
	if err := f.svc.Store().AddRef(f.ctx(), it.ContentID, "lease", "ghost-lease", 1); err != nil {
		t.Fatal(err)
	}
	rep, err = f.svc.VerifyRefs(f.ctx(), true)
	if err != nil || rep.Drift != 1 || rep.Repaired != 1 {
		t.Fatalf("orphan lease ref repair = %+v err=%v", rep, err)
	}
}
