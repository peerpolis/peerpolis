package api_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/merkle"
	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// m19APIFixture wires a throwaway SQLite database, a real library.Service rooted in a
// temp directory, and a bare GRPCServer whose handlers are exercised directly.
type m19APIFixture struct {
	t      *testing.T
	paths  config.Paths
	db     *storage.DB
	repo   *storage.Repository
	svc    *library.Service
	server *api.GRPCServer
}

func newM19APIFixture(t *testing.T) *m19APIFixture {
	t.Helper()
	ctx := context.Background()
	baseDir := t.TempDir()
	paths, err := config.ResolvePaths(baseDir)
	if err != nil {
		t.Fatalf("resolve paths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("ensure dirs: %v", err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	repo := storage.NewRepository(db)
	store, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("new library store: %v", err)
	}
	svc, err := library.New(paths.LibraryDir, store, library.Options{
		StoreUUID:      "m19-test-store",
		UserID:         "user-m19",
		ProtectedPaths: []string{paths.GroupPoolDir, paths.StreamCacheDir, paths.ManifestsDir},
		PoolDir:        paths.GroupPoolDir,
		Clock:          time.Now,
	})
	if err != nil {
		t.Fatalf("new library service: %v", err)
	}
	server := &api.GRPCServer{}
	server.AttachLibrary(svc, paths.ConfigPath)
	server.AttachDataPlane(repo, nil, nil)
	return &m19APIFixture{t: t, paths: paths, db: db, repo: repo, svc: svc, server: server}
}

func (f *m19APIFixture) ctx() context.Context { return context.Background() }

func apiTestAudioData(name string, data []byte) []byte {
	cp := append([]byte(nil), data...)
	if strings.EqualFold(filepath.Ext(name), ".flac") && len(cp) >= 4 && !bytes.HasPrefix(cp, []byte("fLaC")) {
		copy(cp[:4], "fLaC")
	}
	return cp
}

func apiTestPiecesRoot(data []byte) []byte {
	h := merkle.NewHash()
	_, _ = h.Write(data)
	return append([]byte(nil), h.Sum(nil)...)
}

// promote writes one file into a staging transfer and promotes it into the library.
func (f *m19APIFixture) promote(data []byte, meta library.TrackMeta, src library.Source) *library.Item {
	f.t.Helper()
	data = apiTestAudioData(filepath.Base(src.RelPath), data)
	stage, err := f.svc.StageReserve(f.ctx(), library.StageHint{
		Name:      filepath.Base(src.RelPath),
		SizeBytes: int64(len(data)),
	})
	if err != nil {
		f.t.Fatalf("stage reserve: %v", err)
	}
	stagedPath := filepath.Join(stage.Dir, filepath.Base(src.RelPath))
	if err := os.WriteFile(stagedPath, data, 0o640); err != nil {
		f.t.Fatalf("write staged file: %v", err)
	}
	item, err := f.svc.Promote(f.ctx(), stage.TransferID, meta, src)
	if err != nil {
		f.t.Fatalf("promote: %v", err)
	}
	return item
}

// publishManifest stores one MANIFEST_PUBLISH group event so catalog lookups resolve.
func (f *m19APIFixture) publishManifest(groupID string, manifest *pbv1.ContentManifest) {
	f.t.Helper()
	if err := f.repo.CreateGroup(f.ctx(), storage.GroupRecord{
		GroupID:           groupID,
		Name:              "M19 API Group",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:          1,
		GroupSecret:       bytes.Repeat([]byte{0x33}, 32),
		LocalPoolCapBytes: 0,
		CreatedAt:         100,
	}); err != nil {
		f.t.Fatalf("create group: %v", err)
	}
	payload, err := proto.Marshal(manifest)
	if err != nil {
		f.t.Fatalf("marshal manifest: %v", err)
	}
	ev := &pbv1.GroupEvent{
		EventId:   "evt-" + groupID,
		GroupId:   groupID,
		KeyEpoch:  1,
		Timestamp: 100,
		EventType: "MANIFEST_PUBLISH",
		Payload:   payload,
	}
	if _, err := f.repo.InsertGroupEvent(f.ctx(), ev, "user-m19"); err != nil {
		f.t.Fatalf("insert manifest event: %v", err)
	}
}

func requireCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected %v error, got nil", want)
	}
	if got := status.Code(err); got != want {
		t.Fatalf("error code = %v (%v), want %v", got, err, want)
	}
}

func TestM19LibraryHandlersUnavailableWithoutService(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := &api.GRPCServer{}

	_, err := srv.GetLibraryConfig(ctx, &pbv1.GetLibraryConfigRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.GetLibraryStats(ctx, &pbv1.GetLibraryStatsRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.UnpinLibraryItems(ctx, &pbv1.UnpinLibraryItemsRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.ScanLibraryRoot(ctx, &pbv1.ScanLibraryRootRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.ImportLibraryLegacy(ctx, &pbv1.ImportLibraryLegacyRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.ConsolidateLibrary(ctx, &pbv1.ConsolidateLibraryRequest{})
	requireCode(t, err, codes.Unavailable)
	_, err = srv.VerifyLibraryRefs(ctx, &pbv1.VerifyLibraryRefsRequest{})
	requireCode(t, err, codes.Unavailable)
}

func TestM19LibraryResolvePinUnpinListAndStats(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newM19APIFixture(t)

	data := []byte("m19 unified library content")
	item := f.promote(data,
		library.TrackMeta{Artist: "Artist", AlbumArtist: "Artist", Album: "Album", Title: "Song", TrackNo: 1, Year: 2021},
		library.Source{Kind: library.OriginTorrent, TorrentName: "Album", RelPath: "song.flac"})

	resolved, err := f.server.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{
		Key: &pbv1.LibraryKey{ContentId: item.ContentID},
	})
	if err != nil {
		t.Fatalf("resolve by content id: %v", err)
	}
	if !resolved.GetFound() || resolved.GetItem().GetContentId() != item.ContentID {
		t.Fatalf("resolve by content id = found=%t item=%+v", resolved.GetFound(), resolved.GetItem())
	}
	if resolved.GetAbsPath() == "" {
		t.Fatal("resolve by content id returned an empty abs path")
	}
	if _, statErr := os.Stat(resolved.GetAbsPath()); statErr != nil {
		t.Fatalf("resolved abs path does not exist: %v", statErr)
	}

	pinned, err := f.server.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{
		Keys:      []*pbv1.LibraryKey{{ContentId: item.ContentID}},
		PinKind:   "deliberate",
		ScopeType: "test",
		ScopeId:   "scope-1",
	})
	if err != nil {
		t.Fatalf("pin existing: %v", err)
	}
	if len(pinned.GetResults()) != 1 || !pinned.GetResults()[0].GetOk() {
		t.Fatalf("pin existing results = %+v", pinned.GetResults())
	}
	pin := pinned.GetResults()[0]
	if pin.GetPinId() == "" || pin.GetAction() != "existing" {
		t.Fatalf("pin existing result = %+v", pin)
	}
	if pin.GetItem() == nil || pin.GetItem().GetContentId() != item.ContentID {
		t.Fatalf("pin existing item = %+v", pin.GetItem())
	}

	listed, err := f.server.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{})
	if err != nil {
		t.Fatalf("list pins: %v", err)
	}
	if len(listed.GetPins()) != 1 {
		t.Fatalf("list pins count = %d, want 1", len(listed.GetPins()))
	}
	if listed.GetPins()[0].GetItem().GetShared() {
		t.Fatal("pin should not be shared with a single reference")
	}
	if err := f.svc.AddRef(ctx, item.ContentID, "lease", "lease-1"); err != nil {
		t.Fatalf("add lease ref: %v", err)
	}
	listed, err = f.server.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{})
	if err != nil {
		t.Fatalf("list pins after lease: %v", err)
	}
	if !listed.GetPins()[0].GetItem().GetShared() {
		t.Fatal("pin item should be shared once a second reference exists")
	}

	stats, err := f.server.GetLibraryStats(ctx, &pbv1.GetLibraryStatsRequest{})
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	if stats.GetItems() != 1 || stats.GetBytes() != uint64(len(data)) {
		t.Fatalf("stats = items %d bytes %d, want 1/%d", stats.GetItems(), stats.GetBytes(), len(data))
	}
	if stats.GetPinsDeliberate() != 1 {
		t.Fatalf("stats deliberate pins = %d, want 1", stats.GetPinsDeliberate())
	}
	if stats.GetLibraryDir() != f.paths.LibraryDir {
		t.Fatalf("stats library dir = %q, want %q", stats.GetLibraryDir(), f.paths.LibraryDir)
	}

	scan, err := f.server.ScanLibraryRoot(ctx, &pbv1.ScanLibraryRootRequest{DryRun: true})
	if err != nil {
		t.Fatalf("scan library: %v", err)
	}
	if scan.GetScanned() == 0 || scan.GetMissing() != 0 {
		t.Fatalf("scan report = %+v", scan)
	}

	unpinned, err := f.server.UnpinLibraryItems(ctx, &pbv1.UnpinLibraryItemsRequest{PinIds: []string{pin.GetPinId()}})
	if err != nil {
		t.Fatalf("unpin: %v", err)
	}
	if unpinned.GetRemoved() != 1 || unpinned.GetRemainingPins() != 0 {
		t.Fatalf("unpin response = %+v", unpinned)
	}
}

func TestM19LibraryListPinsKindAndCursor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newM19APIFixture(t)

	itemA := f.promote([]byte("content a"), library.TrackMeta{Artist: "A", Album: "Album A", Title: "A"},
		library.Source{Kind: library.OriginTorrent, TorrentName: "Album A", RelPath: "a.flac"})
	itemB := f.promote([]byte("content b"), library.TrackMeta{Artist: "B", Album: "Album B", Title: "B"},
		library.Source{Kind: library.OriginTorrent, TorrentName: "Album B", RelPath: "b.flac"})

	for _, req := range []*pbv1.PinLibraryItemsRequest{
		{Keys: []*pbv1.LibraryKey{{ContentId: itemA.ContentID}}, PinKind: "deliberate", ScopeType: "album", ScopeId: "1"},
		{Keys: []*pbv1.LibraryKey{{ContentId: itemB.ContentID}}, PinKind: "deliberate", ScopeType: "album", ScopeId: "2"},
		{Keys: []*pbv1.LibraryKey{{ContentId: itemA.ContentID}}, PinKind: "auto_cache", ScopeType: "album", ScopeId: "3"},
	} {
		if _, err := f.server.PinLibraryItems(ctx, req); err != nil {
			t.Fatalf("pin %+v: %v", req, err)
		}
	}

	first, err := f.server.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{PinKind: "deliberate", Limit: 1})
	if err != nil {
		t.Fatalf("list deliberate page 1: %v", err)
	}
	if len(first.GetPins()) != 1 || first.GetNextCursor() == "" {
		t.Fatalf("page 1 = %d pins cursor %q", len(first.GetPins()), first.GetNextCursor())
	}
	second, err := f.server.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{
		PinKind: "deliberate",
		Limit:   1,
		Cursor:  first.GetNextCursor(),
	})
	if err != nil {
		t.Fatalf("list deliberate page 2: %v", err)
	}
	if len(second.GetPins()) != 1 || second.GetNextCursor() != "" {
		t.Fatalf("page 2 = %d pins cursor %q", len(second.GetPins()), second.GetNextCursor())
	}
	if second.GetPins()[0].GetPinId() == first.GetPins()[0].GetPinId() {
		t.Fatal("cursor pagination returned the same pin twice")
	}
	autoCache, err := f.server.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{PinKind: "auto_cache"})
	if err != nil {
		t.Fatalf("list auto_cache pins: %v", err)
	}
	if len(autoCache.GetPins()) != 1 || autoCache.GetPins()[0].GetPinKind() != "auto_cache" {
		t.Fatalf("auto_cache pins = %+v", autoCache.GetPins())
	}
	invalid, err := f.server.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{PinKind: "nonsense"})
	requireCode(t, err, codes.InvalidArgument)
	_ = invalid
}

func TestM19LibraryImportLegacy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newM19APIFixture(t)

	legacyDir := filepath.Join(t.TempDir(), "legacy")
	if err := os.MkdirAll(legacyDir, 0o750); err != nil {
		t.Fatalf("mkdir legacy dir: %v", err)
	}
	legacyPath := filepath.Join(legacyDir, "01 - Song.flac")
	if err := os.WriteFile(legacyPath, apiTestAudioData("01 - Song.flac", []byte("legacy offline bytes")), 0o640); err != nil {
		t.Fatalf("write legacy file: %v", err)
	}

	req := &pbv1.ImportLibraryLegacyRequest{Entries: []*pbv1.ImportLibraryLegacyEntry{{
		Path:        legacyPath,
		Artist:      "Legacy Artist",
		AlbumArtist: "Legacy Artist",
		Album:       "Legacy Album",
		Title:       "Song",
		TrackNo:     1,
		Year:        1999,
		ScopeType:   "legacy",
		ScopeId:     "offline",
		PinId:       "pin-client-idempotency-key",
	}}}
	imported, err := f.server.ImportLibraryLegacy(ctx, req)
	if err != nil {
		t.Fatalf("import legacy: %v", err)
	}
	if len(imported.GetResults()) != 1 {
		t.Fatalf("import results = %d, want 1", len(imported.GetResults()))
	}
	first := imported.GetResults()[0]
	if first.GetStatus() != "imported" || first.GetItem() == nil || first.GetAbsPath() == "" {
		t.Fatalf("import result = %+v", first)
	}
	if first.GetItem().GetOrigin() != string(library.OriginLegacyImport) {
		t.Fatalf("imported origin = %q, want legacy_import", first.GetItem().GetOrigin())
	}

	duplicated, err := f.server.ImportLibraryLegacy(ctx, req)
	if err != nil {
		t.Fatalf("import legacy replay: %v", err)
	}
	if dup := duplicated.GetResults()[0]; dup.GetStatus() != "duplicate" || dup.GetPinId() != first.GetPinId() {
		t.Fatalf("import replay result = %+v", dup)
	}
	if _, statErr := os.Stat(legacyPath); statErr != nil {
		t.Fatalf("legacy source file must never be moved: %v", statErr)
	}
}

func TestM19LibraryResolveAndPinByInfoHash(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newM19APIFixture(t)

	data := apiTestAudioData("track.flac", []byte("catalog backed content"))
	piecesRoot := apiTestPiecesRoot(data)
	item := f.promote(data,
		library.TrackMeta{Artist: "Artist", Album: "Album", Title: "Track"},
		library.Source{
			Kind:        library.OriginTorrent,
			TorrentName: "Album",
			RelPath:     "track.flac",
			PiecesRoot:  piecesRoot,
		})
	infoHash := bytes.Repeat([]byte{0x11}, 32)
	f.publishManifest("group-m19-hash", &pbv1.ContentManifest{
		ManifestId: "manifest-m19-hash",
		Title:      "Album",
		InfoHashV2: infoHash,
		Files: []*pbv1.FileEntry{{
			RelativePath: "track.flac",
			SizeBytes:    uint64(len(data)),
			PiecesRoot:   piecesRoot,
			MimeType:     "audio/flac",
		}},
		TotalSizeBytes: uint64(len(data)),
		CreatedAt:      100,
	})

	resolved, err := f.server.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{
		Key: &pbv1.LibraryKey{InfoHash: hex.EncodeToString(infoHash), FileIndex: 0},
	})
	if err != nil {
		t.Fatalf("resolve by info hash: %v", err)
	}
	if !resolved.GetFound() || resolved.GetItem().GetContentId() != item.ContentID {
		t.Fatalf("resolve by info hash = %+v", resolved)
	}

	pinned, err := f.server.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{
		Keys:    []*pbv1.LibraryKey{{InfoHash: hex.EncodeToString(infoHash), FileIndex: 0}},
		PinKind: "deliberate",
	})
	if err != nil {
		t.Fatalf("pin by info hash: %v", err)
	}
	if len(pinned.GetResults()) != 1 || !pinned.GetResults()[0].GetOk() || pinned.GetResults()[0].GetAction() != "existing" {
		t.Fatalf("pin by info hash results = %+v", pinned.GetResults())
	}

	// A v1 40-character info hash has no BEP 52 file root and must report NotFound.
	_, err = f.server.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{
		Key: &pbv1.LibraryKey{InfoHash: strings.Repeat("ab", 20), FileIndex: 0},
	})
	requireCode(t, err, codes.NotFound)
	// Malformed info hashes are argument errors.
	_, err = f.server.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{
		Key: &pbv1.LibraryKey{InfoHash: "not-hex", FileIndex: 0},
	})
	requireCode(t, err, codes.InvalidArgument)
	// Unknown but well-formed info hash is NotFound.
	_, err = f.server.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{
		Key: &pbv1.LibraryKey{InfoHash: hex.EncodeToString(bytes.Repeat([]byte{0x22}, 32)), FileIndex: 0},
	})
	requireCode(t, err, codes.NotFound)
	// file_index bounds are validated against the manifest.
	_, err = f.server.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{
		Key: &pbv1.LibraryKey{InfoHash: hex.EncodeToString(infoHash), FileIndex: 3},
	})
	requireCode(t, err, codes.InvalidArgument)

	// Pinning a catalog file that is not yet in the library needs the data plane.
	notIndexedRoot := bytes.Repeat([]byte{0x55}, 32)
	otherHash := bytes.Repeat([]byte{0x44}, 32)
	f.publishManifest("group-m19-download", &pbv1.ContentManifest{
		ManifestId: "manifest-m19-download",
		Title:      "Missing Album",
		InfoHashV2: otherHash,
		Files: []*pbv1.FileEntry{{
			RelativePath: "missing.flac",
			SizeBytes:    1024,
			PiecesRoot:   notIndexedRoot,
			MimeType:     "audio/flac",
		}},
		TotalSizeBytes: 1024,
		CreatedAt:      100,
	})
	_, err = f.server.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{
		Keys:    []*pbv1.LibraryKey{{InfoHash: hex.EncodeToString(otherHash), FileIndex: 0}},
		PinKind: "deliberate",
	})
	requireCode(t, err, codes.Unavailable)
}

func TestM19LibraryConfigGetAndSet(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newM19APIFixture(t)

	initial, err := f.server.GetLibraryConfig(ctx, &pbv1.GetLibraryConfigRequest{})
	if err != nil {
		t.Fatalf("get library config: %v", err)
	}
	if initial.GetLibraryDir() != f.paths.LibraryDir || initial.GetActiveLibraryDir() != f.paths.LibraryDir {
		t.Fatalf("initial config = %+v", initial)
	}
	if initial.GetRestartRequired() {
		t.Fatal("fresh config must not require a restart")
	}
	if initial.GetMarkerState() != "ok" {
		t.Fatalf("marker state = %q, want ok", initial.GetMarkerState())
	}

	_, err = f.server.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{LibraryDir: "relative/library", AcceptRelocation: true})
	requireCode(t, err, codes.InvalidArgument)
	_, err = f.server.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{LibraryDir: filepath.Join(t.TempDir(), "lib")})
	requireCode(t, err, codes.InvalidArgument)
	overlapping := filepath.Join(f.paths.GroupPoolDir, "library")
	_, err = f.server.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{LibraryDir: overlapping, AcceptRelocation: true})
	requireCode(t, err, codes.InvalidArgument)

	relocated := filepath.Join(t.TempDir(), "relocated-library")
	set, err := f.server.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		LibraryDir:       relocated,
		AcceptRelocation: true,
	})
	if err != nil {
		t.Fatalf("set library config: %v", err)
	}
	if !set.GetPersisted() || set.GetConfig().GetLibraryDir() != relocated {
		t.Fatalf("set response = %+v", set)
	}
	if !set.GetConfig().GetRestartRequired() || set.GetConfig().GetActiveLibraryDir() != f.paths.LibraryDir {
		t.Fatalf("set response must report the new root as pending: %+v", set.GetConfig())
	}
	if len(set.GetWarnings()) == 0 {
		t.Fatal("relocation should carry a restart warning")
	}
	ov, err := config.ReadStoragePathsFile(f.paths.ConfigPath)
	if err != nil {
		t.Fatalf("read patched config: %v", err)
	}
	if ov.LibraryDir != relocated {
		t.Fatalf("persisted library_dir = %q, want %q", ov.LibraryDir, relocated)
	}
	reloaded, err := f.server.GetLibraryConfig(ctx, &pbv1.GetLibraryConfigRequest{})
	if err != nil {
		t.Fatalf("get library config after set: %v", err)
	}
	if reloaded.GetLibraryDir() != relocated || !reloaded.GetRestartRequired() {
		t.Fatalf("reloaded config = %+v", reloaded)
	}
}

func TestM19LibraryConsolidateAndVerifyRefs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newM19APIFixture(t)

	item := f.promote([]byte("refs content"), library.TrackMeta{Artist: "A", Album: "Album", Title: "Track"},
		library.Source{Kind: library.OriginTorrent, TorrentName: "Album", RelPath: "track.flac"})
	if _, err := f.server.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{
		Keys:    []*pbv1.LibraryKey{{ContentId: item.ContentID}},
		PinKind: "deliberate",
	}); err != nil {
		t.Fatalf("pin: %v", err)
	}
	// Dropping the pin's reference row simulates drift that verify-refs repairs.
	refs, err := f.svc.Store().ListRefs(ctx, item.ContentID)
	if err != nil || len(refs) == 0 {
		t.Fatalf("list refs = %v (%v)", refs, err)
	}
	pinRefID := strings.TrimPrefix(refs[0], "pin/")
	if err := f.svc.RemoveRef(ctx, item.ContentID, "pin", pinRefID); err != nil {
		t.Fatalf("remove pin ref: %v", err)
	}
	verify, err := f.server.VerifyLibraryRefs(ctx, &pbv1.VerifyLibraryRefsRequest{Repair: true})
	if err != nil {
		t.Fatalf("verify refs: %v", err)
	}
	if verify.GetDrift() == 0 || verify.GetRepaired() == 0 {
		t.Fatalf("verify refs = %+v, want drift/repaired > 0", verify)
	}

	consolidate, err := f.server.ConsolidateLibrary(ctx, &pbv1.ConsolidateLibraryRequest{DryRun: true})
	if err != nil {
		t.Fatalf("consolidate: %v", err)
	}
	if consolidate.GetScanned() != 0 {
		t.Fatalf("consolidate scanned = %d, want 0", consolidate.GetScanned())
	}
}
