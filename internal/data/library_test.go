package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/indexer"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// fakeLibraryResolver implements LibraryResolver without touching a real library service.
type fakeLibraryResolver struct {
	root   string
	byRoot map[string]string // hex(pieces_root) -> canonical absolute library path
	err    error
}

func (f *fakeLibraryResolver) Root() string { return f.root }

func (f *fakeLibraryResolver) ResolveByPiecesRoot(_ context.Context, piecesRoot []byte) (string, string, bool, error) {
	if f.err != nil {
		return "", "", false, f.err
	}
	absPath, ok := f.byRoot[hex.EncodeToString(piecesRoot)]
	if !ok {
		return "", "", false, nil
	}
	return absPath, "sha256:" + hex.EncodeToString(piecesRoot), true, nil
}

func (f *fakeLibraryResolver) StageReserve(context.Context, StageHint) (Stage, error) {
	return Stage{}, errors.New("fake library resolver: StageReserve not implemented")
}

func (f *fakeLibraryResolver) Promote(context.Context, string, TrackMeta, Source) (*Item, error) {
	return nil, errors.New("fake library resolver: Promote not implemented")
}

// libraryTestPiecesRoots returns deterministic 32-byte file roots for plan tests.
func libraryTestPiecesRoots() [][]byte {
	return [][]byte{
		bytes.Repeat([]byte{0x11}, sha256.Size),
		bytes.Repeat([]byte{0x22}, sha256.Size),
		bytes.Repeat([]byte{0x33}, sha256.Size),
	}
}

func TestLibrarySeedPlanResolveModes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	roots := libraryTestPiecesRoots()
	manifest := &pbv1.ContentManifest{
		InfoHashV2:  bytes.Repeat([]byte{0xAB}, sha256.Size),
		Title:       "album",
		IsDirectory: true,
		Files: []*pbv1.FileEntry{
			{RelativePath: "disc/one.flac", SizeBytes: 1024, PiecesRoot: roots[0]},
			{RelativePath: "disc/two.flac", SizeBytes: 2048, PiecesRoot: roots[1]},
			{RelativePath: "disc/three.flac", SizeBytes: 3072, PiecesRoot: roots[2]},
		},
	}
	allHits := map[string]string{
		hex.EncodeToString(roots[0]): "/library/Music/Artist/Album/disc/one.flac",
		hex.EncodeToString(roots[1]): "/library/Music/Artist/Album/disc/two.flac",
		hex.EncodeToString(roots[2]): "/library/Music/Artist/Album/disc/three.flac",
	}

	tests := []struct {
		name         string
		manifest     *pbv1.ContentManifest
		resolver     LibraryResolver
		wantComplete bool
		wantFiles    int
		wantErr      bool
	}{
		{
			name:         "all files resolved",
			manifest:     manifest,
			resolver:     &fakeLibraryResolver{root: "/library", byRoot: allHits},
			wantComplete: true,
			wantFiles:    3,
		},
		{
			name:         "no files resolved",
			manifest:     manifest,
			resolver:     &fakeLibraryResolver{root: "/library", byRoot: map[string]string{}},
			wantComplete: false,
			wantFiles:    0,
		},
		{
			name:     "partial files resolved",
			manifest: manifest,
			resolver: &fakeLibraryResolver{root: "/library", byRoot: map[string]string{
				hex.EncodeToString(roots[1]): "/library/Music/Artist/Album/disc/two.flac",
			}},
			wantComplete: false,
			wantFiles:    1,
		},
		{
			name:         "nil resolver",
			manifest:     manifest,
			resolver:     nil,
			wantComplete: false,
			wantFiles:    0,
		},
		{
			name:         "nil manifest",
			manifest:     nil,
			resolver:     &fakeLibraryResolver{root: "/library", byRoot: allHits},
			wantComplete: false,
			wantFiles:    0,
		},
		{
			name:         "empty manifest",
			manifest:     &pbv1.ContentManifest{},
			resolver:     &fakeLibraryResolver{root: "/library", byRoot: allHits},
			wantComplete: false,
			wantFiles:    0,
		},
		{
			name: "manifest file without pieces root",
			manifest: &pbv1.ContentManifest{Files: []*pbv1.FileEntry{
				{RelativePath: "disc/empty.flac", SizeBytes: 0},
			}},
			resolver:     &fakeLibraryResolver{root: "/library", byRoot: allHits},
			wantComplete: false,
			wantFiles:    0,
		},
		{
			name:     "resolver error",
			manifest: manifest,
			resolver: &fakeLibraryResolver{
				root:   "/library",
				byRoot: allHits,
				err:    errors.New("store unavailable"),
			},
			wantComplete: false,
			wantFiles:    0,
			wantErr:      true,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			seed, err := librarySeedPlan(ctx, tc.manifest, tc.resolver)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("librarySeedPlan: %v", err)
			}
			if seed.Complete != tc.wantComplete {
				t.Fatalf("Complete = %v, want %v", seed.Complete, tc.wantComplete)
			}
			if len(seed.Files) != tc.wantFiles {
				t.Fatalf("len(Files) = %d, want %d", len(seed.Files), tc.wantFiles)
			}
			if tc.wantComplete {
				wantPath := allHits[hex.EncodeToString(roots[0])]
				if got := seed.Files["disc/one.flac"]; got != wantPath {
					t.Fatalf("mapped path = %q, want %q", got, wantPath)
				}
			}
		})
	}
}

func TestLibrarySeedPlanMixedResolveMarksIncomplete(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	roots := libraryTestPiecesRoots()
	manifest := &pbv1.ContentManifest{
		InfoHashV2: bytes.Repeat([]byte{0xCD}, sha256.Size),
		Files: []*pbv1.FileEntry{
			{RelativePath: "a.flac", PiecesRoot: roots[0]},
			{RelativePath: "b.flac", PiecesRoot: nil},
			{RelativePath: "c.flac", PiecesRoot: roots[2]},
		},
	}
	resolver := &fakeLibraryResolver{root: "/library", byRoot: map[string]string{
		hex.EncodeToString(roots[0]): "/library/a.flac",
		hex.EncodeToString(roots[2]): "/library/c.flac",
	}}
	seed, err := librarySeedPlan(ctx, manifest, resolver)
	if err != nil {
		t.Fatalf("librarySeedPlan: %v", err)
	}
	if seed.Complete {
		t.Fatal("plan reported complete while one manifest file has no pieces_root")
	}
	if len(seed.Files) != 2 {
		t.Fatalf("len(Files) = %d, want 2", len(seed.Files))
	}
}

func TestLibraryMappedStorageServesCanonicalLibraryFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	libRoot := t.TempDir()
	canonicalDir := filepath.Join(libRoot, "Music", "Artist", "Album")
	if err := os.MkdirAll(canonicalDir, 0o750); err != nil {
		t.Fatalf("mkdir canonical dir: %v", err)
	}
	canonical := filepath.Join(canonicalDir, "track.flac")
	payload := libraryTestPayload(48 * 1024)
	if err := os.WriteFile(canonical, payload, 0o600); err != nil {
		t.Fatalf("write canonical file: %v", err)
	}

	id := libraryTestIdentity(t)
	res, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       canonical,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath: %v", err)
	}
	manifest := res.Manifest
	if len(manifest.Files) != 1 {
		t.Fatalf("manifest files = %d, want 1", len(manifest.Files))
	}
	piecesRoot := manifest.Files[0].PiecesRoot
	resolver := &fakeLibraryResolver{
		root:   libRoot,
		byRoot: map[string]string{hex.EncodeToString(piecesRoot): canonical},
	}
	seed, err := librarySeedPlan(ctx, manifest, resolver)
	if err != nil {
		t.Fatalf("librarySeedPlan: %v", err)
	}
	if !seed.Complete {
		t.Fatal("plan did not resolve the canonical library file")
	}

	mapped := newLibraryMappedStorage(libRoot, seed.Files)
	defer func() { _ = mapped.Close() }()

	// The mapped storage exposes the canonical library path for the manifest file and
	// never derives a path under a pool lease directory.
	gotPath, err := mapped.filePath(manifest.Files[0].RelativePath)
	if err != nil {
		t.Fatalf("filePath: %v", err)
	}
	if gotPath != canonical {
		t.Fatalf("mapped file path = %q, want canonical %q", gotPath, canonical)
	}
	if _, err := mapped.filePath("not/in/the/plan.flac"); err == nil {
		t.Fatal("filePath accepted a path missing from the seed plan")
	}

	info, err := res.MetaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("UnmarshalInfo: %v", err)
	}
	ti, err := mapped.OpenTorrent(ctx, &info, res.MetaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("OpenTorrent: %v", err)
	}
	defer func() { _ = ti.Close() }()

	var served []byte
	for i := 0; i < info.NumPieces(); i++ {
		piece := info.Piece(i)
		buf := make([]byte, piece.Length())
		n, rerr := ti.Piece(piece).ReadAt(buf, 0)
		if rerr != nil {
			t.Fatalf("piece %d ReadAt: %v", i, rerr)
		}
		if int64(n) != piece.Length() {
			t.Fatalf("piece %d read %d bytes, want %d", i, n, piece.Length())
		}
		served = append(served, buf...)
	}
	if !bytes.Equal(served, payload) {
		t.Fatalf("served bytes differ from the canonical library file")
	}

	// The storage must stay read-only: library bytes are never rewritten by swarm traffic.
	if _, werr := ti.Piece(info.Piece(0)).WriteAt(make([]byte, 16*1024), 0); !errors.Is(werr, os.ErrPermission) {
		t.Fatalf("WriteAt error = %v, want os.ErrPermission", werr)
	}
}

func TestLibraryMappedStorageRejectsUnplannedFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	libRoot := t.TempDir()
	canonical := filepath.Join(libRoot, "only.flac")
	payload := libraryTestPayload(32 * 1024)
	if err := os.WriteFile(canonical, payload, 0o600); err != nil {
		t.Fatalf("write canonical file: %v", err)
	}
	id := libraryTestIdentity(t)
	res, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       canonical,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath: %v", err)
	}
	// A plan for a different pieces_root must not silently serve an unplanned path.
	mapped := newLibraryMappedStorage(libRoot, map[string]string{
		"other.flac": canonical,
	})
	defer func() { _ = mapped.Close() }()

	info, err := res.MetaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("UnmarshalInfo: %v", err)
	}
	if _, oerr := mapped.OpenTorrent(ctx, &info, res.MetaInfo.HashInfoBytes()); oerr == nil {
		t.Fatal("OpenTorrent accepted a torrent whose file is missing from the seed plan")
	}
}

func TestSwarmEngineSetLibraryResolver(t *testing.T) {
	engine := newLibraryTestEngine(t, nil, nil)
	if got := engine.libraryResolver(); got != nil {
		t.Fatalf("initial libraryResolver() = %v, want nil", got)
	}
	resolver := &fakeLibraryResolver{root: t.TempDir()}
	engine.SetLibraryResolver(resolver)
	if got := engine.libraryResolver(); got != resolver {
		t.Fatalf("libraryResolver() = %v, want the configured resolver", got)
	}
	engine.SetLibraryResolver(nil)
	if got := engine.libraryResolver(); got != nil {
		t.Fatalf("libraryResolver() after clear = %v, want nil", got)
	}
}

func TestEnsurePoolSwarmSeedsFromLibraryInPlace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	indexRes, payloads := libraryIndexedAlbum(t)
	libRoot := t.TempDir()
	hits := libraryMaterialize(t, libRoot, payloads)
	resolver := &fakeLibraryResolver{
		root:   libRoot,
		byRoot: libraryPiecesRootHits(indexRes.Manifest, hits),
	}
	dedup, err := NewDedupStore(filepath.Join(t.TempDir(), "group_pool"))
	if err != nil {
		t.Fatalf("NewDedupStore: %v", err)
	}
	defer func() { _ = dedup.Close() }()

	engine := newLibraryTestEngine(t, resolver, dedup)
	if err := engine.saveMetaInfoFile(indexRes.InfoHashV2, indexRes.MetaInfoBytes); err != nil {
		t.Fatalf("saveMetaInfoFile: %v", err)
	}

	poolDir := filepath.Join(t.TempDir(), "pool", "lease")
	handle, err := engine.EnsurePoolSwarm(ctx, libraryTestGroupID, indexRes.Manifest, poolDir)
	if err != nil {
		t.Fatalf("EnsurePoolSwarm: %v", err)
	}
	if handle == nil {
		t.Fatal("EnsurePoolSwarm returned a nil handle")
	}
	// In-place library seeding must not create the pool lease directory.
	if _, statErr := os.Stat(poolDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("pool lease dir stat error = %v, want os.ErrNotExist", statErr)
	}
	// It must not acquire pool dedup references: the library owns the single copy.
	if roots := dedup.ActiveRootHexes(); len(roots) != 0 {
		t.Fatalf("dedup store active roots = %v, want none", roots)
	}

	engine.mu.RLock()
	as := engine.swarms[swarmKey(libraryTestGroupID, indexRes.Manifest.InfoHashV2)]
	engine.mu.RUnlock()
	if as == nil {
		t.Fatal("pool swarm was not registered")
	}
	if !as.isMount {
		t.Fatal("library-backed pool swarm is not marked read-only")
	}
	mapped, ok := as.storage.(*libraryMappedStorage)
	if !ok {
		t.Fatalf("pool swarm storage = %T, want *libraryMappedStorage", as.storage)
	}
	for _, fe := range indexRes.Manifest.Files {
		want, have := hits[fe.RelativePath]
		if !have {
			t.Fatalf("test fixture missing hit for %q", fe.RelativePath)
		}
		got, ferr := mapped.filePath(fe.RelativePath)
		if ferr != nil {
			t.Fatalf("filePath(%q): %v", fe.RelativePath, ferr)
		}
		if got != want {
			t.Fatalf("filePath(%q) = %q, want canonical %q", fe.RelativePath, got, want)
		}
	}
	// Cached metainfo opens the storage synchronously; waiting for info proves the mapped
	// storage was accepted for the torrent.
	select {
	case <-as.torrent.GotInfo():
	case <-time.After(10 * time.Second):
		t.Fatal("torrent did not receive cached info")
	case <-ctx.Done():
		t.Fatal("context expired before torrent info arrived")
	}
}

func TestEnsurePoolSwarmFallsBackToCopyStorage(t *testing.T) {
	indexRes, payloads := libraryIndexedAlbum(t)

	partialHits := map[string]string{}
	for name, data := range payloads {
		if name != firstSorted(payloads) {
			continue
		}
		partialHits[name] = libraryMaterializeOne(t, t.TempDir(), name, data)
	}

	tests := []struct {
		name     string
		resolver LibraryResolver
	}{
		{name: "nil library resolver", resolver: nil},
		{
			name: "partially resolved library plan",
			resolver: &fakeLibraryResolver{
				root:   t.TempDir(),
				byRoot: libraryPiecesRootHits(indexRes.Manifest, partialHits),
			},
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			engine := newLibraryTestEngine(t, nil, nil)
			if tc.resolver != nil {
				engine.SetLibraryResolver(tc.resolver)
			}
			if err := engine.saveMetaInfoFile(indexRes.InfoHashV2, indexRes.MetaInfoBytes); err != nil {
				t.Fatalf("saveMetaInfoFile: %v", err)
			}
			poolDir := filepath.Join(t.TempDir(), "pool", "lease")
			if _, err := engine.EnsurePoolSwarm(ctx, libraryTestGroupID, indexRes.Manifest, poolDir); err != nil {
				t.Fatalf("EnsurePoolSwarm: %v", err)
			}
			// Pre-M19 behavior is preserved: the pool lease directory is created and the
			// swarm uses a copy storage rooted at it.
			info, err := os.Stat(poolDir)
			if err != nil {
				t.Fatalf("pool lease dir was not created: %v", err)
			}
			if !info.IsDir() {
				t.Fatalf("pool lease path %q is not a directory", poolDir)
			}
			engine.mu.RLock()
			as := engine.swarms[swarmKey(libraryTestGroupID, indexRes.Manifest.InfoHashV2)]
			engine.mu.RUnlock()
			if as == nil {
				t.Fatal("pool swarm was not registered")
			}
			if _, ok := as.storage.(*libraryMappedStorage); ok {
				t.Fatal("fallback path used library mapped storage")
			}
			if as.isMount {
				t.Fatal("copy fallback must not be marked read-only")
			}
		})
	}
}

const libraryTestGroupID = "grp-library"

func libraryTestIdentity(t *testing.T) *ppcrypto.Identity {
	t.Helper()
	id, err := ppcrypto.GenerateIdentity("m19-library-data", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	return id
}

func newLibraryTestEngine(t *testing.T, resolver LibraryResolver, dedup *DedupStore) *SwarmEngine {
	t.Helper()
	tmp := t.TempDir()
	id := libraryTestIdentity(t)
	auth, err := NewAuthTransport(nil, AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	secret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}
	cfg := SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(tmp, "manifests"),
		StreamCacheDir:       filepath.Join(tmp, "stream_cache"),
		Auth:                 auth,
		Groups:               libraryTestGroupProvider(secret),
		Library:              resolver,
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: false,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
	}
	if dedup != nil {
		cfg.DedupStore = dedup
	}
	engine, err := NewSwarmEngine(cfg)
	if err != nil {
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func libraryTestGroupProvider(secret []byte) *staticGroupProvider {
	return &staticGroupProvider{
		groups: map[string]*GroupContext{
			libraryTestGroupID: {
				GroupID:     libraryTestGroupID,
				Tier:        pbv1.GroupTier_GROUP_TIER_PRIVATE,
				GroupSecret: secret,
				Contract: &pbv1.GroupContract{
					AllowPublicSwarmBridge: false,
					DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
				},
			},
		},
	}
}

// libraryIndexedAlbum creates a two-file album directory and indexes it into a real BEP 52
// manifest and metainfo fixture. The returned payloads are keyed by manifest-relative path.
func libraryIndexedAlbum(t *testing.T) (*indexer.IndexResult, map[string][]byte) {
	t.Helper()
	albumDir := filepath.Join(t.TempDir(), "album")
	if err := os.MkdirAll(albumDir, 0o750); err != nil {
		t.Fatalf("mkdir album dir: %v", err)
	}
	payloads := map[string][]byte{
		"01.flac": libraryTestPayload(20 * 1024),
		"02.flac": libraryTestPayload(36 * 1024),
	}
	for name, data := range payloads {
		if err := os.WriteFile(filepath.Join(albumDir, name), data, 0o600); err != nil {
			t.Fatalf("write fixture %q: %v", name, err)
		}
	}
	res, err := indexer.IndexPath(context.Background(), libraryTestIdentity(t), indexer.IndexOptions{
		LocalPath:       albumDir,
		Title:           "album",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath: %v", err)
	}
	return res, payloads
}

// libraryMaterialize writes every fixture file to a canonical library path and returns the
// manifest-relative path -> absolute canonical path map.
func libraryMaterialize(t *testing.T, libRoot string, payloads map[string][]byte) map[string]string {
	t.Helper()
	hits := make(map[string]string, len(payloads))
	for name, data := range payloads {
		hits[name] = libraryMaterializeOne(t, libRoot, name, data)
	}
	return hits
}

func libraryMaterializeOne(t *testing.T, libRoot, relPath string, data []byte) string {
	t.Helper()
	absPath := filepath.Join(libRoot, "Music", "Artist", "Album", filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(absPath), 0o750); err != nil {
		t.Fatalf("mkdir canonical dir: %v", err)
	}
	if err := os.WriteFile(absPath, data, 0o600); err != nil {
		t.Fatalf("write canonical file: %v", err)
	}
	return absPath
}

func libraryPiecesRootHits(manifest *pbv1.ContentManifest, byRelPath map[string]string) map[string]string {
	hits := make(map[string]string, len(byRelPath))
	for _, fe := range manifest.Files {
		if absPath, ok := byRelPath[fe.RelativePath]; ok {
			hits[hex.EncodeToString(fe.PiecesRoot)] = absPath
		}
	}
	return hits
}

func firstSorted(payloads map[string][]byte) string {
	first := ""
	for name := range payloads {
		if first == "" || name < first {
			first = name
		}
	}
	return first
}

// libraryTestPayload returns deterministic non-trivial bytes for fixture files.
func libraryTestPayload(size int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i*31 + i/257 + 7) & 0xFF)
	}
	return out
}
