package contract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent/merkle"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// countM19RegularFiles counts regular files under root, ignoring the daemon ownership marker.
func countM19RegularFiles(t *testing.T, root string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		if filepath.Base(path) == storage.StorageMarkerName {
			return nil
		}
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("walk %q: %v", root, err)
	}
	return count
}

// m19Fixture is a contract engine wired to a real SQLite repository and a real unified library.
type m19Fixture struct {
	repo     *storage.Repository
	lib      *library.Service
	libStore *library.Store
	eng      *Engine
	groupID  string
	libRoot  string
	now      time.Time
}

// newM19Fixture builds an Engine with a library and no swarm (the Data Plane is not needed to
// exercise lease bookkeeping).
func newM19Fixture(t *testing.T) *m19Fixture {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	tmp := t.TempDir()

	db, err := storage.Open(ctx, filepath.Join(tmp, "m19.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	repo := storage.NewRepository(db)

	identity, err := ppcrypto.GenerateIdentity("m19-node", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	_ = repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID: identity.UserID(), UserPubKey: identity.UserPublicKey(),
		FirstSeenAt: now.Unix(), LastSeenAt: now.Unix(),
	})

	groupID := "grp-m19-" + t.Name()
	groupSecret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}
	if err := repo.CreateGroup(ctx, storage.GroupRecord{
		GroupID:           groupID,
		Name:              "M19 Reference Group",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:          1,
		GroupSecret:       groupSecret,
		LocalPoolCapBytes: 1 << 20,
		CreatedAt:         now.Unix(),
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	libRoot := filepath.Join(tmp, "library")
	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library.NewStore: %v", err)
	}
	lib, err := library.New(libRoot, libStore, library.Options{StoreUUID: "store-m19", Clock: clock})
	if err != nil {
		t.Fatalf("library.New: %v", err)
	}

	eng, err := NewEngine(nil, identity, repo, nil, nil, EngineConfig{
		GroupPoolDir: filepath.Join(tmp, "group_pool"),
		Library:      lib,
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	t.Cleanup(eng.Close)

	return &m19Fixture{repo: repo, lib: lib, libStore: libStore, eng: eng, groupID: groupID, libRoot: libRoot, now: now}
}

// promoteTrack stages real bytes, promotes them into the library, and returns the canonical
// library coordinates for the new item.
func (f *m19Fixture) promoteTrack(t *testing.T, name string, seed string) (piecesRoot []byte, item *library.Item) {
	t.Helper()
	ctx := context.Background()
	stage, err := f.lib.StageReserve(ctx, library.StageHint{TransferID: "m19-transfer"})
	if err != nil {
		t.Fatalf("StageReserve: %v", err)
	}
	stagedPath := filepath.Join(stage.Dir, name)
	content := bytes.Repeat([]byte(seed), 64)
	if len(content) >= 4 {
		copy(content[:4], "fLaC")
	}
	if err := os.WriteFile(stagedPath, content, 0o640); err != nil {
		t.Fatalf("write staged file: %v", err)
	}
	h := merkle.NewHash()
	_, _ = h.Write(content)
	rootBytes := h.Sum(nil)
	root := append([]byte(nil), rootBytes...)
	item, err = f.lib.Promote(ctx, stage.TransferID, library.TrackMeta{
		Artist: "Artist", Title: name, MIME: "audio/flac",
	}, library.Source{
		Kind: library.OriginTorrent, RelPath: name, PiecesRoot: root,
	})
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	return root, item
}

func TestM19ReferenceLeaseSeedsLibraryPath(t *testing.T) {
	ctx := context.Background()
	f := newM19Fixture(t)

	piecesRoot, item := f.promoteTrack(t, "track.flac", "M19-REFERENCE-CONTENT")
	absPath, contentID, ok, err := f.lib.ResolveByPiecesRoot(ctx, piecesRoot)
	if err != nil || !ok {
		t.Fatalf("ResolveByPiecesRoot = (%q, %q, %v, %v), want a present item", absPath, contentID, ok, err)
	}
	if contentID != item.ContentID {
		t.Fatalf("resolved content_id = %q, want %q", contentID, item.ContentID)
	}
	if got := countM19RegularFiles(t, f.libRoot); got != 1 {
		t.Fatalf("library holds %d physical files before seeding, want exactly 1", got)
	}

	infoHash := sha256.Sum256([]byte("m19-reference-infohash"))
	manifest := &pbv1.ContentManifest{
		InfoHashV2:     infoHash[:],
		TotalSizeBytes: uint64(item.SizeBytes),
		Files: []*pbv1.FileEntry{{
			RelativePath: item.RelPath,
			SizeBytes:    uint64(item.SizeBytes),
			PiecesRoot:   piecesRoot,
		}},
	}
	if !f.eng.manifestFullyInLibrary(ctx, manifest) {
		t.Fatal("manifestFullyInLibrary = false, want true for a fully-held manifest")
	}

	destDir := filepath.Join(t.TempDir(), "group_pool", "proactive", f.groupID, hex.EncodeToString(infoHash[:]))
	expiresAt := f.now.Add(time.Hour).Unix()
	if err := f.eng.recordManifestLeases(
		ctx, f.groupID, manifest,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		storage.LeaseTypeProactivePool, "channel-m19",
		destDir, f.now.Unix(), expiresAt,
	); err != nil {
		t.Fatalf("recordManifestLeases(reference): %v", err)
	}

	leases, err := f.repo.GetStorageLeasesByPiecesRoot(ctx, f.groupID, piecesRoot)
	if err != nil {
		t.Fatalf("GetStorageLeasesByPiecesRoot: %v", err)
	}
	if len(leases) != 1 {
		t.Fatalf("reference lease count = %d, want exactly 1", len(leases))
	}
	lease := leases[0]
	if lease.Mode != storage.LeaseModeReference {
		t.Fatalf("lease mode = %q, want %q", lease.Mode, storage.LeaseModeReference)
	}
	if lease.ContentID != contentID {
		t.Fatalf("lease content_id = %q, want %q", lease.ContentID, contentID)
	}
	if lease.LocalDiskPath != absPath {
		t.Fatalf("lease local_disk_path = %q, want canonical library path %q", lease.LocalDiskPath, absPath)
	}
	if lease.SizeBytes != uint64(item.SizeBytes) {
		t.Fatalf("lease size = %d, want %d", lease.SizeBytes, item.SizeBytes)
	}
	if lease.ChannelID != "channel-m19" || lease.ExpiresAt != expiresAt {
		t.Fatalf("lease channel/expiry = %q/%d, want channel-m19/%d", lease.ChannelID, lease.ExpiresAt, expiresAt)
	}
	if lease.LeaseID == "" {
		t.Fatal("reference lease id is empty")
	}

	// The lease must hold a library reference so library sweeps cannot delete the seeded file.
	refs, err := f.libStore.ListRefs(ctx, contentID)
	if err != nil {
		t.Fatalf("ListRefs: %v", err)
	}
	wantRef := "lease/" + lease.LeaseID
	foundRef := false
	for _, ref := range refs {
		if ref == wantRef {
			foundRef = true
			break
		}
	}
	if !foundRef {
		t.Fatalf("library refs = %v, want %q", refs, wantRef)
	}

	// The library must still hold exactly one physical copy of the content.
	if got := countM19RegularFiles(t, f.libRoot); got != 1 {
		t.Fatalf("library holds %d physical files, want exactly 1", got)
	}
	if _, serr := os.Stat(absPath); serr != nil {
		t.Fatalf("canonical library file %q is missing: %v", absPath, serr)
	}

	// A manifest whose files are not held by the library must stay copy-mode.
	copyRoot := sha256.Sum256([]byte("m19-copy-only-file"))
	copyHash := sha256.Sum256([]byte("m19-copy-infohash"))
	copyManifest := &pbv1.ContentManifest{
		InfoHashV2:     copyHash[:],
		TotalSizeBytes: 1234,
		Files: []*pbv1.FileEntry{{
			RelativePath: "other.flac",
			SizeBytes:    1234,
			PiecesRoot:   copyRoot[:],
		}},
	}
	if f.eng.manifestFullyInLibrary(ctx, copyManifest) {
		t.Fatal("manifestFullyInLibrary = true for content absent from the library, want false")
	}
	copyDestDir := filepath.Join(t.TempDir(), "group_pool", "proactive", f.groupID, hex.EncodeToString(copyHash[:]))
	if err := f.eng.recordManifestLeases(
		ctx, f.groupID, copyManifest,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		storage.LeaseTypeProactivePool, "",
		copyDestDir, f.now.Unix(), 0,
	); err != nil {
		t.Fatalf("recordManifestLeases(copy): %v", err)
	}
	copyLeases, err := f.repo.GetStorageLeasesByPiecesRoot(ctx, f.groupID, copyRoot[:])
	if err != nil {
		t.Fatalf("GetStorageLeasesByPiecesRoot(copy): %v", err)
	}
	if len(copyLeases) != 1 {
		t.Fatalf("copy lease count = %d, want exactly 1", len(copyLeases))
	}
	wantCopyPath := filepath.Clean(filepath.Join(copyDestDir, "other.flac"))
	if copyLeases[0].Mode != storage.LeaseModeCopy {
		t.Fatalf("copy lease mode = %q, want %q", copyLeases[0].Mode, storage.LeaseModeCopy)
	}
	if copyLeases[0].ContentID != "" {
		t.Fatalf("copy lease content_id = %q, want empty", copyLeases[0].ContentID)
	}
	if copyLeases[0].LocalDiskPath != wantCopyPath {
		t.Fatalf("copy lease local_disk_path = %q, want %q", copyLeases[0].LocalDiskPath, wantCopyPath)
	}
	// Copy-mode lease recording must not materialize any library bytes.
	if got := countM19RegularFiles(t, f.libRoot); got != 1 {
		t.Fatalf("library holds %d physical files after copy-mode recording, want exactly 1", got)
	}

	// Guard rails: no files, a file without pieces_root, and a nil library all force copy mode.
	if f.eng.manifestFullyInLibrary(ctx, &pbv1.ContentManifest{InfoHashV2: copyHash[:]}) {
		t.Fatal("manifestFullyInLibrary = true for a manifest with no files, want false")
	}
	missingRoot := &pbv1.ContentManifest{
		InfoHashV2: copyHash[:],
		Files:      []*pbv1.FileEntry{{RelativePath: "no-root.flac", SizeBytes: 10}},
	}
	if f.eng.manifestFullyInLibrary(ctx, missingRoot) {
		t.Fatal("manifestFullyInLibrary = true for a file without pieces_root, want false")
	}
	engNoLib := &Engine{repo: f.repo}
	if engNoLib.manifestFullyInLibrary(ctx, manifest) {
		t.Fatal("manifestFullyInLibrary = true with a nil library, want false")
	}
}

func TestM19ReferenceLeaseQuotaAndEviction(t *testing.T) {
	ctx := context.Background()
	f := newM19Fixture(t)

	piecesRoot, item := f.promoteTrack(t, "track.flac", "M19-EVICTION-CONTENT")
	absPath, contentID, ok, err := f.lib.ResolveByPiecesRoot(ctx, piecesRoot)
	if err != nil || !ok {
		t.Fatalf("ResolveByPiecesRoot = (%q, %q, %v, %v), want a present item", absPath, contentID, ok, err)
	}

	infoHash := sha256.Sum256([]byte("m19-eviction-infohash"))
	manifest := &pbv1.ContentManifest{
		InfoHashV2:     infoHash[:],
		TotalSizeBytes: uint64(item.SizeBytes),
		Files: []*pbv1.FileEntry{{
			RelativePath: item.RelPath,
			SizeBytes:    uint64(item.SizeBytes),
			PiecesRoot:   piecesRoot,
		}},
	}
	if err := f.eng.recordManifestLeases(
		ctx, f.groupID, manifest,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		storage.LeaseTypeProactivePool, "",
		filepath.Join(t.TempDir(), "group_pool", "proactive"), f.now.Unix(), 0,
	); err != nil {
		t.Fatalf("recordManifestLeases: %v", err)
	}
	leases, err := f.repo.GetStorageLeasesByPiecesRoot(ctx, f.groupID, piecesRoot)
	if err != nil || len(leases) != 1 {
		t.Fatalf("GetStorageLeasesByPiecesRoot = %+v err=%v, want one reference lease", leases, err)
	}
	lease := leases[0]

	// Reference bytes never contribute to the group's used pool bytes.
	if used, serr := f.repo.SumGroupPoolBytes(ctx, f.groupID); serr != nil || used != 0 {
		t.Fatalf("SumGroupPoolBytes = %d err=%v, want 0 for a reference-only lease", used, serr)
	}

	// Even with a pool cap below the referenced size, budget enforcement must leave the
	// reference lease (and its library file) untouched.
	if err := f.repo.UpdateGroupPoolCap(ctx, f.groupID, 1); err != nil {
		t.Fatalf("UpdateGroupPoolCap: %v", err)
	}
	if reclaimed, qerr := f.eng.EnforcePoolQuotas(ctx, f.groupID); qerr != nil || reclaimed != 0 {
		t.Fatalf("EnforcePoolQuotas = (%d, %v), want (0, nil)", reclaimed, qerr)
	}
	if _, serr := f.repo.GetStorageLease(ctx, lease.LeaseID); serr != nil {
		t.Fatalf("quota enforcement evicted the reference lease: %v", serr)
	}
	if _, serr := os.Stat(absPath); serr != nil {
		t.Fatalf("quota enforcement touched the library file %q: %v", absPath, serr)
	}

	// Explicit eviction releases only the lease row and the library reference, never the file.
	if err := f.eng.evictPoolUnit(ctx, f.groupID, infoHash[:], []storage.StorageLeaseRecord{lease}); err != nil {
		t.Fatalf("evictPoolUnit: %v", err)
	}
	if _, serr := f.repo.GetStorageLease(ctx, lease.LeaseID); !errors.Is(serr, storage.ErrNotFound) {
		t.Fatalf("lease row after eviction err = %v, want ErrNotFound", serr)
	}
	if _, serr := os.Stat(absPath); serr != nil {
		t.Fatalf("eviction deleted the library file %q: %v", absPath, serr)
	}
	refs, err := f.libStore.ListRefs(ctx, contentID)
	if err != nil {
		t.Fatalf("ListRefs: %v", err)
	}
	for _, ref := range refs {
		if ref == "lease/"+lease.LeaseID {
			t.Fatalf("library ref %q survived eviction", ref)
		}
	}
	if got := countM19RegularFiles(t, f.libRoot); got != 1 {
		t.Fatalf("library holds %d physical files after eviction, want exactly 1", got)
	}
}
