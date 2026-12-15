package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent/merkle"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// newPromotionTestLibrary builds a real unified library on a temp filesystem.
func newPromotionTestLibrary(t *testing.T) *library.Service {
	t.Helper()
	base := t.TempDir()
	db, err := storage.Open(context.Background(), filepath.Join(base, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open library db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	store, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library store: %v", err)
	}
	svc, err := library.New(filepath.Join(base, "library"), store, library.Options{
		StoreUUID:  "m191-test-store",
		Clock:      time.Now,
		StagingTTL: time.Hour,
		Logger:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("library new: %v", err)
	}
	return svc
}

func promotionTestPayload(payload []byte) []byte {
	cp := append([]byte(nil), payload...)
	if len(cp) >= 4 && !bytes.HasPrefix(cp, []byte("fLaC")) {
		copy(cp[:4], "fLaC")
	}
	return cp
}

func promotionTestPiecesRoot(payload []byte) []byte {
	h := merkle.NewHash()
	_, _ = h.Write(payload)
	return append([]byte(nil), h.Sum(nil)...)
}

// promotionStagingFile writes a verified-fill staging file under a stream_cache-like path.
func promotionStagingFile(t *testing.T, name string, payload []byte) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "stream_cache", "debrid", "abc123", "0")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, promotionTestPayload(payload), 0o640); err != nil {
		t.Fatalf("write staging: %v", err)
	}
	return path
}

func promotionCandidate(staging, infoHashHex string, payload []byte) FillPromotionCandidate {
	// Distinct payloads must have distinct pieces roots and infohashes, exactly like
	// real verified metainfo; otherwise library_items.pieces_root would collide.
	normalized := promotionTestPayload(payload)
	root := promotionTestPiecesRoot(normalized)
	hash := sha256.Sum256(append([]byte("m191-info-hash|"+infoHashHex), normalized...))
	return FillPromotionCandidate{
		TransferID:  "test-fill-" + infoHashHex,
		Origin:      library.OriginDebrid,
		StagingPath: staging,
		RelPath:     "01 - Test Track.flac",
		TorrentName: "Test Album",
		MIME:        "audio/flac",
		SizeBytes:   int64(len(payload)),
		PiecesRoot:  root,
		InfoHashV2:  hash[:],
		ReleaseKey:  infoHashHex,
	}
}

func countLibraryMediaFiles(t *testing.T, root string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		if library.IsInternalRel(rel) {
			return nil
		}
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("count library files: %v", err)
	}
	return count
}

func waitForPromotionItem(t *testing.T, ctx context.Context, svc *library.Service, piecesRoot []byte, timeout time.Duration) *library.Item {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		it, abs, ok, err := svc.Resolve(ctx, library.Key{PiecesRoot: piecesRoot})
		if err == nil && it != nil && ok && abs != "" {
			return it
		}
		if time.Now().After(deadline) {
			t.Fatalf("library item did not appear for pieces_root %x (item=%+v ok=%t err=%v)", piecesRoot, it, ok, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// testFillPromotionPolicy returns the production defaults with a test-friendly
// free-space floor so assertions never depend on the host filesystem's free bytes.
func testFillPromotionPolicy() FillPromotionPolicy {
	policy := DefaultFillPromotionPolicy()
	policy.MinFreeBytes = 1 << 20
	policy.MinFreePercent = 1
	return policy
}

func TestFillPromotionPolicyDefaults(t *testing.T) {
	t.Parallel()
	policy := FillPromotionPolicy{Enabled: true}.normalized()
	def := DefaultFillPromotionPolicy()
	if policy.MaxFileBytes != def.MaxFileBytes || policy.MaxReleaseBytes != def.MaxReleaseBytes {
		t.Fatalf("normalized caps = %+v, want %+v", policy, def)
	}
	if policy.MinFreeBytes != def.MinFreeBytes || policy.MinFreePercent != def.MinFreePercent {
		t.Fatalf("normalized free guard = %+v, want %+v", policy, def)
	}
	if policy.PinKind != library.PinAutoCache {
		t.Fatalf("pin kind = %q, want auto_cache", policy.PinKind)
	}
	if !policy.allowsOrigin(library.OriginDebrid) || !policy.allowsOrigin(library.OriginExternal) {
		t.Fatal("default origins must allow debrid and external")
	}
	if policy.allowsOrigin(library.OriginTorrent) {
		t.Fatal("default origins must not allow torrent")
	}
}

func TestFillPromotionPromotesAndNeverMovesStaging(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc := newPromotionTestLibrary(t)
	payload := []byte("fLaC\x00\x00\x00\x22verified-bytes")
	staging := promotionStagingFile(t, "data.bin", payload)
	cand := promotionCandidate(staging, "aabb", payload)
	svcPromotion := newFillPromotionService(ctx, testFillPromotionPolicy(), svc, slog.New(slog.DiscardHandler), time.Now)

	res := svcPromotion.promote(ctx, cand, false)
	if res.Status != "imported" {
		t.Fatalf("promote status = %q reason=%q, want imported", res.Status, res.Reason)
	}
	if res.ContentID == "" {
		t.Fatalf("promote result missing content id: %+v", res)
	}
	item, abs, ok, rerr := svc.Resolve(ctx, library.Key{ContentID: res.ContentID})
	if rerr != nil || !ok || item == nil {
		t.Fatalf("promoted item not resolvable: %v %v %v", item, ok, rerr)
	}
	if item.Origin != library.OriginDebrid {
		t.Fatalf("origin = %q, want debrid", item.Origin)
	}
	if abs != res.AbsPath {
		t.Fatalf("resolve path = %q, want %q", abs, res.AbsPath)
	}
	// The live staging file is untouched: the bridge link keeps the same inode.
	stAndCanonical := []string{staging, res.AbsPath}
	if !filesShareInode(t, staging, res.AbsPath) {
		t.Fatal("staging and canonical must share the same inode")
	}
	assertPromotionLinkCount(t, staging, 2)
	if countLibraryMediaFiles(t, svc.Root()) != 1 {
		t.Fatalf("library file count = %d, want 1", countLibraryMediaFiles(t, svc.Root()))
	}
	pins, _, err := svc.ListPins(ctx, library.PinAutoCache, "", 10)
	if err != nil || len(pins) != 1 {
		t.Fatalf("auto_cache pins = %d err=%v, want 1", len(pins), err)
	}
	if pins[0].ScopeType != "debrid" || pins[0].ScopeID != "aabb" {
		t.Fatalf("pin scope = %q/%q, want debrid/aabb", pins[0].ScopeType, pins[0].ScopeID)
	}

	// Re-promotion dedupes onto the same content and discards only its handoff link.
	res2 := svcPromotion.promote(ctx, cand, false)
	if res2.Status != "duplicate" {
		t.Fatalf("second promote status = %q, want duplicate", res2.Status)
	}
	if res2.ContentID != res.ContentID {
		t.Fatalf("duplicate content id = %q, want %q", res2.ContentID, res.ContentID)
	}
	if countLibraryMediaFiles(t, svc.Root()) != 1 {
		t.Fatal("duplicate promotion created a second library file")
	}
	if _, err := os.Stat(staging); err != nil {
		t.Fatalf("staging file removed by promotion: %v", err)
	}
	_ = stAndCanonical

	// Simulate transfer teardown removing the staging link: one file, one link remains.
	if err := os.Remove(staging); err != nil {
		t.Fatalf("remove staging: %v", err)
	}
	assertPromotionLinkCount(t, res.AbsPath, 1)
	abs, contentID, ok, err := svc.ResolveByPiecesRoot(ctx, cand.PiecesRoot)
	if err != nil || !ok || abs != res.AbsPath || contentID != res.ContentID {
		t.Fatalf("resolve after teardown = %q %q %v %v", abs, contentID, ok, err)
	}
}

func TestFillPromotionCapsAndDiskGuard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	build := func(t *testing.T) (*library.Service, *fillPromotionService) {
		svc := newPromotionTestLibrary(t)
		policy := testFillPromotionPolicy()
		policy.MaxFileBytes = 100
		policy.MaxReleaseBytes = 150
		policy.MaxTotalBytes = 512
		return svc, newFillPromotionService(ctx, policy, svc, slog.New(slog.DiscardHandler), time.Now)
	}

	t.Run("file cap", func(t *testing.T) {
		t.Parallel()
		_, promo := build(t)
		promo.policy.MaxFileBytes = 64
		staging := promotionStagingFile(t, "data.bin", bytes.Repeat([]byte{1}, 65))
		res := promo.promote(ctx, promotionCandidate(staging, "cap", bytes.Repeat([]byte{1}, 65)), false)
		if res.Status != "skipped" || res.Reason != "file_cap" {
			t.Fatalf("status/reason = %q/%q, want skipped/file_cap", res.Status, res.Reason)
		}
		if _, err := os.Stat(staging); err != nil {
			t.Fatalf("staging removed on policy skip: %v", err)
		}
	})

	t.Run("release cap", func(t *testing.T) {
		t.Parallel()
		_, promo := build(t)
		first := bytes.Repeat([]byte{2}, 80)
		staging1 := promotionStagingFile(t, "one.bin", first)
		if res := promo.promote(ctx, promotionCandidate(staging1, "release", first), false); !res.promoted() {
			t.Fatalf("first promote failed: %+v detail=%s", res, res.Detail)
		}
		second := bytes.Repeat([]byte{3}, 80)
		staging2 := promotionStagingFile(t, "two.bin", second)
		res := promo.promote(ctx, promotionCandidate(staging2, "release", second), false)
		if res.Status != "skipped" || res.Reason != "album_cap" {
			t.Fatalf("status/reason = %q/%q, want skipped/album_cap", res.Status, res.Reason)
		}
	})

	t.Run("disk guard", func(t *testing.T) {
		t.Parallel()
		_, promo := build(t)
		payload := bytes.Repeat([]byte{4}, 100)
		staging := promotionStagingFile(t, "disk.bin", payload)
		promo.policy.MaxFileBytes = 1024
		promo.freeBytes = func(string) uint64 { return 105 }
		promo.policy.MinFreeBytes = 10
		promo.policy.MinFreePercent = 0
		res := promo.promote(ctx, promotionCandidate(staging, "disk", payload), false)
		if res.Status != "skipped" || res.Reason != "insufficient_disk" {
			t.Fatalf("status/reason = %q/%q, want skipped/insufficient_disk", res.Status, res.Reason)
		}
	})
}

func TestFillPromotionTotalCapEvictsOldest(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc := newPromotionTestLibrary(t)
	policy := testFillPromotionPolicy()
	policy.MaxTotalBytes = 100
	promo := newFillPromotionService(ctx, policy, svc, slog.New(slog.DiscardHandler), time.Now)

	oldPayload := bytes.Repeat([]byte{5}, 60)
	oldStaging := promotionStagingFile(t, "old.bin", oldPayload)
	oldCand := promotionCandidate(oldStaging, "old-release", oldPayload)
	oldRes := promo.promote(ctx, oldCand, false)
	if !oldRes.promoted() {
		t.Fatalf("old promote failed: %+v", oldRes)
	}
	newPayload := bytes.Repeat([]byte{6}, 60)
	newStaging := promotionStagingFile(t, "new.bin", newPayload)
	newCand := promotionCandidate(newStaging, "new-release", newPayload)
	newRes := promo.promote(ctx, newCand, false)
	if !newRes.promoted() {
		t.Fatalf("new promote failed: %+v detail=%s", newRes, newRes.Detail)
	}
	if newRes.ContentID == oldRes.ContentID {
		t.Fatal("expected two distinct contents")
	}
	// The oldest auto_cache pin is evicted; its canonical file is deleted once unreferenced.
	if _, abs, ok, _ := svc.Resolve(ctx, library.Key{ContentID: oldRes.ContentID}); ok {
		t.Fatalf("old auto_cache item still present at %q", abs)
	}
	if _, abs, ok, _ := svc.Resolve(ctx, library.Key{ContentID: newRes.ContentID}); !ok {
		t.Fatalf("new promoted item missing at %q", abs)
	}
}

func TestFillPromotionLinkFailureDefersThenCopies(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc := newPromotionTestLibrary(t)
	promo := newFillPromotionService(ctx, testFillPromotionPolicy(), svc, slog.New(slog.DiscardHandler), time.Now)
	promo.freeBytes = func(string) uint64 { return 0 } // guard disabled in this test
	payload := []byte("cross-device-fallback-payload")
	staging := promotionStagingFile(t, "data.bin", payload)
	cand := promotionCandidate(staging, "xdev", payload)
	promo.linkFile = func(_, _ string) error { return os.ErrPermission }

	res := promo.promote(ctx, cand, false)
	if res.Status != "deferred" {
		t.Fatalf("status = %q reason=%q, want deferred", res.Status, res.Reason)
	}
	if _, err := os.Stat(staging); err != nil {
		t.Fatalf("staging removed on deferred promotion: %v", err)
	}
	res = promo.promote(ctx, cand, true)
	if res.Status != "imported" {
		t.Fatalf("copy fallback status = %q reason=%q, want imported", res.Status, res.Reason)
	}
	if _, err := os.Stat(res.AbsPath); err != nil {
		t.Fatalf("copy fallback canonical missing: %v", err)
	}
	if _, err := os.Stat(staging); err != nil {
		t.Fatalf("live staging file removed by copy fallback: %v", err)
	}
}

func TestFillPromotionClaimSerializes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc := newPromotionTestLibrary(t)
	promo := newFillPromotionService(ctx, testFillPromotionPolicy(), svc, slog.New(slog.DiscardHandler), time.Now)
	payload := []byte("claim-serialization-payload")
	staging := promotionStagingFile(t, "data.bin", payload)
	cand := promotionCandidate(staging, "claim", payload)
	dir := filepath.Dir(staging)
	if !promo.claim(dir) {
		t.Fatal("initial claim failed")
	}
	res := promo.promote(ctx, cand, false)
	if res.Status != "skipped" || res.Reason != "in_progress" {
		t.Fatalf("status/reason = %q/%q, want skipped/in_progress", res.Status, res.Reason)
	}
	promo.release(dir)
	if res := promo.promote(ctx, cand, false); !res.promoted() {
		t.Fatalf("promote after claim release failed: %+v", res)
	}
}

// TestM191DebridFillAutoPromotesAndDedupes proves the full M19.1 debrid path:
// verified ingest -> automatic promotion -> staging never moved -> teardown keeps one
// file -> a later open is served from the library with zero provider requests.
func TestM191DebridFillAutoPromotesAndDedupes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m191-debrid", false)
	defer node.stop()

	payload := make([]byte, 2*1024*1024+777)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand payload: %v", err)
	}
	copy(payload[:4], "fLaC")
	payloadPath := filepath.Join(t.TempDir(), "track.flac")
	if err := os.WriteFile(payloadPath, payload, 0o640); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	indexed, err := indexer.IndexPath(ctx, node.identity, indexer.IndexOptions{
		LocalPath:   payloadPath,
		PieceLength: 256 * 1024,
	})
	if err != nil {
		t.Fatalf("index payload: %v", err)
	}
	infoHash := indexed.InfoHashV2.HexString()
	miPath := filepath.Join(node.swarm.manifestsDir, infoHash+".torrent")
	miFile, err := os.Create(miPath)
	if err != nil {
		t.Fatalf("create metainfo: %v", err)
	}
	if _, err := miFile.Write(indexed.MetaInfoBytes); err != nil {
		t.Fatalf("write metainfo: %v", err)
	}
	if err := miFile.Close(); err != nil {
		t.Fatalf("close metainfo: %v", err)
	}
	piecesRoot := indexed.Manifest.Files[0].PiecesRoot

	var mu127 sync127
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu127.Add(1)
		http.ServeContent(w, r, "track.flac", time.Unix(1_700_000_000, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	libSvc := newPromotionTestLibrary(t)
	if err := node.swarm.EnableFillPromotion(testFillPromotionPolicy(), libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}

	streamInfo, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  infoHash,
		FileIndex: 0,
		FilePath:  "track.flac",
		SizeBytes: uint64(len(payload)),
		HTTPSURL:  srv.URL + "/resolved/track.flac",
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("open debrid stream: %v", err)
	}
	if streamInfo.TransferID == "" {
		t.Fatal("expected a real transfer")
	}
	// Read the whole file so ingest and piece verification complete.
	reader, _, err := node.swarm.OpenExternalStreamReader(ctx, infoHash, 0)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	_ = reader.Close()
	if !bytes.Equal(got, payload) {
		t.Fatal("reader bytes mismatch")
	}
	if !waitForTransferState(node.swarm, streamInfo.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second) {
		t.Fatal("debrid transfer did not reach SEEDING")
	}
	item := waitForPromotionItem(t, ctx, libSvc, piecesRoot, 30*time.Second)
	if item.Origin != library.OriginDebrid {
		t.Fatalf("origin = %q, want debrid", item.Origin)
	}
	abs, err := libSvc.AbsPath(item)
	if err != nil {
		t.Fatalf("abs path: %v", err)
	}
	debridCache := filepath.Join(node.swarm.streamCacheDir, "debrid", infoHash, "0", "data.bin")
	if _, err := os.Stat(debridCache); err != nil {
		t.Fatalf("live staging file disappeared during promotion: %v", err)
	}
	if !filesShareInode(t, debridCache, abs) {
		t.Fatal("debrid staging and canonical must share one inode")
	}
	assertPromotionLinkCount(t, debridCache, 2)
	if countLibraryMediaFiles(t, libSvc.Root()) != 1 {
		t.Fatal("expected exactly one physical library file")
	}

	// Teardown removes the staging link only; the canonical file stays referenced.
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{
		TransferID: streamInfo.TransferID,
		DropCache:  true,
	}); err != nil {
		t.Fatalf("close transfer: %v", err)
	}
	// Give the tracker/teardown a moment to remove the cache dir.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(debridCache); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("debrid staging file still present after close: %v", debridCache)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("canonical library file removed at teardown: %v", err)
	}
	assertPromotionLinkCount(t, abs, 1)

	// Pre-flight dedupe: reopening the same content must not touch the provider.
	before := mu127.Load()
	info, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  infoHash,
		FileIndex: 0,
		FilePath:  "track.flac",
		HTTPSURL:  srv.URL + "/resolved/track.flac",
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("open deduped stream: %v", err)
	}
	if !info.ServedFromLibrary || info.LibraryPath != abs || info.TransferID != "" {
		t.Fatalf("expected library dedupe hit, got %+v", info)
	}
	if after := mu127.Load(); after != before {
		t.Fatalf("provider requests = %d, want unchanged %d", after, before)
	}
	reader, meta, err := node.swarm.OpenExternalStreamReader(ctx, infoHash, 0)
	if err != nil {
		t.Fatalf("open library reader: %v", err)
	}
	if meta.Source != "library" {
		t.Fatalf("reader source = %q, want library", meta.Source)
	}
	got, err = io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read library bytes: %v", err)
	}
	_ = reader.Close()
	if !bytes.Equal(got, payload) {
		t.Fatal("library-served bytes mismatch")
	}
}

// sync127 is a tiny atomic counter (avoids extra imports in the test table).
type sync127 struct {
	mu sync.Mutex
	n  int64
}

func (c *sync127) Add(delta int64) {
	c.mu.Lock()
	c.n += delta
	c.mu.Unlock()
}

func (c *sync127) Load() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// TestM191ExternalFillAutoPromotesOnCompletion proves external public-swarm fills are
// promoted once fully verified, without moving the bytes the swarm is seeding.
func TestM191ExternalFillAutoPromotesOnCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	seederAddr, infoHash, magnet, payload := startM14Seeder(t, ctx, "m191-ext", 1024*1024+333)
	_ = seederAddr

	node := startM2TestNode(t, "m191-ext-node", false)
	defer node.stop()
	libSvc := newPromotionTestLibrary(t)
	if err := node.swarm.EnableFillPromotion(testFillPromotionPolicy(), libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}
	if _, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0); err != nil {
		t.Fatalf("open external stream: %v", err)
	}
	reader, _, err := node.swarm.OpenExternalStreamReader(ctx, infoHash, 0)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read external: %v", err)
	}
	_ = reader.Close()
	if !bytes.Equal(got, payload) {
		t.Fatal("external reader bytes mismatch")
	}

	// The completed file is queued on the last reader close; wait for the library item.
	deadline := time.Now().Add(30 * time.Second)
	var item *library.Item
	for {
		pins, _, perr := libSvc.ListPins(ctx, library.PinAutoCache, "", 10)
		if perr == nil && len(pins) == 1 && pins[0].Item != nil {
			item = pins[0].Item
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("external fill was not promoted (pins=%d err=%v)", len(pins), perr)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if item.Origin != library.OriginExternal {
		t.Fatalf("origin = %q, want external", item.Origin)
	}
	if countLibraryMediaFiles(t, libSvc.Root()) != 1 {
		t.Fatal("expected exactly one physical library file")
	}
	abs, err := libSvc.AbsPath(item)
	if err != nil {
		t.Fatalf("abs path: %v", err)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("canonical file missing: %v", err)
	}
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{InfoHash: infoHash, DropCache: true}); err != nil {
		t.Fatalf("close external transfer: %v", err)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("canonical file removed at teardown: %v", err)
	}
	assertPromotionLinkCount(t, abs, 1)
}

func TestFillPromotionUnverifiedNeverPromotes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc := newPromotionTestLibrary(t)
	promo := newFillPromotionService(ctx, testFillPromotionPolicy(), svc, slog.New(slog.DiscardHandler), time.Now)
	// A partial/unknown-size file must be refused rather than promoted.
	staging := promotionStagingFile(t, "data.bin", []byte("short"))
	cand := promotionCandidate(staging, "bad", []byte("short"))
	cand.SizeBytes = 999
	res := promo.promote(ctx, cand, false)
	if res.Status != "failed" || res.Reason != "size_mismatch" {
		t.Fatalf("status/reason = %q/%q, want failed/size_mismatch", res.Status, res.Reason)
	}
	if countLibraryMediaFiles(t, svc.Root()) != 0 {
		t.Fatal("unverified/mismatched fill was promoted")
	}
	if fmt.Sprintf("%v", res) == "" {
		t.Fatal("unreachable")
	}
}

func TestUpdateFillPromotionPolicyLiveToggleAndBudgetUnderRace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node := startM2TestNode(t, "m193-policy", false)
	libSvc := newPromotionTestLibrary(t)

	// Start with promotion disabled (worker initially nil).
	initial := testFillPromotionPolicy()
	initial.Enabled = false
	if err := node.swarm.UpdateFillPromotionPolicy(initial, libSvc); err != nil {
		t.Fatalf("initial disabled update: %v", err)
	}
	if node.swarm.PromotionEnabled() {
		t.Fatal("expected promotion disabled initially")
	}

	// Enable promotion with a tight 100-byte total cap.
	enabled := testFillPromotionPolicy()
	enabled.Enabled = true
	enabled.MaxFileBytes = 64
	enabled.MaxReleaseBytes = 64
	enabled.MaxTotalBytes = 100
	if err := node.swarm.UpdateFillPromotionPolicy(enabled, libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}
	if !node.swarm.PromotionEnabled() {
		t.Fatal("expected promotion enabled after update")
	}

	p1 := bytes.Repeat([]byte{1}, 60)
	res1 := node.swarm.PromoteVerifiedFill(ctx, promotionCandidate(promotionStagingFile(t, "a.bin", p1), "r1", p1))
	if !res1.promoted() {
		t.Fatalf("first promote failed: %+v", res1)
	}

	// Concurrent policy updates + promotions must stay race-free.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			p := enabled
			p.MaxTotalBytes = uint64(100 + i)
			_ = node.swarm.UpdateFillPromotionPolicy(p, libSvc)
		}
	}()
	p2 := bytes.Repeat([]byte{2}, 60)
	res2 := node.swarm.PromoteVerifiedFill(ctx, promotionCandidate(promotionStagingFile(t, "b.bin", p2), "r2", p2))
	wg.Wait()
	if !res2.promoted() {
		t.Fatalf("second promote failed: %+v", res2)
	}
	// Total budget (100..109) must have evicted the first 60-byte item.
	if _, _, ok, _ := libSvc.Resolve(ctx, library.Key{ContentID: res1.ContentID}); ok {
		t.Fatal("expected oldest auto_cache pin to be evicted under tight live budget")
	}

	// Disable live without tearing down inflight structures.
	disabled := enabled
	disabled.Enabled = false
	if err := node.swarm.UpdateFillPromotionPolicy(disabled, libSvc); err != nil {
		t.Fatalf("disable promotion: %v", err)
	}
	if node.swarm.PromotionEnabled() {
		t.Fatal("expected promotion disabled after live toggle")
	}
	p3 := bytes.Repeat([]byte{3}, 40)
	res3 := node.swarm.PromoteVerifiedFill(ctx, promotionCandidate(promotionStagingFile(t, "c.bin", p3), "r3", p3))
	if res3.Status != "skipped" || res3.Reason != "policy_disabled" {
		t.Fatalf("disabled promote status/reason = %q/%q, want skipped/policy_disabled", res3.Status, res3.Reason)
	}
}

func TestM194PromotionCountersRecordAllOutcomesAndPreflightDedupe(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	node := startM2TestNode(t, "m194-counters", false)
	libSvc := newPromotionTestLibrary(t)

	policy := testFillPromotionPolicy()
	policy.Origins = []library.Origin{library.OriginDebrid}
	policy.MaxFileBytes = 80
	policy.MaxReleaseBytes = 100
	policy.MaxTotalBytes = 120
	policy.MinFreeBytes = 1
	policy.MinFreePercent = 0
	if err := node.swarm.UpdateFillPromotionPolicy(policy, libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}

	// 1. Imported fill (60 bytes).
	p1 := bytes.Repeat([]byte{1}, 60)
	c1 := promotionCandidate(promotionStagingFile(t, "t1.bin", p1), "rel-1", p1)
	if r := node.swarm.PromoteVerifiedFill(ctx, c1); r.Status != "imported" {
		t.Fatalf("c1 status = %+v", r)
	}

	// 2. Ingest-time duplicate (same payload, fresh staging file).
	c1Dup := promotionCandidate(promotionStagingFile(t, "t1-dup.bin", p1), "rel-1-dup", p1)
	c1Dup.TransferID = "test-fill-dup"
	if r := node.swarm.PromoteVerifiedFill(ctx, c1Dup); r.Status != "duplicate" {
		t.Fatalf("c1Dup status = %+v", r)
	}

	// 3. Second imported fill (60 bytes) + third imported fill (70 bytes) -> evicts first 60-byte pin under 120-byte total cap.
	p2 := bytes.Repeat([]byte{2}, 60)
	c2 := promotionCandidate(promotionStagingFile(t, "t2.bin", p2), "rel-2", p2)
	if r := node.swarm.PromoteVerifiedFill(ctx, c2); r.Status != "imported" {
		t.Fatalf("c2 status = %+v", r)
	}
	p3 := bytes.Repeat([]byte{3}, 70)
	c3 := promotionCandidate(promotionStagingFile(t, "t3.bin", p3), "rel-3", p3)
	if r := node.swarm.PromoteVerifiedFill(ctx, c3); r.Status != "imported" {
		t.Fatalf("c3 status = %+v", r)
	}

	// 4. Skips: origin_filtered, file_cap, album_cap, auto_cache_budget, insufficient_disk, policy_disabled.
	cOrigin := promotionCandidate(promotionStagingFile(t, "ext.bin", p1), "rel-ext", p1)
	cOrigin.Origin = library.OriginExternal
	if r := node.swarm.PromoteVerifiedFill(ctx, cOrigin); r.Status != "skipped" || r.Reason != "origin_filtered" {
		t.Fatalf("origin skip = %+v", r)
	}

	pBig := bytes.Repeat([]byte{4}, 90)
	cFileCap := promotionCandidate(promotionStagingFile(t, "big.bin", pBig), "rel-big", pBig)
	if r := node.swarm.PromoteVerifiedFill(ctx, cFileCap); r.Status != "skipped" || r.Reason != "file_cap" {
		t.Fatalf("file_cap skip = %+v", r)
	}

	pSmall := bytes.Repeat([]byte{5}, 50)
	cAlbumCap := promotionCandidate(promotionStagingFile(t, "alb.bin", pSmall), "rel-3", pSmall)
	if r := node.swarm.PromoteVerifiedFill(ctx, cAlbumCap); r.Status != "skipped" || r.Reason != "album_cap" {
		t.Fatalf("album_cap skip = %+v", r)
	}

	// Protect all pins as active, then try promoting 60 bytes when 70+60=130 > 120.
	fp := node.swarm.promotionService()
	fp.activePath = func(string) bool { return true }
	pActive := bytes.Repeat([]byte{6}, 60)
	cBudget := promotionCandidate(promotionStagingFile(t, "bud.bin", pActive), "rel-bud", pActive)
	if r := node.swarm.PromoteVerifiedFill(ctx, cBudget); r.Status != "skipped" || r.Reason != "auto_cache_budget" {
		t.Fatalf("auto_cache_budget skip = %+v", r)
	}
	fp.activePath = nil

	// Disk guard skip.
	fp.freeBytes = func(string) uint64 { return 10 }
	pDisk := bytes.Repeat([]byte{7}, 20)
	cDisk := promotionCandidate(promotionStagingFile(t, "disk.bin", pDisk), "rel-disk", pDisk)
	if r := node.swarm.PromoteVerifiedFill(ctx, cDisk); r.Status != "skipped" || r.Reason != "insufficient_disk" {
		t.Fatalf("insufficient_disk skip = %+v", r)
	}
	fp.freeBytes = library.FreeBytes

	// Deferred (link_failed).
	fp.linkFile = func(_, _ string) error { return os.ErrPermission }
	pDef := bytes.Repeat([]byte{8}, 20)
	cDef := promotionCandidate(promotionStagingFile(t, "def.bin", pDef), "rel-def", pDef)
	if r := node.swarm.PromoteVerifiedFill(ctx, cDef); r.Status != "deferred" || r.Reason != "link_failed" {
		t.Fatalf("deferred = %+v", r)
	}
	fp.linkFile = os.Link

	// Failures: size_mismatch and staging_missing.
	cBadSize := promotionCandidate(promotionStagingFile(t, "bad.bin", pDisk), "rel-bad", pDisk)
	cBadSize.SizeBytes = 999
	if r := node.swarm.PromoteVerifiedFill(ctx, cBadSize); r.Status != "failed" || r.Reason != "size_mismatch" {
		t.Fatalf("size_mismatch = %+v", r)
	}
	cMissing := promotionCandidate(filepath.Join(t.TempDir(), "missing.bin"), "rel-miss", pDisk)
	if r := node.swarm.PromoteVerifiedFill(ctx, cMissing); r.Status != "failed" || r.Reason != "staging_missing" {
		t.Fatalf("staging_missing = %+v", r)
	}

	// Policy disabled skip.
	disabled := policy
	disabled.Enabled = false
	if err := node.swarm.UpdateFillPromotionPolicy(disabled, libSvc); err != nil {
		t.Fatalf("disable policy: %v", err)
	}
	if r := node.swarm.PromoteVerifiedFill(ctx, cDisk); r.Status != "skipped" || r.Reason != "policy_disabled" {
		t.Fatalf("policy_disabled = %+v", r)
	}

	// Pre-flight dedupe counter.
	node.swarm.recordPreflightDedupe(1234)

	snap := node.swarm.PromotionMetricsSnapshot()
	if snap.PromotedItemsTotal != 3 || snap.PromotedBytesTotal != 60+60+70 {
		t.Fatalf("promoted = %d/%d, want 3/190", snap.PromotedItemsTotal, snap.PromotedBytesTotal)
	}
	if snap.DuplicateItemsTotal != 1 {
		t.Fatalf("duplicate = %d, want 1", snap.DuplicateItemsTotal)
	}
	if snap.PreflightDedupeHitsTotal != 1 || snap.PreflightDedupeBytesTotal != 1234 {
		t.Fatalf("preflight = %d/%d, want 1/1234", snap.PreflightDedupeHitsTotal, snap.PreflightDedupeBytesTotal)
	}
	if snap.SkippedItemsTotal != 6 || snap.DeferredItemsTotal != 1 || snap.FailedItemsTotal != 2 {
		t.Fatalf("skipped/deferred/failed = %d/%d/%d, want 6/1/2",
			snap.SkippedItemsTotal, snap.DeferredItemsTotal, snap.FailedItemsTotal)
	}
	if snap.EvictionsTotal != 3 || snap.EvictedBytesTotal != 180 {
		t.Fatalf("evictions = %d/%d, want 3/180", snap.EvictionsTotal, snap.EvictedBytesTotal)
	}
}
