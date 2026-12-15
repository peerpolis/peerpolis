package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	torrentstorage "github.com/anacrolix/torrent/storage"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const m28SecretToken = "M28_SECRET_DEBRID_TOKEN"

// m28FileSpec describes one file of the hermetic multi-file Debrid fixture.
type m28FileSpec struct {
	name  string
	size  int
	delay time.Duration
}

// m28File is one served torrent file plus the ranges its HTTPS source received.
type m28File struct {
	spec   m28FileSpec
	data   []byte
	mu     sync.Mutex
	ranges []string
}

func (f *m28File) recordRange(value string) {
	f.mu.Lock()
	f.ranges = append(f.ranges, value)
	f.mu.Unlock()
}

func (f *m28File) rangeSnapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ranges...)
}

// m28Fixture is a cached-metainfo multi-file torrent backed by one loopback HTTP source.
type m28Fixture struct {
	files []*m28File
	mi    *metainfo.MetaInfo
	v1Hex string
	srv   *httptest.Server
}

func m28Payload(size, seed int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i*17 + seed*31 + i/53 + 11) & 0xFF)
	}
	if len(out) >= 4 {
		copy(out[:4], "fLaC")
	}
	return out
}

// m28NewFixture writes the requested files into a temp torrent tree, builds real v1 metainfo,
// caches it under manifestsDir (so publicClient resolves metadata with no external seeder), and
// serves every file from one loopback HTTP server. File order is canonicalised to the torrent's
// file index order.
func m28NewFixture(t *testing.T, node *m2TestNode, specs ...m28FileSpec) *m28Fixture {
	t.Helper()
	root := filepath.Join(t.TempDir(), "album")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("m28: mkdir fixture root: %v", err)
	}
	byName := make(map[string]*m28File, len(specs))
	for i, sp := range specs {
		data := m28Payload(sp.size, i)
		if err := os.WriteFile(filepath.Join(root, sp.name), data, 0o640); err != nil {
			t.Fatalf("m28: write fixture file %s: %v", sp.name, err)
		}
		byName[sp.name] = &m28File{spec: sp, data: data}
	}

	info := metainfo.Info{PieceLength: 64 * 1024}
	if err := info.BuildFromFilePath(root); err != nil {
		t.Fatalf("m28: build metainfo: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("m28: bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()

	miPath := filepath.Join(node.swarm.manifestsDir, v1Hex+".torrent")
	miFile, err := os.Create(miPath)
	if err != nil {
		t.Fatalf("m28: create cached metainfo: %v", err)
	}
	if err := mi.Write(miFile); err != nil {
		_ = miFile.Close()
		t.Fatalf("m28: write cached metainfo: %v", err)
	}
	if err := miFile.Close(); err != nil {
		t.Fatalf("m28: close cached metainfo: %v", err)
	}

	fx := &m28Fixture{mi: mi, v1Hex: v1Hex}
	for _, fi := range info.Files {
		name := strings.Join(fi.Path, "/")
		f := byName[name]
		if f == nil {
			t.Fatalf("m28: torrent file %q missing from fixture specs", name)
		}
		if int64(f.spec.size) != fi.Length {
			t.Fatalf("m28: torrent file %q length %d != fixture size %d", name, fi.Length, f.spec.size)
		}
		fx.files = append(fx.files, f)
	}
	if len(fx.files) != len(specs) {
		t.Fatalf("m28: torrent has %d files, specs %d", len(fx.files), len(specs))
	}

	fx.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != m28SecretToken {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/debrid/")
		f := byName[name]
		if f == nil {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet && f.spec.delay > 0 {
			select {
			case <-time.After(f.spec.delay):
			case <-r.Context().Done():
				return
			}
		}
		f.recordRange(r.Header.Get("Range"))
		http.ServeContent(w, r, f.spec.name, time.Unix(1_700_000_000, 0), bytes.NewReader(f.data))
	}))
	t.Cleanup(fx.srv.Close)
	return fx
}

func (fx *m28Fixture) url(index int) string {
	return fx.srv.URL + "/debrid/" + fx.files[index].spec.name + "?token=" + m28SecretToken
}

func m28Open(t *testing.T, ctx context.Context, engine *SwarmEngine, fx *m28Fixture, index int) *DebridStreamInfo {
	t.Helper()
	f := fx.files[index]
	info, err := engine.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  fx.v1Hex,
		FileIndex: index,
		FilePath:  f.spec.name,
		SizeBytes: uint64(len(f.data)),
		HTTPSURL:  fx.url(index),
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28: open debrid file %d: %v", index, err)
	}
	return info
}

func m28WaitTransfer(t *testing.T, engine *SwarmEngine, transferID string, want pbv1.TransferState, timeout time.Duration) {
	t.Helper()
	if waitForTransferState(engine, transferID, want, timeout) {
		return
	}
	t.Fatalf("m28: transfer %s did not reach %s within %s: %+v", transferID, want, timeout, engine.TransferTracker().Get(transferID))
}

func m28Swarm(t *testing.T, engine *SwarmEngine, hash string) *debridSwarm {
	t.Helper()
	engine.mu.RLock()
	swarm := engine.debridSwarms[hash]
	engine.mu.RUnlock()
	if swarm == nil {
		t.Fatalf("m28: debrid swarm for %s is missing", hash)
	}
	return swarm
}

func m28Torrent(t *testing.T, swarm *debridSwarm) *torrent.Torrent {
	t.Helper()
	swarm.mu.RLock()
	tr := swarm.torrent
	swarm.mu.RUnlock()
	if tr == nil || tr.Info() == nil {
		t.Fatal("m28: torrent metadata is missing")
	}
	return tr
}

func m28WaitRegion(t *testing.T, engine *SwarmEngine, hash string, fileIndex int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		engine.mu.RLock()
		swarm := engine.debridSwarms[hash]
		engine.mu.RUnlock()
		if swarm != nil {
			swarm.mu.RLock()
			_, ok := swarm.regions[fileIndex]
			swarm.mu.RUnlock()
			if ok {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("m28: region for file %d did not attach within %s", fileIndex, timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func m28StreamCacheDir(t *testing.T, engine *SwarmEngine, hash string, fileIndex int) string {
	t.Helper()
	swarm := m28Swarm(t, engine, hash)
	swarm.mu.RLock()
	stream := swarm.streams[fileIndex]
	swarm.mu.RUnlock()
	if stream == nil {
		t.Fatalf("m28: stream for file %d is missing", fileIndex)
	}
	return stream.cacheDir
}

// m28WaitBoundaryComplete waits until the boundary piece shared by file 0 and file 1 verifies
// while both regions are attached (a SEEDING state alone does not imply the boundary piece).
func m28WaitBoundaryComplete(t *testing.T, swarm *debridSwarm, timeout time.Duration) int {
	t.Helper()
	tr := m28Torrent(t, swarm)
	files := tr.Files()
	if len(files) < 2 {
		t.Fatal("m28: fixture must have at least two files")
	}
	pi := files[1].BeginPieceIndex()
	deadline := time.Now().Add(timeout)
	for {
		if tr.PieceState(pi).Complete {
			return pi
		}
		if time.Now().After(deadline) {
			t.Fatalf("m28: boundary piece %d did not verify within %s", pi, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestM28DebridSharedSwarmReopenFileAfterClose proves a file can be re-opened after its transfer
// was closed while a sibling file of the same torrent still streams. Before the fix the stale
// debridRegion made attachRegion return ErrDebridTorrentConflict (gRPC AlreadyExists).
func TestM28DebridSharedSwarmReopenFileAfterClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-reopen", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 3*64*1024 + 1234},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)

	first := m28Open(t, ctx, node.swarm, fx, 0)
	second := m28Open(t, ctx, node.swarm, fx, 1)
	m28WaitTransfer(t, node.swarm, first.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
	m28WaitTransfer(t, node.swarm, second.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)

	// One stream per file on one shared swarm is the album/discography lifecycle.
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: first.TransferID}); err != nil {
		t.Fatalf("m28: close first file transfer: %v", err)
	}

	reopened, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  fx.v1Hex,
		FileIndex: 0,
		FilePath:  fx.files[0].spec.name,
		SizeBytes: uint64(len(fx.files[0].data)),
		HTTPSURL:  fx.url(0),
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28: re-open file 0 after a per-file close failed: %v", err)
	}
	m28WaitTransfer(t, node.swarm, reopened.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)

	// The surviving sibling must not have been poisoned by the close.
	status := node.swarm.TransferTracker().Get(second.TransferID)
	if status == nil || status.GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
		t.Fatalf("m28: sibling transfer was poisoned by the per-file close: %+v", status)
	}
}

// TestM28DebridSharedSwarmMultiFileTeardown closes one file while its sibling is still verifying
// and requires the sibling to keep going. Before the fix the closed region was still consulted as
// coverage, so the sibling verifier waited forever on a closed cache or failed on os.ErrClosed.
func TestM28DebridSharedSwarmMultiFileTeardown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-teardown", false)
	defer node.stop()
	// File 0 is large and deliberately throttled so its tail is still un-ingested when we close it.
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 8*1024*1024 + 1234, delay: 150 * time.Millisecond},
		m28FileSpec{name: "01-track.flac", size: 300 * 1024},
	)

	slow := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitRegion(t, node.swarm, fx.v1Hex, 0, 15*time.Second)
	fast := m28Open(t, ctx, node.swarm, fx, 1)
	m28WaitRegion(t, node.swarm, fx.v1Hex, 1, 15*time.Second)

	// Close the slow file before its tail is ingested; the fast sibling must still verify.
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: slow.TransferID}); err != nil {
		t.Fatalf("m28: close slow file transfer: %v", err)
	}

	m28WaitTransfer(t, node.swarm, fast.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 20*time.Second)
	if status := node.swarm.TransferTracker().Get(fast.TransferID); status == nil ||
		status.GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
		t.Fatalf("m28: sibling transfer ended in ERROR after the close: %+v", status)
	}
	if status := node.swarm.TransferTracker().Get(slow.TransferID); status == nil ||
		status.GetState() != pbv1.TransferState_TRANSFER_STATE_CANCELED {
		t.Fatalf("m28: closed transfer state = %+v, want CANCELED", status)
	}
}

// TestM28DebridClosedFileStateCleared proves the shared swarm stops advertising pieces whose
// bytes came from a cache file that is now closed.
func TestM28DebridClosedFileStateCleared(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-state", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 3*64*1024 + 1234},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)

	first := m28Open(t, ctx, node.swarm, fx, 0)
	second := m28Open(t, ctx, node.swarm, fx, 1)
	m28WaitTransfer(t, node.swarm, first.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
	m28WaitTransfer(t, node.swarm, second.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)

	swarm := m28Swarm(t, node.swarm, fx.v1Hex)
	m28WaitBoundaryComplete(t, swarm, 15*time.Second)

	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: first.TransferID}); err != nil {
		t.Fatalf("m28: close first file transfer: %v", err)
	}

	tr := m28Torrent(t, swarm)
	files := tr.Files()
	info := tr.Info()
	for pi := files[0].BeginPieceIndex(); pi < files[0].EndPieceIndex(); pi++ {
		if tr.PieceState(pi).Complete {
			t.Fatalf("m28: piece %d of the closed file is still advertised complete", pi)
		}
	}
	lastWhollyInsideFile1 := -1
	for pi := files[1].BeginPieceIndex(); pi < files[1].EndPieceIndex(); pi++ {
		pStart := int64(pi) * info.PieceLength
		pEnd := min(pStart+info.PieceLength, info.TotalLength())
		if pStart >= files[1].Offset() && pEnd <= files[1].Offset()+files[1].Length() {
			lastWhollyInsideFile1 = pi
			if !tr.PieceState(pi).Complete {
				t.Fatalf("m28: piece %d wholly inside the live sibling lost completion", pi)
			}
		}
	}
	if lastWhollyInsideFile1 < 0 {
		t.Fatal("m28: fixture has no piece wholly inside the sibling file")
	}
}

// TestM28DebridEvictedSiblingReclaimsItsCache proves stream-cache eviction of one file reclaims
// its per-file cache directory even when sibling streams keep the shared swarm alive.
func TestM28DebridEvictedSiblingReclaimsItsCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-evict", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 3*64*1024 + 1234},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)

	first := m28Open(t, ctx, node.swarm, fx, 0)
	second := m28Open(t, ctx, node.swarm, fx, 1)
	m28WaitTransfer(t, node.swarm, first.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
	m28WaitTransfer(t, node.swarm, second.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)

	cacheDir := m28StreamCacheDir(t, node.swarm, fx.v1Hex, 0)
	if _, err := os.Stat(cacheDir); err != nil {
		t.Fatalf("m28: expected live per-file cache dir: %v", err)
	}

	res, err := node.swarm.dropDebridStream(ctx, first.TransferID, teardownComplete, true)
	if err != nil {
		t.Fatalf("m28: evict file 0: %v", err)
	}
	if _, err := os.Stat(cacheDir); !os.IsNotExist(err) {
		t.Fatalf("m28: evicted per-file cache dir still exists (stat err=%v)", err)
	}
	if res.reclaimedBytes == 0 {
		t.Fatal("m28: eviction reported zero reclaimed bytes for a non-empty cache dir")
	}
	if status := node.swarm.TransferTracker().Get(second.TransferID); status == nil ||
		status.GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
		t.Fatalf("m28: sibling was poisoned by eviction: %+v", status)
	}
	// The evicted file must remain openable on the surviving swarm.
	reopened, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  fx.v1Hex,
		FileIndex: 0,
		FilePath:  fx.files[0].spec.name,
		SizeBytes: uint64(len(fx.files[0].data)),
		HTTPSURL:  fx.url(0),
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28: re-open evicted file: %v", err)
	}
	m28WaitTransfer(t, node.swarm, reopened.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
}

// TestM28DebridOpenFetchesOnlySelectedFileBytes locks the selective-ingest invariant: the daemon
// fetches bytes only for the caller's file, never for a sibling album/track of the same torrent.
func TestM28DebridOpenFetchesOnlySelectedFileBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-selective", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 3*64*1024 + 1234},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)

	stream := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitTransfer(t, node.swarm, stream.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)

	selected := fx.files[0].rangeSnapshot()
	if len(selected) == 0 {
		t.Fatal("m28: source received no requests for the selected file")
	}
	for _, raw := range selected {
		if raw == "" {
			continue // HEAD/size probe
		}
		start, end, err := m28ParseRange(raw)
		if err != nil {
			t.Fatalf("m28: unexpected Range header %q: %v", raw, err)
		}
		if start < 0 || end < start || end >= int64(len(fx.files[0].data)) {
			t.Fatalf("m28: range %q escapes the selected file bounds [0,%d)", raw, len(fx.files[0].data))
		}
	}
	if sibling := fx.files[1].rangeSnapshot(); len(sibling) != 0 {
		t.Fatalf("m28: sibling file was fetched through the source: %v", sibling)
	}
}

// m28ParseRange parses the "bytes=start-end" Range header produced by the pump.
func m28ParseRange(raw string) (int64, int64, error) {
	const prefix = "bytes="
	if !strings.HasPrefix(raw, prefix) {
		return 0, 0, io.ErrUnexpectedEOF
	}
	parts := strings.SplitN(strings.TrimPrefix(raw, prefix), "-", 2)
	if len(parts) != 2 {
		return 0, 0, io.ErrUnexpectedEOF
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	end, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	return start, end, nil
}

// TestM28DebridPromotionScopeExcludesUnselectedFiles proves only the selected file is promoted,
// never a sibling file of the same torrent.
func TestM28DebridPromotionScopeExcludesUnselectedFiles(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-promo", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 400 * 1024},
		m28FileSpec{name: "01-track.flac", size: 500 * 1024},
	)
	libSvc := newPromotionTestLibrary(t)
	if err := node.swarm.EnableFillPromotion(testFillPromotionPolicy(), libSvc); err != nil {
		t.Fatalf("m28: enable fill promotion: %v", err)
	}

	// Open ONLY the second file: the first must never be fetched or promoted.
	stream := m28Open(t, ctx, node.swarm, fx, 1)
	m28WaitTransfer(t, node.swarm, stream.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 40*time.Second)

	selectedID := m28ContentID(fx.files[1].data)
	wantItem := waitForPromotionContent(t, ctx, libSvc, selectedID, 40*time.Second)
	if wantItem == nil {
		t.Fatal("m28: selected file was not promoted")
	}
	if item, _, ok, err := libSvc.Resolve(ctx, library.Key{ContentID: m28ContentID(fx.files[0].data)}); err != nil || ok || item != nil {
		t.Fatalf("m28: unselected sibling was promoted (item=%+v ok=%t err=%v)", item, ok, err)
	}
	if status := node.swarm.TransferTracker().Get(stream.TransferID); status == nil || status.GetFileIndex() != 1 {
		t.Fatalf("m28: telemetry file_index = %v, want 1", status.GetFileIndex())
	}
}

func waitForPromotionContent(t *testing.T, ctx context.Context, svc *library.Service, contentID string, timeout time.Duration) *library.Item {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		it, abs, ok, err := svc.Resolve(ctx, library.Key{ContentID: contentID})
		if err == nil && it != nil && ok && abs != "" {
			return it
		}
		if time.Now().After(deadline) {
			t.Fatalf("m28: library item %s did not appear (item=%+v ok=%t err=%v)", contentID, it, ok, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// TestM28DebridSelectiveKeepsPublicReciprocity proves a selective open still uploads the verified
// selected file to public peers and never disables publicClient upload.
func TestM28DebridSelectiveKeepsPublicReciprocity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-reciprocity", false)
	defer node.stop()
	// File 0 is piece-aligned so all of its pieces are wholly inside it and can be re-served.
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 3 * 64 * 1024},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)

	stream := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitTransfer(t, node.swarm, stream.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 40*time.Second)
	if node.swarm.PublicNoUpload() {
		t.Fatal("m28: publicClient NoUpload must remain false")
	}

	// A plain BitTorrent client with no HTTP access must be able to download the selected file
	// solely from PeerPolis, proving the selective fetch did not become a selective upload.
	leecherDir := filepath.Join(t.TempDir(), "leecher")
	if err := os.MkdirAll(leecherDir, 0o750); err != nil {
		t.Fatalf("m28: mkdir leecher: %v", err)
	}
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = leecherDir
	cfg.DefaultStorage = torrentstorage.NewFileOpts(torrentstorage.NewFileClientOpts{
		ClientBaseDir:   leecherDir,
		PieceCompletion: torrentstorage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
	})
	cfg.SetListenAddr("127.0.0.1:0")
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableUTP = true
	cfg.DisableIPv6 = true
	cfg.DisableWebtorrent = true
	cfg.NoDefaultPortForwarding = true
	cfg.Seed = true
	cfg.NoUpload = false
	cfg.Slogger = slog.New(slog.DiscardHandler)
	leecher, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("m28: new leecher client: %v", err)
	}
	defer leecher.Close()

	spec, err := torrent.TorrentSpecFromMetaInfoErr(fx.mi)
	if err != nil {
		t.Fatalf("m28: leecher spec: %v", err)
	}
	leechTor, _, err := leecher.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("m28: leecher add torrent: %v", err)
	}
	<-leechTor.GotInfo()
	pubAddr, err := net.ResolveTCPAddr("tcp", node.swarm.PublicListenAddr())
	if err != nil {
		t.Fatalf("m28: resolve public listen addr: %v", err)
	}
	leechTor.AddPeers([]torrent.PeerInfo{{Addr: pubAddr, Source: torrent.PeerSourceDirect, Trusted: true}})
	leechTor.Files()[0].Download()
	reader := leechTor.Files()[0].NewReader()
	reader.SetContext(ctx)
	reader.SetResponsive()
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatalf("m28: leecher download: %v", err)
	}
	if sha256.Sum256(got) != sha256.Sum256(fx.files[0].data) {
		t.Fatal("m28: reciprocal BitTorrent download SHA-256 mismatch")
	}
}

// TestM28DebridSelectionNeverLogsSource proves the new detach log (and the surrounding lifecycle)
// never leaks the provider URL, query string, or headers.
func TestM28DebridSelectionNeverLogsSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-redact", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 3*64*1024 + 1234},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)

	var logBuf bytes.Buffer
	var logMu sync.Mutex
	node.swarm.logger = slog.New(slog.NewTextHandler(&lockedWriter{w: &logBuf, mu: &logMu}, nil))

	first := m28Open(t, ctx, node.swarm, fx, 0)
	second := m28Open(t, ctx, node.swarm, fx, 1)
	m28WaitTransfer(t, node.swarm, first.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
	m28WaitTransfer(t, node.swarm, second.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: first.TransferID}); err != nil {
		t.Fatalf("m28: close first file transfer: %v", err)
	}

	logMu.Lock()
	logged := logBuf.String()
	logMu.Unlock()
	if strings.Contains(logged, m28SecretToken) || strings.Contains(logged, "/debrid/") {
		t.Fatalf("m28: structured logs leaked the Debrid source:\n%s", logged)
	}
	if !strings.Contains(logged, "debrid region detached") {
		t.Fatalf("m28: expected the sanitized detach log line, got:\n%s", logged)
	}
	for _, tid := range []string{first.TransferID, second.TransferID} {
		status := node.swarm.TransferTracker().Get(tid)
		if status == nil {
			continue
		}
		if msg := status.GetErrorMessage(); strings.Contains(msg, m28SecretToken) || strings.Contains(msg, "/debrid/") {
			t.Fatalf("m28: TransferStatus.error_message leaked the source: %q", msg)
		}
	}
}

// TestM28DebridCloseLastFileDropsSwarm guards the unchanged whole-swarm teardown branch.
func TestM28DebridCloseLastFileDropsSwarm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-last", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 400 * 1024},
	)

	first := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitTransfer(t, node.swarm, first.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: first.TransferID}); err != nil {
		t.Fatalf("m28: close last file transfer: %v", err)
	}
	node.swarm.mu.RLock()
	_, stillThere := node.swarm.debridSwarms[fx.v1Hex]
	node.swarm.mu.RUnlock()
	if stillThere {
		t.Fatal("m28: closing the last file must drop the swarm")
	}
	reopened := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitTransfer(t, node.swarm, reopened.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
}

// m28ContentID returns the canonical library content id for a byte payload.
func m28ContentID(data []byte) string {
	sum := sha256.Sum256(data)
	return library.ContentIDPrefix + hex.EncodeToString(sum[:])
}
