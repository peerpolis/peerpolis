package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func waitForDeferredOutcome(t *testing.T, node *m2TestNode, transferID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if res, ok := node.swarm.promotionOutcome(transferID); ok {
			if res.Status != "deferred" || res.Reason != "link_failed" {
				t.Fatalf("promotion outcome = %+v, want deferred/link_failed", res)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for deferred promotion outcome on %s", transferID)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestM192CrossDeviceExternalTeardownPromotesAndCleansCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, infoHash, magnet, payload := startM14Seeder(t, ctx, "m192-ext-xdev", 512*1024+123)
	node := startM2TestNode(t, "m192-ext-node", false)
	defer node.stop()

	libSvc := newPromotionTestLibrary(t)
	if err := node.swarm.EnableFillPromotion(testFillPromotionPolicy(), libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}
	node.swarm.promotionService().linkFile = func(oldname, newname string) error {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.EXDEV}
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
		t.Fatal("external payload mismatch")
	}

	// Async live promotion must defer on EXDEV while the swarm stays open.
	waitForDeferredOutcome(t, node, "external:"+infoHash+":0", 20*time.Second)
	if countLibraryMediaFiles(t, libSvc.Root()) != 0 {
		t.Fatal("expected zero library files before quiescent teardown")
	}

	node.swarm.mu.RLock()
	es := node.swarm.externalSwarms[infoHash]
	var cacheDir string
	if es != nil {
		cacheDir = es.streamCacheDir
	}
	node.swarm.mu.RUnlock()
	if cacheDir == "" {
		t.Fatal("expected external streamCacheDir")
	}

	// Closing the transfer with DropCache=true releases handles first, runs deferred copy
	// promotion, and removes stream_cache.
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{InfoHash: infoHash, DropCache: true}); err != nil {
		t.Fatalf("CloseTransfer: %v", err)
	}
	if _, err := os.Stat(cacheDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected external streamCacheDir removed, err=%v", err)
	}
	if countLibraryMediaFiles(t, libSvc.Root()) != 1 {
		t.Fatal("expected exactly one canonical library file after cross-FS teardown")
	}
	pins, _, err := libSvc.ListPins(ctx, library.PinAutoCache, "", 10)
	if err != nil || len(pins) != 1 || pins[0].Item == nil {
		t.Fatalf("pins after teardown = %+v err=%v", pins, err)
	}
	abs, err := libSvc.AbsPath(pins[0].Item)
	if err != nil {
		t.Fatalf("AbsPath: %v", err)
	}
	diskBytes, err := os.ReadFile(abs)
	if err != nil || !bytes.Equal(diskBytes, payload) {
		t.Fatalf("promoted bytes mismatch (err=%v)", err)
	}
}

func TestM192CrossDeviceDebridTeardownPromotesAndCleansCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m192-debrid-xdev", false)
	defer node.stop()

	payload := make([]byte, 512*1024+444)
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
	if err := os.WriteFile(filepath.Join(node.swarm.manifestsDir, infoHash+".torrent"), indexed.MetaInfoBytes, 0o640); err != nil {
		t.Fatalf("write metainfo: %v", err)
	}
	piecesRoot := indexed.Manifest.Files[0].PiecesRoot

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "track.flac", time.Unix(1_700_000_000, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	libSvc := newPromotionTestLibrary(t)
	if err := node.swarm.EnableFillPromotion(testFillPromotionPolicy(), libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}
	node.swarm.promotionService().linkFile = func(oldname, newname string) error {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.EXDEV}
	}

	streamInfo, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  infoHash,
		FileIndex: 0,
		FilePath:  "track.flac",
		SizeBytes: uint64(len(payload)),
		HTTPSURL:  srv.URL + "/track.flac",
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}
	reader, _, err := node.swarm.OpenExternalStreamReader(ctx, infoHash, 0)
	if err != nil {
		t.Fatalf("OpenExternalStreamReader: %v", err)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read debrid: %v", err)
	}
	_ = reader.Close()
	if !bytes.Equal(got, payload) {
		t.Fatal("debrid payload mismatch")
	}
	if !waitForTransferState(node.swarm, streamInfo.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second) {
		t.Fatal("debrid transfer did not reach SEEDING")
	}

	waitForDeferredOutcome(t, node, streamInfo.TransferID, 20*time.Second)
	if countLibraryMediaFiles(t, libSvc.Root()) != 0 {
		t.Fatal("expected zero library files before quiescent teardown")
	}

	debridCacheDir := filepath.Join(node.swarm.streamCacheDir, "debrid", infoHash, "0")
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{
		TransferID: streamInfo.TransferID,
		DropCache:  true,
	}); err != nil {
		t.Fatalf("CloseTransfer: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(debridCacheDir); errors.Is(err, os.ErrNotExist) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("debrid cache dir still present after close: %s", debridCacheDir)
		}
		time.Sleep(20 * time.Millisecond)
	}
	item := waitForPromotionItem(t, ctx, libSvc, piecesRoot, 10*time.Second)
	abs, err := libSvc.AbsPath(item)
	if err != nil {
		t.Fatalf("AbsPath: %v", err)
	}
	diskBytes, err := os.ReadFile(abs)
	if err != nil || !bytes.Equal(diskBytes, payload) {
		t.Fatalf("promoted bytes mismatch (err=%v)", err)
	}
}

func TestM192CrossDeviceShutdownFlushesDeferredFills(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, infoHash, magnet, payload := startM14Seeder(t, ctx, "m192-shutdown-xdev", 512*1024+222)
	node := startM2TestNode(t, "m192-shutdown-node", false)
	defer node.stop()

	libSvc := newPromotionTestLibrary(t)
	if err := node.swarm.EnableFillPromotion(testFillPromotionPolicy(), libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}
	node.swarm.promotionService().linkFile = func(oldname, newname string) error {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.EXDEV}
	}

	if _, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0); err != nil {
		t.Fatalf("open external stream: %v", err)
	}
	reader, _, err := node.swarm.OpenExternalStreamReader(ctx, infoHash, 0)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatalf("read external: %v", err)
	}
	_ = reader.Close()

	waitForDeferredOutcome(t, node, "external:"+infoHash+":0", 20*time.Second)
	if countLibraryMediaFiles(t, libSvc.Root()) != 0 {
		t.Fatal("expected deferred promotion before Close()")
	}

	// Clean SwarmEngine shutdown must flush the deferred cross-FS promotion.
	if err := node.swarm.Close(); err != nil {
		t.Fatalf("SwarmEngine.Close: %v", err)
	}
	if countLibraryMediaFiles(t, libSvc.Root()) != 1 {
		t.Fatal("expected SwarmEngine.Close() to flush deferred cross-FS promotion")
	}
	pins, _, err := libSvc.ListPins(ctx, library.PinAutoCache, "", 10)
	if err != nil || len(pins) != 1 || pins[0].Item == nil {
		t.Fatalf("pins after shutdown flush = %+v err=%v", pins, err)
	}
	abs, err := libSvc.AbsPath(pins[0].Item)
	if err != nil {
		t.Fatalf("AbsPath: %v", err)
	}
	diskBytes, err := os.ReadFile(abs)
	if err != nil || !bytes.Equal(diskBytes, payload) {
		t.Fatalf("shutdown-flushed bytes mismatch (err=%v)", err)
	}
}
