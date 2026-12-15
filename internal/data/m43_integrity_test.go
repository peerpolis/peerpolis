package data

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
)

func TestM43ConcurrentExternalOpenNeverWipesCacheDir(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, infoHash, magnet, payload := startM14Seeder(t, ctx, "m43-ext-open", 128*1024+77)
	node := startM2TestNode(t, "m43-ext-open-node", false)
	defer node.stop()

	cacheDir := filepath.Join(node.swarm.streamCacheDir, "external", infoHash)
	type openResult struct {
		info *ExternalPublicStreamInfo
		err  error
	}

	// Start the first opener, wait until it has created the shared cache directory,
	// then race additional openers for the exact same info hash while metadata is
	// still resolving. Only one owner may create/use the directory and no opener may
	// remove it underneath the active torrent.
	results := make(chan openResult, 3)
	go func() {
		info, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0)
		results <- openResult{info: info, err: err}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := os.Stat(cacheDir); err == nil && st.IsDir() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first open did not create the external cache directory")
		}
		time.Sleep(time.Millisecond)
	}

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			info, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0)
			results <- openResult{info: info, err: err}
		}()
	}

	for i := 0; i < 3; i++ {
		res := <-results
		if res.err != nil {
			t.Fatalf("concurrent OpenExternalPublicStream failed: %v", res.err)
		}
		if res.info == nil || res.info.InfoHash != infoHash {
			t.Fatalf("unexpected stream info: %+v", res.info)
		}
	}
	wg.Wait()

	// The shared cache directory must still exist and contain the torrent payload.
	if _, err := os.Stat(cacheDir); err != nil {
		t.Fatalf("active external cache directory disappeared: %v", err)
	}
	reader, _, err := node.swarm.OpenExternalStreamReader(ctx, infoHash, 0)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatalf("read external payload: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("external payload mismatch after concurrent opens")
	}
}

func TestM43ExternalFillPromotionVerifiesOnDiskBeforePromoting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, infoHash, magnet, payload := startM14Seeder(t, ctx, "m43-ext-tamper", 256*1024+55)
	node := startM2TestNode(t, "m43-ext-tamper-node", false)
	defer node.stop()

	if _, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0); err != nil {
		t.Fatalf("open external stream: %v", err)
	}
	reader, _, err := node.swarm.OpenExternalStreamReader(ctx, infoHash, 0)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatalf("read external payload: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("external payload mismatch")
	}

	node.swarm.mu.RLock()
	es := node.swarm.externalSwarms[infoHash]
	node.swarm.mu.RUnlock()
	if es == nil {
		t.Fatal("active external swarm missing")
	}
	cand, ok := node.swarm.externalPromotionCandidate(es, 0)
	if !ok {
		t.Fatal("external promotion candidate unavailable")
	}

	// Tamper with the on-disk file after in-memory piece completion reports the file
	// complete, keeping generic container bytes valid so only on-disk piece re-hashing
	// can catch the corruption.
	staging := cand.StagingPath
	data, err := os.ReadFile(staging)
	if err != nil {
		t.Fatalf("read staging file: %v", err)
	}
	flip := len(data) / 2
	data[flip] ^= 0xFF
	if data[flip] == 0 {
		data[flip] = 0x01
	}
	if err := os.WriteFile(staging, data, 0o640); err != nil {
		t.Fatalf("tamper staging file: %v", err)
	}

	libSvc := newPromotionTestLibrary(t)
	if err := node.swarm.EnableFillPromotion(testFillPromotionPolicy(), libSvc); err != nil {
		t.Fatalf("enable promotion: %v", err)
	}

	res := node.swarm.PromoteVerifiedFill(ctx, cand)
	if res.Status != "failed" || res.Reason != "integrity_check_failed" {
		t.Fatalf("tampered external fill result = %+v, want failed/integrity_check_failed", res)
	}
	if _, ok := node.swarm.promotionOutcome(cand.TransferID); !ok {
		t.Fatal("missing promotion outcome for tampered external fill")
	}
	if idxs := node.swarm.externalCompletedFileIndexes(es); len(idxs) != 0 {
		t.Fatalf("tampered file still reported as promotable: %v", idxs)
	}
	if got := countLibraryMediaFiles(t, libSvc.Root()); got != 0 {
		t.Fatalf("library files after rejected tampered promotion = %d, want 0", got)
	}
	pins, _, err := libSvc.ListPins(ctx, library.PinAutoCache, "", 10)
	if err != nil {
		t.Fatalf("list pins: %v", err)
	}
	if len(pins) != 0 {
		t.Fatalf("library pins after rejected tampered promotion = %d, want 0", len(pins))
	}
}
