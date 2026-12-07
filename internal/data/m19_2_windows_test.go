//go:build windows

package data

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"
)

func TestM192WindowsExternalTeardownReleasesHandlesBeforeRemoveAll(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, infoHash, magnet, payload := startM14Seeder(t, ctx, "m192-win-ext", 512*1024+111)
	node := startM2TestNode(t, "m192-win-node", false)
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
		t.Fatal("external payload mismatch")
	}

	node.swarm.mu.RLock()
	es := node.swarm.externalSwarms[infoHash]
	var cacheDir string
	if es != nil {
		cacheDir = es.streamCacheDir
	}
	node.swarm.mu.RUnlock()

	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{InfoHash: infoHash, DropCache: true}); err != nil {
		t.Fatalf("Windows CloseTransfer failed: %v", err)
	}
	if _, err := os.Stat(cacheDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Windows streamCacheDir was not removed cleanly: err=%v", err)
	}
	if countLibraryMediaFiles(t, libSvc.Root()) != 1 {
		t.Fatal("expected canonical library file preserved after Windows teardown")
	}
}
