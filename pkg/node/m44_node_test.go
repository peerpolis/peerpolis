package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/peerpolis/peerpolis/internal/library"
)

func startM44Node(t *testing.T, dataDir, deviceName string) *Node {
	t.Helper()
	ctx := context.Background()
	n, err := New(ctx, Config{
		DataDir:                dataDir,
		GRPCAddr:               "127.0.0.1:0",
		HTTPStreamAddr:         "127.0.0.1:0",
		P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:      "127.0.0.1:0",
		PublicListenAddr:       "127.0.0.1:0",
		DeviceName:             deviceName,
		Passphrase:             "m44-hermetic-test-passphrase",
		DisableMDNS:            true,
		DisableDHT:             true,
		DisableNAT:             true,
		DisablePublicBTNetwork: true,
		Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("node.New(%s): %v", deviceName, err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("node.Start(%s): %v", deviceName, err)
	}
	return n
}

func stopM44Node(t *testing.T, n *Node) {
	t.Helper()
	if n == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.Stop(ctx); err != nil {
		t.Fatalf("node.Stop: %v", err)
	}
}

func TestM44NodeStartupReconcileAndShutdownFlush(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	payload := make([]byte, 64*1024+37)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	copy(payload[:4], "fLaC")
	trackName := "node-track.flac"

	info := metainfo.Info{PieceLength: 16 * 1024}
	tmpFile := filepath.Join(t.TempDir(), trackName)
	if err := os.WriteFile(tmpFile, payload, 0o640); err != nil {
		t.Fatalf("write temp torrent file: %v", err)
	}
	if err := info.BuildFromFilePath(tmpFile); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	var metaBuf bytes.Buffer
	if err := mi.Write(&metaBuf); err != nil {
		t.Fatalf("encode metainfo: %v", err)
	}
	v1Hex := mi.HashInfoBytes().HexString()
	if _, err := torrent.TorrentSpecFromMetaInfoErr(mi); err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
	}

	node1 := startM44Node(t, dataDir, "m44-node-1")
	stopped1 := false
	defer func() {
		if !stopped1 {
			stopM44Node(t, node1)
		}
	}()

	// Promote the canonical file directly into the node library, write the
	// durable manifests metainfo, and record the durable seed link.
	stage, err := node1.library.StageReserve(ctx, library.StageHint{
		TransferID: "m44-node-promote", Name: trackName, MIME: "audio/flac", SizeBytes: int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("StageReserve: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stage.Dir, trackName), payload, 0o640); err != nil {
		t.Fatalf("write staged: %v", err)
	}
	item, err := node1.library.Promote(ctx, stage.TransferID, library.TrackMeta{
		Artist: "M44 Artist", AlbumArtist: "M44 Artist", Album: "M44 Album",
		Title: "M44 Track", MIME: "audio/flac", TrackNo: 1, Year: 2024,
	}, library.Source{Kind: library.OriginExternal, TorrentName: "M44 Album", RelPath: trackName})
	if err != nil {
		t.Fatalf("library.Promote: %v", err)
	}
	if err := node1.library.UpsertProvenance(ctx, item.ContentID, library.ProvenanceHint{
		ProviderKind: "torznab", ProviderName: "M44 Node Indexer", Delivery: "swarm",
		ReleaseTitle: "M44 Node Release",
	}); err != nil {
		t.Fatalf("UpsertProvenance: %v", err)
	}
	if err := os.MkdirAll(node1.paths.ManifestsDir, 0o750); err != nil {
		t.Fatalf("mkdir manifests: %v", err)
	}
	if err := os.WriteFile(filepath.Join(node1.paths.ManifestsDir, v1Hex+".torrent"), metaBuf.Bytes(), 0o600); err != nil {
		t.Fatalf("write metainfo: %v", err)
	}
	if err := node1.library.UpsertSeedLink(ctx, library.SeedLink{
		ContentID: item.ContentID, InfoHash: v1Hex, FileIndex: 0,
		TorrentRelPath: trackName, FileSize: int64(len(payload)),
		Origin: "external", Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSeedLink: %v", err)
	}
	if err := node1.swarmEngine.ReconcileLibraryExternalSeeds(ctx); err != nil {
		t.Fatalf("ReconcileLibraryExternalSeeds: %v", err)
	}
	waitUntil(t, 10*time.Second, "node mounted library seeder", func() bool {
		return node1.swarmEngine.LibrarySeedActive(v1Hex)
	})

	// Give telemetry a chance to accrue at least one active seeding second, then
	// verify Stop flushes the counters to library_seed_links.
	time.Sleep(1200 * time.Millisecond)
	stopM44Node(t, node1)
	stopped1 = true

	// Start a fresh node on the same data dir: the asynchronous startup
	// reconciler must re-mount the library-backed seeder and counters survive.
	node2 := startM44Node(t, dataDir, "m44-node-2")
	defer stopM44Node(t, node2)
	waitUntil(t, 20*time.Second, "restarted node async library seed reconcile", func() bool {
		return node2.swarmEngine.LibrarySeedActive(v1Hex)
	})
	links, err := node2.library.ListActiveSeedLinks(ctx)
	if err != nil {
		t.Fatalf("ListActiveSeedLinks after restart: %v", err)
	}
	if len(links) != 1 {
		t.Fatalf("seed links after restart = %+v", links)
	}
	if links[0].SeedSeconds < 1 {
		t.Fatalf("shutdown flush did not persist seed_seconds: %+v", links[0])
	}
	prov, ok, err := node2.library.GetProvenance(ctx, item.ContentID)
	if err != nil || !ok || prov.ProviderKind != "torznab" || prov.ProviderName != "M44 Node Indexer" {
		t.Fatalf("provenance after restart = %+v ok=%t err=%v", prov, ok, err)
	}
	stats, err := node2.library.GetSourceStats(ctx)
	if err != nil || stats.TotalTracks != 1 || stats.KnownProvenanceTracks != 1 {
		t.Fatalf("node source stats = %+v err=%v", stats, err)
	}
}
