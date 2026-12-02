package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	torrentstorage "github.com/anacrolix/torrent/storage"
	"github.com/peerpolis/peerpolis/internal/indexer"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// TestDebridSwarmVerifiesPiecesAndSeedsReciprocally exercises the full pipeline at the data-layer:
// HTTPS block ingestion -> Debrid storage bridge -> anacrolix piece verification -> reciprocal
// BitTorrent seeding to a second plain client, with zero privateClient involvement.
func TestDebridSwarmVerifiesPiecesAndSeedsReciprocally(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m11-debrid", false)
	defer node.stop()

	payload := make([]byte, 2*1024*1024+777)
	for i := range payload {
		payload[i] = byte((i*19 + i/97 + 7) & 0xFF)
	}
	copy(payload, []byte("fLaC\x00\x00\x00\x22"))
	payloadPath := filepath.Join(t.TempDir(), "track.flac")
	if err := os.WriteFile(payloadPath, payload, 0o640); err != nil {
		t.Fatalf("write payload: %v", err)
	}

	info := metainfo.Info{PieceLength: 64 * 1024}
	if err := info.BuildFromFilePath(payloadPath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()
	// Cache the real metainfo so publicClient can open the torrent without an external seeder.
	miPath := filepath.Join(node.swarm.manifestsDir, v1Hex+".torrent")
	miFile, err := os.Create(miPath)
	if err != nil {
		t.Fatalf("create metainfo: %v", err)
	}
	if err := mi.Write(miFile); err != nil {
		_ = miFile.Close()
		t.Fatalf("write metainfo: %v", err)
	}
	if err := miFile.Close(); err != nil {
		t.Fatalf("write metainfo: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "debrid-secret" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		http.ServeContent(w, r, "track.flac", time.Unix(1_700_000_000, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	streamInfo, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 0,
		FilePath:  "track.flac",
		SizeBytes: uint64(len(payload)),
		HTTPSURL:  srv.URL + "/resolved/track.flac?token=debrid-secret",
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}
	if streamInfo.TransferID == "" || streamInfo.InfoHash != v1Hex || streamInfo.SizeBytes != uint64(len(payload)) {
		t.Fatalf("unexpected stream info: %+v", streamInfo)
	}

	// Immediate playback before any torrent metadata/verification completes.
	var reader io.ReadSeekCloser
	deadline := time.Now().Add(10 * time.Second)
	for {
		r, meta, rerr := node.swarm.OpenExternalStreamReader(ctx, v1Hex, 0)
		if rerr == nil {
			reader = r
			if meta.TransferID != streamInfo.TransferID || meta.MimeType != "audio/flac" {
				t.Fatalf("unexpected reader meta: %+v", meta)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("OpenExternalStreamReader: %v", rerr)
		}
		time.Sleep(20 * time.Millisecond)
	}
	tail := make([]byte, 8192)
	if _, err := reader.Seek(int64(len(payload)-len(tail)), io.SeekStart); err != nil {
		t.Fatalf("seek tail: %v", err)
	}
	if _, err := io.ReadFull(reader, tail); err != nil {
		t.Fatalf("read tail: %v", err)
	}
	if !bytes.Equal(tail, payload[len(payload)-len(tail):]) {
		t.Fatal("tail read mismatch")
	}
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek start: %v", err)
	}
	full, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read full: %v", err)
	}
	if sha256.Sum256(full) != sha256.Sum256(payload) {
		t.Fatal("full playback SHA-256 mismatch")
	}
	_ = reader.Close()

	// Wait until Debrid pieces are verified and the transfer transitions to SEEDING.
	if !waitForTransferState(node.swarm, streamInfo.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 20*time.Second) {
		t.Fatalf("transfer did not reach SEEDING: %+v", node.swarm.TransferTracker().Snapshot(TransferFilter{TransferID: streamInfo.TransferID}))
	}
	if node.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must remain untouched, got %d torrents", node.swarm.PrivateTorrentCount())
	}
	if node.swarm.PublicNoUpload() {
		t.Fatal("publicClient NoUpload must remain false")
	}

	// Plain second BitTorrent client with no HTTP access downloads solely from PeerPolis.
	leecherDir := filepath.Join(t.TempDir(), "leecher")
	if err := os.MkdirAll(leecherDir, 0o750); err != nil {
		t.Fatalf("mkdir leecher: %v", err)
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
		t.Fatalf("new leecher client: %v", err)
	}
	defer leecher.Close()

	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("leecher spec: %v", err)
	}
	leechTor, _, err := leecher.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("leecher add torrent: %v", err)
	}
	_ = <-leechTor.GotInfo()
	pubAddr, err := net.ResolveTCPAddr("tcp", node.swarm.PublicListenAddr())
	if err != nil {
		t.Fatalf("resolve public listen addr: %v", err)
	}
	leechTor.AddPeers([]torrent.PeerInfo{{Addr: pubAddr, Source: torrent.PeerSourceDirect, Trusted: true}})
	target := leechTor.Files()[0]
	target.Download()
	tr := target.NewReader()
	tr.SetContext(ctx)
	tr.SetResponsive()
	got, err := io.ReadAll(tr)
	_ = tr.Close()
	if err != nil {
		t.Fatalf("leecher download: %v", err)
	}
	if sha256.Sum256(got) != sha256.Sum256(payload) {
		t.Fatal("reciprocal BitTorrent download SHA-256 mismatch")
	}

	deadline = time.Now().Add(5 * time.Second)
	var status *pbv1.TransferStatus
	for time.Now().Before(deadline) {
		status = node.swarm.TransferTracker().Get(streamInfo.TransferID)
		if status != nil && status.GetUploadBps() > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status == nil || status.GetState() != pbv1.TransferState_TRANSFER_STATE_SEEDING {
		t.Fatalf("unexpected final status: %+v", status)
	}
	if status.GetBytesDownloaded() != uint64(len(payload)) || status.GetTotalBytes() != uint64(len(payload)) {
		t.Fatalf("unexpected transfer bytes: %+v", status)
	}
}

func waitForTransferState(engine *SwarmEngine, transferID string, want pbv1.TransferState, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if status := engine.TransferTracker().Get(transferID); status != nil && status.GetState() == want {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

// TestDebridV2DerivedPieceLayers proves BEP 52 v2 queues resolved by infohash without piece layers
// (the common magnet case) still verify against the torrent's file Merkle root, because the Debrid
// source bytes let us derive the per-piece layer hashes locally before seeding.
func TestDebridV2DerivedPieceLayers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m11-debrid-v2", false)
	defer node.stop()

	payload := make([]byte, 700*1024)
	for i := range payload {
		payload[i] = byte((i*13 + i/71 + 9) & 0xFF)
	}
	payloadPath := filepath.Join(t.TempDir(), "v2-track.flac")
	if err := os.WriteFile(payloadPath, payload, 0o640); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	idx, err := indexer.IndexPath(ctx, node.identity, indexer.IndexOptions{
		LocalPath:       payloadPath,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		PieceLength:     64 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath: %v", err)
	}
	v2Hex := idx.InfoHashV2.HexString()
	// Deliberately strip piece layers to emulate magnet/infohash metadata resolution.
	mi := idx.MetaInfo
	mi.PieceLayers = nil
	miFile, err := os.Create(filepath.Join(node.swarm.manifestsDir, v2Hex+".torrent"))
	if err != nil {
		t.Fatalf("create metainfo: %v", err)
	}
	if err := mi.Write(miFile); err != nil {
		_ = miFile.Close()
		t.Fatalf("write metainfo: %v", err)
	}
	if err := miFile.Close(); err != nil {
		t.Fatalf("close metainfo: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "v2-track.flac", time.Unix(1_700_000_000, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	streamInfo, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  v2Hex,
		FileIndex: 0,
		FilePath:  "v2-track.flac",
		SizeBytes: uint64(len(payload)),
		HTTPSURL:  srv.URL + "/v2-track.flac",
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}
	if !waitForTransferState(node.swarm, streamInfo.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second) {
		status := node.swarm.TransferTracker().Get(streamInfo.TransferID)
		t.Fatalf("v2 transfer did not reach SEEDING after derived piece layers: %+v", status)
	}
	node.swarm.mu.RLock()
	swarm := node.swarm.debridSwarms[v2Hex]
	node.swarm.mu.RUnlock()
	if swarm == nil {
		t.Fatal("v2 debrid swarm missing")
	}
	swarm.mu.RLock()
	tr := swarm.torrent
	swarm.mu.RUnlock()
	if tr == nil || tr.Info() == nil {
		t.Fatal("v2 torrent metadata missing")
	}
	if tr.BytesMissing() != 0 || tr.BytesCompleted() != tr.Length() {
		t.Fatalf("v2 torrent incomplete: missing=%d completed=%d length=%d", tr.BytesMissing(), tr.BytesCompleted(), tr.Length())
	}
}
