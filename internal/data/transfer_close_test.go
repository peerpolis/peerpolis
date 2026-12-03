package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestM14TransferCancelLifecycle(t *testing.T) {
	t.Parallel()
	tracker := newTestTracker(nil)
	defer tracker.Close()

	// CANCELED is reachable from every non-terminal state and immutable afterwards.
	for _, from := range []pbv1.TransferState{
		pbv1.TransferState_TRANSFER_STATE_UNSPECIFIED,
		pbv1.TransferState_TRANSFER_STATE_BUFFERING,
		pbv1.TransferState_TRANSFER_STATE_STREAMING,
		pbv1.TransferState_TRANSFER_STATE_DOWNLOADING,
		pbv1.TransferState_TRANSFER_STATE_SEEDING,
		pbv1.TransferState_TRANSFER_STATE_COMPLETED,
	} {
		if !validTransferTransition(from, pbv1.TransferState_TRANSFER_STATE_CANCELED) {
			t.Fatalf("transition %v -> CANCELED should be allowed", from)
		}
	}
	for _, from := range []pbv1.TransferState{
		pbv1.TransferState_TRANSFER_STATE_CANCELED,
		pbv1.TransferState_TRANSFER_STATE_ERROR,
	} {
		if validTransferTransition(from, pbv1.TransferState_TRANSFER_STATE_CANCELED) {
			t.Fatalf("transition %v -> CANCELED should be rejected", from)
		}
	}
	for _, to := range []pbv1.TransferState{
		pbv1.TransferState_TRANSFER_STATE_BUFFERING,
		pbv1.TransferState_TRANSFER_STATE_STREAMING,
		pbv1.TransferState_TRANSFER_STATE_SEEDING,
		pbv1.TransferState_TRANSFER_STATE_COMPLETED,
		pbv1.TransferState_TRANSFER_STATE_ERROR,
	} {
		if validTransferTransition(pbv1.TransferState_TRANSFER_STATE_CANCELED, to) {
			t.Fatalf("CANCELED -> %v should be rejected", to)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := tracker.Subscribe(ctx, TransferFilter{TransferID: "cancel-me"}, 40*time.Millisecond)
	tracker.Register(TransferRegistration{
		TransferID: "cancel-me",
		InfoHash:   strings.Repeat("ab", 20),
		SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT,
	})
	status, changed := tracker.Cancel("cancel-me")
	if !changed || status.GetState() != pbv1.TransferState_TRANSFER_STATE_CANCELED {
		t.Fatalf("expected first Cancel to transition, got changed=%v state=%v", changed, status.GetState())
	}
	if _, changed := tracker.Cancel("cancel-me"); changed {
		t.Fatal("second Cancel must be a no-op")
	}
	// Frozen: no observer or state transition can move a CANCELED transfer.
	if tracker.ObserveDownloadBytes("cancel-me", 4096) || tracker.ObserveUploadBytes("cancel-me", 4096) {
		t.Fatal("byte observability must be frozen after cancel")
	}
	if tracker.SetState("cancel-me", pbv1.TransferState_TRANSFER_STATE_SEEDING, "") {
		t.Fatal("CANCELED is terminal")
	}
	if got := tracker.Get("cancel-me"); got.GetState() != pbv1.TransferState_TRANSFER_STATE_CANCELED ||
		got.GetDownloadBps() != 0 || got.GetUploadBps() != 0 {
		t.Fatalf("unexpected frozen snapshot: %+v", got)
	}

	// Exactly one ENDED event across the two Cancel calls.
	deadline := time.After(2 * time.Second)
	ended := 0
	for ended == 0 {
		select {
		case <-deadline:
			t.Fatal("did not observe ENDED for canceled transfer")
		case ev := <-events:
			if ev.GetKind() == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED {
				ended++
			}
		}
	}
	select {
	case ev := <-events:
		if ev.GetKind() == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED {
			t.Fatal("duplicate ENDED for canceled transfer")
		}
	case <-time.After(150 * time.Millisecond):
	}

	// Re-opening the same deterministic ID starts a fresh generation.
	tracker.Register(TransferRegistration{TransferID: "cancel-me",
		SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT})
	if got := tracker.Get("cancel-me"); got.GetState() != pbv1.TransferState_TRANSFER_STATE_BUFFERING {
		t.Fatalf("re-register after CANCELED must resurrect to BUFFERING, got %v", got.GetState())
	}
	if !tracker.SetState("cancel-me", pbv1.TransferState_TRANSFER_STATE_STREAMING, "") {
		t.Fatal("resurrected transfer must accept STREAMING")
	}
}

func TestM14CanceledRetentionPurge(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0)
	var mu = make(chan struct{}, 1)
	clock := func() time.Time {
		mu <- struct{}{}
		defer func() { <-mu }()
		return now
	}
	tracker := NewTransferTracker(time.Minute, clock, slog.New(slog.DiscardHandler))
	defer tracker.Close()
	for _, id := range []string{"c-canceled", "c-completed", "c-error"} {
		tracker.Register(TransferRegistration{TransferID: id})
	}
	if _, changed := tracker.Cancel("c-canceled"); !changed {
		t.Fatal("cancel setup failed")
	}
	if !tracker.Complete("c-completed") {
		t.Fatal("complete setup failed")
	}
	if !tracker.Fail("c-error", "boom") {
		t.Fatal("fail setup failed")
	}
	now = now.Add(2 * time.Minute)
	snaps := tracker.Snapshot(TransferFilter{})
	if len(snaps) != 0 {
		t.Fatalf("retention must purge CANCELED/COMPLETED/ERROR, got %d entries", len(snaps))
	}
}

func TestM14CloseValidationAndUnknown(t *testing.T) {
	t.Parallel()
	engine := &SwarmEngine{logger: slog.New(slog.DiscardHandler), transfers: newTestTracker(nil)}
	defer engine.transfers.Close()

	cases := []struct {
		name string
		in   CloseTransferInput
	}{
		{"no identity", CloseTransferInput{}},
		{"both identities", CloseTransferInput{TransferID: "external:" + strings.Repeat("ab", 20) + ":0", InfoHash: strings.Repeat("ab", 20)}},
		{"bad hash", CloseTransferInput{InfoHash: "not-a-hash"}},
		{"negative file index", CloseTransferInput{InfoHash: strings.Repeat("ab", 20), FileIndex: int32Ptr(-1)}},
	}
	for _, tc := range cases {
		if _, err := engine.CloseTransfer(context.Background(), tc.in); !errors.Is(err, ErrInvalidTransferRequest) {
			t.Fatalf("%s: expected ErrInvalidTransferRequest, got %v", tc.name, err)
		}
	}
	if _, err := engine.CloseTransfer(context.Background(), CloseTransferInput{InfoHash: strings.Repeat("ab", 20)}); !errors.Is(err, ErrTransferNotFound) {
		t.Fatalf("unknown hash: expected ErrTransferNotFound, got %v", err)
	}
}

func TestM14CloseGroupTransferRejected(t *testing.T) {
	t.Parallel()
	engine := &SwarmEngine{logger: slog.New(slog.DiscardHandler), transfers: newTestTracker(nil)}
	defer engine.transfers.Close()

	hash := strings.Repeat("cd", 20)
	groupID := "group:g1:" + hash
	engine.transfers.Register(TransferRegistration{
		TransferID: groupID,
		InfoHash:   hash,
		SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP,
	})
	if _, err := engine.CloseTransfer(context.Background(), CloseTransferInput{TransferID: groupID}); !errors.Is(err, ErrTransferNotClosable) {
		t.Fatalf("group transfer by ID must be rejected, got %v", err)
	}
	if _, err := engine.CloseTransfer(context.Background(), CloseTransferInput{InfoHash: hash}); !errors.Is(err, ErrTransferNotClosable) {
		t.Fatalf("group transfer by hash must be rejected, got %v", err)
	}
	if got := engine.transfers.Get(groupID); got.GetState() == pbv1.TransferState_TRANSFER_STATE_CANCELED {
		t.Fatal("group transfer must not be canceled")
	}
}

func TestM14CloseExternalTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node := startM2TestNode(t, "m14-close-ext", false)
	defer node.stop()

	seederAddr, v1Hex, magnet, payload := startM14Seeder(t, ctx, "track.flac", 48*1024)
	_ = seederAddr
	info, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0)
	if err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	_ = payload
	if info.InfoHash != v1Hex {
		t.Fatalf("canonical hash mismatch: got %s want %s", info.InfoHash, v1Hex)
	}
	transferID := externalTransferID(v1Hex, 0)
	if node.swarm.TransferTracker().Get(transferID) == nil {
		t.Fatalf("expected registered transfer %s", transferID)
	}

	// Collect the terminal event and prove close stops the public swarm.
	events := node.swarm.TransferTracker().Subscribe(ctx, TransferFilter{TransferID: transferID}, 40*time.Millisecond)
	res, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{InfoHash: v1Hex})
	if err != nil {
		t.Fatalf("CloseTransfer: %v", err)
	}
	if res.AlreadyClosed || len(res.TransferIDs) != 1 || res.TransferIDs[0] != transferID {
		t.Fatalf("unexpected close result: %+v", res)
	}
	if node.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("expected publicClient torrent dropped, got %d", node.swarm.PublicTorrentCount())
	}
	if got := node.swarm.TransferTracker().Get(transferID); got.GetState() != pbv1.TransferState_TRANSFER_STATE_CANCELED {
		t.Fatalf("expected CANCELED snapshot, got %v", got.GetState())
	}

	ended := 0
	timeout := time.After(2 * time.Second)
	for ended == 0 {
		select {
		case <-timeout:
			t.Fatal("no ENDED event after close")
		case ev := <-events:
			if ev.GetKind() == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED {
				if ev.GetStatus().GetState() != pbv1.TransferState_TRANSFER_STATE_CANCELED {
					t.Fatalf("ENDED state = %v, want CANCELED", ev.GetStatus().GetState())
				}
				ended++
			}
		}
	}
	select {
	case ev := <-events:
		if ev.GetKind() == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED {
			t.Fatal("duplicate ENDED event")
		}
	case <-time.After(150 * time.Millisecond):
	}

	// Idempotent repeat close.
	again, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{InfoHash: v1Hex})
	if err != nil {
		t.Fatalf("repeat CloseTransfer: %v", err)
	}
	if !again.AlreadyClosed || len(again.TransferIDs) != 0 {
		t.Fatalf("expected already_closed with no changes, got %+v", again)
	}
}

func TestM14CloseExternalDropCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node := startM2TestNode(t, "m14-close-cache", false)
	defer node.stop()

	_, v1Hex, magnet, _ := startM14Seeder(t, ctx, "cached.flac", 32*1024)
	if _, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0); err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	cacheDir := filepath.Join(node.swarm.streamCacheDir, "external", v1Hex)
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		t.Fatalf("MkdirAll cache: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cacheDir, "payload.bin"), bytes.Repeat([]byte{7}, 4096), 0o640); err != nil {
		t.Fatalf("WriteFile payload: %v", err)
	}
	// A group pool sentinel must never be touched by cache reclamation.
	poolSentinel := filepath.Join(t.TempDir(), "group_pool", "sentinel.bin")
	if err := os.MkdirAll(filepath.Dir(poolSentinel), 0o750); err != nil {
		t.Fatalf("MkdirAll pool: %v", err)
	}
	if err := os.WriteFile(poolSentinel, []byte("keep"), 0o640); err != nil {
		t.Fatalf("WriteFile sentinel: %v", err)
	}

	res, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: externalTransferID(v1Hex, 0), DropCache: true})
	if err != nil {
		t.Fatalf("CloseTransfer drop_cache: %v", err)
	}
	if res.Reclaimed == 0 {
		t.Fatal("expected reclaimed_bytes > 0")
	}
	if _, statErr := os.Stat(cacheDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected cache dir removed, stat err=%v", statErr)
	}
	if _, statErr := os.Stat(poolSentinel); statErr != nil {
		t.Fatalf("group_pool sentinel must survive: %v", statErr)
	}
}

func TestM14CloseExternalReopenAfterClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node := startM2TestNode(t, "m14-reopen", false)
	defer node.stop()

	_, v1Hex, magnet, _ := startM14Seeder(t, ctx, "reopen.flac", 32*1024)
	if _, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0); err != nil {
		t.Fatalf("first open: %v", err)
	}
	if _, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{InfoHash: v1Hex}); err != nil {
		t.Fatalf("close: %v", err)
	}
	// The closing tombstone must be cleared once teardown finishes: a later open works
	// and the deterministic transfer ID starts a fresh generation.
	info, err := node.swarm.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0)
	if err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	if info.InfoHash != v1Hex {
		t.Fatalf("reopen hash mismatch: %s", info.InfoHash)
	}
	if got := node.swarm.TransferTracker().Get(externalTransferID(v1Hex, 0)); got == nil ||
		got.GetState() == pbv1.TransferState_TRANSFER_STATE_CANCELED {
		t.Fatalf("reopened transfer must be live, got %+v", got)
	}
}

func TestM14CloseDebridTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node := startM2TestNode(t, "m14-close-debrid", false)
	defer node.stop()

	payload := make([]byte, 256*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	payloadPath := filepath.Join(t.TempDir(), "song.flac")
	if err := os.WriteFile(payloadPath, payload, 0o640); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	info := metainfo.Info{PieceLength: 32 * 1024}
	if err := info.BuildFromFilePath(payloadPath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()
	miFile, err := os.Create(filepath.Join(node.swarm.manifestsDir, v1Hex+".torrent"))
	if err != nil {
		t.Fatalf("create metainfo: %v", err)
	}
	if err := mi.Write(miFile); err != nil {
		_ = miFile.Close()
		t.Fatalf("write metainfo: %v", err)
	}
	_ = miFile.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "song.flac", time.Unix(1_700_000_000, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	streamInfo, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 0,
		FilePath:  "song.flac",
		SizeBytes: uint64(len(payload)),
		HTTPSURL:  srv.URL + "/song.flac",
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}
	res, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: streamInfo.TransferID})
	if err != nil {
		t.Fatalf("CloseTransfer debrid: %v", err)
	}
	if res.AlreadyClosed || len(res.TransferIDs) != 1 || res.TransferIDs[0] != streamInfo.TransferID {
		t.Fatalf("unexpected debrid close result: %+v", res)
	}
	if got := node.swarm.TransferTracker().Get(streamInfo.TransferID); got.GetState() != pbv1.TransferState_TRANSFER_STATE_CANCELED {
		t.Fatalf("debrid transfer state = %v, want CANCELED", got.GetState())
	}
	if node.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("expected debrid torrent dropped, got %d", node.swarm.PublicTorrentCount())
	}
	if again, err := node.swarm.CloseTransfer(ctx, CloseTransferInput{TransferID: streamInfo.TransferID}); err != nil || !again.AlreadyClosed {
		t.Fatalf("repeat debrid close: res=%+v err=%v", again, err)
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func int32Ptr(v int32) *int32 { return &v }

// startM14Seeder boots a local plain anacrolix/torrent seeder and returns the
// seeder address, v1 infohash hex, magnet and payload for one file.
func startM14Seeder(t *testing.T, ctx context.Context, name string, size int) (string, string, string, []byte) {
	t.Helper()
	seederDir := filepath.Join(t.TempDir(), "seeder")
	if err := os.MkdirAll(seederDir, 0o750); err != nil {
		t.Fatalf("MkdirAll seeder: %v", err)
	}
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = seederDir
	cfg.DefaultStorage = newDownloadStorage(seederDir)
	cfg.SetListenAddr("127.0.0.1:0")
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableUTP = true
	cfg.DisableIPv6 = true
	cfg.DisableWebtorrent = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableAcceptRateLimiting = true
	cfg.Seed = true
	cfg.NoUpload = false
	cfg.Slogger = slog.New(slog.DiscardHandler)
	seeder, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("seeder NewClient: %v", err)
	}
	t.Cleanup(func() { seeder.Close() })

	var seederAddr string
	for _, a := range seeder.ListenAddrs() {
		if tcp, ok := a.(*net.TCPAddr); ok {
			seederAddr = tcp.String()
			break
		}
	}
	if seederAddr == "" {
		t.Fatal("seeder has no TCP listen address")
	}

	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	subDir := filepath.Join(seederDir, name+"-root")
	if err := os.MkdirAll(subDir, 0o750); err != nil {
		t.Fatalf("MkdirAll subDir: %v", err)
	}
	filePath := filepath.Join(subDir, name)
	if err := os.WriteFile(filePath, payload, 0o640); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(filePath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
	}
	spec.Storage = newDownloadStorage(subDir)
	tor, _, err := seeder.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("seeder AddTorrentSpec: %v", err)
	}
	<-tor.GotInfo()
	tor.VerifyDataContext(ctx)
	v1Hex := mi.HashInfoBytes().HexString()
	magnet := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=%s&x.pe=%s", v1Hex, name, seederAddr)
	return seederAddr, v1Hex, magnet, payload
}

// ensure hex import is used even if helpers change.
var _ = hex.EncodeToString
