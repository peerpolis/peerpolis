package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

func TestParseExternalTorrentSpec(t *testing.T) {
	t.Parallel()

	v1Bytes := [20]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	v1Hex := hex.EncodeToString(v1Bytes[:])
	v1Base32 := base32.StdEncoding.EncodeToString(v1Bytes[:])

	v2Bytes := sha256.Sum256([]byte("peerpolis-v2-test-hash"))
	v2Hex := hex.EncodeToString(v2Bytes[:])
	v2TruncHex := hex.EncodeToString(v2Bytes[:20])

	otherV1 := [20]byte{9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9}
	otherV1Hex := hex.EncodeToString(otherV1[:])

	tests := []struct {
		name        string
		req         ExternalTorrentRequest
		wantErr     bool
		wantHasV1   bool
		wantHasV2   bool
		wantReqHash string
		// wantSpecTrackers counts source/magnet trackers parsed into spec.Trackers.
		wantSpecTrackers int
		// wantReqTrackers counts request-supplied trackers kept separately.
		wantReqTrackers int
		wantPeers       int
	}{
		{
			name: "v1 40-char hex with deduplicated trackers",
			req: ExternalTorrentRequest{
				InfoHash: strings.ToUpper(v1Hex),
				Trackers: []string{"http://t1.local/announce", " ", "http://t1.local/announce", "http://t2.local/announce"},
			},
			wantHasV1:       true,
			wantReqHash:     v1Hex,
			wantReqTrackers: 2,
		},
		{
			name: "v1 32-char base32",
			req: ExternalTorrentRequest{
				InfoHash: strings.ToLower(v1Base32),
			},
			wantHasV1:   true,
			wantReqHash: v1Hex,
		},
		{
			name: "v2 64-char hex with btmh prefix",
			req: ExternalTorrentRequest{
				InfoHash: "urn:btmh:1220" + v2Hex,
			},
			wantHasV2:   true,
			wantReqHash: v2Hex,
		},
		{
			name: "v1 magnet with x.pe and tracker merge",
			req: ExternalTorrentRequest{
				MagnetURI: fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=Test&tr=http://t1.local/announce&x.pe=127.0.0.1:41234", v1Hex),
				Trackers:  []string{"http://t1.local/announce", "http://t2.local/announce"},
			},
			wantHasV1:        true,
			wantReqHash:      v1Hex,
			wantSpecTrackers: 1,
			wantReqTrackers:  2,
			wantPeers:        1,
		},
		{
			name: "hybrid magnet with matching v1 info_hash",
			req: ExternalTorrentRequest{
				MagnetURI: fmt.Sprintf("magnet:?xt=urn:btih:%s&xt=urn:btmh:1220%s", v1Hex, v2Hex),
				InfoHash:  v1Hex,
			},
			wantHasV1:   true,
			wantHasV2:   true,
			wantReqHash: v2Hex,
		},
		{
			name: "pure v2 magnet with truncated 20-byte v2 info_hash does not force v1",
			req: ExternalTorrentRequest{
				MagnetURI: fmt.Sprintf("magnet:?xt=urn:btmh:1220%s", v2Hex),
				InfoHash:  v2TruncHex,
			},
			wantHasV1:   false,
			wantHasV2:   true,
			wantReqHash: v2Hex,
		},
		{
			name:    "empty request rejected",
			req:     ExternalTorrentRequest{},
			wantErr: true,
		},
		{
			name: "magnet without xt rejected",
			req: ExternalTorrentRequest{
				MagnetURI: "magnet:?dn=MissingHash",
			},
			wantErr: true,
		},
		{
			name: "non-magnet URI rejected",
			req: ExternalTorrentRequest{
				MagnetURI: "https://example.com/file.torrent",
			},
			wantErr: true,
		},
		{
			name: "malformed info_hash length rejected",
			req: ExternalTorrentRequest{
				InfoHash: "deadbeef",
			},
			wantErr: true,
		},
		{
			name: "all-zero v1 info_hash rejected",
			req: ExternalTorrentRequest{
				InfoHash: strings.Repeat("0", 40),
			},
			wantErr: true,
		},
		{
			name: "all-zero v2 info_hash rejected",
			req: ExternalTorrentRequest{
				InfoHash: strings.Repeat("0", 64),
			},
			wantErr: true,
		},
		{
			name: "conflicting magnet and info_hash rejected",
			req: ExternalTorrentRequest{
				MagnetURI: fmt.Sprintf("magnet:?xt=urn:btih:%s", v1Hex),
				InfoHash:  otherV1Hex,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseExternalTorrentSpec(tc.req)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidExternalTorrent) {
					t.Fatalf("expected ErrInvalidExternalTorrent, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.hasV1 != tc.wantHasV1 || got.hasV2 != tc.wantHasV2 {
				t.Fatalf("hasV1=%v hasV2=%v, want %v/%v", got.hasV1, got.hasV2, tc.wantHasV1, tc.wantHasV2)
			}
			if got.requestedHash != tc.wantReqHash {
				t.Fatalf("requestedHash=%q, want %q", got.requestedHash, tc.wantReqHash)
			}
			var specTrackerCount int
			for _, tier := range got.spec.Trackers {
				specTrackerCount += len(tier)
			}
			if specTrackerCount != tc.wantSpecTrackers {
				t.Fatalf("spec trackers=%d, want %d", specTrackerCount, tc.wantSpecTrackers)
			}
			if len(got.requestTrackers) != tc.wantReqTrackers {
				t.Fatalf("request trackers=%d, want %d", len(got.requestTrackers), tc.wantReqTrackers)
			}
			if len(got.spec.PeerAddrs) != tc.wantPeers {
				t.Fatalf("peerAddrs=%d, want %d", len(got.spec.PeerAddrs), tc.wantPeers)
			}
		})
	}
}

func TestExternalStreamStorage_RejectsPathTraversal(t *testing.T) {
	t.Parallel()
	baseDir := t.TempDir()
	st := newExternalStreamStorage(baseDir)
	defer func() { _ = st.Close() }()

	badInfos := []*metainfo.Info{
		{
			Name:        "../escape.bin",
			Length:      16,
			PieceLength: 16384,
		},
		{
			Name:        "album",
			PieceLength: 16384,
			Files: []metainfo.FileInfo{
				{Length: 16, Path: []string{"..", "outside.flac"}},
			},
		},
	}
	for i, info := range badInfos {
		if _, err := st.OpenTorrent(context.Background(), info, metainfo.Hash{1}); err == nil {
			t.Fatalf("case %d: expected traversal error for %+v", i, info)
		}
	}
}

func TestInspectExternalTorrent_TimeoutAndCancellationCleanup(t *testing.T) {
	tmp := t.TempDir()
	now := time.Now().UTC()
	id, err := ppcrypto.GenerateIdentity("ext-timeout", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	auth, err := NewAuthTransport(nil, AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(tmp, "manifests"),
		StreamCacheDir:       filepath.Join(tmp, "stream_cache"),
		Auth:                 auth,
		Groups:               &staticGroupProvider{groups: map[string]*GroupContext{}},
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: false,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
	})
	if err != nil {
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	defer func() { _ = engine.Close() }()

	if engine.PublicNoUpload() {
		t.Fatal("CRITICAL: PublicNoUpload must permanently be false")
	}

	// 1. Timeout via timeout_ms returns ErrExternalInspectTimeout and drops temporary torrent.
	unseededHash := strings.Repeat("ab", 20)
	_, err = engine.InspectExternalTorrent(context.Background(), ExternalTorrentRequest{
		InfoHash: unseededHash,
		Timeout:  120 * time.Millisecond,
	})
	if !errors.Is(err, ErrExternalInspectTimeout) {
		t.Fatalf("expected ErrExternalInspectTimeout, got %v", err)
	}
	if engine.PublicTorrentCount() != 0 {
		t.Fatalf("expected temporary inspect torrent dropped on timeout, got %d", engine.PublicTorrentCount())
	}
	if engine.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must remain untouched, got %d", engine.PrivateTorrentCount())
	}

	// 2. Caller context cancellation returns context.Canceled cleanly.
	cancelCtx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(80 * time.Millisecond)
		cancel()
	}()
	_, err = engine.InspectExternalTorrent(cancelCtx, ExternalTorrentRequest{
		InfoHash: strings.Repeat("cd", 20),
		Timeout:  5 * time.Second,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if engine.PublicTorrentCount() != 0 || engine.PrivateTorrentCount() != 0 {
		t.Fatalf("expected zero lingering torrents after cancel, got pub=%d priv=%d",
			engine.PublicTorrentCount(), engine.PrivateTorrentCount())
	}
}

func TestCleanStreamCache_ExternalSwarmsTTLAndReaderProtection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tmp := t.TempDir()
	var mu sync.Mutex
	curTime := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curTime
	}

	// Spin up an offline plain anacrolix/torrent seeder hosting two tiny single-file v1 torrents.
	seederDir := filepath.Join(tmp, "seeder")
	if err := os.MkdirAll(seederDir, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	seederCfg := torrent.NewDefaultClientConfig()
	seederCfg.DataDir = seederDir
	seederCfg.DefaultStorage = newDownloadStorage(seederDir)
	seederCfg.SetListenAddr("127.0.0.1:0")
	seederCfg.NoDHT = true
	seederCfg.DisableTrackers = true
	seederCfg.DisablePEX = true
	seederCfg.DisableUTP = true
	seederCfg.DisableIPv6 = true
	seederCfg.DisableWebtorrent = true
	seederCfg.NoDefaultPortForwarding = true
	seederCfg.DisableAcceptRateLimiting = true
	seederCfg.Seed = true
	seederCfg.NoUpload = false
	seederCfg.Slogger = slog.New(slog.DiscardHandler)

	seeder, err := torrent.NewClient(seederCfg)
	if err != nil {
		t.Fatalf("seeder NewClient: %v", err)
	}
	defer seeder.Close()

	var seederAddr string
	for _, a := range seeder.ListenAddrs() {
		if tcp, ok := a.(*net.TCPAddr); ok {
			seederAddr = tcp.String()
			break
		}
	}

	seedFile := func(name string, size int) (string, string, []byte) {
		t.Helper()
		payload := make([]byte, size)
		_, _ = rand.Read(payload)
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
			t.Fatalf("bencode.Marshal: %v", err)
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
		return v1Hex, magnet, payload
	}

	h1, m1, p1 := seedFile("track1.flac", 32*1024)
	h2, m2, p2 := seedFile("track2.flac", 32*1024)

	id, _ := ppcrypto.GenerateIdentity("ext-gc", curTime, 0)
	auth, _ := NewAuthTransport(nil, AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(tmp, "manifests"),
		StreamCacheDir:       filepath.Join(tmp, "stream_cache"),
		Auth:                 auth,
		Groups:               &staticGroupProvider{groups: map[string]*GroupContext{}},
		Clock:                clock,
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: false,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
	})
	if err != nil {
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	defer func() { _ = engine.Close() }()

	if _, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: m1}, 0); err != nil {
		t.Fatalf("OpenExternalPublicStream 1: %v", err)
	}
	if _, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: m2}, 0); err != nil {
		t.Fatalf("OpenExternalPublicStream 2: %v", err)
	}

	// Read track1 completely then close reader (idle stream).
	r1, _, err := engine.OpenExternalStreamReader(ctx, h1, 0)
	if err != nil {
		t.Fatalf("OpenExternalStreamReader 1: %v", err)
	}
	got1, err := io.ReadAll(r1)
	_ = r1.Close()
	if err != nil || !bytes.Equal(got1, p1) {
		t.Fatalf("track1 mismatch: err=%v len=%d", err, len(got1))
	}

	// Open reader on track2 and keep it open (active reader protection).
	r2, _, err := engine.OpenExternalStreamReader(ctx, h2, 0)
	if err != nil {
		t.Fatalf("OpenExternalStreamReader 2: %v", err)
	}
	defer func() { _ = r2.Close() }()

	// Advance clock past TTL.
	mu.Lock()
	curTime = curTime.Add(20 * time.Minute)
	mu.Unlock()

	reclaimed, evicted, err := engine.CleanStreamCache(ctx, 10*time.Minute, 100<<20)
	if err != nil {
		t.Fatalf("CleanStreamCache: %v", err)
	}
	if evicted != 1 || reclaimed == 0 {
		t.Fatalf("expected 1 idle external swarm evicted with reclaimed > 0, got evicted=%d reclaimed=%d", evicted, reclaimed)
	}

	// Track 1 must be evicted from both memory and disk.
	if _, _, err := engine.OpenExternalStreamReader(ctx, h1, 0); !errors.Is(err, ErrExternalStreamNotFound) {
		t.Fatalf("expected ErrExternalStreamNotFound for evicted stream 1, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(tmp, "stream_cache", "external", h1)); !os.IsNotExist(err) {
		t.Fatalf("expected evicted external cache dir removed, stat err=%v", err)
	}

	// Track 2 must still be readable while its reader is active.
	got2, err := io.ReadAll(r2)
	if err != nil || !bytes.Equal(got2, p2) {
		t.Fatalf("active external stream 2 mismatch: err=%v len=%d", err, len(got2))
	}
	if engine.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must have 0 torrents, got %d", engine.PrivateTorrentCount())
	}
}
