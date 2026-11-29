package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/indexer"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestComputeStreamPiecePlan_EdgeCases(t *testing.T) {
	t.Parallel()

	const piece64K = 64 * 1024

	tests := []struct {
		name             string
		fileOffset       int64
		fileLength       int64
		pieceLength      int64
		torrentNumPieces int
		seekOffset       int64
		wantFile         PieceRange
		wantHead         PieceRange
		wantTail         PieceRange
		wantReadahead    PieceRange
	}{
		{
			name:             "empty file produces empty ranges",
			fileOffset:       0,
			fileLength:       0,
			pieceLength:      piece64K,
			torrentNumPieces: 10,
			seekOffset:       0,
			wantFile:         PieceRange{},
			wantHead:         PieceRange{},
			wantTail:         PieceRange{},
			wantReadahead:    PieceRange{},
		},
		{
			name:             "single-piece file clamps cleanly",
			fileOffset:       0,
			fileLength:       12 * 1024,
			pieceLength:      piece64K,
			torrentNumPieces: 1,
			seekOffset:       0,
			wantFile:         PieceRange{Begin: 0, End: 1},
			wantHead:         PieceRange{Begin: 0, End: 1},
			wantTail:         PieceRange{Begin: 0, End: 1},
			wantReadahead:    PieceRange{Begin: 0, End: 1},
		},
		{
			name:             "small file < 640 KiB clamps overlapping head and tail safely",
			fileOffset:       0,
			fileLength:       300 * 1024, // 5 pieces of 64 KiB
			pieceLength:      piece64K,
			torrentNumPieces: 5,
			seekOffset:       0,
			wantFile:         PieceRange{Begin: 0, End: 5},
			wantHead:         PieceRange{Begin: 0, End: 5},
			wantTail:         PieceRange{Begin: 2, End: 5}, // 300-128=172 KiB -> piece 2..5
			wantReadahead:    PieceRange{Begin: 0, End: 5},
		},
		{
			name:             "6 MiB large file head=512K tail=128K readahead=2M from 0",
			fileOffset:       0,
			fileLength:       6 * 1024 * 1024, // 96 pieces of 64 KiB
			pieceLength:      piece64K,
			torrentNumPieces: 96,
			seekOffset:       0,
			wantFile:         PieceRange{Begin: 0, End: 96},
			wantHead:         PieceRange{Begin: 0, End: 8},   // 512 KiB = 8 pieces
			wantTail:         PieceRange{Begin: 94, End: 96}, // 128 KiB = 2 pieces
			wantReadahead:    PieceRange{Begin: 0, End: 32},  // 2 MiB = 32 pieces
		},
		{
			name:             "6 MiB file mid-file seek repositions 2 MiB readahead",
			fileOffset:       0,
			fileLength:       6 * 1024 * 1024,
			pieceLength:      piece64K,
			torrentNumPieces: 96,
			seekOffset:       3 * 1024 * 1024, // piece 48
			wantFile:         PieceRange{Begin: 0, End: 96},
			wantHead:         PieceRange{Begin: 0, End: 8},
			wantTail:         PieceRange{Begin: 94, End: 96},
			wantReadahead:    PieceRange{Begin: 48, End: 80}, // 48..80 = 32 pieces (2 MiB)
		},
		{
			name:             "multi-file torrent non-zero offset clamps strictly inside target file",
			fileOffset:       10 * piece64K,   // starts at piece 10
			fileLength:       4 * 1024 * 1024, // 64 pieces (10..74)
			pieceLength:      piece64K,
			torrentNumPieces: 100,
			seekOffset:       3 * 1024 * 1024, // 48 pieces into file -> piece 58..74 (clamped at 74)
			wantFile:         PieceRange{Begin: 10, End: 74},
			wantHead:         PieceRange{Begin: 10, End: 18}, // 8 pieces
			wantTail:         PieceRange{Begin: 72, End: 74}, // 2 pieces
			wantReadahead:    PieceRange{Begin: 58, End: 74},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan := ComputeStreamPiecePlan(tc.fileOffset, tc.fileLength, tc.pieceLength, tc.torrentNumPieces, tc.seekOffset)
			if plan.File != tc.wantFile {
				t.Fatalf("File=%+v, want %+v", plan.File, tc.wantFile)
			}
			if plan.Head != tc.wantHead {
				t.Fatalf("Head=%+v, want %+v", plan.Head, tc.wantHead)
			}
			if plan.Tail != tc.wantTail {
				t.Fatalf("Tail=%+v, want %+v", plan.Tail, tc.wantTail)
			}
			if plan.Readahead != tc.wantReadahead {
				t.Fatalf("Readahead=%+v, want %+v", plan.Readahead, tc.wantReadahead)
			}
		})
	}
}

type staticGroupProvider struct {
	groups map[string]*GroupContext
}

func (p *staticGroupProvider) GetGroupContext(_ context.Context, groupID string) (*GroupContext, error) {
	g, ok := p.groups[groupID]
	if !ok {
		return nil, errors.New("unknown group")
	}
	return g, nil
}

type staticStreamCatalog struct {
	entries map[string]*StreamCatalogEntry
}

func (c *staticStreamCatalog) ResolveStreamFile(_ context.Context, groupID string, piecesRoot []byte) (*StreamCatalogEntry, error) {
	ent, ok := c.entries[groupID+"|"+string(piecesRoot)]
	if !ok {
		return nil, ErrStreamNotFound
	}
	return ent, nil
}

func TestOpenStream_LocalFastPathsAndAuthorization(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	now := time.Now().UTC()

	id, err := ppcrypto.GenerateIdentity("stream-unit", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	secret, _ := ppcrypto.GenerateGroupSecret()

	auth, err := NewAuthTransport(nil, AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	dedup, err := NewDedupStore(filepath.Join(tmp, "group_pool"))
	if err != nil {
		t.Fatalf("NewDedupStore: %v", err)
	}
	defer func() { _ = dedup.Close() }()

	// Create a real file and compute its BEP 52 pieces_root.
	payload := make([]byte, 48*1024)
	_, _ = rand.Read(payload)
	mountFile := filepath.Join(tmp, "track.flac")
	if err := os.WriteFile(mountFile, payload, 0o600); err != nil {
		t.Fatalf("write track: %v", err)
	}
	idxRes, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       mountFile,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath: %v", err)
	}
	root := idxRes.Manifest.Files[0].PiecesRoot

	groups := &staticGroupProvider{
		groups: map[string]*GroupContext{
			"grp-ok": {
				GroupID:     "grp-ok",
				Tier:        pbv1.GroupTier_GROUP_TIER_PRIVATE,
				GroupSecret: secret,
				Contract: &pbv1.GroupContract{
					AllowPublicSwarmBridge: false,
					DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
				},
			},
		},
	}
	catalog := &staticStreamCatalog{
		entries: map[string]*StreamCatalogEntry{
			"grp-ok|" + string(root): {
				Manifest:       idxRes.Manifest,
				ManifestID:     idxRes.Manifest.ManifestId,
				InfoHashV2:     idxRes.Manifest.InfoHashV2,
				PiecesRoot:     root,
				RelativePath:   "track.flac",
				FileName:       "track.flac",
				SizeBytes:      int64(len(payload)),
				MimeType:       "audio/flac",
				CreatedAt:      now.Unix(),
				Visibility:     pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
				LocalMountPath: mountFile,
			},
		},
	}

	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(tmp, "manifests"),
		StreamCacheDir:       filepath.Join(tmp, "stream_cache"),
		DedupStore:           dedup,
		Auth:                 auth,
		Groups:               groups,
		StreamCatalog:        catalog,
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

	// 1. Invalid pieces_root rejected.
	if _, _, err := engine.OpenStream(ctx, "grp-ok", []byte("short")); !errors.Is(err, ErrInvalidPiecesRoot) {
		t.Fatalf("expected ErrInvalidPiecesRoot, got %v", err)
	}
	// 2. Unauthorized group rejected.
	if _, _, err := engine.OpenStream(ctx, "grp-unjoined", root); !errors.Is(err, ErrUnauthorizedGroup) {
		t.Fatalf("expected ErrUnauthorizedGroup, got %v", err)
	}
	// 3. Unknown pieces_root in authorized group returns ErrStreamNotFound.
	missingRoot := sha256.Sum256([]byte("nope"))
	if _, _, err := engine.OpenStream(ctx, "grp-ok", missingRoot[:]); !errors.Is(err, ErrStreamNotFound) {
		t.Fatalf("expected ErrStreamNotFound, got %v", err)
	}

	// 4. Local ShareMount fast-path returns exact bytes with Source="mount".
	r, meta, err := engine.OpenStream(ctx, "grp-ok", root)
	if err != nil {
		t.Fatalf("OpenStream mount fast-path: %v", err)
	}
	if meta.Source != "mount" || meta.MimeType != "audio/flac" || meta.SizeBytes != int64(len(payload)) {
		_ = r.Close()
		t.Fatalf("unexpected meta: %+v", meta)
	}
	got, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("mount fast-path payload mismatch: err=%v len=%d", err, len(got))
	}

	// 5. DedupStore fast-path (when mount path is empty but DedupStore holds complete verified file).
	catalog.entries["grp-ok|"+string(root)].LocalMountPath = ""
	if err := dedup.RegisterReadOnlySource(root, mountFile, int64(len(payload))); err != nil {
		t.Fatalf("RegisterReadOnlySource: %v", err)
	}
	r2, meta2, err := engine.OpenStream(ctx, "grp-ok", root)
	if err != nil {
		t.Fatalf("OpenStream dedup fast-path: %v", err)
	}
	if meta2.Source != "dedup" {
		_ = r2.Close()
		t.Fatalf("expected Source=dedup, got %q", meta2.Source)
	}
	if _, err := r2.Seek(16*1024, io.SeekStart); err != nil {
		_ = r2.Close()
		t.Fatalf("Seek: %v", err)
	}
	tail, err := io.ReadAll(r2)
	_ = r2.Close()
	if err != nil || !bytes.Equal(tail, payload[16*1024:]) {
		t.Fatalf("dedup fast-path seek mismatch: err=%v len=%d", err, len(tail))
	}
}

func TestCleanStreamCache_TTLAndActiveReaderProtection(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	var mu sync.Mutex
	curTime := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curTime
	}

	id, _ := ppcrypto.GenerateIdentity("cache-gc", curTime, 0)
	secret, _ := ppcrypto.GenerateGroupSecret()
	auth, _ := NewAuthTransport(nil, AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})

	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(tmp, "manifests"),
		StreamCacheDir:       filepath.Join(tmp, "stream_cache"),
		Auth:                 auth,
		Groups:               &staticGroupProvider{groups: map[string]*GroupContext{"g1": {GroupID: "g1", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, GroupSecret: secret}}},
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

	// Create two ephemeral stream_cache swarms via ensureStreamSwarm.
	h1 := sha256.Sum256([]byte("stream-1"))
	h2 := sha256.Sum256([]byte("stream-2"))
	gctx := &GroupContext{GroupID: "g1", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, GroupSecret: secret}

	as1, err := engine.ensureStreamSwarm(ctx, gctx, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, &StreamCatalogEntry{
		InfoHashV2: h1[:], FileName: "s1.bin",
	})
	if err != nil {
		t.Fatalf("ensureStreamSwarm 1: %v", err)
	}
	as2, err := engine.ensureStreamSwarm(ctx, gctx, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, &StreamCatalogEntry{
		InfoHashV2: h2[:], FileName: "s2.bin",
	})
	if err != nil {
		t.Fatalf("ensureStreamSwarm 2: %v", err)
	}
	_ = os.WriteFile(filepath.Join(as1.streamCacheDir, "chunk.bin"), make([]byte, 4096), 0o640)
	_ = os.WriteFile(filepath.Join(as2.streamCacheDir, "chunk.bin"), make([]byte, 4096), 0o640)

	// Release reader on as1 (idle), keep reader active on as2 (streamReaders == 1).
	engine.releaseStreamReader(as1, nil)

	// Advance clock past 10m TTL.
	mu.Lock()
	curTime = curTime.Add(15 * time.Minute)
	mu.Unlock()

	reclaimed, evicted, err := engine.CleanStreamCache(ctx, 10*time.Minute, 100<<20)
	if err != nil {
		t.Fatalf("CleanStreamCache: %v", err)
	}
	if evicted != 1 || reclaimed != 4096 {
		t.Fatalf("expected 1 idle swarm evicted (4096 bytes), got evicted=%d reclaimed=%d", evicted, reclaimed)
	}
	if _, err := os.Stat(as1.streamCacheDir); !os.IsNotExist(err) {
		t.Fatalf("expected idle stream_cache dir removed, stat err=%v", err)
	}
	// Active stream as2 MUST remain untouched.
	if _, err := engine.SwarmHealth(ctx, "g1", h2[:]); err != nil {
		t.Fatalf("active stream swarm as2 must not be evicted: %v", err)
	}
}
