package data

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestM44LibrarySeedStorageBoundaryPiecesAreNotAdvertised(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "album")
	if err := os.MkdirAll(root, 0o750); err != nil {
		t.Fatalf("mkdir album: %v", err)
	}
	fileA := make([]byte, 24*1024)
	fileB := make([]byte, 24*1024)
	for i := range fileA {
		fileA[i] = byte((i*7 + 1) & 0xFF)
	}
	for i := range fileB {
		fileB[i] = byte((i*11 + 3) & 0xFF)
	}
	copy(fileA[:4], "fLaC")
	copy(fileB[:4], "fLaC")
	pathA := filepath.Join(root, "01.flac")
	pathB := filepath.Join(root, "02.flac")
	if err := os.WriteFile(pathA, fileA, 0o640); err != nil {
		t.Fatalf("write A: %v", err)
	}
	if err := os.WriteFile(pathB, fileB, 0o640); err != nil {
		t.Fatalf("write B: %v", err)
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(root); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	if info.NumPieces() != 3 {
		t.Fatalf("fixture pieces = %d, want 3", info.NumPieces())
	}

	// Only file 0 is held: piece 0 is wholly inside file 0, while piece 1
	// straddles the unheld sibling file 1 and must stay incomplete.
	partial := newLibraryBackedSeedStorage([]librarySeedFile{{
		FileIndex: 0, TorrentRelPath: "01.flac", AbsPath: pathA, Size: int64(len(fileA)),
	}})
	ti, err := partial.OpenTorrent(ctx, &info, metainfo.Hash{})
	if err != nil {
		t.Fatalf("OpenTorrent partial: %v", err)
	}
	if held := partial.heldPieces(); len(held) != 1 || held[0] != 0 {
		t.Fatalf("held pieces = %v, want [0]", held)
	}
	piece0 := ti.Piece(info.Piece(0))
	piece1 := ti.Piece(info.Piece(1))
	if c := piece0.Completion(); !c.Ok || c.Complete {
		t.Fatalf("piece0 initial completion = %+v, want known incomplete", c)
	}
	if c := piece1.Completion(); !c.Ok || c.Complete {
		t.Fatalf("boundary piece1 completion = %+v, want known incomplete", c)
	}
	buf := make([]byte, info.PieceLength)
	if n, err := piece0.ReadAt(buf, 0); err != nil || n != len(buf) || !bytes.Equal(buf, fileA[:info.PieceLength]) {
		t.Fatalf("piece0 read = n=%d err=%v", n, err)
	}
	if n, err := piece1.ReadAt(make([]byte, info.PieceLength), 0); err == nil || n != 0 {
		t.Fatalf("unheld boundary piece read = n=%d err=%v, want error", n, err)
	}
	if _, err := piece0.WriteAt([]byte("x"), 0); err == nil {
		t.Fatal("read-only library seed storage accepted a write")
	}
	if err := piece0.MarkComplete(); err != nil {
		t.Fatalf("MarkComplete held piece: %v", err)
	}
	if c := piece0.Completion(); !c.Ok || !c.Complete {
		t.Fatalf("piece0 completion after MarkComplete = %+v", c)
	}

	// With both sibling files held, the boundary piece is covered and reads
	// across both canonical files without copying them.
	full := newLibraryBackedSeedStorage([]librarySeedFile{
		{FileIndex: 0, TorrentRelPath: "01.flac", AbsPath: pathA, Size: int64(len(fileA))},
		{FileIndex: 1, TorrentRelPath: "02.flac", AbsPath: pathB, Size: int64(len(fileB))},
	})
	tif, err := full.OpenTorrent(ctx, &info, metainfo.Hash{})
	if err != nil {
		t.Fatalf("OpenTorrent full: %v", err)
	}
	if held := full.heldPieces(); len(held) != 3 {
		t.Fatalf("full held pieces = %v, want all 3", held)
	}
	piece1Full := tif.Piece(info.Piece(1))
	got := make([]byte, info.PieceLength)
	if n, err := piece1Full.ReadAt(got, 0); err != nil || n != len(got) {
		t.Fatalf("boundary piece read full = n=%d err=%v", n, err)
	}
	want := append(append([]byte(nil), fileA[info.PieceLength:]...), fileB[:int(info.PieceLength)-(len(fileA)-int(info.PieceLength))]...)
	if !bytes.Equal(got, want) {
		t.Fatal("boundary piece bytes did not stitch held canonical files")
	}
}

func TestM44PureV2LibrarySeedMountVerifiesPieceLayers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := newM44DataFixture(t, "m44-pure-v2")
	defer f.stop()

	payload := m44Payload(80*1024 + 19)
	albumDir := filepath.Join(t.TempDir(), "v2-album")
	if err := os.MkdirAll(albumDir, 0o750); err != nil {
		t.Fatalf("mkdir v2 album: %v", err)
	}
	if err := os.WriteFile(filepath.Join(albumDir, "track.flac"), payload, 0o640); err != nil {
		t.Fatalf("write v2 track: %v", err)
	}
	id, err := ppcrypto.GenerateIdentity("m44-pure-v2", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	res, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       albumDir,
		Title:           "V2 Album",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		GenerateHybrid:  false,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath pure v2: %v", err)
	}
	v2Hex := res.InfoHashV2.HexString()
	if res.HasV1 || len(v2Hex) != 64 || len(res.MetaInfo.PieceLayers) == 0 {
		t.Fatalf("expected pure v2 metainfo with piece layers: hasV1=%t v2=%q layers=%d",
			res.HasV1, v2Hex, len(res.MetaInfo.PieceLayers))
	}
	item := f.promotePayload(t, "track.flac", payload, library.OriginExternal)
	writeM44Manifest(t, f.node.swarm.manifestsDir, v2Hex, res.MetaInfoBytes)
	if err := f.lib.UpsertSeedLink(ctx, library.SeedLink{
		ContentID: item.ContentID, InfoHash: v2Hex, FileIndex: 0,
		TorrentRelPath: "track.flac", FileSize: int64(len(payload)),
		Origin: "external", Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSeedLink pure v2: %v", err)
	}
	if err := f.node.swarm.ReconcileLibraryExternalSeeds(ctx); err != nil {
		t.Fatalf("ReconcileLibraryExternalSeeds: %v", err)
	}
	m := f.mountedSeed(v2Hex)
	if m == nil {
		t.Fatal("pure v2 library seed mount missing")
	}
	if !m.torrent.Info().HasV2() || m.torrent.Info().HasV1() {
		t.Fatalf("mounted info not pure v2: %+v", m.torrent.Info())
	}
	waitM44Condition(t, 15*time.Second, "pure v2 pieces verified", func() bool {
		if m.torrent.BytesCompleted() != m.torrent.Length() {
			return false
		}
		for _, pi := range m.storage.heldPieces() {
			if !m.torrent.PieceState(pi).Complete {
				return false
			}
		}
		return true
	})
}
