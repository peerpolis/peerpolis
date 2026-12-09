package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestM27DiscographyAudioOnlyInspectAndSelectiveStreamGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	seederRoot := filepath.Join(t.TempDir(), "seeder-root")
	discogDir := filepath.Join(seederRoot, "Artist-Discography")
	for _, sub := range []string{"1998-AlbumOne", "2001-AlbumTwo"} {
		if err := os.MkdirAll(filepath.Join(discogDir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	albumTwoTrackData := bytes.Repeat([]byte("FLAC_ALBUM_TWO_DATA_"), 4096)
	fixtures := []struct {
		rel  string
		data []byte
	}{
		{"1998-AlbumOne/01-Alpha.flac", bytes.Repeat([]byte("ALBUM_ONE_TRACK_1_"), 2048)},
		{"1998-AlbumOne/cover.jpg", bytes.Repeat([]byte("JPG_COVER_BYTES_"), 1024)},
		{"2001-AlbumTwo/01-Beta.flac", albumTwoTrackData},
		{"2001-AlbumTwo/booklet.pdf", bytes.Repeat([]byte("PDF_BOOKLET_"), 1024)},
	}
	for _, fx := range fixtures {
		if err := os.WriteFile(filepath.Join(discogDir, fx.rel), fx.data, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	info := metainfo.Info{PieceLength: 32 * 1024}
	if err := info.BuildFromFilePath(discogDir); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode.Marshal: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()

	seeder, seederAddr := newPlainLocalBTClient(t, seederRoot)
	defer seeder.Close()

	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
	}
	seederTor, _, err := seeder.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("seeder AddTorrentSpec: %v", err)
	}
	<-seederTor.GotInfo()
	seederTor.VerifyDataContext(ctx)

	magnetURI := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=Artist-Discography&x.pe=%s", v1Hex, seederAddr)
	node := startExternalTestNode(t, "ext-m27-node", false)

	// 1. Inspect with AudioOnly=true omits .jpg/.pdf while keeping original FileIndex values and totals.
	inspectResp, err := node.client.InspectExternalTorrent(ctx, &pbv1.InspectExternalTorrentRequest{
		MagnetUri: magnetURI,
		TimeoutMs: 10000,
		AudioOnly: true,
	})
	if err != nil {
		t.Fatalf("InspectExternalTorrent(AudioOnly): %v", err)
	}
	if inspectResp.GetTotalFileCount() != 4 || inspectResp.GetAudioFileCount() != 2 {
		t.Fatalf("unexpected counts total=%d audio=%d", inspectResp.GetTotalFileCount(), inspectResp.GetAudioFileCount())
	}
	if len(inspectResp.GetFiles()) != 2 {
		t.Fatalf("got %d audio files, want 2: %+v", len(inspectResp.GetFiles()), inspectResp.GetFiles())
	}

	var betaIdx int32 = -1
	for _, f := range inspectResp.GetFiles() {
		if filepath.Base(f.GetPath()) == "01-Beta.flac" {
			betaIdx = f.GetFileIndex()
		}
	}
	if betaIdx < 0 {
		t.Fatalf("01-Beta.flac not found in AudioOnly inspect response: %+v", inspectResp.GetFiles())
	}

	// 2. OpenExternalPublicStream with AllowedFileIndices=[betaIdx] streams exact bytes cleanly.
	openResp, err := node.client.OpenExternalPublicStream(ctx, &pbv1.OpenExternalPublicStreamRequest{
		MagnetUri:          magnetURI,
		FileIndex:          betaIdx,
		AllowedFileIndices: []int32{betaIdx},
	})
	if err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}

	resp, err := http.Get(openResp.GetStreamUrl())
	if err != nil {
		t.Fatalf("HTTP GET stream: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status=%d err=%v", resp.StatusCode, err)
	}
	if sha256.Sum256(body) != sha256.Sum256(albumTwoTrackData) {
		t.Fatalf("stream body mismatch: len=%d want=%d", len(body), len(albumTwoTrackData))
	}
	// Verify seeder sent significantly less than the full discography (no albumOne / booklet pieces fetched).
	totalDisk := 0
	for _, fx := range fixtures {
		totalDisk += len(fx.data)
	}
	st := seederTor.Stats()
	written := st.BytesWrittenData.Int64()
	if written >= int64(totalDisk) {
		t.Fatalf("expected selective discography download (< %d full bytes), seeder wrote %d", totalDisk, written)
	}
}
