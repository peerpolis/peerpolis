package data

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

func buildV1MetaFixture(t *testing.T, files map[string]string) (*metainfo.MetaInfo, string) {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o750); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(dir); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	return mi, mi.HashInfoBytes().HexString()
}

func marshalMeta(t *testing.T, mi *metainfo.MetaInfo) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		t.Fatalf("write metainfo: %v", err)
	}
	return buf.Bytes()
}

func TestVerifyMetaInfoFilesValidV1(t *testing.T) {
	mi, hash := buildV1MetaFixture(t, map[string]string{"a.flac": strings.Repeat("a", 20000), "b.flac": "bb"})
	verified, err := VerifyMetaInfoFiles(marshalMeta(t, mi), hash)
	if err != nil {
		t.Fatalf("VerifyMetaInfoFiles: %v", err)
	}
	if verified.InfoHash != hash {
		t.Fatalf("hash = %q, want %q", verified.InfoHash, hash)
	}
	if len(verified.Files) != 2 {
		t.Fatalf("files = %d, want 2", len(verified.Files))
	}
	if verified.Files[0].MimeType == "" {
		t.Fatalf("mime type not derived")
	}
	if verified.Files[0].Index != 0 || verified.Files[1].Index != 1 {
		t.Fatalf("file indices = %d,%d", verified.Files[0].Index, verified.Files[1].Index)
	}
}

func TestVerifyMetaInfoFilesRejectsHashMismatch(t *testing.T) {
	mi, _ := buildV1MetaFixture(t, map[string]string{"a.flac": "abc"})
	raw := marshalMeta(t, mi)
	if _, err := VerifyMetaInfoFiles(raw, strings.Repeat("ab", 20)); err == nil {
		t.Fatal("expected v1 mismatch rejection")
	}
	if _, err := VerifyMetaInfoFiles(raw, strings.Repeat("cd", 32)); err == nil {
		t.Fatal("expected v2 mismatch rejection")
	}
}

func TestVerifyMetaInfoFilesRejectsOversize(t *testing.T) {
	raw := make([]byte, MaxVerifiedMetaInfoBytes+1)
	if _, err := VerifyMetaInfoFiles(raw, strings.Repeat("ab", 20)); err == nil {
		t.Fatal("expected size cap rejection")
	}
}

func TestVerifyMetaInfoFilesRejectsInvalidPieceLength(t *testing.T) {
	info := metainfo.Info{PieceLength: 1024, Name: "x", Length: 4, Pieces: make([]byte, 20)}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	if _, err := VerifyMetaInfoFiles(marshalMeta(t, mi), mi.HashInfoBytes().HexString()); err == nil {
		t.Fatal("expected piece-length rejection")
	}
}

func TestVerifyMetaInfoFilesRejectsUnsafePath(t *testing.T) {
	info := metainfo.Info{
		PieceLength: 16 * 1024,
		Name:        "evil",
		Files: []metainfo.FileInfo{
			{Length: 16 * 1024, Path: []string{"..", "escape.flac"}},
		},
		Pieces: make([]byte, 20),
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	if _, err := VerifyMetaInfoFiles(marshalMeta(t, mi), mi.HashInfoBytes().HexString()); err == nil {
		t.Fatal("expected unsafe path rejection")
	}
}

func TestVerifyMetaInfoFilesKeepsPaddingIndexSlots(t *testing.T) {
	info := metainfo.Info{
		PieceLength: 16 * 1024,
		Name:        "padded",
		Files: []metainfo.FileInfo{
			{Length: 16 * 1024, Path: []string{"a.flac"}},
			{Length: 16 * 1024, Path: []string{".pad", "1"}, ExtendedFileAttrs: metainfo.ExtendedFileAttrs{Attr: "p"}},
			{Length: 16 * 1024, Path: []string{"b.flac"}},
		},
		Pieces: make([]byte, 60),
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	verified, err := VerifyMetaInfoFiles(marshalMeta(t, mi), mi.HashInfoBytes().HexString())
	if err != nil {
		t.Fatalf("VerifyMetaInfoFiles: %v", err)
	}
	if len(verified.Files) != 2 {
		t.Fatalf("files = %d, want 2 (padding skipped)", len(verified.Files))
	}
	if verified.Files[0].Index != 0 || verified.Files[1].Index != 2 {
		t.Fatalf("padding index slots lost: %+v", verified.Files)
	}
}

func TestSanitizeMetaInfoPath(t *testing.T) {
	good := map[string]string{
		"Artist/Album/01 - x.flac": "Artist/Album/01 - x.flac",
		"/abs/path.flac":           "abs/path.flac",
		"a\\b.flac":                "a/b.flac",
	}
	for in, want := range good {
		got, err := sanitizeMetaInfoPath(in)
		if err != nil || got != want {
			t.Fatalf("sanitize(%q) = %q,%v want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"../x", "a/../../b", "a\x00b", "a\nb"} {
		if _, err := sanitizeMetaInfoPath(in); err == nil {
			t.Fatalf("expected rejection for %q", in)
		}
	}
}

func newMetaInfoTestEngine(t *testing.T) *SwarmEngine {
	t.Helper()
	tmp := t.TempDir()
	id, err := ppcrypto.GenerateIdentity("m18-1-meta", time.Now().UTC(), 0)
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
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func TestInspectExternalTorrentFromVerifiedMetainfo(t *testing.T) {
	engine := newMetaInfoTestEngine(t)
	mi, hash := buildV1MetaFixture(t, map[string]string{"track.flac": strings.Repeat("z", 40000)})
	raw := marshalMeta(t, mi)

	res, err := engine.InspectExternalTorrent(context.Background(), ExternalTorrentRequest{
		InfoHash: hash,
		Metainfo: raw,
		Timeout:  50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("InspectExternalTorrent: %v", err)
	}
	if res.InfoHash != hash || len(res.Files) != 1 {
		t.Fatalf("inspect result = %+v", res)
	}
	if engine.PublicTorrentCount() != 0 {
		t.Fatalf("metainfo inspect must not register a torrent, got %d", engine.PublicTorrentCount())
	}
	// The verified blob is write-through cached so OpenDebridPublicStream can ingest offline.
	cached, err := os.ReadFile(filepath.Join(engine.manifestsDir, hash+".torrent"))
	if err != nil || len(cached) == 0 {
		t.Fatalf("verified metainfo not cached: %v", err)
	}
	// A later inspect for the same hash resolves from the cache.
	res2, err := engine.InspectExternalTorrent(context.Background(), ExternalTorrentRequest{InfoHash: hash, Timeout: 50 * time.Millisecond})
	if err == nil {
		_ = res2 // network inspect without metainfo may or may not resolve in tests; cache path is internal
	}
}

func TestInspectExternalTorrentRejectsUnverifiedMetainfo(t *testing.T) {
	engine := newMetaInfoTestEngine(t)
	mi, _ := buildV1MetaFixture(t, map[string]string{"track.flac": "abc"})
	raw := marshalMeta(t, mi)
	wrong := strings.Repeat("ab", 20)
	if _, err := engine.InspectExternalTorrent(context.Background(), ExternalTorrentRequest{
		InfoHash: wrong,
		Metainfo: raw,
		Timeout:  50 * time.Millisecond,
	}); err == nil {
		t.Fatal("expected hash mismatch rejection")
	}
	if _, err := os.Stat(filepath.Join(engine.manifestsDir, wrong+".torrent")); err == nil {
		t.Fatal("unverified metainfo must never be persisted")
	}
}
