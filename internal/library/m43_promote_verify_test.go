package library

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/anacrolix/torrent/merkle"
)

func writeM43Staged(t *testing.T, svc *Service, id, name string, data []byte, hintSize int64) string {
	t.Helper()
	hint := StageHint{TransferID: id, Name: name, MIME: "audio/flac"}
	if hintSize >= 0 {
		hint.SizeBytes = hintSize
	}
	stage, err := svc.StageReserve(context.Background(), hint)
	if err != nil {
		t.Fatalf("stage reserve %s: %v", id, err)
	}
	path := filepath.Join(stage.Dir, name)
	if err := os.WriteFile(path, data, 0o640); err != nil {
		t.Fatalf("write staged %s: %v", name, err)
	}
	return path
}

func TestM43PromoteRejectsPiecesRootMismatchAndCorruptAudio(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	validAudio := append([]byte("fLaC"), bytes.Repeat([]byte{0x42}, 17*1024)...)

	t.Run("pieces root mismatch rejects and discards staged file", func(t *testing.T) {
		staged := writeM43Staged(t, f.svc, "m43-root-mismatch", "track.flac", validAudio, int64(len(validAudio)))
		wrongRoot := bytes.Repeat([]byte{0xAA}, 32)
		_, err := f.svc.Promote(ctx, "m43-root-mismatch", TrackMeta{
			Artist: "Artist", Album: "Album", Title: "Track", MIME: "audio/flac",
		}, Source{
			Kind: OriginTorrent, RelPath: "track.flac", PiecesRoot: wrongRoot,
		})
		if !errors.Is(err, ErrPiecesRootMismatch) {
			t.Fatalf("Promote error = %v, want ErrPiecesRootMismatch", err)
		}
		if _, statErr := os.Stat(staged); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("staged file survived pieces-root mismatch: %v", statErr)
		}
		stats, serr := f.svc.Stats(ctx)
		if serr != nil {
			t.Fatal(serr)
		}
		if stats.Items != 0 || countMediaFiles(t, f.root) != 0 {
			t.Fatalf("mismatched file entered library: stats=%+v files=%d", stats, countMediaFiles(t, f.root))
		}
	})

	t.Run("matching pieces root promotes", func(t *testing.T) {
		root := testPiecesRootForBytes(validAudio)
		id := "m43-root-match"
		writeM43Staged(t, f.svc, id, "match.flac", validAudio, int64(len(validAudio)))
		it, err := f.svc.Promote(ctx, id, TrackMeta{
			Artist: "Artist", Album: "Album", Title: "Match", MIME: "audio/flac",
		}, Source{
			Kind: OriginTorrent, RelPath: "match.flac", PiecesRoot: root,
		})
		if err != nil {
			t.Fatalf("Promote with matching root: %v", err)
		}
		if !bytes.Equal(it.PiecesRoot, root) {
			t.Fatalf("stored pieces root = %x, want %x", it.PiecesRoot, root)
		}
	})

	corruptCases := []struct {
		name string
		data []byte
	}{
		{name: "all zero", data: make([]byte, 8192)},
		{name: "html error page", data: []byte("<!DOCTYPE html><html><body>upstream error</body></html>")},
		{name: "xml error page", data: []byte("<?xml version=\"1.0\"?><error>broken</error>")},
		{name: "invalid flac header", data: bytes.Repeat([]byte{'X'}, 8192)},
	}
	for i, tc := range corruptCases {
		tc := tc
		t.Run("corrupt/"+tc.name, func(t *testing.T) {
			id := "m43-corrupt-" + string(rune('a'+i))
			staged := writeM43Staged(t, f.svc, id, "bad.flac", tc.data, int64(len(tc.data)))
			_, err := f.svc.Promote(ctx, id, TrackMeta{
				Artist: "Artist", Album: "Album", Title: "Bad", MIME: "audio/flac",
			}, Source{Kind: OriginTorrent, RelPath: "bad.flac"})
			if !errors.Is(err, ErrCorruptMedia) {
				t.Fatalf("Promote error = %v, want ErrCorruptMedia", err)
			}
			if _, statErr := os.Stat(staged); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("corrupt staged file survived rejection: %v", statErr)
			}
		})
	}

	t.Run("expected stage size mismatch", func(t *testing.T) {
		id := "m43-size-mismatch"
		staged := writeM43Staged(t, f.svc, id, "sized.flac", validAudio, int64(len(validAudio)+10))
		_, err := f.svc.Promote(ctx, id, TrackMeta{
			Artist: "Artist", Album: "Album", Title: "Size", MIME: "audio/flac",
		}, Source{Kind: OriginTorrent, RelPath: "sized.flac"})
		if !errors.Is(err, ErrSizeMismatch) {
			t.Fatalf("Promote error = %v, want ErrSizeMismatch", err)
		}
		if _, statErr := os.Stat(staged); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("size-mismatched staged file survived rejection: %v", statErr)
		}
	})
}

func bytesToHex(b []byte) string {
	const hexdigits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = hexdigits[v>>4]
		out[i*2+1] = hexdigits[v&0x0f]
	}
	return string(out)
}

func TestM43IdentityAndPiecesRootMatchesBEP52(t *testing.T) {
	// 2.5 blocks => padded to 4 leaves with zero hashes per BEP 52.
	data := make([]byte, merkle.BlockSize*2+merkle.BlockSize/2)
	for i := range data {
		data[i] = byte((i*37 + 11) & 0xFF)
	}
	path := filepath.Join(t.TempDir(), "multi.flac")
	if err := os.WriteFile(path, append([]byte("fLaC"), data...), 0o640); err != nil {
		t.Fatal(err)
	}
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	wantRoot := testPiecesRootForBytes(full)
	contentID, size, root, err := IdentityAndPiecesRoot(path, true)
	if err != nil {
		t.Fatalf("IdentityAndPiecesRoot: %v", err)
	}
	if int64(len(full)) != size {
		t.Fatalf("size = %d, want %d", size, len(full))
	}
	if !bytes.Equal(root[:], wantRoot) {
		t.Fatalf("pieces root = %x, want %x", root[:], wantRoot)
	}
	if contentID != sha256ContentID(full) {
		t.Fatalf("content id = %q", contentID)
	}
}

func sha256ContentID(data []byte) string {
	sum := sha256.Sum256(data)
	return ContentIDPrefix + bytesToHex(sum[:])
}

func TestM43AudioContainerValidationHeaders(t *testing.T) {
	dir := t.TempDir()
	pad := bytes.Repeat([]byte{0x7f}, 1024)
	withPad := func(prefix ...byte) []byte {
		return append(append([]byte(nil), prefix...), pad...)
	}
	cases := []struct {
		name string
		mime string
		file string
		data []byte
		ok   bool
	}{
		{name: "flac", mime: "audio/flac", file: "a.flac", data: withPad([]byte("fLaC")...), ok: true},
		{name: "flac id3", mime: "audio/flac", file: "b.flac", data: withPad([]byte("ID3\x04\x00\x00\x00\x00\x00\x00fLaC")...), ok: true},
		{name: "ogg", mime: "audio/ogg", file: "c.ogg", data: withPad([]byte("OggS")...), ok: true},
		{name: "mp4", mime: "audio/mp4", file: "d.m4a", data: withPad(0, 0, 0, 24, 'f', 't', 'y', 'p'), ok: true},
		{name: "webm", mime: "audio/webm", file: "e.webm", data: withPad(0x1A, 0x45, 0xDF, 0xA3), ok: true},
		{name: "wav", mime: "audio/wav", file: "f.wav", data: withPad([]byte("RIFF\x00\x00\x00\x00WAVE")...), ok: true},
		{name: "aiff", mime: "audio/aiff", file: "g.aiff", data: withPad([]byte("FORM\x00\x00\x00\x00AIFF")...), ok: true},
		{name: "mp3 id3", mime: "audio/mpeg", file: "h.mp3", data: withPad([]byte("ID3\x04")...), ok: true},
		{name: "mp3 sync", mime: "audio/mpeg", file: "i.mp3", data: withPad(0xFF, 0xFB, 0x90, 0x64), ok: true},
		{name: "bad wav", mime: "audio/wav", file: "j.wav", data: bytes.Repeat([]byte{1}, 1024), ok: false},
		{name: "bad ogg", mime: "audio/ogg", file: "k.ogg", data: bytes.Repeat([]byte{2}, 1024), ok: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, tc.file)
			if err := os.WriteFile(path, tc.data, 0o640); err != nil {
				t.Fatal(err)
			}
			err := ValidateAudioFileIntegrity(path, tc.mime, tc.file)
			if tc.ok && err != nil {
				t.Fatalf("ValidateAudioFileIntegrity: %v", err)
			}
			if !tc.ok && !errors.Is(err, ErrCorruptMedia) {
				t.Fatalf("ValidateAudioFileIntegrity error = %v, want ErrCorruptMedia", err)
			}
		})
	}
}
