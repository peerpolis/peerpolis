package archive

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

// zipFixtureEntry describes one entry created with zip.Writer.CreateHeader.
type zipFixtureEntry struct {
	name   string
	body   []byte
	stored bool
	mode   os.FileMode
}

// zipRawFixtureEntry describes one entry created with zip.Writer.CreateRaw, which
// lets a test declare arbitrary (possibly lying) sizes and CRC values.
type zipRawFixtureEntry struct {
	name             string
	body             []byte
	compressedSize   uint64
	uncompressedSize uint64
	crc              uint32
	mode             os.FileMode
}

// zipWriteFixture writes a synthetic ZIP file and returns its path.
func zipWriteFixture(t *testing.T, dir string, entries []zipFixtureEntry) string {
	t.Helper()
	zipPath := filepath.Join(dir, "fixture.zip")
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create fixture zip: %v", err)
	}
	zw := zip.NewWriter(f)
	for _, e := range entries {
		h := &zip.FileHeader{Name: e.name}
		if e.stored {
			h.Method = zip.Store
		} else {
			h.Method = zip.Deflate
		}
		mode := e.mode
		if mode == 0 {
			mode = 0o644
		}
		h.SetMode(mode)
		w, err := zw.CreateHeader(h)
		if err != nil {
			t.Fatalf("create fixture entry %q: %v", e.name, err)
		}
		if _, err := w.Write(e.body); err != nil {
			t.Fatalf("write fixture entry %q: %v", e.name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close fixture zip: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close fixture file: %v", err)
	}
	return zipPath
}

// zipWriteRawFixture writes a synthetic ZIP whose central directory may declare
// sizes/CRC values that do not match the stored bytes.
func zipWriteRawFixture(t *testing.T, dir string, entries []zipRawFixtureEntry) string {
	t.Helper()
	zipPath := filepath.Join(dir, "raw-fixture.zip")
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatalf("create raw fixture zip: %v", err)
	}
	zw := zip.NewWriter(f)
	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			mode = 0o644
		}
		h := &zip.FileHeader{
			Name:               e.name,
			Method:             zip.Store,
			CRC32:              e.crc,
			CompressedSize64:   e.compressedSize,
			UncompressedSize64: e.uncompressedSize,
		}
		h.SetMode(mode)
		w, err := zw.CreateRaw(h)
		if err != nil {
			t.Fatalf("create raw fixture entry %q: %v", e.name, err)
		}
		if _, err := w.Write(e.body); err != nil {
			t.Fatalf("write raw fixture entry %q: %v", e.name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close raw fixture zip: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close raw fixture file: %v", err)
	}
	return zipPath
}

func zipTestDest(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "extract")
}

func zipTestRequireIs(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want errors.Is(err, %v)", err, target)
	}
}

func zipTestRequireEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read destination dir %q: %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("destination dir %q is not empty: %v", dir, names)
	}
}

func TestExtractZIPNormal(t *testing.T) {
	dest := zipTestDest(t)
	srcDir := t.TempDir()
	flacBody := []byte("fLaC-fake-flac-bytes")
	mp3Body := bytes.Repeat([]byte("mp3-data;"), 128)
	coverBody := []byte{0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46}
	zipPath := zipWriteFixture(t, srcDir, []zipFixtureEntry{
		{name: "Album/track01.flac", body: flacBody, stored: true},
		{name: "Album/Disc 1/track02.mp3", body: mp3Body},
		{name: "Album/cover.jpg", body: coverBody, stored: true},
	})

	res, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if res.Skipped != 0 {
		t.Errorf("Skipped = %d, want 0", res.Skipped)
	}
	if len(res.Warnings) != 0 {
		t.Errorf("Warnings = %v, want none", res.Warnings)
	}
	wantOrder := []string{"Album/Disc 1/track02.mp3", "Album/cover.jpg", "Album/track01.flac"}
	if len(res.Files) != len(wantOrder) {
		t.Fatalf("Files = %d, want %d: %+v", len(res.Files), len(wantOrder), res.Files)
	}
	bodies := map[string][]byte{
		"Album/track01.flac":       flacBody,
		"Album/Disc 1/track02.mp3": mp3Body,
		"Album/cover.jpg":          coverBody,
	}
	formats := map[string]string{
		"Album/track01.flac":       "flac",
		"Album/Disc 1/track02.mp3": "mp3",
		"Album/cover.jpg":          "jpeg",
	}
	mimes := map[string]string{
		"Album/track01.flac":       "audio/flac",
		"Album/Disc 1/track02.mp3": "audio/mpeg",
		"Album/cover.jpg":          "image/jpeg",
	}
	for i, rec := range res.Files {
		if rec.RelPath != wantOrder[i] {
			t.Errorf("Files[%d].RelPath = %q, want %q", i, rec.RelPath, wantOrder[i])
		}
		if strings.Contains(rec.RelPath, "\\") {
			t.Errorf("RelPath %q contains a backslash", rec.RelPath)
		}
		if !filepath.IsAbs(rec.AbsPath) {
			t.Errorf("AbsPath %q is not absolute", rec.AbsPath)
		}
		relToDest, relErr := filepath.Rel(dest, rec.AbsPath)
		if relErr != nil || strings.HasPrefix(relToDest, "..") {
			t.Errorf("AbsPath %q escapes destination %q", rec.AbsPath, dest)
		}
		got, readErr := os.ReadFile(rec.AbsPath)
		if readErr != nil {
			t.Fatalf("read extracted %q: %v", rec.RelPath, readErr)
		}
		want := bodies[rec.RelPath]
		if !bytes.Equal(got, want) {
			t.Errorf("content of %q = %q, want %q", rec.RelPath, got, want)
		}
		if rec.SizeBytes != int64(len(want)) {
			t.Errorf("SizeBytes(%q) = %d, want %d", rec.RelPath, rec.SizeBytes, len(want))
		}
		wantCRC := fmt.Sprintf("%08x", crc32.ChecksumIEEE(want))
		if rec.CRC32 != wantCRC {
			t.Errorf("CRC32(%q) = %q, want %q", rec.RelPath, rec.CRC32, wantCRC)
		}
		if rec.Format != formats[rec.RelPath] {
			t.Errorf("Format(%q) = %q, want %q", rec.RelPath, rec.Format, formats[rec.RelPath])
		}
		if rec.MimeType != mimes[rec.RelPath] {
			t.Errorf("MimeType(%q) = %q, want %q", rec.RelPath, rec.MimeType, mimes[rec.RelPath])
		}
		if runtime.GOOS != "windows" {
			info, statErr := os.Stat(rec.AbsPath)
			if statErr != nil {
				t.Fatalf("stat extracted %q: %v", rec.RelPath, statErr)
			}
			if perm := info.Mode().Perm(); perm&0o600 != 0o600 || perm&0o111 != 0 {
				t.Errorf("file mode(%q) = %o, want owner rw and no execute", rec.RelPath, perm)
			}
			dirInfo, statErr := os.Stat(filepath.Dir(rec.AbsPath))
			if statErr != nil {
				t.Fatalf("stat extracted parent: %v", statErr)
			}
			if perm := dirInfo.Mode().Perm(); perm&0o700 != 0o700 || perm&0o002 != 0 {
				t.Errorf("dir mode(%q) = %o, want owner rwx and no world write", filepath.Dir(rec.RelPath), perm)
			}
		}
	}
}

func TestExtractZIPRejectsUnsafeNames(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"parent traversal", "../evil.flac"},
		{"nested traversal", "Album/../../evil.flac"},
		{"mid-path traversal", "Album/../../evil.flac"},
		{"absolute path", "/etc/evil.flac"},
		{"absolute double slash", "//server/evil.flac"},
		{"backslash traversal", "Album\\..\\..\\evil.flac"},
		{"backslash separator", "Album\\track.flac"},
		{"drive letter absolute", "C:/Windows/evil.flac"},
		{"drive letter relative", "c:evil.flac"},
		{"NUL byte", "bad\x00name.flac"},
		{"newline", "bad\nname.flac"},
		{"delete control", "bad\x7fname.flac"},
		{"dot file name", "."},
		{"bare parent", ".."},
		{"empty name", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := zipTestDest(t)
			zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
				{name: tc.raw, body: []byte("payload")},
			})
			_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
			zipTestRequireIs(t, err, ErrZipUnsafeEntry)
			zipTestRequireEmptyDir(t, dest)
		})
	}
}

func TestExtractZIPRejectsInvalidUTF8Name(t *testing.T) {
	srcDir := t.TempDir()
	zipPath := zipWriteFixture(t, srcDir, []zipFixtureEntry{
		{name: "bad?.flac", body: []byte("payload")},
	})
	data, err := os.ReadFile(zipPath)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	// Same length replacement so every header stays structurally valid while the
	// name becomes invalid UTF-8.
	mutated := bytes.ReplaceAll(data, []byte("bad?.flac"), []byte("bad\xff.flac"))
	if bytes.Equal(mutated, data) {
		t.Fatal("fixture name was not replaced")
	}
	if err := os.WriteFile(zipPath, mutated, 0o600); err != nil {
		t.Fatalf("rewrite fixture: %v", err)
	}
	dest := zipTestDest(t)
	_, err = ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	zipTestRequireIs(t, err, ErrZipUnsafeEntry)
	zipTestRequireEmptyDir(t, dest)
}

func TestExtractZIPRejectsNonRegularEntries(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink fixtures need a POSIX host")
	}
	t.Run("symlink", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "link.flac", body: []byte("../../etc/passwd"), stored: true, mode: os.ModeSymlink | 0o777},
		})
		_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipUnsafeEntry)
		zipTestRequireEmptyDir(t, dest)
	})
	t.Run("device", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "dev.flac", body: []byte("device"), stored: true, mode: os.ModeDevice | 0o644},
		})
		_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipUnsafeEntry)
		zipTestRequireEmptyDir(t, dest)
	})
}

func TestExtractZIPRejectsDuplicateNames(t *testing.T) {
	t.Run("exact duplicate", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "Album/track.flac", body: []byte("one")},
			{name: "Album/track.flac", body: []byte("two")},
		})
		_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipUnsafeEntry)
	})
	t.Run("case-folded duplicate", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "Album/Track.flac", body: []byte("one")},
			{name: "Album/track.flac", body: []byte("two")},
		})
		_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipUnsafeEntry)
	})
}

func TestExtractZIPEnforcesCaps(t *testing.T) {
	t.Run("entry count", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "a.flac", body: []byte("a")},
			{name: "b.flac", body: []byte("b")},
			{name: "c.flac", body: []byte("c")},
			{name: "d.flac", body: []byte("d")},
		})
		opts := DefaultExtractOptions()
		opts.MaxEntries = 3
		_, err := ExtractZIP(context.Background(), zipPath, dest, opts)
		zipTestRequireIs(t, err, ErrZipTooManyEntries)
	})
	t.Run("central directory", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "one-long-name.flac", body: []byte("one")},
			{name: "two-long-name.flac", body: []byte("two")},
			{name: "three-long-name.flac", body: []byte("three")},
		})
		opts := DefaultExtractOptions()
		opts.MaxCentralDirBytes = 100
		_, err := ExtractZIP(context.Background(), zipPath, dest, opts)
		zipTestRequireIs(t, err, ErrZipCentralDirTooLarge)
	})
	t.Run("per file", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "big.flac", body: bytes.Repeat([]byte("x"), 2048)},
		})
		opts := DefaultExtractOptions()
		opts.MaxFileBytes = 1024
		_, err := ExtractZIP(context.Background(), zipPath, dest, opts)
		zipTestRequireIs(t, err, ErrZipEntryTooLarge)
	})
	t.Run("total", func(t *testing.T) {
		dest := zipTestDest(t)
		body := bytes.Repeat([]byte("y"), 1000)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "a.flac", body: body},
			{name: "b.flac", body: body},
			{name: "c.flac", body: body},
		})
		opts := DefaultExtractOptions()
		opts.MaxFileBytes = 2000
		opts.MaxTotalBytes = 2500
		_, err := ExtractZIP(context.Background(), zipPath, dest, opts)
		zipTestRequireIs(t, err, ErrZipTotalTooLarge)
	})
	t.Run("compression ratio", func(t *testing.T) {
		dest := zipTestDest(t)
		body := bytes.Repeat([]byte("zero"), 32)
		zipPath := zipWriteRawFixture(t, t.TempDir(), []zipRawFixtureEntry{{
			name:             "bomb.flac",
			body:             body,
			compressedSize:   uint64(len(body)),
			uncompressedSize: 1 << 30, // declared ~1 GiB from 128 stored bytes
			crc:              crc32.ChecksumIEEE(body),
		}})
		_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipCompressionBomb)
		zipTestRequireEmptyDir(t, dest)
	})
	t.Run("depth", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "a/b/c/track.flac", body: []byte("payload")},
		})
		opts := DefaultExtractOptions()
		opts.MaxDepth = 2
		_, err := ExtractZIP(context.Background(), zipPath, dest, opts)
		zipTestRequireIs(t, err, ErrZipUnsafeEntry)
	})
}

func TestExtractZIPDeclaredSizeMismatch(t *testing.T) {
	body := []byte("12345")
	zipPath := zipWriteRawFixture(t, t.TempDir(), []zipRawFixtureEntry{{
		name:             "short.flac",
		body:             body,
		compressedSize:   uint64(len(body)),
		uncompressedSize: 100, // lies: more bytes declared than stored
		crc:              crc32.ChecksumIEEE(body),
	}})
	dest := zipTestDest(t)
	_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	zipTestRequireIs(t, err, ErrZipSizeMismatch)
	zipTestRequireEmptyDir(t, dest)
}

func TestExtractZIPChecksumMismatch(t *testing.T) {
	body := []byte("checksum-payload")
	zipPath := zipWriteRawFixture(t, t.TempDir(), []zipRawFixtureEntry{{
		name:             "bad.flac",
		body:             body,
		compressedSize:   uint64(len(body)),
		uncompressedSize: uint64(len(body)),
		crc:              crc32.ChecksumIEEE(body) ^ 0xffffffff,
	}})
	dest := zipTestDest(t)
	_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	zipTestRequireIs(t, err, ErrZipChecksum)
	zipTestRequireEmptyDir(t, dest)
}

func TestExtractZIPMediaFilter(t *testing.T) {
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "Album/track.flac", body: []byte("flac")},
		{name: "Album/cover.jpg", body: []byte("jpg")},
		{name: "Album/playlist.m3u", body: []byte("#EXTM3U\n")},
		{name: "Album/notes.txt", body: []byte("notes")},
		{name: "Album/meta.xml", body: []byte("<xml/>")},
		{name: "Album/inner.zip", body: []byte("PK")},
		{name: "Album/info.nfo", body: []byte("nfo")},
	})
	dest := zipTestDest(t)
	res, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	var got []string
	for _, f := range res.Files {
		got = append(got, f.RelPath)
	}
	want := []string{"Album/cover.jpg", "Album/playlist.m3u", "Album/track.flac"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("extracted = %v, want %v", got, want)
	}
	if res.Skipped != 4 {
		t.Errorf("Skipped = %d, want 4", res.Skipped)
	}
	if len(res.Warnings) != 1 || !strings.Contains(res.Warnings[0], "inner.zip") {
		t.Errorf("Warnings = %v, want one nested-ZIP warning", res.Warnings)
	}
	for _, skipped := range []string{"notes.txt", "meta.xml", "inner.zip", "info.nfo"} {
		if _, statErr := os.Stat(filepath.Join(dest, "Album", skipped)); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("skipped entry %q exists (err=%v)", skipped, statErr)
		}
	}
}

func TestExtractZIPMediaOnlyDisabled(t *testing.T) {
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "Album/picture.txt", body: []byte("text")},
		{name: "Album/inner.zip", body: []byte("PK")},
	})
	dest := zipTestDest(t)
	opts := DefaultExtractOptions()
	opts.MediaOnly = false
	res, err := ExtractZIP(context.Background(), zipPath, dest, opts)
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if len(res.Files) != 1 || res.Files[0].RelPath != "Album/picture.txt" {
		t.Fatalf("Files = %+v, want only Album/picture.txt", res.Files)
	}
	if res.Files[0].Format != "txt" || res.Files[0].MimeType != "application/octet-stream" {
		t.Errorf("non-media fallback format/mime = %q/%q", res.Files[0].Format, res.Files[0].MimeType)
	}
	if res.Skipped != 1 {
		t.Errorf("Skipped = %d, want 1 (nested ZIP)", res.Skipped)
	}
}

func TestExtractZIPMediaExtensionCoverage(t *testing.T) {
	exts := []string{
		".flac", ".mp3", ".ogg", ".opus", ".m4a", ".aac", ".wav", ".alac", ".wv", ".ape",
		".aiff", ".aif", ".wma", ".mp4", ".mkv", ".webm", ".avi", ".mov", ".ts", ".m4v",
		".cue", ".m3u", ".m3u8", ".jpg", ".jpeg", ".png", ".webp",
	}
	entries := make([]zipFixtureEntry, 0, len(exts))
	for i, ext := range exts {
		entries = append(entries, zipFixtureEntry{
			name: fmt.Sprintf("Album/file%02d%s", i, ext),
			body: []byte("media-" + ext),
		})
	}
	dest := zipTestDest(t)
	zipPath := zipWriteFixture(t, t.TempDir(), entries)
	res, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if len(res.Files) != len(exts) {
		t.Fatalf("Files = %d, want %d", len(res.Files), len(exts))
	}
	for _, f := range res.Files {
		if f.Format == "" || f.MimeType == "" {
			t.Errorf("%q: Format/MimeType empty (%q/%q)", f.RelPath, f.Format, f.MimeType)
		}
	}
	if res.Skipped != 0 {
		t.Errorf("Skipped = %d, want 0", res.Skipped)
	}
}

func TestExtractZIPIgnoresDirectoryEntries(t *testing.T) {
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "Album/", mode: os.ModeDir | 0o755},
		{name: "Album/Disc 1/", mode: os.ModeDir | 0o755},
		{name: "Album/Disc 1/01.flac", body: []byte("flac")},
	})
	dest := zipTestDest(t)
	res, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if len(res.Files) != 1 || res.Files[0].RelPath != "Album/Disc 1/01.flac" {
		t.Fatalf("Files = %+v, want only Album/Disc 1/01.flac", res.Files)
	}
	if res.Skipped != 0 {
		t.Errorf("Skipped = %d, want 0 (directory entries are ignored, not skipped)", res.Skipped)
	}
	if _, err := os.Stat(dest); err != nil {
		t.Fatalf("destination missing: %v", err)
	}
}

func TestExtractZIPEmptyArchive(t *testing.T) {
	dest := zipTestDest(t)
	zipPath := zipWriteFixture(t, t.TempDir(), nil)
	res, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if len(res.Files) != 0 || res.Skipped != 0 {
		t.Errorf("result = %+v, want empty", res)
	}
	if _, err := os.Stat(dest); err != nil {
		t.Fatalf("destination was not created: %v", err)
	}
}

func TestExtractZIPInvalidSource(t *testing.T) {
	dest := zipTestDest(t)
	t.Run("missing", func(t *testing.T) {
		_, err := ExtractZIP(context.Background(), filepath.Join(t.TempDir(), "nope.zip"), dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipInvalidPath)
	})
	t.Run("directory", func(t *testing.T) {
		_, err := ExtractZIP(context.Background(), t.TempDir(), dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipInvalidPath)
	})
	t.Run("too small", func(t *testing.T) {
		small := filepath.Join(t.TempDir(), "small.zip")
		if err := os.WriteFile(small, []byte("PK"), 0o600); err != nil {
			t.Fatalf("write small file: %v", err)
		}
		_, err := ExtractZIP(context.Background(), small, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipInvalidPath)
	})
	t.Run("garbage", func(t *testing.T) {
		garbage := filepath.Join(t.TempDir(), "garbage.zip")
		if err := os.WriteFile(garbage, bytes.Repeat([]byte("not a zip"), 64), 0o600); err != nil {
			t.Fatalf("write garbage file: %v", err)
		}
		if _, err := ExtractZIP(context.Background(), garbage, dest, DefaultExtractOptions()); err == nil {
			t.Fatal("ExtractZIP accepted a non-ZIP file")
		}
	})
}

func TestExtractZIPUnsafeDestination(t *testing.T) {
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "track.flac", body: []byte("flac")},
	})
	t.Run("relative", func(t *testing.T) {
		_, err := ExtractZIP(context.Background(), zipPath, "relative/extract", DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipUnsafeDestination)
	})
	t.Run("file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "afile")
		if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
			t.Fatalf("write file: %v", err)
		}
		_, err := ExtractZIP(context.Background(), zipPath, file, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipUnsafeDestination)
	})
	t.Run("symlink", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlink fixtures need a POSIX host")
		}
		real := t.TempDir()
		link := filepath.Join(t.TempDir(), "link")
		if err := os.Symlink(real, link); err != nil {
			t.Skipf("cannot create symlink: %v", err)
		}
		_, err := ExtractZIP(context.Background(), zipPath, link, DefaultExtractOptions())
		zipTestRequireIs(t, err, ErrZipUnsafeDestination)
	})
}

func TestExtractZIPRejectsSymlinkedParentComponent(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink fixtures need a POSIX host")
	}
	dest := zipTestDest(t)
	if err := os.MkdirAll(dest, 0o750); err != nil {
		t.Fatalf("create destination: %v", err)
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dest, "link")); err != nil {
		t.Skipf("cannot create symlink: %v", err)
	}
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "link/track.flac", body: []byte("flac")},
	})
	_, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	zipTestRequireIs(t, err, ErrZipUnsafeDestination)
	entries, readErr := os.ReadDir(outside)
	if readErr != nil {
		t.Fatalf("read outside dir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("symlinked parent was followed; outside dir has %d entries", len(entries))
	}
}

// zipFlipContext reports context.Canceled after the configured number of Err
// calls, which makes cancellation during a specific phase deterministic.
type zipFlipContext struct {
	context.Context
	after int32
	calls int32
}

func (c *zipFlipContext) Err() error {
	if atomic.AddInt32(&c.calls, 1) > c.after {
		return context.Canceled
	}
	return c.Context.Err()
}

func TestExtractZIPCancellation(t *testing.T) {
	t.Run("pre-canceled", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "track.flac", body: []byte("flac")},
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := ExtractZIP(ctx, zipPath, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, context.Canceled)
		if _, statErr := os.Stat(dest); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("destination was created despite pre-canceled context (err=%v)", statErr)
		}
	})

	t.Run("between entries", func(t *testing.T) {
		dest := zipTestDest(t)
		zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
			{name: "a.flac", body: []byte("a")},
			{name: "b.flac", body: []byte("b")},
		})
		ctx := &zipFlipContext{Context: context.Background(), after: 1}
		_, err := ExtractZIP(ctx, zipPath, dest, DefaultExtractOptions())
		zipTestRequireIs(t, err, context.Canceled)
		zipTestRequireEmptyDir(t, dest)
	})

	t.Run("mid-copy", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("file mode checks are skipped on Windows")
		}
		srcDir := t.TempDir()
		body := make([]byte, 256<<10)
		for i := range body {
			body[i] = byte(i*31 + 7)
		}
		zipPath := zipWriteFixture(t, srcDir, []zipFixtureEntry{
			{name: "big.flac", body: body, stored: true},
		})
		zr, err := zip.OpenReader(zipPath)
		if err != nil {
			t.Fatalf("open fixture zip: %v", err)
		}
		defer zr.Close()
		dest := zipTestDest(t)
		if err := os.MkdirAll(dest, 0o750); err != nil {
			t.Fatalf("create destination: %v", err)
		}
		opts := DefaultExtractOptions()
		var writtenTotal int64
		ctx := &zipFlipContext{Context: context.Background(), after: 1}
		rec, err := zipExtractEntry(ctx, dest, "big.flac", zr.File[0],
			int64(zr.File[0].UncompressedSize64), opts, &writtenTotal, make([]byte, zipCopyBuffer))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("zipExtractEntry error = %v, want context.Canceled", err)
		}
		if rec != (ExtractedFile{}) {
			t.Errorf("zipExtractEntry returned %+v on cancellation", rec)
		}
		if writtenTotal != 0 {
			t.Errorf("writtenTotal = %d, want 0", writtenTotal)
		}
		if _, statErr := os.Stat(filepath.Join(dest, "big.flac")); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("partial extracted file was not removed (err=%v)", statErr)
		}
	})
}

func TestExtractZIPDefaultOptions(t *testing.T) {
	opts := DefaultExtractOptions()
	if !opts.MediaOnly {
		t.Error("DefaultExtractOptions().MediaOnly = false, want true")
	}
	if opts.MaxEntries <= 0 || opts.MaxFileBytes <= 0 || opts.MaxTotalBytes <= 0 ||
		opts.MaxCentralDirBytes <= 0 || opts.MaxDepth <= 0 {
		t.Errorf("DefaultExtractOptions() has non-positive limits: %+v", opts)
	}
	if opts.MaxCompressionRatio < 1 {
		t.Errorf("DefaultExtractOptions().MaxCompressionRatio = %v, want >= 1", opts.MaxCompressionRatio)
	}
	if opts.MaxFileBytes > opts.MaxTotalBytes {
		t.Errorf("MaxFileBytes (%d) > MaxTotalBytes (%d)", opts.MaxFileBytes, opts.MaxTotalBytes)
	}
}

func TestExtractZIPNormalizesZeroOptions(t *testing.T) {
	// A zero-value options struct must fall back to safe defaults rather than
	// disabling every cap.
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "track.flac", body: []byte("flac")},
	})
	dest := zipTestDest(t)
	res, err := ExtractZIP(context.Background(), zipPath, dest, ExtractOptions{})
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if len(res.Files) != 1 {
		t.Fatalf("Files = %d, want 1", len(res.Files))
	}
	// Zero-value options keep MediaOnly=false, so media filtering is disabled;
	// this is documented behavior (use DefaultExtractOptions for the media path).
	if _, err := os.Stat(filepath.Join(dest, "track.flac")); err != nil {
		t.Fatalf("extracted file missing: %v", err)
	}
}

func TestExtractZIPRejectsInvalidOptions(t *testing.T) {
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "track.flac", body: []byte("flac")},
	})
	dest := zipTestDest(t)
	cases := []struct {
		name string
		opts ExtractOptions
	}{
		{"negative entries", ExtractOptions{MaxEntries: -1}},
		{"negative file bytes", ExtractOptions{MaxFileBytes: -1}},
		{"negative total bytes", ExtractOptions{MaxTotalBytes: -1}},
		{"negative ratio", ExtractOptions{MaxCompressionRatio: -1}},
		{"ratio below one", ExtractOptions{MaxCompressionRatio: 0.5}},
		{"negative central dir", ExtractOptions{MaxCentralDirBytes: -1}},
		{"negative depth", ExtractOptions{MaxDepth: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ExtractZIP(context.Background(), zipPath, dest, tc.opts); err == nil {
				t.Fatal("ExtractZIP accepted invalid options")
			}
		})
	}
}

func TestExtractZIPCRC32Format(t *testing.T) {
	body := []byte("crc-format-payload")
	dest := zipTestDest(t)
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "track.flac", body: body},
	})
	res, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if len(res.Files) != 1 {
		t.Fatalf("Files = %d, want 1", len(res.Files))
	}
	want := fmt.Sprintf("%08x", crc32.ChecksumIEEE(body))
	if res.Files[0].CRC32 != want {
		t.Errorf("CRC32 = %q, want %q", res.Files[0].CRC32, want)
	}
	if len(res.Files[0].CRC32) != 8 {
		t.Errorf("CRC32 = %q, want 8 hex digits", res.Files[0].CRC32)
	}
}

func TestExtractZIPZeroByteMediaFile(t *testing.T) {
	dest := zipTestDest(t)
	zipPath := zipWriteFixture(t, t.TempDir(), []zipFixtureEntry{
		{name: "empty.flac", body: nil},
	})
	res, err := ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("ExtractZIP: %v", err)
	}
	if len(res.Files) != 1 {
		t.Fatalf("Files = %d, want 1", len(res.Files))
	}
	if res.Files[0].SizeBytes != 0 || res.Files[0].CRC32 != "00000000" {
		t.Errorf("zero-byte file = %+v, want size 0 and CRC 00000000", res.Files[0])
	}
}

func TestExtractZIPUnsupportedCompression(t *testing.T) {
	// Method 3 (bzip2) has no registered decompressor in archive/zip.
	zipPath := filepath.Join(t.TempDir(), "method3.zip")
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	h := &zip.FileHeader{Name: "track.flac", Method: zip.Store}
	h.SetMode(0o644)
	w, err := zw.CreateHeader(h)
	if err != nil {
		t.Fatalf("create header: %v", err)
	}
	if _, err := w.Write([]byte("flac")); err != nil {
		t.Fatalf("write entry: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	raw := buf.Bytes()
	// Locate the central-directory header (signature PK\x01\x02) and patch the
	// compression method field (offset 10) to bzip2 (method 12, also unsupported).
	cd := bytes.Index(raw, []byte{'P', 'K', 1, 2})
	if cd < 0 {
		t.Fatal("central directory not found")
	}
	methodOff := cd + 10
	raw[methodOff] = 12
	if err := os.WriteFile(zipPath, raw, 0o600); err != nil {
		t.Fatalf("write patched zip: %v", err)
	}
	dest := zipTestDest(t)
	_, err = ExtractZIP(context.Background(), zipPath, dest, DefaultExtractOptions())
	if err == nil {
		t.Fatal("ExtractZIP accepted an unsupported compression method")
	}
}

// TestZipPathWithinRoot checks the internal containment helper directly.
func TestZipPathWithinRoot(t *testing.T) {
	root := filepath.Clean(filepath.Join(t.TempDir(), "root"))
	if !zipPathWithinRoot(root, filepath.Join(root, "a", "b.flac")) {
		t.Error("expected nested path to be within root")
	}
	if !zipPathWithinRoot(root, root) {
		t.Error("expected root itself to be within root")
	}
	if zipPathWithinRoot(root, filepath.Join(root, "..", "escape.flac")) {
		t.Error("expected escaping path to be rejected")
	}
	if zipPathWithinRoot(root, filepath.Join(root, "a")+string(filepath.Separator)+".."+string(filepath.Separator)+".."+string(filepath.Separator)+"escape") {
		t.Error("expected traversing path to be rejected")
	}
}

// TestZipCheckCompressionRatio covers ratio edge cases directly.
func TestZipCheckCompressionRatio(t *testing.T) {
	cases := []struct {
		name         string
		uncompressed uint64
		compressed   uint64
		maxRatio     float64
		wantErr      bool
	}{
		{"empty entry", 0, 0, 100, false},
		{"empty uncompressed with compressed data", 0, 10, 100, false},
		{"equal sizes", 100, 100, 100, false},
		{"within cap", 500, 100, 100, false},
		{"over cap", 1000, 10, 50, true},
		{"zero compressed with data", 10, 0, 100, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := &zip.File{FileHeader: zip.FileHeader{
				UncompressedSize64: tc.uncompressed,
				CompressedSize64:   tc.compressed,
			}}
			err := zipCheckCompressionRatio(f, tc.maxRatio)
			if tc.wantErr && !errors.Is(err, ErrZipCompressionBomb) {
				t.Fatalf("error = %v, want ErrZipCompressionBomb", err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("error = %v, want nil", err)
			}
		})
	}
}
