package archive

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/peerpolis/peerpolis/internal/httpsource"
)

// Core M31.1: a remote ZIP must be readable from its central directory alone, and a
// member fetch must transfer only that member's bytes plus the bounded directory
// reads, never the whole archive.

type zipFakeFetcher struct {
	mu       sync.Mutex
	data     []byte
	requests int
	bytes    int64
	offsets  []int64
}

func (f *zipFakeFetcher) ReadRange(ctx context.Context, _ string, off, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	f.offsets = append(f.offsets, off)
	end := off + length
	if end > int64(len(f.data)) {
		end = int64(len(f.data))
	}
	chunk := append([]byte(nil), f.data[off:end]...)
	f.bytes += int64(len(chunk))
	return chunk, nil
}

func m31ZipBytes(t *testing.T, names []string, size int, method uint16) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, name := range names {
		w, err := zw.CreateHeader(&zip.FileHeader{Name: name, Method: method})
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		payload := bytes.Repeat([]byte{byte(len(name))}, size)
		if _, err := w.Write(payload); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	return buf.Bytes()
}

func m31OpenZip(t *testing.T, data []byte, opts httpsource.RangeReaderOptions) (*ZipRange, *zipFakeFetcher) {
	t.Helper()
	f := &zipFakeFetcher{data: data}
	zr, err := OpenZipRange(context.Background(), f, "https://example.test/a.zip", int64(len(data)), opts, DefaultExtractOptions())
	if err != nil {
		t.Fatalf("OpenZipRange: %v", err)
	}
	t.Cleanup(func() { _ = zr.Close() })
	return zr, f
}

func m31RangeOpts() httpsource.RangeReaderOptions {
	return httpsource.RangeReaderOptions{BlockBytes: 64 << 10, ReadaheadBytes: 64 << 10, CacheBytes: 1 << 20}
}

func TestM31ZipRangeReadsCentralDirectoryOnly(t *testing.T) {
	data := m31ZipBytes(t, []string{"a.bin", "b.bin", "c.bin"}, 1<<20, zip.Store)
	zr, f := m31OpenZip(t, data, m31RangeOpts())
	if got := len(zr.Members()); got != 3 {
		t.Fatalf("members = %d, want 3", got)
	}
	// Directory + EOCD only: far below the archive size.
	if f.bytes > 200<<10 {
		t.Fatalf("opening the ZIP fetched %d bytes, want <= 200 KiB", f.bytes)
	}
	if f.bytes >= int64(len(data)) {
		t.Fatal("opening the ZIP fetched the whole archive")
	}
	if _, err := zr.OpenMember("a.bin"); err != nil {
		t.Fatalf("open member: %v", err)
	}
}

func TestM31ZipRangeFetchesOnlySelectedMembers(t *testing.T) {
	data := m31ZipBytes(t, []string{"a.bin", "b.bin", "c.bin"}, 1<<20, zip.Store)
	zr, _ := m31OpenZip(t, data, m31RangeOpts())
	dst := filepath.Join(t.TempDir(), "b.bin")
	member, err := zr.FetchMember(context.Background(), "b.bin", dst)
	if err != nil {
		t.Fatalf("FetchMember: %v", err)
	}
	if member.SizeBytes != 1<<20 {
		t.Fatalf("member size = %d", member.SizeBytes)
	}
	info, err := os.Stat(dst)
	if err != nil || info.Size() != 1<<20 {
		t.Fatalf("written file = %v, %v", info, err)
	}
	zs := zr.Stats()
	if zs.Bytes >= uint64(len(data)) {
		t.Fatalf("member fetch transferred %d of %d bytes (whole archive)", zs.Bytes, len(data))
	}
	if zs.Bytes > 1<<20+300<<10 {
		t.Fatalf("member fetch transferred %d bytes for a 1 MiB member", zs.Bytes)
	}
}

func TestM31ZipRangeRejectsEncryptedAndOversizedEntries(t *testing.T) {
	// Oversized: cap the per-member size below the fixture's 1 MiB.
	data := m31ZipBytes(t, []string{"big.bin"}, 1<<20, zip.Store)
	caps := DefaultExtractOptions()
	caps.MaxFileBytes = 1024
	if _, err := OpenZipRange(context.Background(), &zipFakeFetcher{data: data}, "u", int64(len(data)), m31RangeOpts(), caps); !errors.Is(err, ErrZipRangeTooLarge) {
		t.Fatalf("oversized open error = %v, want ErrZipRangeTooLarge", err)
	}

	// Encrypted: set the flag in both the local and central headers.
	data = m31ZipBytes(t, []string{"e.bin"}, 1024, zip.Store)
	data = m31PatchHeaderFlags(t, data, 0x1)
	zr, _ := m31OpenZip(t, data, m31RangeOpts())
	if _, err := zr.OpenMember("e.bin"); !errors.Is(err, ErrZipMemberEncrypted) {
		t.Fatalf("encrypted member error = %v, want ErrZipMemberEncrypted", err)
	}
}

func m31PatchHeaderFlags(t *testing.T, data []byte, flags uint16) []byte {
	t.Helper()
	out := append([]byte(nil), data...)
	patched := 0
	for i := 0; i+6 < len(out); i++ {
		switch string(out[i : i+4]) {
		case "PK\x03\x04":
			binary.LittleEndian.PutUint16(out[i+6:i+8], binary.LittleEndian.Uint16(out[i+6:i+8])|flags)
			patched++
		case "PK\x01\x02":
			binary.LittleEndian.PutUint16(out[i+8:i+10], binary.LittleEndian.Uint16(out[i+8:i+10])|flags)
			patched++
		}
	}
	if patched < 2 {
		t.Fatalf("patched %d headers, want >= 2", patched)
	}
	return out
}

func m31PatchMethod(t *testing.T, data []byte, method uint16) []byte {
	t.Helper()
	out := append([]byte(nil), data...)
	for i := 0; i+8 < len(out); i++ {
		switch string(out[i : i+4]) {
		case "PK\x03\x04":
			binary.LittleEndian.PutUint16(out[i+8:i+10], method)
		case "PK\x01\x02":
			binary.LittleEndian.PutUint16(out[i+10:i+12], method)
		}
	}
	return out
}

func TestM31ZipRangeRejectsUnsupportedMethod(t *testing.T) {
	data := m31PatchMethod(t, m31ZipBytes(t, []string{"m.bin"}, 1024, zip.Store), 99)
	zr, _ := m31OpenZip(t, data, m31RangeOpts())
	if _, err := zr.OpenMember("m.bin"); !errors.Is(err, ErrZipMemberUnsupportedMethod) {
		t.Fatalf("method 99 error = %v, want ErrZipMemberUnsupportedMethod", err)
	}
}

func TestM31ZipRangeChecksumMismatch(t *testing.T) {
	data := m31ZipBytes(t, []string{"c.bin"}, 4096, zip.Store)
	// Corrupt one payload byte: stored data makes this a CRC failure at EOF.
	idx := bytes.Index(data, []byte("PK\x03\x04"))
	if idx < 0 {
		t.Fatal("no local header")
	}
	nameLen := int(binary.LittleEndian.Uint16(data[idx+26 : idx+28]))
	extraLen := int(binary.LittleEndian.Uint16(data[idx+28 : idx+30]))
	payload := idx + 30 + nameLen + extraLen
	data[payload] ^= 0xFF
	zr, _ := m31OpenZip(t, data, m31RangeOpts())
	dst := filepath.Join(t.TempDir(), "c.bin")
	if _, err := zr.FetchMember(context.Background(), "c.bin", dst); !errors.Is(err, ErrZipMemberChecksumMismatch) {
		t.Fatalf("corrupt member error = %v, want ErrZipMemberChecksumMismatch", err)
	}
	if _, err := os.Stat(dst); !os.IsNotExist(err) {
		t.Fatalf("staging file survived a checksum failure: %v", err)
	}
}

func TestM31ZipRangeMemberNotFound(t *testing.T) {
	data := m31ZipBytes(t, []string{"a.bin"}, 128, zip.Store)
	zr, _ := m31OpenZip(t, data, m31RangeOpts())
	if _, err := zr.OpenMember("missing.bin"); !errors.Is(err, ErrZipMemberNotFound) {
		t.Fatalf("missing member error = %v", err)
	}
}
