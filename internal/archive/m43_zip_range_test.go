package archive

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/peerpolis/peerpolis/internal/httpsource"
)

type m43FailingFetcher struct {
	mu        sync.Mutex
	data      []byte
	requests  int
	failAfter int
}

func (f *m43FailingFetcher) ReadRange(ctx context.Context, _ string, off, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	if f.failAfter > 0 && f.requests > f.failAfter {
		return nil, errors.New("injected mid-stream range failure")
	}
	end := off + length
	if end > int64(len(f.data)) {
		end = int64(len(f.data))
	}
	if off < 0 || off > int64(len(f.data)) {
		return nil, nil
	}
	return append([]byte(nil), f.data[off:end]...), nil
}

func (f *m43FailingFetcher) setFailAfter(extra int) {
	f.mu.Lock()
	f.failAfter = f.requests + extra
	f.mu.Unlock()
}

func TestM43ZipRangeExtractsAtomically(t *testing.T) {
	t.Parallel()

	t.Run("success writes atomically without temp leftovers", func(t *testing.T) {
		data := m31ZipBytes(t, []string{"keep.bin"}, 64*1024, zip.Store)
		zr, _ := m31OpenZip(t, data, m31RangeOpts())
		dir := t.TempDir()
		dst := filepath.Join(dir, "keep.bin")
		if err := os.WriteFile(dst, []byte("old-bytes"), 0o640); err != nil {
			t.Fatal(err)
		}
		member, err := zr.FetchMember(context.Background(), "keep.bin", dst)
		if err != nil {
			t.Fatalf("FetchMember: %v", err)
		}
		if member.SizeBytes != 64*1024 {
			t.Fatalf("member size = %d", member.SizeBytes)
		}
		got, err := os.ReadFile(dst)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte{byte(len("keep.bin"))}, 64*1024)) {
			t.Fatal("extracted member payload mismatch")
		}
		matches, err := filepath.Glob(filepath.Join(dir, ".zip-extract-*.tmp"))
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) != 0 {
			t.Fatalf("temp files left after success: %v", matches)
		}
	})

	t.Run("checksum failure preserves existing destination", func(t *testing.T) {
		data := m31ZipBytes(t, []string{"c.bin"}, 4096, zip.Store)
		idx := bytes.Index(data, []byte("PK\x03\x04"))
		if idx < 0 {
			t.Fatal("no local header")
		}
		nameLen := int(data[idx+26]) | int(data[idx+27])<<8
		extraLen := int(data[idx+28]) | int(data[idx+29])<<8
		payload := idx + 30 + nameLen + extraLen
		data[payload] ^= 0xFF
		zr, _ := m31OpenZip(t, data, m31RangeOpts())
		dir := t.TempDir()
		dst := filepath.Join(dir, "c.bin")
		original := []byte("preexisting-destination")
		if err := os.WriteFile(dst, original, 0o640); err != nil {
			t.Fatal(err)
		}
		if _, err := zr.FetchMember(context.Background(), "c.bin", dst); !errors.Is(err, ErrZipMemberChecksumMismatch) {
			t.Fatalf("FetchMember error = %v, want ErrZipMemberChecksumMismatch", err)
		}
		got, err := os.ReadFile(dst)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, original) {
			t.Fatalf("existing destination was truncated/corrupted: %q", got)
		}
		matches, err := filepath.Glob(filepath.Join(dir, ".zip-extract-*.tmp"))
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) != 0 {
			t.Fatalf("temp files left after checksum failure: %v", matches)
		}
	})

	t.Run("mid-stream range failure preserves existing destination", func(t *testing.T) {
		data := m31ZipBytes(t, []string{"stream.bin"}, 256*1024, zip.Store)
		fetcher := &m43FailingFetcher{data: data}
		opts := httpsource.RangeReaderOptions{BlockBytes: 4096, ReadaheadBytes: 4096, CacheBytes: 64 * 1024}
		zr, err := OpenZipRange(context.Background(), fetcher, "https://example.test/stream.zip", int64(len(data)), opts, DefaultExtractOptions())
		if err != nil {
			t.Fatalf("OpenZipRange: %v", err)
		}
		defer func() { _ = zr.Close() }()
		dir := t.TempDir()
		dst := filepath.Join(dir, "stream.bin")
		original := []byte("preexisting-stream-destination")
		if err := os.WriteFile(dst, original, 0o640); err != nil {
			t.Fatal(err)
		}
		fetcher.setFailAfter(1)
		_, err = zr.FetchMember(context.Background(), "stream.bin", dst)
		if err == nil {
			t.Fatal("expected mid-stream failure")
		}
		got, rerr := os.ReadFile(dst)
		if rerr != nil {
			t.Fatal(rerr)
		}
		if !bytes.Equal(got, original) {
			t.Fatalf("existing destination changed on failed extraction: %q", got)
		}
		matches, gerr := filepath.Glob(filepath.Join(dir, ".zip-extract-*.tmp"))
		if gerr != nil {
			t.Fatal(gerr)
		}
		if len(matches) != 0 {
			t.Fatalf("temp files left after mid-stream failure: %v", matches)
		}
		if !strings.Contains(err.Error(), "injected mid-stream range failure") {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}
