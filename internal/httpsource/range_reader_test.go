package httpsource

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
)

// Core M31.1: the windowed ReaderAt must serve random offsets with few requests,
// cache blocks, respect the total size and surface range-unsupported fetchers.

type fakeRangeFetcher struct {
	mu       sync.Mutex
	data     []byte
	requests int
	bytes    int64
	offsets  []int64
	cancelAt int // request index (1-based) that cancels the context, 0 = never
}

func (f *fakeRangeFetcher) ReadRange(ctx context.Context, _ string, off, length int64) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	f.mu.Lock()
	f.requests++
	f.offsets = append(f.offsets, off)
	n := f.requests
	f.mu.Unlock()
	if f.cancelAt > 0 && n >= f.cancelAt {
		return nil, context.Canceled
	}
	if off < 0 || off > int64(len(f.data)) {
		return nil, errors.New("bad offset")
	}
	end := off + length
	if end > int64(len(f.data)) {
		end = int64(len(f.data))
	}
	chunk := append([]byte(nil), f.data[off:end]...)
	f.mu.Lock()
	f.bytes += int64(len(chunk))
	f.mu.Unlock()
	return chunk, nil
}

func m31Data(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(i * 7)
	}
	return out
}

func TestM31RangeReaderServesArbitraryOffsets(t *testing.T) {
	data := m31Data(300 << 10)
	f := &fakeRangeFetcher{data: data}
	r, err := NewRangeReaderAt(context.Background(), f, "https://example.test/z.zip", int64(len(data)), RangeReaderOptions{BlockBytes: 64 << 10, ReadaheadBytes: 64 << 10})
	if err != nil {
		t.Fatalf("NewRangeReaderAt: %v", err)
	}
	defer r.Close()

	off := int64(12345)
	buf := make([]byte, 5000)
	if n, err := r.ReadAt(buf, off); err != nil || n != len(buf) {
		t.Fatalf("ReadAt = %d, %v", n, err)
	}
	if !bytes.Equal(buf, data[off:off+int64(len(buf))]) {
		t.Fatal("ReadAt returned wrong bytes")
	}
	stats := r.Stats()
	if stats.Requests == 0 || stats.Bytes == 0 {
		t.Fatalf("stats not recorded: %+v", stats)
	}
}

func TestM31RangeReaderCacheAvoidsRefetch(t *testing.T) {
	data := m31Data(200 << 10)
	f := &fakeRangeFetcher{data: data}
	r, err := NewRangeReaderAt(context.Background(), f, "u", int64(len(data)), RangeReaderOptions{BlockBytes: 64 << 10, ReadaheadBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	buf := make([]byte, 100)
	for i := 0; i < 20; i++ {
		if _, err := r.ReadAt(buf, 0); err != nil {
			t.Fatal(err)
		}
	}
	if got := r.Stats().Requests; got != 1 {
		t.Fatalf("repeated reads issued %d requests, want 1", got)
	}
	if r.Stats().CacheHits == 0 {
		t.Fatal("cache hits were not counted")
	}
}

func TestM31RangeReaderBoundsReadaheadRequests(t *testing.T) {
	data := m31Data(4 << 20)
	f := &fakeRangeFetcher{data: data}
	r, err := NewRangeReaderAt(context.Background(), f, "u", int64(len(data)), RangeReaderOptions{BlockBytes: 64 << 10, ReadaheadBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	buf := make([]byte, 4<<20)
	if _, err := io.ReadFull(io.NewSectionReader(r, 0, int64(len(data))), buf); err != nil {
		t.Fatal(err)
	}
	if got := r.Stats().Requests; got > 6 {
		t.Fatalf("sequential 4 MiB read used %d requests, want <= 6", got)
	}
}

func TestM31RangeReaderRejectsOutOfBounds(t *testing.T) {
	r, err := NewRangeReaderAt(context.Background(), &fakeRangeFetcher{data: m31Data(10)}, "u", 10, RangeReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if n, err := r.ReadAt(make([]byte, 4), -1); err == nil || n != 0 {
		t.Fatalf("negative offset = %d, %v", n, err)
	}
	if n, err := r.ReadAt(make([]byte, 4), 10); !errors.Is(err, io.EOF) || n != 0 {
		t.Fatalf("past end = %d, %v", n, err)
	}
	// A read that crosses the end is clamped, not an error.
	buf := make([]byte, 8)
	if n, err := r.ReadAt(buf, 4); err != nil || n != 6 {
		t.Fatalf("clamped read = %d, %v", n, err)
	}
}

func TestM31RangeReaderSurfacesRangeUnsupported(t *testing.T) {
	f := &fakeRangeFetcher{data: m31Data(10)}
	r, err := NewRangeReaderAt(context.Background(), rangeUnsupportedFetcher{f}, "u", 10, RangeReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.ReadAt(make([]byte, 4), 0); !errors.Is(err, ErrRangeUnsupported) {
		t.Fatalf("error = %v, want ErrRangeUnsupported", err)
	}
}

type rangeUnsupportedFetcher struct{ f *fakeRangeFetcher }

func (u rangeUnsupportedFetcher) ReadRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, ErrRangeUnsupported
}

func TestM31RangeReaderStopsOnCancellation(t *testing.T) {
	data := m31Data(1 << 20)
	f := &fakeRangeFetcher{data: data, cancelAt: 1}
	r, err := NewRangeReaderAt(context.Background(), f, "u", int64(len(data)), RangeReaderOptions{BlockBytes: 64 << 10, ReadaheadBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.ReadAt(make([]byte, 10), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}
