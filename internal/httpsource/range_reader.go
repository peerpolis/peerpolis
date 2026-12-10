package httpsource

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

// Core M31.1: a windowed io.ReaderAt over HTTP Range requests.
//
// The archive ZIP reader needs random access to the end-of-central-directory and
// the central directory before any member is fetched. A naive ReaderAt would issue
// one request per read; this type fetches aligned blocks with readahead, caches
// them under a byte budget and exposes counters so tests can prove that reading the
// directory does not download the archive.

// RangeFetcher is the subset of the hardened HTTP client used by RangeReaderAt.
type RangeFetcher interface {
	ReadRange(ctx context.Context, rawURL string, off, length int64) ([]byte, error)
}

// RangeReaderOptions bounds one reader. Zero values select the documented defaults.
type RangeReaderOptions struct {
	// BlockBytes is the alignment/caching unit. Default 64 KiB.
	BlockBytes int
	// CacheBytes bounds the cached blocks. Default 8 MiB.
	CacheBytes int
	// ReadaheadBytes is fetched alongside a miss so sequential member reads need
	// few requests. Default 1 MiB.
	ReadaheadBytes int
}

// RangeReaderStats reports the work done by a RangeReaderAt.
type RangeReaderStats struct {
	Requests  uint64
	Bytes     uint64
	CacheHits uint64
}

const (
	defaultRangeBlockBytes     = 64 << 10
	defaultRangeCacheBytes     = 8 << 20
	defaultRangeReadaheadBytes = 1 << 20
)

// RangeReaderAt is an io.ReaderAt backed by HTTP Range requests and a block cache.
// It is safe for concurrent use; fetches are serialized so one reader never issues
// overlapping requests for the same blocks.
type RangeReaderAt struct {
	ctx     context.Context
	fetcher RangeFetcher
	url     string
	size    int64
	block   int
	cache   int
	ahead   int

	mu     sync.Mutex
	blocks map[int64][]byte
	order  []int64
	used   int
	closed bool

	requests  atomic.Uint64
	bytes     atomic.Uint64
	cacheHits atomic.Uint64
}

// NewRangeReaderAt validates its inputs and returns a reader over [0,size).
func NewRangeReaderAt(ctx context.Context, fetcher RangeFetcher, rawURL string, size int64, opts RangeReaderOptions) (*RangeReaderAt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fetcher == nil {
		return nil, errors.New("httpsource: range reader needs a fetcher")
	}
	if size < 0 {
		return nil, errors.New("httpsource: negative size")
	}
	if opts.BlockBytes <= 0 {
		opts.BlockBytes = defaultRangeBlockBytes
	}
	if opts.CacheBytes <= 0 {
		opts.CacheBytes = defaultRangeCacheBytes
	}
	if opts.ReadaheadBytes <= 0 {
		opts.ReadaheadBytes = defaultRangeReadaheadBytes
	}
	if opts.CacheBytes < opts.BlockBytes {
		opts.CacheBytes = opts.BlockBytes
	}
	return &RangeReaderAt{
		ctx:     ctx,
		fetcher: fetcher,
		url:     rawURL,
		size:    size,
		block:   opts.BlockBytes,
		cache:   opts.CacheBytes,
		ahead:   opts.ReadaheadBytes,
		blocks:  make(map[int64][]byte),
	}, nil
}

// Size is the total size the reader was opened with.
func (r *RangeReaderAt) Size() int64 { return r.size }

// Stats snapshots the request/byte/cache counters.
func (r *RangeReaderAt) Stats() RangeReaderStats {
	return RangeReaderStats{
		Requests:  r.requests.Load(),
		Bytes:     r.bytes.Load(),
		CacheHits: r.cacheHits.Load(),
	}
}

// ReadAt implements io.ReaderAt. It returns io.EOF when off is at or past the end
// and io.ErrUnexpectedEOF when a fetch returns fewer bytes than the range needs.
func (r *RangeReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("httpsource: negative offset")
	}
	if off >= r.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	want := int64(len(p))
	if remain := r.size - off; want > remain {
		want = remain
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, errors.New("httpsource: range reader closed")
	}

	done := 0
	for int64(done) < want {
		pos := off + int64(done)
		blockStart := (pos / int64(r.block)) * int64(r.block)
		data, ok := r.blocks[blockStart]
		if !ok {
			fetched, err := r.fetchLocked(blockStart)
			if err != nil {
				if done > 0 {
					return done, err
				}
				return 0, err
			}
			data = fetched[blockStart]
		} else {
			r.cacheHits.Add(1)
		}
		if len(data) == 0 {
			return done, io.ErrUnexpectedEOF
		}
		inner := pos - blockStart
		if inner >= int64(len(data)) {
			return done, io.ErrUnexpectedEOF
		}
		n := copy(p[done:want], data[inner:])
		done += n
	}
	return done, nil
}

// fetchLocked fetches readahead bytes starting at blockStart and caches every
// aligned block it covers. Callers must hold r.mu.
func (r *RangeReaderAt) fetchLocked(blockStart int64) (map[int64][]byte, error) {
	length := int64(r.ahead)
	if length < int64(r.block) {
		length = int64(r.block)
	}
	if remain := r.size - blockStart; length > remain {
		length = remain
	}
	r.requests.Add(1)
	data, err := r.fetcher.ReadRange(r.ctx, r.url, blockStart, length)
	if err != nil {
		return nil, err
	}
	r.bytes.Add(uint64(len(data)))
	added := make(map[int64][]byte)
	for i := 0; i < len(data); i += r.block {
		start := blockStart + int64(i)
		end := i + r.block
		if end > len(data) {
			end = len(data)
		}
		if _, exists := r.blocks[start]; exists {
			continue
		}
		chunk := make([]byte, end-i)
		copy(chunk, data[i:end])
		r.blocks[start] = chunk
		r.order = append(r.order, start)
		r.used += len(chunk)
		added[start] = chunk
	}
	r.evictLocked()
	return added, nil
}

func (r *RangeReaderAt) evictLocked() {
	for r.used > r.cache && len(r.order) > 0 {
		oldest := r.order[0]
		r.order = r.order[1:]
		if chunk, ok := r.blocks[oldest]; ok {
			r.used -= len(chunk)
			delete(r.blocks, oldest)
		}
	}
}

// Close releases cached blocks. Further reads fail.
func (r *RangeReaderAt) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	r.closed = true
	r.blocks = nil
	r.order = nil
	r.used = 0
	r.mu.Unlock()
	return nil
}

// compile-time check
var _ io.ReaderAt = (*RangeReaderAt)(nil)
