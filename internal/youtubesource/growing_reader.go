package youtubesource

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// growingFileReader follows a file that yt-dlp is still writing. Reads block
// until more bytes arrive (or the download reaches a terminal state), which lets
// the HTTP stream start playback after the first chunk instead of after the full
// download. Forward seeks wait for the file to grow to the requested offset.
type growingFileReader struct {
	ctx   context.Context
	file  *os.File
	path  string
	total int64
	state func() (JobState, int64, string)

	mu     sync.Mutex
	offset int64
}

func newGrowingFileReader(ctx context.Context, path string, sizeHint int64, state func() (JobState, int64, string)) (*growingFileReader, error) {
	if state == nil {
		return nil, errors.New("growing reader requires a job state callback")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &growingFileReader{ctx: ctx, file: f, path: path, total: sizeHint, state: state}, nil
}

// CurrentSize reports the current on-disk size (which may still grow).
func (r *growingFileReader) CurrentSize() int64 {
	st, err := r.file.Stat()
	if err != nil {
		return 0
	}
	return st.Size()
}

func (r *growingFileReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		n, err := r.file.ReadAt(p, r.offset)
		if n > 0 {
			r.offset += int64(n)
			return n, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return 0, err
		}
		state, total, errText := r.state()
		if total > 0 {
			r.total = total
		}
		if isTerminalJobState(state) {
			if state != JobReady {
				return 0, fmt.Errorf("youtube download failed: %s", redactText(errText))
			}
			if r.total > 0 && r.offset < r.total {
				// The import step may still be flushing the final bytes.
				if !r.waitForSizeLocked(r.total, 5*time.Second) {
					return 0, io.ErrUnexpectedEOF
				}
				continue
			}
			return 0, io.EOF
		}
		if r.total > 0 && r.offset >= r.total {
			return 0, io.EOF
		}
		if !r.waitLocked(100 * time.Millisecond) {
			return 0, r.ctx.Err()
		}
	}
}

func (r *growingFileReader) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = r.offset + offset
	case io.SeekEnd:
		// ServeContent uses Seek(0, End) to discover the size; report the
		// advertised total even if the staging file has not caught up yet.
		size := r.total
		if size <= 0 {
			size = r.CurrentSize()
		}
		target = size + offset
	default:
		return 0, errors.New("invalid seek whence")
	}
	if target < 0 {
		return 0, errors.New("negative seek offset")
	}
	if whence != io.SeekEnd && target > r.CurrentSize() {
		if r.total <= 0 || target > r.total {
			// Wait for the writer to reach the requested position, bounded by
			// the request context or a terminal job.
			if !r.waitForSizeLocked(target, 30*time.Second) {
				return 0, io.ErrUnexpectedEOF
			}
		}
	}
	r.offset = target
	return target, nil
}

func (r *growingFileReader) Close() error { return r.file.Close() }

func (r *growingFileReader) waitLocked(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-r.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (r *growingFileReader) waitForSizeLocked(want int64, max time.Duration) bool {
	deadline := time.Now().Add(max)
	for time.Now().Before(deadline) {
		if r.CurrentSize() >= want {
			return true
		}
		state, _, _ := r.state()
		if isTerminalJobState(state) {
			return r.CurrentSize() >= want
		}
		if !r.waitLocked(100 * time.Millisecond) {
			return false
		}
	}
	return false
}

func isTerminalJobState(state JobState) bool {
	switch state {
	case JobReady, JobError, JobCanceled, JobInterrupted:
		return true
	default:
		return false
	}
}
