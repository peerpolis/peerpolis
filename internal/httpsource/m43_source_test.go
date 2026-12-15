package httpsource

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestM43HTTPSourceSerializesSameDestinationPart(t *testing.T) {
	t.Parallel()

	t.Run("same destination serializes", func(t *testing.T) {
		payload := bytes.Repeat([]byte("peerpolis-m43-payload-"), 32*1024)
		firstStarted := make(chan struct{})
		secondStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var onceFirst, onceSecond sync.Once
		var active atomic.Int32
		var maxActive atomic.Int32
		var getCount atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
			w.Header().Set("ETag", `"m43-v1"`)
			if r.Method == http.MethodHead {
				return
			}
			n := getCount.Add(1)
			cur := active.Add(1)
			defer active.Add(-1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			if n == 1 {
				onceFirst.Do(func() { close(firstStarted) })
				half := len(payload) / 2
				_, _ = w.Write(payload[:half])
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-releaseFirst
				_, _ = w.Write(payload[half:])
				return
			}
			onceSecond.Do(func() { close(secondStarted) })
			_, _ = w.Write(payload)
		}))
		defer srv.Close()

		c := testClient(t)
		dest := filepath.Join(t.TempDir(), "file.bin")
		type result struct {
			res DownloadResult
			err error
		}
		out := make(chan result, 2)
		go func() {
			res, err := c.Download(context.Background(), DownloadRequest{
				URL: srv.URL + "/file.bin", DestPath: dest, ExpectedSize: uint64(len(payload)),
			})
			out <- result{res: res, err: err}
		}()
		select {
		case <-firstStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("first download never started")
		}
		go func() {
			res, err := c.Download(context.Background(), DownloadRequest{
				URL: srv.URL + "/file.bin", DestPath: dest, ExpectedSize: uint64(len(payload)),
			})
			out <- result{res: res, err: err}
		}()

		select {
		case <-secondStarted:
			close(releaseFirst)
			t.Fatal("second concurrent download opened the same destination while the first was active")
		case <-time.After(200 * time.Millisecond):
		}
		close(releaseFirst)
		for i := 0; i < 2; i++ {
			select {
			case r := <-out:
				if r.err != nil {
					t.Fatalf("download error: %v", r.err)
				}
				if r.res.Size != uint64(len(payload)) {
					t.Fatalf("download size = %d, want %d", r.res.Size, len(payload))
				}
			case <-time.After(5 * time.Second):
				t.Fatal("download did not finish")
			}
		}
		if got := maxActive.Load(); got != 1 {
			t.Fatalf("max concurrent GETs for same destination = %d, want 1", got)
		}
		if gets := getCount.Load(); gets != 2 {
			t.Fatalf("GET count = %d, want 2", gets)
		}
		got, err := os.ReadFile(dest)
		if err != nil {
			t.Fatalf("read destination: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatal("destination bytes corrupted by concurrent downloads")
		}
		if _, err := os.Stat(dest + partSuffix); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("part file still present after success: %v", err)
		}
	})

	t.Run("truncated body is not renamed", func(t *testing.T) {
		payload := []byte("short body")
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1024")
			w.Header().Set("ETag", `"trunc-v1"`)
			if r.Method == http.MethodHead {
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, herr := hj.Hijack(); herr == nil {
					_ = conn.Close()
				}
			}
		}))
		defer srv.Close()

		c := testClient(t)
		dest := filepath.Join(t.TempDir(), "truncated.bin")
		_, err := c.Download(context.Background(), DownloadRequest{
			URL: srv.URL + "/truncated.bin", DestPath: dest,
		})
		if !errors.Is(err, ErrSizeMismatch) {
			t.Fatalf("Download error = %v, want ErrSizeMismatch", err)
		}
		if _, statErr := os.Stat(dest); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("truncated download was renamed to destination: %v", statErr)
		}
		part, perr := os.ReadFile(dest + partSuffix)
		if perr != nil {
			t.Fatalf("expected resumable part file to remain: %v", perr)
		}
		if !bytes.Equal(part, payload) {
			t.Fatalf("part bytes = %q, want %q", part, payload)
		}
	})
}
