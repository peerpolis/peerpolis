package youtubesource

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestGrowingReaderFollowsDownload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "track.m4a")
	if err := os.WriteFile(path, []byte("abcd"), 0o600); err != nil {
		t.Fatal(err)
	}
	var ready atomic.Bool
	reader, err := newGrowingFileReader(context.Background(), path, 8, func() (JobState, int64, string) {
		if ready.Load() {
			return JobReady, 8, ""
		}
		return JobRunning, 8, ""
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, rerr := io.ReadAll(reader)
		done <- result{data: data, err: rerr}
	}()

	time.Sleep(150 * time.Millisecond)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("efgh")); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	ready.Store(true)

	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("read: %v", got.err)
		}
		if !bytes.Equal(got.data, []byte("abcdefgh")) {
			t.Fatalf("data = %q", got.data)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reader did not finish after the file grew")
	}
}

func TestGrowingReaderSeekWaitsForGrowth(t *testing.T) {
	path := filepath.Join(t.TempDir(), "track.m4a")
	if err := os.WriteFile(path, []byte("abcd"), 0o600); err != nil {
		t.Fatal(err)
	}
	var ready atomic.Bool
	reader, err := newGrowingFileReader(context.Background(), path, 8, func() (JobState, int64, string) {
		if ready.Load() {
			return JobReady, 8, ""
		}
		return JobRunning, 8, ""
	})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	go func() {
		time.Sleep(100 * time.Millisecond)
		f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
		_, _ = f.Write([]byte("efgh"))
		_ = f.Close()
		ready.Store(true)
	}()
	if _, err := reader.Seek(4, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(reader, buf); err != nil {
		t.Fatalf("read at 4: %v", err)
	}
	if string(buf) != "efgh" {
		t.Fatalf("read at 4 = %q", buf)
	}
}
