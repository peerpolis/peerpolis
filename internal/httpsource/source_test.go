package httpsource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testClient(t *testing.T) *Client {
	t.Helper()
	c, err := New(Config{
		UserAgent: "PeerPolisTest/0.0", Timeout: 5 * time.Second,
		Policy: Policy{Mode: "denylist", AllowPrivate: true, AllowLoopbackHTTP: true},
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return c
}

func TestDownloadAndRange(t *testing.T) {
	payload := []byte("archive file payload for the generic HTTP engine")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			http.ServeContent(w, r, "file.bin", time.Time{}, newBytesSeeker(payload))
			return
		}
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
		w.Header().Set("ETag", `"v1"`)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()
	c := testClient(t)
	dest := filepath.Join(t.TempDir(), "file.bin")
	sum := sha256.Sum256(payload)
	res, err := c.Download(context.Background(), DownloadRequest{
		URL: srv.URL + "/file.bin", DestPath: dest,
		ExpectedSize: uint64(len(payload)), SHA256: hex.EncodeToString(sum[:]),
	})
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	if res.Size != uint64(len(payload)) {
		t.Fatalf("size = %d", res.Size)
	}
	got, err := c.ReadRange(context.Background(), srv.URL+"/file.bin", 8, 6)
	if err != nil {
		t.Fatalf("range: %v", err)
	}
	if string(got) != "file p" {
		t.Fatalf("range = %q", got)
	}
	reader, err := c.OpenRangeReader(context.Background(), srv.URL+"/file.bin", int64(len(payload)))
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer reader.Close()
	buf := make([]byte, 5)
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	if n, err := reader.Read(buf); err != nil || n != 5 || string(buf) != "archi" {
		t.Fatalf("reader = %q err=%v", buf[:n], err)
	}
}

func TestPolicyRejectsNonAllowlistedHostInAllowlistMode(t *testing.T) {
	c, err := New(Config{Policy: Policy{Mode: "allowlist", Allowlist: []string{"archive.org"}}})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	if _, err := c.Probe(context.Background(), "https://example.invalid/x"); err == nil {
		t.Fatal("expected policy denial")
	}
}

func TestPolicyBlocksPrivateAndLoopback(t *testing.T) {
	c, err := New(Config{Policy: Policy{Mode: "denylist", Denylist: []string{}}})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	for _, raw := range []string{"http://127.0.0.1/x", "https://169.254.169.254/x"} {
		if _, err := c.Probe(context.Background(), raw); err == nil {
			t.Fatalf("expected block for %s", raw)
		}
	}
}

func TestDownloadRejectsSizeMismatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("short"))
	}))
	defer srv.Close()
	c := testClient(t)
	if _, err := c.Download(context.Background(), DownloadRequest{URL: srv.URL, DestPath: filepath.Join(t.TempDir(), "x"), ExpectedSize: 100}); err == nil {
		t.Fatal("expected size mismatch")
	}
}

func TestDownloadResume(t *testing.T) {
	payload := []byte("0123456789abcdef")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "f", time.Time{}, newBytesSeeker(payload))
	}))
	defer srv.Close()
	c := testClient(t)
	dest := filepath.Join(t.TempDir(), "f")
	part := dest + partSuffix
	if err := os.WriteFile(part, payload[:7], 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(part+".meta", []byte("\n\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	// No validators means the engine restarts from scratch; the final file must be exact.
	if _, err := c.Download(context.Background(), DownloadRequest{URL: srv.URL, DestPath: dest}); err != nil {
		t.Fatalf("download: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("file = %q err=%v", got, err)
	}
}

type bytesSeeker struct {
	data []byte
	pos  int64
}

func newBytesSeeker(b []byte) *bytesSeeker { return &bytesSeeker{data: b} }
func (b *bytesSeeker) Read(p []byte) (int, error) {
	if b.pos >= int64(len(b.data)) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.pos:])
	b.pos += int64(n)
	return n, nil
}
func (b *bytesSeeker) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		b.pos = off
	case io.SeekCurrent:
		b.pos += off
	case io.SeekEnd:
		b.pos = int64(len(b.data)) + off
	}
	return b.pos, nil
}

var _ = net.IPv4len
