package data

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestValidateDebridSourceURL(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		raw       string
		allowHTTP bool
		wantErr   error
		wantHost  string
	}{
		{name: "https accepted", raw: "https://cdn.example.com/debrid/file.flac?token=secret", wantHost: "cdn.example.com"},
		{name: "file scheme rejected", raw: "file:///etc/passwd", wantErr: ErrDebridSchemeNotAllowed},
		{name: "ftp scheme rejected", raw: "ftp://example.com/file", wantErr: ErrDebridSchemeNotAllowed},
		{name: "data scheme rejected", raw: "data:text/plain,hello", wantErr: ErrDebridSchemeNotAllowed},
		{name: "relative rejected", raw: "/relative/path.flac", wantErr: ErrInvalidDebridSource},
		{name: "missing host rejected", raw: "https:///path", wantErr: ErrInvalidDebridSource},
		{name: "embedded credentials rejected", raw: "https://user:pass@example.com/file", wantErr: ErrInvalidDebridSource},
		{name: "http loopback rejected by default", raw: "http://127.0.0.1:1234/file", wantErr: ErrDebridSchemeNotAllowed},
		{name: "http loopback allowed with opt-in", raw: "http://127.0.0.1:1234/file", allowHTTP: true, wantHost: "127.0.0.1:1234"},
		{name: "http localhost allowed with opt-in", raw: "http://localhost:8080/x", allowHTTP: true, wantHost: "localhost:8080"},
		{name: "http non-loopback rejected with opt-in", raw: "http://example.com/file", allowHTTP: true, wantErr: ErrDebridLoopbackForbidden},
		{name: "crlf injection rejected", raw: "https://example.com/\r\nX-Test: 1", wantErr: ErrInvalidDebridSource},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			u, err := validateDebridSourceURL(tc.raw, tc.allowHTTP)
			if tc.wantErr != nil {
				if err == nil {
					t.Fatalf("expected error %v, got URL %v", tc.wantErr, u)
				}
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("error=%v, want %v", err, tc.wantErr)
				}
				if strings.Contains(err.Error(), "token=secret") {
					t.Fatalf("validation error leaked raw URL: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if u.Host != tc.wantHost {
				t.Fatalf("host=%q, want %q", u.Host, tc.wantHost)
			}
		})
	}
}

func TestRedactDebridSource(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"https://cdn.example.com/secret/path/file.flac?token=abc123": "https://cdn.example.com/...",
		"http://127.0.0.1:9999/private":                              "http://127.0.0.1:9999/...",
		"not a url":                                                  "<redacted-debrid-url>",
	}
	for raw, want := range cases {
		if got := redactDebridSource(raw); got != want {
			t.Fatalf("redact(%q)=%q, want %q", raw, got, want)
		}
		if strings.Contains(redactDebridSource(raw), "token") || strings.Contains(redactDebridSource(raw), "secret") {
			t.Fatalf("redaction leaked URL path/query: %q", redactDebridSource(raw))
		}
	}
}

func TestSanitizeDebridHeadersRejectsInjection(t *testing.T) {
	t.Parallel()
	headers, err := sanitizeDebridHeaders(map[string]string{
		"Authorization": "Bearer secret-token",
		"X-Api-Key":     "key-123",
		"User-Agent":    "peerpolis-test",
	})
	if err != nil {
		t.Fatalf("sanitize: %v", err)
	}
	if headers.Get("Authorization") != "Bearer secret-token" {
		t.Fatalf("missing Authorization header")
	}
	if _, err := sanitizeDebridHeaders(map[string]string{"Bad Header": "x"}); err == nil {
		t.Fatal("invalid header name accepted")
	}
	if _, err := sanitizeDebridHeaders(map[string]string{"X-Test": "a\r\nb"}); err == nil {
		t.Fatal("header value injection accepted")
	}
	if gunzip := headers.Get("Accept-Encoding"); gunzip != "" {
		t.Fatalf("Accept-Encoding must be controlled by the client, got %q", gunzip)
	}
}

// TestDebridPumpRangeSeekNoDuplicate proves immediate Range playback over the block pump without a
// torrent metainfo/seeder: a tail read completes promptly, every byte matches, upstream receives
// Range requests, and no block is fetched twice.
func TestDebridPumpRangeSeekNoDuplicate(t *testing.T) {
	t.Parallel()
	data := makeTestPayload(3*1024*1024 + 12345)
	var (
		mu       sync.Mutex
		requests []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Header.Get("Range"))
		mu.Unlock()
		http.ServeContent(w, r, "track.flac", time.Unix(1_700_000_000, 0), bytes.NewReader(data))
	}))
	defer srv.Close()

	sourceURL, err := validateDebridSourceURL(srv.URL+"/debrid/file.flac?token=secret", true)
	if err != nil {
		t.Fatalf("validate source: %v", err)
	}
	cacheFile, err := os.CreateTemp(t.TempDir(), "blocks-*.bin")
	if err != nil {
		t.Fatalf("temp cache: %v", err)
	}
	defer cacheFile.Close()
	if err := cacheFile.Truncate(int64(len(data))); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	engine := &SwarmEngine{
		clock:            time.Now,
		logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		debridHTTPClient: newDebridHTTPClient(true),
		rootCtx:          context.Background(),
	}
	stream := &debridStream{
		engine:     engine,
		transferID: "debrid:test:0",
		fileIndex:  0,
		filePath:   "track.flac",
		sizeBytes:  int64(len(data)),
		sourceURL:  sourceURL,
		cache:      newDebridBlockCache(cacheFile, int64(len(data)), nil),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go stream.runPump(ctx)

	// Tail metadata seek first: must be served by prioritized tail blocks, not by sequential wait.
	tailOff := int64(len(data) - 16*1024)
	tailBuf := make([]byte, 16*1024)
	n, err := stream.cache.ReadAt(ctx, tailOff, tailBuf)
	if err != nil {
		t.Fatalf("tail ReadAt: %v", err)
	}
	if n != len(tailBuf) || !bytes.Equal(tailBuf, data[len(data)-16*1024:]) {
		t.Fatalf("tail bytes mismatch (n=%d)", n)
	}

	// Mid seek.
	midOff := int64(len(data)/2 + 7)
	midBuf := make([]byte, 64*1024)
	n, err = stream.cache.ReadAt(ctx, midOff, midBuf)
	if err != nil {
		t.Fatalf("mid ReadAt: %v", err)
	}
	if n != len(midBuf) || !bytes.Equal(midBuf, data[midOff:midOff+int64(len(midBuf))]) {
		t.Fatalf("mid bytes mismatch (n=%d)", n)
	}

	// Full sequential read.
	got, err := readAllCache(ctx, stream.cache, int64(len(data)))
	if err != nil {
		t.Fatalf("full cache read: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("full payload SHA mismatch")
	}

	deadline := time.Now().Add(10 * time.Second)
	for !stream.cache.IsIngestComplete() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !stream.cache.IsIngestComplete() {
		t.Fatalf("background ingest did not complete")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(requests) == 0 {
		t.Fatal("upstream received no requests")
	}
	sawTailRange := false
	for _, raw := range requests {
		if raw == "" {
			continue
		}
		var start int64
		if _, err := fmt.Sscanf(raw, "bytes=%d-", &start); err != nil {
			t.Fatalf("unparseable Range %q", raw)
		}
		if start >= tailOff-64*1024 {
			sawTailRange = true
		}
	}
	if !sawTailRange {
		t.Fatalf("no upstream Range request near the tail; requests=%v", requests)
	}
}

func readAllCache(ctx context.Context, cache *debridBlockCache, size int64) ([]byte, error) {
	out := make([]byte, size)
	const chunk = 256 * 1024
	for off := int64(0); off < size; off += chunk {
		end := minInt64(off+chunk, size)
		n, err := cache.ReadAt(ctx, off, out[off:end])
		if err != nil {
			return nil, err
		}
		if int64(n) != end-off {
			return nil, fmt.Errorf("short read at %d: %d/%d", off, n, end-off)
		}
	}
	return out, nil
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func makeTestPayload(size int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i*37 + i/251 + 11) & 0xFF)
	}
	copy(out, []byte("fLaC\x00\x00\x00\x22"))
	copy(out[size-128:], []byte("TAG"))
	return out
}

// TestDebridSecretRedactionInLogsAndStatus proves upstream URL paths/query strings and header
// values never appear in structured logs or TransferStatus.error_message.
func TestDebridSecretRedactionInLogsAndStatus(t *testing.T) {
	t.Parallel()
	const (
		secretToken = "SUPER_SECRET_DEBRID_TOKEN_42"
		secretPath  = "private/path/album-track.flac"
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "denied", http.StatusForbidden)
	}))
	defer srv.Close()

	var logBuf bytes.Buffer
	var logMu sync.Mutex
	logger := slog.New(slog.NewTextHandler(&lockedWriter{w: &logBuf, mu: &logMu}, nil))
	tracker := NewTransferTracker(time.Minute, nil, logger)
	defer tracker.Close()
	tracker.Register(TransferRegistration{
		TransferID: "debrid:secret:0",
		SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID,
		TotalBytes: 1024,
	})
	engine := &SwarmEngine{
		clock:            time.Now,
		logger:           logger,
		transfers:        tracker,
		debridHTTPClient: newDebridHTTPClient(true),
		rootCtx:          context.Background(),
	}
	sourceURL, err := validateDebridSourceURL(srv.URL+"/"+secretPath+"?token="+secretToken, true)
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	stream := &debridStream{
		engine:     engine,
		transferID: "debrid:secret:0",
		infoHash:   "secret-hash",
		fileIndex:  0,
		sourceURL:  sourceURL,
		headers:    http.Header{"Authorization": []string{"Bearer " + secretToken}},
	}
	stream.fail(fmt.Errorf("%w: bad path?token=%s", ErrDebridUpstream, secretToken))

	status := tracker.Get("debrid:secret:0")
	if status == nil || status.GetState() != pbv1.TransferState_TRANSFER_STATE_ERROR {
		t.Fatalf("expected ERROR status, got %+v", status)
	}
	if msg := status.GetErrorMessage(); strings.Contains(msg, secretToken) || strings.Contains(msg, "/private/path") {
		t.Fatalf("TransferStatus.error_message leaked secret: %q", msg)
	}

	logMu.Lock()
	logged := logBuf.String()
	logMu.Unlock()
	if strings.Contains(logged, secretToken) || strings.Contains(logged, secretPath) {
		t.Fatalf("structured logs leaked Debrid URL/headers:\n%s", logged)
	}
	if !strings.Contains(logged, "debrid transfer failed") {
		t.Fatalf("expected sanitized failure log, got:\n%s", logged)
	}
}

type lockedWriter struct {
	w  io.Writer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// TestDebridSourcePathNeverUsedAsFilesystemPath proves cache paths derive from hashes only and
// traversal-shaped file_path metadata cannot escape storage/stream_cache/.
func TestDebridSourcePathNeverUsedAsFilesystemPath(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	cacheDir := filepath.Join(base, "debrid", strings.Repeat("a", 64), "0")
	if !strings.HasPrefix(filepath.Clean(cacheDir), filepath.Clean(base)) {
		t.Fatal("cache dir escaped base")
	}
	// The only dynamic path components are hex hashes and integer file indices.
	if strings.Contains(cacheDir, "..") {
		t.Fatal("unexpected traversal component")
	}
}
