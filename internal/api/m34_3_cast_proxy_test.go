package api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestM34_3CastStreamProxyRangeAndExpiry(t *testing.T) {
	payload := []byte("0123456789abcdefghij")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/stream/youtube/token" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "audio/ogg")
		http.ServeContent(w, r, "track.ogg", time.Unix(1700000000, 0), strings.NewReader(string(payload)))
	}))
	defer upstream.Close()

	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, func(opts *MediaServerOptions) {
		opts.StreamBaseURL = upstream.URL
	})

	path, expires, err := f.server.RegisterCastStream(upstream.URL+"/stream/youtube/token", "audio/ogg", time.Hour)
	if err != nil {
		t.Fatalf("RegisterCastStream: %v", err)
	}
	if !strings.HasPrefix(path, "/cast/") || !expires.After(time.Now()) {
		t.Fatalf("path=%q expires=%v", path, expires)
	}

	req, _ := http.NewRequest(http.MethodGet, f.baseURL+path, nil)
	req.Header.Set("Range", "bytes=2-6")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET cast: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", resp.StatusCode)
	}
	if string(body) != string(payload[2:7]) {
		t.Fatalf("body = %q", body)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("Access-Control-Allow-Origin = %q", got)
	}
	if got := resp.Header.Get("Content-Range"); !strings.HasPrefix(got, "bytes 2-6/20") {
		t.Fatalf("Content-Range = %q", got)
	}

	preflight, _ := http.NewRequest(http.MethodOptions, f.baseURL+path, nil)
	preflightResp, err := http.DefaultClient.Do(preflight)
	if err != nil {
		t.Fatalf("OPTIONS: %v", err)
	}
	_ = preflightResp.Body.Close()
	if preflightResp.StatusCode != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d", preflightResp.StatusCode)
	}

	// Expiry is enforced on lookup.
	f.server.clock = func() time.Time { return time.Now().Add(3 * time.Hour) }
	expired, err := http.Get(f.baseURL + path)
	if err != nil {
		t.Fatalf("expired GET: %v", err)
	}
	_ = expired.Body.Close()
	if expired.StatusCode != http.StatusNotFound {
		t.Fatalf("expired status = %d, want 404", expired.StatusCode)
	}
}

func TestM34_3CastStreamRejectsForeignURLs(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, func(opts *MediaServerOptions) {
		opts.StreamBaseURL = "http://127.0.0.1:17420"
	})

	if _, _, err := f.server.RegisterCastStream("http://127.0.0.1:9999/stream/x", "audio/ogg", time.Hour); err == nil {
		t.Fatal("foreign loopback port was accepted")
	}
	if _, _, err := f.server.RegisterCastStream("http://127.0.0.1:17420/admin", "audio/ogg", time.Hour); err == nil {
		t.Fatal("path outside /stream/ was accepted")
	}
	if _, _, err := f.server.RegisterCastStream("https://127.0.0.1:17420/stream/x", "audio/ogg", time.Hour); err == nil {
		t.Fatal("https URL was accepted")
	}
}

func TestM34_4CastStreamProxyDoesNotAbortAfterHeaderTimeout(t *testing.T) {
	const chunks = 7
	var expected bytes.Buffer
	for i := 0; i < chunks; i++ {
		_, _ = fmt.Fprintf(&expected, "chunk-%d|", i)
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/stream/slow-body":
			w.Header().Set("Content-Type", "audio/ogg")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			if flusher != nil {
				flusher.Flush()
			}
			for i := 0; i < chunks; i++ {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(50 * time.Millisecond):
				}
				_, _ = fmt.Fprintf(w, "chunk-%d|", i)
				if flusher != nil {
					flusher.Flush()
				}
			}
		case "/stream/hung-header":
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, func(opts *MediaServerOptions) {
		opts.StreamBaseURL = upstream.URL
	})

	if f.server.castClient.Timeout != 0 {
		t.Fatalf("castClient.Timeout = %v, want 0 (no total body timeout)", f.server.castClient.Timeout)
	}
	tr, ok := f.server.castClient.Transport.(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("castClient.Transport = %T, want non-nil *http.Transport", f.server.castClient.Transport)
	}
	if tr.ResponseHeaderTimeout <= 0 {
		t.Fatalf("castClient.Transport.ResponseHeaderTimeout = %v, want > 0", tr.ResponseHeaderTimeout)
	}
	tr.ResponseHeaderTimeout = 100 * time.Millisecond

	slowPath, _, err := f.server.RegisterCastStream(upstream.URL+"/stream/slow-body", "audio/ogg", time.Hour)
	if err != nil {
		t.Fatalf("RegisterCastStream slow-body: %v", err)
	}
	resp, err := http.Get(f.baseURL + slowPath)
	if err != nil {
		t.Fatalf("GET slow-body: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read slow-body: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("slow-body status = %d, want 200", resp.StatusCode)
	}
	if !bytes.Equal(body, expected.Bytes()) {
		t.Fatalf("slow-body = %q, want %q", string(body), expected.String())
	}

	// A stalled upstream header must abort cleanly with 502 and release the stream slot.
	hungPath, _, err := f.server.RegisterCastStream(upstream.URL+"/stream/hung-header", "audio/ogg", time.Hour)
	if err != nil {
		t.Fatalf("RegisterCastStream hung-header: %v", err)
	}
	start := time.Now()
	hungResp, err := http.Get(f.baseURL + hungPath)
	if err != nil {
		t.Fatalf("GET hung-header: %v", err)
	}
	_ = hungResp.Body.Close()
	if hungResp.StatusCode != http.StatusBadGateway {
		t.Fatalf("hung-header status = %d, want 502", hungResp.StatusCode)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("hung-header took %v, want prompt ResponseHeaderTimeout abort", elapsed)
	}
	f.server.caps.mu.Lock()
	leaked := f.server.caps.streams
	f.server.caps.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("stream slots leaked after hung upstream: %d", leaked)
	}
}

func TestM34_4CastStreamAllowsParallelRangeProbes(t *testing.T) {
	payload := make([]byte, 16<<10)
	for i := range payload {
		payload[i] = byte((i*17 + 3) & 0xFF)
	}

	const parallel = 4
	var arrived atomic.Int32
	allArrived := make(chan struct{})
	var closeOnce sync.Once

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/stream/range-test" {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet && r.Header.Get("Range") != "" {
			if arrived.Add(1) == parallel {
				closeOnce.Do(func() { close(allArrived) })
			}
			select {
			case <-allArrived:
			case <-r.Context().Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
		w.Header().Set("Content-Type", "audio/flac")
		http.ServeContent(w, r, "track.flac", time.Unix(1700000000, 0), bytes.NewReader(payload))
	}))
	defer upstream.Close()

	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, func(opts *MediaServerOptions) {
		opts.StreamBaseURL = upstream.URL
	})

	castPath, _, err := f.server.RegisterCastStream(upstream.URL+"/stream/range-test", "audio/flac", time.Hour)
	if err != nil {
		t.Fatalf("RegisterCastStream: %v", err)
	}

	// HEAD must not leak a stream slot before parallel Range probes begin.
	headResp, err := http.Head(f.baseURL + castPath)
	if err != nil {
		t.Fatalf("HEAD cast: %v", err)
	}
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD status = %d, want 200", headResp.StatusCode)
	}

	var wg sync.WaitGroup
	errs := make(chan error, parallel)
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			start := idx * 1024
			end := start + 1023
			req, _ := http.NewRequest(http.MethodGet, f.baseURL+castPath, nil)
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			resp, rerr := http.DefaultClient.Do(req)
			if rerr != nil {
				errs <- fmt.Errorf("probe %d: %w", idx, rerr)
				return
			}
			body, berr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if berr != nil {
				errs <- fmt.Errorf("probe %d read: %w", idx, berr)
				return
			}
			if resp.StatusCode != http.StatusPartialContent {
				errs <- fmt.Errorf("probe %d status = %d, want 206", idx, resp.StatusCode)
				return
			}
			if !bytes.Equal(body, payload[start:end+1]) {
				errs <- fmt.Errorf("probe %d body mismatch", idx)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	f.server.caps.mu.Lock()
	leaked := f.server.caps.streams
	f.server.caps.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("stream slots leaked after parallel Range probes: %d", leaked)
	}
}

func TestM34_4CastArtValidatesMagicCapsAndCORS(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	now := time.Unix(1700000000, 0)
	var clockMu sync.Mutex
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, func(opts *MediaServerOptions) {
		opts.StreamBaseURL = upstream.URL
		opts.Clock = getNow
	})
	grpcSrv := &GRPCServer{mediaServer: f.server}
	streamURL := upstream.URL + "/stream/youtube/track"

	// Empty art_bytes preserves Core M34.3 compatibility with art_path == "".
	emptyResp, err := grpcSrv.RegisterCastStream(context.Background(), &pbv1.RegisterCastStreamRequest{
		StreamUrl:   streamURL,
		ContentType: "audio/ogg",
	})
	if err != nil {
		t.Fatalf("RegisterCastStream without art: %v", err)
	}
	if !strings.HasPrefix(emptyResp.GetPath(), "/cast/") {
		t.Fatalf("path = %q, want /cast/...", emptyResp.GetPath())
	}
	if emptyResp.GetArtPath() != "" {
		t.Fatalf("art_path = %q, want empty", emptyResp.GetArtPath())
	}

	// Valid JPEG, PNG, and WebP bytes are magic-byte sniffed (ignoring misleading ArtMime).
	cases := []struct {
		name     string
		bytes    []byte
		hint     string
		wantMIME string
	}{
		{
			name:     "jpeg",
			bytes:    []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01},
			hint:     "text/html",
			wantMIME: "image/jpeg",
		},
		{
			name:     "png",
			bytes:    []byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D},
			hint:     "image/jpeg",
			wantMIME: "image/png",
		},
		{
			name:     "webp",
			bytes:    []byte{'R', 'I', 'F', 'F', 0x10, 0x00, 0x00, 0x00, 'W', 'E', 'B', 'P', 'V', 'P', '8', ' '},
			hint:     "application/octet-stream",
			wantMIME: "image/webp",
		},
	}

	var firstArtPath string
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			regResp, rerr := grpcSrv.RegisterCastStream(context.Background(), &pbv1.RegisterCastStreamRequest{
				StreamUrl:   streamURL,
				ContentType: "audio/ogg",
				ArtBytes:    tc.bytes,
				ArtMime:     tc.hint,
			})
			if rerr != nil {
				t.Fatalf("RegisterCastStream(%s): %v", tc.name, rerr)
			}
			artPath := regResp.GetArtPath()
			if !strings.HasPrefix(artPath, "/cast-art/") {
				t.Fatalf("art_path = %q, want /cast-art/...", artPath)
			}
			if firstArtPath == "" {
				firstArtPath = artPath
			}
			token := strings.TrimPrefix(artPath, "/cast-art/")

			// GET serves exact bytes, sniffed MIME, security headers, ETag, and CORS.
			req, _ := http.NewRequest(http.MethodGet, f.baseURL+artPath, nil)
			req.Header.Set("Origin", "https://www.gstatic.com")
			resp, gerr := http.DefaultClient.Do(req)
			if gerr != nil {
				t.Fatalf("GET %s: %v", artPath, gerr)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", artPath, resp.StatusCode)
			}
			if !bytes.Equal(body, tc.bytes) {
				t.Fatalf("GET %s body mismatch", artPath)
			}
			if got := resp.Header.Get("Content-Type"); got != tc.wantMIME {
				t.Fatalf("Content-Type = %q, want %q", got, tc.wantMIME)
			}
			if got := resp.Header.Get("Cache-Control"); got != "private, max-age=300" {
				t.Fatalf("Cache-Control = %q", got)
			}
			if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("X-Content-Type-Options = %q", got)
			}
			if got := resp.Header.Get("ETag"); got != `"cast-art-`+token+`"` {
				t.Fatalf("ETag = %q, want %q", got, `"cast-art-`+token+`"`)
			}
			assertCORSAllowAll(t, resp)

			// HEAD works with CORS.
			headReq, _ := http.NewRequest(http.MethodHead, f.baseURL+artPath, nil)
			headResp, herr := http.DefaultClient.Do(headReq)
			if herr != nil {
				t.Fatalf("HEAD %s: %v", artPath, herr)
			}
			_ = headResp.Body.Close()
			if headResp.StatusCode != http.StatusOK || headResp.Header.Get("Content-Type") != tc.wantMIME {
				t.Fatalf("HEAD %s status=%d type=%q", artPath, headResp.StatusCode, headResp.Header.Get("Content-Type"))
			}
			assertCORSAllowAll(t, headResp)

			// OPTIONS returns 204 with CORS.
			optReq, _ := http.NewRequest(http.MethodOptions, f.baseURL+artPath, nil)
			optResp, oerr := http.DefaultClient.Do(optReq)
			if oerr != nil {
				t.Fatalf("OPTIONS %s: %v", artPath, oerr)
			}
			_ = optResp.Body.Close()
			if optResp.StatusCode != http.StatusNoContent {
				t.Fatalf("OPTIONS %s status = %d, want 204", artPath, optResp.StatusCode)
			}
			if got := optResp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
				t.Fatalf("OPTIONS Access-Control-Allow-Origin = %q", got)
			}
		})
	}

	// Non-LAN peer is rejected by guard with 403 Forbidden.
	nonLAN := httptest.NewRequest(http.MethodGet, firstArtPath, nil)
	nonLAN.RemoteAddr = "203.0.113.9:5555"
	rec := httptest.NewRecorder()
	f.server.server.Handler.ServeHTTP(rec, nonLAN)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-LAN %s status = %d, want 403", firstArtPath, rec.Code)
	}

	// Unknown token returns 404 with CORS.
	unkResp, err := http.Get(f.baseURL + "/cast-art/doesnotexist")
	if err != nil {
		t.Fatalf("GET unknown cast-art: %v", err)
	}
	_ = unkResp.Body.Close()
	if unkResp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown cast-art status = %d, want 404", unkResp.StatusCode)
	}
	if got := unkResp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("404 cast-art CORS = %q, want *", got)
	}

	// Non-image bytes and oversized payloads (> 512 KiB) fail with InvalidArgument.
	if _, err := grpcSrv.RegisterCastStream(context.Background(), &pbv1.RegisterCastStreamRequest{
		StreamUrl:   streamURL,
		ContentType: "audio/ogg",
		ArtBytes:    []byte("<?php echo 1; ?>"),
		ArtMime:     "image/jpeg",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("non-image art code = %v (err=%v), want InvalidArgument", status.Code(err), err)
	}

	oversized := make([]byte, castArtMaxBytes+1)
	copy(oversized, []byte{0xFF, 0xD8, 0xFF, 0xE0})
	if _, err := grpcSrv.RegisterCastStream(context.Background(), &pbv1.RegisterCastStreamRequest{
		StreamUrl:   streamURL,
		ContentType: "audio/ogg",
		ArtBytes:    oversized,
		ArtMime:     "image/jpeg",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized art code = %v (err=%v), want InvalidArgument", status.Code(err), err)
	}

	// Expiry: after 2h TTL, previously valid artwork returns 404.
	advanceClock(2*time.Hour + time.Minute)
	expResp, err := http.Get(f.baseURL + firstArtPath)
	if err != nil {
		t.Fatalf("GET expired cast-art: %v", err)
	}
	_ = expResp.Body.Close()
	if expResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expired cast-art status = %d, want 404", expResp.StatusCode)
	}

	// 64-entry cap: registering 65 entries evicts the oldest entry.
	jpeg := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F'}
	artPaths := make([]string, 0, castArtMaxEntries+1)
	for i := 0; i < castArtMaxEntries+1; i++ {
		advanceClock(time.Second)
		regResp, rerr := grpcSrv.RegisterCastStream(context.Background(), &pbv1.RegisterCastStreamRequest{
			StreamUrl:   streamURL,
			ContentType: "audio/ogg",
			ArtBytes:    jpeg,
		})
		if rerr != nil {
			t.Fatalf("cap registration %d: %v", i, rerr)
		}
		artPaths = append(artPaths, regResp.GetArtPath())
	}
	evictedResp, err := http.Get(f.baseURL + artPaths[0])
	if err != nil {
		t.Fatalf("GET evicted cast-art: %v", err)
	}
	_ = evictedResp.Body.Close()
	if evictedResp.StatusCode != http.StatusNotFound {
		t.Fatalf("oldest cast-art status = %d, want 404 after cap eviction", evictedResp.StatusCode)
	}
	newestResp, err := http.Get(f.baseURL + artPaths[len(artPaths)-1])
	if err != nil {
		t.Fatalf("GET newest cast-art: %v", err)
	}
	_ = newestResp.Body.Close()
	if newestResp.StatusCode != http.StatusOK {
		t.Fatalf("newest cast-art status = %d, want 200", newestResp.StatusCode)
	}
}
