package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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
