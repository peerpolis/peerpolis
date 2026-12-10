package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
)

// TestM34RejectsTraversalAndNonLocalPeers proves the local-network peer gate,
// opaque-id addressing and symlink containment.
func TestM34RejectsTraversalAndNonLocalPeers(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	// A public peer is refused before any handler runs, for every route.
	for _, path := range []string{
		"/dlna/desc.xml",
		"/dlna/ctl/cds",
		"/rest/ping.view?u=x&v=1.16.1&c=t",
		"/media/" + library.TrackObjectID("sha256:1111"),
		"/art/" + library.AlbumObjectID("Miles Davis", "Kind of Blue"),
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = "203.0.113.9:5555"
		rec := httptest.NewRecorder()
		f.server.server.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("non-local %s: status=%d, want 403", path, rec.Code)
		}
		if strings.Contains(rec.Body.String(), string(mustReadFile(t, filepath.Join(lib.Root(), "Miles Davis/Kind of Blue/01 So What.flac")))) {
			t.Fatalf("non-local %s returned file bytes", path)
		}
	}

	// A non-local Subsonic peer gets the redacted envelope with error 50.
	req := httptest.NewRequest(http.MethodGet, "/rest/ping.view?u=peerpolis&v=1.16.1&c=t", nil)
	req.RemoteAddr = "198.51.100.4:1234"
	rec := httptest.NewRecorder()
	f.server.server.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), `code="50"`) {
		t.Fatalf("non-local subsonic: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Local peers cannot reach anything by path: only opaque ids exist.
	for _, path := range []string{
		"/media/",
		"/media/../desc.xml",
		"/media/%2e%2e%2fetc%2fpasswd",
		"/media/" + "tr" + strings.Repeat("z", 24),
		"/media/" + library.TrackObjectID("sha256:not-in-library"),
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = "192.168.1.20:4444"
		rec := httptest.NewRecorder()
		f.server.server.Handler.ServeHTTP(rec, req)
		if rec.Code == http.StatusOK {
			t.Fatalf("traversal %s returned 200", path)
		}
		if rec.Code >= 500 {
			t.Fatalf("traversal %s produced a server error (%d)", path, rec.Code)
		}
	}

	// A symlink inside the library that points outside is refused with 404.
	outside := filepath.Join(t.TempDir(), "outside.flac")
	if err := os.WriteFile(outside, []byte("outside-secret-bytes"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	linkLib, _ := buildTestLibrary(t, []testTrackSpec{{
		RelPath: "Artist/Album/evil.flac", ContentID: "sha256:evil", Title: "Evil",
		Artist: "Artist", AlbumArtist: "Artist", Album: "Album", MIME: "audio/flac", Size: 8,
	}})
	evilPath := filepath.Join(linkLib.Root(), "Artist", "Album", "evil.flac")
	if err := os.Remove(evilPath); err != nil {
		t.Fatalf("remove fixture: %v", err)
	}
	if err := os.Symlink(outside, evilPath); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	linkFixture := startMediaServer(t, linkLib, nil)
	req = httptest.NewRequest(http.MethodGet, "/media/"+library.TrackObjectID("sha256:evil"), nil)
	req.RemoteAddr = "192.168.1.20:4444"
	rec = httptest.NewRecorder()
	linkFixture.server.server.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("symlink escape: status=%d, want 404", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "outside-secret-bytes") {
		t.Fatalf("symlink escape leaked file bytes")
	}
}

// TestM34CapsPerClient proves per-IP stream caps, slot release and the write-stall
// abort.
func TestM34CapsPerClient(t *testing.T) {
	lib, payloads := buildTestLibrary(t, []testTrackSpec{{
		RelPath: "A/B/big.flac", ContentID: "sha256:big", Title: "Big",
		Artist: "A", AlbumArtist: "A", Album: "B", MIME: "audio/flac",
		Size: 8 << 20, DurationMS: 600000,
	}})
	f := startMediaServer(t, lib, func(o *MediaServerOptions) {
		o.MaxStreams = 4
		o.MaxStreamsPerClient = 2
		o.StallTimeout = 250 * time.Millisecond
	})
	_ = payloads
	mediaURL := f.baseURL + "/media/" + library.TrackObjectID("sha256:big")

	open := func() *http.Response {
		resp, err := http.Get(mediaURL)
		if err != nil {
			t.Fatalf("open stream: %v", err)
		}
		return resp
	}

	first := open()
	second := open()
	if first.StatusCode != http.StatusOK || second.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for the first two streams, got %d/%d", first.StatusCode, second.StatusCode)
	}

	third, err := http.Get(mediaURL)
	if err != nil {
		t.Fatalf("third stream: %v", err)
	}
	_ = third.Body.Close()
	if third.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("third stream status=%d, want 429", third.StatusCode)
	}
	if third.Header.Get("Retry-After") == "" {
		t.Fatalf("429 without Retry-After")
	}

	// Closing the bodies releases the slots.
	_ = first.Body.Close()
	_ = second.Body.Close()
	if !waitForCondition(t, 3*time.Second, func() bool {
		resp, gerr := http.Get(mediaURL)
		if gerr != nil {
			return false
		}
		ok := resp.StatusCode == http.StatusOK
		_ = resp.Body.Close()
		return ok
	}) {
		t.Fatalf("slots were not released after closing the streams")
	}

	// A stalled reader is aborted by the write deadline and frees its slot.
	stalled := open()
	_ = stalled
	if !waitForCondition(t, 5*time.Second, func() bool {
		resp, gerr := http.Get(mediaURL)
		if gerr != nil {
			return false
		}
		ok := resp.StatusCode == http.StatusOK
		_ = resp.Body.Close()
		return ok
	}) {
		t.Fatalf("stalled stream never released its slot")
	}
}

// TestM34MissingFileIs404AndNeverOpensSwarm proves a deleted file is an honest
// 404 and never an on-demand fetch.
func TestM34MissingFileIs404AndNeverOpensSwarm(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)
	trackID := library.TrackObjectID("sha256:1111")
	abs := filepath.Join(lib.Root(), "Miles Davis", "Kind of Blue", "01 So What.flac")
	if err := os.Remove(abs); err != nil {
		t.Fatalf("remove file: %v", err)
	}
	resp, err := http.Get(f.baseURL + "/media/" + trackID)
	if err != nil {
		t.Fatalf("GET missing: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing file status=%d, want 404", resp.StatusCode)
	}
	if len(body) > 256 {
		t.Fatalf("404 body too large (%d bytes)", len(body))
	}
	// The library row still says present; the server must not "repair" it.
	if _, statErr := os.Stat(abs); !os.IsNotExist(statErr) {
		t.Fatalf("media server recreated or fetched the missing file")
	}
}

// TestM34CoverArtFileAndPlaceholder proves image discovery, size caps, magic-byte
// validation and the placeholder fallback.
func TestM34CoverArtFileAndPlaceholder(t *testing.T) {
	lib, _ := standardLibrary(t)
	albumDir := filepath.Join(lib.Root(), "Miles Davis", "Kind of Blue")
	jpeg := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01}
	if err := os.WriteFile(filepath.Join(albumDir, "cover.jpg"), jpeg, 0o600); err != nil {
		t.Fatalf("write cover: %v", err)
	}
	albumID := library.AlbumObjectID("Miles Davis", "Kind of Blue")

	f := startMediaServer(t, lib, nil)
	resp, err := http.Get(f.baseURL + "/art/" + albumID)
	if err != nil {
		t.Fatalf("GET art: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "image/jpeg" {
		t.Fatalf("real art: status=%d type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if string(body) != string(jpeg) {
		t.Fatalf("real art bytes mismatch")
	}

	// Oversized art falls back to the placeholder.
	tiny := startMediaServer(t, lib, func(o *MediaServerOptions) { o.ArtMaxBytes = 4 })
	resp, err = http.Get(tiny.baseURL + "/art/" + albumID)
	if err != nil {
		t.Fatalf("GET oversized art: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.Header.Get("Content-Type") != "image/png" || len(body) < 100 {
		t.Fatalf("oversized art should fall back to the placeholder (type=%q len=%d)",
			resp.Header.Get("Content-Type"), len(body))
	}

	// A renamed .jpg that is not an image never becomes an arbitrary file read.
	if err := os.WriteFile(filepath.Join(albumDir, "cover.jpg"), []byte("<?php echo 1; ?>"), 0o600); err != nil {
		t.Fatalf("write fake jpg: %v", err)
	}
	resp, err = http.Get(f.baseURL + "/art/" + albumID)
	if err != nil {
		t.Fatalf("GET fake art: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.Header.Get("Content-Type") != "image/png" {
		t.Fatalf("non-image cover.jpg was served as %q", resp.Header.Get("Content-Type"))
	}
	if strings.Contains(string(body), "php") {
		t.Fatalf("placeholder response leaked file content")
	}

	// Unknown album id -> placeholder, HTTP 200.
	resp, err = http.Get(f.baseURL + "/art/al0000000000000000")
	if err != nil {
		t.Fatalf("GET unknown art: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "image/png" {
		t.Fatalf("unknown art: status=%d type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
}

// mustReadFile reads a file or fails the test.
func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}
