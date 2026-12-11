package api

import (
	"net/http"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/library"
)

// UI-facing cast receivers fetch /media/ and /art/ cross-origin; M34.1 makes
// that contract explicit without touching the credentialed /rest/ face.

func assertCORSAllowAll(t *testing.T, resp *http.Response) {
	t.Helper()
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want *", got)
	}
	if got := resp.Header.Get("Cross-Origin-Resource-Policy"); got != "cross-origin" {
		t.Fatalf("Cross-Origin-Resource-Policy = %q", got)
	}
	if got := resp.Header.Get("Access-Control-Expose-Headers"); !strings.Contains(got, "Content-Range") ||
		!strings.Contains(got, "Accept-Ranges") || !strings.Contains(got, "ETag") {
		t.Fatalf("Access-Control-Expose-Headers = %q", got)
	}
}

func TestM34_1MediaCORSHeaders(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)
	trackID := library.TrackObjectID("sha256:1111")

	t.Run("range GET", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodGet, f.baseURL+"/media/"+trackID, nil)
		req.Header.Set("Origin", "https://www.gstatic.com")
		req.Header.Set("Range", "bytes=0-9")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("range GET: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("status = %d, want 206", resp.StatusCode)
		}
		assertCORSAllowAll(t, resp)
		if got := resp.Header.Get("Content-Range"); !strings.HasPrefix(got, "bytes 0-9/") {
			t.Fatalf("Content-Range = %q", got)
		}
	})

	t.Run("HEAD", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodHead, f.baseURL+"/media/"+trackID, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HEAD: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d", resp.StatusCode)
		}
		assertCORSAllowAll(t, resp)
	})

	t.Run("art", func(t *testing.T) {
		albumID := library.AlbumObjectID("Miles Davis", "Kind of Blue")
		resp, err := http.Get(f.baseURL + "/art/" + albumID)
		if err != nil {
			t.Fatalf("GET art: %v", err)
		}
		_ = resp.Body.Close()
		assertCORSAllowAll(t, resp)
	})

	t.Run("not found still advertises CORS", func(t *testing.T) {
		resp, err := http.Get(f.baseURL + "/media/trdoesnotexist")
		if err != nil {
			t.Fatalf("GET missing: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", resp.StatusCode)
		}
		if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
			t.Fatalf("404 Access-Control-Allow-Origin = %q", got)
		}
	})
}

func TestM34_1Preflight(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)
	// Deliberately unknown: a preflight must not require the object to exist.
	target := f.baseURL + "/media/trdoesnotexist"

	req, _ := http.NewRequest(http.MethodOptions, target, nil)
	req.Header.Set("Origin", "https://www.gstatic.com")
	req.Header.Set("Access-Control-Request-Method", "GET")
	req.Header.Set("Access-Control-Request-Headers", "range")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("OPTIONS: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", resp.StatusCode)
	}
	if got := resp.Header.Get("Access-Control-Allow-Methods"); !strings.Contains(got, "GET") ||
		!strings.Contains(got, "HEAD") || !strings.Contains(got, "OPTIONS") {
		t.Fatalf("Access-Control-Allow-Methods = %q", got)
	}
	if got := resp.Header.Get("Access-Control-Allow-Headers"); !strings.Contains(strings.ToLower(got), "range") {
		t.Fatalf("Access-Control-Allow-Headers = %q", got)
	}
	if got := resp.Header.Get("Access-Control-Max-Age"); got != "600" {
		t.Fatalf("Access-Control-Max-Age = %q", got)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("OPTIONS Access-Control-Allow-Origin = %q", got)
	}

	// Artwork preflight follows the same contract.
	artReq, _ := http.NewRequest(http.MethodOptions, f.baseURL+"/art/aldoesnotexist", nil)
	artResp, err := http.DefaultClient.Do(artReq)
	if err != nil {
		t.Fatalf("OPTIONS art: %v", err)
	}
	_ = artResp.Body.Close()
	if artResp.StatusCode != http.StatusNoContent {
		t.Fatalf("art OPTIONS status = %d", artResp.StatusCode)
	}
	if got := artResp.Header.Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("art OPTIONS Access-Control-Allow-Origin = %q", got)
	}
}

func TestM34_1RestStaysWithoutCORS(t *testing.T) {
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)

	resp, _ := getSubsonic(t, f, "ping", subsonicAuthValues("", "c19b2d", nil))
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("Subsonic /rest/ advertises CORS: %q", got)
	}
}
