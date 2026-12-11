package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestM35StreamTicketsAndBrowserPlayback(t *testing.T) {
	ctx := context.Background()
	h := newM35Harness(t, nil)
	trackID := m35TrackObjectID(t, h, 0)

	resp, body := h.request(t, http.MethodPost, "/api/v1/library/tracks/"+trackID+"/ticket", h.secret, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mint status = %d (%s)", resp.StatusCode, body)
	}
	var minted map[string]any
	if err := json.Unmarshal(body, &minted); err != nil {
		t.Fatalf("decode mint: %v", err)
	}
	streamURL, _ := minted["url"].(string)
	if !strings.HasPrefix(streamURL, "/s/") {
		t.Fatalf("ticket url = %q, want /s/...", streamURL)
	}
	for _, forbidden := range []string{h.library.root, "Artist/Album", "stream/", h.secret} {
		if strings.Contains(string(body), forbidden) {
			t.Fatalf("mint payload leaked %q: %s", forbidden, body)
		}
	}
	if minted["mime_type"] != "audio/flac" {
		t.Fatalf("mime_type = %v", minted["mime_type"])
	}
	if minted["expires_at"] == "" {
		t.Fatalf("mint payload has no expires_at")
	}

	// The ticket alone authorizes the bytes on the phone: no Authorization header.
	resp, audio := h.request(t, http.MethodGet, streamURL, "", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", resp.StatusCode)
	}
	if len(audio) != 4096 || audio[0] != 'A' {
		t.Fatalf("stream bytes = %d (first %q), want 4096 'A' bytes", len(audio), audio[:1])
	}
	if got := resp.Header.Get("Content-Type"); got != "audio/flac" {
		t.Fatalf("Content-Type = %q, want audio/flac", got)
	}
	if got := resp.Header.Get("Accept-Ranges"); got != "bytes" {
		t.Fatalf("Accept-Ranges = %q", got)
	}
	if got := resp.Header.Get("Cache-Control"); !strings.Contains(got, "no-store") {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}

	// Range playback (scrubbing) returns a 206 with the requested window.
	resp, ranged := h.request(t, http.MethodGet, streamURL, "", nil, map[string]string{"Range": "bytes=0-99"})
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("range status = %d, want 206", resp.StatusCode)
	}
	if len(ranged) != 100 {
		t.Fatalf("range bytes = %d, want 100", len(ranged))
	}
	if got := resp.Header.Get("Content-Range"); got != "bytes 0-99/4096" {
		t.Fatalf("Content-Range = %q", got)
	}

	// HEAD probes metadata without a body.
	resp, headBody := h.request(t, http.MethodHead, streamURL, "", nil, nil)
	if resp.StatusCode != http.StatusOK || len(headBody) != 0 {
		t.Fatalf("HEAD status = %d len = %d", resp.StatusCode, len(headBody))
	}

	// A tampered ticket is a 404 (no oracle).
	if resp, _ := h.request(t, http.MethodGet, streamURL+"x", "", nil, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("tampered ticket status = %d, want 404", resp.StatusCode)
	}

	// Expired tickets are a 404; a fresh play re-mints successfully.
	h.clock.Advance(6 * time.Minute)
	if resp, _ := h.request(t, http.MethodGet, streamURL, "", nil, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expired ticket status = %d, want 404", resp.StatusCode)
	}
	resp, body = h.request(t, http.MethodPost, "/api/v1/library/tracks/"+trackID+"/ticket", h.secret, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("re-mint status = %d", resp.StatusCode)
	}
	if err := json.Unmarshal(body, &minted); err != nil {
		t.Fatalf("decode re-mint: %v", err)
	}
	streamURL = minted["url"].(string)
	if resp, _ := h.request(t, http.MethodGet, streamURL, "", nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("re-minted ticket status = %d, want 200", resp.StatusCode)
	}

	// Revoking the token invalidates every outstanding ticket immediately.
	if _, _, err := h.tokens.Revoke(ctx, h.tokenID); err != nil {
		t.Fatalf("revoke token: %v", err)
	}
	if resp, _ := h.request(t, http.MethodGet, streamURL, "", nil, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("ticket for a revoked token status = %d, want 404", resp.StatusCode)
	}

	// Unknown or malformed track ids never mint.
	other := newM35Harness(t, nil)
	if resp, _ := other.request(t, http.MethodPost, "/api/v1/library/tracks/tr_not_a_track/ticket", other.secret, nil, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown track mint status = %d, want 404", resp.StatusCode)
	}
}
