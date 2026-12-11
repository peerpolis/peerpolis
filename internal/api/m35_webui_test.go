package api

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
)

func TestM35WebUIAssetsAndCSP(t *testing.T) {
	h := newM35Harness(t, nil)

	// The shell loads without authentication and carries no data or token.
	resp, html := h.request(t, http.MethodGet, "/", "", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("index content type = %q", ct)
	}
	csp := resp.Header.Get("Content-Security-Policy")
	for _, want := range []string{
		"default-src 'none'", "script-src 'self'", "style-src 'self'",
		"connect-src 'self'", "media-src 'self'", "frame-ancestors 'none'",
	} {
		if !strings.Contains(csp, want) {
			t.Fatalf("CSP missing %q: %s", want, csp)
		}
	}
	if resp.Header.Get("X-Frame-Options") != "DENY" {
		t.Fatalf("X-Frame-Options = %q", resp.Header.Get("X-Frame-Options"))
	}
	if resp.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("X-Content-Type-Options missing")
	}
	if resp.Header.Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("Referrer-Policy missing")
	}
	if bytes.Contains(html, []byte("<script>")) {
		t.Fatalf("index contains an inline script")
	}
	if bytes.Contains(html, []byte("onclick=")) || bytes.Contains(html, []byte("javascript:")) {
		t.Fatalf("index contains inline event handlers")
	}
	if bytes.Contains(html, []byte("http://")) || bytes.Contains(html, []byte("https://")) {
		t.Fatalf("index references an external URL")
	}
	if !bytes.Contains(html, []byte(`<script src="/assets/app.js" defer>`)) {
		t.Fatalf("index does not load the same-origin script")
	}

	// Assets are same-origin, self-contained and cacheable per build.
	for _, name := range []string{"app.js", "app.css"} {
		resp, data := h.request(t, http.MethodGet, "/assets/"+name, "", nil, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /assets/%s status = %d", name, resp.StatusCode)
		}
		if resp.Header.Get("Content-Security-Policy") == "" {
			t.Fatalf("/assets/%s has no CSP", name)
		}
		for _, banned := range []string{"http://", "https://", "//cdn", "eval(", "new Function", "innerHTML", "javascript:", "document.cookie"} {
			if bytes.Contains(data, []byte(banned)) {
				t.Fatalf("/assets/%s contains %q", name, banned)
			}
		}
		etag := resp.Header.Get("ETag")
		if etag == "" {
			t.Fatalf("/assets/%s has no ETag", name)
		}
		resp, _ = h.request(t, http.MethodGet, "/assets/"+name, "", nil, map[string]string{"If-None-Match": etag})
		if resp.StatusCode != http.StatusNotModified {
			t.Fatalf("/assets/%s conditional status = %d, want 304", name, resp.StatusCode)
		}
	}

	// Static routes are read-only.
	if resp, _ := h.request(t, http.MethodPost, "/", "", nil, nil); resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST / status = %d, want 405", resp.StatusCode)
	}

	// The shell never requires or embeds a token.
	if bytes.Contains(html, []byte(h.secret)) {
		t.Fatalf("index embedded the access token")
	}
}
