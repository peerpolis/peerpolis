package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/diag"
)

func TestM35RejectsCSRFAndOversizedBodies(t *testing.T) {
	h := newM35Harness(t, func(o *RemoteServerOptions) {
		o.MaxBodyBytes = 1024
	})
	closePath := "/api/v1/transfers/tr_one/close"
	jsonBody := []byte(`{"drop_cache":false}`)

	// A cross-site Origin is refused even with a valid token.
	resp, _ := h.request(t, http.MethodPost, closePath, h.secret, jsonBody, map[string]string{
		"Origin": "https://evil.example",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin POST status = %d, want 403", resp.StatusCode)
	}

	// Sec-Fetch-Site: cross-site is refused too.
	resp, _ = h.request(t, http.MethodPost, closePath, h.secret, jsonBody, map[string]string{
		"Sec-Fetch-Site": "cross-site",
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("Sec-Fetch-Site cross-site status = %d, want 403", resp.StatusCode)
	}

	// A same-origin POST is accepted.
	resp, body := h.request(t, http.MethodPost, closePath, h.secret, jsonBody, map[string]string{
		"Origin": "http://" + h.srv.Addr(),
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("same-origin POST status = %d (%s), want 200", resp.StatusCode, body)
	}

	// Non-JSON content types are refused (a form POST cannot carry JSON).
	resp, _ = h.request(t, http.MethodPost, "/api/v1/transfers/tr_two/close", h.secret,
		[]byte(`drop_cache=false`), map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("form POST status = %d, want 415", resp.StatusCode)
	}

	// Bodies over the cap are refused.
	big := []byte(`{"drop_cache":false,"padding":"` + strings.Repeat("a", 4096) + `"}`)
	resp, _ = h.request(t, http.MethodPost, "/api/v1/transfers/tr_two/close", h.secret, big, nil)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d, want 413", resp.StatusCode)
	}

	// OPTIONS is not a supported method and never returns CORS headers.
	resp, _ = h.request(t, http.MethodOptions, "/api/v1/transfers/tr_one", h.secret, nil, map[string]string{
		"Origin": "https://evil.example",
	})
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("OPTIONS status = %d, want 405", resp.StatusCode)
	}
	if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("OPTIONS leaked Access-Control-Allow-Origin: %q", got)
	}

	// A wrong method on a known path is 405 with an Allow header.
	resp, _ = h.request(t, http.MethodGet, closePath, h.secret, nil, nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET close status = %d, want 405", resp.StatusCode)
	}
	if allow := resp.Header.Get("Allow"); allow != http.MethodPost {
		t.Fatalf("Allow = %q, want POST", allow)
	}

	// A foreign Host header is rejected (DNS-rebinding defense).
	req := h.direct(http.MethodGet, "/api/v1/status", "evil.example", "127.0.0.1:5555", h.secret, nil)
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("foreign Host status = %d, want 400", rec.Code)
	}

	// No authenticated response ever carries an Access-Control-Allow-* header.
	resp, _ = h.request(t, http.MethodGet, "/api/v1/status", h.secret, nil, nil)
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("API leaked CORS headers")
	}
}

func TestM35RateLimitsAndAuthThrottle(t *testing.T) {
	// Per-token request budget.
	limited := newM35Harness(t, func(o *RemoteServerOptions) {
		o.RequestsPerSecond = 1
		o.RequestsBurst = 1
	})
	if resp, _ := limited.request(t, http.MethodGet, "/api/v1/status", limited.secret, nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", resp.StatusCode)
	}
	resp, body := limited.request(t, http.MethodGet, "/api/v1/status", limited.secret, nil, nil)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 (%s)", resp.StatusCode, body)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatalf("429 response has no Retry-After")
	}

	// Per-IP authentication-failure budget.
	throttled := newM35Harness(t, func(o *RemoteServerOptions) {
		o.AuthFailuresPerMinute = 2
	})
	for i := 0; i < 2; i++ {
		if resp, _ := throttled.request(t, http.MethodGet, "/api/v1/status", "ppr_v1_wrong", nil, nil); resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("failure %d status = %d, want 401", i+1, resp.StatusCode)
		}
	}
	if resp, _ := throttled.request(t, http.MethodGet, "/api/v1/status", "ppr_v1_wrong", nil, nil); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("throttled status = %d, want 429", resp.StatusCode)
	}
	// The budget is per address: a valid request from the same address is also
	// refused while throttled, which prevents oracle work.
	if resp, _ := throttled.request(t, http.MethodGet, "/api/v1/status", throttled.secret, nil, nil); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("valid request while throttled = %d, want 429", resp.StatusCode)
	}
}

func TestM35AuditRedactionAndDiagnostics(t *testing.T) {
	ctx := context.Background()
	h := newM35Harness(t, nil)

	// Exercise both audited actions.
	if resp, _ := h.request(t, http.MethodPost, "/api/v1/transfers/tr_one/close", h.secret, nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("close failed: %d", resp.StatusCode)
	}
	trackID := m35TrackObjectID(t, h, 0)
	if resp, _ := h.request(t, http.MethodPost, "/api/v1/library/tracks/"+trackID+"/ticket", h.secret, nil, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("ticket mint failed: %d", resp.StatusCode)
	}

	rows, err := h.tokens.RecentAudit(ctx, 20)
	if err != nil {
		t.Fatalf("RecentAudit: %v", err)
	}
	actions := map[string]bool{}
	for _, row := range rows {
		actions[row.Action] = true
		encoded, _ := json.Marshal(row)
		if strings.Contains(string(encoded), h.secret) {
			t.Fatalf("audit row leaked the token secret: %s", encoded)
		}
		if strings.Contains(row.Target, "/") {
			t.Fatalf("audit target looks like a path: %q", row.Target)
		}
	}
	if !actions["transfer.close"] || !actions["stream.ticket"] {
		t.Fatalf("audit actions = %v, want transfer.close and stream.ticket", actions)
	}

	// Status and diagnostics expose only redacted counts/URLs.
	status := h.srv.Status()
	encoded, _ := json.Marshal(status)
	if strings.Contains(string(encoded), h.secret) {
		t.Fatalf("status leaked the token secret")
	}
	if status.TokensActive == 0 || status.Bind == "" || status.StartedAt == 0 {
		t.Fatalf("status missing fields: %+v", status)
	}
	telemetry := h.srv.RemoteControlTelemetry()
	if !telemetry.Enabled || telemetry.TokensActive == 0 {
		t.Fatalf("telemetry missing fields: %+v", telemetry)
	}

	// Prometheus families render without secrets.
	metrics := diag.RenderNodeMetrics(&diag.DiagnosticsSnapshot{
		RemoteControl: &diag.RemoteControlTelemetrySnapshot{
			Enabled: true, TokensActive: 2, RequestsTotal: 5, AuthFailuresTotal: 1,
			RateLimitedTotal: 1, TicketMintsTotal: 3, ActiveStreams: 1, AuditRows: 4,
		},
	})
	for _, want := range []string{
		"peerpolis_remote_control_up 1",
		"peerpolis_remote_tokens_active 2",
		"peerpolis_remote_requests_total 5",
		"peerpolis_remote_ticket_mints_total 3",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q\n%s", want, metrics)
		}
	}
	if strings.Contains(metrics, h.secret) {
		t.Fatalf("metrics leaked the token secret")
	}
}

func TestM35TrustedForwardedForFromLoopbackProxy(t *testing.T) {
	h := newM35Harness(t, func(o *RemoteServerOptions) {
		o.TrustForwardedHeaders = true
	})
	req := h.direct(http.MethodPost, "/api/v1/transfers/tr_one/close", h.srv.Addr(), "127.0.0.1:5555", h.secret, nil)
	req.Header.Set("X-Forwarded-For", "203.0.113.9, 10.0.0.1")
	rec := httptest.NewRecorder()
	h.srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("proxied close status = %d (%s)", rec.Code, rec.Body.String())
	}
	rows, err := h.tokens.RecentAudit(context.Background(), 20)
	if err != nil {
		t.Fatalf("RecentAudit: %v", err)
	}
	for _, row := range rows {
		if row.Action == "transfer.close" {
			if row.ClientIP != "203.0.113.9" {
				t.Fatalf("audit client ip = %q, want the first X-Forwarded-For entry", row.ClientIP)
			}
			return
		}
	}
	t.Fatalf("transfer.close audit row not found: %#v", rows)
}
