package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/storage"
)

func m35NewTokenService(t *testing.T) (*RemoteTokenService, *storage.Repository, *m35Clock) {
	t.Helper()
	ctx := context.Background()
	clock := newM35Clock()
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(ctx) })
	repo := storage.NewRepository(db)
	svc, err := NewRemoteTokenService(repo, clock.Now, nil, 100)
	if err != nil {
		t.Fatalf("NewRemoteTokenService: %v", err)
	}
	return svc, repo, clock
}

func TestM35TokenAuthAndRotation(t *testing.T) {
	ctx := context.Background()
	h := newM35Harness(t, nil)

	// Missing / malformed / wrong credentials are all 401.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{name: "missing", token: ""},
		{name: "wrong", token: "ppr_v1_this-is-not-a-real-token"},
		{name: "wrong-prefix", token: "not-a-ppr-token"},
	} {
		resp, _ := h.request(t, http.MethodGet, "/api/v1/status", tc.token, nil, nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s token: status = %d, want 401", tc.name, resp.StatusCode)
		}
		if got := resp.Header.Get("WWW-Authenticate"); got != "Bearer" {
			t.Fatalf("%s token: WWW-Authenticate = %q", tc.name, got)
		}
	}

	// Tokens in the query string are refused outright.
	resp, _ := h.request(t, http.MethodGet, "/api/v1/status?token="+h.secret, "", nil, nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("query token: status = %d, want 401", resp.StatusCode)
	}

	// The valid bearer token authenticates.
	resp, body := h.request(t, http.MethodGet, "/api/v1/status", h.secret, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid token: status = %d (%s)", resp.StatusCode, body)
	}
	if !bytes.Contains(body, []byte(`"version":"0.54.0"`)) {
		t.Fatalf("status payload missing version: %s", body)
	}

	// The secret is never stored in plaintext at rest.
	raw, err := os.ReadFile(h.dbPath)
	if err != nil {
		t.Fatalf("read db: %v", err)
	}
	if bytes.Contains(raw, []byte(h.secret)) {
		t.Fatalf("plaintext token found in the SQLite database")
	}
	for _, info := range h.tokens.List() {
		if strings.Contains(fmt.Sprintf("%+v", info), h.secret) {
			t.Fatalf("List() leaked the token secret: %+v", info)
		}
	}

	// Rotation: --replace revokes the old token in the same call.
	first, err := h.tokens.Create(ctx, "first", 0, "")
	if err != nil {
		t.Fatalf("create first: %v", err)
	}
	second, err := h.tokens.Create(ctx, "second", 0, first.Info.TokenID)
	if err != nil {
		t.Fatalf("create second with replace: %v", err)
	}
	if _, ok := h.tokens.Authenticate(first.Secret); ok {
		t.Fatalf("replaced token still authenticates")
	}
	if _, ok := h.tokens.Authenticate(second.Secret); !ok {
		t.Fatalf("replacement token does not authenticate")
	}

	// Revocation takes effect on the next HTTP request.
	if _, _, err := h.tokens.Revoke(ctx, second.Info.TokenID); err != nil {
		t.Fatalf("revoke second: %v", err)
	}
	resp, _ = h.request(t, http.MethodGet, "/api/v1/status", second.Secret, nil, nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked token: status = %d, want 401", resp.StatusCode)
	}
	if revoked, already, err := h.tokens.Revoke(ctx, second.Info.TokenID); err != nil || revoked || !already {
		t.Fatalf("second revoke = (%v,%v,%v), want (false,true,nil)", revoked, already, err)
	}

	// Expiry is enforced from the shared clock.
	expiring, err := h.tokens.Create(ctx, "expiring", time.Hour, "")
	if err != nil {
		t.Fatalf("create expiring: %v", err)
	}
	h.clock.Advance(2 * time.Hour)
	if _, ok := h.tokens.Authenticate(expiring.Secret); ok {
		t.Fatalf("expired token still authenticates")
	}

	// last_used_at is debounced to one write per minute.
	touched, err := h.tokens.Create(ctx, "touched", 0, "")
	if err != nil {
		t.Fatalf("create touched: %v", err)
	}
	h.tokens.Touch(touched.Info.TokenID)
	firstUse := h.m35LastUsed(t, touched.Info.TokenID)
	h.clock.Advance(30 * time.Second)
	h.tokens.Touch(touched.Info.TokenID)
	if got := h.m35LastUsed(t, touched.Info.TokenID); got != firstUse {
		t.Fatalf("last_used_at advanced inside the debounce window: %d -> %d", firstUse, got)
	}
	h.clock.Advance(31 * time.Second)
	h.tokens.Touch(touched.Info.TokenID)
	if got := h.m35LastUsed(t, touched.Info.TokenID); got <= firstUse {
		t.Fatalf("last_used_at did not advance after the debounce window: %d", got)
	}

	// Tokens survive a restart: a fresh service over the same DB authenticates.
	restarted, err := NewRemoteTokenService(h.repo, h.clock.Now, nil, 100)
	if err != nil {
		t.Fatalf("restart token service: %v", err)
	}
	if _, ok := restarted.Authenticate(h.secret); !ok {
		t.Fatalf("token did not survive a token-service restart")
	}
}

// m35LastUsed returns the persisted last_used_at for a token.
func (h *m35Harness) m35LastUsed(t *testing.T, tokenID string) int64 {
	t.Helper()
	rec, err := h.repo.GetRemoteToken(context.Background(), tokenID)
	if err != nil {
		t.Fatalf("GetRemoteToken(%s): %v", tokenID, err)
	}
	return rec.LastUsedAt
}

func TestM35LoopbackDefaultAndLANOptIn(t *testing.T) {
	// Defaults are inert.
	if def := config.DefaultRemoteConfig(); def.Enabled || def.AllowLAN || def.AllowWildcardBind {
		t.Fatalf("remote defaults must be disabled and loopback-only: %+v", def)
	}

	// The api and diag loopback validators agree on the same address corpus.
	corpus := []string{
		"127.0.0.1:17425", "[::1]:17425", "localhost:17425",
		"0.0.0.0:17425", "[::]:17425", "192.0.2.10:17425", "", "not-an-address",
	}
	for _, addr := range corpus {
		apiErr := ValidateLoopbackAddr(addr)
		diagErr := diag.ValidateLoopbackAddr(addr)
		if (apiErr == nil) != (diagErr == nil) {
			t.Fatalf("validators disagree on %q: api=%v diag=%v", addr, apiErr, diagErr)
		}
	}

	daemon := newM35FakeDaemon()
	lib := newM35FakeLibrary(t)
	tokens, _, _ := m35NewTokenService(t)
	if _, err := tokens.Create(context.Background(), "phone", 0, ""); err != nil {
		t.Fatalf("create token: %v", err)
	}

	// Non-loopback without allow_lan.
	if _, err := NewRemoteServer(RemoteServerOptions{
		Bind: "192.168.1.10:17425", Daemon: daemon, Library: lib, Tokens: tokens,
	}); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("non-loopback bind without allow_lan: err = %v", err)
	}

	// Wildcard with allow_lan but without allow_wildcard_bind.
	if _, err := NewRemoteServer(RemoteServerOptions{
		Bind: "0.0.0.0:17425", AllowLAN: true, Daemon: daemon, Library: lib, Tokens: tokens,
	}); err == nil || !strings.Contains(err.Error(), "wildcard") {
		t.Fatalf("wildcard bind without allow_wildcard_bind: err = %v", err)
	}

	// LAN exposure with zero active tokens is refused.
	emptyTokens, _, _ := m35NewTokenService(t)
	if _, err := NewRemoteServer(RemoteServerOptions{
		Bind: "192.168.1.10:17425", AllowLAN: true, Daemon: daemon, Library: lib, Tokens: emptyTokens,
	}); err == nil || !strings.Contains(err.Error(), "active token") {
		t.Fatalf("LAN bind without a token: err = %v", err)
	}

	// A loopback console with zero tokens still starts (first-run provisioning).
	loopbackOnly, err := NewRemoteServer(RemoteServerOptions{
		Bind: "127.0.0.1:0", Daemon: daemon, Library: lib, Tokens: emptyTokens,
	})
	if err != nil {
		t.Fatalf("loopback console with zero tokens must start: %v", err)
	}
	_ = loopbackOnly.Shutdown(context.Background())

	// A busy port fails fast.
	h := newM35Harness(t, nil)
	if _, err := NewRemoteServer(RemoteServerOptions{
		Bind: h.srv.Addr(), Daemon: daemon, Library: lib, Tokens: tokens,
	}); err == nil {
		t.Fatalf("duplicate bind must fail")
	}

	// LAN mode gates peers before authentication.
	lan := newM35Harness(t, func(o *RemoteServerOptions) {
		o.AllowLAN = true
	})
	for _, tc := range []struct {
		name       string
		remoteAddr string
		want       int
	}{
		{name: "loopback", remoteAddr: "127.0.0.1:5555", want: http.StatusUnauthorized},
		{name: "private", remoteAddr: "192.168.1.5:5555", want: http.StatusUnauthorized},
		{name: "public", remoteAddr: "192.0.2.10:5555", want: http.StatusForbidden},
	} {
		req := lan.direct(http.MethodGet, "/api/v1/status", lan.srv.Addr(), tc.remoteAddr, "", nil)
		rec := httptest.NewRecorder()
		lan.srv.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("%s peer: status = %d, want %d", tc.name, rec.Code, tc.want)
		}
	}
}
