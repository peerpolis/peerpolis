package youtubesource

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Core M29: credential-free session diagnostics and read-only public playlist
// resolution. Every test is hermetic: loopback InnerTube doubles and the fake yt-dlp
// binary only.

func m29FakeImmediate(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestM29SessionVerdictMatrix(t *testing.T) {
	f := newFixture(t, false)
	ctx := context.Background()

	// disabled
	f.cfg.Enabled = false
	if st := f.svc.SessionStatus(ctx); st.State != SessionDisabled {
		t.Fatalf("disabled state = %s", st.State)
	}

	// ready
	f.cfg.Enabled = true
	f.cfg.BinaryPath = fakeYtDlpBin
	f.svc.BinaryManager().Invalidate()
	if st := f.svc.SessionStatus(ctx); st.State != SessionOK {
		t.Fatalf("ready state = %s (%s)", st.State, st.Reason)
	}

	// binary missing
	f.cfg.BinaryPath = ""
	f.cfg.AllowSystemPath = false
	f.svc.BinaryManager().Invalidate()
	if st := f.svc.SessionStatus(ctx); st.State != SessionNoBinary {
		t.Fatalf("missing binary state = %s", st.State)
	}

	// classification vocabulary
	cases := []struct {
		err   error
		want  SessionState
		label string
	}{
		{fmt.Errorf("youtube music http status 403"), SessionExpired, "403"},
		{fmt.Errorf("Sign in to confirm your age. This video may be inappropriate"), SessionAgeWall, "age"},
		{fmt.Errorf("Before you continue to YouTube: consent"), SessionConsentWall, "consent"},
		{fmt.Errorf("Private video. Sign in if you've been granted access"), SessionPrivate, "private"},
		{context.DeadlineExceeded, SessionNetwork, "deadline"},
	}
	for _, tc := range cases {
		got, reason := classifySessionError(tc.err)
		if got != tc.want {
			t.Fatalf("%s: class = %s (%s), want %s", tc.label, got, reason, tc.want)
		}
	}

	// a fresh issue wins over the local "ready" verdict, and expires.
	f.cfg.BinaryPath = fakeYtDlpBin
	f.svc.BinaryManager().Invalidate()
	f.svc.SetSessionClock(func() time.Time { return time.Unix(1_800_000_000, 0).UTC() })
	f.svc.noteSessionIssue(fmt.Errorf("youtube music http status 401"))
	if st := f.svc.SessionStatus(ctx); st.State != SessionExpired || st.RenewalHint == "" || st.CookiesConfigured {
		t.Fatalf("expired verdict = %+v", st)
	}
	f.svc.SetSessionClock(func() time.Time { return time.Unix(1_800_000_000, 0).UTC().Add(2 * sessionIssueTTL) })
	if st := f.svc.SessionStatus(ctx); st.State != SessionOK {
		t.Fatalf("stale issue must expire, got %s", st.State)
	}
}

func TestM29SessionSecretNeverLoggedOrReturned(t *testing.T) {
	f := newFixture(t, false)
	f.cfg.Enabled = true
	f.cfg.BinaryPath = fakeYtDlpBin
	cookiePath := filepath.Join(f.dir, "cookies.txt")
	const secret = "SESSION_SECRET_COOKIE_VALUE"
	if err := os.WriteFile(cookiePath, []byte("# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t0\tSID\t"+secret+"\n"), 0o600); err != nil {
		t.Fatalf("write cookies: %v", err)
	}
	f.cfg.CookiesFile = cookiePath
	f.svc.BinaryManager().Invalidate()

	configured, present := f.svc.CookiesConfigured()
	if !configured || !present {
		t.Fatalf("cookies configured=%v present=%v", configured, present)
	}
	st := f.svc.SessionStatus(context.Background())
	rendered := fmt.Sprintf("%+v", st)
	if strings.Contains(rendered, cookiePath) || strings.Contains(rendered, secret) || strings.Contains(rendered, "cookies.txt") {
		t.Fatalf("session status leaked cookie material: %s", rendered)
	}
	if strings.Contains(f.logBuf.String(), secret) {
		t.Fatal("session log leaked cookie contents")
	}

	// The path is only handed to yt-dlp, never to a client-facing payload.
	argLog := filepath.Join(f.dir, "args.log")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_ARG_LOG", argLog)
	f.cfg.UseYouTubeMusicAPI = false
	if _, err := f.svc.Search(context.Background(), SearchRequest{Query: "nightfall"}); err != nil {
		t.Fatalf("search: %v", err)
	}
	raw, _ := os.ReadFile(argLog)
	if !strings.Contains(string(raw), "--cookies "+cookiePath) {
		t.Fatalf("yt-dlp did not receive the cookie file: %q", string(raw))
	}
}

func m29BrowseResponse(title string, videos []string, token string) map[string]any {
	items := make([]any, 0, len(videos))
	for i, vid := range videos {
		items = append(items, map[string]any{
			"musicResponsiveListItemRenderer": map[string]any{
				"playlistItemData": map[string]any{"videoId": vid},
				"flexColumns": []any{
					map[string]any{"musicResponsiveListItemFlexColumnRenderer": map[string]any{
						"text": map[string]any{"runs": []any{map[string]any{"text": fmt.Sprintf("Track %d", i+1)}}},
					}},
					map[string]any{"musicResponsiveListItemFlexColumnRenderer": map[string]any{
						"text": map[string]any{"runs": []any{map[string]any{"text": "Artist A"}}},
					}},
				},
			},
		})
	}
	shelf := map[string]any{
		"title":    map[string]any{"runs": []any{map[string]any{"text": title}}},
		"contents": items,
	}
	if token != "" {
		shelf["continuations"] = []any{map[string]any{"nextContinuationData": map[string]any{"continuation": token}}}
	}
	return map[string]any{
		"contents": map[string]any{
			"singleColumnBrowseResultsRenderer": map[string]any{
				"tabs": []any{map[string]any{"tabRenderer": map[string]any{
					"content": map[string]any{"sectionListRenderer": map[string]any{
						"contents": []any{map[string]any{"musicPlaylistShelfRenderer": shelf}},
					}},
				}}},
			},
		},
	}
}

func TestM29PlaylistResolutionCapAndPagination(t *testing.T) {
	f := newFixture(t, false)
	f.cfg.Enabled = true
	f.cfg.BinaryPath = fakeYtDlpBin
	f.cfg.UseYouTubeMusicAPI = true

	var mu sync.Mutex
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if _, isContinuation := body["continuation"]; isContinuation {
			_ = json.NewEncoder(w).Encode(m29BrowseResponse("Playlist Title", []string{"vidpage2001", "vidpage2002"}, ""))
			return
		}
		_ = json.NewEncoder(w).Encode(m29BrowseResponse("Playlist Title", []string{"vidpage1001", "vidpage1002"}, "TOKEN_PAGE_2"))
	}))
	t.Cleanup(srv.Close)
	f.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	page, err := f.svc.ResolvePlaylist(context.Background(), PlaylistRequest{PlaylistID: "PLtest123", Limit: 1})
	if err != nil {
		t.Fatalf("resolve page 1: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].VideoID != "vidpage1001" || page.Items[0].Title != "Track 1" {
		t.Fatalf("page 1 items = %+v", page.Items)
	}
	if page.Title != "Playlist Title" {
		t.Fatalf("page title = %q", page.Title)
	}
	if page.NextCursor == "" {
		t.Fatal("page 1 has no continuation cursor")
	}

	page2, err := f.svc.ResolvePlaylist(context.Background(), PlaylistRequest{PlaylistID: "PLtest123", Limit: 1, Cursor: page.NextCursor})
	if err != nil {
		t.Fatalf("resolve page 2: %v", err)
	}
	if len(page2.Items) != 1 || page2.Items[0].VideoID != "vidpage2001" {
		t.Fatalf("page 2 items = %+v", page2.Items)
	}
	if page2.NextCursor != "" {
		t.Fatalf("page 2 must be terminal, got cursor %q", page2.NextCursor)
	}

	// The limit is clamped to PlaylistMaxLimit.
	if _, err := f.svc.ResolvePlaylist(context.Background(), PlaylistRequest{PlaylistID: "PLtest123", Limit: 10_000}); err != nil {
		t.Fatalf("resolve clamped: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls < 3 {
		t.Fatalf("expected the InnerTube path for each page, calls=%d", calls)
	}
}

func TestM29PlaylistResolutionHasNoDownloadSideEffect(t *testing.T) {
	f := newFixture(t, false)
	f.cfg.Enabled = true
	f.cfg.BinaryPath = fakeYtDlpBin
	f.cfg.UseYouTubeMusicAPI = true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(m29BrowseResponse("Playlist Title", []string{"viddlsde001"}, ""))
	}))
	t.Cleanup(srv.Close)
	f.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	before, _, err := f.svc.ListJobs(context.Background(), "", 100, 0)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if _, err := f.svc.ResolvePlaylist(context.Background(), PlaylistRequest{PlaylistID: "PLtest123"}); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	after, _, err := f.svc.ListJobs(context.Background(), "", 100, 0)
	if err != nil {
		t.Fatalf("list jobs after: %v", err)
	}
	if len(after) != len(before) {
		t.Fatalf("playlist resolution enqueued downloads: before=%d after=%d", len(before), len(after))
	}
}

func TestM29PlaylistPrivateAndAgeWalledCategories(t *testing.T) {
	f := newFixture(t, true)
	f.cfg.Enabled = true
	f.cfg.BinaryPath = fakeYtDlpBin
	f.svc.BinaryManager().Invalidate()

	cases := []struct {
		name  string
		issue error
		want  SessionState
	}{
		{"private", fmt.Errorf("This playlist does not exist"), SessionPrivate},
		{"age", fmt.Errorf("Sign in to confirm your age"), SessionAgeWall},
		{"expired", fmt.Errorf("http status 401"), SessionExpired},
	}
	for _, tc := range cases {
		f.svc.forgetSessionIssue()
		f.svc.noteSessionIssue(tc.issue)
		if st := f.svc.SessionStatus(context.Background()); st.State != tc.want {
			t.Fatalf("%s: session state = %s, want %s", tc.name, st.State, tc.want)
		}
	}

	// A malformed playlist id is rejected before any network or binary work.
	if _, err := f.svc.ResolvePlaylist(context.Background(), PlaylistRequest{PlaylistID: "--exec=id"}); err == nil {
		t.Fatal("flag-like playlist id must be rejected")
	}
	if _, err := f.svc.ResolvePlaylist(context.Background(), PlaylistRequest{PlaylistID: "https://evil.example/x"}); err == nil {
		t.Fatal("a URL without list= must be rejected")
	}
}

// yt-dlp flat-playlist fallback keeps working when the InnerTube path is disabled.
func TestM29PlaylistYtDlpFallback(t *testing.T) {
	f := newFixture(t, false)
	f.cfg.Enabled = true
	f.cfg.BinaryPath = fakeYtDlpBin
	f.cfg.UseYouTubeMusicAPI = false
	f.svc.BinaryManager().Invalidate()

	page, err := f.svc.ResolvePlaylist(context.Background(), PlaylistRequest{PlaylistID: "PLfallback1", Limit: 2})
	if err != nil {
		t.Fatalf("fallback resolve: %v", err)
	}
	if len(page.Items) != 2 || page.Items[0].VideoID == "" || page.Items[0].Title == "" {
		t.Fatalf("fallback items = %+v", page.Items)
	}
	if page.NextCursor == "" {
		t.Fatal("a full fallback page must expose the offset cursor")
	}
	kind, value, err := decodePlaylistCursor(page.NextCursor)
	if err != nil || kind != "off" || value != "2" {
		t.Fatalf("fallback cursor = %q/%q (%v)", kind, value, err)
	}
}
