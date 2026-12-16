package youtubesource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func m45AutomixRenderer(videoID, title, artist, duration, videoType, album, albumID, thumb string) map[string]any {
	nav := map[string]any{
		"watchEndpoint": map[string]any{
			"videoId": videoID,
			"watchEndpointMusicConfig": map[string]any{
				"musicVideoType": videoType,
			},
		},
	}
	if albumID != "" {
		nav["browseEndpoint"] = map[string]any{"browseId": albumID}
	}
	renderer := map[string]any{
		"videoId": videoID,
		"title": map[string]any{
			"runs": []any{map[string]any{"text": title}},
		},
		"longBylineText": map[string]any{
			"runs": []any{map[string]any{"text": artist}},
		},
		"shortBylineText": map[string]any{
			"runs": []any{map[string]any{"text": artist}},
		},
		"lengthText": map[string]any{"simpleText": duration},
		"thumbnail": map[string]any{
			"thumbnails": []any{
				map[string]any{"url": thumb, "width": 480},
			},
		},
		"navigationEndpoint": nav,
	}
	if album != "" {
		renderer["album"] = map[string]any{
			"runs": []any{map[string]any{"text": album}},
		}
	}
	return renderer
}

func m45AutomixDoc(entries []map[string]any) map[string]any {
	contents := make([]any, 0, len(entries))
	for _, e := range entries {
		contents = append(contents, e)
	}
	return map[string]any{
		"contents": map[string]any{
			"singleColumnWatchNextResults": map[string]any{
				"playlist": map[string]any{
					"playlist": map[string]any{
						"contents": contents,
					},
				},
			},
		},
	}
}

func TestM45YouTubeAutomixParsesRadioPanelAndFiltersSeed(t *testing.T) {
	f := newFixture(t, true)
	ctx := context.Background()
	// Automix must work from InnerTube alone without a yt-dlp binary.
	f.cfg.BinaryPath = ""
	f.cfg.AllowSystemPath = false
	f.svc.BinaryManager().Invalidate()

	const seed = "dQw4w9WgXcQ"
	var seenPath, seenClientName string
	var seenBody map[string]any
	firstATV := m45AutomixRenderer("ATVOffic001", "Midnight City", "M83", "4:03", "MUSIC_VIDEO_TYPE_ATV", "Hurry Up, We're Dreaming", "MPREb_HurryUp123", "https://i.ytimg.com/vi/ATVOffic001/hq.jpg")
	seedEntry := map[string]any{"playlistPanelVideoRenderer": m45AutomixRenderer(seed, "Seed Track", "M83", "3:00", "MUSIC_VIDEO_TYPE_ATV", "", "", "https://i.ytimg.com/vi/seed/hq.jpg")}
	malformed := map[string]any{"playlistPanelVideoRenderer": m45AutomixRenderer("BadControl1", "\x00\x01  ", "M83", "3:00", "MUSIC_VIDEO_TYPE_ATV", "", "", "https://i.ytimg.com/vi/bad/hq.jpg")}
	secondOMV := m45AutomixRenderer("OMVOffic002", "Reunion", "M83", "3:55", "MUSIC_VIDEO_TYPE_OMV", "", "", "http://insecure.example/thumb.jpg")
	secondEntry := map[string]any{
		"playlistPanelVideoWrapperRenderer": map[string]any{
			"primaryRenderer": map[string]any{"playlistPanelVideoRenderer": secondOMV},
		},
	}
	duplicateATV := map[string]any{"playlistPanelVideoRenderer": m45AutomixRenderer("ATVOffic001", "Midnight City (Duplicate)", "M83", "4:03", "MUSIC_VIDEO_TYPE_ATV", "", "", "https://i.ytimg.com/vi/ATVOffic001/hq.jpg")}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		seenClientName = r.Header.Get("X-YouTube-Client-Name")
		_ = json.NewDecoder(r.Body).Decode(&seenBody)
		_ = json.NewEncoder(w).Encode(m45AutomixDoc([]map[string]any{
			seedEntry,
			{"playlistPanelVideoRenderer": firstATV},
			malformed,
			secondEntry,
			duplicateATV,
		}))
	}))
	defer srv.Close()
	f.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	res, err := f.svc.GetAutomix(ctx, AutomixRequest{VideoID: seed, Limit: 10})
	if err != nil {
		t.Fatalf("GetAutomix: %v", err)
	}
	if seenPath != "/youtubei/v1/next" {
		t.Fatalf("request path = %q, want /youtubei/v1/next", seenPath)
	}
	if seenClientName != "67" {
		t.Fatalf("X-YouTube-Client-Name = %q, want 67", seenClientName)
	}
	if got := seenBody["videoId"]; got != seed {
		t.Fatalf("body videoId = %v, want %q", got, seed)
	}
	if got := seenBody["playlistId"]; got != "RDAMVM"+seed {
		t.Fatalf("body playlistId = %v, want RDAMVM%s", got, seed)
	}
	if got, _ := seenBody["isAudioOnly"].(bool); !got {
		t.Fatalf("body isAudioOnly = %v, want true", seenBody["isAudioOnly"])
	}
	if got, _ := seenBody["enablePersistentPlaylistPanel"].(bool); !got {
		t.Fatalf("body enablePersistentPlaylistPanel = %v, want true", seenBody["enablePersistentPlaylistPanel"])
	}
	ctxMap, _ := seenBody["context"].(map[string]any)
	clientMap, _ := ctxMap["client"].(map[string]any)
	if got := clientMap["clientName"]; got != "WEB_REMIX" {
		t.Fatalf("context.client.clientName = %v, want WEB_REMIX", got)
	}

	if res.PlaylistID != "RDAMVM"+seed || res.Warning != "" {
		t.Fatalf("result metadata = playlist %q warning %q", res.PlaylistID, res.Warning)
	}
	if len(res.Tracks) != 2 {
		t.Fatalf("got %d tracks (%+v), want 2 (seed/malformed/duplicate filtered)", len(res.Tracks), res.Tracks)
	}
	first := res.Tracks[0]
	if first.VideoID != "ATVOffic001" || first.Title != "Midnight City" || first.Artist != "M83" ||
		first.Album != "Hurry Up, We're Dreaming" || first.AlbumID != "MPREb_HurryUp123" ||
		first.DurationMS != 243000 || first.ThumbnailURL != "https://i.ytimg.com/vi/ATVOffic001/hq.jpg" ||
		first.VideoType != VideoTypeATV || !first.IsOfficialMusic || !first.OfficialAlbum {
		t.Fatalf("first track mismatch: %+v", first)
	}
	second := res.Tracks[1]
	if second.VideoID != "OMVOffic002" || second.Title != "Reunion" || second.Artist != "M83" ||
		second.DurationMS != 235000 || second.VideoType != VideoTypeOMV || !second.IsOfficialMusic || second.OfficialAlbum {
		t.Fatalf("second track mismatch: %+v", second)
	}
	if second.ThumbnailURL != "" {
		t.Fatalf("insecure thumbnail URL must be filtered, got %q", second.ThumbnailURL)
	}
}

func TestM45YouTubeAutomixCapsLimitAndRejectsInvalidVideoID(t *testing.T) {
	f := newFixture(t, true)
	ctx := context.Background()

	for _, bad := range []string{"", "short", "https://youtu.be/dQw4w9WgXcQ", "dQw4w9WgXcQ\x01", "RDAMVMdQw4w9WgXcQ"} {
		if _, err := f.svc.GetAutomix(ctx, AutomixRequest{VideoID: bad, Limit: 5}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("video_id %q: err = %v, want ErrInvalidInput", bad, err)
		}
	}

	entries := make([]map[string]any, 0, 120)
	for i := 0; i < 120; i++ {
		vid := fmt.Sprintf("vid%08d", i)
		entries = append(entries, map[string]any{
			"playlistPanelVideoRenderer": m45AutomixRenderer(vid, fmt.Sprintf("Track %d", i), "Artist", "3:00", "MUSIC_VIDEO_TYPE_ATV", "", "", "https://i.ytimg.com/vi/x/hq.jpg"),
		})
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(m45AutomixDoc(entries))
	}))
	defer srv.Close()
	f.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	for _, tc := range []struct {
		limit int
		want  int
	}{
		{0, AutomixDefaultLimit},
		{500, AutomixMaxLimit},
		{3, 3},
	} {
		res, err := f.svc.GetAutomix(ctx, AutomixRequest{VideoID: "dQw4w9WgXcQ", Limit: tc.limit})
		if err != nil {
			t.Fatalf("limit %d: %v", tc.limit, err)
		}
		if len(res.Tracks) != tc.want {
			t.Fatalf("limit %d: got %d tracks, want %d", tc.limit, len(res.Tracks), tc.want)
		}
		if res.PlaylistID != "RDAMVMdQw4w9WgXcQ" {
			t.Fatalf("limit %d: playlist_id = %q", tc.limit, res.PlaylistID)
		}
	}
}

func TestM45YouTubeAutomixDisabledAndHTTPErrorMapping(t *testing.T) {
	f := newFixture(t, true)
	ctx := context.Background()

	f.cfg.Enabled = false
	if _, err := f.svc.GetAutomix(ctx, AutomixRequest{VideoID: "dQw4w9WgXcQ"}); !errors.Is(err, ErrDisabled) {
		t.Fatalf("disabled err = %v, want ErrDisabled", err)
	}
	f.cfg.Enabled = true

	const secret = "SECRET_TOKEN_ABC"
	mode := ""
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Set-Cookie", "SID="+secret)
		w.Header().Set("Authorization", "Bearer "+secret)
		switch mode {
		case "429":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(secret))
		case "500":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(secret))
		case "bad-json":
			_, _ = w.Write([]byte(`{"contents": ` + secret))
		}
	}))
	defer srv.Close()
	srvURL = srv.URL
	f.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	cases := []struct {
		mode    string
		wantErr error
	}{
		{"429", ErrRateLimited},
		{"500", ErrUpstream},
		{"bad-json", nil},
	}
	for _, tc := range cases {
		mode = tc.mode
		_, err := f.svc.GetAutomix(ctx, AutomixRequest{VideoID: "dQw4w9WgXcQ", Limit: 5})
		if err == nil {
			t.Fatalf("%s: expected error", tc.mode)
		}
		if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: err = %v, want %v", tc.mode, err, tc.wantErr)
		}
		msg := err.Error()
		for _, forbidden := range []string{srvURL, "127.0.0.1", secret, "http://", "https://", "Set-Cookie", "Authorization", "token"} {
			if strings.Contains(msg, forbidden) {
				t.Fatalf("%s: error leaked %q: %s", tc.mode, forbidden, msg)
			}
		}
	}
}

func TestM45YouTubeAutomixEmptyPanelReturnsWarningWithoutLeak(t *testing.T) {
	f := newFixture(t, true)
	ctx := context.Background()

	body := map[string]any{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(body)
	}))
	defer srv.Close()
	f.svc.WithYouTubeMusicHTTP(srv.URL, srv.Client())

	res, err := f.svc.GetAutomix(ctx, AutomixRequest{VideoID: "dQw4w9WgXcQ", Limit: 10})
	if err != nil {
		t.Fatalf("empty panel: %v", err)
	}
	if res.PlaylistID != "RDAMVMdQw4w9WgXcQ" || len(res.Tracks) != 0 || res.Warning == "" {
		t.Fatalf("empty panel result = %+v", res)
	}
	seedOnly := map[string]any{
		"contents": map[string]any{
			"singleColumnWatchNextResults": map[string]any{
				"playlist": map[string]any{
					"playlist": map[string]any{
						"contents": []any{
							map[string]any{"playlistPanelVideoRenderer": m45AutomixRenderer("dQw4w9WgXcQ", "Seed", "A", "3:00", "MUSIC_VIDEO_TYPE_ATV", "", "", "")},
							map[string]any{"playlistPanelVideoRenderer": m45AutomixRenderer("BadControl1", "\x00", "A", "3:00", "MUSIC_VIDEO_TYPE_ATV", "", "", "")},
						},
					},
				},
			},
		},
	}
	body = seedOnly
	res, err = f.svc.GetAutomix(ctx, AutomixRequest{VideoID: "dQw4w9WgXcQ", Limit: 10})
	if err != nil {
		t.Fatalf("seed-only panel: %v", err)
	}
	if len(res.Tracks) != 0 || res.Warning == "" {
		t.Fatalf("seed-only panel result = %+v", res)
	}
	for _, warning := range []string{automixNoPanelWarning, automixEmptyTrackWarn} {
		for _, forbidden := range []string{"http", "token", "?", "\x00", "\n", "\r"} {
			if strings.Contains(warning, forbidden) {
				t.Fatalf("warning %q contains forbidden %q", warning, forbidden)
			}
		}
	}
}
