package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	"github.com/peerpolis/peerpolis/internal/youtubesource"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newM45AutomixServer(t *testing.T) (*GRPCServer, *youtubesource.Service, func(bool)) {
	t.Helper()
	ctx := context.Background()
	base := t.TempDir()
	paths, err := config.ResolvePaths(base)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library.NewStore: %v", err)
	}
	libSvc, err := library.New(paths.LibraryDir, libStore, library.Options{StoreUUID: "m45-api-store"})
	if err != nil {
		t.Fatalf("library.New: %v", err)
	}
	httpClient, err := httpsource.New(httpsource.Config{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("httpsource.New: %v", err)
	}
	ytCfg := config.DefaultYouTubeConfig()
	ytCfg.Enabled = true
	ytStore := youtubesource.NewStore(db)
	ytSvc := youtubesource.NewService(ctx, func() config.YouTubeConfig { return ytCfg }, httpClient, ytStore, libSvc, paths, slog.Default()).
		WithConfigApplier(func(next config.YouTubeConfig) { ytCfg = next }).
		WithAutoCacheBudget(func() uint64 { return config.DefaultLibraryAutoPromoteMaxTotalBytes })
	t.Cleanup(ytSvc.Close)
	srv := &GRPCServer{}
	srv.AttachLibrary(libSvc, paths.ConfigPath, config.DefaultLibraryConfig())
	srv.AttachYouTube(ytSvc, paths.ConfigPath)
	setEnabled := func(enabled bool) {
		ytCfg.Enabled = enabled
	}
	return srv, ytSvc, setEnabled
}

func m45AutomixAPIResponse() map[string]any {
	mk := func(id, title, artist string) map[string]any {
		return map[string]any{
			"playlistPanelVideoRenderer": map[string]any{
				"videoId": id,
				"title":   map[string]any{"runs": []any{map[string]any{"text": title}}},
				"longBylineText": map[string]any{
					"runs": []any{map[string]any{"text": artist}},
				},
				"shortBylineText": map[string]any{
					"runs": []any{map[string]any{"text": artist}},
				},
				"lengthText": map[string]any{"simpleText": "4:03"},
				"thumbnail": map[string]any{
					"thumbnails": []any{map[string]any{"url": "https://i.ytimg.com/vi/ATVOffic001/hq.jpg", "width": 480}},
				},
				"navigationEndpoint": map[string]any{
					"watchEndpoint": map[string]any{
						"videoId":                  id,
						"watchEndpointMusicConfig": map[string]any{"musicVideoType": "MUSIC_VIDEO_TYPE_ATV"},
					},
					"browseEndpoint": map[string]any{"browseId": "MPREb_HurryUp123"},
				},
			},
		}
	}
	return map[string]any{
		"contents": map[string]any{
			"singleColumnWatchNextResults": map[string]any{
				"playlist": map[string]any{
					"playlist": map[string]any{
						"contents": []any{
							mk("dQw4w9WgXcQ", "Seed Track", "M83"),
							mk("ATVOffic001", "Midnight City", "M83"),
							mk("OMVOffic002", "Reunion", "M83"),
						},
					},
				},
			},
		},
	}
}

func TestM45YouTubeAutomixGRPCContract(t *testing.T) {
	ctx := context.Background()

	// Nil service yields Unimplemented via youtubeService().
	nilSrv := &GRPCServer{}
	if _, err := nilSrv.GetYouTubeAutomix(ctx, &pbv1.GetYouTubeAutomixRequest{VideoId: "dQw4w9WgXcQ"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("nil service: got %v, want Unimplemented", err)
	}

	srv, ytSvc, setEnabled := newM45AutomixServer(t)
	httpMode := "ok"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch httpMode {
		case "429":
			w.WriteHeader(http.StatusTooManyRequests)
		case "500":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			_ = json.NewEncoder(w).Encode(m45AutomixAPIResponse())
		}
	}))
	defer upstream.Close()
	ytSvc.WithYouTubeMusicHTTP(upstream.URL, upstream.Client())

	resp, err := srv.GetYouTubeAutomix(ctx, &pbv1.GetYouTubeAutomixRequest{VideoId: "dQw4w9WgXcQ", Limit: 10})
	if err != nil {
		t.Fatalf("GetYouTubeAutomix: %v", err)
	}
	if resp.GetPlaylistId() != "RDAMVMdQw4w9WgXcQ" || len(resp.GetTracks()) != 2 {
		t.Fatalf("response = %+v", resp)
	}
	first := resp.GetTracks()[0]
	if first.GetVideoId() != "ATVOffic001" || first.GetTitle() != "Midnight City" || first.GetArtist() != "M83" ||
		first.GetDurationMs() != 243000 || first.GetVideoType() != "atv" || !first.GetIsOfficialMusic() ||
		first.GetAlbumId() != "MPREb_HurryUp123" || first.GetThumbnailUrl() != "https://i.ytimg.com/vi/ATVOffic001/hq.jpg" {
		t.Fatalf("first proto track = %+v", first)
	}
	if second := resp.GetTracks()[1]; second.GetVideoId() != "OMVOffic002" || second.GetVideoType() != "atv" {
		t.Fatalf("second proto track = %+v", second)
	}

	if _, err := srv.GetYouTubeAutomix(ctx, &pbv1.GetYouTubeAutomixRequest{VideoId: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid video id: got %v, want InvalidArgument", err)
	}

	setEnabled(false)
	if _, err := srv.GetYouTubeAutomix(ctx, &pbv1.GetYouTubeAutomixRequest{VideoId: "dQw4w9WgXcQ"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("disabled: got %v, want FailedPrecondition", err)
	}
	setEnabled(true)

	httpMode = "429"
	if _, err := srv.GetYouTubeAutomix(ctx, &pbv1.GetYouTubeAutomixRequest{VideoId: "dQw4w9WgXcQ"}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("429: got %v, want ResourceExhausted", err)
	}
	httpMode = "500"
	if _, err := srv.GetYouTubeAutomix(ctx, &pbv1.GetYouTubeAutomixRequest{VideoId: "dQw4w9WgXcQ"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("500: got %v, want Unavailable", err)
	}
	httpMode = "ok"
}
