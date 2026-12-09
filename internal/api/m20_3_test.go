package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	"github.com/peerpolis/peerpolis/internal/youtubesource"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func buildAPIFakeYtDlp(t *testing.T) string {
	t.Helper()
	binName := "yt-dlp"
	if runtime.GOOS == "windows" {
		binName = "yt-dlp.exe"
	}
	dest := filepath.Join(t.TempDir(), binName)
	cmd := exec.Command("go", "build", "-o", dest, "../youtubesource/testdata/fakeytdlp")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build fake yt-dlp: %v\n%s", err, string(out))
	}
	return dest
}

func TestM20_3APIYouTubeRPCsHTTPStreamAndDiagnostics(t *testing.T) {
	ctx := context.Background()
	fakeBin := buildAPIFakeYtDlp(t)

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
	libSvc, err := library.New(paths.LibraryDir, libStore, library.Options{StoreUUID: "m203-api-store"})
	if err != nil {
		t.Fatalf("library.New: %v", err)
	}

	httpClient, err := httpsource.New(httpsource.Config{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("httpsource.New: %v", err)
	}

	ytCfg := config.DefaultYouTubeConfig()
	ytStore := youtubesource.NewStore(db)
	ytSvc := youtubesource.NewService(ctx, func() config.YouTubeConfig { return ytCfg }, httpClient, ytStore, libSvc, paths, slog.Default()).
		WithConfigApplier(func(next config.YouTubeConfig) { ytCfg = next }).
		WithAutoCacheBudget(func() uint64 { return config.DefaultLibraryAutoPromoteMaxTotalBytes })
	t.Cleanup(ytSvc.Close)

	httpSrv, err := NewHTTPStreamServer(&mockStreamOpener{}, HTTPStreamConfig{
		ListenAddr: "127.0.0.1:0",
		Logger:     slog.Default(),
	})
	if err != nil {
		t.Fatalf("NewHTTPStreamServer: %v", err)
	}
	httpCtx, httpCancel := context.WithCancel(ctx)
	t.Cleanup(httpCancel)
	go func() { _ = httpSrv.Serve(httpCtx) }()

	ytSvc.SetStreamBaseURL(httpSrv.BaseURL())
	httpSrv.AttachYouTubeStream(ytSvc)

	collector := diag.NewCollector(diag.CollectorConfig{
		YouTube: youtubeAPIDiagAdapter{svc: ytSvc},
	})

	srv := &GRPCServer{}
	srv.AttachLibrary(libSvc, paths.ConfigPath, config.DefaultLibraryConfig())
	srv.AttachYouTube(ytSvc, paths.ConfigPath)
	srv.AttachDiagnostics(collector)

	// 1. Disabled initially -> Probe returns DISABLED, Search returns FailedPrecondition.
	probeResp, err := srv.ProbeYouTube(ctx, &pbv1.ProbeYouTubeRequest{})
	if err != nil {
		t.Fatalf("ProbeYouTube: %v", err)
	}
	if probeResp.GetEnabled() || probeResp.GetState() != pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_DISABLED {
		t.Fatalf("unexpected initial probe: %+v", probeResp)
	}
	if _, err := srv.SearchYouTube(ctx, &pbv1.SearchYouTubeRequest{Query: "test"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when disabled, got %v", err)
	}

	// 2. Enable via SetYouTubeConfig pointing to fake yt-dlp.
	cfgResp, err := srv.GetYouTubeConfig(ctx, &pbv1.GetYouTubeConfigRequest{})
	if err != nil {
		t.Fatalf("GetYouTubeConfig: %v", err)
	}
	nextCfg := cfgResp.GetConfig()
	nextCfg.Enabled = true
	nextCfg.BinaryPath = fakeBin
	nextCfg.AllowSystemPath = false
	nextCfg.AllowRemux = false
	if _, err := srv.SetYouTubeConfig(ctx, &pbv1.SetYouTubeConfigRequest{Config: nextCfg}); err != nil {
		t.Fatalf("SetYouTubeConfig: %v", err)
	}

	probeResp, err = srv.ProbeYouTube(ctx, &pbv1.ProbeYouTubeRequest{})
	if err != nil || probeResp.GetState() != pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_READY {
		t.Fatalf("expected READY after SetYouTubeConfig, got %+v err=%v", probeResp, err)
	}

	// 3. Search & Album RPCs.
	searchResp, err := srv.SearchYouTube(ctx, &pbv1.SearchYouTubeRequest{
		Artist: "The Nighthawks", Title: "Midnight Echoes", DurationMs: 210_000,
	})
	if err != nil || len(searchResp.GetCandidates()) != 1 {
		t.Fatalf("SearchYouTube: err=%v cands=%+v", err, searchResp.GetCandidates())
	}
	albResp, err := srv.GetYouTubeAlbum(ctx, &pbv1.GetYouTubeAlbumRequest{AlbumId: "OLAK5uy_testalbum01"})
	if err != nil || albResp.GetAlbum().GetTrackCount() != 2 {
		t.Fatalf("GetYouTubeAlbum: err=%v album=%+v", err, albResp.GetAlbum())
	}

	// 4. Download RPC -> ready -> OpenYouTubeStream served over HTTPStreamServer Range!
	startResp, err := srv.StartYouTubeDownload(ctx, &pbv1.StartYouTubeDownloadRequest{
		VideoId: "dQw4w9WgXcQ",
		PinKind: "deliberate",
		Seed:    true,
	})
	if err != nil {
		t.Fatalf("StartYouTubeDownload: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	var jobResp *pbv1.GetYouTubeJobResponse
	for time.Now().Before(deadline) {
		jobResp, err = srv.GetYouTubeJob(ctx, &pbv1.GetYouTubeJobRequest{JobId: startResp.GetJobId()})
		if err == nil && jobResp.GetJob().GetState() == pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_READY {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if jobResp == nil || jobResp.GetJob().GetState() != pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_READY {
		t.Fatalf("job did not reach READY: %+v", jobResp)
	}

	streamResp, err := srv.OpenYouTubeStream(ctx, &pbv1.OpenYouTubeStreamRequest{VideoId: "dQw4w9WgXcQ"})
	if err != nil || !streamResp.GetServedFromLibrary() {
		t.Fatalf("OpenYouTubeStream: err=%v resp=%+v", err, streamResp)
	}
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, streamResp.GetStreamUrl(), nil)
	httpReq.Header.Set("Range", "bytes=0-31")
	httpRes, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("HTTP GET stream_url: %v", err)
	}
	defer httpRes.Body.Close()
	if httpRes.StatusCode != http.StatusPartialContent {
		t.Fatalf("HTTP status = %d, want 206", httpRes.StatusCode)
	}
	chunk, _ := io.ReadAll(httpRes.Body)
	if len(chunk) != 32 {
		t.Fatalf("range len = %d, want 32", len(chunk))
	}

	// 5. ListJobs & Diagnostics + Prometheus metrics.
	listResp, err := srv.ListYouTubeJobs(ctx, &pbv1.ListYouTubeJobsRequest{})
	if err != nil || listResp.GetTotal() != 1 {
		t.Fatalf("ListYouTubeJobs: err=%v total=%d", err, listResp.GetTotal())
	}
	diagResp, err := srv.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
	if err != nil || diagResp.GetYoutube() == nil || diagResp.GetYoutube().GetDownloadsReadyTotal() != 1 {
		t.Fatalf("GetDiagnostics youtube = %+v err=%v", diagResp.GetYoutube(), err)
	}
	snap, err := collector.Snapshot(ctx)
	if err != nil {
		t.Fatalf("collector.Snapshot: %v", err)
	}
	metricsText := diag.RenderNodeMetrics(snap)
	if !strings.Contains(metricsText, "peerpolis_youtube_downloads_total{outcome=\"ready\"} 1") {
		t.Fatalf("expected peerpolis_youtube_downloads_total in metrics:\n%s", metricsText)
	}

	// 6. RemoveYouTubeDownload cleans pin & file.
	remResp, err := srv.RemoveYouTubeDownload(ctx, &pbv1.RemoveYouTubeDownloadRequest{JobId: startResp.GetJobId()})
	if err != nil || remResp.GetRemovedPins() != 1 || remResp.GetRemovedFiles() != 1 {
		t.Fatalf("RemoveYouTubeDownload: err=%v resp=%+v", err, remResp)
	}

	// 7. TrackVideoIds without AlbumId starts an album download cleanly (per-track album fallback).
	perTrackResp, err := srv.StartYouTubeDownload(ctx, &pbv1.StartYouTubeDownloadRequest{
		TrackVideoIds: []string{"dQw4w9WgXcQ", "aBc98765432"},
		FormatPref:    "opus",
		PinKind:       "deliberate",
		MetadataHints: []*pbv1.YouTubeTrackHint{
			{VideoId: "dQw4w9WgXcQ", Title: "Midnight Echoes", Artist: "The Nighthawks", Album: "Nightfall Sessions"},
			{VideoId: "aBc98765432", Title: "Dawn Chorus", Artist: "The Nighthawks", Album: "Nightfall Sessions"},
		},
	})
	if err != nil {
		t.Fatalf("StartYouTubeDownload per-track album without album_id: %v", err)
	}
	if perTrackResp.GetJob().GetTargetKind() != "album" || perTrackResp.GetJob().GetFileCount() != 2 {
		t.Fatalf("unexpected per-track album job: %+v", perTrackResp.GetJob())
	}
	deadlinePerTrack := time.Now().Add(10 * time.Second)
	var perTrackJob *pbv1.GetYouTubeJobResponse
	for time.Now().Before(deadlinePerTrack) {
		perTrackJob, err = srv.GetYouTubeJob(ctx, &pbv1.GetYouTubeJobRequest{JobId: perTrackResp.GetJobId()})
		if err == nil && perTrackJob.GetJob().GetState() == pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_READY {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if perTrackJob == nil || perTrackJob.GetJob().GetState() != pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_READY || perTrackJob.GetJob().GetCompletedCount() != 2 {
		t.Fatalf("per-track album job did not reach READY: %+v", perTrackJob)
	}

	// M24 config defaults + RPC fields round-trip cleanly and SearchYouTube populates video_type.
	cfgResp, cfgErr := srv.GetYouTubeConfig(ctx, &pbv1.GetYouTubeConfigRequest{})
	if cfgErr != nil {
		t.Fatalf("GetYouTubeConfig: %v", cfgErr)
	}
	if !cfgResp.GetConfig().GetPreferOfficialMusic() || !cfgResp.GetConfig().GetRejectUnofficialLive() || !cfgResp.GetConfig().GetUseYoutubeMusicApi() {
		t.Fatalf("expected M24 defaults true in GetYouTubeConfig, got %+v", cfgResp.GetConfig())
	}
	searchM24, sErr := srv.SearchYouTube(ctx, &pbv1.SearchYouTubeRequest{
		Kind:       pbv1.YouTubeSearchKind_YOUTUBE_SEARCH_KIND_TRACK,
		Title:      "Midnight Echoes",
		Artist:     "The Nighthawks",
		DurationMs: 210_000,
	})
	if sErr != nil || len(searchM24.GetCandidates()) == 0 {
		t.Fatalf("SearchYouTube M24: candidates=%d err=%v", len(searchM24.GetCandidates()), sErr)
	}
	if searchM24.GetCandidates()[0].GetVideoType() == "" {
		t.Fatalf("expected non-empty video_type on M24 SearchYouTube candidate, got %+v", searchM24.GetCandidates()[0])
	}
}

type youtubeAPIDiagAdapter struct {
	svc *youtubesource.Service
}

func (a youtubeAPIDiagAdapter) YouTubeTelemetry(ctx context.Context) (diag.YouTubeTelemetrySnapshot, error) {
	t := a.svc.Telemetry(ctx)
	return diag.YouTubeTelemetrySnapshot{
		Enabled:              t.Enabled,
		CapabilityState:      t.CapabilityState,
		YtDlpVersion:         t.YtDlpVersion,
		FFmpegAvailable:      t.FFmpegAvailable,
		ActiveJobs:           t.ActiveJobs,
		QueuedJobs:           t.QueuedJobs,
		SearchesTotal:        t.SearchesTotal,
		SearchFailuresTotal:  t.SearchFailuresTotal,
		DownloadsReadyTotal:  t.DownloadsReadyTotal,
		DownloadsErrorTotal:  t.DownloadsErrorTotal,
		BytesDownloaded:      t.BytesDownloaded,
		RateLimitedTotal:     t.RateLimitedTotal,
		StreamRefreshesTotal: t.StreamRefreshesTotal,
	}, nil
}
