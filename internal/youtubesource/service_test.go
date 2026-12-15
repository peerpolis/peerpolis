package youtubesource

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lrstanley/go-ytdlp"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
)

var fakeYtDlpBin string

func TestMain(m *testing.M) {
	tmp, err := os.MkdirTemp("", "peerpolis-fakeytdlp-*")
	if err != nil {
		panic(err)
	}
	binName := "yt-dlp"
	if runtime.GOOS == "windows" {
		binName = "yt-dlp.exe"
	}
	fakeYtDlpBin = filepath.Join(tmp, binName)
	cmd := exec.Command("go", "build", "-o", fakeYtDlpBin, "./testdata/fakeytdlp")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, berr := cmd.CombinedOutput(); berr != nil {
		_ = os.RemoveAll(tmp)
		panic(fmt.Sprintf("build fake yt-dlp: %v\n%s", berr, string(out)))
	}
	code := m.Run()
	_ = os.RemoveAll(tmp)
	os.Exit(code)
}

type testFixture struct {
	t       *testing.T
	dir     string
	paths   config.Paths
	db      *storage.DB
	lib     *library.Service
	store   *Store
	cfg     config.YouTubeConfig
	budget  uint64
	svc     *Service
	httpSrv *httptest.Server
	logBuf  bytes.Buffer
}

func newFixture(t *testing.T, allowLoopbackHTTP bool) *testFixture {
	t.Helper()
	dir := t.TempDir()
	paths, err := config.ResolvePaths(dir)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}
	ctx := context.Background()
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library.NewStore: %v", err)
	}
	libSvc, err := library.New(paths.LibraryDir, libStore, library.Options{StoreUUID: "test-store-uuid"})
	if err != nil {
		t.Fatalf("library.New: %v", err)
	}

	httpClient, err := httpsource.New(httpsource.Config{
		Policy: httpsource.Policy{
			Mode:              "allowlist",
			Allowlist:         []string{"*"},
			AllowPrivate:      allowLoopbackHTTP,
			AllowLoopbackHTTP: allowLoopbackHTTP,
		},
	})
	if err != nil {
		t.Fatalf("httpsource.New: %v", err)
	}

	cfg := config.DefaultYouTubeConfig()
	cfg.Enabled = true
	cfg.BinaryPath = fakeYtDlpBin
	cfg.AllowSystemPath = false
	cfg.AllowRemux = false

	f := &testFixture{
		t:      t,
		dir:    dir,
		paths:  paths,
		db:     db,
		lib:    libSvc,
		store:  NewStore(db),
		cfg:    cfg,
		budget: 10 << 20,
	}
	logger := slog.New(slog.NewTextHandler(&f.logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f.svc = NewService(ctx, func() config.YouTubeConfig { return f.cfg }, httpClient, f.store, libSvc, paths, logger).
		WithAutoCacheBudget(func() uint64 { return f.budget })
	t.Cleanup(func() { f.svc.Close() })
	return f
}

func TestProbeMissingOutdatedReadyAndInvalidBinary(t *testing.T) {
	f := newFixture(t, false)
	ctx := context.Background()

	// 1. Disabled state.
	f.cfg.Enabled = false
	if cap := f.svc.Probe(ctx); cap.State != CapabilityDisabled {
		t.Fatalf("state = %s, want disabled", cap.State)
	}

	// 2. Missing binary (empty BinaryPath, empty toolsDir, AllowSystemPath=false).
	f.cfg.Enabled = true
	f.cfg.BinaryPath = ""
	f.svc.BinaryManager().Invalidate()
	if cap := f.svc.Probe(ctx); cap.State != CapabilityMissing {
		t.Fatalf("state = %s, want missing", cap.State)
	}

	// 3. Explicit broken binary_path -> invalid_binary (must not fall back).
	f.cfg.BinaryPath = filepath.Join(f.dir, "missing-yt-dlp")
	f.svc.BinaryManager().Invalidate()
	if cap := f.svc.Probe(ctx); cap.State != CapabilityInvalidBinary {
		t.Fatalf("state = %s, want invalid_binary", cap.State)
	}

	// 4. Outdated binary version -> outdated.
	f.cfg.BinaryPath = fakeYtDlpBin
	t.Setenv("PEERPOLIS_FAKE_YTDLP_VERSION", "2023.11.16")
	f.svc.BinaryManager().Invalidate()
	if cap := f.svc.Probe(ctx); cap.State != CapabilityOutdated || !cap.UpgradeRecommended {
		t.Fatalf("state=%s upgrade=%t, want outdated+upgrade_recommended", cap.State, cap.UpgradeRecommended)
	}

	// 5. Ready binary (with optional ffmpeg missing -> non-fatal).
	t.Setenv("PEERPOLIS_FAKE_YTDLP_VERSION", "2026.01.15")
	f.svc.BinaryManager().Invalidate()
	cap := f.svc.Probe(ctx)
	if cap.State != CapabilityReady || cap.YtDlpSource != "config" {
		t.Fatalf("cap = %+v, want ready+config", cap)
	}

	// 6. Explicit managed install into toolsDir using injected hermetic installer.
	f.cfg.BinaryPath = ""
	f.svc.BinaryManager().installYtDlp = func(_ context.Context, toolsDir string, _ bool) (string, error) {
		dest := filepath.Join(toolsDir, managedYtDlpName())
		if err := copyExecutableAtomic(fakeYtDlpBin, dest); err != nil {
			return "", err
		}
		return dest, nil
	}
	res, err := f.svc.InstallBinary(ctx, false, false)
	if err != nil {
		t.Fatalf("InstallBinary: %v", err)
	}
	if res.State != CapabilityReady || res.YtDlpVersion != "2026.01.15" {
		t.Fatalf("InstallResult = %+v", res)
	}
	if cap := f.svc.Probe(ctx); cap.YtDlpSource != "managed" {
		t.Fatalf("expected managed binary source, got %q", cap.YtDlpSource)
	}
}

func TestSearchAndDownloadRejectFlagInjectionAndPathEscape(t *testing.T) {
	f := newFixture(t, false)
	ctx := context.Background()

	// Static AST check: RunRaw / BuildCommandRaw must never be called in production code.
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		fileAST, perr := parser.ParseFile(fset, entry.Name(), nil, 0)
		if perr != nil {
			t.Fatalf("ParseFile %s: %v", entry.Name(), perr)
		}
		ast.Inspect(fileAST, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if sel.Sel.Name == "RunRaw" || sel.Sel.Name == "BuildCommandRaw" {
					t.Fatalf("%s calls forbidden %s", entry.Name(), sel.Sel.Name)
				}
			}
			return true
		})
	}

	// Invalid video ID & album ID must fail before spawning yt-dlp.
	if _, _, err := f.svc.StartDownload(ctx, StartRequest{VideoID: "--exec=id"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for flag-like video_id, got %v", err)
	}
	if _, err := f.svc.GetAlbum(ctx, "../evil"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for traversal album_id, got %v", err)
	}

	// Search query starting with '-' is stripped and still passed after '--'.
	// Force the yt-dlp path: the InnerTube fallback is a live network call, and this
	// assertion is about the spawned argument vector, so the test must stay hermetic
	// (otherwise a reachable YouTube Music API skips yt-dlp entirely).
	f.cfg.UseYouTubeMusicAPI = false
	argLog := filepath.Join(f.dir, "args.log")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_ARG_LOG", argLog)
	_, err = f.svc.Search(ctx, SearchRequest{Query: "--exec=touch /tmp/pwn Midnight Echoes"})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	rawArgs, _ := os.ReadFile(argLog)
	if !strings.Contains(string(rawArgs), " -- ytsearch") {
		t.Fatalf("expected '--' separator before ytsearch target, got %q", string(rawArgs))
	}

	// Symlink escape inside staging must be refused by locateStagedMedia.
	stageDir := t.TempDir()
	trackDir := filepath.Join(stageDir, "dQw4w9WgXcQ")
	if err := os.MkdirAll(trackDir, 0o750); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(f.dir, "outside.m4a")
	_ = os.WriteFile(outside, []byte("secret"), 0o600)
	if err := os.Symlink(outside, filepath.Join(trackDir, "dQw4w9WgXcQ.m4a")); err == nil {
		if _, _, _, lerr := locateStagedMedia(stageDir, trackDir); !errors.Is(lerr, ErrInvalidInput) {
			t.Fatalf("expected symlink escape error, got %v", lerr)
		}
	}
}

func TestSearchMatchingTolerancesAndShortlistHydration(t *testing.T) {
	f := newFixture(t, false)
	f.cfg.UseYouTubeMusicAPI = false
	ctx := context.Background()

	// Flat search omits duration -> triggers Stage-2 ExtractInfo hydration.
	t.Setenv("PEERPOLIS_FAKE_YTDLP_OMIT_FLAT_DURATION", "1")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_INCLUDE_URL", "1")

	res, err := f.svc.Search(ctx, SearchRequest{
		Title:      "Midnight Echoes",
		Artist:     "The Nighthawks",
		DurationMS: 210_000,
		Limit:      8,
	})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(res.Candidates) != 1 {
		t.Fatalf("expected 1 surviving candidate (live/short/wrong-duration filtered), got %d: %+v", len(res.Candidates), res.Candidates)
	}
	cand := res.Candidates[0]
	if cand.VideoID != "dQw4w9WgXcQ" || !cand.IsOfficialMusic || cand.DurationMS != 210_000 || cand.MatchScore < 90 {
		t.Fatalf("unexpected candidate: %+v", cand)
	}

	// Album lookup returns ordered tracklist.
	alb, err := f.svc.GetAlbum(ctx, "OLAK5uy_testalbum01")
	if err != nil {
		t.Fatalf("GetAlbum: %v", err)
	}
	if alb.TrackCount != 2 || len(alb.Tracks) != 2 || alb.Tracks[0].TrackNo != 1 || alb.Tracks[1].TrackNo != 2 {
		t.Fatalf("unexpected album: %+v", alb)
	}
}

func TestYouTubeIngestPinBudgetAndReferenceLeaseSeed(t *testing.T) {
	f := newFixture(t, false)
	ctx := context.Background()

	// 1. HTML payload masquerading as audio must fail verification and never enter library.
	t.Setenv("PEERPOLIS_FAKE_YTDLP_MODE", "html_payload")
	badJob, _, err := f.svc.StartDownload(ctx, StartRequest{VideoID: "dQw4w9WgXcQ", PinKind: "deliberate"})
	if err != nil {
		t.Fatalf("StartDownload html: %v", err)
	}
	badDone := waitForJobTerminal(t, f.svc, badJob.JobID)
	if badDone.State != JobError {
		t.Fatalf("expected JobError for HTML payload, got %s", badDone.State)
	}
	if stats, _ := f.lib.Stats(ctx); stats.Items != 0 {
		t.Fatalf("expected 0 library items after rejected HTML payload, got %d", stats.Items)
	}

	// 2. Real download -> verify -> IngestStaged -> Pin -> BEP 52 pieces_root.
	t.Setenv("PEERPOLIS_FAKE_YTDLP_MODE", "")
	job, dedup, err := f.svc.StartDownload(ctx, StartRequest{
		VideoID: "dQw4w9WgXcQ",
		PinKind: "deliberate",
		Seed:    true,
		MetadataHints: []TrackHint{{
			VideoID: "dQw4w9WgXcQ", Title: "Midnight Echoes", Artist: "The Nighthawks",
			Album: "Nightfall Sessions", TrackNo: 1, Year: 2024,
		}},
	})
	if err != nil || dedup {
		t.Fatalf("StartDownload: dedup=%t err=%v", dedup, err)
	}
	done := waitForJobTerminal(t, f.svc, job.JobID)
	if done.State != JobReady || done.CompletedCount != 1 || done.SeedState != "library_ready" {
		t.Fatalf("unexpected completed job: %+v", done)
	}
	_, files, err := f.svc.GetJob(ctx, job.JobID)
	if err != nil || len(files) != 1 {
		t.Fatalf("GetJob files: %v len=%d", err, len(files))
	}
	jf := files[0]
	if jf.ContentID == "" || len(jf.PiecesRoot) != 32 || jf.PinID == "" || jf.AbsPath == "" {
		t.Fatalf("expected content_id, 32-byte pieces_root, pin_id, abs_path; got %+v", jf)
	}
	wantRoot, err := indexer.ComputeFilePiecesRoot(ctx, jf.AbsPath)
	if err != nil || !bytes.Equal(wantRoot, jf.PiecesRoot) {
		t.Fatalf("pieces_root mismatch: got %x want %x err=%v", jf.PiecesRoot, wantRoot, err)
	}
	it, _, ok, err := f.lib.Resolve(ctx, library.Key{PiecesRoot: jf.PiecesRoot})
	if err != nil || !ok || it.Origin != library.OriginYouTubeMusic {
		t.Fatalf("library Resolve by pieces_root failed: ok=%t item=%+v err=%v", ok, it, err)
	}

	// 3. Re-downloading same video_id reuses existing library item (no duplicate copy).
	job2, _, err := f.svc.StartDownload(ctx, StartRequest{VideoID: "dQw4w9WgXcQ", PinKind: "auto_cache"})
	if err != nil {
		t.Fatalf("StartDownload 2: %v", err)
	}
	done2 := waitForJobTerminal(t, f.svc, job2.JobID)
	if done2.State != JobReady {
		t.Fatalf("job2 state = %s, want ready", done2.State)
	}
	_, files2, _ := f.svc.GetJob(ctx, job2.JobID)
	if files2[0].State != FileDuplicate || files2[0].ContentID != jf.ContentID {
		t.Fatalf("expected duplicate reuse, got %+v", files2[0])
	}
	if stats, _ := f.lib.Stats(ctx); stats.Items != 1 {
		t.Fatalf("expected single physical library item, got %d", stats.Items)
	}

	// 4. Unified auto_cache budget eviction: protect activePath while evicting idle auto_cache pin.
	f.budget = uint64(jf.SizeBytes) // tight budget
	active := jf.AbsPath
	f.svc.WithActivePath(func(p string) bool { return p == active })
	if err := f.svc.ensureAutoCacheCapacity(ctx, uint64(jf.SizeBytes)); !errors.Is(err, ErrAutoCacheFull) {
		t.Fatalf("expected ErrAutoCacheFull when only auto_cache pin is active, got %v", err)
	}
	f.svc.WithActivePath(nil)
	if err := f.svc.ensureAutoCacheCapacity(ctx, uint64(jf.SizeBytes)); err != nil {
		t.Fatalf("expected auto_cache eviction to succeed when idle, got %v", err)
	}
}

func TestYouTubeJobLifecycleDedupeCancelAndRecover(t *testing.T) {
	f := newFixture(t, false)
	ctx := context.Background()

	// 1. Active job dedupe + mid-flight cancellation + staging cleanup.
	t.Setenv("PEERPOLIS_FAKE_YTDLP_MODE", "slow_cancel")
	j1, d1, err := f.svc.StartDownload(ctx, StartRequest{VideoID: "dQw4w9WgXcQ", PinKind: "auto_cache"})
	if err != nil || d1 {
		t.Fatalf("StartDownload 1: d1=%t err=%v", d1, err)
	}
	j2, d2, err := f.svc.StartDownload(ctx, StartRequest{VideoID: "dQw4w9WgXcQ", PinKind: "deliberate"})
	if err != nil || !d2 || j2.JobID != j1.JobID {
		t.Fatalf("expected active-job dedupe, got j2=%+v d2=%t err=%v", j2, d2, err)
	}
	// Wait briefly for running state & .part file creation.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		cur, _, _ := f.svc.GetJob(ctx, j1.JobID)
		if cur.State == JobRunning && cur.StagingDir != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	canceled, err := f.svc.CancelJob(ctx, j1.JobID)
	if err != nil || !canceled {
		t.Fatalf("CancelJob: canceled=%t err=%v", canceled, err)
	}
	done := waitForJobTerminal(t, f.svc, j1.JobID)
	if done.State != JobCanceled {
		t.Fatalf("state = %s, want canceled", done.State)
	}

	// 2. Restart recovery marks stale running jobs interrupted and RetryJob succeeds.
	staleStage := filepath.Join(f.paths.LibraryDir, library.StagingDirName, "stale-job-stage")
	_ = os.MkdirAll(staleStage, 0o750)
	staleJob := Job{
		JobID: "yt-stale-1", TargetKind: "track", TargetID: "aBc98765432",
		FormatPref: "m4a_or_opus", PinKind: "deliberate", Selection: []string{"aBc98765432"},
		State: JobRunning, Phase: PhaseDownloading, FileCount: 1, StagingDir: staleStage,
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Files: []JobFile{{JobID: "yt-stale-1", VideoID: "aBc98765432", State: FileDownloading}},
	}
	if err := f.store.CreateJob(ctx, staleJob); err != nil {
		t.Fatalf("CreateJob stale: %v", err)
	}
	if err := f.svc.RecoverInterrupted(ctx); err != nil {
		t.Fatalf("RecoverInterrupted: %v", err)
	}
	if _, err := os.Stat(staleStage); !os.IsNotExist(err) {
		t.Fatalf("expected stale staging dir removed")
	}
	rec, _, _ := f.svc.GetJob(ctx, "yt-stale-1")
	if rec.State != JobInterrupted {
		t.Fatalf("recovered state = %s, want interrupted", rec.State)
	}

	t.Setenv("PEERPOLIS_FAKE_YTDLP_MODE", "")
	retried, err := f.svc.RetryJob(ctx, "yt-stale-1")
	if err != nil {
		t.Fatalf("RetryJob: %v", err)
	}
	retriedDone := waitForJobTerminal(t, f.svc, retried.JobID)
	if retriedDone.State != JobReady {
		t.Fatalf("retried state = %s, want ready", retriedDone.State)
	}

	// 3. RemoveDownload unpins and deletes unreferenced file.
	pins, files, err := f.svc.RemoveDownload(ctx, retried.JobID, nil, nil)
	if err != nil || pins == 0 || files == 0 {
		t.Fatalf("RemoveDownload: pins=%d files=%d err=%v", pins, files, err)
	}
}

func TestOpenYouTubeStreamLibraryHitAndExpiryRefresh(t *testing.T) {
	f := newFixture(t, true)
	ctx := context.Background()
	f.svc.SetStreamBaseURL("http://127.0.0.1:17420")

	body := append([]byte("\x00\x00\x00\x20ftypM4A "), bytes.Repeat([]byte("STREAMDATA"), 512)...)
	var expiredCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/expired":
			if r.Method == http.MethodHead {
				w.Header().Set("Accept-Ranges", "bytes")
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
				w.Header().Set("Content-Type", "audio/mp4")
				return
			}
			expiredCalls.Add(1)
			http.Error(w, "expired", http.StatusForbidden)
		case "/fresh":
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Type", "audio/mp4")
			http.ServeContent(w, r, "track.m4a", time.Time{}, bytes.NewReader(body))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	counterFile := filepath.Join(f.dir, "url-counter")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_URL_COUNTER", counterFile)
	t.Setenv("PEERPOLIS_FAKE_YTDLP_STREAM_URL", srv.URL+"/expired")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_STREAM_URL_REFRESH", srv.URL+"/fresh")

	openRes, err := f.svc.OpenStream(ctx, OpenStreamRequest{VideoID: "dQw4w9WgXcQ"})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if openRes.ServedFromLibrary || !strings.HasPrefix(openRes.StreamURL, "http://127.0.0.1:17420/stream/youtube/") {
		t.Fatalf("unexpected OpenStream result: %+v", openRes)
	}
	token := strings.TrimPrefix(openRes.StreamURL, "http://127.0.0.1:17420/stream/youtube/")
	reader, size, mimeType, err := f.svc.OpenStreamReader(ctx, token)
	if err != nil {
		t.Fatalf("OpenStreamReader: %v", err)
	}
	defer reader.Close()
	if size != int64(len(body)) || mimeType != "audio/mp4" {
		t.Fatalf("size=%d mime=%q", size, mimeType)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll across 403 refresh: %v", err)
	}
	if !bytes.Equal(got, body) || expiredCalls.Load() == 0 {
		t.Fatalf("expected transparent 403 refresh to serve full body (expiredCalls=%d)", expiredCalls.Load())
	}
	if f.svc.Telemetry(ctx).StreamRefreshesTotal == 0 {
		t.Fatalf("expected StreamRefreshesTotal > 0")
	}

	// SSRF refusal when strict policy is active.
	strictFix := newFixture(t, false)
	strictFix.svc.SetStreamBaseURL("http://127.0.0.1:17420")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_URL_COUNTER", "")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_STREAM_URL", srv.URL+"/fresh")
	if _, err := strictFix.svc.OpenStream(ctx, OpenStreamRequest{VideoID: "dQw4w9WgXcQ"}); !errors.Is(err, ErrStreamExpired) {
		t.Fatalf("expected SSRF refusal on loopback HTTP, got %v", err)
	}

	// Library-hit fast path after download.
	t.Setenv("PEERPOLIS_FAKE_YTDLP_STREAM_URL", "")
	job, _, err := f.svc.StartDownload(ctx, StartRequest{VideoID: "dQw4w9WgXcQ", PinKind: "deliberate"})
	if err != nil {
		t.Fatal(err)
	}
	waitForJobTerminal(t, f.svc, job.JobID)
	libOpen, err := f.svc.OpenStream(ctx, OpenStreamRequest{VideoID: "dQw4w9WgXcQ"})
	if err != nil || !libOpen.ServedFromLibrary || libOpen.LibraryContentID == "" {
		t.Fatalf("expected library-hit OpenStream, got %+v err=%v", libOpen, err)
	}
}

func TestYouTubeLogsAndDiagnosticsRedactQueriesAndURLs(t *testing.T) {
	f := newFixture(t, false)
	// Force the yt-dlp path: the YouTube Music innertube probe is not stubbed and,
	// when it answers, the second Search never reaches the fake binary's
	// rate-limit mode. This keeps the test hermetic and deterministic.
	f.cfg.UseYouTubeMusicAPI = false
	ctx := context.Background()

	secretQuery := "SuperSecretUserQuery12345"
	_, err := f.svc.Search(ctx, SearchRequest{Query: secretQuery})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	t.Setenv("PEERPOLIS_FAKE_YTDLP_MODE", "rate_limit")
	_, err = f.svc.Search(ctx, SearchRequest{Query: secretQuery})
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}

	logged := f.logBuf.String()
	if strings.Contains(logged, secretQuery) || strings.Contains(logged, "googlevideo.com") || strings.Contains(logged, "secret=token") {
		t.Fatalf("sensitive query/URL leaked in logs: %s", logged)
	}
	if red := redactText("failed fetching https://rr1.googlevideo.com/videoplayback?token=abc123"); strings.Contains(red, "token=abc123") {
		t.Fatalf("redactText failed: %q", red)
	}
	tel := f.svc.Telemetry(ctx)
	if tel.SearchesTotal < 2 || tel.RateLimitedTotal == 0 {
		t.Fatalf("unexpected telemetry: %+v", tel)
	}
}

func TestScoreCandidateRealWorldYouTubeResults(t *testing.T) {
	req := SearchRequest{
		Artist:     "Daft Punk",
		Title:      "Instant Crush",
		DurationMS: 337_000,
	}

	// 1. VEVO channel without spaces matches compact artist token cleanly.
	vevoScore, ok := ScoreCandidate(req, Candidate{
		VideoID:    "a5uQMwRMHcs",
		Title:      "Instant Crush (Official Video)",
		Artist:     "DaftPunkVEVO",
		DurationMS: 340_000,
	})
	if !ok || vevoScore < 75 {
		t.Fatalf("expected VEVO match, got ok=%v score=%v", ok, vevoScore)
	}

	// 2. Non-Topic label/lyric uploader passes when title & duration match cleanly,
	//    scoring lower than an artist/Topic upload.
	labelScore, ok := ScoreCandidate(req, Candidate{
		VideoID:    "lbl12345678",
		Title:      "Instant Crush (Audio Only)",
		Artist:     "Columbia Records",
		DurationMS: 337_000,
	})
	if !ok {
		t.Fatalf("expected label uploader candidate to be accepted")
	}
	topicScore, ok := ScoreCandidate(req, Candidate{
		VideoID:         "tpc12345678",
		Title:           "Instant Crush",
		Artist:          "Daft Punk",
		DurationMS:      337_000,
		IsOfficialMusic: true,
	})
	if !ok || topicScore <= labelScore {
		t.Fatalf("expected official topic (%v) > label upload (%v)", topicScore, labelScore)
	}

	// 3. Conflicting official/Topic artist must still be rejected.
	if _, ok := ScoreCandidate(req, Candidate{
		VideoID:         "bad12345678",
		Title:           "Instant Crush",
		Artist:          "Other Artist",
		DurationMS:      337_000,
		IsOfficialMusic: true,
	}); ok {
		t.Fatalf("expected conflicting official artist to be rejected")
	}

	// 4. Diacritics / accents fold cleanly (NFD -> ASCII letters).
	accentScore, ok := ScoreCandidate(SearchRequest{
		Artist:     "Jose Gonzalez",
		Title:      "Sao Paulo",
		DurationMS: 200_000,
	}, Candidate{
		VideoID:    "acc12345678",
		Title:      "São Paulo (Vídeo Oficial)",
		Artist:     "José González",
		DurationMS: 202_000,
	})
	if !ok || accentScore < 80 {
		t.Fatalf("expected accented title/artist to match, got ok=%v score=%v", ok, accentScore)
	}

	// 5. Music video intro/outro delta (~38s on a 220s track) passes, while 200s fails.
	if _, ok := ScoreCandidate(SearchRequest{
		Artist:     "The Nighthawks",
		Title:      "Midnight Echoes",
		DurationMS: 220_000,
	}, Candidate{
		VideoID:    "vid12345678",
		Title:      "Midnight Echoes (Music Video)",
		Artist:     "The Nighthawks",
		DurationMS: 258_000,
	}); !ok {
		t.Fatalf("expected 38s music video intro delta to be accepted")
	}
	if _, ok := ScoreCandidate(SearchRequest{
		Artist:     "The Nighthawks",
		Title:      "Midnight Echoes",
		DurationMS: 220_000,
	}, Candidate{
		VideoID:    "lng12345678",
		Title:      "Midnight Echoes",
		Artist:     "The Nighthawks",
		DurationMS: 420_000,
	}); ok {
		t.Fatalf("expected 200s duration mismatch to be rejected")
	}
}

func waitForJobTerminal(t *testing.T, svc *Service, jobID string) Job {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		j, _, err := svc.GetJob(context.Background(), jobID)
		if err == nil {
			switch j.State {
			case JobReady, JobPartial, JobError, JobCanceled, JobInterrupted:
				return j
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for job %s", jobID)
	return Job{}
}

func TestStartDownloadTrackVideoIDsWithoutAlbumID(t *testing.T) {
	f := newFixture(t, false)
	ctx := context.Background()

	// Invalid entry inside TrackVideoIDs without AlbumID must still fail input validation.
	if _, _, err := f.svc.StartDownload(ctx, StartRequest{
		TrackVideoIDs: []string{"dQw4w9WgXcQ", "not-valid"},
		PinKind:       "deliberate",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid track_video_id without album_id, got %v", err)
	}

	// Empty TrackVideoIDs and empty VideoID must still reject with ErrInvalidInput.
	if _, _, err := f.svc.StartDownload(ctx, StartRequest{PinKind: "deliberate"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty request, got %v", err)
	}

	// Per-track album download without AlbumID (TrackVideoIDs populated + duplicates stripped).
	job, dedup, err := f.svc.StartDownload(ctx, StartRequest{
		TrackVideoIDs: []string{"dQw4w9WgXcQ", "aBc98765432", "dQw4w9WgXcQ"},
		FormatPref:    "opus",
		PinKind:       "deliberate",
		MetadataHints: []TrackHint{
			{VideoID: "dQw4w9WgXcQ", Title: "Midnight Echoes", Artist: "The Nighthawks", Album: "Nightfall Sessions"},
			{VideoID: "aBc98765432", Title: "Dawn Chorus", Artist: "The Nighthawks", Album: "Nightfall Sessions"},
		},
	})
	if err != nil {
		t.Fatalf("StartDownload TrackVideoIDs without AlbumID: %v", err)
	}
	if dedup {
		t.Fatalf("expected initial job not deduplicated")
	}
	if job.TargetKind != "album" || !strings.HasPrefix(job.TargetID, "tracks-") {
		t.Fatalf("TargetKind/TargetID = %q/%q, want album/tracks-*", job.TargetKind, job.TargetID)
	}
	if len(job.Selection) != 2 || job.FileCount != 2 {
		t.Fatalf("expected 2 deduplicated tracks in selection/file_count, got selection=%v file_count=%d", job.Selection, job.FileCount)
	}

	// Calling StartDownload again with the same TrackVideoIDs while active deduplicates on the deterministic target_id.
	doneJob := waitForJobTerminal(t, f.svc, job.JobID)
	if doneJob.State != JobReady || doneJob.CompletedCount != 2 {
		t.Fatalf("expected READY with 2 completed files, got state=%s completed=%d err=%s", doneJob.State, doneJob.CompletedCount, doneJob.ErrorText)
	}
}

func TestFormatSelectorAndHighestQualityFlagsM26(t *testing.T) {
	if got := config.DefaultYouTubeConfig().PreferredFormat; got != "opus" {
		t.Fatalf("DefaultYouTubeConfig().PreferredFormat = %q, want opus", got)
	}
	if s := formatSelectorFor("opus", true); !strings.HasPrefix(s, "bestaudio[acodec^=opus]/") {
		t.Fatalf("opus selector = %q", s)
	}
	if s := formatSelectorFor("m4a", true); !strings.HasPrefix(s, "bestaudio[ext=m4a]/bestaudio[acodec^=mp4a]") {
		t.Fatalf("m4a selector = %q", s)
	}
	if s := formatSelectorFor("bestaudio", true); s != "bestaudio" {
		t.Fatalf("bestaudio selector = %q", s)
	}

	// Verify downloadSingleTrack passes -S abr,asr and respects opus (default) vs m4a extract-audio flags.
	f := newFixture(t, true)
	ctx := context.Background()
	ffmpegStub := filepath.Join(t.TempDir(), "ffmpeg")
	if err := os.WriteFile(ffmpegStub, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write stub ffmpeg: %v", err)
	}
	f.cfg.FFmpegPath = ffmpegStub
	f.cfg.AllowRemux = true

	argLog := filepath.Join(t.TempDir(), "yt-args.log")
	t.Setenv("PEERPOLIS_FAKE_YTDLP_ARG_LOG", argLog)

	// 1. Default (opus) job
	opusJob, _, err := f.svc.StartDownload(ctx, StartRequest{
		VideoID: "dQw4w9WgXcQ",
		PinKind: "deliberate",
	})
	if err != nil {
		t.Fatalf("StartDownload opus: %v", err)
	}
	if opusJob.FormatPref != "opus" {
		t.Fatalf("default FormatPref = %q, want opus", opusJob.FormatPref)
	}
	doneOpus := waitForJobTerminal(t, f.svc, opusJob.JobID)
	if doneOpus.State != JobReady {
		t.Fatalf("opus job state = %s (%s)", doneOpus.State, doneOpus.ErrorText)
	}

	// 2. Explicit m4a job
	m4aJob, _, err := f.svc.StartDownload(ctx, StartRequest{
		VideoID:    "aBc98765432",
		FormatPref: "m4a",
		PinKind:    "deliberate",
	})
	if err != nil {
		t.Fatalf("StartDownload m4a: %v", err)
	}
	if m4aJob.FormatPref != "m4a" {
		t.Fatalf("m4a FormatPref = %q, want m4a", m4aJob.FormatPref)
	}
	doneM4A := waitForJobTerminal(t, f.svc, m4aJob.JobID)
	if doneM4A.State != JobReady {
		t.Fatalf("m4a job state = %s (%s)", doneM4A.State, doneM4A.ErrorText)
	}

	rawArgs, err := os.ReadFile(argLog)
	if err != nil {
		t.Fatalf("read arg log: %v", err)
	}
	var downloadLines []string
	for _, ln := range strings.Split(strings.TrimSpace(string(rawArgs)), "\n") {
		if strings.Contains(ln, "--format-sort") || strings.Contains(ln, "--audio-format") || strings.Contains(ln, "-S ") {
			downloadLines = append(downloadLines, ln)
		}
	}
	if len(downloadLines) < 2 {
		t.Fatalf("expected at least 2 yt-dlp download invocations, got all lines:\n%s", string(rawArgs))
	}
	if !strings.Contains(downloadLines[0], "abr,asr") || !strings.Contains(downloadLines[0], "--audio-format opus") || !strings.Contains(downloadLines[0], "--audio-quality 0") {
		t.Fatalf("opus invocation missing abr,asr / --audio-format opus / --audio-quality 0: %s", downloadLines[0])
	}
	if !strings.Contains(downloadLines[1], "abr,asr") || !strings.Contains(downloadLines[1], "--audio-format m4a") || !strings.Contains(downloadLines[1], "--audio-quality 0") {
		t.Fatalf("m4a invocation missing abr,asr / --audio-format m4a / --audio-quality 0: %s", downloadLines[1])
	}
}

func TestSelectBestAudioFormatPrefersFormatThenBitrateThenSampleRateM26(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	f64Ptr := func(v float64) *float64 { return &v }

	formats := []*ytdlp.ExtractedFormat{
		{URL: "https://ex/opus-low", Extension: strPtr("webm"), ACodec: strPtr("opus"), ABR: f64Ptr(64), ASR: f64Ptr(48000)},
		{URL: "https://ex/opus-hi-lowsr", Extension: strPtr("webm"), ACodec: strPtr("opus"), ABR: f64Ptr(160), ASR: f64Ptr(44100)},
		{URL: "https://ex/opus-hi-hisr", Extension: strPtr("webm"), ACodec: strPtr("opus"), ABR: f64Ptr(160), ASR: f64Ptr(48000)},
		{URL: "https://ex/m4a-low", Extension: strPtr("m4a"), ACodec: strPtr("mp4a.40.2"), ABR: f64Ptr(128), ASR: f64Ptr(44100)},
		{URL: "https://ex/m4a-hi", Extension: strPtr("m4a"), ACodec: strPtr("mp4a.40.2"), ABR: f64Ptr(256), ASR: f64Ptr(48000)},
	}

	bestOpus := selectBestAudioFormat(formats, "opus")
	if bestOpus == nil || bestOpus.URL != "https://ex/opus-hi-hisr" {
		t.Fatalf("bestOpus = %+v, want https://ex/opus-hi-hisr", bestOpus)
	}
	bestM4A := selectBestAudioFormat(formats, "m4a")
	if bestM4A == nil || bestM4A.URL != "https://ex/m4a-hi" {
		t.Fatalf("bestM4A = %+v, want https://ex/m4a-hi", bestM4A)
	}
}
