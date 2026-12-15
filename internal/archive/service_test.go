package archive

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
)

func TestArchiveServiceHTTPDownloadImportsToLibrary(t *testing.T) {
	payload := []byte("fLaC flac bytes for archive service test")
	mux := http.NewServeMux()
	mux.HandleFunc("/metadata/svc-item-1000", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{
				"identifier": "svc-item-1000", "title": "Service Album", "creator": "Service Artist",
				"mediatype": "audio", "date": "2020-01-01",
			},
			"files": []map[string]any{{
				"name": "track.flac", "format": "Flac", "size": fmt.Sprint(len(payload)),
				"source": "original", "title": "Track One", "artist": "Service Artist",
				"album": "Service Album", "track": "1", "length": "12.5",
			}},
			"files_count": 1, "item_size": len(payload),
		})
	})
	mux.HandleFunc("/download/svc-item-1000/track.flac", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/flac")
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		if r.Header.Get("Range") != "" {
			http.ServeContent(w, r, "track.flac", time.Time{}, &testBytesReader{data: payload})
			return
		}
		_, _ = w.Write(payload)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	httpClient, err := httpsource.New(httpsource.Config{
		UserAgent: "PeerPolisTest/0.0", Timeout: 5 * time.Second,
		Policy: httpsource.Policy{Mode: "denylist", AllowPrivate: true, AllowLoopbackHTTP: true},
	})
	if err != nil {
		t.Fatalf("http client: %v", err)
	}
	cfg := config.DefaultConfig().Archive
	cfg.Enabled = true
	cfg.DefaultTransport = "http_file"
	provider := NewProvider(httpClient, func() RuntimeConfig {
		return RuntimeConfig{Enabled: true, DefaultTransport: "http_file", HTTPFallback: true, MaxFileBytes: cfg.MaxFileBytes, MaxAlbumBytes: cfg.MaxAlbumBytes, CacheTTLSeconds: 60}
	}, slog.Default())
	provider.baseURL = srv.URL

	ctx := context.Background()
	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close(ctx)
	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library store: %v", err)
	}
	libRoot := filepath.Join(tmp, "library")
	lib, err := library.New(libRoot, libStore, library.Options{StoreUUID: "test-store"})
	if err != nil {
		t.Fatalf("library: %v", err)
	}
	store := NewStore(db)
	svc := NewService(ctx, func() config.ArchiveConfig { return cfg }, httpClient, provider, store, lib, config.Paths{}, slog.Default(), nil)
	defer svc.Close()

	job, err := svc.StartDownload(ctx, StartRequest{Identifier: "svc-item-1000", Transport: TransportHTTPFile, FileNames: []string{"track.flac"}, PinKind: "deliberate"})
	if err != nil {
		t.Fatalf("start download: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, files, gerr := svc.GetJob(ctx, job.JobID)
		if gerr != nil {
			t.Fatalf("get job: %v", gerr)
		}
		if got.State == JobCompleted || got.State == JobPartial || got.State == JobFailed {
			if got.State != JobCompleted {
				t.Fatalf("job state = %s error=%s files=%+v", got.State, got.ErrorText, files)
			}
			if len(files) != 1 || files[0].State != FileImported || files[0].AbsPath == "" {
				t.Fatalf("job files = %+v", files)
			}
			if _, statErr := os.Stat(files[0].AbsPath); statErr != nil {
				t.Fatalf("imported file missing: %v", statErr)
			}
			if files[0].PinID == "" {
				t.Fatal("imported file has no pin id")
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("job did not complete")
}

type testBytesReader struct {
	data []byte
	pos  int64
}

func (b *testBytesReader) Read(p []byte) (int, error) {
	if b.pos >= int64(len(b.data)) {
		return 0, os.ErrClosed
	}
	n := copy(p, b.data[b.pos:])
	b.pos += int64(n)
	return n, nil
}
func (b *testBytesReader) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case 0:
		b.pos = off
	case 1:
		b.pos += off
	case 2:
		b.pos = int64(len(b.data)) + off
	}
	return b.pos, nil
}

type fakeSeeder struct {
	called bool
	files  []SeedFile
	err    error
}

func (f *fakeSeeder) DownloadFile(context.Context, string, []byte, []string, int, string, func(uint64, uint64)) (int64, error) {
	return 0, nil
}
func (f *fakeSeeder) SeedFiles(_ context.Context, _ string, _ []byte, _ []string, files []SeedFile) error {
	f.called = true
	f.files = append([]SeedFile(nil), files...)
	return f.err
}

func TestSeedIfEligibleMatchesTorrentFiles(t *testing.T) {
	seeder := &fakeSeeder{}
	svc := &Service{torrent: seeder}
	item := Item{Identifier: "seed-item", Torrent: TorrentInfo{
		Valid: true, InfoHash: "0123456789abcdef0123456789abcdef01234567",
		Files: []TorrentFile{{Index: 0, Path: "dir/track.flac", SizeBytes: 10}},
	}}
	job := &Job{Seed: true, Files: []JobFile{{
		FileName: "track.flac", Seedable: true, AbsPath: "/library/track.flac", TorrentFileIndex: 0, SizeBytes: 10,
	}}}
	svc.seedIfEligible(context.Background(), job, item)
	if !seeder.called {
		t.Fatal("expected seeder call")
	}
	if len(seeder.files) != 1 || seeder.files[0].TorrentPath != "dir/track.flac" {
		t.Fatalf("seed files = %+v", seeder.files)
	}
	if job.SeedState != "seeding" {
		t.Fatalf("seed state = %q", job.SeedState)
	}
}

func TestEnsureAutoCacheCapacityEvictsOldestPins(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close(ctx)
	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library store: %v", err)
	}
	lib, err := library.New(filepath.Join(tmp, "library"), libStore, library.Options{StoreUUID: "auto-cache-test"})
	if err != nil {
		t.Fatalf("library: %v", err)
	}
	add := func(transfer, name string, data []byte) {
		stage, serr := lib.StageReserve(ctx, library.StageHint{TransferID: transfer})
		if serr != nil {
			t.Fatalf("stage: %v", serr)
		}
		abs := filepath.Join(stage.Dir, name)
		if werr := os.WriteFile(abs, data, 0o640); werr != nil {
			t.Fatalf("write: %v", werr)
		}
		rep, ierr := lib.IngestStaged(ctx, library.IngestRequest{
			TransferID: transfer, OriginRef: "item-1",
			Entries: []library.IngestEntry{{RelPath: name, PinKind: library.PinAutoCache, ScopeType: "archive_org", ScopeID: "item-1"}},
		})
		if ierr != nil || len(rep.Results) != 1 || rep.Results[0].Status != "imported" {
			t.Fatalf("ingest %s: %+v err=%v", name, rep, ierr)
		}
	}
	add("t1", "a.flac", []byte("fLaCaa"))
	add("t2", "b.flac", []byte("fLaCbb"))
	cfg := config.DefaultConfig().Archive
	cfg.AutoCacheEnabled = true
	cfg.AutoCacheMaxTotalBytes = 10
	svc := &Service{cfg: func() config.ArchiveConfig { return cfg }, library: lib, logger: slog.Default(), now: func() time.Time { return time.Now().UTC() }}
	if err := svc.ensureAutoCacheCapacity(ctx, 4); err != nil {
		t.Fatalf("capacity: %v", err)
	}
	pins, _, err := lib.ListPins(ctx, library.PinAutoCache, "", 10)
	if err != nil {
		t.Fatalf("list pins: %v", err)
	}
	if len(pins) != 1 {
		t.Fatalf("pins after eviction = %d, want 1 (%+v)", len(pins), pins)
	}
	svc.activePath = func(string) bool { return true }
	if err := svc.ensureAutoCacheCapacity(ctx, 8); err == nil {
		t.Fatal("expected capacity error when all candidates are active")
	}
}

func TestEnsureAutoCacheCapacityUsesInjectedLiveBudget(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close(ctx)
	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library store: %v", err)
	}
	lib, err := library.New(filepath.Join(tmp, "library"), libStore, library.Options{StoreUUID: "auto-cache-live-budget"})
	if err != nil {
		t.Fatalf("library: %v", err)
	}
	add := func(transfer, name string, data []byte) {
		stage, serr := lib.StageReserve(ctx, library.StageHint{TransferID: transfer})
		if serr != nil {
			t.Fatalf("stage: %v", serr)
		}
		if werr := os.WriteFile(filepath.Join(stage.Dir, name), data, 0o640); werr != nil {
			t.Fatalf("write: %v", werr)
		}
		rep, ierr := lib.IngestStaged(ctx, library.IngestRequest{
			TransferID: transfer, OriginRef: "item-live",
			Entries: []library.IngestEntry{{RelPath: name, PinKind: library.PinAutoCache, ScopeType: "archive_org", ScopeID: "item-live"}},
		})
		if ierr != nil || len(rep.Results) != 1 || rep.Results[0].Status != "imported" {
			t.Fatalf("ingest %s: %+v err=%v", name, rep, ierr)
		}
	}
	add("t1", "a.flac", []byte("fLaCaa")) // 6 bytes
	add("t2", "b.flac", []byte("fLaCbb")) // 6 bytes

	cfg := config.DefaultConfig().Archive
	cfg.AutoCacheEnabled = true
	cfg.AutoCacheMaxTotalBytes = 100 << 20 // Large static cfg limit must be overridden by live budget.

	liveBudget := uint64(20)
	svc := (&Service{
		cfg:     func() config.ArchiveConfig { return cfg },
		library: lib,
		logger:  slog.Default(),
		now:     func() time.Time { return time.Now().UTC() },
	}).WithAutoCacheBudget(func() uint64 { return liveBudget })

	if got := svc.Config().AutoCacheMaxTotalBytes; got != 20 {
		t.Fatalf("Config().AutoCacheMaxTotalBytes = %d, want 20", got)
	}
	// 12 used + 4 <= 20: no eviction needed.
	if err := svc.ensureAutoCacheCapacity(ctx, 4); err != nil {
		t.Fatalf("capacity at budget 20: %v", err)
	}
	pins, _, _ := lib.ListPins(ctx, library.PinAutoCache, "", 10)
	if len(pins) != 2 {
		t.Fatalf("expected 2 pins preserved under budget 20, got %d", len(pins))
	}

	// Lower live budget dynamically to 10; adding 4 bytes now must evict one 6-byte pin.
	liveBudget = 10
	if got := svc.Config().AutoCacheMaxTotalBytes; got != 10 {
		t.Fatalf("updated Config().AutoCacheMaxTotalBytes = %d, want 10", got)
	}
	if err := svc.ensureAutoCacheCapacity(ctx, 4); err != nil {
		t.Fatalf("capacity after shrinking live budget: %v", err)
	}
	pins, _, _ = lib.ListPins(ctx, library.PinAutoCache, "", 10)
	if len(pins) != 1 {
		t.Fatalf("expected 1 pin after eviction under budget 10, got %d", len(pins))
	}
}

func TestArchiveServiceStartDownloadUsesLiveAutoCacheBudget(t *testing.T) {
	payload := []byte("fLaC456789abcdef0123456789abcdef") // 32 bytes
	mux := http.NewServeMux()
	mux.HandleFunc("/metadata/live-budget-item", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"metadata": map[string]any{
				"identifier": "live-budget-item", "title": "Live Budget", "creator": "Artist",
				"mediatype": "audio", "date": "2024-01-01",
			},
			"files": []map[string]any{{
				"name": "track.flac", "format": "Flac", "size": fmt.Sprint(len(payload)),
				"source": "original", "title": "Track", "artist": "Artist", "album": "Live Budget", "track": "1",
			}},
			"files_count": 1, "item_size": len(payload),
		})
	})
	mux.HandleFunc("/download/live-budget-item/track.flac", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "audio/flac")
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		_, _ = w.Write(payload)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	httpClient, err := httpsource.New(httpsource.Config{
		UserAgent: "PeerPolisTest/0.0", Timeout: 5 * time.Second,
		Policy: httpsource.Policy{Mode: "denylist", AllowPrivate: true, AllowLoopbackHTTP: true},
	})
	if err != nil {
		t.Fatalf("http client: %v", err)
	}
	cfg := config.DefaultConfig().Archive
	cfg.Enabled = true
	cfg.DefaultTransport = "http_file"
	cfg.AutoCacheEnabled = true
	cfg.AutoCacheMaxAlbumBytes = 64
	cfg.AutoCacheMaxTotalBytes = 1024

	provider := NewProvider(httpClient, func() RuntimeConfig {
		return RuntimeConfig{Enabled: true, DefaultTransport: "http_file", HTTPFallback: true, MaxFileBytes: cfg.MaxFileBytes, MaxAlbumBytes: cfg.MaxAlbumBytes, CacheTTLSeconds: 60}
	}, slog.Default())
	provider.baseURL = srv.URL

	ctx := context.Background()
	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close(ctx)
	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library store: %v", err)
	}
	lib, err := library.New(filepath.Join(tmp, "library"), libStore, library.Options{StoreUUID: "live-budget-start-download"})
	if err != nil {
		t.Fatalf("library: %v", err)
	}

	liveBudget := uint64(24) // smaller than 32-byte item
	svc := NewService(ctx, func() config.ArchiveConfig { return cfg }, httpClient, provider, NewStore(db), lib, config.Paths{}, slog.Default(), nil).
		WithAutoCacheBudget(func() uint64 { return liveBudget })
	defer svc.Close()

	if _, err := svc.StartDownload(ctx, StartRequest{
		Identifier: "live-budget-item",
		Transport:  TransportHTTPFile,
		FileNames:  []string{"track.flac"},
		PinKind:    "auto_cache",
	}); err == nil {
		t.Fatal("expected ErrAutoCacheFull when live library budget is 24 < 32")
	}

	// Raise live budget dynamically without touching cfg.AutoCacheMaxTotalBytes.
	liveBudget = 64
	job, err := svc.StartDownload(ctx, StartRequest{
		Identifier: "live-budget-item",
		Transport:  TransportHTTPFile,
		FileNames:  []string{"track.flac"},
		PinKind:    "auto_cache",
	})
	if err != nil {
		t.Fatalf("StartDownload after raising live budget: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, _, gerr := svc.GetJob(ctx, job.JobID)
		if gerr == nil && got.State == JobCompleted {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("archive auto_cache job did not complete after raising live budget")
}
