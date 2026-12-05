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
	payload := []byte("fake flac bytes for archive service test")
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
