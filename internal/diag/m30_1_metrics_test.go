package diag

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

type m30StorageProvider struct {
	gc   *storage.StorageGC
	repo *storage.Repository
}

func (p *m30StorageProvider) DiskUsage() (uint64, uint64) {
	return p.gc.DiskUsage()
}

func (p *m30StorageProvider) GetStorageHygieneState(ctx context.Context) (storage.StorageHygieneState, error) {
	return p.repo.GetStorageHygieneState(ctx)
}

func (p *m30StorageProvider) LastAuditStats() (storage.AuditStats, bool) {
	return p.gc.LastAuditStats()
}

// Core M30.1: the last staging audit feeds Prometheus gauges through the optional
// LastAuditStats interface, without adding a GetDiagnostics proto field.
func TestM30AuditDiagnosticsAndPrometheus(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()
	repo := storage.NewRepository(db)

	cacheDir := filepath.Join(tmp, "storage", "stream_cache")
	poolDir := filepath.Join(tmp, "storage", "group_pool")
	libraryDir := filepath.Join(tmp, "library")
	manifestsDir := filepath.Join(tmp, "storage", "manifests")
	for _, dir := range []string{cacheDir, poolDir, libraryDir, manifestsDir} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatalf("mkdir %q: %v", dir, err)
		}
	}
	gc, err := storage.NewStorageGC(repo, storage.GCConfig{
		GroupPoolDir:       poolDir,
		StreamCacheDir:     cacheDir,
		LibraryDir:         libraryDir,
		ManifestsDir:       manifestsDir,
		DisableGracePeriod: true,
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}

	if _, has := gc.LastAuditStats(); has {
		t.Fatal("LastAuditStats reported a run before any audit")
	}
	orphan := filepath.Join(poolDir, ".peerpolis-storage-diag.tmp")
	if err := os.WriteFile(orphan, make([]byte, 123), 0o640); err != nil {
		t.Fatalf("write orphan: %v", err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(orphan, old, old); err != nil {
		t.Fatalf("chtimes orphan: %v", err)
	}
	report, err := gc.AuditStaging(ctx, storage.AuditOptions{})
	if err != nil {
		t.Fatalf("AuditStaging: %v", err)
	}
	if report.OrphanFiles != 1 || report.OrphanBytes != 123 {
		t.Fatalf("audit report orphans files=%d bytes=%d, want 1/123", report.OrphanFiles, report.OrphanBytes)
	}
	stats, ok := gc.LastAuditStats()
	if !ok {
		t.Fatal("LastAuditStats did not record the completed audit")
	}
	if stats.CompletedAt != report.CompletedAt || stats.OrphanFiles != 1 || stats.OrphanBytes != 123 {
		t.Fatalf("LastAuditStats = %+v, want timestamp %d files 1 bytes 123", stats, report.CompletedAt)
	}

	collector := NewCollector(CollectorConfig{
		Storage: &m30StorageProvider{gc: gc, repo: repo},
	})
	snapshot, err := collector.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snapshot.LibraryAuditAt != report.CompletedAt {
		t.Fatalf("LibraryAuditAt = %d, want %d", snapshot.LibraryAuditAt, report.CompletedAt)
	}
	if snapshot.LibraryAuditOrphanFiles != 1 || snapshot.LibraryAuditOrphanBytes != 123 {
		t.Fatalf("audit gauges files=%d bytes=%d, want 1/123",
			snapshot.LibraryAuditOrphanFiles, snapshot.LibraryAuditOrphanBytes)
	}

	metrics := RenderNodeMetrics(snapshot)
	for _, want := range []string{
		fmt.Sprintf("peerpolis_library_audit_last_timestamp_seconds %d", report.CompletedAt),
		"peerpolis_library_audit_orphan_files 1",
		"peerpolis_library_audit_orphan_bytes 123",
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q\n%s", want, metrics)
		}
	}
}
