package storage

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/fsutil"
)

type m30AuditFixture struct {
	root         string
	cacheDir     string
	poolDir      string
	libraryDir   string
	manifestsDir string
	shareMount   string
	activePool   string
}

func newM30AuditFixture(t *testing.T) *m30AuditFixture {
	t.Helper()
	root := t.TempDir()
	f := &m30AuditFixture{
		root:         root,
		cacheDir:     filepath.Join(root, "storage", "stream_cache"),
		poolDir:      filepath.Join(root, "storage", "group_pool"),
		libraryDir:   filepath.Join(root, "library"),
		manifestsDir: filepath.Join(root, "storage", "manifests"),
		shareMount:   filepath.Join(root, "library", "shared"),
		activePool:   filepath.Join(root, "storage", "group_pool", "active"),
	}
	for _, dir := range []string{
		f.cacheDir, f.poolDir, f.libraryDir, f.manifestsDir, f.shareMount, f.activePool,
	} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatalf("mkdir %q: %v", dir, err)
		}
	}
	return f
}

func (f *m30AuditFixture) options() AuditOptions {
	return AuditOptions{
		Grace:          DefaultGCGracePeriod,
		StreamCacheDir: f.cacheDir,
		GroupPoolDir:   f.poolDir,
		LibraryDir:     f.libraryDir,
		ManifestsDir:   f.manifestsDir,
	}
}

func writeM30OldFile(t *testing.T, path string, size int, old time.Time) string {
	t.Helper()
	writeTestFile(t, path, size)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatalf("chtimes %q: %v", path, err)
	}
	return path
}

func TestM30AuditDetectsOrphanedTemporaries(t *testing.T) {
	ctx := context.Background()
	f := newM30AuditFixture(t)
	old := time.Now().Add(-time.Hour)

	storageOrphan := writeM30OldFile(t, filepath.Join(f.poolDir, ".peerpolis-storage-orphan.tmp"), 100, old)
	promotionOrphan := writeM30OldFile(t, filepath.Join(f.libraryDir, ".peerpolis-promote-orphan.tmp"), 200, old)
	metainfoOrphan := writeM30OldFile(t, filepath.Join(f.manifestsDir, ".metainfo-orphan.tmp"), 300, old)
	spillDir := filepath.Join(f.cacheDir, "debrid", "deadbeef")
	if err := os.MkdirAll(spillDir, 0o750); err != nil {
		t.Fatalf("mkdir spill: %v", err)
	}
	spillPath := writeM30OldFile(t, filepath.Join(spillDir, "data.spill"), 400, old)
	if err := os.Chtimes(spillDir, old, old); err != nil {
		t.Fatalf("chtimes spill dir: %v", err)
	}
	fresh := writeM30OldFile(t, filepath.Join(f.libraryDir, ".peerpolis-promote-fresh.tmp"), 500, time.Now())
	active := writeM30OldFile(t, filepath.Join(f.activePool, ".peerpolis-storage-active.tmp"), 600, old)
	share := writeM30OldFile(t, filepath.Join(f.shareMount, ".peerpolis-promote-share.tmp"), 700, old)

	tracker := &fakeActiveTracker{
		snap: ActiveStorageSnapshot{ActivePoolDirs: []string{f.activePool}},
	}
	opts := f.options()
	opts.Tracker = tracker
	opts.ShareMounts = []string{f.shareMount}

	report, err := AuditStaging(ctx, opts)
	if err != nil {
		t.Fatalf("AuditStaging: %v", err)
	}
	if report.Fixed {
		t.Fatal("dry run reported Fixed")
	}
	if report.ScannedFiles != 7 {
		t.Fatalf("ScannedFiles = %d, want 7", report.ScannedFiles)
	}
	spillBytes := fsutil.AllocatedDirBytes(spillDir)
	if spillBytes == 0 {
		t.Fatal("fixture spill reported zero allocated bytes")
	}
	wantBytes := uint64(100+200+300) + spillBytes
	if report.OrphanFiles != 4 {
		t.Fatalf("OrphanFiles = %d, want 4", report.OrphanFiles)
	}
	if report.OrphanBytes != wantBytes {
		t.Fatalf("OrphanBytes = %d, want %d", report.OrphanBytes, wantBytes)
	}
	if report.ReclaimedFiles != 0 || report.ReclaimedBytes != 0 {
		t.Fatalf("dry run reclaimed files=%d bytes=%d, want zero", report.ReclaimedFiles, report.ReclaimedBytes)
	}
	if len(report.Samples) != 4 {
		t.Fatalf("samples = %d, want 4", len(report.Samples))
	}
	sampled := make(map[string]bool, len(report.Samples))
	for _, sample := range report.Samples {
		sampled[sample.OwnerClass] = true
	}
	for _, class := range []string{AuditOwnerStorage, AuditOwnerPromotion, AuditOwnerMetainfo, AuditOwnerDebridSpill} {
		if !sampled[class] {
			t.Fatalf("samples missing owner class %q: %+v", class, report.Samples)
		}
	}
	if want := []string{AuditOwnerPromotion, AuditOwnerStorage}; !reflect.DeepEqual(report.Protected, want) {
		t.Fatalf("Protected = %v, want %v", report.Protected, want)
	}
	for _, path := range []string{storageOrphan, promotionOrphan, metainfoOrphan, spillPath, fresh, active, share} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("dry run deleted %q: %v", path, err)
		}
	}
}

func TestM30AuditFixIsIdempotent(t *testing.T) {
	ctx := context.Background()
	f := newM30AuditFixture(t)
	old := time.Now().Add(-time.Hour)

	storageOrphan := writeM30OldFile(t, filepath.Join(f.poolDir, ".peerpolis-storage-fix.tmp"), 100, old)
	promotionOrphan := writeM30OldFile(t, filepath.Join(f.libraryDir, ".peerpolis-promote-fix.tmp"), 200, old)
	metainfoOrphan := writeM30OldFile(t, filepath.Join(f.manifestsDir, ".metainfo-fix.tmp"), 300, old)
	spillDir := filepath.Join(f.cacheDir, "debrid", "fixhash")
	if err := os.MkdirAll(spillDir, 0o750); err != nil {
		t.Fatalf("mkdir spill: %v", err)
	}
	_ = writeM30OldFile(t, filepath.Join(spillDir, "data.spill"), 400, old)
	if err := os.Chtimes(spillDir, old, old); err != nil {
		t.Fatalf("chtimes spill dir: %v", err)
	}
	spillBytes := fsutil.AllocatedDirBytes(spillDir)
	if spillBytes == 0 {
		t.Fatal("fixture spill reported zero allocated bytes")
	}

	opts := f.options()
	opts.Fix = true
	report, err := AuditStaging(ctx, opts)
	if err != nil {
		t.Fatalf("first fix: %v", err)
	}
	if !report.Fixed {
		t.Fatal("fix run reported Fixed=false")
	}
	if report.OrphanFiles != 4 {
		t.Fatalf("first fix OrphanFiles = %d, want 4", report.OrphanFiles)
	}
	wantBytes := uint64(100+200+300) + spillBytes
	if report.ReclaimedFiles != 4 {
		t.Fatalf("first fix ReclaimedFiles = %d, want 4", report.ReclaimedFiles)
	}
	if report.ReclaimedBytes != wantBytes {
		t.Fatalf("first fix ReclaimedBytes = %d, want %d", report.ReclaimedBytes, wantBytes)
	}
	for _, path := range []string{storageOrphan, promotionOrphan, metainfoOrphan, spillDir} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("fix left orphan %q (err=%v)", path, err)
		}
	}

	second, err := AuditStaging(ctx, opts)
	if err != nil {
		t.Fatalf("second fix: %v", err)
	}
	if second.OrphanFiles != 0 || second.OrphanBytes != 0 {
		t.Fatalf("second fix found orphans files=%d bytes=%d, want zero", second.OrphanFiles, second.OrphanBytes)
	}
	if second.ReclaimedFiles != 0 || second.ReclaimedBytes != 0 {
		t.Fatalf("second fix reclaimed files=%d bytes=%d, want zero", second.ReclaimedFiles, second.ReclaimedBytes)
	}
	if len(second.Samples) != 0 {
		t.Fatalf("second fix samples = %d, want 0", len(second.Samples))
	}
	if len(second.Protected) != 0 {
		t.Fatalf("second fix protected = %v, want none", second.Protected)
	}
}

func TestM30AuditNeverDeletesActiveStreams(t *testing.T) {
	ctx := context.Background()
	f := newM30AuditFixture(t)
	old := time.Now().Add(-time.Hour)

	activeSpillDir := filepath.Join(f.cacheDir, "debrid", "activehash")
	if err := os.MkdirAll(activeSpillDir, 0o750); err != nil {
		t.Fatalf("mkdir active spill: %v", err)
	}
	activeSpill := writeM30OldFile(t, filepath.Join(activeSpillDir, "data.spill"), 4096, old)
	if err := os.Chtimes(activeSpillDir, old, old); err != nil {
		t.Fatalf("chtimes active spill dir: %v", err)
	}
	activeFile := writeM30OldFile(t, filepath.Join(f.activePool, ".peerpolis-storage-active.tmp"), 2048, old)
	orphan := writeM30OldFile(t, filepath.Join(f.poolDir, ".peerpolis-storage-orphan.tmp"), 512, old)

	tracker := &fakeActiveTracker{
		snap: ActiveStorageSnapshot{
			ActiveStreamDirs: []string{activeSpillDir},
			ActivePoolDirs:   []string{f.activePool},
		},
	}
	opts := f.options()
	opts.Fix = true
	opts.Tracker = tracker

	report, err := AuditStaging(ctx, opts)
	if err != nil {
		t.Fatalf("AuditStaging: %v", err)
	}
	if report.OrphanFiles != 1 {
		t.Fatalf("OrphanFiles = %d, want 1", report.OrphanFiles)
	}
	if report.ReclaimedFiles != 1 || report.ReclaimedBytes != 512 {
		t.Fatalf("ReclaimedFiles=%d bytes=%d, want 1/512", report.ReclaimedFiles, report.ReclaimedBytes)
	}
	if want := []string{AuditOwnerDebridSpill, AuditOwnerStorage}; !reflect.DeepEqual(report.Protected, want) {
		t.Fatalf("Protected = %v, want %v", report.Protected, want)
	}
	for _, path := range []string{activeSpill, activeFile} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("active path %q was deleted: %v", path, err)
		}
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("unprotected orphan %q still exists (err=%v)", orphan, err)
	}
}

func TestM30AuditSkipsShareMounts(t *testing.T) {
	ctx := context.Background()
	f := newM30AuditFixture(t)
	old := time.Now().Add(-time.Hour)

	sharePromotion := writeM30OldFile(t, filepath.Join(f.shareMount, ".peerpolis-promote-shared.tmp"), 1024, old)
	shareStorage := writeM30OldFile(t, filepath.Join(f.shareMount, ".peerpolis-storage-shared.tmp"), 1024, old)
	orphan := writeM30OldFile(t, filepath.Join(f.libraryDir, ".peerpolis-promote-orphan.tmp"), 256, old)

	opts := f.options()
	opts.Fix = true
	opts.ShareMounts = []string{f.shareMount}

	report, err := AuditStaging(ctx, opts)
	if err != nil {
		t.Fatalf("AuditStaging: %v", err)
	}
	if report.OrphanFiles != 1 {
		t.Fatalf("OrphanFiles = %d, want 1", report.OrphanFiles)
	}
	if report.ReclaimedFiles != 1 || report.ReclaimedBytes != 256 {
		t.Fatalf("ReclaimedFiles=%d bytes=%d, want 1/256", report.ReclaimedFiles, report.ReclaimedBytes)
	}
	if want := []string{AuditOwnerPromotion, AuditOwnerStorage}; !reflect.DeepEqual(report.Protected, want) {
		t.Fatalf("Protected = %v, want %v", report.Protected, want)
	}
	for _, path := range []string{sharePromotion, shareStorage} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("share-mount path %q was deleted: %v", path, err)
		}
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("library orphan %q still exists (err=%v)", orphan, err)
	}
}
