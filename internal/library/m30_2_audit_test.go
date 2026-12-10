package library

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

func moveFixtureFile(t *testing.T, src, dst string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
		t.Fatalf("mkdir %q: %v", filepath.Dir(dst), err)
	}
	if err := os.Rename(src, dst); err != nil {
		t.Fatalf("rename %q -> %q: %v", src, dst, err)
	}
}

func TestM30AuditReattachesMovedItems(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	meta := TrackMeta{Artist: "M30", AlbumArtist: "M30", Album: "Album One", Title: "One", TrackNo: 1, Year: 2020}
	it := f.promote("one.flac", []byte("m30 moved bytes"), meta, Source{RelPath: "one.flac"})
	f.pin(it, PinDeliberate, "user")

	oldDir := filepath.Dir(filepath.Join(f.root, filepath.FromSlash(it.RelPath)))
	newDir := filepath.Join(f.root, "M30", "Renamed Album [2020]")
	if err := os.Rename(oldDir, newDir); err != nil {
		t.Fatalf("rename album dir: %v", err)
	}
	base := filepath.Base(it.RelPath)
	decoyPath := filepath.Join(f.root, "M30", "Decoy", base)
	if err := os.MkdirAll(filepath.Dir(decoyPath), 0o750); err != nil {
		t.Fatalf("mkdir decoy: %v", err)
	}
	if err := os.WriteFile(decoyPath, bytes.Repeat([]byte{0x7A}, int(it.SizeBytes)), 0o640); err != nil {
		t.Fatalf("write decoy: %v", err)
	}
	decoyID, _, err := IdentityFile(decoyPath)
	if err != nil {
		t.Fatalf("hash decoy: %v", err)
	}
	refsBefore, err := f.svc.Store().CountRefs(ctx, it.ContentID)
	if err != nil {
		t.Fatalf("count refs before: %v", err)
	}

	report, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true})
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if report.Scan.Truncated {
		t.Fatalf("unexpected truncation: %+v", report.Scan)
	}
	if report.Scan.Reattached != 1 {
		t.Fatalf("Reattached = %d, want 1 (%+v)", report.Scan.Reattached, report.Scan)
	}
	if report.Scan.Missing != 0 {
		t.Fatalf("Missing = %d, want 0", report.Scan.Missing)
	}
	if report.Scan.HashedFiles == 0 {
		t.Fatal("HashedFiles = 0, want at least the moved candidate")
	}

	got, abs, ok, err := f.svc.Resolve(ctx, Key{ContentID: it.ContentID})
	if err != nil || !ok {
		t.Fatalf("Resolve after reattach: ok=%t err=%v", ok, err)
	}
	if !strings.Contains(got.RelPath, "Renamed Album [2020]") {
		t.Fatalf("RelPath after reattach = %q", got.RelPath)
	}
	if _, statErr := os.Stat(abs); statErr != nil {
		t.Fatalf("reattached absolute path missing: %v", statErr)
	}
	if _, err := f.svc.Store().GetItemByContentID(ctx, decoyID); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("decoy was indexed or lookup failed: %v", err)
	}
	if _, err := os.Stat(decoyPath); err != nil {
		t.Fatalf("decoy was deleted: %v", err)
	}
	refsAfter, err := f.svc.Store().CountRefs(ctx, it.ContentID)
	if err != nil {
		t.Fatalf("count refs after: %v", err)
	}
	if refsAfter != refsBefore {
		t.Fatalf("refs changed across reattach: before=%d after=%d", refsBefore, refsAfter)
	}
	pins, _, err := f.svc.ListPins(ctx, "", "", 10)
	if err != nil || len(pins) != 1 || pins[0].Item == nil {
		t.Fatalf("pins after reattach = %+v err=%v", pins, err)
	}
	if !strings.Contains(pins[0].Item.RelPath, "Renamed Album [2020]") {
		t.Fatalf("pin item path after reattach = %q", pins[0].Item.RelPath)
	}
}

func TestM30AuditRepairsDanglingRefs(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()

	driftItem := f.promote("drift.flac", []byte("drift bytes"), TrackMeta{Title: "Drift"}, Source{RelPath: "drift.flac"})
	driftPin := f.pin(driftItem, PinDeliberate, "user")
	if _, err := f.db.SQL().Exec(
		`DELETE FROM library_refs WHERE content_id = ? AND ref_kind = 'pin' AND ref_id = ?`,
		driftItem.ContentID, driftPin.PinID); err != nil {
		t.Fatalf("delete pin ref: %v", err)
	}
	if err := f.svc.AddRef(ctx, driftItem.ContentID, "pin", "ghost-pin"); err != nil {
		t.Fatalf("add ghost ref: %v", err)
	}

	danglingItem := f.promote("dangling.flac", []byte("dangling bytes"), TrackMeta{Title: "Dangling"}, Source{RelPath: "dangling.flac"})
	danglingPin := f.pin(danglingItem, PinDeliberate, "user")
	if err := f.svc.Store().DeleteItem(ctx, danglingItem.ContentID); err != nil {
		t.Fatalf("delete dangling item: %v", err)
	}

	expiredItem := f.promote("expired.flac", []byte("expired bytes"), TrackMeta{Title: "Expired"}, Source{RelPath: "expired.flac"})
	expired, err := f.svc.Pin(ctx, []PinRequest{{
		Key: Key{ContentID: expiredItem.ContentID}, PinKind: PinDeliberate,
		ScopeType: "test", ScopeID: "expired", ExpiresAt: 1,
	}})
	if err != nil || len(expired) != 1 || !expired[0].OK {
		t.Fatalf("expired pin = %+v err=%v", expired, err)
	}

	missingItem := f.promote("missing.flac", []byte("missing bytes"), TrackMeta{Title: "Missing"}, Source{RelPath: "missing.flac"})
	missingPin := f.pin(missingItem, PinDeliberate, "user")
	missingAbs, err := f.svc.AbsPath(missingItem)
	if err != nil {
		t.Fatalf("missing abs: %v", err)
	}
	outside := filepath.Join(t.TempDir(), "missing.flac")
	if err := os.Rename(missingAbs, outside); err != nil {
		t.Fatalf("move missing: %v", err)
	}
	if _, _, ok, err := f.svc.Resolve(ctx, Key{ContentID: missingItem.ContentID}); err != nil || ok {
		t.Fatalf("resolve missing: ok=%t err=%v", ok, err)
	}

	report, err := f.svc.Audit(ctx, AuditOptions{Fix: true, RepairRefs: true})
	if err != nil {
		t.Fatalf("first Audit: %v", err)
	}
	if report.Pins.Dangling != 1 {
		t.Fatalf("DanglingPins = %d, want 1 (%+v)", report.Pins.Dangling, report.Pins)
	}
	if report.Pins.Expired != 1 {
		t.Fatalf("ExpiredPins = %d, want 1", report.Pins.Expired)
	}
	if report.Pins.MissingBytes != 1 {
		t.Fatalf("MissingBytesPins = %d, want 1", report.Pins.MissingBytes)
	}
	if report.Refs.Drift == 0 || report.Refs.Repaired != report.Refs.Drift {
		t.Fatalf("refs report = %+v", report.Refs)
	}
	if _, err := f.svc.Store().GetPin(ctx, driftPin.PinID); err != nil {
		t.Fatalf("drift pin disappeared: %v", err)
	}
	if _, err := f.svc.Store().GetPin(ctx, danglingPin.PinID); err != nil {
		t.Fatalf("dangling pin disappeared: %v", err)
	}
	if _, err := f.svc.Store().GetPin(ctx, expired[0].PinID); err != nil {
		t.Fatalf("expired pin disappeared: %v", err)
	}
	if _, err := f.svc.Store().GetPin(ctx, missingPin.PinID); err != nil {
		t.Fatalf("missing-bytes pin disappeared: %v", err)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("missing-bytes file was deleted: %v", err)
	}

	second, err := f.svc.Audit(ctx, AuditOptions{Fix: true, RepairRefs: true})
	if err != nil {
		t.Fatalf("second Audit: %v", err)
	}
	if second.Refs.Drift != 0 || second.Refs.Repaired != 0 {
		t.Fatalf("second refs report = %+v, want zero drift/repair", second.Refs)
	}
}

func TestM30AuditMissingBytesAreNotDeleted(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	it := f.promote("gone.flac", []byte("gone bytes"), TrackMeta{Title: "Gone"}, Source{RelPath: "gone.flac"})
	f.pin(it, PinDeliberate, "user")
	abs, err := f.svc.AbsPath(it)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	outside := filepath.Join(t.TempDir(), "gone.flac")
	if err := os.Rename(abs, outside); err != nil {
		t.Fatalf("move outside: %v", err)
	}
	before := countMediaFiles(t, f.root)
	report, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true})
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if report.Scan.Missing != 1 {
		t.Fatalf("Missing = %d, want 1 (%+v)", report.Scan.Missing, report.Scan)
	}
	got, err := f.svc.Store().GetItemByContentID(ctx, it.ContentID)
	if err != nil {
		t.Fatalf("item row disappeared: %v", err)
	}
	if got.State != StateMissing {
		t.Fatalf("state = %q, want missing", got.State)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside file was deleted: %v", err)
	}
	if after := countMediaFiles(t, f.root); after != before {
		t.Fatalf("library file count changed: before=%d after=%d", before, after)
	}
	pins, _, err := f.svc.ListPins(ctx, "", "", 10)
	if err != nil || len(pins) != 1 {
		t.Fatalf("pins after missing audit = %+v err=%v", pins, err)
	}
}

func TestM30AuditSameSizeWrongContentIsNotReattached(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	it := f.promote("hash.flac", []byte("unique hash bytes"), TrackMeta{Title: "Hash"}, Source{RelPath: "hash.flac"})
	f.pin(it, PinDeliberate, "user")
	oldDir := filepath.Dir(filepath.Join(f.root, filepath.FromSlash(it.RelPath)))
	if err := os.RemoveAll(oldDir); err != nil {
		t.Fatalf("remove old album: %v", err)
	}
	decoy := filepath.Join(f.root, "Decoy", "hash.flac")
	if err := os.MkdirAll(filepath.Dir(decoy), 0o750); err != nil {
		t.Fatalf("mkdir decoy: %v", err)
	}
	if err := os.WriteFile(decoy, bytes.Repeat([]byte{0x42}, int(it.SizeBytes)), 0o640); err != nil {
		t.Fatalf("write decoy: %v", err)
	}
	report, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true})
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if report.Scan.Reattached != 0 {
		t.Fatalf("re-attached a same-size wrong-content file: %+v", report.Scan)
	}
	if report.Scan.Missing != 1 {
		t.Fatalf("Missing = %d, want 1", report.Scan.Missing)
	}
	got, _, ok, err := f.svc.Resolve(ctx, Key{ContentID: it.ContentID})
	if err != nil || ok {
		t.Fatalf("resolve wrong-content item: ok=%t err=%v", ok, err)
	}
	if got == nil || got.State != StateMissing {
		t.Fatalf("item state = %+v, want missing", got)
	}
	if _, err := os.Stat(decoy); err != nil {
		t.Fatalf("decoy was deleted: %v", err)
	}
}

func TestM30AuditShareMountAndActivePathsAreSkipped(t *testing.T) {
	t.Run("share mount", func(t *testing.T) {
		f := newLibFixture(t)
		ctx := f.ctx()
		it := f.promote("shared.flac", []byte("shared mount bytes"), TrackMeta{Title: "Shared"}, Source{RelPath: "shared.flac"})
		f.pin(it, PinDeliberate, "user")
		abs, err := f.svc.AbsPath(it)
		if err != nil {
			t.Fatalf("abs: %v", err)
		}
		shareDir := filepath.Join(f.root, "shared-mount")
		dst := filepath.Join(shareDir, filepath.Base(it.RelPath))
		moveFixtureFile(t, abs, dst)
		report, err := f.svc.Audit(ctx, AuditOptions{
			Fix: true, Reattach: true, ShareMounts: []string{shareDir},
		})
		if err != nil {
			t.Fatalf("Audit: %v", err)
		}
		if report.Scan.Reattached != 0 {
			t.Fatalf("re-attached a share-mount file: %+v", report.Scan)
		}
		if report.Scan.Missing != 1 {
			t.Fatalf("Missing = %d, want 1", report.Scan.Missing)
		}
		if report.Scan.Skipped == 0 {
			t.Fatal("share-mount subtree was not counted as skipped")
		}
		if _, err := os.Stat(dst); err != nil {
			t.Fatalf("share-mount file was deleted: %v", err)
		}
	})

	t.Run("active path", func(t *testing.T) {
		f := newLibFixture(t)
		ctx := f.ctx()
		it := f.promote("active.flac", []byte("active reader bytes"), TrackMeta{Title: "Active"}, Source{RelPath: "active.flac"})
		f.pin(it, PinDeliberate, "user")
		abs, err := f.svc.AbsPath(it)
		if err != nil {
			t.Fatalf("abs: %v", err)
		}
		activePath := filepath.Join(f.root, "active-reader", filepath.Base(it.RelPath))
		moveFixtureFile(t, abs, activePath)
		f.svc.opts.ActivePath = func(p string) bool { return p == activePath }
		report, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true})
		if err != nil {
			t.Fatalf("Audit: %v", err)
		}
		if report.Scan.Reattached != 0 {
			t.Fatalf("re-attached an active file: %+v", report.Scan)
		}
		if report.Scan.Skipped == 0 {
			t.Fatal("active path was not counted as skipped")
		}
		if _, err := os.Stat(activePath); err != nil {
			t.Fatalf("active file was deleted: %v", err)
		}
	})
}

func TestM30AuditBudgetStopsWithoutMarkingMissing(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	stash := filepath.Join(f.root, "stash")
	var items []*Item
	for i, data := range [][]byte{[]byte("budget a"), []byte("budget bb"), []byte("budget ccc")} {
		it := f.promote(
			"budget-"+string(rune('a'+i))+".flac",
			data,
			TrackMeta{Title: "Budget", TrackNo: i + 1},
			Source{RelPath: "budget.flac"},
		)
		abs, err := f.svc.AbsPath(it)
		if err != nil {
			t.Fatalf("abs: %v", err)
		}
		dst := filepath.Join(stash, filepath.Base(it.RelPath))
		moveFixtureFile(t, abs, dst)
		items = append(items, it)
	}
	first, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true, MaxHashFiles: 1})
	if err != nil {
		t.Fatalf("first Audit: %v", err)
	}
	if !first.Scan.Truncated {
		t.Fatalf("first scan was not truncated: %+v", first.Scan)
	}
	if first.Scan.BudgetReason != "hash_files" {
		t.Fatalf("BudgetReason = %q, want hash_files", first.Scan.BudgetReason)
	}
	if first.Scan.HashedFiles != 1 {
		t.Fatalf("HashedFiles = %d, want 1", first.Scan.HashedFiles)
	}
	if first.Scan.Missing != 0 {
		t.Fatalf("truncated pass marked %d items missing", first.Scan.Missing)
	}
	all, err := f.svc.Store().ListItems(ctx)
	if err != nil {
		t.Fatalf("list items: %v", err)
	}
	for _, it := range all {
		if it.State == StateMissing {
			t.Fatalf("truncated pass marked item missing: %+v", it)
		}
	}

	second, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true, MaxHashFiles: 10})
	if err != nil {
		t.Fatalf("second Audit: %v", err)
	}
	if second.Scan.Truncated {
		t.Fatalf("second scan truncated: %+v", second.Scan)
	}
	if second.Scan.Missing != 0 {
		t.Fatalf("second scan Missing = %d, want 0", second.Scan.Missing)
	}
	for _, it := range items {
		if _, _, ok, err := f.svc.Resolve(ctx, Key{ContentID: it.ContentID}); err != nil || !ok {
			t.Fatalf("item %s not reattached: ok=%t err=%v", it.ContentID, ok, err)
		}
	}
}

func TestM30AuditPermissionDeniedIsPartial(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory permissions are not enforced the same way on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("running as root: permission denial is not enforceable")
	}
	f := newLibFixture(t)
	ctx := f.ctx()
	it := f.promote("denied.flac", []byte("denied bytes"), TrackMeta{Title: "Denied"}, Source{RelPath: "denied.flac"})
	abs, err := f.svc.AbsPath(it)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	stash := filepath.Join(f.root, "denied-stash")
	dst := filepath.Join(stash, filepath.Base(it.RelPath))
	moveFixtureFile(t, abs, dst)
	if err := os.Chmod(stash, 0); err != nil {
		t.Fatalf("chmod stash: %v", err)
	}
	defer func() { _ = os.Chmod(stash, 0o750) }()

	report, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true})
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if !report.Scan.Incomplete || report.Scan.Unreadable == 0 {
		t.Fatalf("expected an incomplete unreadable walk: %+v", report.Scan)
	}
	if !report.Partial {
		t.Fatalf("permission-denied pass reported complete: %+v", report)
	}
	if report.Scan.Missing != 0 {
		t.Fatalf("incomplete pass marked %d items missing", report.Scan.Missing)
	}
	got, err := f.svc.Store().GetItemByContentID(ctx, it.ContentID)
	if err != nil {
		t.Fatalf("item row: %v", err)
	}
	if got.State == StateMissing {
		t.Fatal("incomplete pass marked the item missing")
	}
	if err := os.Chmod(stash, 0o750); err != nil {
		t.Fatalf("restore stash permissions: %v", err)
	}
	if _, err := os.Stat(dst); err != nil {
		t.Fatalf("unreadable candidate was deleted: %v", err)
	}
}

func TestM30AuditDBFailureIsPartial(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	it := f.promote("dbfail.flac", []byte("db failure bytes"), TrackMeta{Title: "DB"}, Source{RelPath: "dbfail.flac"})
	abs, err := f.svc.AbsPath(it)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	dst := filepath.Join(f.root, "db-stash", filepath.Base(it.RelPath))
	moveFixtureFile(t, abs, dst)
	if _, err := f.db.SQL().Exec(`PRAGMA query_only=ON`); err != nil {
		t.Fatalf("set query_only: %v", err)
	}
	report, err := f.svc.Audit(ctx, AuditOptions{Fix: true, Reattach: true})
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if report.Scan.DBErrors == 0 {
		t.Fatalf("expected a DB write error: %+v", report.Scan)
	}
	if !report.Partial {
		t.Fatalf("DB failure reported complete: %+v", report)
	}
	found := false
	for _, warning := range report.Warnings {
		if warning == "db_error" {
			found = true
		}
	}
	if !found {
		t.Fatalf("warnings = %v, want db_error", report.Warnings)
	}
	if _, err := os.Stat(dst); err != nil {
		t.Fatalf("candidate was deleted on DB failure: %v", err)
	}
}

// m30FakeStaging is a deterministic staging audit for auditor tests.
type m30FakeStaging struct {
	report storage.AuditReport
	err    error
	runs   int
}

func (f *m30FakeStaging) AuditStaging(_ context.Context, _ storage.AuditOptions) (storage.AuditReport, error) {
	f.runs++
	return f.report, f.err
}

func TestM30AuditRestartDoesNotShowStaleCounters(t *testing.T) {
	f := newLibFixture(t)
	staging := &m30FakeStaging{report: storage.AuditReport{
		Fixed: true, CompletedAt: 1700000000, OrphanFiles: 2, OrphanBytes: 400, ReclaimedFiles: 2, ReclaimedBytes: 400,
	}}
	auditor, err := NewAuditor(AuditorConfig{
		Service: f.svc, Staging: staging, Interval: 0, StartupDelay: -1,
	})
	if err != nil {
		t.Fatalf("NewAuditor: %v", err)
	}
	if _, err := auditor.Trigger(f.ctx(), AuditOptions{Fix: true}); err != nil {
		t.Fatalf("Trigger: %v", err)
	}
	state, ok := auditor.LastAuditState()
	if !ok || state.OrphanFiles != 2 || state.ReclaimedBytes != 400 {
		t.Fatalf("LastAuditState = %+v ok=%t", state, ok)
	}
	restarted, err := NewAuditor(AuditorConfig{
		Service: f.svc, Staging: staging, Interval: 0, StartupDelay: -1,
	})
	if err != nil {
		t.Fatalf("NewAuditor restart: %v", err)
	}
	if state, ok := restarted.LastAuditState(); ok {
		t.Fatalf("fresh auditor reported stale state: %+v", state)
	}
}

func TestM30AuditSchedulerDisabledAtZeroInterval(t *testing.T) {
	f := newLibFixture(t)
	staging := &m30FakeStaging{}
	tickerCalled := false
	auditor, err := NewAuditor(AuditorConfig{
		Service: f.svc, Staging: staging, Interval: 0, StartupDelay: -1,
		Ticker: func(time.Duration) (<-chan time.Time, func()) {
			tickerCalled = true
			return make(chan time.Time), func() {}
		},
	})
	if err != nil {
		t.Fatalf("NewAuditor: %v", err)
	}
	if err := auditor.Run(f.ctx()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if tickerCalled {
		t.Fatal("ticker was created with a zero interval")
	}
	if staging.runs != 0 {
		t.Fatalf("staging ran %d times with a zero interval", staging.runs)
	}
	if auditor.Enabled() {
		t.Fatal("Enabled reported true for a zero interval")
	}
}
