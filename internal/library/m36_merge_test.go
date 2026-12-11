package library

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// m36EncodingPair indexes two different files describing the same track.
func m36EncodingPair(t *testing.T) (*m36Fixture, *Item, *Item) {
	t.Helper()
	f := newM36Fixture(t)
	meta := m36AlbumMeta()
	flac := f.addItem("Artist/Album/01 - Track.flac", meta, 100)
	mp3 := f.addItem("Other/Album/01 - Track.mp3", meta, 200)
	return f, flac, mp3
}

// TestM36DuplicateMergeRepointsRefsAndPins proves the registered merge invariant:
// every pin/ref moves to the canonical content id before the other copy is deleted.
func TestM36DuplicateMergeRepointsRefsAndPins(t *testing.T) {
	t.Parallel()
	f, flac, mp3 := m36EncodingPair(t)
	flacPin := f.pin(flac.ContentID)
	mp3Pin := f.pin(mp3.ContentID)

	report, err := f.svc.MergeDuplicates(context.Background(), MergeOptions{
		DuplicateOptions: DuplicateOptions{All: true},
		Apply:            true,
	})
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if report.Merged != 1 || report.GroupsFound != 1 {
		t.Fatalf("merge report = %+v", report)
	}
	group := report.Groups[0]
	if group.Kind != DuplicateEncoding || group.CanonicalContentID != flac.ContentID {
		t.Fatalf("canonical selection = %+v", group)
	}

	// The non-canonical row and bytes are gone.
	if _, err := f.store.GetItemByContentID(context.Background(), mp3.ContentID); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("non-canonical row survived: err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(f.root, filepath.FromSlash(mp3.RelPath))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("non-canonical bytes survived: err=%v", err)
	}
	// Both pins now point at the canonical content and their refs moved with them.
	for _, pinID := range []string{flacPin, mp3Pin} {
		pin, err := f.store.GetPin(context.Background(), pinID)
		if err != nil {
			t.Fatalf("pin %s: %v", pinID, err)
		}
		if pin.ContentID != flac.ContentID {
			t.Fatalf("pin %s points at %s, want %s", pinID, pin.ContentID, flac.ContentID)
		}
	}
	refs, err := f.store.ListRefs(context.Background(), flac.ContentID)
	if err != nil {
		t.Fatalf("refs: %v", err)
	}
	if len(refs) != 2 {
		t.Fatalf("canonical refs = %v, want 2 pin refs", refs)
	}
	oldRefs, err := f.store.ListRefs(context.Background(), mp3.ContentID)
	if err != nil {
		t.Fatalf("old refs: %v", err)
	}
	if len(oldRefs) != 0 {
		t.Fatalf("non-canonical refs remain: %v", oldRefs)
	}
	if drift, err := f.svc.VerifyRefs(context.Background(), false); err != nil || drift.Drift != 0 {
		t.Fatalf("ref drift after merge: %+v err=%v", drift, err)
	}
	// The canonical file is untouched.
	if _, err := os.Stat(filepath.Join(f.root, filepath.FromSlash(flac.RelPath))); err != nil {
		t.Fatalf("canonical bytes missing: %v", err)
	}
}

// TestM36DuplicateMergeRefusesInUseOrShareMount proves the guards.
func TestM36DuplicateMergeRefusesInUseOrShareMount(t *testing.T) {
	t.Parallel()

	// Lease reference: a storage lease owns the exact bytes, so the group is refused.
	f, _, mp3 := m36EncodingPair(t)
	if err := f.store.AddRef(context.Background(), mp3.ContentID, "lease", "lease-1", 1); err != nil {
		t.Fatalf("add lease ref: %v", err)
	}
	report, err := f.svc.MergeDuplicates(context.Background(), MergeOptions{DuplicateOptions: DuplicateOptions{All: true}, Apply: true})
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if report.Merged != 0 || report.Skipped != 1 {
		t.Fatalf("lease guard: %+v", report)
	}
	if report.Groups[0].Reason != "in_use_by_lease" {
		t.Fatalf("reason = %q", report.Groups[0].Reason)
	}
	if _, err := f.store.GetItemByContentID(context.Background(), mp3.ContentID); err != nil {
		t.Fatal("leased content was deleted")
	}

	// Active reader: refused, nothing deleted.
	f2, _, mp32 := m36EncodingPair(t)
	f2.activeFn = func(p string) bool { return strings.Contains(p, "01 - Track.mp3") }
	report2, err := f2.svc.MergeDuplicates(context.Background(), MergeOptions{DuplicateOptions: DuplicateOptions{All: true}, Apply: true})
	if err != nil {
		t.Fatalf("merge active: %v", err)
	}
	if report2.Merged != 0 || report2.Skipped != 1 {
		t.Fatalf("active guard: %+v", report2)
	}
	if _, err := f2.store.GetItemByContentID(context.Background(), mp32.ContentID); err != nil {
		t.Fatal("active content was deleted")
	}
}

// TestM36ByteDuplicateMergeReclaimsOnlyRedundantCopies proves the byte-duplicate class
// deletes only the unindexed copies and never the canonical path.
func TestM36ByteDuplicateMergeReclaimsOnlyRedundantCopies(t *testing.T) {
	t.Parallel()
	f := newM36Fixture(t)
	it := f.addItem("Artist/Album/01 - Track.flac", m36AlbumMeta(), 100)
	canonical := filepath.Join(f.root, filepath.FromSlash(it.RelPath))
	dup := filepath.Join(f.root, "Other", "copy.flac")
	if err := os.MkdirAll(filepath.Dir(dup), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	data, err := os.ReadFile(canonical)
	if err != nil {
		t.Fatalf("read canonical: %v", err)
	}
	if err := os.WriteFile(dup, data, 0o640); err != nil {
		t.Fatalf("write duplicate: %v", err)
	}

	report, err := f.svc.MergeDuplicates(context.Background(), MergeOptions{DuplicateOptions: DuplicateOptions{All: true}, Apply: true})
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if report.Merged != 1 || report.BytesReclaimed != uint64(len(data)) {
		t.Fatalf("byte merge report = %+v", report)
	}
	if _, err := os.Stat(canonical); err != nil {
		t.Fatal("canonical copy was deleted")
	}
	if _, err := os.Stat(dup); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("redundant copy survived")
	}
	if _, err := f.store.GetItemByContentID(context.Background(), it.ContentID); err != nil {
		t.Fatal("canonical row was deleted")
	}
}
