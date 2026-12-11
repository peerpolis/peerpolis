package library

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// exportAll pages through both manifest sections, exercising paging as well.
func exportAll(t *testing.T, svc *Service) ([]ManifestTrack, []ManifestPin, ManifestPage, ManifestPage) {
	t.Helper()
	ctx := context.Background()
	var (
		tracks    []ManifestTrack
		pins      []ManifestPin
		lastTrack ManifestPage
		lastPin   ManifestPage
	)
	var offset uint32
	for {
		page, err := svc.ExportManifestPage(ctx, ManifestTracks, offset, 1)
		if err != nil {
			t.Fatalf("export tracks: %v", err)
		}
		lastTrack = page
		tracks = append(tracks, page.Tracks...)
		if page.NextOffset <= offset || page.NextOffset >= page.Total {
			break
		}
		offset = page.NextOffset
	}
	offset = 0
	for {
		page, err := svc.ExportManifestPage(ctx, ManifestPins, offset, 1)
		if err != nil {
			t.Fatalf("export pins: %v", err)
		}
		lastPin = page
		pins = append(pins, page.Pins...)
		if page.NextOffset <= offset || page.NextOffset >= page.Total {
			break
		}
		offset = page.NextOffset
	}
	return tracks, pins, lastTrack, lastPin
}

// copyManifestMedia copies the media tree (relative paths preserved) into a fresh
// library root, simulating the user moving bytes out of band.
func copyManifestMedia(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.Walk(from, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(from, path)
		if err != nil || rel == "." {
			return err
		}
		if info.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), 0o750)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), data, 0o640)
	})
	if err != nil {
		t.Fatalf("copy media: %v", err)
	}
}

// TestM36ManifestExportImportRoundTrip proves the registered round trip: export A,
// copy the media, import into a fresh library B, and recover tracks, curation and
// pins — then replay it idempotently.
func TestM36ManifestExportImportRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	source := newM36Fixture(t)
	first := source.addItem("Artist/Album/01 - Track.flac", TrackMeta{
		Artist: "Artist", AlbumArtist: "Artist", Album: "Album", Title: "First", TrackNo: 1, DiscNo: 1, Year: 2001,
	}, 100)
	second := source.addItem("Artist/Album/02 - Other.flac", TrackMeta{
		Artist: "Artist", AlbumArtist: "Artist", Album: "Album", Title: "Second", TrackNo: 2, DiscNo: 1, Year: 2001,
	}, 101)
	pinID := source.pin(first.ContentID)

	tracks, pins, lastTrack, lastPin := exportAll(t, source.svc)
	if len(tracks) != 2 || len(pins) != 1 {
		t.Fatalf("export = %d tracks / %d pins", len(tracks), len(pins))
	}
	if lastTrack.Total != 2 || lastPin.Total != 1 {
		t.Fatalf("totals = %d/%d", lastTrack.Total, lastPin.Total)
	}
	if lastTrack.Fingerprint == "" || !strings.HasPrefix(lastTrack.Fingerprint, "sha256:") {
		t.Fatalf("fingerprint = %q", lastTrack.Fingerprint)
	}

	target := newM36Fixture(t)
	copyManifestMedia(t, source.root, target.root)

	report, err := target.svc.ImportManifest(ctx, tracks, nil, ImportOptions{Apply: true, ApplyTags: true})
	if err != nil {
		t.Fatalf("import tracks: %v", err)
	}
	if report.Reattached != 2 || report.Matched != 0 || report.Conflicted != 0 || report.Missing != 0 {
		t.Fatalf("track import = %+v", report)
	}
	pinReport, err := target.svc.ImportManifest(ctx, nil, pins, ImportOptions{Apply: true, IncludePins: true})
	if err != nil {
		t.Fatalf("import pins: %v", err)
	}
	if pinReport.PinsRestored != 1 {
		t.Fatalf("pin import = %+v", pinReport)
	}

	restored, err := target.store.GetItemByContentID(ctx, first.ContentID)
	if err != nil {
		t.Fatalf("restored item: %v", err)
	}
	if restored.Title != "First" || restored.Album != "Album" || restored.TrackNo != 1 || restored.Year != 2001 {
		t.Fatalf("restored curation = %+v", restored)
	}
	if len(restored.PiecesRoot) != 32 {
		t.Fatalf("pieces_root not restored: %d bytes", len(restored.PiecesRoot))
	}
	if _, err := target.store.GetItemByContentID(ctx, second.ContentID); err != nil {
		t.Fatalf("second item: %v", err)
	}
	pin, err := target.store.GetPin(ctx, pinID)
	if err != nil {
		t.Fatalf("restored pin: %v", err)
	}
	if pin.ContentID != first.ContentID || pin.PinKind != PinDeliberate || pin.ScopeType != "album" {
		t.Fatalf("restored pin = %+v", pin)
	}

	// Idempotent replay: no duplicate rows, no re-applied tags, same pin.
	replay, err := target.svc.ImportManifest(ctx, tracks, nil, ImportOptions{Apply: true, ApplyTags: true})
	if err != nil {
		t.Fatalf("replay tracks: %v", err)
	}
	if replay.Matched != 2 || replay.TagsUpdated != 0 || replay.Reattached != 0 {
		t.Fatalf("replay = %+v", replay)
	}
	items, err := target.store.ListItems(ctx)
	if err != nil {
		t.Fatalf("list items: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("items after replay = %d, want 2", len(items))
	}
}

// TestM36ImportNeverDeletesOnConflict proves that conflicts and missing bytes never
// mutate or delete anything.
func TestM36ImportNeverDeletesOnConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	source := newM36Fixture(t)
	item := source.addItem("Artist/Album/01 - Track.flac", m36AlbumMeta(), 100)
	source.pin(item.ContentID)
	tracks, pins, _, _ := exportAll(t, source.svc)

	// Same size, different bytes: the hash decides, and the file survives.
	target := newM36Fixture(t)
	rel := tracks[0].RelPath
	conflictAbs := filepath.Join(target.root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(conflictAbs), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	original, err := os.ReadFile(filepath.Join(source.root, filepath.FromSlash(rel)))
	if err != nil {
		t.Fatalf("read original: %v", err)
	}
	conflicting := make([]byte, len(original))
	copy(conflicting, original)
	conflicting[0] ^= 0xFF
	if err := os.WriteFile(conflictAbs, conflicting, 0o640); err != nil {
		t.Fatalf("write conflict: %v", err)
	}
	unrelated := filepath.Join(target.root, "unrelated.txt")
	if err := os.WriteFile(unrelated, []byte("keep me"), 0o640); err != nil {
		t.Fatalf("write unrelated: %v", err)
	}

	report, err := target.svc.ImportManifest(ctx, tracks, nil, ImportOptions{Apply: true, ApplyTags: true})
	if err != nil {
		t.Fatalf("import: %v", err)
	}
	if report.Conflicted != 1 || report.Reattached != 0 {
		t.Fatalf("conflict report = %+v", report)
	}
	if len(report.Issues) != 1 || report.Issues[0].Code != "content_mismatch" {
		t.Fatalf("issue = %+v", report.Issues)
	}
	after, err := os.ReadFile(conflictAbs)
	if err != nil || string(after) != string(conflicting) {
		t.Fatalf("conflicting file was modified or deleted: err=%v", err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Fatal("unrelated file was deleted")
	}
	if items, _ := target.store.ListItems(ctx); len(items) != 0 {
		t.Fatalf("conflict created rows: %d", len(items))
	}

	pinReport, err := target.svc.ImportManifest(ctx, nil, pins, ImportOptions{Apply: true, IncludePins: true})
	if err != nil {
		t.Fatalf("import pins: %v", err)
	}
	if pinReport.PinsRestored != 0 || !containsString(pinReport.Warnings, "pin_without_bytes") {
		t.Fatalf("pin report = %+v", pinReport)
	}
	if pins, _, err := target.store.ListPins(ctx, "", "", 10); err != nil || len(pins) != 0 {
		t.Fatalf("pin created without bytes: %v %v", pins, err)
	}

	// Size mismatch is a conflict too, and still touches nothing.
	smaller := newM36Fixture(t)
	smallAbs := filepath.Join(smaller.root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(smallAbs), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(smallAbs, []byte("short"), 0o640); err != nil {
		t.Fatalf("write short: %v", err)
	}
	sizeReport, err := smaller.svc.ImportManifest(ctx, tracks, nil, ImportOptions{Apply: true})
	if err != nil {
		t.Fatalf("size import: %v", err)
	}
	if sizeReport.Conflicted != 1 || sizeReport.Issues[0].Code != "size_mismatch" {
		t.Fatalf("size report = %+v", sizeReport)
	}
	if _, err := os.Stat(smallAbs); err != nil {
		t.Fatal("smaller file was deleted")
	}
}

// TestM36ManifestRejectsMalformedAndTraversal proves validation happens before any
// write.
func TestM36ManifestRejectsMalformedAndTraversal(t *testing.T) {
	t.Parallel()
	validID := "sha256:" + strings.Repeat("ab", 32)
	cases := []struct {
		name  string
		track ManifestTrack
	}{
		{"absolute path", ManifestTrack{ContentID: validID, RelPath: "/etc/passwd", Title: "x"}},
		{"traversal", ManifestTrack{ContentID: validID, RelPath: "a/../../b.flac", Title: "x"}},
		{"backslash", ManifestTrack{ContentID: validID, RelPath: `a\b.flac`, Title: "x"}},
		{"empty content id", ManifestTrack{RelPath: "a/b.flac", Title: "x"}},
		{"bad pieces root", ManifestTrack{ContentID: validID, RelPath: "a/b.flac", Title: "x", PiecesRoot: []byte{1, 2, 3}}},
		{"negative size", ManifestTrack{ContentID: validID, RelPath: "a/b.flac", Title: "x", SizeBytes: -1}},
		{"control char", ManifestTrack{ContentID: validID, RelPath: "a/b\x01.flac", Title: "x"}},
	}
	f := newM36Fixture(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateManifestTracks([]ManifestTrack{tc.track}); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("validate: err=%v, want ErrManifestInvalid", err)
			}
			if _, err := f.svc.ImportManifest(context.Background(), []ManifestTrack{tc.track}, nil, ImportOptions{Apply: true}); !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("import: err=%v, want ErrManifestInvalid", err)
			}
			if items, _ := f.store.ListItems(context.Background()); len(items) != 0 {
				t.Fatalf("invalid manifest created %d rows", len(items))
			}
		})
	}

	// A valid normalized path is accepted.
	if err := ValidateManifestTracks([]ManifestTrack{{ContentID: validID, RelPath: "Artist/Album/01 - Track.flac", Title: "ok"}}); err != nil {
		t.Fatalf("valid track rejected: %v", err)
	}
}

func containsString(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}
