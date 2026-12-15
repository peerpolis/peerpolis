package library

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// stageIngestBatch reserves a transfer, writes the supplied relative files under it,
// and returns the staging directory. Keys are POSIX paths relative to the transfer dir.
func stageIngestBatch(t *testing.T, svc *Service, transferID string, files map[string][]byte) string {
	t.Helper()
	stage, err := svc.StageReserve(context.Background(), StageHint{TransferID: transferID})
	if err != nil {
		t.Fatalf("stage reserve %q: %v", transferID, err)
	}
	for rel, data := range files {
		data = validFLACMagicForTest(rel, data)
		abs := filepath.Join(stage.Dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(abs), 0o750); err != nil {
			t.Fatalf("create staged dir for %q: %v", rel, err)
		}
		if err := os.WriteFile(abs, data, 0o640); err != nil {
			t.Fatalf("write staged file %q: %v", rel, err)
		}
	}
	return stage.Dir
}

// ingestResultError asserts one result status and returns its error text.
func ingestResultError(t *testing.T, res IngestResult, wantStatus string) string {
	t.Helper()
	if res.Status != wantStatus {
		t.Errorf("result %q status = %q (error %q), want %q", res.RelPath, res.Status, res.Error, wantStatus)
	}
	if wantStatus == "rejected" && res.Error == "" {
		t.Errorf("result %q rejected with an empty error", res.RelPath)
	}
	return res.Error
}

func TestIngestStagedImportsPinsAndDedupes(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	firstBytes := []byte("first track bytes")
	piecesRoot := testPiecesRootForBytes(validFLACMagicForTest("album/01 - One.flac", firstBytes))
	files := map[string][]byte{
		"album/01 - One.flac": firstBytes,
		"album/02 - Two.flac": []byte("second track bytes, distinct"),
	}
	stageDir := stageIngestBatch(t, f.svc, "archive-transfer-100", files)

	req := IngestRequest{
		TransferID: "archive-transfer-100",
		OriginRef:  "archive-identifier",
		Entries: []IngestEntry{
			{
				RelPath:    "album/01 - One.flac",
				Meta:       TrackMeta{Artist: "Artist", AlbumArtist: "Artist", Album: "Album", Title: "One", TrackNo: 1, Year: 2024, MIME: "audio/flac"},
				SourceKind: "torrent",
				SourceID:   "archive-identifier",
				SourcePath: "01 - One.flac",
				Quality:    "flac",
				PinKind:    PinAutoCache,
				ScopeType:  "archive_org",
				ScopeID:    "archive-identifier",
				PiecesRoot: piecesRoot,
			},
			{
				RelPath:  "album/02 - Two.flac",
				Meta:     TrackMeta{Artist: "Artist", AlbumArtist: "Artist", Album: "Album", Title: "Two", TrackNo: 2, Year: 2024, MIME: "audio/flac"},
				SourceID: "archive-identifier",
			},
		},
	}
	rep, err := f.svc.IngestStaged(ctx, req)
	if err != nil {
		t.Fatalf("ingest staged: %v", err)
	}
	if len(rep.Results) != 2 {
		t.Fatalf("results = %d, want 2", len(rep.Results))
	}
	for i, res := range rep.Results {
		if res.Status != "imported" {
			t.Errorf("result[%d] %q status = %q (error %q), want imported", i, res.RelPath, res.Status, res.Error)
		}
		if !strings.HasPrefix(res.ContentID, ContentIDPrefix) {
			t.Errorf("result[%d] content id = %q, want %q prefix", i, res.ContentID, ContentIDPrefix)
		}
		if res.PinID == "" {
			t.Errorf("result[%d] pin id is empty", i)
		}
		info, statErr := os.Stat(res.AbsPath)
		if statErr != nil || !info.Mode().IsRegular() {
			t.Errorf("result[%d] abs path %q is not a regular file: %v", i, res.AbsPath, statErr)
		}
		if !isWithin(res.AbsPath, f.root) {
			t.Errorf("result[%d] abs path %q is outside library root %q", i, res.AbsPath, f.root)
		}
	}

	// Provenance: the empty request Origin defaults to archive_org and the origin
	// reference is recorded in the existing origin_ref column.
	it0, err := f.svc.Store().GetItemByContentID(ctx, rep.Results[0].ContentID)
	if err != nil {
		t.Fatalf("get item: %v", err)
	}
	if it0.Origin != OriginArchiveOrg {
		t.Errorf("item origin = %q, want %q", it0.Origin, OriginArchiveOrg)
	}
	if it0.OriginRef != "archive-identifier" {
		t.Errorf("item origin ref = %q, want %q", it0.OriginRef, "archive-identifier")
	}
	if !bytes.Equal(it0.PiecesRoot, piecesRoot) {
		t.Errorf("item pieces root = %x, want %x", it0.PiecesRoot, piecesRoot)
	}
	if byRoot, err := f.svc.Store().GetItemByPiecesRoot(ctx, piecesRoot); err != nil || byRoot.ContentID != it0.ContentID {
		t.Errorf("get item by pieces root = %+v, %v", byRoot, err)
	}

	// Pin kinds: explicit auto_cache on the first entry, deliberate default on the
	// second, with the archive scope preserved.
	pin0, err := f.svc.Store().GetPin(ctx, rep.Results[0].PinID)
	if err != nil {
		t.Fatalf("get pin[0]: %v", err)
	}
	if pin0.ContentID != rep.Results[0].ContentID || pin0.PinKind != PinAutoCache {
		t.Errorf("pin[0] = %+v, want content %q kind %q", pin0, rep.Results[0].ContentID, PinAutoCache)
	}
	if pin0.ScopeType != "archive_org" || pin0.ScopeID != "archive-identifier" {
		t.Errorf("pin[0] scope = %q/%q", pin0.ScopeType, pin0.ScopeID)
	}
	pin1, err := f.svc.Store().GetPin(ctx, rep.Results[1].PinID)
	if err != nil {
		t.Fatalf("get pin[1]: %v", err)
	}
	if pin1.PinKind != PinDeliberate {
		t.Errorf("pin[1] kind = %q, want %q", pin1.PinKind, PinDeliberate)
	}
	if pin1.ScopeType != "" || pin1.ScopeID != "" {
		t.Errorf("pin[1] scope = %q/%q, want empty", pin1.ScopeType, pin1.ScopeID)
	}

	// Staged bytes are consumed by the import.
	if _, err := os.Stat(filepath.Join(stageDir, "album", "01 - One.flac")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("staged file still present after ingest: %v", err)
	}
	if got := countMediaFiles(t, f.root); got != 2 {
		t.Fatalf("media files after first ingest = %d, want 2", got)
	}

	// Replaying the same bytes through a second transfer is a duplicate: same content
	// identity, same deterministic pin and no second physical copy.
	stageIngestBatch(t, f.svc, "archive-transfer-101", map[string][]byte{"album/01 - One.flac": firstBytes})
	replay := req
	replay.TransferID = "archive-transfer-101"
	replay.Entries = req.Entries[:1]
	rep2, err := f.svc.IngestStaged(ctx, replay)
	if err != nil {
		t.Fatalf("replay ingest: %v", err)
	}
	if len(rep2.Results) != 1 {
		t.Fatalf("replay results = %d, want 1", len(rep2.Results))
	}
	res2 := rep2.Results[0]
	if got := ingestResultError(t, res2, "duplicate"); got != "" {
		t.Errorf("duplicate result error = %q", got)
	}
	if res2.ContentID != rep.Results[0].ContentID {
		t.Errorf("duplicate content id = %q, want %q", res2.ContentID, rep.Results[0].ContentID)
	}
	if res2.AbsPath != rep.Results[0].AbsPath {
		t.Errorf("duplicate abs path = %q, want %q", res2.AbsPath, rep.Results[0].AbsPath)
	}
	if res2.PinID != rep.Results[0].PinID {
		t.Errorf("duplicate pin id = %q, want deterministic %q", res2.PinID, rep.Results[0].PinID)
	}
	pins, err := f.svc.Store().ListPinsByContent(ctx, rep.Results[0].ContentID)
	if err != nil {
		t.Fatalf("list pins: %v", err)
	}
	if len(pins) != 1 {
		t.Errorf("pins for duplicated content = %d, want 1", len(pins))
	}
	if got := countMediaFiles(t, f.root); got != 2 {
		t.Errorf("media files after replay = %d, want 2 (no second physical copy)", got)
	}
}

func TestIngestStagedRejectsInvalidAndMissingEntries(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()
	stageIngestBatch(t, f.svc, "archive-transfer-200", map[string][]byte{
		"pick.flac":  []byte("picked bytes"),
		"other.flac": []byte("other bytes"),
	})
	req := IngestRequest{
		TransferID: "archive-transfer-200",
		Origin:     OriginTorrent, // explicit origin overrides the archive default
		Entries: []IngestEntry{
			{RelPath: "../escape.flac"}, // escapes the staging directory
			{RelPath: "/absolute.flac"}, // absolute path
			{RelPath: "missing.flac"},   // no such staged file, while two others exist
			{
				RelPath: "pick.flac",
				Meta:    TrackMeta{Artist: "A", Album: "Good", Title: "Pick", TrackNo: 1, Year: 2024},
			},
			{
				RelPath:  "other.flac",
				Meta:     TrackMeta{Artist: "A", Album: "Bogus", Title: "Other", TrackNo: 1, Year: 2024},
				PinKind:  PinKind("bogus"),
				SourceID: "archive-identifier",
			},
		},
	}
	rep, err := f.svc.IngestStaged(ctx, req)
	if err != nil {
		t.Fatalf("ingest staged: %v", err)
	}
	wantStatuses := []string{"rejected", "rejected", "rejected", "imported", "rejected"}
	if len(rep.Results) != len(wantStatuses) {
		t.Fatalf("results = %d, want %d", len(rep.Results), len(wantStatuses))
	}
	for i, want := range wantStatuses {
		ingestResultError(t, rep.Results[i], want)
	}

	// The valid entry is imported with the explicit origin and the default pin kind.
	good := rep.Results[3]
	it, err := f.svc.Store().GetItemByContentID(ctx, good.ContentID)
	if err != nil {
		t.Fatalf("get imported item: %v", err)
	}
	if it.Origin != OriginTorrent {
		t.Errorf("imported origin = %q, want %q", it.Origin, OriginTorrent)
	}
	goodPin, err := f.svc.Store().GetPin(ctx, good.PinID)
	if err != nil {
		t.Fatalf("get imported pin: %v", err)
	}
	if goodPin.PinKind != PinDeliberate {
		t.Errorf("default pin kind = %q, want %q", goodPin.PinKind, PinDeliberate)
	}

	// A pin failure rejects the entry but never deletes the already-imported file.
	bad := rep.Results[4]
	if bad.ContentID == "" {
		t.Errorf("pin-rejected entry lost its content id")
	}
	if bad.PinID != "" {
		t.Errorf("pin-rejected entry pin id = %q, want empty", bad.PinID)
	}
	if info, statErr := os.Stat(bad.AbsPath); statErr != nil || !info.Mode().IsRegular() {
		t.Errorf("pin-rejected file %q was not kept: %v", bad.AbsPath, statErr)
	}
	badPins, err := f.svc.Store().ListPinsByContent(ctx, bad.ContentID)
	if err != nil {
		t.Fatalf("list pins for rejected entry: %v", err)
	}
	if len(badPins) != 0 {
		t.Errorf("pin-rejected entry has %d pins, want 0", len(badPins))
	}
	if got := countMediaFiles(t, f.root); got != 2 {
		t.Errorf("media files after partial batch = %d, want 2", got)
	}
}

func TestIngestStagedRejectsInvalidRequest(t *testing.T) {
	f := newLibFixture(t)
	ctx := f.ctx()

	cases := []struct {
		name string
		req  IngestRequest
		want error
	}{
		{name: "empty transfer id", req: IngestRequest{}, want: ErrInvalidKey},
		{name: "unsafe transfer id", req: IngestRequest{TransferID: "../escape"}, want: ErrInvalidKey},
		{name: "unknown transfer", req: IngestRequest{TransferID: "does-not-exist"}, want: ErrStagedFileMissing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := f.svc.IngestStaged(ctx, tc.req); !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}

	// An empty batch against a valid transfer is not an error.
	stageIngestBatch(t, f.svc, "archive-transfer-300", map[string][]byte{"idle.flac": []byte("idle")})
	rep, err := f.svc.IngestStaged(ctx, IngestRequest{TransferID: "archive-transfer-300"})
	if err != nil {
		t.Fatalf("empty batch: %v", err)
	}
	if len(rep.Results) != 0 {
		t.Errorf("empty batch results = %d, want 0", len(rep.Results))
	}
}
