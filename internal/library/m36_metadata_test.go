package library

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func m36AlbumMeta() TrackMeta {
	return TrackMeta{
		Artist:      "Original Artist",
		AlbumArtist: "Original Artist",
		Album:       "Original Album",
		Title:       "Original Title",
		TrackNo:     1,
		DiscNo:      1,
		Year:        1999,
	}
}

// TestM36TagEditAtomicAndVerified proves the M36 metadata edit: preview has no side
// effects, apply updates the row and the sidecar, and a database reset followed by a
// scan rebuilds the curated values from the sidecar.
func TestM36TagEditAtomicAndVerified(t *testing.T) {
	t.Parallel()
	f := newM36Fixture(t)
	it := f.addItem("Artist/Album/01 - Track.flac", m36AlbumMeta(), 100)

	preview, err := f.svc.EditMetadata(context.Background(), Key{ContentID: it.ContentID}, MetadataPatch{
		Artist: strPtr("Curated Artist"),
		Title:  strPtr("Curated Title"),
	}, false)
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if preview.Applied {
		t.Fatal("preview must not report applied")
	}
	if len(preview.Changes) != 2 {
		t.Fatalf("preview changes = %+v, want 2", preview.Changes)
	}
	if got := f.mustItem(it.ContentID); got.Artist != "Original Artist" {
		t.Fatalf("preview wrote the row: %q", got.Artist)
	}

	edit, err := f.svc.EditMetadata(context.Background(), Key{ContentID: it.ContentID}, MetadataPatch{
		Artist: strPtr("Curated Artist"),
		Album:  strPtr("Curated Album"),
		Title:  strPtr("Curated Title"),
		Year:   uintPtr(2001),
	}, true)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !edit.Applied || edit.SidecarStatus != "written" {
		t.Fatalf("apply = %+v", edit)
	}
	got := f.mustItem(it.ContentID)
	if got.Artist != "Curated Artist" || got.Album != "Curated Album" || got.Title != "Curated Title" || got.Year != 2001 {
		t.Fatalf("row not updated: %+v", got)
	}
	sidecar, err := readAlbumSidecar(filepath.Join(f.root, "Artist", "Album"))
	if err != nil {
		t.Fatalf("read sidecar: %v", err)
	}
	var entry *SidecarFile
	for i := range sidecar.Files {
		if sidecar.Files[i].Name == "01 - Track.flac" {
			entry = &sidecar.Files[i]
		}
	}
	if entry == nil {
		t.Fatal("sidecar entry missing")
	}
	if entry.Artist != "Curated Artist" || entry.Title != "Curated Title" || entry.Album != "Curated Album" || entry.Year != 2001 {
		t.Fatalf("sidecar not curated: %+v", entry)
	}

	// Database reset: dropping the row and rescanning must restore the curation from
	// the sidecar instead of the physical folder name.
	if err := f.store.DeleteItem(context.Background(), it.ContentID); err != nil {
		t.Fatalf("delete row: %v", err)
	}
	if _, err := f.svc.ScanRoot(context.Background(), false); err != nil {
		t.Fatalf("rescan: %v", err)
	}
	restored, err := f.store.GetItemByContentID(context.Background(), it.ContentID)
	if err != nil {
		t.Fatalf("restored row: %v", err)
	}
	if restored.Artist != "Curated Artist" || restored.Album != "Curated Album" ||
		restored.Title != "Curated Title" || restored.Year != 2001 {
		t.Fatalf("sidecar recovery lost curation: %+v", restored)
	}
}

// TestM36TagEditNeverRewritesMediaBytes proves decision B1: curation never touches the
// bytes, so content id, pieces root and seeding stay valid.
func TestM36TagEditNeverRewritesMediaBytes(t *testing.T) {
	t.Parallel()
	f := newM36Fixture(t)
	it := f.addItem("Artist/Album/01 - Track.flac", m36AlbumMeta(), 100)
	beforeHash, beforeSize, beforeMod := f.fileHash(it.RelPath)
	before := f.mustItem(it.ContentID)

	if _, err := f.svc.EditMetadata(context.Background(), Key{ContentID: it.ContentID}, MetadataPatch{
		Artist: strPtr("Curated"), AlbumArtist: strPtr("Curated"), Album: strPtr("Curated"), Title: strPtr("Curated"),
	}, true); err != nil {
		t.Fatalf("edit: %v", err)
	}
	afterHash, afterSize, afterMod := f.fileHash(it.RelPath)
	if beforeHash != afterHash || beforeSize != afterSize || !beforeMod.Equal(afterMod) {
		t.Fatalf("media bytes changed: hash %s->%s size %d->%d", beforeHash, afterHash, beforeSize, afterSize)
	}
	after := f.mustItem(it.ContentID)
	if after.ContentID != before.ContentID || after.RelPath != before.RelPath || after.SizeBytes != before.SizeBytes {
		t.Fatalf("identity changed: %+v -> %+v", before, after)
	}
	if string(after.PiecesRoot) != string(before.PiecesRoot) {
		t.Fatal("pieces_root changed")
	}
	if _, _, ok, err := f.svc.ResolveByPiecesRoot(context.Background(), before.PiecesRoot); err != nil || !ok {
		t.Fatalf("seed resolution broken after edit: ok=%t err=%v", ok, err)
	}
}

// TestM36RescanPreservesEditedMetadata proves a re-scan and a fixing audit never undo
// a curated edit.
func TestM36RescanPreservesEditedMetadata(t *testing.T) {
	t.Parallel()
	f := newM36Fixture(t)
	it := f.addItem("Artist/Album/01 - Track.flac", m36AlbumMeta(), 100)
	if _, err := f.svc.EditMetadata(context.Background(), Key{ContentID: it.ContentID}, MetadataPatch{
		Artist: strPtr("Keep Me"), Album: strPtr("Keep Album"), Title: strPtr("Keep Title"), TrackNo: uintPtr(7),
	}, true); err != nil {
		t.Fatalf("edit: %v", err)
	}
	if _, err := f.svc.ScanRoot(context.Background(), false); err != nil {
		t.Fatalf("rescan: %v", err)
	}
	if _, err := f.svc.Audit(context.Background(), AuditOptions{Fix: true, Reattach: true, ShareMounts: []string{}}); err != nil {
		t.Fatalf("audit: %v", err)
	}
	got := f.mustItem(it.ContentID)
	if got.Artist != "Keep Me" || got.Album != "Keep Album" || got.Title != "Keep Title" || got.TrackNo != 7 {
		t.Fatalf("rescan/audit undid curation: %+v", got)
	}
}

// TestM36ShareMountNeverWritten proves the fail-closed write guard.
func TestM36ShareMountNeverWritten(t *testing.T) {
	t.Parallel()
	f := newM36Fixture(t)
	it := f.addItem("Artist/Album/01 - Track.flac", m36AlbumMeta(), 100)
	albumDir := filepath.Join(f.root, "Artist", "Album")
	f.mounts = []string{albumDir}

	edit, err := f.svc.EditMetadata(context.Background(), Key{ContentID: it.ContentID}, MetadataPatch{Artist: strPtr("Curated")}, true)
	if err != nil {
		t.Fatalf("edit under share mount: %v", err)
	}
	if edit.SidecarStatus != "skipped" {
		t.Fatalf("sidecar_status = %q, want skipped", edit.SidecarStatus)
	}
	if !warningsContain(edit.Warnings, "share_mount_write_denied") {
		t.Fatalf("missing share-mount warning: %v", edit.Warnings)
	}
	if f.mustItem(it.ContentID).Artist != "Curated" {
		t.Fatal("DB-only edit should still apply")
	}

	if _, err := f.svc.EditArtwork(context.Background(), Key{ContentID: it.ContentID}, []byte(jpegMagic()), false, true); !errors.Is(err, ErrShareMountWrite) {
		t.Fatalf("artwork under share mount: err=%v, want ErrShareMountWrite", err)
	}
	if _, err := os.Stat(filepath.Join(albumDir, "cover.jpg")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("artwork was written under a share mount")
	}

	// A redundant byte copy under the mount must not be deleted either.
	extra := filepath.Join(albumDir, "01 - Track (copy).flac")
	data, _ := os.ReadFile(filepath.Join(albumDir, "01 - Track.flac"))
	if err := os.WriteFile(extra, data, 0o640); err != nil {
		t.Fatalf("write copy: %v", err)
	}
	report, err := f.svc.MergeDuplicates(context.Background(), MergeOptions{DuplicateOptions: DuplicateOptions{All: true}, Apply: true})
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if report.Skipped == 0 {
		t.Fatalf("merge did not skip the protected group: %+v", report)
	}
	if _, err := os.Stat(extra); err != nil {
		t.Fatal("redundant copy was deleted under a share mount")
	}

	// Unknown mounts: edits skip the sidecar, artwork refuses.
	f.mountErr = errors.New("repo unavailable")
	edit, err = f.svc.EditMetadata(context.Background(), Key{ContentID: it.ContentID}, MetadataPatch{Title: strPtr("New")}, true)
	if err != nil {
		t.Fatalf("edit with unknown mounts: %v", err)
	}
	if edit.SidecarStatus != "skipped" || !warningsContain(edit.Warnings, "share_mounts_unavailable") {
		t.Fatalf("unknown mounts edit = %+v", edit)
	}
	if _, err := f.svc.EditArtwork(context.Background(), Key{ContentID: it.ContentID}, []byte(jpegMagic()), false, true); !errors.Is(err, ErrShareMountsUnavailable) {
		t.Fatalf("unknown mounts artwork: err=%v, want ErrShareMountsUnavailable", err)
	}
}

func warningsContain(list []string, code string) bool {
	for _, item := range list {
		if strings.Contains(item, code) {
			return true
		}
	}
	return false
}

// jpegMagic is a minimal byte string that passes magic-byte validation.
func jpegMagic() []byte {
	return []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01}
}
