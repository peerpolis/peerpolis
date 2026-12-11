package library

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// EditMetadata applies a metadata-only curation edit (Core M36, decision B1). It
// updates the library row and the album sidecar; it never rewrites media bytes, so
// content_id, pieces_root, size_bytes, rel_path and in-place seeding stay untouched.
//
// Apply=false returns the planned old → new changes without writing anything.
func (s *Service) EditMetadata(ctx context.Context, key Key, patch MetadataPatch, apply bool) (MetadataEdit, error) {
	var edit MetadataEdit
	it, err := s.itemForKey(ctx, key)
	if err != nil {
		return edit, err
	}
	next := *it
	changes := make([]FieldChange, 0, 7)
	note := func(field, oldValue, newValue string) {
		if oldValue == newValue {
			return
		}
		changes = append(changes, FieldChange{Field: field, OldValue: oldValue, NewValue: newValue})
	}

	if patch.Artist != nil {
		v := SanitizeComponent(*patch.Artist)
		note("artist", next.Artist, v)
		next.Artist = v
	}
	if patch.AlbumArtist != nil {
		v := SanitizeComponent(*patch.AlbumArtist)
		note("album_artist", next.AlbumArtist, v)
		next.AlbumArtist = v
	}
	if patch.Album != nil {
		v := SanitizeComponent(*patch.Album)
		note("album", next.Album, v)
		next.Album = v
	}
	if patch.Title != nil {
		v := SanitizeComponent(*patch.Title)
		if v == "" {
			return edit, fmt.Errorf("%w: title must not be empty", ErrInvalidKey)
		}
		note("title", next.Title, v)
		next.Title = v
	}
	if patch.TrackNo != nil {
		if *patch.TrackNo > 999 {
			return edit, fmt.Errorf("%w: track_no must be <= 999", ErrInvalidKey)
		}
		note("track_no", strconv.Itoa(next.TrackNo), strconv.FormatUint(uint64(*patch.TrackNo), 10))
		next.TrackNo = int(*patch.TrackNo)
	}
	if patch.DiscNo != nil {
		if *patch.DiscNo > 999 {
			return edit, fmt.Errorf("%w: disc_no must be <= 999", ErrInvalidKey)
		}
		note("disc_no", strconv.Itoa(next.DiscNo), strconv.FormatUint(uint64(*patch.DiscNo), 10))
		next.DiscNo = int(*patch.DiscNo)
	}
	if patch.Year != nil {
		if *patch.Year > 9999 {
			return edit, fmt.Errorf("%w: year must be <= 9999", ErrInvalidKey)
		}
		note("year", strconv.Itoa(next.Year), strconv.FormatUint(uint64(*patch.Year), 10))
		next.Year = int(*patch.Year)
	}

	edit.Applied = apply
	edit.Item = &next
	edit.Changes = changes
	edit.SidecarStatus = "skipped"
	if !apply {
		return edit, nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if uerr := s.store.UpdateItemMetadata(ctx, &next); uerr != nil {
		return edit, uerr
	}
	status, warnings := s.writeCurationSidecar(ctx, &next)
	edit.SidecarStatus = status
	edit.Warnings = append(edit.Warnings, warnings...)
	return edit, nil
}

// writeCurationSidecar persists the curated metadata next to the media so a database
// reset can rebuild it. It reports written|skipped|failed plus warning codes; the
// caller never rolls back the database edit because of a sidecar failure.
func (s *Service) writeCurationSidecar(ctx context.Context, it *Item) (string, []string) {
	abs, err := JoinRoot(s.root, it.RelPath)
	if err != nil {
		return "failed", []string{"invalid_rel_path"}
	}
	dir := filepath.Dir(abs)
	if _, serr := s.shareMounts(ctx); serr != nil {
		return "skipped", []string{"share_mounts_unavailable"}
	}
	mounts, _ := s.shareMounts(ctx)
	if withinShareMount(dir, mounts) {
		return "skipped", []string{"share_mount_write_denied"}
	}
	if strings.TrimSpace(it.Album) == "" {
		if _, rerr := readAlbumSidecar(dir); errors.Is(rerr, ErrItemNotFound) {
			return "skipped", []string{"no_album_sidecar"}
		}
	}
	if werr := s.writeAlbumSidecar(ctx, it); werr != nil {
		s.logger.Warn("library: curation sidecar write failed",
			"content_id", it.ContentID, "err", werr)
		return "failed", []string{"sidecar_write_failed"}
	}
	return "written", nil
}

// itemForKey resolves a curation target without toggling state.
func (s *Service) itemForKey(ctx context.Context, key Key) (*Item, error) {
	if key.ContentID == "" && len(key.PiecesRoot) == 0 {
		return nil, ErrInvalidKey
	}
	if key.ContentID != "" {
		if err := ValidateContentID(key.ContentID); err != nil {
			return nil, err
		}
	}
	if err := ValidatePiecesRoot(key.PiecesRoot); err != nil {
		return nil, err
	}
	var (
		it  *Item
		err error
	)
	if len(key.PiecesRoot) > 0 {
		it, err = s.store.GetItemByPiecesRoot(ctx, key.PiecesRoot)
		if err != nil && !errors.Is(err, ErrItemNotFound) {
			return nil, err
		}
	}
	if it == nil && key.ContentID != "" {
		it, err = s.store.GetItemByContentID(ctx, key.ContentID)
		if err != nil && !errors.Is(err, ErrItemNotFound) {
			return nil, err
		}
	}
	if it == nil {
		return nil, ErrItemNotFound
	}
	return it, nil
}

// curationFileExists reports whether rel exists as a regular file and is safe to
// read (no symlink, inside the root).
func (s *Service) curationFileExists(relPath string) bool {
	abs, err := SecureFilePath(s.root, relPath)
	if err != nil {
		return false
	}
	info, err := os.Stat(abs)
	return err == nil && info.Mode().IsRegular()
}
