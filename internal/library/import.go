package library

import (
	"context"
	"errors"
	"os"
	"path"
	"strings"
)

// Manifest import (Core M36, decision D7).
//
// The import matches present bytes by content id and, when a row is missing, by the
// manifest's library-relative path plus a bounded hash check. It never deletes, never
// writes outside the library root, never creates a row for absent bytes, and restores
// pins only for present content. Every page is idempotent, so a crashed import can be
// replayed.

const (
	defaultImportMaxHashFiles = 5000
	defaultImportMaxHashBytes = 32 << 30
)

// ImportManifest applies one manifest page (tracks first, then pins).
func (s *Service) ImportManifest(ctx context.Context, tracks []ManifestTrack, pins []ManifestPin, opts ImportOptions) (ImportReport, error) {
	rep := ImportReport{Applied: opts.Apply}
	if err := ValidateManifestTracks(tracks); err != nil {
		return rep, err
	}
	if opts.IncludePins {
		if err := ValidateManifestPins(pins); err != nil {
			return rep, err
		}
	}
	maxHashFiles := opts.MaxHashFiles
	if maxHashFiles == 0 {
		maxHashFiles = defaultImportMaxHashFiles
	}
	maxHashBytes := opts.MaxHashBytes
	if maxHashBytes == 0 {
		maxHashBytes = defaultImportMaxHashBytes
	}
	if opts.Apply {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
	}

	hashedFiles := uint32(0)
	hashedBytes := uint64(0)
	budgetHit := false

	for i := range tracks {
		tr := &tracks[i]
		existing, err := s.store.GetItemByContentID(ctx, tr.ContentID)
		if err != nil && !errors.Is(err, ErrItemNotFound) {
			return rep, err
		}
		if existing != nil {
			rep.Matched++
			changed, terr := s.applyManifestTags(ctx, existing, tr, opts)
			if terr != nil {
				addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "tag_apply_failed", Detail: terr.Error()})
				continue
			}
			if changed {
				rep.TagsUpdated++
			}
			continue
		}

		// No row: the bytes may still be present under the manifest path.
		if err := validateManifestRelPath(tr.RelPath); err != nil {
			rep.Rejected++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "unsafe_rel_path"})
			continue
		}
		taken, terr := s.store.RelPathTaken(ctx, tr.RelPath, tr.ContentID)
		if terr != nil {
			return rep, terr
		}
		if taken {
			rep.Conflicted++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "path_taken"})
			continue
		}
		abs, serr := SecureFilePath(s.root, tr.RelPath)
		if serr != nil {
			if errors.Is(serr, ErrItemNotFound) {
				rep.Missing++
				addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "missing"})
			} else {
				rep.Conflicted++
				addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "unsafe_path"})
			}
			continue
		}
		info, ierr := os.Stat(abs)
		if ierr != nil || !info.Mode().IsRegular() {
			rep.Conflicted++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "unsafe_path"})
			continue
		}
		if info.Size() != tr.SizeBytes {
			rep.Conflicted++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "size_mismatch"})
			continue
		}
		if budgetHit || hashedFiles >= maxHashFiles || hashedBytes+uint64(max(info.Size(), 0)) > maxHashBytes {
			budgetHit = true
			rep.Missing++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "hash_budget"})
			continue
		}
		contentID, size, herr := IdentityFileContext(ctx, abs)
		hashedFiles++
		hashedBytes += uint64(max(size, 0))
		if herr != nil {
			rep.Conflicted++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "unreadable"})
			continue
		}
		if contentID != tr.ContentID {
			rep.Conflicted++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "content_mismatch"})
			continue
		}
		rep.Reattached++
		if !opts.Apply {
			continue
		}
		if aerr := s.adoptManifestTrack(ctx, tr, size); aerr != nil {
			rep.Reattached--
			rep.Rejected++
			addIssue(&rep, ImportIssue{ContentID: tr.ContentID, RelPath: tr.RelPath, Code: "adopt_failed", Detail: aerr.Error()})
		}
	}
	if budgetHit {
		appendImportWarning(&rep, "hash_budget_exhausted")
	}

	if !opts.IncludePins {
		return rep, nil
	}
	now := s.now().Unix()
	for i := range pins {
		p := &pins[i]
		it, err := s.store.GetItemByContentID(ctx, p.ContentID)
		if err != nil || it == nil || it.State != StatePresent {
			appendImportWarning(&rep, "pin_without_bytes")
			continue
		}
		derived := derivePinID(p.ContentID, PinKind(p.PinKind), p.ScopeType, p.ScopeID)
		if derived != p.PinID {
			appendImportWarning(&rep, "pin_id_recomputed")
		}
		rep.PinsRestored++
		if !opts.Apply {
			continue
		}
		pin := Pin{
			PinID:     derived,
			ContentID: p.ContentID,
			PinKind:   PinKind(p.PinKind),
			ScopeType: p.ScopeType,
			ScopeID:   p.ScopeID,
			ExpiresAt: p.ExpiresAt,
			CreatedAt: p.CreatedAt,
		}
		if pin.CreatedAt == 0 {
			pin.CreatedAt = now
		}
		if err := s.store.UpsertPin(ctx, pin); err != nil {
			rep.PinsRestored--
			addIssue(&rep, ImportIssue{ContentID: p.ContentID, Code: "pin_failed", Detail: err.Error()})
			continue
		}
		if err := s.store.AddRef(ctx, p.ContentID, "pin", derived, now); err != nil {
			rep.PinsRestored--
			addIssue(&rep, ImportIssue{ContentID: p.ContentID, Code: "ref_failed", Detail: err.Error()})
		}
	}
	return rep, nil
}

// applyManifestTags overwrites the curated metadata with the manifest values. The
// manifest wins by default (a restored backup restores curation); the caller can
// disable it with keep_local_tags.
func (s *Service) applyManifestTags(ctx context.Context, it *Item, tr *ManifestTrack, opts ImportOptions) (bool, error) {
	if !opts.ApplyTags || !opts.Apply {
		return false, nil
	}
	next := *it
	next.Artist = SanitizeComponent(tr.Artist)
	next.AlbumArtist = SanitizeComponent(tr.AlbumArtist)
	next.Album = SanitizeComponent(tr.Album)
	next.Title = SanitizeComponent(tr.Title)
	next.TrackNo = tr.TrackNo
	next.DiscNo = tr.DiscNo
	next.Year = tr.Year
	if next.Title == "" {
		next.Title = fileStem(tr.RelPath)
	}
	if next.Artist == it.Artist && next.AlbumArtist == it.AlbumArtist && next.Album == it.Album &&
		next.Title == it.Title && next.TrackNo == it.TrackNo && next.DiscNo == it.DiscNo && next.Year == it.Year {
		return false, nil
	}
	if err := s.store.UpdateItemMetadata(ctx, &next); err != nil {
		return false, err
	}
	status, warnings := s.writeCurationSidecar(ctx, &next)
	if status != "written" && len(warnings) > 0 {
		s.logger.Debug("library: import sidecar not written", "content_id", it.ContentID, "warnings", warnings)
	}
	return true, nil
}

// adoptManifestTrack creates the missing row from verified bytes.
func (s *Service) adoptManifestTrack(ctx context.Context, tr *ManifestTrack, size int64) error {
	title := SanitizeComponent(tr.Title)
	if title == "" {
		title = fileStem(tr.RelPath)
	}
	now := s.now().Unix()
	createdAt := tr.CreatedAt
	if createdAt == 0 {
		createdAt = now
	}
	it := Item{
		ContentID:      tr.ContentID,
		PiecesRoot:     append([]byte(nil), tr.PiecesRoot...),
		RelPath:        path.Clean(tr.RelPath),
		SizeBytes:      size,
		MIMEType:       tr.MIMEType,
		Artist:         SanitizeComponent(tr.Artist),
		AlbumArtist:    SanitizeComponent(tr.AlbumArtist),
		Album:          SanitizeComponent(tr.Album),
		Title:          title,
		TrackNo:        tr.TrackNo,
		DiscNo:         tr.DiscNo,
		Year:           tr.Year,
		Origin:         Origin(tr.Origin),
		OriginRef:      tr.OriginRef,
		State:          StatePresent,
		CreatedAt:      createdAt,
		LastVerifiedAt: now,
		Codec:          tr.Codec,
		BitrateKbps:    tr.BitrateKbps,
		SampleRateHz:   tr.SampleRateHz,
		BitDepth:       tr.BitDepth,
		Channels:       tr.Channels,
		DurationMS:     tr.DurationMS,
	}
	if it.Origin == "" {
		it.Origin = OriginLegacyImport
	}
	if err := s.store.UpsertItem(ctx, it); err != nil {
		return err
	}
	if strings.TrimSpace(it.Album) != "" {
		if status, warnings := s.writeCurationSidecar(ctx, &it); status != "written" && len(warnings) > 0 {
			s.logger.Debug("library: import sidecar not written", "content_id", it.ContentID, "warnings", warnings)
		}
	}
	return nil
}

func appendImportWarning(rep *ImportReport, code string) {
	for _, existing := range rep.Warnings {
		if existing == code {
			return
		}
	}
	rep.Warnings = append(rep.Warnings, code)
}
