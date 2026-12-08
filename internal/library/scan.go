package library

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/peerpolis/peerpolis/internal/indexer"
)

// ScanRoot walks the library root, re-attaches files that moved inside the root,
// recovers lost index rows from album sidecars, marks vanished files missing (without
// deleting pins), and reports duplicate physical copies instead of merging them.
// When dryRun is true nothing on disk or in the database is modified.
func (s *Service) ScanRoot(ctx context.Context, dryRun bool) (ScanReport, error) {
	rep := ScanReport{}
	items, err := s.store.ListItems(ctx)
	if err != nil {
		return rep, err
	}
	byRel := make(map[string]*Item, len(items))
	byContent := make(map[string]*Item, len(items))
	for i := range items {
		it := &items[i]
		byRel[it.RelPath] = it
		byContent[it.ContentID] = it
	}
	seenRel := make(map[string]struct{}, len(items))
	now := s.now().Unix()

	sidecars := make(map[string]*AlbumSidecar)
	loadSidecar := func(dir string) *AlbumSidecar {
		if sc, ok := sidecars[dir]; ok {
			return sc
		}
		sc, serr := readAlbumSidecar(dir)
		if serr != nil {
			if !errors.Is(serr, ErrItemNotFound) {
				rep.Warnings = append(rep.Warnings, serr.Error())
			}
			sc = nil
		}
		sidecars[dir] = sc
		return sc
	}

	walkErr := filepath.WalkDir(s.root, func(abs string, d os.DirEntry, werr error) error {
		if werr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("walk %s: %v", abs, werr))
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if abs == s.root {
			return nil
		}
		relOS, rerr := filepath.Rel(s.root, abs)
		if rerr != nil {
			return nil
		}
		rel := filepath.ToSlash(relOS)
		if IsInternalRel(rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		rep.Scanned++
		info, ierr := d.Info()
		if ierr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("stat %s: %v", rel, ierr))
			return nil
		}
		if it, ok := byRel[rel]; ok {
			seenRel[rel] = struct{}{}
			if it.SizeBytes != info.Size() {
				// Size changed: confirm identity before deciding anything.
				contentID, size, herr := IdentityFile(abs)
				if herr != nil {
					rep.Warnings = append(rep.Warnings, herr.Error())
					return nil
				}
				if contentID == it.ContentID {
					if !dryRun {
						_ = s.store.UpdateItemLocation(ctx, it.ContentID, rel, size, now)
					}
					return nil
				}
				rep.Warnings = append(rep.Warnings,
					fmt.Sprintf("%s changed on disk (indexed %s, found %s); leaving the index untouched", rel, it.ContentID, contentID))
				return nil
			}
			if it.State == StateMissing {
				it.State = StatePresent
				if !dryRun {
					_ = s.store.UpdateItemState(ctx, it.ContentID, StatePresent)
				}
			}
			return nil
		}

		// Unindexed file: identify it once, then either re-attach, recover from the
		// sidecar, or adopt it as a new item.
		contentID, size, herr := IdentityFile(abs)
		if herr != nil {
			rep.Warnings = append(rep.Warnings, herr.Error())
			return nil
		}
		sc := loadSidecar(filepath.Dir(abs))
		var side *SidecarFile
		if sc != nil {
			base := filepath.Base(abs)
			for i := range sc.Files {
				if sc.Files[i].Name == base {
					side = &sc.Files[i]
					break
				}
			}
		}
		if side != nil && side.ContentID != "" && side.ContentID != contentID {
			rep.Warnings = append(rep.Warnings,
				fmt.Sprintf("%s does not match its album sidecar (%s); trusting the file hash", rel, side.ContentID))
			side = nil
		}

		if existing, ok := byContent[contentID]; ok {
			seenRel[rel] = struct{}{}
			if _, atOld := seenRel[existing.RelPath]; atOld && existing.RelPath != rel {
				rep.Orphans++
				rep.Warnings = append(rep.Warnings,
					fmt.Sprintf("duplicate copy of %s at %s (already indexed at %s)", contentID, rel, existing.RelPath))
				return nil
			}
			oldAbs, _ := JoinRoot(s.root, existing.RelPath)
			if _, statErr := os.Stat(oldAbs); statErr == nil && existing.RelPath != rel {
				rep.Orphans++
				rep.Warnings = append(rep.Warnings,
					fmt.Sprintf("duplicate copy of %s at %s (kept %s)", contentID, rel, existing.RelPath))
				return nil
			}
			if !dryRun {
				if uerr := s.store.UpdateItemLocation(ctx, existing.ContentID, rel, size, now); uerr != nil {
					rep.Warnings = append(rep.Warnings, uerr.Error())
					return nil
				}
			}
			existing.RelPath = rel
			existing.SizeBytes = size
			existing.State = StatePresent
			byRel[rel] = existing
			rep.Reattached++
			return nil
		}

		// New physical file: rebuild metadata from the sidecar when possible, else
		// from the directory layout.
		meta, origin, piecesRoot := metadataForAdoptedFile(rel, side, sc)
		probed := indexer.ExtractMediaMetadata(abs)
		if meta.MIME == "" && probed.MimeType != "" {
			meta.MIME = probed.MimeType
		}
		it := Item{
			ContentID:      contentID,
			PiecesRoot:     piecesRoot,
			RelPath:        rel,
			SizeBytes:      size,
			MIMEType:       meta.MIME,
			Artist:         SanitizeComponent(meta.Artist),
			AlbumArtist:    SanitizeComponent(meta.AlbumArtist),
			Album:          SanitizeComponent(meta.Album),
			Title:          SanitizeComponent(meta.Title),
			TrackNo:        meta.TrackNo,
			DiscNo:         meta.DiscNo,
			Year:           meta.Year,
			Origin:         origin,
			State:          StatePresent,
			CreatedAt:      now,
			LastVerifiedAt: now,
			Codec:          probed.Quality.Codec,
			BitrateKbps:    probed.Quality.BitrateKbps,
			SampleRateHz:   probed.Quality.SampleRateHz,
			BitDepth:       probed.Quality.BitDepth,
			Channels:       probed.Quality.Channels,
		}
		if side != nil {
			rep.Reattached++
		}
		seenRel[rel] = struct{}{}
		byContent[contentID] = &it
		if !dryRun {
			if uerr := s.store.UpsertItem(ctx, it); uerr != nil {
				rep.Warnings = append(rep.Warnings, uerr.Error())
				return nil
			}
		}
		return nil
	})
	if walkErr != nil {
		return rep, walkErr
	}

	// Any indexed item not observed at its recorded path is missing, not deleted.
	for i := range items {
		it := &items[i]
		if _, ok := seenRel[it.RelPath]; ok {
			continue
		}
		abs, jerr := JoinRoot(s.root, it.RelPath)
		if jerr != nil {
			continue
		}
		if _, serr := os.Stat(abs); serr == nil {
			continue
		}
		rep.Missing++
		if it.State != StateMissing && !dryRun {
			if uerr := s.store.UpdateItemState(ctx, it.ContentID, StateMissing); uerr != nil {
				rep.Warnings = append(rep.Warnings, uerr.Error())
			}
		}
	}
	return rep, nil
}

// metadataForAdoptedFile derives metadata for a file discovered by the scanner.
func metadataForAdoptedFile(rel string, side *SidecarFile, sc *AlbumSidecar) (TrackMeta, Origin, []byte) {
	meta := TrackMeta{MIME: mimeForExtension(filepath.Ext(rel))}
	origin := OriginLegacyImport
	if side != nil {
		meta.Title = side.Title
		meta.Artist = side.Artist
		meta.TrackNo = side.TrackNo
		meta.DiscNo = side.DiscNo
		if side.MIMEType != "" {
			meta.MIME = side.MIMEType
		}
		if side.Origin != "" {
			origin = Origin(side.Origin)
		}
	}
	if sc != nil {
		meta.Album = sc.Album
		meta.AlbumArtist = sc.AlbumArtist
		meta.Year = sc.Year
	}
	if meta.Title == "" {
		meta.Title = fileStem(rel)
	}
	dir := filepath.ToSlash(filepath.Dir(rel))
	parts := strings.Split(dir, "/")
	if meta.Album == "" && len(parts) >= 1 && parts[0] != "." {
		album, year := splitAlbumFolder(parts[len(parts)-1])
		meta.Album = album
		if meta.Year == 0 {
			meta.Year = year
		}
	}
	if meta.AlbumArtist == "" && len(parts) >= 2 {
		meta.AlbumArtist = parts[len(parts)-2]
	}
	if meta.Artist == "" {
		meta.Artist = meta.AlbumArtist
	}
	var piecesRoot []byte
	if side != nil && len(side.PiecesRoot) == 32 {
		piecesRoot = append([]byte(nil), side.PiecesRoot...)
	}
	return meta, origin, piecesRoot
}

// splitAlbumFolder parses "Album [1969]" into ("Album", 1969).
func splitAlbumFolder(folder string) (string, int) {
	folder = strings.TrimSpace(folder)
	if !strings.HasSuffix(folder, "]") {
		return folder, 0
	}
	open := strings.LastIndex(folder, " [")
	if open < 0 {
		return folder, 0
	}
	year, err := strconv.Atoi(folder[open+2 : len(folder)-1])
	if err != nil || year < 1000 || year > 9999 {
		return folder, 0
	}
	return strings.TrimSpace(folder[:open]), year
}

// mimeForExtension maps a media extension to a coarse MIME type.
func mimeForExtension(ext string) string {
	switch strings.ToLower(ext) {
	case ".flac":
		return "audio/flac"
	case ".mp3":
		return "audio/mpeg"
	case ".opus":
		return "audio/opus"
	case ".ogg":
		return "audio/ogg"
	case ".m4a", ".aac":
		return "audio/mp4"
	case ".wav":
		return "audio/wav"
	case ".mp4", ".m4v":
		return "video/mp4"
	case ".mkv":
		return "video/x-matroska"
	case ".webm":
		return "video/webm"
	default:
		return ""
	}
}
