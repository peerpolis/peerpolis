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

// scanOptions is the shared walker configuration. ScanRoot uses the M19 defaults;
// the bounded audit uses HashSizeFilter, AdoptUnknown=false and explicit caps.
type scanOptions struct {
	DryRun          bool
	AdoptUnknown    bool
	HashSizeFilter  bool
	SkipShareMounts []string
	SkipActive      func(absPath string) bool
	MaxScanFiles    uint64
	MaxHashFiles    uint64
	MaxHashBytes    uint64
	HashFile        func(ctx context.Context, absPath string) (contentID string, size int64, err error)
}

var errScanTruncated = errors.New("library scan: budget exhausted")

// ScanRoot walks the library root, re-attaches files that moved inside the root,
// recovers lost index rows from album sidecars, marks vanished files missing (without
// deleting pins), and reports duplicate physical copies instead of merging them.
// When dryRun is true nothing on disk or in the database is modified.
func (s *Service) ScanRoot(ctx context.Context, dryRun bool) (ScanReport, error) {
	return s.scan(ctx, scanOptions{DryRun: dryRun, AdoptUnknown: true})
}

func (s *Service) scan(ctx context.Context, opts scanOptions) (ScanReport, error) {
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

	// The audit hashes only files whose size matches a missing item. Building the
	// size set costs one stat per item and avoids a full-library hash walk.
	missingSizes := map[int64]struct{}{}
	if opts.HashSizeFilter {
		for i := range items {
			abs, jerr := JoinRoot(s.root, items[i].RelPath)
			if jerr != nil {
				continue
			}
			st, serr := os.Stat(abs)
			if serr != nil || !st.Mode().IsRegular() {
				missingSizes[items[i].SizeBytes] = struct{}{}
			}
		}
	}

	shareMounts := make([]string, 0, len(opts.SkipShareMounts))
	for _, mount := range opts.SkipShareMounts {
		if strings.TrimSpace(mount) == "" {
			continue
		}
		abs, aerr := filepath.Abs(mount)
		if aerr != nil {
			abs = mount
		}
		shareMounts = append(shareMounts, filepath.Clean(abs))
	}

	hashFile := opts.HashFile
	if hashFile == nil {
		hashFile = IdentityFileContext
	}
	budgetHit := func(reason string) error {
		rep.Truncated = true
		rep.BudgetReason = reason
		rep.Deferred++
		return errScanTruncated
	}
	hashOne := func(hctx context.Context, abs string, size int64) (string, int64, error) {
		if opts.MaxHashFiles > 0 && rep.HashedFiles >= opts.MaxHashFiles {
			return "", 0, budgetHit("hash_files")
		}
		if opts.MaxHashBytes > 0 && rep.HashedBytes+uint64(max(size, 0)) > opts.MaxHashBytes {
			return "", 0, budgetHit("hash_bytes")
		}
		contentID, hashedSize, herr := hashFile(hctx, abs)
		rep.HashedFiles++
		if hashedSize > 0 {
			rep.HashedBytes += uint64(hashedSize)
		}
		return contentID, hashedSize, herr
	}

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
			if errors.Is(werr, os.ErrNotExist) {
				return nil
			}
			rep.Incomplete = true
			rep.Unreadable++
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
		// Album artwork is served by convention (Core M36); indexing it as a track
		// would create a title-less, MIME-less library item.
		if !d.IsDir() && isConventionArtworkRel(rel) {
			rep.Skipped++
			return nil
		}
		if withinAnyDir(abs, shareMounts) {
			rep.Skipped++
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if opts.SkipActive != nil && opts.SkipActive(abs) {
			rep.Skipped++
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
		if opts.MaxScanFiles > 0 && uint64(rep.Scanned) > opts.MaxScanFiles {
			return budgetHit("scan_files")
		}
		info, ierr := d.Info()
		if ierr != nil {
			if errors.Is(ierr, os.ErrNotExist) {
				return nil
			}
			rep.Unreadable++
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("stat %s: %v", rel, ierr))
			return nil
		}
		if it, ok := byRel[rel]; ok {
			seenRel[rel] = struct{}{}
			if it.SizeBytes != info.Size() {
				// Size changed: confirm identity before deciding anything.
				contentID, size, herr := hashOne(ctx, abs, info.Size())
				if herr != nil {
					if errors.Is(herr, errScanTruncated) {
						return herr
					}
					rep.Unreadable++
					rep.Warnings = append(rep.Warnings, herr.Error())
					return nil
				}
				if contentID == it.ContentID {
					if !opts.DryRun {
						if uerr := s.store.UpdateItemLocation(ctx, it.ContentID, rel, size, now); uerr != nil {
							rep.DBErrors++
							rep.Warnings = append(rep.Warnings, uerr.Error())
							return nil
						}
					}
					it.SizeBytes = size
					it.State = StatePresent
					return nil
				}
				rep.ContentMismatch++
				rep.Warnings = append(rep.Warnings,
					fmt.Sprintf("%s changed on disk (indexed %s, found %s); leaving the index untouched", rel, it.ContentID, contentID))
				return nil
			}
			if it.State == StateMissing {
				if !opts.DryRun {
					if uerr := s.store.UpdateItemState(ctx, it.ContentID, StatePresent); uerr != nil {
						rep.DBErrors++
						rep.Warnings = append(rep.Warnings, uerr.Error())
						return nil
					}
				}
				it.State = StatePresent
			}
			return nil
		}

		if opts.HashSizeFilter {
			if _, wanted := missingSizes[info.Size()]; !wanted {
				rep.Skipped++
				return nil
			}
		}

		// Unindexed file: identify it once, then either re-attach, recover from the
		// sidecar, or adopt it as a new item.
		contentID, size, herr := hashOne(ctx, abs, info.Size())
		if herr != nil {
			if errors.Is(herr, errScanTruncated) {
				return herr
			}
			rep.Unreadable++
			rep.Warnings = append(rep.Warnings, herr.Error())
			return nil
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
			if !opts.DryRun {
				if uerr := s.store.UpdateItemLocation(ctx, existing.ContentID, rel, size, now); uerr != nil {
					rep.DBErrors++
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

		if !opts.AdoptUnknown {
			rep.Unmatched++
			return nil
		}

		// New physical file: rebuild metadata from the sidecar when possible, else
		// from the directory layout.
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
			DurationMS:     durationMSFromTags(probed.Tags),
		}
		if side != nil {
			rep.Reattached++
		}
		seenRel[rel] = struct{}{}
		byContent[contentID] = &it
		if !opts.DryRun {
			if uerr := s.store.UpsertItem(ctx, it); uerr != nil {
				rep.DBErrors++
				rep.Warnings = append(rep.Warnings, uerr.Error())
				return nil
			}
		}
		return nil
	})
	if walkErr != nil {
		if errors.Is(walkErr, errScanTruncated) {
			return rep, nil
		}
		return rep, walkErr
	}
	if rep.Truncated || rep.Incomplete {
		return rep, nil
	}

	// Any indexed item not observed at its recorded path is missing, not deleted.
	// A truncated pass must not publish this conclusion.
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
		if it.State != StateMissing && !opts.DryRun {
			if uerr := s.store.UpdateItemState(ctx, it.ContentID, StateMissing); uerr != nil {
				rep.DBErrors++
				rep.Warnings = append(rep.Warnings, uerr.Error())
			}
		}
	}
	return rep, nil
}

// withinAnyDir reports whether candidate is equal to or inside one of dirs.
func withinAnyDir(candidate string, dirs []string) bool {
	if strings.TrimSpace(candidate) == "" {
		return false
	}
	cleanCandidate := filepath.Clean(candidate)
	for _, dir := range dirs {
		if strings.TrimSpace(dir) == "" {
			continue
		}
		cleanDir := filepath.Clean(dir)
		if cleanCandidate == cleanDir || isWithin(cleanCandidate, cleanDir) {
			return true
		}
	}
	return false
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
	// Per-file overrides win over the directory defaults so a curated track keeps
	// its album/album artist/year after a database reset and rescan.
	if side != nil {
		if side.Album != "" {
			meta.Album = side.Album
		}
		if side.AlbumArtist != "" {
			meta.AlbumArtist = side.AlbumArtist
		}
		if side.Year > 0 {
			meta.Year = side.Year
		}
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
