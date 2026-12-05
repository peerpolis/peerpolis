package library

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Consolidate converts copy-mode pool leases into reference leases that seed the
// library file in place. Files that are not yet in the library are imported first
// (album layout when catalog tags exist, torrent tree otherwise). Duplicate pool
// copies are deleted only when they live inside the configured pool root, no other
// lease points at them, and no active swarm/reader uses them. Share mounts are never
// touched by construction.
func (s *Service) Consolidate(ctx context.Context, dryRun bool) (ConsolidateReport, error) {
	var rep ConsolidateReport
	leases, err := s.store.ListCopyLeases(ctx)
	if err != nil {
		return rep, err
	}
	type hashed struct {
		contentID string
		size      int64
	}
	cache := map[string]hashed{}
	for _, lease := range leases {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		rep.Scanned++
		abs := filepath.Clean(lease.LocalDiskPath)
		st, serr := os.Stat(abs)
		if serr != nil || !st.Mode().IsRegular() {
			rep.Skipped++
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("lease %s: %s is not a regular file", lease.LeaseID, abs))
			continue
		}
		h, ok := cache[abs]
		if !ok {
			contentID, size, herr := IdentityFile(abs)
			if herr != nil {
				rep.Skipped++
				rep.Warnings = append(rep.Warnings, herr.Error())
				continue
			}
			h = hashed{contentID: contentID, size: size}
			cache[abs] = h
		}

		it, ierr := s.store.GetItemByContentID(ctx, h.contentID)
		if errors.Is(ierr, ErrItemNotFound) && len(lease.PiecesRoot) > 0 {
			it, ierr = s.store.GetItemByPiecesRoot(ctx, lease.PiecesRoot)
		}
		if ierr != nil && !errors.Is(ierr, ErrItemNotFound) {
			return rep, ierr
		}
		if it == nil {
			if dryRun {
				rep.Imported++
				continue
			}
			imported, perr := s.importPoolFile(ctx, lease, h.contentID, h.size)
			if perr != nil {
				rep.Skipped++
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("lease %s: %v", lease.LeaseID, perr))
				continue
			}
			it = imported
			rep.Imported++
		}
		libAbs, aerr := s.AbsPath(it)
		if aerr != nil {
			rep.Skipped++
			rep.Warnings = append(rep.Warnings, aerr.Error())
			continue
		}
		if !dryRun {
			if uerr := s.store.UpdateLeaseReference(ctx, lease.LeaseID, it.ContentID, libAbs, it.SizeBytes); uerr != nil {
				return rep, uerr
			}
			if herr := s.store.AddRef(ctx, it.ContentID, "lease", lease.LeaseID, time.Now().UTC().Unix()); herr != nil {
				return rep, herr
			}
		}
		rep.Converted++

		if dryRun || !s.canDeleteDuplicateCopy(ctx, abs, libAbs) {
			continue
		}
		if rerr := os.Remove(abs); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			rep.Skipped++
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("lease %s: delete duplicate: %v", lease.LeaseID, rerr))
			continue
		}
		rep.Deleted++
	}
	return rep, nil
}

// canDeleteDuplicateCopy applies the pool/active-reader/remaining-lease guards.
func (s *Service) canDeleteDuplicateCopy(ctx context.Context, copyPath, libraryPath string) bool {
	if copyPath == libraryPath {
		return false
	}
	if s.opts.PoolDir == "" || !isWithin(copyPath, filepath.Clean(s.opts.PoolDir)) {
		return false
	}
	if isWithin(copyPath, s.root) {
		return false
	}
	if s.opts.ActivePath != nil && s.opts.ActivePath(copyPath) {
		return false
	}
	n, err := s.store.CountLeasesForPath(ctx, copyPath)
	if err != nil || n > 0 {
		return false
	}
	return true
}

// importPoolFile copies one pool file into the library and indexes it.
func (s *Service) importPoolFile(ctx context.Context, lease LeaseRecord, contentID string, size int64) (*Item, error) {
	if existing, err := s.store.GetItemByContentID(ctx, contentID); err == nil {
		return existing, nil
	}
	staged, err := s.StageReserve(ctx, StageHint{Name: filepath.Base(lease.LocalDiskPath), SizeBytes: size})
	if err != nil {
		return nil, err
	}
	stagedPath := filepath.Join(staged.Dir, filepath.Base(lease.LocalDiskPath))
	if cerr := copyFileExact(lease.LocalDiskPath, stagedPath); cerr != nil {
		cleanupDir(staged.Dir)
		return nil, cerr
	}
	meta, src := s.metadataForPoolFile(ctx, lease)
	it, perr := s.Promote(ctx, staged.TransferID, meta, src)
	if perr != nil {
		cleanupDir(staged.Dir)
		return nil, perr
	}
	return it, nil
}

// metadataForPoolFile builds naming metadata from catalog tags when available.
func (s *Service) metadataForPoolFile(ctx context.Context, lease LeaseRecord) (TrackMeta, Source) {
	torrentName := filepath.Base(filepath.Dir(lease.LocalDiskPath))
	relPath := filepath.Base(lease.LocalDiskPath)
	meta := TrackMeta{MIME: mimeForExtension(filepath.Ext(relPath))}
	if cm, err := s.store.LookupCatalogMeta(ctx, lease.PiecesRoot); err == nil && cm != nil {
		if strings.TrimSpace(cm.RelativePath) != "" {
			relPath = cm.RelativePath
			parts := strings.Split(filepath.ToSlash(filepath.Dir(cm.RelativePath)), "/")
			if parts[len(parts)-1] != "." && parts[len(parts)-1] != "" {
				torrentName = parts[len(parts)-1]
			}
		}
		if cm.MIMEType != "" {
			meta.MIME = cm.MIMEType
		}
		meta = metaFromTags(cm.Tags, relPath, meta)
	}
	return meta, Source{
		Kind:        OriginTorrent,
		TorrentName: torrentName,
		RelPath:     relPath,
		PiecesRoot:  append([]byte(nil), lease.PiecesRoot...),
		GroupID:     lease.GroupID,
	}
}

// metaFromTags maps catalog tag keys onto TrackMeta.
func metaFromTags(tags map[string]string, relPath string, base TrackMeta) TrackMeta {
	if len(tags) == 0 {
		return base
	}
	pick := func(keys ...string) string {
		for _, k := range keys {
			if v := strings.TrimSpace(tags[k]); v != "" {
				return v
			}
		}
		return ""
	}
	base.Artist = pick("artist", "ARTIST", "Album Artist", "albumartist")
	base.AlbumArtist = pick("album_artist", "albumartist", "ALBUMARTIST", "Album Artist")
	base.Album = pick("album", "ALBUM")
	base.Title = pick("title", "TITLE")
	base.TrackNo = intTag(tags, "track", "tracknumber", "TRACKNUMBER", "track_no")
	base.DiscNo = intTag(tags, "disc", "discnumber", "DISCNUMBER", "disc_no")
	base.Year = intTag(tags, "year", "date", "DATE", "YEAR")
	if base.Title == "" {
		base.Title = fileStem(relPath)
	}
	return base
}

// intTag parses the first integer found in one of keys ("3/12" -> 3).
func intTag(tags map[string]string, keys ...string) int {
	for _, k := range keys {
		raw := strings.TrimSpace(tags[k])
		if raw == "" {
			continue
		}
		if i := strings.IndexAny(raw, "/-"); i > 0 {
			raw = raw[:i]
		}
		if n, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil {
			return n
		}
	}
	return 0
}

// VerifyRefs reports reference-count drift and optionally repairs it.
func (s *Service) VerifyRefs(ctx context.Context, repair bool) (RefReport, error) {
	var rep RefReport
	now := s.now().Unix()
	pins, _, err := s.store.ListPins(ctx, "", "", 100000)
	if err != nil {
		return rep, err
	}
	pinRefs := make(map[string]struct{}, len(pins))
	for _, p := range pins {
		rep.Checked++
		pinRefs[p.ContentID+"|"+p.PinID] = struct{}{}
		refs, rerr := s.store.ListRefs(ctx, p.ContentID)
		if rerr != nil {
			return rep, rerr
		}
		found := false
		for _, ref := range refs {
			if ref == "pin/"+p.PinID {
				found = true
				break
			}
		}
		if found {
			continue
		}
		rep.Drift++
		rep.Details = append(rep.Details, fmt.Sprintf("pin %s (%s) has no ref", p.PinID, p.ContentID))
		if repair {
			if aerr := s.store.AddRef(ctx, p.ContentID, "pin", p.PinID, now); aerr != nil {
				return rep, aerr
			}
			rep.Repaired++
		}
	}
	// Reference leases must carry a symmetric library ref so retention and stats agree.
	leases, err := s.store.ListReferenceLeases(ctx)
	if err != nil {
		return rep, err
	}
	leaseRefs := make(map[string]struct{}, len(leases))
	for _, l := range leases {
		rep.Checked++
		leaseRefs[l.ContentID+"|"+l.LeaseID] = struct{}{}
		refs, rerr := s.store.ListRefs(ctx, l.ContentID)
		if rerr != nil {
			return rep, rerr
		}
		found := false
		for _, ref := range refs {
			if ref == "lease/"+l.LeaseID {
				found = true
				break
			}
		}
		if found {
			continue
		}
		rep.Drift++
		rep.Details = append(rep.Details, fmt.Sprintf("reference lease %s (%s) has no library ref", l.LeaseID, l.ContentID))
		if repair && l.ContentID != "" {
			if aerr := s.store.AddRef(ctx, l.ContentID, "lease", l.LeaseID, now); aerr != nil {
				return rep, aerr
			}
			rep.Repaired++
		}
	}
	contents, err := s.store.ListRefContents(ctx)
	if err != nil {
		return rep, err
	}
	for _, contentID := range contents {
		refs, rerr := s.store.ListRefs(ctx, contentID)
		if rerr != nil {
			return rep, rerr
		}
		for _, ref := range refs {
			rep.Checked++
			switch {
			case strings.HasPrefix(ref, "pin/"):
				pinID := strings.TrimPrefix(ref, "pin/")
				if _, ok := pinRefs[contentID+"|"+pinID]; ok {
					continue
				}
				rep.Drift++
				rep.Details = append(rep.Details, fmt.Sprintf("ref pin/%s has no pin row", pinID))
				if repair {
					if rerr := s.store.RemoveRef(ctx, contentID, "pin", pinID); rerr != nil {
						return rep, rerr
					}
					rep.Repaired++
				}
			case strings.HasPrefix(ref, "lease/"):
				leaseID := strings.TrimPrefix(ref, "lease/")
				if _, ok := leaseRefs[contentID+"|"+leaseID]; ok {
					continue
				}
				rep.Drift++
				rep.Details = append(rep.Details, fmt.Sprintf("ref lease/%s has no reference lease row", leaseID))
				if repair {
					if rerr := s.store.RemoveRef(ctx, contentID, "lease", leaseID); rerr != nil {
						return rep, rerr
					}
					rep.Repaired++
				}
			}
		}
	}
	return rep, nil
}
