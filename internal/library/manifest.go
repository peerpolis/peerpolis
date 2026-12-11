package library

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"strings"
)

// Portable library manifest (Core M36, decisions D6/D8).
//
// The manifest is a versioned JSON document assembled by the CLI from bounded export
// pages. It contains content ids, BEP 52 pieces roots, POSIX library-relative paths,
// sizes, curated tags, pin kinds/scopes and provenance — never media bytes, absolute
// paths, keys or device identities. media_included is always false in v1: this is an
// index, not a media backup.
const (
	// ManifestKind is the document discriminator.
	ManifestKind = "peerpolis.library.manifest"
	// ManifestVersion is the only accepted v1 manifest version.
	ManifestVersion = 1

	defaultManifestPageLimit = 500
	maxManifestPageLimit     = 2000
)

// ManifestTrackFromItem projects one library row into the portable format.
func ManifestTrackFromItem(it Item) ManifestTrack {
	return ManifestTrack{
		ContentID:      it.ContentID,
		PiecesRoot:     append([]byte(nil), it.PiecesRoot...),
		RelPath:        it.RelPath,
		SizeBytes:      it.SizeBytes,
		MIMEType:       it.MIMEType,
		Artist:         it.Artist,
		AlbumArtist:    it.AlbumArtist,
		Album:          it.Album,
		Title:          it.Title,
		TrackNo:        it.TrackNo,
		DiscNo:         it.DiscNo,
		Year:           it.Year,
		Codec:          it.Codec,
		BitrateKbps:    it.BitrateKbps,
		SampleRateHz:   it.SampleRateHz,
		BitDepth:       it.BitDepth,
		Channels:       it.Channels,
		DurationMS:     it.DurationMS,
		Origin:         string(it.Origin),
		OriginRef:      it.OriginRef,
		State:          string(it.State),
		CreatedAt:      it.CreatedAt,
		LastVerifiedAt: it.LastVerifiedAt,
	}
}

// ManifestPinFromPin projects one retention pin into the portable format.
func ManifestPinFromPin(p Pin) ManifestPin {
	return ManifestPin{
		PinID:     p.PinID,
		ContentID: p.ContentID,
		PinKind:   string(p.PinKind),
		ScopeType: p.ScopeType,
		ScopeID:   p.ScopeID,
		ExpiresAt: p.ExpiresAt,
		CreatedAt: p.CreatedAt,
	}
}

// ExportManifestPage returns one bounded, deterministic page.
func (s *Service) ExportManifestPage(ctx context.Context, section ManifestSection, offset, limit uint32) (ManifestPage, error) {
	page := ManifestPage{Section: section, Offset: offset, GeneratedAt: s.now().Unix()}
	if limit == 0 {
		limit = defaultManifestPageLimit
	}
	if limit > maxManifestPageLimit {
		limit = maxManifestPageLimit
	}
	switch section {
	case ManifestPins:
		pins, err := s.store.ListPinsOrdered(ctx)
		if err != nil {
			return page, err
		}
		page.Total = uint32(len(pins))
		page.Fingerprint = manifestFingerprint(0, int64(len(pins)), 0, lastPinAt(pins))
		if int(offset) >= len(pins) {
			page.Offset = page.Total
			page.NextOffset = page.Total
			return page, nil
		}
		end := int(offset) + int(limit)
		if end > len(pins) {
			end = len(pins)
		}
		for _, p := range pins[offset:end] {
			page.Pins = append(page.Pins, ManifestPinFromPin(p))
		}
		page.NextOffset = uint32(end)
	case ManifestTracks, "":
		page.Section = ManifestTracks
		items, err := s.store.ListItemsForManifest(ctx)
		if err != nil {
			return page, err
		}
		page.Total = uint32(len(items))
		var newest int64
		for i := range items {
			if items[i].LastVerifiedAt > newest {
				newest = items[i].LastVerifiedAt
			}
		}
		page.Fingerprint = manifestFingerprint(int64(len(items)), 0, newest, 0)
		if int(offset) >= len(items) {
			page.Offset = page.Total
			page.NextOffset = page.Total
			return page, nil
		}
		end := int(offset) + int(limit)
		if end > len(items) {
			end = len(items)
		}
		for i := offset; i < uint32(end); i++ {
			page.Tracks = append(page.Tracks, ManifestTrackFromItem(items[i]))
		}
		page.NextOffset = uint32(end)
	default:
		return page, fmt.Errorf("%w: unknown manifest section %q", ErrManifestInvalid, section)
	}
	return page, nil
}

func lastPinAt(pins []Pin) int64 {
	var newest int64
	for _, p := range pins {
		if p.CreatedAt > newest {
			newest = p.CreatedAt
		}
	}
	return newest
}

// manifestFingerprint is a metadata-only change detector (never persisted).
func manifestFingerprint(tracks int64, pins int64, newestVerified int64, newestPin int64) string {
	raw := fmt.Sprintf("%d|%d|%d|%d", tracks, pins, newestVerified, newestPin)
	sum := sha256.Sum256([]byte("peerpolis-manifest|" + raw))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ValidateManifestTracks validates an import page before any write.
func ValidateManifestTracks(tracks []ManifestTrack) error {
	seen := make(map[string]ManifestTrack, len(tracks))
	for i := range tracks {
		tr := &tracks[i]
		if err := ValidateContentID(tr.ContentID); err != nil {
			return fmt.Errorf("%w: %v", ErrManifestInvalid, err)
		}
		if err := ValidatePiecesRoot(tr.PiecesRoot); err != nil {
			return fmt.Errorf("%w: %v", ErrManifestInvalid, err)
		}
		if err := validateManifestRelPath(tr.RelPath); err != nil {
			return err
		}
		if tr.SizeBytes < 0 {
			return fmt.Errorf("%w: negative size for %s", ErrManifestInvalid, tr.ContentID)
		}
		if tr.TrackNo < 0 || tr.TrackNo > 999 {
			return fmt.Errorf("%w: invalid track_no for %s", ErrManifestInvalid, tr.ContentID)
		}
		if tr.DiscNo < 0 || tr.DiscNo > 999 {
			return fmt.Errorf("%w: invalid disc_no for %s", ErrManifestInvalid, tr.ContentID)
		}
		if tr.Year < 0 || tr.Year > 9999 {
			return fmt.Errorf("%w: invalid year for %s", ErrManifestInvalid, tr.ContentID)
		}
		if prev, ok := seen[tr.ContentID]; ok {
			if prev.RelPath != tr.RelPath || prev.Title != tr.Title || prev.Album != tr.Album {
				return fmt.Errorf("%w: duplicate content id %s with conflicting metadata", ErrManifestInvalid, tr.ContentID)
			}
			return fmt.Errorf("%w: duplicate content id %s", ErrManifestInvalid, tr.ContentID)
		}
		seen[tr.ContentID] = *tr
	}
	return nil
}

// ValidateManifestPins validates pin entries before any write.
func ValidateManifestPins(pins []ManifestPin) error {
	seen := make(map[string]struct{}, len(pins))
	for i := range pins {
		p := &pins[i]
		if strings.TrimSpace(p.PinID) == "" || len(p.PinID) > 128 {
			return fmt.Errorf("%w: invalid pin id", ErrManifestInvalid)
		}
		if err := ValidateContentID(p.ContentID); err != nil {
			return fmt.Errorf("%w: %v", ErrManifestInvalid, err)
		}
		if !PinKind(p.PinKind).Valid() {
			return fmt.Errorf("%w: invalid pin kind %q", ErrManifestInvalid, p.PinKind)
		}
		if len(p.ScopeType) > 200 || len(p.ScopeID) > 200 {
			return fmt.Errorf("%w: pin scope is too long", ErrManifestInvalid)
		}
		if _, ok := seen[p.PinID]; ok {
			return fmt.Errorf("%w: duplicate pin id %s", ErrManifestInvalid, p.PinID)
		}
		seen[p.PinID] = struct{}{}
	}
	return nil
}

// validateManifestRelPath enforces a POSIX, library-relative, non-escaping path.
func validateManifestRelPath(rel string) error {
	if rel == "" || len(rel) > 4096 {
		return fmt.Errorf("%w: empty or oversized rel_path", ErrManifestInvalid)
	}
	if strings.HasPrefix(rel, "/") || strings.Contains(rel, "\\") || strings.ContainsRune(rel, 0) {
		return fmt.Errorf("%w: rel_path must be a POSIX relative path", ErrManifestInvalid)
	}
	for _, r := range rel {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: rel_path contains control characters", ErrManifestInvalid)
		}
	}
	if path.Clean(rel) != rel {
		return fmt.Errorf("%w: rel_path is not normalized", ErrManifestInvalid)
	}
	parts := strings.Split(rel, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("%w: rel_path contains an invalid component", ErrManifestInvalid)
		}
		if len(part) > MaxComponentBytes {
			return fmt.Errorf("%w: rel_path component exceeds %d bytes", ErrManifestInvalid, MaxComponentBytes)
		}
	}
	switch strings.ToLower(path.Base(rel)) {
	case AlbumSidecarName, storageMarkerBaseName():
		return fmt.Errorf("%w: rel_path points at an internal file", ErrManifestInvalid)
	}
	return nil
}

// storageMarkerBaseName avoids importing internal/storage just for one constant.
func storageMarkerBaseName() string { return ".peerpolis-storage" }
