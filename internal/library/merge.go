package library

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Duplicate detection and conservative merge (Core M36, decision D4).
//
// Two classes are detected:
//   - byte_duplicate: the same content id exists at more than one path. The database
//     only knows one row (UNIQUE content_id), so the extra copies are unindexed.
//   - encoding_duplicate: the same normalized track metadata with distinct content
//     ids (e.g. FLAC + MP3 of the same song).
//
// Merge order is fixed: select canonical, repoint pins, verify zero refs/pins,
// delete the non-canonical bytes, delete the row, rewrite the sidecars. Nothing is
// deleted while a ref, a pin, an active reader/seed or a ShareMount protects it.

const (
	defaultDuplicateMaxFiles     = 20000
	defaultDuplicateMaxHashBytes = 8 << 30
)

// duplicateGroupID derives a stable, path-free group id.
func duplicateGroupID(kind DuplicateKind, key string) string {
	sum := sha256.Sum256([]byte(string(kind) + "|" + key))
	return "dup_" + hex.EncodeToString(sum[:8])
}

// trackIdentityKey is the normalized key used to detect encoding duplicates.
func trackIdentityKey(it *Item) string {
	norm := func(s string) string {
		return strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(s))), " ")
	}
	albumArtist := norm(it.AlbumArtist)
	if albumArtist == "" {
		albumArtist = norm(it.Artist)
	}
	title := norm(it.Title)
	if title == "" || (albumArtist == "" && norm(it.Album) == "") {
		return ""
	}
	return fmt.Sprintf("%s\x00%s\x00%d\x00%d\x00%s",
		albumArtist, norm(it.Album), it.DiscNo, it.TrackNo, title)
}

// codecRank orders codecs from most to least desirable as a canonical copy.
func codecRank(codec string) int {
	switch strings.ToUpper(strings.TrimSpace(codec)) {
	case "FLAC":
		return 5
	case "ALAC":
		return 4
	case "OPUS":
		return 3
	case "AAC", "M4A":
		return 2
	case "MP3":
		return 1
	}
	return 0
}

// betterCanonical reports whether a beats b for canonical selection.
func betterCanonical(a, b *Item, aPins, bPins int) bool {
	if aPins != bPins {
		return aPins > bPins
	}
	if a.BitDepth != b.BitDepth {
		return a.BitDepth > b.BitDepth
	}
	if a.SampleRateHz != b.SampleRateHz {
		return a.SampleRateHz > b.SampleRateHz
	}
	if a.BitrateKbps != b.BitrateKbps {
		return a.BitrateKbps > b.BitrateKbps
	}
	if ra, rb := codecRank(a.Codec), codecRank(b.Codec); ra != rb {
		return ra > rb
	}
	if a.CreatedAt != b.CreatedAt {
		return a.CreatedAt < b.CreatedAt
	}
	return a.ContentID < b.ContentID
}

// FindDuplicates detects duplicate groups without mutating anything.
func (s *Service) FindDuplicates(ctx context.Context, opts DuplicateOptions) (MergeReport, error) {
	rep := MergeReport{}
	items, err := s.store.ListItems(ctx)
	if err != nil {
		return rep, err
	}
	byContent := make(map[string]*Item, len(items))
	for i := range items {
		byContent[items[i].ContentID] = &items[i]
	}

	groups, err := s.detectEncodingGroups(ctx, items, opts)
	if err != nil {
		return rep, err
	}
	byteGroups, truncated, warnings := s.detectByteDuplicates(ctx, items, byContent, opts)
	groups = append(groups, byteGroups...)
	for _, warning := range warnings {
		addWarning(&rep, warning)
	}
	rep.Truncated = truncated

	// Deterministic ordering by group id.
	sort.Slice(groups, func(i, j int) bool { return groups[i].GroupID < groups[j].GroupID })
	groups = selectGroups(groups, opts)
	rep.GroupsFound = uint32(len(groups))
	if len(groups) > maxCurationIssues {
		rep.Truncated = true
		groups = groups[:maxCurationIssues]
	}
	rep.Groups = groups
	return rep, nil
}

// selectGroups applies the All/GroupIDs filter.
func selectGroups(groups []DuplicateGroup, opts DuplicateOptions) []DuplicateGroup {
	if opts.All || len(opts.GroupIDs) == 0 {
		return groups
	}
	wanted := make(map[string]struct{}, len(opts.GroupIDs))
	for _, id := range opts.GroupIDs {
		wanted[strings.TrimSpace(id)] = struct{}{}
	}
	out := make([]DuplicateGroup, 0, len(wanted))
	for _, g := range groups {
		if _, ok := wanted[g.GroupID]; ok {
			out = append(out, g)
		}
	}
	return out
}

// detectEncodingGroups groups present items by normalized metadata.
func (s *Service) detectEncodingGroups(ctx context.Context, items []Item, _ DuplicateOptions) ([]DuplicateGroup, error) {
	buckets := make(map[string][]*Item)
	keys := make([]string, 0, len(items))
	for i := range items {
		it := &items[i]
		if it.State != StatePresent {
			continue
		}
		key := trackIdentityKey(it)
		if key == "" {
			continue
		}
		if _, ok := buckets[key]; !ok {
			keys = append(keys, key)
		}
		buckets[key] = append(buckets[key], it)
	}
	var groups []DuplicateGroup
	for _, key := range keys {
		members := buckets[key]
		if len(members) < 2 {
			continue
		}
		distinct := make(map[string]struct{}, len(members))
		for _, m := range members {
			distinct[m.ContentID] = struct{}{}
		}
		if len(distinct) < 2 {
			continue
		}
		pinCounts := make(map[string]int, len(members))
		canonical := members[0]
		canonicalPins := 0
		for _, m := range members {
			n, err := s.store.CountActivePins(ctx, m.ContentID, s.now().Unix())
			if err != nil {
				return nil, err
			}
			pinCounts[m.ContentID] = n
			if betterCanonical(m, canonical, n, canonicalPins) {
				canonical = m
				canonicalPins = n
			}
		}
		g := DuplicateGroup{
			GroupID:            duplicateGroupID(DuplicateEncoding, key),
			Kind:               DuplicateEncoding,
			CanonicalContentID: canonical.ContentID,
			Deletable:          true,
		}
		var reclaimable uint64
		for _, m := range members {
			member := DuplicateMember{
				ContentID: m.ContentID,
				RelPath:   m.RelPath,
				Indexed:   true,
				Canonical: m.ContentID == canonical.ContentID,
				Pinned:    pinCounts[m.ContentID] > 0,
				SizeBytes: m.SizeBytes,
				Quality:   qualityLabel(m),
				item:      m,
			}
			if !member.Canonical {
				reclaimable += uint64(max(m.SizeBytes, 0))
			}
			g.Members = append(g.Members, member)
		}
		g.ReclaimableBytes = reclaimable
		// A non-canonical copy protected by a non-pin reference (a storage lease)
		// cannot be merged: repointing a lease would corrupt pool accounting.
		for _, m := range g.Members {
			if m.Canonical {
				continue
			}
			refs, err := s.store.ListRefs(ctx, m.ContentID)
			if err != nil {
				return nil, err
			}
			for _, ref := range refs {
				if !strings.HasPrefix(ref, "pin/") {
					g.Deletable = false
					g.Reason = "in_use_by_" + strings.SplitN(ref, "/", 2)[0]
					break
				}
			}
			if !g.Deletable {
				break
			}
		}
		groups = append(groups, g)
	}
	return groups, nil
}

// qualityLabel renders the probe values used for canonical ordering.
func qualityLabel(it *Item) string {
	parts := make([]string, 0, 4)
	if it.Codec != "" {
		parts = append(parts, it.Codec)
	}
	if it.BitDepth > 0 {
		parts = append(parts, fmt.Sprintf("%dbit", it.BitDepth))
	}
	if it.SampleRateHz > 0 {
		parts = append(parts, fmt.Sprintf("%dHz", it.SampleRateHz))
	}
	if it.BitrateKbps > 0 {
		parts = append(parts, fmt.Sprintf("%dkbps", it.BitrateKbps))
	}
	return strings.Join(parts, " ")
}

// detectByteDuplicates walks the library root looking for extra copies of already
// indexed bytes. It hashes only files whose size matches a present indexed item.
func (s *Service) detectByteDuplicates(ctx context.Context, items []Item, byContent map[string]*Item, opts DuplicateOptions) ([]DuplicateGroup, bool, []string) {
	maxFiles := opts.MaxFiles
	if maxFiles == 0 {
		maxFiles = defaultDuplicateMaxFiles
	}
	maxBytes := opts.MaxHashBytes
	if maxBytes == 0 {
		maxBytes = defaultDuplicateMaxHashBytes
	}
	sizeIndex := make(map[int64][]string, len(items))
	for i := range items {
		if items[i].State != StatePresent || items[i].SizeBytes <= 0 {
			continue
		}
		sizeIndex[items[i].SizeBytes] = append(sizeIndex[items[i].SizeBytes], items[i].ContentID)
	}
	byContentID := make(map[string][]string)
	scanned := uint32(0)
	hashedBytes := uint64(0)
	truncated := false
	warnings := []string{}
	walkErr := filepath.WalkDir(s.root, func(abs string, d os.DirEntry, werr error) error {
		if werr != nil || ctx.Err() != nil {
			return nil
		}
		if abs == s.root {
			return nil
		}
		relOS, rerr := filepath.Rel(s.root, abs)
		if rerr != nil {
			return nil
		}
		rel := filepath.ToSlash(relOS)
		if IsInternalRel(rel) || isConventionArtworkRel(rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		if _, wanted := sizeIndex[info.Size()]; !wanted {
			return nil
		}
		scanned++
		if scanned > maxFiles || hashedBytes+uint64(max(info.Size(), 0)) > maxBytes {
			truncated = true
			return filepath.SkipAll
		}
		contentID, size, herr := IdentityFileContext(ctx, abs)
		if herr != nil {
			return nil
		}
		hashedBytes += uint64(max(size, 0))
		if _, indexed := byContent[contentID]; !indexed {
			return nil
		}
		byContentID[contentID] = append(byContentID[contentID], rel)
		return nil
	})
	if walkErr != nil && !errors.Is(walkErr, context.Canceled) {
		warnings = append(warnings, "walk_failed")
	}
	if truncated {
		warnings = append(warnings, "hash_budget_exhausted")
	}
	var groups []DuplicateGroup
	for contentID, paths := range byContentID {
		item := byContent[contentID]
		if item == nil || len(paths) == 0 {
			continue
		}
		extras := make([]DuplicateMember, 0, len(paths))
		var reclaimable uint64
		canonicalSeen := false
		for _, rel := range paths {
			if rel == item.RelPath {
				canonicalSeen = true
				continue
			}
			extras = append(extras, DuplicateMember{ContentID: contentID, RelPath: rel, Indexed: false, SizeBytes: item.SizeBytes})
			reclaimable += uint64(max(item.SizeBytes, 0))
		}
		if len(extras) == 0 || !canonicalSeen {
			// Without the indexed copy on disk there is nothing safe to keep: never
			// delete the only remaining copy.
			continue
		}
		members := []DuplicateMember{{
			ContentID: contentID, RelPath: item.RelPath, Indexed: true, Canonical: true,
			SizeBytes: item.SizeBytes, Quality: qualityLabel(item), item: item,
		}}
		members = append(members, extras...)
		groups = append(groups, DuplicateGroup{
			GroupID:            duplicateGroupID(DuplicateByte, contentID),
			Kind:               DuplicateByte,
			Members:            members,
			CanonicalContentID: contentID,
			Deletable:          true,
			ReclaimableBytes:   reclaimable,
		})
	}
	return groups, truncated, warnings
}

// MergeDuplicates applies the selected merge groups. Apply=false is FindDuplicates.
func (s *Service) MergeDuplicates(ctx context.Context, opts MergeOptions) (MergeReport, error) {
	if !opts.Apply {
		return s.FindDuplicates(ctx, opts.DuplicateOptions)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	plan, err := s.FindDuplicates(ctx, opts.DuplicateOptions)
	if err != nil {
		return plan, err
	}
	if _, err := s.shareMounts(ctx); err != nil {
		return plan, err
	}
	for i := range plan.Groups {
		g := &plan.Groups[i]
		if !g.Deletable {
			plan.Skipped++
			continue
		}
		if opts.CanonicalContentID != "" {
			if !groupHasMember(g, opts.CanonicalContentID) {
				g.Deletable = false
				g.Reason = "canonical_not_in_group"
				plan.Skipped++
				continue
			}
			g.CanonicalContentID = opts.CanonicalContentID
			for j := range g.Members {
				g.Members[j].Canonical = g.Members[j].ContentID == opts.CanonicalContentID
			}
		}
		var reclaimed uint64
		var failed bool
		for j := range g.Members {
			m := &g.Members[j]
			if m.Canonical {
				continue
			}
			switch g.Kind {
			case DuplicateByte:
				n, derr := s.deleteDuplicateCopy(ctx, m.RelPath)
				if derr != nil {
					addWarning(&plan, "delete_failed")
					failed = true
					continue
				}
				reclaimed += n
				m.Deleted = true
			case DuplicateEncoding:
				if m.item == nil {
					failed = true
					continue
				}
				n, derr := s.mergeEncodingMember(ctx, g.CanonicalContentID, m.item)
				if derr != nil {
					switch {
					case errors.Is(derr, ErrShareMountWrite), errors.Is(derr, ErrShareMountsUnavailable):
						g.Deletable = false
						g.Reason = reasonFor(derr)
					case errors.Is(derr, ErrContentInUse), errors.Is(derr, ErrInvalidKey):
						g.Deletable = false
						g.Reason = "content_in_use"
					default:
						addWarning(&plan, "merge_failed")
					}
					failed = true
					continue
				}
				reclaimed += n
				m.Deleted = true
			}
		}
		if failed {
			plan.Skipped++
			continue
		}
		plan.Merged++
		plan.BytesReclaimed += reclaimed
	}
	return plan, nil
}

func reasonFor(err error) string {
	switch {
	case errors.Is(err, ErrShareMountsUnavailable):
		return "share_mounts_unavailable"
	case errors.Is(err, ErrShareMountWrite):
		return "share_mount_write_denied"
	case errors.Is(err, ErrContentInUse):
		return "content_in_use"
	}
	return "refused"
}

func groupHasMember(g *DuplicateGroup, contentID string) bool {
	for _, m := range g.Members {
		if m.ContentID == contentID {
			return true
		}
	}
	return false
}

// mergeEncodingMember repoints every pin of old to canonical, verifies that no ref or
// pin remains, then deletes the old bytes and row. It returns the reclaimed bytes.
func (s *Service) mergeEncodingMember(ctx context.Context, canonicalContentID string, old *Item) (uint64, error) {
	abs, err := s.AbsPath(old)
	if err != nil {
		return 0, err
	}
	if _, werr := s.requireWritablePath(ctx, abs); werr != nil {
		return 0, werr
	}
	refs, err := s.store.ListRefs(ctx, old.ContentID)
	if err != nil {
		return 0, err
	}
	for _, ref := range refs {
		if !strings.HasPrefix(ref, "pin/") {
			return 0, fmt.Errorf("%w: %s", ErrInvalidKey, ref)
		}
	}
	pins, err := s.store.ListPinsByContent(ctx, old.ContentID)
	if err != nil {
		return 0, err
	}
	now := s.now().Unix()
	for _, p := range pins {
		moved := p
		moved.ContentID = canonicalContentID
		if err := s.store.UpsertPin(ctx, moved); err != nil {
			return 0, err
		}
		if err := s.store.AddRef(ctx, canonicalContentID, "pin", p.PinID, now); err != nil {
			return 0, err
		}
		if err := s.store.RemoveRef(ctx, old.ContentID, "pin", p.PinID); err != nil {
			return 0, err
		}
	}
	remainingRefs, err := s.store.CountRefs(ctx, old.ContentID)
	if err != nil {
		return 0, err
	}
	remainingPins, err := s.store.CountActivePins(ctx, old.ContentID, now)
	if err != nil {
		return 0, err
	}
	if remainingRefs > 0 || remainingPins > 0 {
		return 0, fmt.Errorf("%w: content is still referenced", ErrInvalidKey)
	}
	info, statErr := os.Stat(abs)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return 0, statErr
	}
	var removed uint64
	if statErr == nil {
		removed = uint64(max(info.Size(), 0))
		if rerr := os.Remove(abs); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			return 0, fmt.Errorf("library merge: delete %s: %w", filepath.Base(abs), rerr)
		}
	}
	if err := s.store.DeleteItem(ctx, old.ContentID); err != nil {
		return removed, err
	}
	if err := s.removeAlbumSidecarFile(old.RelPath); err != nil {
		s.logger.Warn("library: merge sidecar cleanup failed",
			"content_id", old.ContentID, "err", err)
	}
	return removed, nil
}

// deleteDuplicateCopy removes one unindexed redundant copy. It never deletes the
// indexed canonical path, a ShareMount target or an active file.
func (s *Service) deleteDuplicateCopy(ctx context.Context, relPath string) (uint64, error) {
	abs, err := SecureFilePath(s.root, relPath)
	if err != nil {
		return 0, err
	}
	if _, werr := s.requireWritablePath(ctx, abs); werr != nil {
		return 0, werr
	}
	info, statErr := os.Stat(abs)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return 0, nil
		}
		return 0, statErr
	}
	var removed uint64
	if info.Mode().IsRegular() {
		removed = uint64(max(info.Size(), 0))
	}
	if rerr := os.Remove(abs); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
		return 0, fmt.Errorf("library merge: delete %s: %w", filepath.Base(abs), rerr)
	}
	pruneEmptyParents(filepath.Dir(abs), s.root)
	return removed, nil
}
