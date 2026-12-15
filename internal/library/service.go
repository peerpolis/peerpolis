package library

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/indexer"
)

// Service is the daemon-owned unified content library.
type Service struct {
	root   string
	store  *Store
	opts   Options
	logger *slog.Logger
	// writeMu serializes curation writers (metadata edit, artwork, merge, import)
	// inside one daemon. Scans stay lock-free; they only touch size/state.
	writeMu sync.Mutex
	// stageMu guards expected staged sizes recorded by StageReserve for the
	// duration of a transfer (Core M43).
	stageMu       sync.Mutex
	stageExpected map[string]int64
	// seedActivityMu guards the runtime-only reciprocal seeding activity hook
	// installed by the data plane (Core M44).
	seedActivityMu sync.RWMutex
	seedActivity   func(infoHash string) bool
}

// New validates and claims the library root and returns a ready service.
func New(root string, store *Store, opts Options) (*Service, error) {
	if store == nil {
		return nil, errors.New("library: store is required")
	}
	clean, err := ValidateRoot(root, opts.ProtectedPaths)
	if err != nil {
		return nil, err
	}
	if opts.StoreUUID == "" {
		return nil, errors.New("library: store uuid is required")
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.StagingTTL <= 0 {
		opts.StagingTTL = 24 * time.Hour
	}
	if err := EnsureRoot(clean, opts.StoreUUID, opts.UserID); err != nil {
		return nil, err
	}
	return &Service{root: clean, store: store, opts: opts, logger: opts.Logger}, nil
}

// Root returns the absolute library root.
func (s *Service) Root() string { return s.root }

// Store exposes the index for maintenance commands.
func (s *Service) Store() *Store { return s.store }

// MarkerState reports the root ownership marker state.
func (s *Service) MarkerState() string { return MarkerState(s.root, s.opts.StoreUUID) }

// now returns the configured clock in UTC.
func (s *Service) now() time.Time { return s.opts.Clock().UTC() }

// AbsPath resolves an indexed item to its absolute path.
func (s *Service) AbsPath(it *Item) (string, error) {
	if it == nil {
		return "", ErrItemNotFound
	}
	return JoinRoot(s.root, it.RelPath)
}

// Resolve returns the indexed item for key and whether its file is currently present.
// Resolve order is pieces_root, then content_id. A DB hit whose file disappeared is
// returned with state=missing and ok=false so callers can surface recovery actions.
func (s *Service) Resolve(ctx context.Context, key Key) (*Item, string, bool, error) {
	if key.ContentID == "" && len(key.PiecesRoot) == 0 {
		return nil, "", false, ErrInvalidKey
	}
	if key.ContentID != "" {
		if err := ValidateContentID(key.ContentID); err != nil {
			return nil, "", false, err
		}
	}
	if err := ValidatePiecesRoot(key.PiecesRoot); err != nil {
		return nil, "", false, err
	}

	var (
		it  *Item
		err error
	)
	if len(key.PiecesRoot) > 0 {
		it, err = s.store.GetItemByPiecesRoot(ctx, key.PiecesRoot)
		if err != nil && !errors.Is(err, ErrItemNotFound) {
			return nil, "", false, err
		}
	}
	if it == nil && key.ContentID != "" {
		it, err = s.store.GetItemByContentID(ctx, key.ContentID)
		if err != nil && !errors.Is(err, ErrItemNotFound) {
			return nil, "", false, err
		}
	}
	if it == nil {
		return nil, "", false, nil
	}
	if err := s.attachRuntime(ctx, it); err != nil {
		return nil, "", false, err
	}

	abs, err := JoinRoot(s.root, it.RelPath)
	if err != nil {
		return it, "", false, err
	}
	st, statErr := os.Stat(abs)
	present := statErr == nil && st.Mode().IsRegular()
	if !present {
		if it.State != StateMissing {
			if uerr := s.store.UpdateItemStateAt(ctx, it.ContentID, it.RelPath, StateMissing); uerr != nil {
				s.logger.Warn("library: mark missing failed", "content_id", it.ContentID, "err", uerr)
			}
			it.State = StateMissing
		}
		return it, abs, false, nil
	}
	if it.State != StatePresent {
		if uerr := s.store.UpdateItemStateAt(ctx, it.ContentID, it.RelPath, StatePresent); uerr != nil {
			s.logger.Warn("library: mark present failed", "content_id", it.ContentID, "err", uerr)
		}
		it.State = StatePresent
	}
	return it, abs, true, nil
}

// ResolveByPiecesRoot implements the data-plane seam.
func (s *Service) ResolveByPiecesRoot(ctx context.Context, piecesRoot []byte) (string, string, bool, error) {
	it, abs, ok, err := s.Resolve(ctx, Key{PiecesRoot: piecesRoot})
	if err != nil || it == nil {
		return "", "", false, err
	}
	if !ok {
		return "", it.ContentID, false, nil
	}
	return abs, it.ContentID, true, nil
}

// Pin retains already-present content. Missing content is reported as not-ok so the
// RPC layer can acquire it through the data plane and retry.
func (s *Service) Pin(ctx context.Context, pins []PinRequest) ([]PinResult, error) {
	now := s.now().Unix()
	out := make([]PinResult, 0, len(pins))
	for _, req := range pins {
		kind := req.PinKind
		if kind == "" {
			kind = PinDeliberate
		}
		res := PinResult{}
		if !kind.Valid() {
			res.Error = fmt.Sprintf("invalid pin kind %q", req.PinKind)
			out = append(out, res)
			continue
		}
		it, abs, ok, err := s.Resolve(ctx, req.Key)
		if err != nil {
			return nil, err
		}
		if it == nil {
			res.Error = "content not present in library"
			out = append(out, res)
			continue
		}
		res.Item = it
		res.AbsPath = abs
		if !ok {
			res.Error = "content is marked missing"
			out = append(out, res)
			continue
		}
		pinID := derivePinID(it.ContentID, kind, req.ScopeType, req.ScopeID)
		p := Pin{
			PinID:     pinID,
			ContentID: it.ContentID,
			PinKind:   kind,
			ScopeType: req.ScopeType,
			ScopeID:   req.ScopeID,
			ExpiresAt: req.ExpiresAt,
			CreatedAt: now,
		}
		if err := s.store.UpsertPin(ctx, p); err != nil {
			return nil, err
		}
		if err := s.store.AddRef(ctx, it.ContentID, "pin", pinID, now); err != nil {
			return nil, err
		}
		res.OK = true
		res.PinID = pinID
		res.Action = "existing"
		out = append(out, res)
	}
	return out, nil
}

// Unpin removes pins by id, removing their reference rows in the same pass.
func (s *Service) Unpin(ctx context.Context, pinIDs []string) (int, error) {
	removed := 0
	for _, id := range pinIDs {
		p, err := s.store.GetPin(ctx, id)
		if errors.Is(err, ErrItemNotFound) {
			continue
		}
		if err != nil {
			return removed, err
		}
		if err := s.store.DeletePin(ctx, id); err != nil {
			return removed, err
		}
		if err := s.store.RemoveRef(ctx, p.ContentID, "pin", id); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// UnpinByContent removes every pin for the supplied content ids.
func (s *Service) UnpinByContent(ctx context.Context, contentIDs []string) (int, error) {
	removed := 0
	for _, contentID := range contentIDs {
		if err := ValidateContentID(contentID); err != nil {
			return removed, err
		}
		pins, err := s.store.ListPinsByContent(ctx, contentID)
		if err != nil {
			return removed, err
		}
		for i := range pins {
			if err := s.store.DeletePin(ctx, pins[i].PinID); err != nil {
				return removed, err
			}
			if err := s.store.RemoveRef(ctx, contentID, "pin", pins[i].PinID); err != nil {
				return removed, err
			}
			removed++
		}
	}
	return removed, nil
}

// ListPins returns a page of pins joined with their items.
func (s *Service) ListPins(ctx context.Context, kind PinKind, cursor string, limit int) ([]Pin, string, error) {
	pins, next, err := s.store.ListPins(ctx, kind, cursor, limit)
	if err != nil {
		return nil, "", err
	}
	for i := range pins {
		it, ierr := s.store.GetItemByContentID(ctx, pins[i].ContentID)
		if ierr == nil {
			if aerr := s.attachRuntime(ctx, it); aerr != nil {
				return nil, "", aerr
			}
			pins[i].Item = it
		} else if !errors.Is(ierr, ErrItemNotFound) {
			return nil, "", ierr
		}
	}
	return pins, next, nil
}

// StageReserve returns a staging directory under the library root.
func (s *Service) StageReserve(_ context.Context, hint StageHint) (Stage, error) {
	id := sanitizeTransferID(hint.TransferID)
	if id == "" {
		var err error
		id, err = newTransferID()
		if err != nil {
			return Stage{}, fmt.Errorf("library stage: generate transfer id: %w", err)
		}
	}
	dir := filepath.Join(s.root, StagingDirName, id)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return Stage{}, fmt.Errorf("library stage: create %q: %w", dir, err)
	}
	s.stageMu.Lock()
	if hint.SizeBytes > 0 {
		if s.stageExpected == nil {
			s.stageExpected = make(map[string]int64)
		}
		s.stageExpected[id] = hint.SizeBytes
	} else if s.stageExpected != nil {
		delete(s.stageExpected, id)
	}
	s.stageMu.Unlock()
	return Stage{TransferID: id, Dir: dir, CreatedAt: s.now().Unix()}, nil
}

func (s *Service) expectedStageSize(transferID string) int64 {
	s.stageMu.Lock()
	defer s.stageMu.Unlock()
	if s.stageExpected == nil {
		return 0
	}
	return s.stageExpected[transferID]
}

func (s *Service) clearStageHint(transferID string) {
	s.stageMu.Lock()
	if s.stageExpected != nil {
		delete(s.stageExpected, transferID)
	}
	s.stageMu.Unlock()
}

// Promote verifies a staged file, dedupes by content identity, and atomically renames
// it to its canonical library path.
func (s *Service) Promote(ctx context.Context, transferID string, meta TrackMeta, src Source) (*Item, error) {
	defer s.clearStageHint(transferID)
	stage, err := s.stageDir(transferID)
	if err != nil {
		return nil, err
	}
	stagedPath, err := findStagedFile(stage, src.RelPath)
	if err != nil {
		return nil, err
	}
	computeMerkle := len(src.PiecesRoot) == sha256.Size
	contentID, size, piecesRoot, err := IdentityAndPiecesRoot(stagedPath, computeMerkle)
	if err != nil {
		return nil, err
	}
	if computeMerkle && !bytes.Equal(piecesRoot[:], src.PiecesRoot) {
		s.discardStaged(stagedPath)
		return nil, fmt.Errorf("%w: staged root %x does not match declared %x",
			ErrPiecesRootMismatch, piecesRoot[:], src.PiecesRoot)
	}
	if expected := s.expectedStageSize(transferID); expected > 0 && size != expected {
		s.discardStaged(stagedPath)
		return nil, fmt.Errorf("%w: staged %d bytes, expected %d", ErrSizeMismatch, size, expected)
	}
	if err := ValidateStagedAudioContainer(stagedPath, meta.MIME, src.RelPath); err != nil {
		s.discardStaged(stagedPath)
		return nil, err
	}
	probed := indexer.ExtractMediaMetadata(stagedPath)
	now := s.now().Unix()

	// Dedupe point 2: the same bytes may already be indexed (or already exist at a
	// canonical path from a previous process).
	if existing, gerr := s.store.GetItemByContentID(ctx, contentID); gerr == nil {
		s.discardStaged(stagedPath)
		return existing, nil
	} else if !errors.Is(gerr, ErrItemNotFound) {
		return nil, gerr
	}

	if src.Kind == "" {
		src.Kind = OriginTorrent
	}
	rel, err := CanonicalRelPath(meta, src)
	if err != nil {
		return nil, err
	}
	rel, err = s.uniqueRelPath(ctx, rel, contentID)
	if err != nil {
		return nil, err
	}
	dest, err := JoinRoot(s.root, rel)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o750); err != nil {
		return nil, fmt.Errorf("library promote: create parent: %w", err)
	}
	if err := s.moveIntoPlace(stagedPath, dest); err != nil {
		return nil, err
	}

	if itMIMEType := strings.TrimSpace(meta.MIME); itMIMEType == "" && probed.MimeType != "" {
		meta.MIME = probed.MimeType
	}
	it := &Item{
		ContentID:      contentID,
		PiecesRoot:     append([]byte(nil), src.PiecesRoot...),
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
		Origin:         src.Kind,
		OriginRef:      originRef(src),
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
	if err := s.store.UpsertItem(ctx, *it); err != nil {
		_ = os.Remove(dest)
		return nil, err
	}
	it.ItemID = ItemID(contentID)
	if strings.TrimSpace(it.Album) != "" {
		if err := s.writeAlbumSidecar(ctx, it); err != nil {
			s.logger.Warn("library: album sidecar write failed", "rel_path", rel, "err", err)
		}
	}
	s.discardStaged(stagedPath)
	s.logger.Info("library: promoted staged file",
		"content_id", contentID, "rel_path", rel, "bytes", size, "origin", string(it.Origin))
	return it, nil
}

// stageDir validates and returns the staging directory for transferID.
func (s *Service) stageDir(transferID string) (string, error) {
	id := sanitizeTransferID(transferID)
	if id == "" || id != transferID {
		return "", fmt.Errorf("%w: invalid transfer id %q", ErrInvalidKey, transferID)
	}
	dir := filepath.Join(s.root, StagingDirName, id)
	st, err := os.Stat(dir)
	if errors.Is(err, os.ErrNotExist) || (err == nil && !st.IsDir()) {
		return "", fmt.Errorf("%w: %s", ErrStagedFileMissing, dir)
	}
	if err != nil {
		return "", fmt.Errorf("library stage: stat %q: %w", dir, err)
	}
	return dir, nil
}

// findStagedFile locates the single regular file for a staged transfer.
func findStagedFile(stage, rel string) (string, error) {
	if strings.TrimSpace(rel) != "" {
		if candidate, err := JoinRoot(stage, rel); err == nil {
			if st, serr := os.Stat(candidate); serr == nil && st.Mode().IsRegular() {
				return candidate, nil
			}
		}
	}
	var found []string
	err := filepath.WalkDir(stage, func(p string, d os.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() {
			return nil
		}
		if d.Type().IsRegular() {
			found = append(found, p)
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("library stage: walk %q: %w", stage, err)
	}
	if len(found) == 0 {
		return "", fmt.Errorf("%w: %s", ErrStagedFileMissing, stage)
	}
	if len(found) == 1 {
		return found[0], nil
	}
	// Prefer a file whose base name matches the requested relative path.
	if rel != "" {
		base := filepath.Base(filepath.FromSlash(rel))
		for _, p := range found {
			if filepath.Base(p) == base {
				return p, nil
			}
		}
	}
	return "", fmt.Errorf("%w: %s has %d regular files; specify Source.RelPath", ErrStagedFileMissing, stage, len(found))
}

// uniqueRelPath picks rel or the first free " (n)" collision variant.
func (s *Service) uniqueRelPath(ctx context.Context, rel, contentID string) (string, error) {
	for n := 1; n <= 10_000; n++ {
		candidate := CollisionSuffix(rel, n)
		if _, err := NormalizeRelPath(candidate); err != nil {
			return "", err
		}
		taken, err := s.store.RelPathTaken(ctx, candidate, contentID)
		if err != nil {
			return "", err
		}
		if taken {
			continue
		}
		abs, err := JoinRoot(s.root, candidate)
		if err != nil {
			return "", err
		}
		taken, err = caseInsensitivePathTaken(abs)
		if err != nil {
			return "", fmt.Errorf("library: inspect %q: %w", abs, err)
		}
		if !taken {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("%w: %s", ErrCollisionExhaust, rel)
}

// caseInsensitivePathTaken reports whether abs exists or differs only by case from an
// existing entry in its parent directory.
func caseInsensitivePathTaken(abs string) (bool, error) {
	if _, err := os.Lstat(abs); err == nil {
		return true, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	dir := filepath.Dir(abs)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	base := filepath.Base(abs)
	for _, entry := range entries {
		if strings.EqualFold(entry.Name(), base) {
			return true, nil
		}
	}
	return false, nil
}

// moveIntoPlace performs the atomic promotion rename, falling back to copy+rename
// when staging and canonical paths cross filesystems or hit platform lock errors.
func (s *Service) moveIntoPlace(src, dest string) error {
	if err := os.Rename(src, dest); err == nil {
		return syncPath(dest)
	}
	srcInfo, serr := os.Stat(src)
	if err := copyFileAtomic(src, dest); err != nil {
		return fmt.Errorf("library promote: move %q -> %q: %w", src, dest, err)
	}
	destInfo, derr := os.Stat(dest)
	if derr != nil || (serr == nil && destInfo.Size() != srcInfo.Size()) {
		_ = os.Remove(dest)
		return fmt.Errorf("library promote: move %q -> %q: copied destination verification failed", src, dest)
	}
	// Retry source deletion briefly for transient Windows AV/indexer handle locks;
	// never roll back dest once committed because staging Sweep reclaims leftover src.
	var remErr error
	for attempt := 0; attempt < 5; attempt++ {
		remErr = os.Remove(src)
		if remErr == nil || errors.Is(remErr, os.ErrNotExist) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	if s != nil && s.logger != nil {
		s.logger.Warn("library promote: source removal deferred after atomic copy",
			"src", src, "dest", dest, "err", remErr)
	}
	return nil
}

// discardStaged removes a promoted/duplicate staged file and empty transfer directories.
func (s *Service) discardStaged(stagedPath string) {
	_ = os.Remove(stagedPath)
	dir := filepath.Dir(stagedPath)
	for {
		if err := os.Remove(dir); err != nil {
			break
		}
		if filepath.Base(dir) == StagingDirName || filepath.Dir(dir) == s.root {
			break
		}
		dir = filepath.Dir(dir)
	}
}

// Stats summarizes items, pins, and reference leases.
func (s *Service) Stats(ctx context.Context) (Stats, error) {
	now := s.now().Unix()
	agg, err := s.store.AggregateItems(ctx, now)
	if err != nil {
		return Stats{}, err
	}
	out := Stats{
		LibraryDir:               s.root,
		Items:                    agg.Items,
		Bytes:                    agg.Bytes,
		DedupeHits:               agg.Dedupe,
		DuplicatesPreventedBytes: agg.Prevented,
		Missing:                  agg.Missing,
	}
	for _, kind := range []PinKind{PinDeliberate, PinAutoCache, PinPrefetch, PinPoolSeed} {
		n, cerr := s.store.CountPins(ctx, kind, now)
		if cerr != nil {
			return Stats{}, cerr
		}
		switch kind {
		case PinDeliberate:
			out.PinsDeliberate = uint64(n)
		case PinAutoCache:
			out.PinsAutoCache = uint64(n)
		case PinPrefetch:
			out.PinsPrefetch = uint64(n)
		case PinPoolSeed:
			out.PinsPoolSeed = uint64(n)
		}
	}
	refs, rerr := s.store.CountReferenceLeases(ctx)
	if rerr != nil {
		return Stats{}, rerr
	}
	out.ReferenceLeases = refs
	return out, nil
}

// AddRef / RemoveRef expose symmetric reference bookkeeping to the control plane.
func (s *Service) AddRef(ctx context.Context, contentID, refKind, refID string) error {
	if err := ValidateContentID(contentID); err != nil {
		return err
	}
	return s.store.AddRef(ctx, contentID, refKind, refID, s.now().Unix())
}

// RemoveRef removes one reference.
func (s *Service) RemoveRef(ctx context.Context, contentID, refKind, refID string) error {
	return s.store.RemoveRef(ctx, contentID, refKind, refID)
}

// DeleteContentIfUnreferenced removes the file and row only when no refs and no
// active pins remain. It reports whether a deletion happened.
func (s *Service) DeleteContentIfUnreferenced(ctx context.Context, contentID string) (bool, error) {
	it, err := s.store.GetItemByContentID(ctx, contentID)
	if errors.Is(err, ErrItemNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	refs, err := s.store.CountRefs(ctx, contentID)
	if err != nil {
		return false, err
	}
	pins, err := s.store.CountActivePins(ctx, contentID, s.now().Unix())
	if err != nil {
		return false, err
	}
	if refs > 0 || pins > 0 {
		return false, nil
	}
	abs, err := JoinRoot(s.root, it.RelPath)
	if err != nil {
		return false, err
	}
	if err := os.Remove(abs); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("library: delete %q: %w", abs, err)
	}
	pruneEmptyParents(filepath.Dir(abs), s.root)
	if err := s.store.DeleteItem(ctx, contentID); err != nil {
		return false, err
	}
	s.logger.Info("library: deleted unreferenced content", "content_id", contentID, "rel_path", it.RelPath)
	return true, nil
}

// SweepReport summarizes one library sweep.
type SweepReport struct {
	Deleted        uint32
	DeletedBytes   uint64
	StagingDeleted uint32
	StagingBytes   uint64
}

// Sweep removes zero-reference items and stale staging transfers. Canonical items are
// never TTL-evicted: only zero-reference ones are candidates.
func (s *Service) Sweep(ctx context.Context, dryRun bool) (SweepReport, error) {
	var rep SweepReport
	items, err := s.store.ListItems(ctx)
	if err != nil {
		return rep, err
	}
	for i := range items {
		it := items[i]
		refs, rerr := s.store.CountRefs(ctx, it.ContentID)
		if rerr != nil {
			return rep, rerr
		}
		pins, perr := s.store.CountActivePins(ctx, it.ContentID, s.now().Unix())
		if perr != nil {
			return rep, perr
		}
		if refs > 0 || pins > 0 {
			continue
		}
		rep.Deleted++
		rep.DeletedBytes += uint64(it.SizeBytes)
		if dryRun {
			continue
		}
		if _, derr := s.DeleteContentIfUnreferenced(ctx, it.ContentID); derr != nil {
			return rep, derr
		}
	}
	staging := filepath.Join(s.root, StagingDirName)
	entries, err := os.ReadDir(staging)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return rep, fmt.Errorf("library sweep: read staging: %w", err)
	}
	cutoff := s.now().Add(-s.opts.StagingTTL)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(staging, entry.Name())
		info, ierr := entry.Info()
		if ierr != nil {
			continue
		}
		if info.ModTime().After(cutoff) {
			continue
		}
		// A data-plane fill may briefly hold a promotion handoff directory here while
		// it links staged bytes to the canonical path. Never sweep one an active
		// transfer still references; the transfer's own TTL path will reclaim it.
		if s.opts.ActivePath != nil && s.opts.ActivePath(dir) {
			continue
		}
		size := dirSize(dir)
		rep.StagingDeleted++
		rep.StagingBytes += size
		if !dryRun {
			if rerr := os.RemoveAll(dir); rerr != nil {
				return rep, fmt.Errorf("library sweep: remove staging %q: %w", dir, rerr)
			}
			s.clearStageHint(entry.Name())
		}
	}
	// Clean orphaned .peerpolis-promote-*.tmp files older than StagingTTL across the
	// library root (both canonical album directories and _staging).
	if werr := filepath.WalkDir(s.root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		if !strings.HasPrefix(name, ".peerpolis-promote-") || !strings.HasSuffix(name, ".tmp") {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil || !info.Mode().IsRegular() || info.ModTime().After(cutoff) {
			return nil
		}
		if s.opts.ActivePath != nil && (s.opts.ActivePath(p) || s.opts.ActivePath(filepath.Dir(p))) {
			return nil
		}
		rep.StagingDeleted++
		rep.StagingBytes += uint64(info.Size())
		if !dryRun {
			if rerr := os.Remove(p); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				return fmt.Errorf("library sweep: remove orphan temp %q: %w", p, rerr)
			}
		}
		return nil
	}); werr != nil {
		return rep, werr
	}
	return rep, nil
}

// dirSize sums regular-file bytes under dir.
func dirSize(dir string) uint64 {
	var total uint64
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil && info.Mode().IsRegular() {
			total += uint64(info.Size())
		}
		return nil
	})
	return total
}

// pruneEmptyParents removes empty directories up to (but not including) stop.
func pruneEmptyParents(dir, stop string) {
	for dir != stop && isWithin(dir, stop) {
		if err := os.Remove(dir); err != nil {
			return
		}
		dir = filepath.Dir(dir)
	}
}

// syncPath fsyncs a file or directory when supported (best effort).
func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer func() { _ = f.Close() }()
	_ = f.Sync()
	return nil
}

// copyFileAtomic copies src to a temp file next to dest, fsyncs it, and renames it.
func copyFileAtomic(src, dest string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".peerpolis-promote-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := io.Copy(tmp, in); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	var renameErr error
	for attempt := 0; attempt < 3; attempt++ {
		renameErr = os.Rename(tmpPath, dest)
		if renameErr == nil {
			cleanup = false
			return syncPath(dest)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return renameErr
}

// derivePinID makes pin creation idempotent for the same content/kind/scope.
func derivePinID(contentID string, kind PinKind, scopeType, scopeID string) string {
	sum := sha256.Sum256([]byte("library-pin|" + contentID + "|" + string(kind) + "|" + scopeType + "|" + scopeID))
	return "pin_" + hex.EncodeToString(sum[:12])
}

// sanitizeTransferID restricts transfer ids to a safe path segment.
func sanitizeTransferID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" || len(id) > 64 {
		return ""
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return ""
		}
	}
	if id == "." || id == ".." {
		return ""
	}
	return id
}

// originRef returns a stable origin reference string for an item.
func originRef(src Source) string {
	if len(src.InfoHashV2) > 0 {
		return hex.EncodeToString(src.InfoHashV2)
	}
	if src.GroupID != "" {
		return src.GroupID
	}
	return ""
}
