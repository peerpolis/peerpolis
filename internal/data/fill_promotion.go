package data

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
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
)

// FillPromotionPolicy bounds automatic promotion of verified external/Debrid fills
// into the unified library. A zero value is normalized to conservative defaults;
// Enabled is explicit because the policy struct is always opt-in from config.
type FillPromotionPolicy struct {
	Enabled         bool
	Origins         []library.Origin
	MaxFileBytes    uint64
	MaxReleaseBytes uint64
	MaxTotalBytes   uint64
	MinFreeBytes    uint64
	MinFreePercent  uint64
	PinKind         library.PinKind
}

// Conservative defaults for a zero/absent [library] policy. They intentionally match
// the documented M19.1 defaults; changing them requires a SPEC/CHANGELOG update.
func DefaultFillPromotionPolicy() FillPromotionPolicy {
	return FillPromotionPolicy{
		Enabled:         true,
		Origins:         []library.Origin{library.OriginDebrid, library.OriginExternal},
		MaxFileBytes:    2 << 30,  // 2 GiB per fill
		MaxReleaseBytes: 10 << 30, // 10 GiB per release (canonical infohash)
		MaxTotalBytes:   20 << 30, // 20 GiB auto_cache budget
		MinFreeBytes:    2 << 30,  // never leave the library filesystem below this
		MinFreePercent:  5,
		PinKind:         library.PinAutoCache,
	}
}

// normalized fills zero values with defaults so a partially configured table is safe.
func (p FillPromotionPolicy) normalized() FillPromotionPolicy {
	def := DefaultFillPromotionPolicy()
	if len(p.Origins) == 0 {
		p.Origins = append([]library.Origin(nil), def.Origins...)
	} else {
		p.Origins = append([]library.Origin(nil), p.Origins...)
	}
	if p.MaxFileBytes == 0 {
		p.MaxFileBytes = def.MaxFileBytes
	}
	if p.MaxReleaseBytes == 0 {
		p.MaxReleaseBytes = def.MaxReleaseBytes
	}
	if p.MaxTotalBytes == 0 {
		p.MaxTotalBytes = def.MaxTotalBytes
	}
	if p.MinFreeBytes == 0 {
		p.MinFreeBytes = def.MinFreeBytes
	}
	if p.MinFreePercent == 0 {
		p.MinFreePercent = def.MinFreePercent
	}
	if p.PinKind == "" {
		p.PinKind = def.PinKind
	}
	return p
}

// allowsOrigin reports whether origin is in the configured allowlist.
func (p FillPromotionPolicy) allowsOrigin(origin library.Origin) bool {
	for _, o := range p.Origins {
		if o == origin {
			return true
		}
	}
	return false
}

// FillPromotionSink is the library seam used by the promotion worker. It is
// satisfied directly by *library.Service; using library types keeps the data
// plane free of a new adapter while preserving the package dependency direction.
type FillPromotionSink interface {
	Root() string
	ResolveByPiecesRoot(ctx context.Context, piecesRoot []byte) (absPath, contentID string, ok bool, err error)
	StageReserve(ctx context.Context, hint library.StageHint) (library.Stage, error)
	IngestStaged(ctx context.Context, req library.IngestRequest) (library.IngestReport, error)
	ListPins(ctx context.Context, kind library.PinKind, cursor string, limit int) ([]library.Pin, string, error)
	Unpin(ctx context.Context, pinIDs []string) (int, error)
	DeleteContentIfUnreferenced(ctx context.Context, contentID string) (bool, error)
	AbsPath(it *library.Item) (string, error)
}

// FillPromotionCandidate is one verified fill ready to be promoted. StagingPath is
// the live stream-cache file; promotion never renames or removes it (it links the
// inode into library staging and promotes that link).
type FillPromotionCandidate struct {
	// TransferID identifies the fill lifecycle (used for outcome bookkeeping).
	TransferID string
	// Origin is OriginDebrid or OriginExternal.
	Origin library.Origin
	// StagingPath is the verified regular file under stream_cache/.
	StagingPath string
	// RelPath is the torrent-relative POSIX path used for naming fallbacks.
	RelPath string
	// TorrentName names the release tree when the file is not album-shaped.
	TorrentName string
	// MIME is the detected/declared content type (optional).
	MIME string
	// SizeBytes is the expected file length; a mismatch refuses promotion.
	SizeBytes int64
	// PiecesRoot is the BEP 52 file root when known (32 bytes).
	PiecesRoot []byte
	// InfoHashV2 is the 32-byte v2 infohash when known (origin ref).
	InfoHashV2 []byte
	// ReleaseKey groups files of one release for the per-release cap and pin scope.
	ReleaseKey string
	// MediaTags optionally supplies already-extracted tags; otherwise the worker
	// extracts them from the staged file.
	MediaTags map[string]string
	// Core M44: durable external/debrid/archive seed link and provenance metadata.
	InfoHash       string
	FileIndex      int
	TorrentRelPath string
	Metainfo       []byte
	Provenance     library.ProvenanceHint
}

// FillPromotionResult reports one promotion attempt.
type FillPromotionResult struct {
	Status    string // imported | duplicate | skipped | deferred | failed
	Reason    string
	Detail    string // internal diagnostic detail; never logged verbatim
	ContentID string
	PinID     string
	AbsPath   string
	Item      *library.Item
}

// promoted reports whether the fill became canonical content.
func (r FillPromotionResult) promoted() bool {
	return r.Status == "imported" || r.Status == "duplicate"
}

// Promoted reports whether the fill became canonical content.
func (r FillPromotionResult) Promoted() bool { return r.promoted() }

// fillPromotionService runs verified-fill promotion on a bounded background worker.
type fillPromotionService struct {
	policyMu  sync.RWMutex
	policy    FillPromotionPolicy
	sink      FillPromotionSink
	logger    *slog.Logger
	clock     func() time.Time
	freeBytes func(string) uint64
	linkFile  func(oldname, newname string) error
	// activePath reports whether a canonical path is currently being served; used to
	// skip evicting auto-cache pins under an open reader.
	activePath      func(absPath string) bool
	metrics         *library.PromotionMetrics
	persistMetaInfo func(hash string, raw []byte) error
	onPromoted      func()

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	queue  chan FillPromotionCandidate

	mu       sync.Mutex
	claims   map[string]struct{} // staging directory -> promotion in progress
	pending  map[string]struct{} // transfer ids queued/running
	outcomes map[string]FillPromotionResult
	closed   bool
}

// currentPolicy returns a race-free copy of the active promotion policy.
func (s *fillPromotionService) currentPolicy() FillPromotionPolicy {
	if s == nil {
		return FillPromotionPolicy{}
	}
	s.policyMu.RLock()
	p := s.policy
	p.Origins = append([]library.Origin(nil), p.Origins...)
	s.policyMu.RUnlock()
	return p
}

// setPolicy atomically replaces the active promotion policy.
func (s *fillPromotionService) setPolicy(p FillPromotionPolicy) {
	if s == nil {
		return
	}
	norm := p.normalized()
	s.policyMu.Lock()
	s.policy = norm
	s.policyMu.Unlock()
}

// newFillPromotionService builds a promotion worker; call start to run it.
func newFillPromotionService(
	parent context.Context,
	policy FillPromotionPolicy,
	sink FillPromotionSink,
	logger *slog.Logger,
	clock func() time.Time,
) *fillPromotionService {
	ctx, cancel := context.WithCancel(parent)
	if logger == nil {
		logger = slog.Default()
	}
	if clock == nil {
		clock = time.Now
	}
	return &fillPromotionService{
		policy:     policy.normalized(),
		sink:       sink,
		logger:     logger,
		clock:      clock,
		freeBytes:  library.FreeBytes,
		linkFile:   os.Link,
		ctx:        ctx,
		cancel:     cancel,
		queue:      make(chan FillPromotionCandidate, 64),
		claims:     make(map[string]struct{}),
		pending:    make(map[string]struct{}),
		outcomes:   make(map[string]FillPromotionResult),
		activePath: nil,
		metrics:    library.NewPromotionMetrics(),
	}
}

// start launches the single promotion worker.
func (s *fillPromotionService) start() {
	if s == nil {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			select {
			case <-s.ctx.Done():
				return
			case cand, ok := <-s.queue:
				if !ok {
					return
				}
				promoteCtx, cancel := context.WithTimeout(s.ctx, 30*time.Minute)
				res := s.promote(promoteCtx, cand, false)
				cancel()
				s.recordOutcome(cand.TransferID, res)
			}
		}
	}()
}

// close stops the worker. It does not wait for already-running promotions beyond
// the worker's own context cancellation (the caller owns daemon shutdown).
func (s *fillPromotionService) close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.cancel()
	s.wg.Wait()
}

// enqueue schedules one candidate; duplicates and a full queue are dropped because
// teardown always performs a final synchronous flush.
func (s *fillPromotionService) enqueue(cand FillPromotionCandidate) bool {
	if s == nil || cand.TransferID == "" {
		return false
	}
	if !s.currentPolicy().Enabled {
		return false
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	if _, ok := s.pending[cand.TransferID]; ok {
		s.mu.Unlock()
		return false
	}
	s.pending[cand.TransferID] = struct{}{}
	s.mu.Unlock()
	select {
	case s.queue <- cand:
		return true
	case <-s.ctx.Done():
		s.clearPending(cand.TransferID)
		return false
	default:
		// Worker backlog: the transfer's teardown path retries synchronously.
		s.clearPending(cand.TransferID)
		return false
	}
}

func (s *fillPromotionService) clearPending(transferID string) {
	s.mu.Lock()
	delete(s.pending, transferID)
	s.mu.Unlock()
}

// recordOutcome stores the last result for a transfer (bounded) and clears pending.
func (s *fillPromotionService) recordOutcome(transferID string, res FillPromotionResult) {
	if transferID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, transferID)
	if len(s.outcomes) >= 512 {
		for k := range s.outcomes {
			delete(s.outcomes, k)
			break
		}
	}
	s.outcomes[transferID] = res
}

// outcome returns the last promotion result for transferID.
func (s *fillPromotionService) outcome(transferID string) (FillPromotionResult, bool) {
	if s == nil {
		return FillPromotionResult{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	res, ok := s.outcomes[transferID]
	return res, ok
}

// claim marks a staging directory as being promoted. It fails when another
// promotion already owns it.
func (s *fillPromotionService) claim(dir string) bool {
	dir = filepath.Clean(strings.TrimSpace(dir))
	if dir == "" || dir == "." {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.claims[dir]; ok {
		return false
	}
	s.claims[dir] = struct{}{}
	return true
}

// release releases a staging-directory claim.
func (s *fillPromotionService) release(dir string) {
	s.mu.Lock()
	delete(s.claims, filepath.Clean(strings.TrimSpace(dir)))
	s.mu.Unlock()
}

// claimed reports whether dir is currently being promoted.
func (s *fillPromotionService) claimed(dir string) bool {
	if s == nil {
		return false
	}
	dir = filepath.Clean(strings.TrimSpace(dir))
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.claims[dir]
	return ok
}

// promote performs one promotion attempt. allowCopy permits the cross-device /
// Windows fallback that copies once into library staging when a hard link is not
// possible; it is only used from quiescent teardown paths.
func (s *fillPromotionService) promote(ctx context.Context, cand FillPromotionCandidate, allowCopy bool) FillPromotionResult {
	fail := func(reason string) FillPromotionResult {
		if s != nil {
			s.metrics.RecordFailure(reason)
		}
		return FillPromotionResult{Status: "failed", Reason: reason}
	}
	skip := func(reason string) FillPromotionResult {
		if s != nil {
			s.metrics.RecordSkip(reason)
		}
		return FillPromotionResult{Status: "skipped", Reason: reason}
	}
	if s == nil || s.sink == nil {
		return skip("promotion_not_configured")
	}
	policy := s.currentPolicy()
	if !policy.Enabled {
		return skip("policy_disabled")
	}
	if !policy.allowsOrigin(cand.Origin) {
		return skip("origin_filtered")
	}
	staging := filepath.Clean(strings.TrimSpace(cand.StagingPath))
	if staging == "" || staging == "." {
		return fail("empty_staging_path")
	}
	if !s.claim(filepath.Dir(staging)) {
		return skip("in_progress")
	}
	defer s.release(filepath.Dir(staging))

	info, err := os.Lstat(staging)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fail("staging_missing")
		}
		return fail("staging_unreadable")
	}
	if !info.Mode().IsRegular() {
		return fail("not_a_regular_file")
	}
	size := uint64(info.Size())
	if size == 0 {
		return fail("empty_file")
	}
	if cand.SizeBytes > 0 && uint64(cand.SizeBytes) != size {
		return fail("size_mismatch")
	}
	if size > policy.MaxFileBytes {
		return skip("file_cap")
	}
	releaseKey := strings.TrimSpace(cand.ReleaseKey)
	if releaseKey == "" {
		releaseKey = strings.TrimSpace(cand.RelPath)
	}
	if releaseKey == "" {
		releaseKey = strings.TrimSpace(cand.TorrentName)
	}
	if err := s.enforceCaps(ctx, policy, releaseKey, size); err != nil {
		var capErr *fillPromotionCapError
		if errors.As(err, &capErr) {
			s.logger.Info("fill promotion skipped by capacity policy",
				"plane", string(cand.Origin), "info_hash", hexOrEmpty(cand.InfoHashV2),
				"transfer_id", cand.TransferID, "reason", capErr.reason, "bytes", size)
			return skip(capErr.reason)
		}
		return fail("capacity_check_failed")
	}
	if !s.diskGuard(policy, size) {
		s.logger.Info("fill promotion skipped: insufficient free disk",
			"plane", string(cand.Origin), "transfer_id", cand.TransferID, "bytes", size)
		return skip("insufficient_disk")
	}

	mimeType := strings.TrimSpace(cand.MIME)
	tags := cand.MediaTags
	if tags == nil {
		meta := indexer.ExtractMediaMetadata(staging)
		tags = meta.Tags
		if mimeType == "" {
			mimeType = meta.MimeType
		}
	}
	trackMeta := library.TrackMetaFromTags(tags, cand.RelPath, mimeType)
	if trackMeta.MIME == "" {
		trackMeta.MIME = mimeType
	}

	stage, err := s.sink.StageReserve(ctx, library.StageHint{
		TransferID: promotionTransferID(cand, releaseKey),
		Name:       filepath.Base(staging),
		MIME:       trackMeta.MIME,
		SizeBytes:  int64(size),
	})
	if err != nil {
		return fail("stage_reserve_failed")
	}
	stageName := library.SanitizeComponent(filepath.Base(staging))
	if stageName == "" {
		stageName = "fill"
	}
	stagePath := filepath.Join(stage.Dir, stageName)
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(stage.Dir)
		}
	}()

	linkErr := s.linkFile(staging, stagePath)
	linked := linkErr == nil
	if !linked {
		if !allowCopy {
			// Cross-device (EXDEV) or platform rename/hardlink limitation: the caller
			// retries once at quiescent teardown with allowCopy.
			if errors.Is(linkErr, syscall.EXDEV) && s.logger != nil {
				s.logger.Debug("fill promotion deferred across filesystems",
					"transfer_id", cand.TransferID, "staging", staging, "stage_path", stagePath)
			}
			s.metrics.RecordDeferred()
			return FillPromotionResult{Status: "deferred", Reason: "link_failed"}
		}
		if cerr := copyFileToStage(staging, stagePath); cerr != nil {
			if errors.Is(cerr, os.ErrNotExist) {
				return fail("staging_missing")
			}
			return fail("copy_failed")
		}
	}
	cleanup = false

	piecesRoot := cand.PiecesRoot
	if len(piecesRoot) != sha256.Size {
		piecesRoot = nil
	}
	originRef := releaseKey
	if len(cand.InfoHashV2) == sha256.Size {
		originRef = hex.EncodeToString(cand.InfoHashV2)
	}
	report, err := s.sink.IngestStaged(ctx, library.IngestRequest{
		TransferID: stage.TransferID,
		Origin:     cand.Origin,
		OriginRef:  originRef,
		Entries: []library.IngestEntry{{
			RelPath:    stageName,
			Meta:       trackMeta,
			SourceKind: string(cand.Origin),
			SourceID:   strings.TrimSpace(cand.TorrentName),
			SourcePath: strings.TrimSpace(cand.RelPath),
			PinKind:    policy.PinKind,
			ScopeType:  string(cand.Origin),
			ScopeID:    releaseKey,
			PiecesRoot: append([]byte(nil), piecesRoot...),
		}},
	})
	if err != nil {
		return fail("ingest_failed")
	}
	if len(report.Results) == 0 {
		return fail("ingest_empty")
	}
	entry := report.Results[0]
	switch entry.Status {
	case "imported", "duplicate":
		if entry.Status == "imported" {
			s.metrics.RecordPromoted(size)
		} else {
			s.metrics.RecordDuplicate()
		}
		s.recordPromotionProvenanceAndSeedLink(ctx, cand, entry.ContentID)
		res := FillPromotionResult{
			Status:    entry.Status,
			ContentID: entry.ContentID,
			PinID:     entry.PinID,
			AbsPath:   entry.AbsPath,
		}
		s.logger.Info("verified fill promoted to library",
			"plane", string(cand.Origin), "transfer_id", cand.TransferID,
			"status", entry.Status, "content_id", entry.ContentID,
			"bytes", size, "info_hash", hexOrEmpty(cand.InfoHashV2))
		if s.onPromoted != nil {
			s.onPromoted()
		}
		return res
	default:
		if entry.Error != "" {
			s.logger.Warn("fill promotion rejected by library",
				"plane", string(cand.Origin), "transfer_id", cand.TransferID,
				"reason", entry.Error)
		}
		s.metrics.RecordFailure("library_rejected")
		return FillPromotionResult{Status: "failed", Reason: "library_rejected", Detail: entry.Error}
	}
}

func (s *fillPromotionService) recordPromotionProvenanceAndSeedLink(ctx context.Context, cand FillPromotionCandidate, contentID string) {
	if s == nil || s.sink == nil || strings.TrimSpace(contentID) == "" {
		return
	}
	if len(cand.Metainfo) > 0 && s.persistMetaInfo != nil {
		hash := strings.ToLower(strings.TrimSpace(cand.InfoHash))
		if hash == "" {
			if len(cand.InfoHashV2) == sha256.Size {
				hash = hex.EncodeToString(cand.InfoHashV2)
			}
		}
		if hash != "" {
			if err := s.persistMetaInfo(hash, cand.Metainfo); err != nil && s.logger != nil {
				s.logger.Warn("persist promoted fill metainfo failed", "info_hash", hash, "err", err)
			}
		}
	}
	if provSink, ok := s.sink.(interface {
		UpsertProvenance(ctx context.Context, contentID string, hint library.ProvenanceHint) error
	}); ok {
		hint := library.ResolveProvenanceHint(cand.Provenance, cand.Origin)
		if err := provSink.UpsertProvenance(ctx, contentID, hint); err != nil && s.logger != nil {
			s.logger.Warn("persist promoted fill provenance failed", "content_id", contentID, "err", err)
		}
	}
	hash := strings.ToLower(strings.TrimSpace(cand.InfoHash))
	if hash == "" && len(cand.InfoHashV2) == sha256.Size {
		hash = hex.EncodeToString(cand.InfoHashV2)
	}
	if len(hash) != 40 && len(hash) != 64 {
		return
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return
	}
	relSource := cand.TorrentRelPath
	if strings.TrimSpace(relSource) == "" {
		relSource = cand.RelPath
	}
	rel, err := normalizeTorrentRelPOSIX(relSource)
	if err != nil || cand.SizeBytes <= 0 || cand.FileIndex < 0 {
		return
	}
	origin := "external"
	switch cand.Origin {
	case library.OriginDebrid:
		origin = "debrid"
	case library.OriginArchiveOrg:
		origin = "archive"
	}
	if linkSink, ok := s.sink.(interface {
		UpsertSeedLink(ctx context.Context, link library.SeedLink) error
	}); ok {
		if err := linkSink.UpsertSeedLink(ctx, library.SeedLink{
			ContentID:      contentID,
			InfoHash:       hash,
			FileIndex:      cand.FileIndex,
			TorrentRelPath: rel,
			FileSize:       cand.SizeBytes,
			Origin:         origin,
			Enabled:        true,
		}); err != nil && s.logger != nil {
			s.logger.Warn("persist library seed link failed", "content_id", contentID, "info_hash", hash, "err", err)
		}
	}
}

// fillPromotionCapError distinguishes a policy capacity skip from a real error.
type fillPromotionCapError struct {
	reason string
}

func (e *fillPromotionCapError) Error() string { return e.reason }

// enforceCaps applies the per-release and total auto_cache caps, evicting the
// oldest auto_cache pins (oldest first, skipping active paths) when needed.
func (s *fillPromotionService) enforceCaps(ctx context.Context, policy FillPromotionPolicy, releaseKey string, size uint64) error {
	pins, err := s.listAutoCachePins(ctx)
	if err != nil {
		return err
	}
	var total, release uint64
	for i := range pins {
		if pins[i].Item == nil || pins[i].Item.SizeBytes <= 0 {
			continue
		}
		bytes := uint64(pins[i].Item.SizeBytes)
		total += bytes
		if pins[i].ScopeID == releaseKey {
			release += bytes
		}
	}
	if policy.MaxReleaseBytes > 0 && release+size > policy.MaxReleaseBytes {
		return &fillPromotionCapError{reason: "album_cap"}
	}
	if policy.MaxTotalBytes == 0 || total+size <= policy.MaxTotalBytes {
		return nil
	}
	sort.SliceStable(pins, func(i, j int) bool { return pins[i].CreatedAt < pins[j].CreatedAt })
	for i := range pins {
		if total+size <= policy.MaxTotalBytes {
			break
		}
		pin := &pins[i]
		if pin.Item == nil || pin.Item.SizeBytes <= 0 {
			continue
		}
		if s.activePath != nil {
			if abs, aerr := s.sink.AbsPath(pin.Item); aerr == nil && abs != "" && s.activePath(abs) {
				continue
			}
		}
		n, uerr := s.sink.Unpin(ctx, []string{pin.PinID})
		if uerr != nil || n == 0 {
			continue
		}
		evictedBytes := uint64(pin.Item.SizeBytes)
		total -= evictedBytes
		s.metrics.RecordEviction(evictedBytes)
		if _, derr := s.sink.DeleteContentIfUnreferenced(ctx, pin.ContentID); derr == nil {
			s.logger.Info("evicted auto_cache item to make room for promoted fill",
				"content_id", pin.ContentID, "bytes", pin.Item.SizeBytes)
		}
	}
	if total+size > policy.MaxTotalBytes {
		return &fillPromotionCapError{reason: "auto_cache_budget"}
	}
	return nil
}

// listAutoCachePins returns every auto_cache pin, following keyset pagination.
func (s *fillPromotionService) listAutoCachePins(ctx context.Context) ([]library.Pin, error) {
	var out []library.Pin
	cursor := ""
	for i := 0; i < 100; i++ {
		pins, next, err := s.sink.ListPins(ctx, library.PinAutoCache, cursor, 200)
		if err != nil {
			return nil, err
		}
		out = append(out, pins...)
		if next == "" || next == cursor {
			break
		}
		cursor = next
	}
	return out, nil
}

// diskGuard reports whether promoting size keeps the configured free-space floor.
func (s *fillPromotionService) diskGuard(policy FillPromotionPolicy, size uint64) bool {
	if s.freeBytes == nil {
		return true
	}
	root := strings.TrimSpace(s.sink.Root())
	if root == "" {
		return true
	}
	free := s.freeBytes(root)
	if free == 0 {
		// Unsupported platform or unreadable filesystem: caps still apply.
		return true
	}
	required := policy.MinFreeBytes
	if pct := free * policy.MinFreePercent / 100; pct > required {
		required = pct
	}
	if size >= free {
		return false
	}
	return free-size >= required
}

// copyFileToStage copies src to dest, fsyncs, and never leaves a partial dest.
func copyFileToStage(src, dest string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = out.Close()
		if !ok {
			_ = os.Remove(dest)
		}
	}()
	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	if err := out.Sync(); err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	ok = true
	return nil
}

// promotionTransferID derives a deterministic, staging-safe transfer id.
func promotionTransferID(cand FillPromotionCandidate, releaseKey string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		string(cand.Origin), releaseKey, cand.RelPath,
		strconv.FormatInt(cand.SizeBytes, 10), hex.EncodeToString(cand.PiecesRoot),
	}, "|")))
	return "fillpromo-" + hex.EncodeToString(sum[:8])
}

// hexOrEmpty renders optional 32-byte hashes for logs.
func hexOrEmpty(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return hex.EncodeToString(b)
}

// cacheFileRelPath converts a torrent-relative POSIX path to the staged filesystem path.
func cacheFileRelPath(baseDir, relPOSIX string) string {
	clean := path.Clean(strings.TrimSpace(relPOSIX))
	if clean == "" || clean == "." || path.IsAbs(clean) || strings.HasPrefix(clean, "../") {
		return ""
	}
	return filepath.Join(baseDir, filepath.FromSlash(clean))
}

// libraryHit is a verified library lookup result served in place of a fill.
type libraryHit struct {
	ContentID string
	AbsPath   string
	SizeBytes uint64
	MimeType  string
	FilePath  string
}

// libraryHitKey builds the alias/file-index key used by the library-hit registry.
func libraryHitKey(infoHashHex string, fileIndex int) string {
	return strings.ToLower(strings.TrimSpace(infoHashHex)) + "|" + strconv.Itoa(fileIndex)
}

// recordLibraryHit remembers a dedupe hit under every alias so any later
// reader request (v1/v2/short hash) resolves to the same canonical file.
func (e *SwarmEngine) recordLibraryHit(hashes []string, fileIndex int, hit libraryHit) {
	if e == nil || hit.AbsPath == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.libraryHits == nil {
		e.libraryHits = make(map[string]libraryHit)
	}
	if len(e.libraryHits) >= 1024 {
		for key := range e.libraryHits {
			delete(e.libraryHits, key)
			if len(e.libraryHits) < 512 {
				break
			}
		}
	}
	for _, hash := range hashes {
		hash = strings.ToLower(strings.TrimSpace(hash))
		if hash == "" {
			continue
		}
		e.libraryHits[libraryHitKey(hash, fileIndex)] = hit
	}
}

// lookupLibraryHit resolves a previously recorded dedupe hit.
func (e *SwarmEngine) lookupLibraryHit(infoHashHex string, fileIndex int) (libraryHit, bool) {
	if e == nil {
		return libraryHit{}, false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	hit, ok := e.libraryHits[libraryHitKey(infoHashHex, fileIndex)]
	return hit, ok
}

// cachedMetainfoFor returns hash-verified metainfo the daemon already holds for the
// external/Debrid torrent, without touching the network.
func (e *SwarmEngine) cachedMetainfoFor(parsed *parsedExternalTorrent) (*metainfo.MetaInfo, bool) {
	if e == nil || parsed == nil {
		return nil, false
	}
	if mi, ok := e.loadDebridMetaInfo(parsed); ok && mi != nil {
		return mi, true
	}
	e.mu.RLock()
	infoBytes, ok := e.getCachedExternalInfoLocked(parsed)
	e.mu.RUnlock()
	if !ok || len(infoBytes) == 0 {
		return nil, false
	}
	mi, err := metainfo.Load(bytes.NewReader(infoBytes))
	if err != nil {
		return nil, false
	}
	return mi, true
}

// libraryHitForFile resolves the target file of a torrent against the unified
// library by BEP 52 pieces_root. It is the pre-flight dedupe used before any
// provider probe or swarm join.
func (e *SwarmEngine) libraryHitForFile(ctx context.Context, parsed *parsedExternalTorrent, fileIndex int) (libraryHit, bool) {
	resolver := e.libraryResolver()
	if resolver == nil || fileIndex < 0 {
		return libraryHit{}, false
	}
	mi, ok := e.cachedMetainfoFor(parsed)
	if !ok {
		return libraryHit{}, false
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return libraryHit{}, false
	}
	files := info.UpvertedFiles()
	if fileIndex >= len(files) {
		return libraryHit{}, false
	}
	fi := files[fileIndex]
	if !fi.PiecesRoot.Ok {
		return libraryHit{}, false
	}
	root := fi.PiecesRoot.Unwrap()
	absPath, contentID, found, rerr := resolver.ResolveByPiecesRoot(ctx, root[:])
	if rerr != nil || !found || absPath == "" || contentID == "" {
		return libraryHit{}, false
	}
	st, serr := os.Stat(absPath)
	if serr != nil || !st.Mode().IsRegular() || st.Size() != fi.Length {
		return libraryHit{}, false
	}
	relPath := info.BestName()
	if parts := fi.BestPath(); len(parts) > 0 {
		relPath = path.Clean(strings.Join(parts, "/"))
	}
	mimeType := indexer.DetectMimeType(path.Base(relPath))
	return libraryHit{
		ContentID: contentID,
		AbsPath:   absPath,
		SizeBytes: uint64(st.Size()),
		MimeType:  mimeType,
		FilePath:  relPath,
	}, true
}

func (e *SwarmEngine) ensurePromotionMetrics() *library.PromotionMetrics {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	m := e.promotionMetrics
	e.mu.RUnlock()
	if m != nil {
		return m
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.promotionMetrics == nil {
		e.promotionMetrics = library.NewPromotionMetrics()
	}
	return e.promotionMetrics
}

// PromotionMetricsSnapshot returns a deterministic snapshot of runtime
// verified-fill promotion, pre-flight dedupe, and auto_cache eviction counters.
func (e *SwarmEngine) PromotionMetricsSnapshot() library.PromotionCountersSnapshot {
	if e == nil {
		return library.PromotionCountersSnapshot{}
	}
	return e.ensurePromotionMetrics().Snapshot()
}

func (e *SwarmEngine) recordPreflightDedupe(bytes uint64) {
	if e == nil {
		return
	}
	e.ensurePromotionMetrics().RecordPreflightDedupe(bytes)
}

func (e *SwarmEngine) promotionService() *fillPromotionService {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	fp := e.fillPromotion
	e.mu.RUnlock()
	return fp
}

// PromotionEnabled reports whether verified-fill auto-promotion is configured and enabled.
func (e *SwarmEngine) PromotionEnabled() bool {
	fp := e.promotionService()
	return fp != nil && fp.currentPolicy().Enabled
}

// externalCandidateSwarm resolves the live external swarm (if any) that owns a
// promoted external-transfer candidate. The file index is derived from the
// deterministic "external:<hash>:<index>" transfer id.
func (e *SwarmEngine) externalCandidateSwarm(cand FillPromotionCandidate) (*externalSwarm, int) {
	if e == nil || cand.Origin != library.OriginExternal {
		return nil, -1
	}
	idx := -1
	if strings.HasPrefix(cand.TransferID, "external:") {
		if sep := strings.LastIndexByte(cand.TransferID, ':'); sep > len("external:") {
			if n, err := strconv.Atoi(cand.TransferID[sep+1:]); err == nil {
				idx = n
			}
		}
	}
	if idx < 0 {
		return nil, -1
	}
	key := strings.ToLower(strings.TrimSpace(cand.ReleaseKey))
	e.mu.RLock()
	defer e.mu.RUnlock()
	es := e.externalSwarms[key]
	if es == nil {
		if canon := e.externalAliases[key]; canon != "" {
			es = e.externalSwarms[canon]
		}
	}
	if es == nil {
		cleanStaging := ""
		if cand.StagingPath != "" {
			cleanStaging = filepath.Clean(cand.StagingPath)
		}
		for _, candidate := range e.externalSwarms {
			if candidate == nil {
				continue
			}
			if strings.EqualFold(candidate.canonicalHash, key) {
				es = candidate
				break
			}
			if cleanStaging != "" && candidate.streamCacheDir != "" {
				root := filepath.Clean(candidate.streamCacheDir)
				if strings.HasPrefix(cleanStaging, root+string(filepath.Separator)) {
					es = candidate
					break
				}
			}
		}
	}
	return es, idx
}

// checkExternalCandidateIntegrity re-verifies the on-disk piece hashes for a
// synchronous external promotion while the source torrent is still attached.
func (e *SwarmEngine) checkExternalCandidateIntegrity(ctx context.Context, cand FillPromotionCandidate) *FillPromotionResult {
	es, idx := e.externalCandidateSwarm(cand)
	if es == nil || idx < 0 || es.torrent == nil {
		return nil
	}
	select {
	case <-es.torrent.Closed():
		// Torrent handles are already released (deferred teardown); integrity was
		// verified before drop in externalCompletedCandidates.
		return nil
	default:
	}
	files := es.torrent.Files()
	if idx < 0 || idx >= len(files) || files[idx] == nil || isPaddingFile(files[idx]) {
		return nil
	}
	if verifyExternalFileOnDisk(ctx, es.torrent, files[idx]) {
		return nil
	}
	e.recordExternalIntegrityFailure(es, idx)
	return &FillPromotionResult{Status: "failed", Reason: "integrity_check_failed"}
}

// PromoteVerifiedFill synchronously promotes one verified fill. It links the live
// staging inode into library staging (never renaming the live file) and is safe
// while the transfer is still seeding.
func (e *SwarmEngine) PromoteVerifiedFill(ctx context.Context, cand FillPromotionCandidate) FillPromotionResult {
	fp := e.promotionService()
	if fp == nil {
		if e != nil {
			e.ensurePromotionMetrics().RecordSkip("promotion_not_configured")
		}
		return FillPromotionResult{Status: "skipped", Reason: "promotion_not_configured"}
	}
	if failed := e.checkExternalCandidateIntegrity(ctx, cand); failed != nil {
		return *failed
	}
	return fp.promote(ctx, cand, false)
}

// PromoteVerifiedFillDeferred is the quiescent fallback used by transfer teardown:
// it permits one bounded copy when a hard link is impossible (cross-device or
// platform rename limits) because nothing is seeding from the source any more.
func (e *SwarmEngine) PromoteVerifiedFillDeferred(ctx context.Context, cand FillPromotionCandidate) FillPromotionResult {
	fp := e.promotionService()
	if fp == nil {
		if e != nil {
			e.ensurePromotionMetrics().RecordSkip("promotion_not_configured")
		}
		return FillPromotionResult{Status: "skipped", Reason: "promotion_not_configured"}
	}
	if failed := e.checkExternalCandidateIntegrity(ctx, cand); failed != nil {
		return *failed
	}
	return fp.promote(ctx, cand, true)
}

// enqueueVerifiedFill schedules an asynchronous promotion; it never blocks a reader.
func (e *SwarmEngine) enqueueVerifiedFill(cand FillPromotionCandidate) bool {
	fp := e.promotionService()
	if fp == nil {
		return false
	}
	return fp.enqueue(cand)
}

// promotionOutcome reports the last recorded promotion result for a transfer.
func (e *SwarmEngine) promotionOutcome(transferID string) (FillPromotionResult, bool) {
	fp := e.promotionService()
	if fp == nil {
		return FillPromotionResult{}, false
	}
	return fp.outcome(transferID)
}

// promotionClaimed reports whether a staging directory is mid-promotion.
func (e *SwarmEngine) promotionClaimed(dir string) bool {
	fp := e.promotionService()
	if fp == nil {
		return false
	}
	return fp.claimed(dir)
}

// waitPromotionClaim waits briefly for an in-flight promotion to release dir so a
// teardown never removes the only staging link while it is being promoted.
func (e *SwarmEngine) waitPromotionClaim(ctx context.Context, dir string, timeout time.Duration) bool {
	fp := e.promotionService()
	if fp == nil || !fp.claimed(dir) {
		return true
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return !fp.claimed(dir)
		case <-ticker.C:
			if !fp.claimed(dir) {
				return true
			}
		}
	}
}

// verifyExternalFileOnDisk re-hashes every on-disk piece covering tf while the
// torrent is still attached. A failed verification marks the piece incomplete
// in anacrolix/torrent so peers can re-fetch it instead of promoting bad bytes.
func verifyExternalFileOnDisk(ctx context.Context, t *torrent.Torrent, tf *torrent.File) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	if t == nil || tf == nil || t.Info() == nil || tf.Length() <= 0 {
		return false
	}
	info := t.Info()
	if info.PieceLength <= 0 {
		return false
	}
	begin := tf.BeginPieceIndex()
	end := tf.EndPieceIndex()
	if end < begin {
		return false
	}
	for pi := begin; pi < end; pi++ {
		if err := ctx.Err(); err != nil {
			return false
		}
		if err := t.Piece(pi).VerifyDataContext(ctx); err != nil {
			return false
		}
		if !t.PieceState(pi).Complete {
			return false
		}
	}
	return true
}

func (e *SwarmEngine) recordExternalIntegrityFailure(es *externalSwarm, fileIndex int) {
	if e == nil || es == nil {
		return
	}
	const reason = "integrity_check_failed"
	if m := e.ensurePromotionMetrics(); m != nil {
		m.RecordFailure(reason)
	}
	transferID := "external:" + es.canonicalHash + ":" + strconv.Itoa(fileIndex)
	if fp := e.promotionService(); fp != nil {
		fp.recordOutcome(transferID, FillPromotionResult{Status: "failed", Reason: reason})
	}
	if e.logger != nil {
		e.logger.Warn("external fill on-disk integrity verification failed; promotion aborted",
			"info_hash", es.canonicalHash, "file_index", fileIndex, "reason", reason)
	}
}

// externalCompletedFileIndexes returns file indexes that are fully downloaded and
// re-verified on disk, padding excluded, excluding files already promoted into the
// library.
func (e *SwarmEngine) externalCompletedFileIndexes(es *externalSwarm) []int {
	if e == nil || es == nil || es.torrent == nil || es.torrent.Info() == nil {
		return nil
	}
	files := es.torrent.Files()
	var out []int
	verifyCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for idx, tf := range files {
		if tf == nil || isPaddingFile(tf) || tf.Length() <= 0 {
			continue
		}
		if tf.BytesCompleted() != tf.Length() {
			continue
		}
		e.mu.RLock()
		_, promoted := es.promotedFiles[idx]
		e.mu.RUnlock()
		if promoted {
			continue
		}
		if !verifyExternalFileOnDisk(verifyCtx, es.torrent, tf) {
			e.recordExternalIntegrityFailure(es, idx)
			continue
		}
		out = append(out, idx)
	}
	return out
}

// externalPromotionCandidate builds the promotion candidate for one completed file.
func (e *SwarmEngine) externalPromotionCandidate(es *externalSwarm, fileIndex int) (FillPromotionCandidate, bool) {
	if e == nil || es == nil || es.torrent == nil || es.torrent.Info() == nil {
		return FillPromotionCandidate{}, false
	}
	files := es.torrent.Files()
	if fileIndex < 0 || fileIndex >= len(files) || isPaddingFile(files[fileIndex]) {
		return FillPromotionCandidate{}, false
	}
	tf := files[fileIndex]
	relPath := externalFileDisplayPath(tf)
	staging := cacheFileRelPath(es.streamCacheDir, relPath)
	if staging == "" {
		return FillPromotionCandidate{}, false
	}
	var piecesRoot []byte
	if fi := tf.FileInfo(); fi.PiecesRoot.Ok {
		root := fi.PiecesRoot.Unwrap()
		piecesRoot = append([]byte(nil), root[:]...)
	}
	var infoHashV2 []byte
	if len(es.canonicalHash) == sha256.Size*2 {
		if raw, derr := hex.DecodeString(es.canonicalHash); derr == nil && len(raw) == sha256.Size {
			infoHashV2 = raw
		}
	}
	releaseKey := strings.ToLower(strings.TrimSpace(es.canonicalHash))
	torrentName := es.torrent.Info().BestName()
	if releaseKey == "" {
		releaseKey = torrentName
	}
	infoHash := strings.ToLower(strings.TrimSpace(es.canonicalHash))
	if canonical, _ := canonicalExternalHashes(es.torrent); canonical != "" {
		if infoHash == "" {
			infoHash = canonical
		}
	}
	rawMeta := torrentMetainfoBytes(es.torrent)
	e.persistSeedMetainfoForTorrent(es.torrent, infoHash)
	return FillPromotionCandidate{
		TransferID:     "external:" + es.canonicalHash + ":" + strconv.Itoa(fileIndex),
		Origin:         library.OriginExternal,
		StagingPath:    staging,
		RelPath:        relPath,
		TorrentName:    torrentName,
		MIME:           indexer.DetectMimeType(path.Base(relPath)),
		SizeBytes:      tf.Length(),
		PiecesRoot:     piecesRoot,
		InfoHashV2:     infoHashV2,
		ReleaseKey:     releaseKey,
		InfoHash:       infoHash,
		FileIndex:      fileIndex,
		TorrentRelPath: relPath,
		Metainfo:       rawMeta,
		Provenance:     es.provenance,
	}, true
}

// enqueueCompletedExternalFiles schedules promotion for every verified external file
// that is not promoted yet. It never blocks the reader path.
func (e *SwarmEngine) enqueueCompletedExternalFiles(es *externalSwarm) {
	if !e.PromotionEnabled() || es == nil {
		return
	}
	for _, idx := range e.externalCompletedFileIndexes(es) {
		cand, ok := e.externalPromotionCandidate(es, idx)
		if !ok {
			continue
		}
		if e.enqueueVerifiedFill(cand) {
			e.logger.Debug("queued external fill for library promotion",
				"info_hash", es.canonicalHash, "file_index", idx, "bytes", cand.SizeBytes)
		}
	}
}

type externalPromotionTask struct {
	fileIndex int
	candidate FillPromotionCandidate
}

// externalCompletedCandidates snapshots completed, unpromoted external files while
// es.torrent is still attached so teardown can close torrent/storage handles before
// running deferred copy promotion.
func (e *SwarmEngine) externalCompletedCandidates(es *externalSwarm) []externalPromotionTask {
	if !e.PromotionEnabled() || es == nil {
		return nil
	}
	idxs := e.externalCompletedFileIndexes(es)
	if len(idxs) == 0 {
		return nil
	}
	tasks := make([]externalPromotionTask, 0, len(idxs))
	for _, idx := range idxs {
		cand, ok := e.externalPromotionCandidate(es, idx)
		if !ok {
			continue
		}
		tasks = append(tasks, externalPromotionTask{fileIndex: idx, candidate: cand})
	}
	return tasks
}

// promoteExternalCandidatesDeferred synchronously promotes pre-captured external
// candidates using the quiescent copy fallback.
func (e *SwarmEngine) promoteExternalCandidatesDeferred(ctx context.Context, es *externalSwarm, tasks []externalPromotionTask) {
	if !e.PromotionEnabled() || len(tasks) == 0 {
		return
	}
	for _, task := range tasks {
		promoteCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		res := e.PromoteVerifiedFillDeferred(promoteCtx, task.candidate)
		cancel()
		if !res.promoted() {
			if res.Status == "failed" || res.Status == "deferred" {
				e.logger.Debug("external fill promotion skipped",
					"info_hash", task.candidate.ReleaseKey, "file_index", task.fileIndex,
					"status", res.Status, "reason", res.Reason)
			}
			continue
		}
		if es != nil {
			e.mu.Lock()
			if es.promotedFiles == nil {
				es.promotedFiles = make(map[int]string)
			}
			es.promotedFiles[task.fileIndex] = res.ContentID
			e.mu.Unlock()
		}
		e.logger.Info("external fill promoted to library",
			"info_hash", task.candidate.ReleaseKey, "file_index", task.fileIndex,
			"status", res.Status, "content_id", res.ContentID, "bytes", task.candidate.SizeBytes)
	}
}

// promoteCompletedExternalFiles synchronously promotes every completed, not-yet-promoted
// external file. Called from quiescent teardown paths, so the copy fallback is allowed.
func (e *SwarmEngine) promoteCompletedExternalFiles(ctx context.Context, es *externalSwarm) {
	e.promoteExternalCandidatesDeferred(ctx, es, e.externalCompletedCandidates(es))
}

// LibraryFillLookup reports whether the target file of a source fill is already
// canonical library content. It is used by the owner-side fill coordinator to avoid
// dispatching a provider fill (and charging quota) for content the library holds.
func (e *SwarmEngine) LibraryFillLookup(
	ctx context.Context,
	infoHashHex string,
	fileIndex int,
	metainfoBytes []byte,
) (contentID string, ok bool) {
	resolver := e.libraryResolver()
	if resolver == nil || fileIndex < 0 {
		return "", false
	}
	var mi *metainfo.MetaInfo
	if len(metainfoBytes) > 0 {
		if parsedMI, err := metainfo.Load(bytes.NewReader(metainfoBytes)); err == nil {
			mi = parsedMI
		}
	}
	if mi == nil {
		parsed, perr := e.parseExternalTorrentSpec(ExternalTorrentRequest{InfoHash: infoHashHex})
		if perr != nil {
			return "", false
		}
		cached, cok := e.cachedMetainfoFor(parsed)
		if !cok {
			return "", false
		}
		mi = cached
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return "", false
	}
	files := info.UpvertedFiles()
	if fileIndex >= len(files) {
		return "", false
	}
	fi := files[fileIndex]
	if !fi.PiecesRoot.Ok {
		return "", false
	}
	root := fi.PiecesRoot.Unwrap()
	absPath, contentID, found, rerr := resolver.ResolveByPiecesRoot(ctx, root[:])
	if rerr != nil || !found || contentID == "" || absPath == "" {
		return "", false
	}
	st, serr := os.Stat(absPath)
	if serr != nil || !st.Mode().IsRegular() || st.Size() != fi.Length {
		return "", false
	}
	if st.Size() > 0 {
		e.recordPreflightDedupe(uint64(st.Size()))
	}
	return contentID, true
}

// SeedFromLibraryFile opens reciprocal public seeding for one file already held by
// the unified library, so an owner-role fill can be satisfied without provider spend.
// It reuses the M20.1 external seed bridge (hard link preferred, bounded copy fallback).
func (e *SwarmEngine) SeedFromLibraryFile(ctx context.Context, req ExternalTorrentRequest, fileIndex int) error {
	resolver := e.libraryResolver()
	if resolver == nil {
		return errors.New("seed from library: content library is not configured")
	}
	parsed, err := e.parseExternalTorrentSpec(req)
	if err != nil {
		return fmt.Errorf("seed from library: parse torrent: %w", err)
	}
	mi, ok := e.cachedMetainfoFor(parsed)
	if !ok {
		return errors.New("seed from library: hash-verified metainfo is unavailable")
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return fmt.Errorf("seed from library: unmarshal info: %w", err)
	}
	files := info.UpvertedFiles()
	if fileIndex < 0 || fileIndex >= len(files) {
		return fmt.Errorf("seed from library: file_index %d out of range", fileIndex)
	}
	fi := files[fileIndex]
	if !fi.PiecesRoot.Ok {
		return errors.New("seed from library: file has no BEP 52 pieces_root")
	}
	root := fi.PiecesRoot.Unwrap()
	absPath, _, found, rerr := resolver.ResolveByPiecesRoot(ctx, root[:])
	if rerr != nil || !found || absPath == "" {
		return errors.New("seed from library: content is not present in the library")
	}
	relPath := info.BestName()
	if parts := fi.BestPath(); len(parts) > 0 {
		relPath = path.Clean(strings.Join(parts, "/"))
	}
	return e.SeedExternalFiles(ctx, req, []SeedFile{{
		TorrentPath: relPath,
		LocalPath:   absPath,
		SizeBytes:   fi.Length,
	}})
}

// EnableFillPromotion wires verified-fill auto-promotion after construction. It is
// intended for embedding tests and late library attachment; call it before opening
// fills. It is idempotent only when the same policy is already enabled.
func (e *SwarmEngine) EnableFillPromotion(policy FillPromotionPolicy, sink FillPromotionSink) error {
	if e == nil {
		return errors.New("enable fill promotion: engine is nil")
	}
	if sink == nil {
		return errors.New("enable fill promotion: sink is required")
	}
	if !policy.Enabled {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return errors.New("enable fill promotion: engine is closed")
	}
	if e.fillPromotion != nil {
		return nil
	}
	if resolver, ok := sink.(LibraryResolver); ok && e.library == nil {
		e.library = resolver
	}
	fp := newFillPromotionService(e.rootCtx, policy, sink, e.logger, e.clock)
	fp.activePath = e.fillPromotionActivePath
	if e.promotionMetrics == nil {
		e.promotionMetrics = library.NewPromotionMetrics()
	}
	fp.metrics = e.promotionMetrics
	fp.persistMetaInfo = func(hash string, raw []byte) error { return e.saveVerifiedMetaInfoAliases(hash, raw) }
	fp.onPromoted = e.triggerLibrarySeedReconcile
	e.fillSink = sink
	e.fillPromotion = fp
	e.fillPromotion.start()
	return nil
}

// UpdateFillPromotionPolicy updates the live fill-promotion policy atomically.
// If promotion was previously disabled (worker absent) and policy.Enabled is true,
// the background worker is started using sink; when disabling, pending/in-flight
// claims remain undisturbed while new promotions become no-ops.
func (e *SwarmEngine) UpdateFillPromotionPolicy(policy FillPromotionPolicy, sink FillPromotionSink) error {
	if e == nil {
		return errors.New("update fill promotion policy: engine is nil")
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("update fill promotion policy: engine is closed")
	}
	if e.promotionMetrics == nil {
		e.promotionMetrics = library.NewPromotionMetrics()
	}
	fp := e.fillPromotion
	if fp == nil {
		if !policy.Enabled {
			e.mu.Unlock()
			return nil
		}
		if sink == nil {
			e.mu.Unlock()
			return errors.New("update fill promotion policy: sink is required")
		}
		if resolver, ok := sink.(LibraryResolver); ok && e.library == nil {
			e.library = resolver
		}
		fp = newFillPromotionService(e.rootCtx, policy, sink, e.logger, e.clock)
		fp.activePath = e.fillPromotionActivePath
		fp.metrics = e.promotionMetrics
		fp.persistMetaInfo = func(hash string, raw []byte) error { return e.saveVerifiedMetaInfoAliases(hash, raw) }
		fp.onPromoted = e.triggerLibrarySeedReconcile
		e.fillSink = sink
		e.fillPromotion = fp
		fp.start()
		e.mu.Unlock()
		return nil
	}
	e.fillSink = sink
	e.mu.Unlock()
	fp.setPolicy(policy)
	return nil
}
