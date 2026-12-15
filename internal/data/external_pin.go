package data

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/peerpolis/peerpolis/internal/library"
)

// PromoteActiveExternalForLibrary promotes one complete file belonging to an
// already-open external or Debrid swarm into the unified content library on
// demand (Core M44 explicit PinLibraryItems path). The M43 on-disk piece
// verification remains mandatory before promotion.
func (e *SwarmEngine) PromoteActiveExternalForLibrary(
	ctx context.Context,
	infoHash string,
	fileIndex int,
	hint library.ProvenanceHint,
	pinKind library.PinKind,
) (FillPromotionResult, error) {
	if e == nil {
		return FillPromotionResult{}, errors.New("external pin: swarm engine is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	h := strings.ToLower(strings.TrimSpace(infoHash))
	if len(h) != 40 && len(h) != 64 {
		return FillPromotionResult{}, ErrInvalidExternalTorrent
	}
	if _, err := hex.DecodeString(h); err != nil {
		return FillPromotionResult{}, ErrInvalidExternalTorrent
	}
	if fileIndex < 0 {
		return FillPromotionResult{}, ErrInvalidFileIndex
	}
	if pinKind == "" {
		pinKind = library.PinDeliberate
	}

	e.mu.RLock()
	es := e.lookupExternalSwarmByHashLocked(h)
	e.mu.RUnlock()
	if es != nil && es.torrent != nil {
		files := es.torrent.Files()
		if fileIndex >= len(files) || files[fileIndex] == nil || isPaddingFile(files[fileIndex]) {
			return FillPromotionResult{}, fmt.Errorf("%w: file_index %d out of range", ErrInvalidFileIndex, fileIndex)
		}
		tf := files[fileIndex]
		if tf.BytesCompleted() != tf.Length() {
			return FillPromotionResult{}, fmt.Errorf("external pin: file %d is not complete yet", fileIndex)
		}
		cand, ok := e.externalPromotionCandidate(es, fileIndex)
		if !ok {
			return FillPromotionResult{}, errors.New("external pin: promotion candidate unavailable")
		}
		if hint != (library.ProvenanceHint{}) {
			cand.Provenance = hint
		}
		res := e.promoteCandidateExplicit(ctx, cand, pinKind)
		if res.promoted() {
			e.mu.Lock()
			if es.promotedFiles == nil {
				es.promotedFiles = make(map[int]string)
			}
			es.promotedFiles[fileIndex] = res.ContentID
			e.mu.Unlock()
		}
		if !res.promoted() {
			return res, fmt.Errorf("external pin: promotion %s (%s)", res.Status, res.Reason)
		}
		return res, nil
	}

	if stream := e.lookupDebridStreamByHash(h, fileIndex); stream != nil {
		stream.mu.Lock()
		verified := stream.verified && !stream.failed
		if hint != (library.ProvenanceHint{}) {
			stream.provenance = hint
		}
		stream.mu.Unlock()
		if !verified {
			return FillPromotionResult{}, errors.New("external pin: debrid file is not verified yet")
		}
		cand, ok := e.debridPromotionCandidate(stream)
		if !ok {
			return FillPromotionResult{}, errors.New("external pin: debrid promotion candidate unavailable")
		}
		if hint != (library.ProvenanceHint{}) {
			cand.Provenance = hint
		}
		res := e.promoteCandidateExplicit(ctx, cand, pinKind)
		if res.promoted() {
			stream.mu.Lock()
			stream.promotedContentID = res.ContentID
			stream.mu.Unlock()
		}
		if !res.promoted() {
			return res, fmt.Errorf("external pin: promotion %s (%s)", res.Status, res.Reason)
		}
		return res, nil
	}
	return FillPromotionResult{}, fmt.Errorf("%w: %s", ErrExternalStreamNotFound, h)
}

func (e *SwarmEngine) fillPromotionSink() FillPromotionSink {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	sink := e.fillSink
	lib := e.library
	e.mu.RUnlock()
	if sink != nil {
		return sink
	}
	if s, ok := lib.(FillPromotionSink); ok {
		return s
	}
	return nil
}

func (e *SwarmEngine) promoteCandidateExplicit(ctx context.Context, cand FillPromotionCandidate, pinKind library.PinKind) FillPromotionResult {
	failed := e.checkExternalCandidateIntegrity(ctx, cand)
	if failed != nil {
		return *failed
	}
	sink := e.fillPromotionSink()
	if sink == nil {
		return FillPromotionResult{Status: "skipped", Reason: "promotion_not_configured"}
	}
	policy := FillPromotionPolicy{
		Enabled:         true,
		Origins:         []library.Origin{cand.Origin},
		MaxFileBytes:    1 << 62,
		MaxReleaseBytes: 1 << 62,
		MaxTotalBytes:   1 << 62,
		MinFreeBytes:    1,
		MinFreePercent:  1,
		PinKind:         pinKind,
	}
	promo := newFillPromotionService(e.rootCtx, policy, sink, e.logger, e.clock)
	promo.activePath = e.fillPromotionActivePath
	if e.promotionMetrics != nil {
		promo.metrics = e.promotionMetrics
	}
	promo.persistMetaInfo = func(hash string, raw []byte) error {
		return e.saveVerifiedMetaInfoAliases(hash, raw)
	}
	promo.onPromoted = e.triggerLibrarySeedReconcile
	res := promo.promote(ctx, cand, true)
	promo.close()
	return res
}
