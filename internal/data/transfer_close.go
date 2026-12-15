package data

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// transferCloseReaderDrainTimeout bounds how long an explicit close waits for
	// in-flight external stream readers before closing storage.
	transferCloseReaderDrainTimeout = 2 * time.Second
	// transferCloseDebridBudget bounds the aggregate Debrid pump wait for one close.
	transferCloseDebridBudget = 5 * time.Second
)

var (
	// ErrInvalidTransferRequest indicates malformed or conflicting close identifiers.
	ErrInvalidTransferRequest = errors.New("transfer: invalid close request")
	// ErrTransferNotFound indicates no active or recently finished transfer matches.
	ErrTransferNotFound = errors.New("transfer: not found")
	// ErrTransferNotClosable indicates a group/ISOLATED/shared lifecycle that belongs
	// to the contract engine or another subsystem.
	ErrTransferNotClosable = errors.New("transfer: lifecycle is owned by the contract engine")
	// ErrTransferEngineClosed indicates the data plane is shutting down.
	ErrTransferEngineClosed = errors.New("transfer: data plane is shut down")
	// ErrExternalStreamClosing indicates an external swarm is being torn down.
	ErrExternalStreamClosing = errors.New("external swarm: stream is closing")
)

// CloseTransferInput identifies an external public or Debrid transfer to close.
// TransferID and InfoHash are mutually exclusive. A nil FileIndex means a
// torrent-wide close; a non-nil FileIndex means a single-file close.
type CloseTransferInput struct {
	TransferID string
	InfoHash   string
	FileIndex  *int32
	DropCache  bool
}

// CloseTransferResult is the engine-level outcome of CloseTransfer.
type CloseTransferResult struct {
	InfoHash      string
	TransferIDs   []string
	Reclaimed     uint64
	AlreadyClosed bool
	Warnings      []string
}

func (r *CloseTransferResult) addWarning(msg string) {
	msg = sanitizeTransferError(msg)
	if msg != "" {
		r.Warnings = append(r.Warnings, msg)
	}
}

// CloseTransfer stops an EXTERNAL_TORRENT or DEBRID_HYBRID transfer, marks it
// CANCELED (retained for telemetry), optionally reclaims its stream cache, and
// rejects group/ISOLATED/shared lifecycles. It is idempotent and never touches
// group_pool/, ShareMounts, manifests, or identity/database files.
func (e *SwarmEngine) CloseTransfer(ctx context.Context, in CloseTransferInput) (*CloseTransferResult, error) {
	if e == nil {
		return nil, ErrTransferEngineClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	in.TransferID = strings.TrimSpace(in.TransferID)
	in.InfoHash = strings.TrimSpace(in.InfoHash)
	hasID := in.TransferID != ""
	hasHash := in.InfoHash != ""
	if hasID == hasHash {
		return nil, fmt.Errorf("%w: exactly one of transfer_id or info_hash is required", ErrInvalidTransferRequest)
	}
	if in.FileIndex != nil && *in.FileIndex < 0 {
		return nil, fmt.Errorf("%w: negative file_index", ErrInvalidTransferRequest)
	}
	if hasHash {
		canonical, err := canonicalCloseHash(in.InfoHash)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidTransferRequest, err)
		}
		in.InfoHash = canonical
	}

	if err := e.acquireCloseGate(ctx); err != nil {
		return nil, err
	}
	defer e.releaseCloseGate()

	// Tracker snapshots are taken before SwarmEngine.mu to preserve the documented
	// lock order (engine locks are never held while calling TransferTracker).
	var (
		idEntry     *pbv1.TransferStatus
		hashEntries []*pbv1.TransferStatus
	)
	if e.transfers != nil {
		if hasID {
			idEntry = e.transfers.Get(in.TransferID)
		} else {
			hashEntries = e.transfers.Snapshot(TransferFilter{InfoHashAliases: []string{in.InfoHash}})
		}
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, ErrTransferEngineClosed
	}

	// ---------------------------------------------------------------- transfer_id
	if hasID {
		binding := e.transferBindings[in.TransferID]
		kind := pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_UNSPECIFIED
		if idEntry != nil {
			kind = idEntry.GetSourceKind()
		}
		if kind == pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_UNSPECIFIED && binding != nil {
			kind = binding.kind
		}
		if kind == pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP {
			e.mu.Unlock()
			return nil, fmt.Errorf("%w: transfer %s", ErrTransferNotClosable, in.TransferID)
		}
		if in.FileIndex != nil && idEntry != nil && idEntry.GetFileIndex() != *in.FileIndex {
			e.mu.Unlock()
			return nil, fmt.Errorf("%w: file_index does not match transfer_id", ErrInvalidTransferRequest)
		}
		if binding == nil || kind == pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_UNSPECIFIED {
			e.mu.Unlock()
			return e.closeTrackerOnly(ctx, in.TransferID, idEntry, hashAliasForEntry(idEntry), nil)
		}

		switch kind {
		case pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT:
			if binding.external == nil {
				e.mu.Unlock()
				return e.closeTrackerOnly(ctx, in.TransferID, idEntry, hashAliasForEntry(idEntry), nil)
			}
			if err := e.externalSwarmOwnershipErrorLocked(binding.external); err != nil {
				e.mu.Unlock()
				return nil, err
			}
			es := binding.external
			fileIndex := -1
			if idEntry != nil {
				fileIndex = int(idEntry.GetFileIndex())
			}
			// Reclaiming the shared torrent payload requires tearing down the whole
			// swarm: escalate a file-scoped close when drop_cache is requested.
			if in.DropCache {
				ids := e.externalBindingsForSwarmLocked(es)
				e.deleteTransferBindingsLocked(ids)
				e.detachExternalSwarmLocked(es)
				e.markExternalClosingLocked(es)
				e.mu.Unlock()
				return e.finishExternalClose(ctx, es.canonicalHash, ids, es, true, true, -1, nil)
			}
			ids, teardown := e.detachExternalTransferLocked(es, in.TransferID, fileIndex)
			canonical := es.canonicalHash
			if teardown {
				e.markExternalClosingLocked(es)
			}
			e.mu.Unlock()
			return e.finishExternalClose(ctx, canonical, ids, es, teardown, in.DropCache, fileIndex, binding.file)
		case pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID:
			if binding.debrid == nil {
				e.mu.Unlock()
				return e.closeTrackerOnly(ctx, in.TransferID, idEntry, hashAliasForEntry(idEntry), nil)
			}
			swarm := binding.debrid.swarm
			ids := []string{in.TransferID}
			if in.DropCache && swarm != nil {
				swarm.mu.RLock()
				ids = ids[:0]
				for _, st := range swarm.streams {
					if st != nil && st.transferID != "" {
						ids = append(ids, st.transferID)
					}
				}
				swarm.mu.RUnlock()
				sort.Strings(ids)
			}
			var tombstones []string
			if swarm != nil {
				tombstones = append(tombstones, debridSwarmTombstones(swarm)...)
			}
			e.deleteTransferBindingsLocked(ids)
			e.markDebridClosingLocked(tombstones...)
			e.mu.Unlock()
			return e.finishDebridClose(ctx, debridCanonical(binding.debrid), ids, tombstones, in.DropCache)
		default:
			e.mu.Unlock()
			return nil, fmt.Errorf("%w: transfer %s", ErrTransferNotClosable, in.TransferID)
		}
	}

	// ---------------------------------------------------------------- info_hash
	hash := in.InfoHash
	if e.hashOwnedByGroupLocked(hash) {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: info_hash %s is owned by an active group swarm", ErrTransferNotClosable, hash)
	}
	es := e.findExternalSwarmByHashLocked(hash)
	if es != nil {
		if err := e.externalSwarmOwnershipErrorLocked(es); err != nil {
			e.mu.Unlock()
			return nil, err
		}
		if in.FileIndex == nil || in.DropCache {
			ids := e.externalBindingsForSwarmLocked(es)
			e.deleteTransferBindingsLocked(ids)
			e.detachExternalSwarmLocked(es)
			e.markExternalClosingLocked(es)
			canonical := es.canonicalHash
			e.mu.Unlock()
			return e.finishExternalClose(ctx, canonical, ids, es, true, in.DropCache, -1, nil)
		}
		fileIndex := int(*in.FileIndex)
		entry := entryForFile(hashEntries, fileIndex)
		if entry == nil {
			e.mu.Unlock()
			return nil, fmt.Errorf("%w: no transfer for file_index %d", ErrTransferNotFound, fileIndex)
		}
		var file *torrent.File
		if b := e.transferBindings[entry.GetTransferId()]; b != nil {
			file = b.file
		}
		ids, teardown := e.detachExternalTransferLocked(es, entry.GetTransferId(), fileIndex)
		canonical := es.canonicalHash
		if teardown {
			e.markExternalClosingLocked(es)
		}
		e.mu.Unlock()
		return e.finishExternalClose(ctx, canonical, ids, es, teardown, false, fileIndex, file)
	}

	debridIDs, debridCanon, ok := e.debridTransferIDsForHashLocked(hash)
	if ok {
		if in.FileIndex != nil && !in.DropCache {
			filtered := debridIDsForFile(hashEntries, int(*in.FileIndex))
			if len(filtered) == 0 {
				e.mu.Unlock()
				return nil, fmt.Errorf("%w: no transfer for file_index %d", ErrTransferNotFound, *in.FileIndex)
			}
			debridIDs = filtered
		}
		var tombstones []string
		for _, id := range debridIDs {
			if b := e.transferBindings[id]; b != nil && b.debrid != nil && b.debrid.swarm != nil {
				tombstones = append(tombstones, debridSwarmTombstones(b.debrid.swarm)...)
				break
			}
		}
		if len(tombstones) == 0 {
			tombstones = []string{debridCanon, hash}
		}
		e.deleteTransferBindingsLocked(debridIDs)
		e.markDebridClosingLocked(tombstones...)
		e.mu.Unlock()
		return e.finishDebridClose(ctx, debridCanon, debridIDs, tombstones, in.DropCache)
	}

	// No live swarm: the transfer may have already been closed or evicted.
	if len(hashEntries) == 0 {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: transfer not found", ErrTransferNotFound)
	}
	for _, entrySnap := range hashEntries {
		if entrySnap.GetSourceKind() == pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP {
			e.mu.Unlock()
			return nil, fmt.Errorf("%w: info_hash %s", ErrTransferNotClosable, hash)
		}
	}
	canonical := hashAliasForEntries(hashEntries, hash)
	e.mu.Unlock()
	return e.closeTrackerOnly(ctx, "", nil, canonical, hashEntries)
}

func (e *SwarmEngine) finishExternalClose(
	ctx context.Context,
	canonical string,
	ids []string,
	es *externalSwarm,
	teardown bool,
	dropCache bool,
	fileIndex int,
	file *torrent.File,
) (*CloseTransferResult, error) {
	res := &CloseTransferResult{InfoHash: canonical}
	res.TransferIDs, res.AlreadyClosed = e.cancelTransferIDs(ids, res)
	if !teardown {
		e.clearExternalFilePriorities(es, file)
		return res, nil
	}
	// A close that actually tears resources down is not a repeat close.
	res.AlreadyClosed = false
	reclaimed, warnings, err := e.teardownExternalSwarm(ctx, es, dropCache)
	res.Reclaimed = reclaimed
	for _, w := range warnings {
		res.addWarning(w)
	}
	e.mu.Lock()
	e.clearExternalClosingLocked(es)
	e.mu.Unlock()
	if err != nil {
		e.logSanitizedCloseError("external", canonical, err)
		return res, fmt.Errorf("transfer: teardown failed for %s", canonical)
	}
	return res, nil
}

func (e *SwarmEngine) finishDebridClose(
	ctx context.Context,
	canonical string,
	ids []string,
	tombstones []string,
	dropCache bool,
) (*CloseTransferResult, error) {
	res := &CloseTransferResult{InfoHash: canonical}
	res.TransferIDs, res.AlreadyClosed = e.cancelTransferIDs(ids, res)
	res.AlreadyClosed = false
	teardownCtx, cancel := context.WithTimeout(ctx, transferCloseDebridBudget)
	defer cancel()
	var errs []error
	for _, id := range ids {
		teardown, err := e.dropDebridStream(teardownCtx, id, teardownCancel, dropCache)
		res.Reclaimed += teardown.reclaimedBytes
		for _, w := range teardown.warnings {
			res.addWarning(w)
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	e.mu.Lock()
	e.clearDebridClosingLocked(tombstones...)
	e.mu.Unlock()
	if err := errors.Join(errs...); err != nil {
		e.logSanitizedCloseError("debrid", canonical, err)
		return res, fmt.Errorf("transfer: teardown failed for %s", canonical)
	}
	return res, nil
}

// closeTrackerOnly handles targets whose live resources are already gone: it
// marks cancellable entries CANCELED and reports terminal entries as already closed.
func (e *SwarmEngine) closeTrackerOnly(
	ctx context.Context,
	id string,
	entry *pbv1.TransferStatus,
	canonical string,
	entries []*pbv1.TransferStatus,
) (*CloseTransferResult, error) {
	_ = ctx
	if entry != nil {
		entries = append(append([]*pbv1.TransferStatus(nil), entries...), entry)
	}
	all := entries
	if len(all) == 0 {
		return nil, fmt.Errorf("%w: transfer not found", ErrTransferNotFound)
	}
	res := &CloseTransferResult{InfoHash: canonical}
	active := make([]string, 0, len(all))
	for _, snap := range all {
		switch snap.GetState() {
		case pbv1.TransferState_TRANSFER_STATE_CANCELED:
			res.AlreadyClosed = true
		case pbv1.TransferState_TRANSFER_STATE_ERROR:
			res.AlreadyClosed = true
			res.addWarning("transfer ended with ERROR; no live resources to close")
		case pbv1.TransferState_TRANSFER_STATE_COMPLETED:
			res.AlreadyClosed = true
			res.addWarning("transfer already completed; no live resources to close")
		default:
			active = append(active, snap.GetTransferId())
		}
	}
	if len(active) == 0 {
		if res.InfoHash == "" {
			res.InfoHash = hashAliasForEntries(all, "")
		}
		return res, nil
	}
	var changed []string
	missing := 0
	for _, tid := range active {
		if e.transfers == nil {
			missing++
			continue
		}
		// Re-read the entry: a concurrent eviction may have completed it after the
		// snapshot, and a terminal entry must never be resurrected as CANCELED.
		if current := e.transfers.Get(tid); current != nil {
			switch current.GetState() {
			case pbv1.TransferState_TRANSFER_STATE_CANCELED,
				pbv1.TransferState_TRANSFER_STATE_COMPLETED,
				pbv1.TransferState_TRANSFER_STATE_ERROR:
				res.AlreadyClosed = true
				if current.GetState() == pbv1.TransferState_TRANSFER_STATE_COMPLETED {
					res.addWarning("transfer already completed; no live resources to close")
				} else if current.GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
					res.addWarning("transfer ended with ERROR; no live resources to close")
				}
				continue
			}
		}
		if _, ok := e.transfers.Cancel(tid); ok {
			changed = append(changed, tid)
		} else if e.transfers.Get(tid) == nil {
			missing++
		}
	}
	sort.Strings(changed)
	res.TransferIDs = changed
	if len(changed) == 0 {
		res.AlreadyClosed = true
	}
	if missing > 0 {
		res.addWarning("telemetry entry expired; swarm already released")
	}
	if res.InfoHash == "" {
		res.InfoHash = canonical
	}
	return res, nil
}

// cancelTransferIDs cancels tracker entries and records changed IDs/warnings.
func (e *SwarmEngine) cancelTransferIDs(ids []string, res *CloseTransferResult) ([]string, bool) {
	changed := make([]string, 0, len(ids))
	missing := 0
	for _, id := range ids {
		if id == "" {
			continue
		}
		if e.transfers == nil {
			missing++
			continue
		}
		if _, ok := e.transfers.Cancel(id); ok {
			changed = append(changed, id)
		} else if e.transfers.Get(id) == nil {
			missing++
		}
	}
	sort.Strings(changed)
	if missing > 0 {
		res.addWarning("telemetry entry expired")
	}
	return changed, len(changed) == 0 && len(ids) > 0
}

// ---------------------------------------------------------------- detach/lock helpers

func (e *SwarmEngine) detachExternalSwarmLocked(es *externalSwarm) {
	if es == nil {
		return
	}
	if e.externalSwarms[es.canonicalHash] == es {
		delete(e.externalSwarms, es.canonicalHash)
	}
	for key, swarm := range e.externalSwarms {
		if swarm == es {
			delete(e.externalSwarms, key)
		}
	}
	e.deleteExternalAliasesLocked(es.canonicalHash)
	es.closing = true
}

// detachExternalTransferLocked removes one file binding. It escalates to full
// swarm teardown when no bindings remain. Returns the IDs to cancel and whether
// the swarm is being torn down.
func (e *SwarmEngine) detachExternalTransferLocked(es *externalSwarm, transferID string, fileIndex int) ([]string, bool) {
	if es == nil {
		return nil, false
	}
	if es.closedFiles == nil {
		es.closedFiles = make(map[int]struct{})
	}
	if fileIndex >= 0 {
		es.closedFiles[fileIndex] = struct{}{}
	} else if idx := transferIDFileIndex(transferID); idx >= 0 {
		es.closedFiles[idx] = struct{}{}
	}
	if b := e.transferBindings[transferID]; b != nil && b.external == es {
		delete(e.transferBindings, transferID)
	}
	if len(e.externalBindingsForSwarmLocked(es)) == 0 {
		e.detachExternalSwarmLocked(es)
		return []string{transferID}, true
	}
	return []string{transferID}, false
}

func (e *SwarmEngine) externalBindingsForSwarmLocked(es *externalSwarm) []string {
	var ids []string
	for id, b := range e.transferBindings {
		if b != nil && b.external == es {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

func (e *SwarmEngine) deleteTransferBindingsLocked(ids []string) {
	for _, id := range ids {
		delete(e.transferBindings, id)
	}
}

func (e *SwarmEngine) findExternalSwarmByHashLocked(hash string) *externalSwarm {
	norm := strings.ToLower(strings.TrimSpace(hash))
	if norm == "" {
		return nil
	}
	if es, ok := e.externalSwarms[norm]; ok && es != nil {
		return es
	}
	if canonical, ok := e.externalAliases[norm]; ok {
		if es, ok := e.externalSwarms[canonical]; ok && es != nil {
			return es
		}
	}
	for _, es := range e.externalSwarms {
		if es == nil {
			continue
		}
		if strings.EqualFold(es.canonicalHash, norm) {
			return es
		}
		for _, alias := range es.aliases {
			if strings.EqualFold(alias, norm) {
				return es
			}
		}
	}
	return nil
}

func (e *SwarmEngine) externalSwarmOwnershipErrorLocked(es *externalSwarm) error {
	if es == nil {
		return fmt.Errorf("%w: external swarm not found", ErrTransferNotFound)
	}
	if !es.ownsTorrent {
		return fmt.Errorf("%w: swarm is shared with a group or Debrid lifecycle", ErrTransferNotClosable)
	}
	for _, as := range e.swarms {
		if as != nil && as.torrent == es.torrent {
			return fmt.Errorf("%w: swarm is shared with an active group swarm", ErrTransferNotClosable)
		}
	}
	for _, swarm := range e.debridSwarms {
		if swarm != nil && swarm.torrent == es.torrent {
			return fmt.Errorf("%w: swarm is shared with an active Debrid transfer", ErrTransferNotClosable)
		}
	}
	return nil
}

func (e *SwarmEngine) hashOwnedByGroupLocked(hash string) bool {
	norm := strings.ToLower(strings.TrimSpace(hash))
	if norm == "" {
		return false
	}
	for _, as := range e.swarms {
		if as == nil {
			continue
		}
		if strings.EqualFold(as.infoHashV2.HexString(), norm) {
			return true
		}
		if as.hasV1 && strings.EqualFold(as.infoHashV1.HexString(), norm) {
			return true
		}
	}
	if len(norm) == 40 && e.privateClient != nil {
		if h, err := metainfoHashFromHex(norm); err == nil {
			if _, ok := e.privateClient.Torrent(h); ok {
				return true
			}
		}
	}
	return false
}

// ---------------------------------------------------------------- tombstones

func (e *SwarmEngine) markExternalClosingLocked(es *externalSwarm) {
	if es == nil {
		return
	}
	e.externalClosing[strings.ToLower(es.canonicalHash)] = struct{}{}
	for _, alias := range es.aliases {
		if alias = strings.ToLower(strings.TrimSpace(alias)); alias != "" {
			e.externalClosing[alias] = struct{}{}
		}
	}
}

func (e *SwarmEngine) clearExternalClosingLocked(es *externalSwarm) {
	if es == nil || e.externalClosing == nil {
		return
	}
	delete(e.externalClosing, strings.ToLower(es.canonicalHash))
	for _, alias := range es.aliases {
		delete(e.externalClosing, strings.ToLower(strings.TrimSpace(alias)))
	}
}

func (e *SwarmEngine) externalClosingLocked(hashes ...string) bool {
	for _, raw := range hashes {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h == "" {
			continue
		}
		if _, ok := e.externalClosing[h]; ok {
			return true
		}
	}
	return false
}

func (e *SwarmEngine) markDebridClosingLocked(hashes ...string) {
	for _, raw := range hashes {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h != "" {
			e.debridClosing[h] = struct{}{}
		}
	}
}

func (e *SwarmEngine) clearDebridClosingLocked(hashes ...string) {
	for _, raw := range hashes {
		delete(e.debridClosing, strings.ToLower(strings.TrimSpace(raw)))
	}
}

func (e *SwarmEngine) debridClosingLocked(hashes ...string) bool {
	for _, raw := range hashes {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h == "" {
			continue
		}
		if _, ok := e.debridClosing[h]; ok {
			return true
		}
	}
	return false
}

func debridSwarmTombstones(swarm *debridSwarm) []string {
	if swarm == nil {
		return nil
	}
	swarm.mu.RLock()
	defer swarm.mu.RUnlock()
	out := make([]string, 0, len(swarm.keys)+1)
	for key := range swarm.keys {
		out = append(out, key)
	}
	if swarm.canonical != "" {
		out = append(out, swarm.canonical)
	}
	return out
}

// ---------------------------------------------------------------- teardown

// teardownExternalSwarm stops an external public swarm after it has been detached
// from the engine maps (es.closing is set). It drops the torrent, drains readers
// with a bound, closes storage, and optionally removes the managed stream cache.
func (e *SwarmEngine) teardownExternalSwarm(ctx context.Context, es *externalSwarm, dropCache bool) (uint64, []string, error) {
	if es == nil {
		return 0, nil, nil
	}
	var (
		reclaimed uint64
		warnings  []string
		errs      []error
	)
	// Milestone 19.1 / 19.2: capture completed candidates while es.torrent is attached,
	// release all torrent/reader/storage OS handles (required on Windows to avoid
	// sharing violations), then promote with allowCopy before deleting stream_cache.
	var pendingPromo []externalPromotionTask
	if e.PromotionEnabled() {
		if es.streamCacheDir != "" {
			e.waitPromotionClaim(ctx, es.streamCacheDir, 2*time.Second)
		}
		pendingPromo = e.externalCompletedCandidates(es)
	}
	if es.torrent != nil {
		es.torrent.Drop()
	}
	if es.streamReaders > 0 {
		deadline := time.Now().Add(transferCloseReaderDrainTimeout)
		if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
		}
		ticker := time.NewTicker(10 * time.Millisecond)
		for {
			e.mu.RLock()
			remaining := es.streamReaders
			e.mu.RUnlock()
			if remaining == 0 {
				break
			}
			if time.Now().After(deadline) {
				warnings = append(warnings, "active readers remained during teardown")
				break
			}
			select {
			case <-ctx.Done():
				warnings = append(warnings, "active readers remained during teardown")
			case <-ticker.C:
				continue
			}
			break
		}
		ticker.Stop()
	}
	if es.storage != nil {
		if err := es.storage.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	e.promoteExternalCandidatesDeferred(ctx, es, pendingPromo)
	if dropCache && es.streamCacheDir != "" {
		if verr := e.validateStreamCacheDir(es.streamCacheDir, "external"); verr != nil {
			warnings = append(warnings, "stream cache outside managed cache root; not removed")
		} else {
			e.mu.RLock()
			inUse := false
			for _, other := range e.externalSwarms {
				if other != nil && other.streamCacheDir == es.streamCacheDir {
					inUse = true
					break
				}
			}
			e.mu.RUnlock()
			if inUse {
				warnings = append(warnings, "stream cache is still in use; not removed")
			} else if !e.waitPromotionClaim(ctx, es.streamCacheDir, 2*time.Second) {
				warnings = append(warnings, "fill promotion in progress; stream cache retained")
			} else {
				reclaimed = dirSizeBytes(es.streamCacheDir)
				if rerr := os.RemoveAll(es.streamCacheDir); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
					errs = append(errs, rerr)
				}
			}
		}
	}
	e.triggerLibrarySeedReconcile()
	return reclaimed, warnings, errors.Join(errs...)
}

// validateStreamCacheDir confines destructive cache reclaim to the daemon-managed
// stream_cache root and the expected kind subdirectory.
func (e *SwarmEngine) validateStreamCacheDir(dir, kind string) error {
	dir = filepath.Clean(strings.TrimSpace(dir))
	root := filepath.Clean(strings.TrimSpace(e.streamCacheDir))
	if dir == "" || root == "" || dir == "." || root == "." {
		return errors.New("empty stream cache path")
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil || rel == "." || rel == ".." || filepath.IsAbs(rel) ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return errors.New("stream cache path escapes managed root")
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) < 2 || parts[0] != kind {
		return errors.New("stream cache path is not a managed torrent directory")
	}
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return errors.New("invalid stream cache path component")
		}
	}
	return nil
}

func (e *SwarmEngine) clearExternalFilePriorities(es *externalSwarm, file *torrent.File) {
	if es == nil || file == nil || es.torrent == nil {
		return
	}
	e.mu.RLock()
	closing := es.closing
	e.mu.RUnlock()
	if closing {
		return
	}
	info := es.torrent.Info()
	if info == nil || info.PieceLength <= 0 {
		return
	}
	begin := int(file.Offset() / info.PieceLength)
	end := int((file.Offset() + file.Length() + info.PieceLength - 1) / info.PieceLength)
	if begin < 0 {
		begin = 0
	}
	if end > info.NumPieces() {
		end = info.NumPieces()
	}
	for i := begin; i < end; i++ {
		es.torrent.Piece(i).SetPriority(torrent.PiecePriorityNone)
	}
}

// ---------------------------------------------------------------- small helpers

func (e *SwarmEngine) acquireCloseGate(ctx context.Context) error {
	if e.transferCloseGate == nil {
		return nil
	}
	select {
	case e.transferCloseGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *SwarmEngine) releaseCloseGate() {
	if e.transferCloseGate == nil {
		return
	}
	select {
	case <-e.transferCloseGate:
	default:
	}
}

func (e *SwarmEngine) logSanitizedCloseError(kind, canonical string, err error) {
	if e.logger == nil {
		return
	}
	e.logger.Warn("transfer close teardown failed",
		"kind", kind,
		"info_hash", canonical,
		"err", sanitizeTransferError(err.Error()),
	)
}

func canonicalCloseHash(raw string) (string, error) {
	v1, v2, err := parseExternalInfoHash(raw)
	if err != nil {
		return "", err
	}
	if v2.Ok {
		return strings.ToLower(v2.Value.HexString()), nil
	}
	if v1.Ok {
		return strings.ToLower(v1.Value.HexString()), nil
	}
	return "", fmt.Errorf("%w: info_hash could not be parsed", ErrInvalidExternalTorrent)
}

func metainfoHashFromHex(raw string) (metainfo.Hash, error) {
	var h metainfo.Hash
	b, err := hex.DecodeString(strings.TrimSpace(raw))
	if err != nil || len(b) != len(h) {
		return h, fmt.Errorf("invalid 40-char hex info_hash")
	}
	copy(h[:], b)
	return h, nil
}

func hashAliasForEntry(entry *pbv1.TransferStatus) string {
	if entry == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(entry.GetInfoHash()))
}

func hashAliasForEntries(entries []*pbv1.TransferStatus, fallback string) string {
	for _, entry := range entries {
		if h := hashAliasForEntry(entry); h != "" {
			return h
		}
	}
	return strings.ToLower(strings.TrimSpace(fallback))
}

func activeEntryIDs(entries []*pbv1.TransferStatus) []string {
	var ids []string
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		switch entry.GetState() {
		case pbv1.TransferState_TRANSFER_STATE_CANCELED,
			pbv1.TransferState_TRANSFER_STATE_COMPLETED,
			pbv1.TransferState_TRANSFER_STATE_ERROR:
			continue
		}
		ids = append(ids, entry.GetTransferId())
	}
	sort.Strings(ids)
	return ids
}

func entryForFile(entries []*pbv1.TransferStatus, fileIndex int) *pbv1.TransferStatus {
	for _, entry := range entries {
		if entry != nil && int(entry.GetFileIndex()) == fileIndex {
			return entry
		}
	}
	return nil
}

func debridIDsForFile(entries []*pbv1.TransferStatus, fileIndex int) []string {
	var ids []string
	for _, entry := range entries {
		if entry != nil && entry.GetSourceKind() == pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID &&
			int(entry.GetFileIndex()) == fileIndex {
			ids = append(ids, entry.GetTransferId())
		}
	}
	return ids
}

func debridCanonical(stream *debridStream) string {
	if stream == nil {
		return ""
	}
	if stream.swarm != nil {
		stream.swarm.mu.RLock()
		canonical := stream.swarm.canonical
		stream.swarm.mu.RUnlock()
		if canonical != "" {
			return strings.ToLower(canonical)
		}
	}
	return strings.ToLower(stream.infoHash)
}

func transferIDFileIndex(id string) int {
	parts := strings.Split(id, ":")
	if len(parts) < 3 {
		return -1
	}
	idx, err := strconv.Atoi(parts[len(parts)-1])
	if err != nil {
		return -1
	}
	return idx
}
