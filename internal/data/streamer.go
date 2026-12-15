package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/peerpolis/peerpolis/internal/contract"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/fsutil"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// StreamHeadPriorityBytes is the initial header window prioritized urgently (512 KiB per SPEC.md Section 4.5).
	StreamHeadPriorityBytes int64 = 512 * 1024
	// StreamTailPriorityBytes is the trailing metadata/seek-table window prioritized (128 KiB per SPEC.md Section 4.5).
	StreamTailPriorityBytes int64 = 128 * 1024
	// StreamReadaheadBytes is the sliding sequential read-ahead window (2 MiB per SPEC.md Section 4.5).
	StreamReadaheadBytes int64 = 2 * 1024 * 1024
)

var (
	// ErrInvalidPiecesRoot indicates a malformed pieces_root argument (must be 32 bytes).
	ErrInvalidPiecesRoot = errors.New("stream: invalid pieces_root (expected 32 bytes)")
	// ErrUnauthorizedGroup indicates the local peer is not an authorized member of the requested group.
	ErrUnauthorizedGroup = errors.New("stream: unauthorized or unknown group")
	// ErrStreamNotFound indicates the requested pieces_root is not cataloged in the specified group.
	ErrStreamNotFound = errors.New("stream: content not found in group catalog")
)

// FileMeta describes a streamable file resolved by SwarmEngine.OpenStream.
type FileMeta struct {
	GroupID      string
	ManifestID   string
	InfoHashV2   []byte
	PiecesRoot   []byte
	RelativePath string
	FileName     string
	SizeBytes    int64
	MimeType     string
	ModTime      time.Time
	Visibility   pbv1.SwarmVisibility
	Source       string // "mount", "pool", "dedup", or "stream_cache"
	TransferID   string // Milestone 11 live transfer telemetry correlation (optional)
}

// StreamCatalogEntry holds the authorized catalog & local storage lookup results for (groupID, piecesRoot).
type StreamCatalogEntry struct {
	Manifest       *pbv1.ContentManifest
	ManifestID     string
	OwnerUserID    string
	InfoHashV2     []byte
	InfoHashV1     []byte
	PiecesRoot     []byte
	RelativePath   string
	FileName       string
	SizeBytes      int64
	MimeType       string
	CreatedAt      int64
	Visibility     pbv1.SwarmVisibility
	LocalMountPath string         // Non-empty if served directly from a local read-only ShareMount
	LocalPoolPath  string         // Non-empty if backed by a completed local storage_lease
	BootstrapPeers []PeerEndpoint // Optional known group seeders / publisher endpoints for fast swarm join
}

// StreamCatalogProvider bridges SwarmEngine.OpenStream to SQLite files_catalog / share_mounts /
// storage_leases and Control Plane peer lookup without creating circular package imports.
type StreamCatalogProvider interface {
	ResolveStreamFile(ctx context.Context, groupID string, piecesRoot []byte) (*StreamCatalogEntry, error)
}

// PieceRange represents a half-open [Begin, End) torrent piece index interval.
type PieceRange struct {
	Begin int
	End   int
}

// Empty reports whether the piece range contains zero pieces.
func (r PieceRange) Empty() bool {
	return r.End <= r.Begin
}

// StreamPiecePlan contains the clamped Head, Tail, and sliding Read-Ahead piece intervals
// for a single file inside a BEP 52 (or hybrid) torrent.
type StreamPiecePlan struct {
	File      PieceRange
	Head      PieceRange // First 512 KiB -> PiecePriorityNow
	Tail      PieceRange // Last 128 KiB -> PiecePriorityHigh
	Readahead PieceRange // 2 MiB sliding window from seekOffset -> PiecePriorityReadahead
}

// ComputeStreamPiecePlan computes safely clamped piece index intervals for Head (512 KiB),
// Tail (128 KiB), and 2 MiB sliding sequential Read-Ahead for a file at [fileOffset, fileOffset+fileLength).
// Handles small files (< 640 KiB), single-piece files, empty files, and multi-file torrents with
// non-zero file offsets without ever producing out-of-bounds piece indices.
func ComputeStreamPiecePlan(
	fileOffset int64,
	fileLength int64,
	pieceLength int64,
	torrentNumPieces int,
	seekOffset int64,
) StreamPiecePlan {
	if fileOffset < 0 || fileLength <= 0 || pieceLength <= 0 || torrentNumPieces <= 0 {
		return StreamPiecePlan{}
	}

	fileBegin := int(fileOffset / pieceLength)
	if fileBegin < 0 {
		fileBegin = 0
	}
	if fileBegin >= torrentNumPieces {
		return StreamPiecePlan{}
	}
	fileEnd := int((fileOffset + fileLength + pieceLength - 1) / pieceLength)
	if fileEnd > torrentNumPieces {
		fileEnd = torrentNumPieces
	}
	if fileEnd <= fileBegin {
		return StreamPiecePlan{}
	}

	clampRange := func(startByte, endByte int64) PieceRange {
		if endByte <= startByte {
			return PieceRange{}
		}
		if startByte < fileOffset {
			startByte = fileOffset
		}
		if endByte > fileOffset+fileLength {
			endByte = fileOffset + fileLength
		}
		if endByte <= startByte {
			return PieceRange{}
		}
		b := int(startByte / pieceLength)
		e := int((endByte + pieceLength - 1) / pieceLength)
		if b < fileBegin {
			b = fileBegin
		}
		if e > fileEnd {
			e = fileEnd
		}
		if e <= b {
			return PieceRange{}
		}
		return PieceRange{Begin: b, End: e}
	}

	headSpan := StreamHeadPriorityBytes
	if headSpan > fileLength {
		headSpan = fileLength
	}
	headRange := clampRange(fileOffset, fileOffset+headSpan)

	tailSpan := StreamTailPriorityBytes
	if tailSpan > fileLength {
		tailSpan = fileLength
	}
	tailRange := clampRange(fileOffset+fileLength-tailSpan, fileOffset+fileLength)

	if seekOffset < 0 {
		seekOffset = 0
	}
	if seekOffset > fileLength {
		seekOffset = fileLength
	}
	raStart := fileOffset + seekOffset
	raEnd := raStart + StreamReadaheadBytes
	if raEnd > fileOffset+fileLength {
		raEnd = fileOffset + fileLength
	}
	raRange := clampRange(raStart, raEnd)

	return StreamPiecePlan{
		File:      PieceRange{Begin: fileBegin, End: fileEnd},
		Head:      headRange,
		Tail:      tailRange,
		Readahead: raRange,
	}
}

// OpenStream authorizes (groupID, piecesRoot) against the local group catalog, enforces
// SwarmVisibility governance, fast-paths complete local files (ShareMounts, group_pool, DedupStore),
// and otherwise opens a seekable sequential BEP 52 reader configured with Head/Tail priority
// (first 512 KiB + last 128 KiB) and a 2 MiB sliding read-ahead window.
func (e *SwarmEngine) OpenStream(ctx context.Context, groupID string, piecesRoot []byte) (io.ReadSeekCloser, FileMeta, error) {
	if groupID == "" {
		return nil, FileMeta{}, ErrUnauthorizedGroup
	}
	if len(piecesRoot) != sha256.Size {
		return nil, FileMeta{}, ErrInvalidPiecesRoot
	}
	if err := e.EgressAllowed(); err != nil {
		return nil, FileMeta{}, err
	}

	gctx, err := e.groups.GetGroupContext(ctx, groupID)
	if err != nil {
		return nil, FileMeta{}, fmt.Errorf("%w: %v", ErrUnauthorizedGroup, err)
	}

	e.mu.RLock()
	catalog := e.streamCatalog
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		return nil, FileMeta{}, errors.New("open stream: swarm engine closed")
	}
	if catalog == nil {
		return nil, FileMeta{}, errors.New("open stream: stream catalog provider not configured")
	}

	entry, err := catalog.ResolveStreamFile(ctx, groupID, piecesRoot)
	if err != nil {
		return nil, FileMeta{}, err
	}
	if entry == nil || len(entry.InfoHashV2) != sha256.Size {
		return nil, FileMeta{}, ErrStreamNotFound
	}

	vis, err := contract.ResolveSwarmVisibility(gctx.Tier, gctx.Contract, entry.Visibility)
	if err != nil {
		return nil, FileMeta{}, fmt.Errorf("open stream %s: %w", groupID, err)
	}

	modTime := time.Unix(entry.CreatedAt, 0).UTC()
	if entry.CreatedAt <= 0 {
		modTime = e.clock().UTC()
	}
	mimeType := strings.TrimSpace(entry.MimeType)
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	fileName := entry.FileName
	if fileName == "" {
		fileName = path.Base(entry.RelativePath)
	}

	meta := FileMeta{
		GroupID:      groupID,
		ManifestID:   entry.ManifestID,
		InfoHashV2:   append([]byte(nil), entry.InfoHashV2...),
		PiecesRoot:   append([]byte(nil), piecesRoot...),
		RelativePath: entry.RelativePath,
		FileName:     fileName,
		SizeBytes:    entry.SizeBytes,
		MimeType:     mimeType,
		ModTime:      modTime,
		Visibility:   vis,
	}

	// Fast-path 1: local read-only ShareMount on disk.
	if entry.LocalMountPath != "" {
		if f, ok := openVerifiedLocalFile(entry.LocalMountPath, entry.SizeBytes); ok {
			meta.Source = "mount"
			return f, meta, nil
		}
	}

	// Fast-path 2: completed local group_pool / storage_lease file on disk.
	if entry.LocalPoolPath != "" {
		if f, ok := openVerifiedLocalFile(entry.LocalPoolPath, entry.SizeBytes); ok {
			// Ensure we only fast-path a pool file if no active incomplete download is still writing to it.
			key := swarmKey(groupID, entry.InfoHashV2)
			e.mu.RLock()
			as, active := e.swarms[key]
			e.mu.RUnlock()
			if !active || as.stats().Complete {
				meta.Source = "pool"
				return f, meta, nil
			}
		}
	}

	// Fast-path 3: completed private DedupStore blob (STRICTLY for SWARM_VISIBILITY_ISOLATED).
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && e.dedupStore != nil && entry.SizeBytes > 0 {
		if blobPath, ok := e.dedupStore.CompleteFilePath(piecesRoot, entry.SizeBytes); ok {
			if f, fok := openVerifiedLocalFile(blobPath, entry.SizeBytes); fok {
				meta.Source = "dedup"
				return f, meta, nil
			}
		}
	}

	// Remote / incomplete path: attach to active swarm or open an ephemeral stream_cache swarm.
	as, err := e.ensureStreamSwarm(ctx, gctx, vis, entry)
	if err != nil {
		return nil, FileMeta{}, fmt.Errorf("open stream %s: %w", groupID, err)
	}

	releaseOnErr := true
	defer func() {
		if releaseOnErr {
			e.releaseStreamReader(as, nil)
		}
	}()

	// Wait for BEP 9 / cached metainfo so we can address the exact file by pieces_root.
	select {
	case <-as.torrent.GotInfo():
	case <-as.torrent.Closed():
		return nil, FileMeta{}, errors.New("open stream: torrent closed before metadata arrived")
	case <-ctx.Done():
		return nil, FileMeta{}, ctx.Err()
	}

	// Cache metainfo once received.
	mi := as.torrent.Metainfo()
	var miBuf bytes.Buffer
	if merr := mi.Write(&miBuf); merr == nil {
		_ = e.saveMetaInfoFile(as.infoHashV2, miBuf.Bytes())
	}

	tf, err := findTorrentFile(as.torrent, piecesRoot, entry.RelativePath)
	if err != nil {
		return nil, FileMeta{}, fmt.Errorf("open stream %s: %w", groupID, err)
	}

	info := as.torrent.Info()
	plan := ComputeStreamPiecePlan(tf.Offset(), tf.Length(), info.PieceLength, info.NumPieces(), 0)
	applyInitialStreamPriorities(as.torrent, plan)
	go watchV2PieceLayerHashes(as.torrent)

	tr := tf.NewReader()
	tr.SetContext(ctx)
	tr.SetResponsive()
	tr.SetReadahead(StreamReadaheadBytes)

	releaseOnErr = false
	meta.Source = "stream_cache"
	if !as.isStreamCache {
		meta.Source = "pool"
	}
	meta.SizeBytes = tf.Length()

	transferID := e.registerGroupTransfer(gctx.GroupID, entry, as.torrent, tf)
	if transferID != "" {
		e.markTransferStreaming(transferID)
	}
	return &streamReadSeekCloser{
		torrent:     as.torrent,
		file:        tf,
		reader:      tr,
		pieceLength: info.PieceLength,
		numPieces:   info.NumPieces(),
		initialPlan: plan,
		fileOffset:  tf.Offset(),
		fileLength:  tf.Length(),
		onClose: func(p *StreamPiecePlan) {
			e.releaseStreamReader(as, p)
		},
		observer: func(offset int64) {
			if e.transfers != nil && transferID != "" {
				e.transfers.SetReadOffset(transferID, offset)
			}
		},
	}, meta, nil
}

func (e *SwarmEngine) ensureStreamSwarm(
	ctx context.Context,
	gctx *GroupContext,
	vis pbv1.SwarmVisibility,
	entry *StreamCatalogEntry,
) (*activeSwarm, error) {
	var v2Hash infohash_v2.T
	copy(v2Hash[:], entry.InfoHashV2)
	key := swarmKey(gctx.GroupID, v2Hash[:])

	e.mu.Lock()
	if existing, ok := e.swarms[key]; ok {
		existing.streamReaders++
		existing.lastStreamAccess = e.clock().UTC()
		e.mu.Unlock()
		for _, ep := range entry.BootstrapPeers {
			_ = e.injectPeerIntoSwarm(ctx, gctx, existing, ep)
		}
		return existing, nil
	}
	e.mu.Unlock()

	cacheDir := filepath.Join(e.streamCacheDir, gctx.GroupID, v2Hash.HexString())
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		return nil, fmt.Errorf("create stream_cache dir: %w", err)
	}
	store := newDownloadStorage(cacheDir)

	var spec *torrent.TorrentSpec
	if cachedMI, ok := e.loadMetaInfoFile(v2Hash); ok {
		var serr error
		spec, serr = torrent.TorrentSpecFromMetaInfoErr(cachedMI)
		if serr != nil {
			spec = nil
		}
	}
	if spec == nil {
		title := entry.FileName
		if entry.Manifest != nil && entry.Manifest.Title != "" {
			title = entry.Manifest.Title
		}
		spec = &torrent.TorrentSpec{
			DisplayName: title,
			AddTorrentOpts: torrent.AddTorrentOpts{
				InfoHashV2: g.Some(v2Hash),
			},
		}
		if vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && len(entry.InfoHashV1) == 20 {
			copy(spec.InfoHash[:], entry.InfoHashV1)
		}
		if vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && entry.Manifest != nil && len(entry.Manifest.PublicTrackers) > 0 {
			tiers := make([][]string, 0, len(entry.Manifest.PublicTrackers))
			for _, tr := range entry.Manifest.PublicTrackers {
				if tr != "" {
					tiers = append(tiers, []string{tr})
				}
			}
			spec.Trackers = tiers
		}
	}

	spec.Storage = store
	spec.DisallowDataDownload = false
	spec.DisallowDataUpload = false // Public Reciprocity Invariant: always upload reciprocally.

	client, plane := e.selectClient(vis)
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		spec.Trackers = nil
		token := ppcrypto.DeriveSwarmAuthToken(gctx.GroupSecret, v2Hash[:])
		if err := e.auth.RegisterSwarm(gctx.GroupID, v2Hash[:], token); err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("register stream auth token: %w", err)
		}
	}

	t, _, err := client.AddTorrentSpec(spec)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("add stream torrent spec: %w", err)
	}

	var v1Hash metainfo.Hash
	hasV1 := false
	if vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && len(entry.InfoHashV1) == 20 {
		copy(v1Hash[:], entry.InfoHashV1)
		hasV1 = true
	}

	now := e.clock().UTC()
	as := &activeSwarm{
		engine:           e,
		groupID:          gctx.GroupID,
		infoHashV2:       v2Hash,
		infoHashV1:       v1Hash,
		hasV1:            hasV1,
		visibility:       vis,
		clientPlane:      plane,
		isStreamCache:    true,
		streamCacheDir:   cacheDir,
		streamReaders:    1,
		lastStreamAccess: now,
		torrent:          t,
		storage:          store,
	}

	// Re-check under lock in case a concurrent HTTP Range request raced to create the same swarm.
	e.mu.Lock()
	if existing, ok := e.swarms[key]; ok {
		existing.streamReaders++
		existing.lastStreamAccess = now
		e.mu.Unlock()
		if existing.torrent != t {
			t.Drop()
			_ = store.Close()
		}
		for _, ep := range entry.BootstrapPeers {
			_ = e.injectPeerIntoSwarm(ctx, gctx, existing, ep)
		}
		return existing, nil
	}
	e.swarms[key] = as
	pending := append([]PeerEndpoint(nil), e.pendingPeers[key]...)
	delete(e.pendingPeers, key)
	pubFn := e.publishPEX
	e.mu.Unlock()

	for _, ep := range pending {
		_ = e.injectPeerIntoSwarm(ctx, gctx, as, ep)
	}
	for _, ep := range entry.BootstrapPeers {
		_ = e.injectPeerIntoSwarm(ctx, gctx, as, ep)
	}

	if pubFn != nil {
		_ = pubFn(ctx, gctx.GroupID, v2Hash[:], e.directAddrsForVisibility(vis), false)
	}
	return as, nil
}

func (e *SwarmEngine) releaseStreamReader(as *activeSwarm, plan *StreamPiecePlan) {
	if as == nil {
		return
	}
	e.mu.Lock()
	if as.streamReaders > 0 {
		as.streamReaders--
	}
	remaining := as.streamReaders
	as.lastStreamAccess = e.clock().UTC()
	isStreamCache := as.isStreamCache
	e.mu.Unlock()

	// If no active readers remain on an ephemeral stream_cache swarm, relax explicit Head/Tail
	// priorities so idle streams stop pulling unnecessary pieces while waiting for TTL eviction.
	if remaining == 0 && isStreamCache && plan != nil && as.torrent != nil && as.torrent.Info() != nil {
		for i := plan.File.Begin; i < plan.File.End; i++ {
			as.torrent.Piece(i).SetPriority(torrent.PiecePriorityNone)
		}
	}
}

// CleanStreamCache drops idle ephemeral stream_cache swarms that have exceeded maxAge or push
// total stream_cache disk usage over maxBytes (evicting least-recently-accessed idle swarms first).
// Never evicts swarms with active stream readers, ShareMounts, or collective group_pool leases.
func (e *SwarmEngine) CleanStreamCache(ctx context.Context, maxAge time.Duration, maxBytes uint64) (reclaimedBytes uint64, evictedSwarms int, err error) {
	now := e.clock().UTC()

	// M28.1: a Debrid swarm whose last file was closed or failed keeps its sparse spill
	// file and per-torrent directory alive with no stream to serve. Reclaiming it here
	// makes the reclamation idempotent and keeps the byte budget honest.
	reclaimedBytes += e.reclaimDeadDebridSwarms()

	type cacheCandidate struct {
		key        string
		groupID    string
		infoHashV2 []byte
		dir        string
		lastAccess time.Time
		sizeBytes  uint64
		expired    bool
		isExternal bool
		isDebrid   bool
		debrid     *debridStream
	}

	e.mu.RLock()
	var idle []cacheCandidate
	var totalBytes uint64
	for k, as := range e.swarms {
		if !as.isStreamCache {
			continue
		}
		dirBytes := dirSizeBytes(as.streamCacheDir)
		totalBytes += dirBytes
		if as.streamReaders > 0 {
			continue
		}
		expired := maxAge > 0 && now.Sub(as.lastStreamAccess) >= maxAge
		idle = append(idle, cacheCandidate{
			key:        k,
			groupID:    as.groupID,
			infoHashV2: append([]byte(nil), as.infoHashV2[:]...),
			dir:        as.streamCacheDir,
			lastAccess: as.lastStreamAccess,
			sizeBytes:  dirBytes,
			expired:    expired,
		})
	}
	for k, es := range e.externalSwarms {
		dirBytes := dirSizeBytes(es.streamCacheDir)
		totalBytes += dirBytes
		if es.streamReaders > 0 {
			continue
		}
		expired := maxAge > 0 && now.Sub(es.lastStreamAccess) >= maxAge
		idle = append(idle, cacheCandidate{
			key:        k,
			dir:        es.streamCacheDir,
			lastAccess: es.lastStreamAccess,
			sizeBytes:  dirBytes,
			expired:    expired,
			isExternal: true,
		})
	}
	// Debrid per-torrent spill files are sparse and live one level above the per-file
	// directories, so they must be counted explicitly with allocated bytes (M28.1).
	debridSpillBytes := uint64(0)
	{
		seenSwarms := make(map[*debridSwarm]struct{}, len(e.debridSwarms))
		for _, swarm := range e.debridSwarms {
			if swarm == nil {
				continue
			}
			if _, ok := seenSwarms[swarm]; ok {
				continue
			}
			seenSwarms[swarm] = struct{}{}
			if swarm.spillPath == "" {
				continue
			}
			debridSpillBytes += fsutil.AllocatedFileBytes(swarm.spillPath)
		}
		totalBytes += debridSpillBytes
	}
	for _, stream := range e.debridStreamsSnapshotLocked() {
		if stream == nil || stream.cacheDir == "" {
			continue
		}
		dirBytes := fsutil.AllocatedDirBytes(stream.cacheDir)
		totalBytes += dirBytes
		if stream.activeReaders() > 0 {
			continue
		}
		// A retained source cache must keep seeding after the last local reader
		// until the source retention deadline; the entry is still counted against
		// the byte budget so other idle entries are evicted first.
		if e.debridSourceRetainedReadLocked(stream.requestKey, now) {
			continue
		}
		expired := maxAge > 0 && now.Sub(stream.lastAccessTime()) >= maxAge
		idle = append(idle, cacheCandidate{
			key:        stream.transferID,
			dir:        stream.cacheDir,
			lastAccess: stream.lastAccessTime(),
			sizeBytes:  dirBytes,
			expired:    expired,
			isDebrid:   true,
			debrid:     stream,
		})
	}
	e.mu.RUnlock()

	sort.Slice(idle, func(i, j int) bool {
		if idle[i].expired != idle[j].expired {
			return idle[i].expired
		}
		return idle[i].lastAccess.Before(idle[j].lastAccess)
	})

	var errs []error
	for _, c := range idle {
		if ctx.Err() != nil {
			return reclaimedBytes, evictedSwarms, ctx.Err()
		}
		overBudget := maxBytes > 0 && totalBytes > maxBytes
		if !c.expired && !overBudget {
			break
		}

		if c.isExternal {
			// Milestone 19.1: never reclaim a stream-cache directory while a verified
			// fill is being linked/promoted from it; the next pass retries.
			if !e.waitPromotionClaim(ctx, c.dir, 2*time.Second) {
				continue
			}
			e.mu.Lock()
			es, ok := e.externalSwarms[c.key]
			if !ok || es.streamReaders > 0 {
				e.mu.Unlock()
				continue
			}
			delete(e.externalSwarms, c.key)
			e.deleteExternalAliasesLocked(c.key)
			es.closing = true
			e.markExternalClosingLocked(es)
			e.mu.Unlock()

			e.completeExternalTransfers(es)
			if es.ownsTorrent {
				_, _, terr := e.teardownExternalSwarm(ctx, es, true)
				if terr != nil {
					errs = append(errs, terr)
				}
			}
			e.mu.Lock()
			e.clearExternalClosingLocked(es)
			e.mu.Unlock()
			reclaimedBytes += c.sizeBytes
			if totalBytes >= c.sizeBytes {
				totalBytes -= c.sizeBytes
			} else {
				totalBytes = 0
			}
			evictedSwarms++
			continue
		}

		if c.isDebrid {
			if c.debrid == nil || c.debrid.activeReaders() > 0 {
				continue
			}
			tombstones := debridSwarmTombstones(c.debrid.swarm)
			e.mu.Lock()
			e.markDebridClosingLocked(tombstones...)
			e.mu.Unlock()
			res, derr := e.dropDebridStream(ctx, c.key, teardownComplete, true)
			if derr != nil {
				errs = append(errs, derr)
			}
			e.mu.Lock()
			e.clearDebridClosingLocked(tombstones...)
			e.mu.Unlock()
			// The teardown also removes the per-torrent spill file when it was the last
			// file, so credit what was actually reclaimed (allocated bytes).
			reclaimed := c.sizeBytes
			if res.reclaimedBytes > reclaimed {
				reclaimed = res.reclaimedBytes
			}
			reclaimedBytes += reclaimed
			if totalBytes >= reclaimed {
				totalBytes -= reclaimed
			} else {
				totalBytes = 0
			}
			evictedSwarms++
			continue
		}

		// Re-verify streamReaders == 0 atomically before dropping.
		e.mu.Lock()
		as, ok := e.swarms[c.key]
		if !ok || !as.isStreamCache || as.streamReaders > 0 {
			e.mu.Unlock()
			continue
		}
		delete(e.swarms, c.key)
		delete(e.pendingPeers, c.key)
		e.mu.Unlock()

		if as.visibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
			e.auth.UnregisterSwarm(c.groupID, c.infoHashV2)
		}
		as.torrent.Drop()
		if as.storage != nil {
			if cerr := as.storage.Close(); cerr != nil {
				errs = append(errs, cerr)
			}
		}
		if c.dir != "" {
			if rerr := os.RemoveAll(c.dir); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				errs = append(errs, rerr)
			}
		}
		e.completeGroupTransfer(c.groupID, c.infoHashV2)
		reclaimedBytes += c.sizeBytes
		if totalBytes >= c.sizeBytes {
			totalBytes -= c.sizeBytes
		} else {
			totalBytes = 0
		}
		evictedSwarms++
	}

	if evictedSwarms > 0 {
		e.triggerLibrarySeedReconcile()
	}
	return reclaimedBytes, evictedSwarms, errors.Join(errs...)
}

type streamReadSeekCloser struct {
	torrent     *torrent.Torrent
	file        *torrent.File
	reader      torrent.Reader
	pieceLength int64
	numPieces   int
	initialPlan StreamPiecePlan
	fileOffset  int64
	fileLength  int64
	onClose     func(*StreamPiecePlan)
	observer    func(offset int64)

	closeOnce sync.Once
}

func (s *streamReadSeekCloser) Read(p []byte) (int, error) {
	n, err := s.reader.Read(p)
	if n > 0 && s.observer != nil {
		if pos, serr := s.reader.Seek(0, io.SeekCurrent); serr == nil {
			s.observer(pos)
		}
	}
	return n, err
}

func (s *streamReadSeekCloser) Seek(offset int64, whence int) (int64, error) {
	newPos, err := s.reader.Seek(offset, whence)
	if err != nil {
		return newPos, err
	}
	// Raise priority on the immediate piece at the new seek target and keep 2 MiB sliding read-ahead active.
	plan := ComputeStreamPiecePlan(s.fileOffset, s.fileLength, s.pieceLength, s.numPieces, newPos)
	if !plan.Readahead.Empty() && s.torrent != nil {
		s.torrent.Piece(plan.Readahead.Begin).SetPriority(torrent.PiecePriorityNow)
		for i := plan.Readahead.Begin + 1; i < plan.Readahead.End; i++ {
			s.torrent.Piece(i).SetPriority(torrent.PiecePriorityReadahead)
		}
	}
	if s.observer != nil {
		s.observer(newPos)
	}
	return newPos, nil
}

func (s *streamReadSeekCloser) Close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.reader.Close()
		if s.onClose != nil {
			s.onClose(&s.initialPlan)
		}
	})
	return err
}

func applyInitialStreamPriorities(t *torrent.Torrent, plan StreamPiecePlan) {
	// Apply Tail (High) before Head (Now) so overlapping pieces on small files keep PiecePriorityNow.
	for i := plan.Readahead.Begin; i < plan.Readahead.End; i++ {
		t.Piece(i).SetPriority(torrent.PiecePriorityReadahead)
	}
	for i := plan.Tail.Begin; i < plan.Tail.End; i++ {
		t.Piece(i).SetPriority(torrent.PiecePriorityHigh)
	}
	for i := plan.Head.Begin; i < plan.Head.End; i++ {
		t.Piece(i).SetPriority(torrent.PiecePriorityNow)
	}
}

func findTorrentFile(t *torrent.Torrent, piecesRoot []byte, relativePath string) (*torrent.File, error) {
	cleanRel := path.Clean(strings.TrimPrefix(filepath.ToSlash(relativePath), "/"))
	var fallback *torrent.File
	for _, f := range t.Files() {
		fi := f.FileInfo()
		if fi.PiecesRoot.Ok {
			root := fi.PiecesRoot.Unwrap()
			if bytes.Equal(root[:], piecesRoot) {
				return f, nil
			}
		}
		fPath := path.Clean(strings.TrimPrefix(filepath.ToSlash(f.Path()), "/"))
		if fPath == cleanRel || path.Base(fPath) == cleanRel || strings.HasSuffix(fPath, "/"+cleanRel) {
			fallback = f
		}
	}
	if fallback != nil {
		return fallback, nil
	}
	return nil, fmt.Errorf("%w: pieces_root %s not found in torrent", ErrStreamNotFound, hex.EncodeToString(piecesRoot))
}

func openVerifiedLocalFile(localPath string, expectedSize int64) (*os.File, bool) {
	f, err := os.Open(localPath)
	if err != nil {
		return nil, false
	}
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || (expectedSize > 0 && st.Size() != expectedSize) {
		_ = f.Close()
		return nil, false
	}
	return f, true
}

func dirSizeBytes(dir string) uint64 {
	if dir == "" {
		return 0
	}
	var sum uint64
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil && info.Size() > 0 {
			sum += uint64(info.Size())
		}
		return nil
	})
	return sum
}

// reclaimDeadDebridSwarms removes Debrid swarms that no longer own any file stream
// (for example after every file failed or was closed) together with their per-torrent
// directory and sparse spill file. It is idempotent: a swarm already removed from the
// map is never revisited, and active swarms (open or reserved streams, or a teardown
// in progress) are skipped.
func (e *SwarmEngine) reclaimDeadDebridSwarms() uint64 {
	if e == nil {
		return 0
	}
	var (
		dead       []*debridSwarm
		deadHashes []string
	)
	e.mu.Lock()
	seen := make(map[*debridSwarm]struct{}, len(e.debridSwarms))
	for _, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		if _, ok := seen[swarm]; ok {
			continue
		}
		seen[swarm] = struct{}{}
		swarm.mu.Lock()
		empty := len(swarm.streams) == 0 && swarm.pendingOpens == 0 && !swarm.closed
		keys := make([]string, 0, len(swarm.keys))
		for key := range swarm.keys {
			keys = append(keys, key)
		}
		swarm.mu.Unlock()
		if !empty || e.debridClosingLocked(keys...) {
			continue
		}
		dead = append(dead, swarm)
		if len(keys) > 0 {
			deadHashes = append(deadHashes, keys[0])
		} else {
			deadHashes = append(deadHashes, "")
		}
	}
	for _, swarm := range dead {
		for key, candidate := range e.debridSwarms {
			if candidate == swarm {
				delete(e.debridSwarms, key)
			}
		}
		swarm.mu.Lock()
		swarm.closed = true
		swarm.mu.Unlock()
	}
	e.mu.Unlock()

	var reclaimed uint64
	for i, swarm := range dead {
		swarm.mu.Lock()
		t, st, dir := swarm.torrent, swarm.storage, swarm.cacheDir
		swarm.mu.Unlock()
		if t != nil {
			t.Drop()
		}
		if st != nil {
			_ = st.Close()
		}
		if dir != "" {
			reclaimed += fsutil.AllocatedDirBytes(dir)
			if err := os.RemoveAll(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
				e.logger.Warn("reclaim idle debrid swarm: remove cache dir",
					"event", "debrid_swarm_reclaim_failed", "err", err)
			}
		}
		e.logger.Info("reclaimed idle debrid swarm",
			"event", "debrid_swarm_reclaimed",
			"info_hash", deadHashes[i],
			"reclaimed_bytes", reclaimed,
		)
	}
	return reclaimed
}
