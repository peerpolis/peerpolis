package data

import (
	"context"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	torrentstorage "github.com/anacrolix/torrent/storage"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	defaultExternalInspectTimeout = 15 * time.Second
	externalInfoCacheTTL          = 10 * time.Minute
	externalInfoCacheMaxEntries   = 64
)

var (
	// ErrInvalidExternalTorrent indicates malformed or conflicting magnet_uri/info_hash inputs.
	ErrInvalidExternalTorrent = errors.New("external swarm: invalid magnet_uri or info_hash")
	// ErrInvalidFileIndex indicates a negative or out-of-range file_index for the resolved torrent.
	ErrInvalidFileIndex = errors.New("external swarm: invalid file_index")
	// ErrExternalStreamNotFound indicates no active external public stream matches the requested info_hash.
	ErrExternalStreamNotFound = errors.New("external swarm: stream not found")
	// ErrExternalInspectTimeout indicates BEP 9 metainfo resolution timed out before info arrived.
	ErrExternalInspectTimeout = errors.New("external swarm: metadata resolution timed out")
)

// ExternalTorrentRequest identifies a strictly public BitTorrent swarm by magnet URI and/or infohash.
type ExternalTorrentRequest struct {
	MagnetURI string
	InfoHash  string
	Trackers  []string
	Timeout   time.Duration
	// Metainfo is an optional hash-verified torrent metainfo blob (Milestone 18.1).
	// When set, InspectExternalTorrent resolves the file list locally from it
	// (no DHT/tracker/PEX lookup) and write-through caches it in the manifests
	// directory only after verification.
	Metainfo []byte
	// AudioOnly (Milestone 27) filters returned inspect files to supported audio
	// formats while retaining authentic canonical zero-based file_index entries.
	AudioOnly bool
	// AllowedFileIndices (Milestone 27) restricts active torrent pieces strictly to
	// the union of opened file_index and allowed_file_indices on selective streams.
	AllowedFileIndices []int
	// Provenance is the optional sanitized download source hint (Core M44).
	Provenance library.ProvenanceHint
}

// ExternalTorrentFile describes a single addressable file inside an external public torrent.
type ExternalTorrentFile struct {
	FileIndex int
	Path      string
	SizeBytes uint64
}

// ExternalTorrentInfo holds BEP 9 resolved metadata for an external public torrent.
type ExternalTorrentInfo struct {
	InfoHash       string
	TorrentName    string
	Files          []ExternalTorrentFile
	TotalFileCount int
	AudioFileCount int
	// Trackers are the deduplicated trackers attributable to this request plus
	// locally cached metainfo for the same info hash, in announce priority order.
	// Request-supplied trackers are included for client attribution even when
	// they were not merged into an existing live torrent. Operator-configured
	// fallback trackers are never included.
	Trackers []string
}

// ExternalSwarmStats reports connected peer telemetry for an external public torrent.
type ExternalSwarmStats struct {
	Seeders  uint32
	Leechers uint32
	Peers    uint32
}

// ExternalPublicStreamInfo summarizes an opened external public stream ready for HTTP Range delivery.
type ExternalPublicStreamInfo struct {
	InfoHash  string
	FileIndex int
	FilePath  string
	SizeBytes uint64
	MimeType  string
	Stats     ExternalSwarmStats
	// Milestone 19.1 pre-flight dedupe: true when the requested file is already
	// canonical library content; no public swarm or cache storage was created.
	ServedFromLibrary bool
	LibraryContentID  string
	LibraryPath       string
}

type externalSwarm struct {
	canonicalHash    string
	aliases          []string // lowercase hex infohash aliases (canonical + v1/v2/short)
	streamCacheDir   string
	ownsTorrent      bool
	streamReaders    int
	lastStreamAccess time.Time
	torrent          *torrent.Torrent
	storage          torrentstorage.ClientImplCloser
	// closing is set under SwarmEngine.mu once teardown starts; readers must not
	// touch the torrent afterwards and open paths must not resurrect the swarm.
	closing bool
	// closedFiles marks files whose file-transfer was explicitly closed while the
	// shared swarm was retained for sibling transfers/readers.
	closedFiles map[int]struct{}
	// Milestone 19.1: file indexes already promoted into the library (index -> content id).
	promotedFiles map[int]string
	// Milestone 27: selective discography allowlist when opened selectively.
	allowedFiles map[int]bool
	// Core M44: sanitized download source hint propagated to promotion.
	provenance library.ProvenanceHint
}

type externalInspect struct {
	shortHash metainfo.Hash
	torrent   *torrent.Torrent
	refs      int
	promoted  bool
}

type externalOpenCall struct {
	ready chan struct{}
	swarm *externalSwarm
	err   error
}

type cachedExternalInfo struct {
	infoBytes []byte
	storedAt  time.Time
}

type parsedExternalTorrent struct {
	spec *torrent.TorrentSpec
	// specTrackerTiers holds the source trackers attributable to the request
	// itself: magnet announce-list entries (origin "magnet") or metainfo announce
	// entries (origin "metainfo"). Trackers merged from locally cached metainfo are
	// kept separate in cachedMetainfoTrackerTiers so their origin stays accurate.
	// Both are sanitized by Milestone 17 tracker diagnostics.
	specTrackerTiers  [][]string
	specTrackerOrigin string
	// cachedMetainfoTrackerTiers holds trackers merged from locally cached metainfo
	// for the same info hash (origin "metainfo").
	cachedMetainfoTrackerTiers [][]string
	// suppressedFallbackTrackers holds the operator-configured fallback trackers
	// that were intentionally skipped because the request/metainfo already supplied
	// trackers. They are recorded as injected + not applied ("disabled") so the
	// operator can see why the fallback was skipped. Never applied to a torrent.
	suppressedFallbackTrackers []string
	// requestTrackers holds trackers supplied by the RPC request (`trackers`
	// field) after trimming and deduplication. They are deliberately kept out of
	// spec.Trackers: AddTorrentSpec merges spec trackers even when the torrent
	// already exists, so request trackers are applied only to a brand-new
	// external public swarm (see addExternalPublicTorrent). They are still
	// echoed in inspect responses so clients can attribute returned trackers.
	requestTrackers []string
	// fallbackTrackerTiers is populated only when the request and locally cached
	// metainfo supplied no trackers. It is applied to a brand-new publicClient
	// torrent, never merged into an existing (possibly group-owned) torrent, and
	// never returned by InspectExternalTorrent.
	fallbackTrackerTiers [][]string
	shortHash            metainfo.Hash
	hasV1                bool
	v1Hash               metainfo.Hash
	hasV2                bool
	v2Hash               infohash_v2.T
	requestedHash        string
}

// InspectExternalTorrent resolves BEP 9 metainfo (v1, v2, or hybrid) exclusively through
// publicClient without downloading payload pieces or opening disk storage.
// NEVER touches privateClient, GroupSecret, PrivatePEX, or private group catalogs.
func (e *SwarmEngine) InspectExternalTorrent(ctx context.Context, req ExternalTorrentRequest) (*ExternalTorrentInfo, error) {
	if len(req.Metainfo) > 0 {
		return e.inspectExternalTorrentFromMetainfo(req)
	}
	parsed, err := e.parseExternalTorrentSpec(req)
	if err != nil {
		return nil, err
	}

	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, errors.New("inspect external torrent: swarm engine closed")
	}
	if e.externalClosingLocked(parsed.requestedHash, parsed.shortHash.HexString()) {
		e.mu.RUnlock()
		return nil, ErrExternalStreamClosing
	}
	existingSwarm := e.lookupExternalSwarmLocked(parsed)
	e.mu.RUnlock()

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = defaultExternalInspectTimeout
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Fast-path: already active as an external public stream on publicClient.
	if existingSwarm != nil {
		_ = existingSwarm.torrent.MergeSpec(mergeOnlyPeersAndTrackers(parsed.spec))
		if err := waitExternalGotInfo(ctx, waitCtx, existingSwarm.torrent); err != nil {
			return nil, err
		}
		infoRes := e.extractExternalTorrentInfo(existingSwarm.torrent, filterResponseTrackers(responseTrackerTiers(parsed)), req.AudioOnly)
		return infoRes, nil
	}

	// Strictly route to publicClient with DeferStorageOpen + DisallowDataDownload so zero payload
	// blocks are ever requested or written to disk, while never disabling publicClient upload reciprocity.
	spec := cloneExternalSpec(parsed.spec)
	spec.DeferStorageOpen = true
	spec.DisallowDataDownload = true
	spec.DisallowDataUpload = false

	var (
		t   *torrent.Torrent
		ins *externalInspect
	)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errors.New("inspect external torrent: swarm engine closed")
	}
	if activeIns, ok := e.externalInspects[parsed.shortHash]; ok && !activeIns.promoted {
		activeIns.refs++
		ins = activeIns
		t = activeIns.torrent
		e.mu.Unlock()
		_ = t.MergeSpec(mergeOnlyPeersAndTrackers(spec))
	} else {
		e.mu.Unlock()
		var isNew bool
		t, isNew, err = e.addExternalPublicTorrent(spec, parsed)
		if err != nil {
			return nil, fmt.Errorf("inspect external torrent: add torrent spec: %w", err)
		}
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			if isNew {
				t.Drop()
			}
			return nil, errors.New("inspect external torrent: swarm engine closed")
		}
		if isNew {
			if prev, exists := e.externalInspects[parsed.shortHash]; exists && !prev.promoted && prev.torrent == t {
				prev.refs++
				ins = prev
			} else {
				ins = &externalInspect{
					shortHash: parsed.shortHash,
					torrent:   t,
					refs:      1,
				}
				e.externalInspects[parsed.shortHash] = ins
			}
		} else if activeIns, ok := e.externalInspects[parsed.shortHash]; ok && !activeIns.promoted && activeIns.torrent == t {
			// Another goroutine created this temporary inspect torrent concurrently; ref-count it.
			activeIns.refs++
			ins = activeIns
		}
		// If !isNew and not in externalInspects, this torrent already belongs to another active
		// publicClient swarm (e.g. a group PUBLIC_OPEN/HYBRID_RECIPROCAL share); leave ins == nil
		// so we never drop it.
		e.mu.Unlock()
	}

	defer func() {
		if ins == nil {
			return
		}
		var shouldDrop bool
		e.mu.Lock()
		ins.refs--
		if ins.refs <= 0 && !ins.promoted {
			if cur, ok := e.externalInspects[ins.shortHash]; ok && cur == ins {
				delete(e.externalInspects, ins.shortHash)
			}
			shouldDrop = true
		}
		e.mu.Unlock()
		if shouldDrop {
			ins.torrent.Drop()
		}
	}()

	if err := waitExternalGotInfo(ctx, waitCtx, t); err != nil {
		return nil, err
	}

	res := e.extractExternalTorrentInfo(t, filterResponseTrackers(responseTrackerTiers(parsed)), req.AudioOnly)
	e.logger.Debug("inspected external public torrent",
		"info_hash", res.InfoHash,
		"name", res.TorrentName,
		"files", len(res.Files),
		"trackers", len(res.Trackers),
		"plane", "public",
	)
	return res, nil
}

// inspectExternalTorrentFromMetainfo resolves an external torrent exclusively from
// a caller-supplied, hash-verified metainfo blob. It never touches the network,
// never registers a torrent, and writes the blob to the manifests cache only
// after full verification so a later OpenDebridPublicStream can ingest offline.
func (e *SwarmEngine) inspectExternalTorrentFromMetainfo(req ExternalTorrentRequest) (*ExternalTorrentInfo, error) {
	if e == nil {
		return nil, errors.New("inspect external torrent: swarm engine is nil")
	}
	verified, err := e.VerifyMetaInfoFiles(req.Metainfo, req.InfoHash)
	if err != nil {
		return nil, err
	}
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		return nil, errors.New("inspect external torrent: swarm engine closed")
	}
	if err := e.saveVerifiedMetaInfoAliases(verified.InfoHash, req.Metainfo); err != nil {
		e.logger.Warn("persist verified inspect metainfo failed", "info_hash", verified.InfoHash, "err", err)
	}
	rawFiles := make([]ExternalTorrentFile, 0, len(verified.Files))
	for _, f := range verified.Files {
		rawFiles = append(rawFiles, ExternalTorrentFile{
			FileIndex: int(f.Index),
			Path:      f.Path,
			SizeBytes: f.SizeBytes,
		})
	}
	files, totalCount, audioCount := filterInspectTorrentFiles(rawFiles, req.AudioOnly)
	e.logger.Debug("inspected external torrent from verified metainfo",
		"info_hash", verified.InfoHash,
		"files", len(files),
		"total_files", totalCount,
		"audio_files", audioCount,
		"plane", "public",
	)
	return &ExternalTorrentInfo{
		InfoHash:       verified.InfoHash,
		TorrentName:    verified.Name,
		Files:          files,
		TotalFileCount: totalCount,
		AudioFileCount: audioCount,
		Trackers:       nil,
	}, nil
}

// OpenExternalPublicStream joins an external torrent exclusively on publicClient (with NoUpload: false
// permanently enforced for public BitTorrent reciprocity), writes ephemeral blocks into
// storage/stream_cache/external/, and prioritizes Head (512 KiB) + Tail (128 KiB) + 2 MiB sequential
// read-ahead for fileIndex. NEVER touches privateClient, GroupSecret, or private group catalogs.
func (e *SwarmEngine) OpenExternalPublicStream(
	ctx context.Context,
	req ExternalTorrentRequest,
	fileIndex int,
) (out *ExternalPublicStreamInfo, retErr error) {
	if fileIndex < 0 {
		return nil, fmt.Errorf("%w: negative file_index %d", ErrInvalidFileIndex, fileIndex)
	}
	if err := e.EgressAllowed(); err != nil {
		return nil, err
	}
	parsed, err := e.parseExternalTorrentSpec(req)
	if err != nil {
		return nil, err
	}
	// Milestone 19.1 pre-flight dedupe: when hash-verified metainfo is already cached,
	// answer from the unified library before creating stream-cache storage or joining
	// the public swarm. This avoids both provider work and public payload transfer.
	if hit, ok := e.libraryHitForFile(ctx, parsed, fileIndex); ok {
		hashes := []string{parsed.requestedHash}
		if parsed.hasV1 {
			hashes = append(hashes, parsed.v1Hash.HexString())
		}
		if parsed.hasV2 {
			hashes = append(hashes, parsed.v2Hash.HexString())
		}
		e.recordLibraryHit(hashes, fileIndex, hit)
		e.recordPreflightDedupe(hit.SizeBytes)
		e.logger.Info("fill served from library",
			"event", "library_dedupe_hit", "plane", "external",
			"info_hash", parsed.requestedHash, "file_index", fileIndex,
			"content_id", hit.ContentID, "rel_path", hit.FilePath, "bytes", hit.SizeBytes)
		return &ExternalPublicStreamInfo{
			InfoHash:          parsed.requestedHash,
			FileIndex:         fileIndex,
			FilePath:          hit.FilePath,
			SizeBytes:         hit.SizeBytes,
			MimeType:          hit.MimeType,
			ServedFromLibrary: true,
			LibraryContentID:  hit.ContentID,
			LibraryPath:       hit.AbsPath,
		}, nil
	}

	// Core M44: a library-backed seeder may already own this torrent on publicClient.
	// Suspend it first so the ephemeral streaming swarm can create its writable cache.
	suspendHashes := []string{parsed.requestedHash, parsed.shortHash.HexString()}
	if parsed.hasV1 {
		suspendHashes = append(suspendHashes, parsed.v1Hash.HexString())
	}
	if parsed.hasV2 {
		suspendHashes = append(suspendHashes, parsed.v2Hash.HexString())
	}
	e.suspendLibrarySeedMount(ctx, suspendHashes...)

	openKey := strings.ToLower(strings.TrimSpace(parsed.requestedHash))
	if openKey == "" {
		openKey = parsed.shortHash.HexString()
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errors.New("open external public stream: swarm engine closed")
	}
	if e.externalClosingLocked(parsed.requestedHash, parsed.shortHash.HexString()) {
		e.mu.Unlock()
		return nil, ErrExternalStreamClosing
	}
	existing := e.lookupExternalSwarmLocked(parsed)
	if existing != nil {
		if existing.closing {
			e.mu.Unlock()
			return nil, ErrExternalStreamClosing
		}
		existing.lastStreamAccess = e.clock().UTC()
		if req.Provenance != (library.ProvenanceHint{}) {
			existing.provenance = req.Provenance
		}
		recordSelectiveAllowlistLocked(existing, fileIndex, req.AllowedFileIndices)
		e.mu.Unlock()
		_ = existing.torrent.MergeSpec(mergeOnlyPeersAndTrackers(parsed.spec))
		return e.prepareExternalStreamInfo(ctx, existing, fileIndex, false)
	}

	// Core M43: coalesce concurrent opens for the same info-hash behind a single
	// flight creator so only one goroutine ever creates or owns the cache directory.
	if call, ok := e.openingExternal[openKey]; ok {
		e.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-call.ready:
		}
		if call.err != nil {
			return nil, call.err
		}
		es := call.swarm
		if es == nil {
			return nil, fmt.Errorf("%w: %s", ErrExternalStreamNotFound, parsed.requestedHash)
		}
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return nil, errors.New("open external public stream: swarm engine closed")
		}
		if es.closing || e.externalClosingLocked(es.canonicalHash, parsed.requestedHash, parsed.shortHash.HexString()) {
			e.mu.Unlock()
			return nil, ErrExternalStreamClosing
		}
		es.lastStreamAccess = e.clock().UTC()
		if req.Provenance != (library.ProvenanceHint{}) {
			es.provenance = req.Provenance
		}
		recordSelectiveAllowlistLocked(es, fileIndex, req.AllowedFileIndices)
		e.mu.Unlock()
		_ = es.torrent.MergeSpec(mergeOnlyPeersAndTrackers(parsed.spec))
		return e.prepareExternalStreamInfo(ctx, es, fileIndex, false)
	}
	call := &externalOpenCall{ready: make(chan struct{})}
	if e.openingExternal == nil {
		e.openingExternal = make(map[string]*externalOpenCall)
	}
	e.openingExternal[openKey] = call
	callClosed := false
	defer func() {
		if callClosed {
			return
		}
		e.mu.Lock()
		if e.openingExternal[openKey] == call {
			delete(e.openingExternal, openKey)
		}
		e.mu.Unlock()
		if retErr != nil {
			call.err = retErr
		} else {
			call.err = errors.New("open external public stream: aborted")
		}
		close(call.ready)
	}()

	// If an InspectExternalTorrent is currently running for the same short infohash, promote it
	// seamlessly so we don't drop the in-flight connection or open duplicate storage.
	var promotedIns *externalInspect
	if ins, ok := e.externalInspects[parsed.shortHash]; ok && !ins.promoted {
		ins.promoted = true
		delete(e.externalInspects, parsed.shortHash)
		promotedIns = ins
	}
	cachedInfo, hasCachedInfo := e.getCachedExternalInfoLocked(parsed)
	e.mu.Unlock()

	cacheDir := filepath.Join(e.streamCacheDir, "external", parsed.requestedHash)
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		if promotedIns != nil {
			promotedIns.torrent.Drop()
		}
		return nil, fmt.Errorf("open external public stream: create stream_cache dir: %w", err)
	}
	store := newExternalStreamStorage(cacheDir)
	ownsCacheDir := true

	var (
		t           *torrent.Torrent
		ownsTorrent bool
	)
	cleanupOwned := func(dropTorrent bool) {
		if dropTorrent && ownsTorrent && t != nil {
			t.Drop()
		}
		if store != nil {
			_ = store.Close()
			store = nil
		}
		if ownsCacheDir && cacheDir != "" {
			_ = os.RemoveAll(cacheDir)
			cacheDir = ""
		}
		ownsCacheDir = false
	}

	if promotedIns != nil {
		t = promotedIns.torrent
		ownsTorrent = true
		_ = t.MergeSpec(mergeOnlyPeersAndTrackers(parsed.spec))
		if err := waitExternalGotInfo(ctx, ctx, t); err != nil {
			cleanupOwned(true)
			return nil, err
		}
		if err := t.OpenStorage(ctx, store); err != nil {
			cleanupOwned(true)
			return nil, fmt.Errorf("open external public stream: open deferred storage: %w", err)
		}
		t.AllowDataDownload()
		t.AllowDataUpload()
	} else {
		spec := cloneExternalSpec(parsed.spec)
		if hasCachedInfo {
			spec.InfoBytes = cachedInfo
		}
		spec.Storage = store
		spec.DeferStorageOpen = false
		spec.DisallowDataDownload = false
		spec.DisallowDataUpload = false // NON-NEGOTIABLE: Public Reciprocity Principle

		var isNew bool
		t, isNew, err = e.addExternalPublicTorrent(spec, parsed)
		if err != nil {
			cleanupOwned(false)
			return nil, fmt.Errorf("open external public stream: add torrent spec: %w", err)
		}
		ownsTorrent = isNew
		if !isNew {
			// Torrent already exists on publicClient (e.g. active public/hybrid group share);
			// release the unused cache storage and never take ownership of dropping the torrent.
			// Never remove cacheDir on a non-new torrent: another owner may be using it.
			_ = store.Close()
			store = nil
			ownsCacheDir = false
			cacheDir = ""
		}
		if err := waitExternalGotInfo(ctx, ctx, t); err != nil {
			if ownsTorrent {
				cleanupOwned(true)
			}
			return nil, err
		}
	}

	// Validate fileIndex before registering a brand-new external swarm so bad indices don't leak cache entries.
	files := t.Files()
	if fileIndex < 0 || fileIndex >= len(files) || isPaddingFile(files[fileIndex]) {
		if ownsTorrent {
			cleanupOwned(true)
		}
		return nil, fmt.Errorf("%w: file_index %d out of range [0, %d)", ErrInvalidFileIndex, fileIndex, len(files))
	}

	canonHash, aliases := canonicalExternalHashes(t)
	now := e.clock().UTC()
	candidate := &externalSwarm{
		canonicalHash:    canonHash,
		aliases:          append([]string(nil), aliases...),
		streamCacheDir:   cacheDir,
		ownsTorrent:      ownsTorrent,
		lastStreamAccess: now,
		torrent:          t,
		storage:          store,
		promotedFiles:    make(map[int]string),
		allowedFiles:     make(map[int]bool),
		provenance:       req.Provenance,
	}
	recordSelectiveAllowlistLocked(candidate, fileIndex, req.AllowedFileIndices)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		if ownsTorrent {
			cleanupOwned(true)
		}
		return nil, errors.New("open external public stream: swarm engine closed")
	}
	if e.externalClosingLocked(canonHash, parsed.requestedHash, parsed.shortHash.HexString()) {
		e.mu.Unlock()
		if ownsTorrent {
			cleanupOwned(true)
		}
		return nil, ErrExternalStreamClosing
	}
	if prev, exists := e.externalSwarms[canonHash]; exists {
		if prev.closing {
			e.mu.Unlock()
			if prev.torrent != t && ownsTorrent {
				// Never remove cacheDir here: the existing swarm may own the same directory.
				ownsCacheDir = false
				cleanupOwned(true)
			} else if store != nil {
				ownsCacheDir = false
				_ = store.Close()
				store = nil
			}
			return nil, ErrExternalStreamClosing
		}
		prev.lastStreamAccess = now
		if req.Provenance != (library.ProvenanceHint{}) {
			prev.provenance = req.Provenance
		}
		recordSelectiveAllowlistLocked(prev, fileIndex, req.AllowedFileIndices)
		e.mu.Unlock()
		if prev.torrent != t && ownsTorrent {
			// Never remove cacheDir here: the existing swarm may own the same directory.
			ownsCacheDir = false
			cleanupOwned(true)
		} else if store != nil {
			ownsCacheDir = false
			_ = store.Close()
			store = nil
		}
		_ = prev.torrent.MergeSpec(mergeOnlyPeersAndTrackers(parsed.spec))
		return e.prepareExternalStreamInfo(ctx, prev, fileIndex, false)
	}
	e.externalSwarms[canonHash] = candidate
	for _, a := range aliases {
		e.externalAliases[a] = canonHash
	}
	e.cacheExternalInfoLocked(t)
	call.swarm = candidate
	if e.openingExternal[openKey] == call {
		delete(e.openingExternal, openKey)
	}
	e.mu.Unlock()
	callClosed = true
	close(call.ready)

	return e.prepareExternalStreamInfo(ctx, candidate, fileIndex, hasCachedInfo, parsed.spec)
}

func (e *SwarmEngine) prepareExternalStreamInfo(
	ctx context.Context,
	es *externalSwarm,
	fileIndex int,
	retriggerPeers bool,
	extraSpecs ...*torrent.TorrentSpec,
) (*ExternalPublicStreamInfo, error) {
	e.mu.RLock()
	closing := es.closing
	_, fileClosed := es.closedFiles[fileIndex]
	canonicalHash := es.canonicalHash
	e.mu.RUnlock()
	if closing || fileClosed {
		return nil, fmt.Errorf("%w: %s", ErrExternalStreamNotFound, canonicalHash)
	}
	if err := waitExternalGotInfo(ctx, ctx, es.torrent); err != nil {
		return nil, err
	}

	files := es.torrent.Files()
	if fileIndex < 0 || fileIndex >= len(files) || isPaddingFile(files[fileIndex]) {
		return nil, fmt.Errorf("%w: file_index %d out of range [0, %d)", ErrInvalidFileIndex, fileIndex, len(files))
	}

	tf := files[fileIndex]
	info := es.torrent.Info()
	e.enforceSelectiveSwarmPieceIsolation(es, files, info)
	plan := ComputeStreamPiecePlan(tf.Offset(), tf.Length(), info.PieceLength, info.NumPieces(), 0)
	applyInitialStreamPriorities(es.torrent, plan)

	// When InfoBytes came from externalInfoCache, MergeSpec initially saw empty piece priorities;
	// re-merging peer hints after applying priorities ensures immediate outbound connection attempts.
	if retriggerPeers && len(extraSpecs) > 0 && extraSpecs[0] != nil {
		_ = es.torrent.MergeSpec(mergeOnlyPeersAndTrackers(extraSpecs[0]))
	}
	if info.HasV2() {
		go watchV2PieceLayerHashes(es.torrent)
	}
	e.registerExternalTransfer(es, es.torrent, tf, fileIndex)

	filePath := externalFileDisplayPath(tf)
	mimeType := indexer.DetectMimeType(path.Base(filePath))
	ts := es.torrent.Stats()
	seeders := max(ts.ConnectedSeeders, 0)
	peers := max(ts.ActivePeers, 0)
	leechers := max(peers-seeders, 0)

	e.logger.Info("opened external public stream",
		"info_hash", es.canonicalHash,
		"file_index", fileIndex,
		"file_path", filePath,
		"size_bytes", tf.Length(),
		"plane", "public",
		"no_upload", e.publicNoUpload,
	)

	return &ExternalPublicStreamInfo{
		InfoHash:  es.canonicalHash,
		FileIndex: fileIndex,
		FilePath:  filePath,
		SizeBytes: uint64(max(tf.Length(), 0)),
		MimeType:  mimeType,
		Stats: ExternalSwarmStats{
			Seeders:  uint32(seeders),
			Leechers: uint32(leechers),
			Peers:    uint32(peers),
		},
	}, nil
}

// OpenExternalStreamReader returns a seekable sequential reader backed by publicClient and
// storage/stream_cache/external/ for an external public torrent previously opened via
// OpenExternalPublicStream.
func (e *SwarmEngine) OpenExternalStreamReader(
	ctx context.Context,
	infoHashHex string,
	fileIndex int,
) (io.ReadSeekCloser, FileMeta, error) {
	normHash := strings.ToLower(strings.TrimSpace(infoHashHex))
	if len(normHash) != 40 && len(normHash) != 64 {
		return nil, FileMeta{}, fmt.Errorf("%w: info_hash must be 40-char or 64-char hex", ErrInvalidExternalTorrent)
	}
	if _, err := hex.DecodeString(normHash); err != nil {
		return nil, FileMeta{}, fmt.Errorf("%w: invalid hex info_hash", ErrInvalidExternalTorrent)
	}
	if fileIndex < 0 {
		return nil, FileMeta{}, fmt.Errorf("%w: negative file_index %d", ErrInvalidFileIndex, fileIndex)
	}

	// Milestone 19.1: a deduped fill is served directly from the canonical library file.
	if hit, ok := e.lookupLibraryHit(normHash, fileIndex); ok {
		if f, fok := openVerifiedLocalFile(hit.AbsPath, int64(hit.SizeBytes)); fok {
			fileName := path.Base(hit.FilePath)
			if fileName == "" || fileName == "." || fileName == "/" {
				fileName = path.Base(hit.AbsPath)
			}
			return f, FileMeta{
				RelativePath: hit.FilePath,
				FileName:     fileName,
				SizeBytes:    int64(hit.SizeBytes),
				MimeType:     hit.MimeType,
				ModTime:      e.clock().UTC(),
				Visibility:   pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
				Source:       "library",
			}, nil
		}
	}

	// Active Debrid transfers are served first from their immediate HTTPS-backed block cache; the
	// loopback Range URL is the same /stream/external/{info_hash}/{file_index} endpoint.
	if stream := e.lookupDebridStreamByHash(normHash, fileIndex); stream != nil {
		stream.touch()
		reader, meta, err := stream.OpenReader(ctx)
		if err != nil {
			return nil, FileMeta{}, err
		}
		return reader, meta, nil
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, FileMeta{}, errors.New("open external stream reader: swarm engine closed")
	}
	canonKey := normHash
	if mapped, ok := e.externalAliases[normHash]; ok {
		canonKey = mapped
	}
	es, ok := e.externalSwarms[canonKey]
	if !ok {
		e.mu.Unlock()
		return nil, FileMeta{}, fmt.Errorf("%w: %s", ErrExternalStreamNotFound, normHash)
	}
	if es.closing || e.externalClosingLocked(canonKey, normHash) {
		e.mu.Unlock()
		return nil, FileMeta{}, fmt.Errorf("%w: %s", ErrExternalStreamNotFound, normHash)
	}
	if _, closed := es.closedFiles[fileIndex]; closed {
		e.mu.Unlock()
		return nil, FileMeta{}, fmt.Errorf("%w: file %d was closed", ErrExternalStreamNotFound, fileIndex)
	}
	es.streamReaders++
	es.lastStreamAccess = e.clock().UTC()
	e.mu.Unlock()

	releaseOnErr := true
	defer func() {
		if releaseOnErr {
			e.releaseExternalStreamReader(es, nil)
		}
	}()

	if err := waitExternalGotInfo(ctx, ctx, es.torrent); err != nil {
		return nil, FileMeta{}, err
	}
	e.mu.RLock()
	closing := es.closing
	e.mu.RUnlock()
	if closing || es.torrent == nil {
		return nil, FileMeta{}, ErrExternalStreamClosing
	}

	files := es.torrent.Files()
	if fileIndex < 0 || fileIndex >= len(files) || isPaddingFile(files[fileIndex]) {
		return nil, FileMeta{}, fmt.Errorf("%w: file_index %d out of range [0, %d)", ErrInvalidFileIndex, fileIndex, len(files))
	}

	tf := files[fileIndex]
	info := es.torrent.Info()
	e.enforceSelectiveSwarmPieceIsolation(es, files, info)
	plan := ComputeStreamPiecePlan(tf.Offset(), tf.Length(), info.PieceLength, info.NumPieces(), 0)
	applyInitialStreamPriorities(es.torrent, plan)
	if info.HasV2() {
		go watchV2PieceLayerHashes(es.torrent)
	}

	tr := tf.NewReader()
	tr.SetContext(ctx)
	tr.SetResponsive()
	tr.SetReadahead(StreamReadaheadBytes)

	filePath := externalFileDisplayPath(tf)
	fileName := path.Base(filePath)
	mimeType := indexer.DetectMimeType(fileName)

	meta := FileMeta{
		RelativePath: filePath,
		FileName:     fileName,
		SizeBytes:    tf.Length(),
		MimeType:     mimeType,
		ModTime:      e.clock().UTC(),
		Visibility:   pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		Source:       "stream_cache",
	}

	releaseOnErr = false
	transferID := e.registerExternalTransfer(es, es.torrent, tf, fileIndex)
	if transferID != "" {
		e.markTransferStreaming(transferID)
	}
	return &streamReadSeekCloser{
		torrent:     es.torrent,
		file:        tf,
		reader:      tr,
		pieceLength: info.PieceLength,
		numPieces:   info.NumPieces(),
		initialPlan: plan,
		fileOffset:  tf.Offset(),
		fileLength:  tf.Length(),
		onClose: func(p *StreamPiecePlan) {
			e.releaseExternalStreamReader(es, p)
		},
		observer: func(offset int64) {
			if e.transfers != nil && transferID != "" {
				e.transfers.SetReadOffset(transferID, offset)
			}
		},
	}, meta, nil
}

func (e *SwarmEngine) releaseExternalStreamReader(es *externalSwarm, plan *StreamPiecePlan) {
	if es == nil {
		return
	}
	e.mu.Lock()
	if es.streamReaders > 0 {
		es.streamReaders--
	}
	remaining := es.streamReaders
	es.lastStreamAccess = e.clock().UTC()
	owns := es.ownsTorrent
	closing := es.closing
	e.mu.Unlock()

	if closing {
		return
	}
	// Milestone 19.1: once the last local reader closes, queue any fully verified
	// files for library promotion without blocking the reader-close path.
	if remaining == 0 && !es.closing {
		e.enqueueCompletedExternalFiles(es)
	}
	if remaining == 0 && owns && plan != nil && es.torrent != nil && es.torrent.Info() != nil {
		for i := plan.File.Begin; i < plan.File.End; i++ {
			es.torrent.Piece(i).SetPriority(torrent.PiecePriorityNone)
		}
	}
}

func (e *SwarmEngine) deleteExternalAliasesLocked(canonicalKey string) {
	for alias, target := range e.externalAliases {
		if target == canonicalKey {
			delete(e.externalAliases, alias)
		}
	}
}

func (e *SwarmEngine) lookupExternalSwarmLocked(parsed *parsedExternalTorrent) *externalSwarm {
	candidates := []string{parsed.requestedHash}
	if parsed.hasV2 {
		candidates = append(candidates, parsed.v2Hash.HexString(), parsed.v2Hash.ToShort().HexString())
	}
	if parsed.hasV1 {
		candidates = append(candidates, parsed.v1Hash.HexString())
	}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if es, ok := e.externalSwarms[c]; ok {
			return es
		}
		if canon, ok := e.externalAliases[c]; ok {
			if es, ok := e.externalSwarms[canon]; ok {
				return es
			}
		}
	}
	return nil
}

func (e *SwarmEngine) extractExternalTorrentInfo(t *torrent.Torrent, trackers []string, audioOnly bool) *ExternalTorrentInfo {
	canonHash, _ := canonicalExternalHashes(t)
	e.mu.Lock()
	e.cacheExternalInfoLocked(t)
	e.mu.Unlock()

	rawFiles := buildExternalTorrentFiles(t)
	files, totalCount, audioCount := filterInspectTorrentFiles(rawFiles, audioOnly)
	var name string
	if info := t.Info(); info != nil {
		name = info.BestName()
	}
	return &ExternalTorrentInfo{
		InfoHash:       canonHash,
		TorrentName:    name,
		Files:          files,
		TotalFileCount: totalCount,
		AudioFileCount: audioCount,
		Trackers:       trackers,
	}
}

func (e *SwarmEngine) cacheExternalInfoLocked(t *torrent.Torrent) {
	if t == nil || t.Info() == nil {
		return
	}
	mi := t.Metainfo()
	if len(mi.InfoBytes) == 0 {
		return
	}
	now := e.clock().UTC()

	// Evict expired or excess entries to keep memory strictly bounded.
	for k, entry := range e.externalInfoCache {
		if now.Sub(entry.storedAt) >= externalInfoCacheTTL {
			delete(e.externalInfoCache, k)
		}
	}
	for len(e.externalInfoCache) >= externalInfoCacheMaxEntries {
		var oldestKey metainfo.Hash
		var oldestTime time.Time
		first := true
		for k, entry := range e.externalInfoCache {
			if first || entry.storedAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = entry.storedAt
				first = false
			}
		}
		if first {
			break
		}
		delete(e.externalInfoCache, oldestKey)
	}

	copied := append([]byte(nil), mi.InfoBytes...)
	entry := cachedExternalInfo{infoBytes: copied, storedAt: now}
	info := t.Info()
	if info.HasV1() {
		e.externalInfoCache[mi.HashInfoBytes()] = entry
	}
	if info.HasV2() {
		v2 := infohash_v2.HashBytes(mi.InfoBytes)
		e.externalInfoCache[*v2.ToShort()] = entry
	}
}

func (e *SwarmEngine) getCachedExternalInfoLocked(parsed *parsedExternalTorrent) ([]byte, bool) {
	now := e.clock().UTC()
	keys := []metainfo.Hash{parsed.shortHash}
	if parsed.hasV1 {
		keys = append(keys, parsed.v1Hash)
	}
	if parsed.hasV2 {
		keys = append(keys, *parsed.v2Hash.ToShort())
	}
	for _, k := range keys {
		entry, ok := e.externalInfoCache[k]
		if !ok {
			continue
		}
		if now.Sub(entry.storedAt) >= externalInfoCacheTTL {
			delete(e.externalInfoCache, k)
			continue
		}
		return append([]byte(nil), entry.infoBytes...), true
	}
	return nil, false
}

// parseExternalTorrentSpec applies engine-level tracker context to a parsed
// external request. Locally cached metainfo trackers are appended after the
// source/magnet trackers already present in parsed.spec (source order wins).
// Request-supplied trackers stay in parsed.requestTrackers and are never merged
// here. Configured fallback trackers are eligible only when neither the request
// nor cached metainfo supplied any, and only when the requested short hash is
// not already owned by privateClient (i.e. an ISOLATED swarm).
func (e *SwarmEngine) parseExternalTorrentSpec(req ExternalTorrentRequest) (*parsedExternalTorrent, error) {
	parsed, err := parseExternalTorrentSpec(req, e.extraTrackers)
	if err != nil {
		return nil, err
	}

	suppressedFallback := false
	if cachedTiers, ok := e.loadCachedMetainfoTrackerTiers(parsed); ok && len(cachedTiers) > 0 {
		parsed.spec.Trackers = mergeTrackerLists(parsed.spec.Trackers, flattenTrackerTiers(cachedTiers))
		parsed.cachedMetainfoTrackerTiers = cachedTiers
		// Cached metainfo counts as locally supplied trackers; do not add the
		// operator fallback on top of a torrent that already has trackers.
		if len(parsed.fallbackTrackerTiers) > 0 {
			suppressedFallback = true
		}
		parsed.fallbackTrackerTiers = nil
	}

	privateOwned := false
	if len(parsed.fallbackTrackerTiers) > 0 {
		if e.privateClient != nil {
			_, privateOwned = e.privateClient.Torrent(parsed.shortHash)
		}
		if privateOwned {
			parsed.fallbackTrackerTiers = nil
		}
	}
	// The fallback is skipped whenever explicit trackers already exist (request or
	// metainfo) or the hash belongs to an ISOLATED/private swarm. Record the explicit-
	// tracker suppression as a disabled diagnostics entry; the private-owned case is
	// rejected downstream by the registry's privateClient guard.
	if !privateOwned && len(e.extraTrackers) > 0 &&
		(len(parsed.specTrackerTiers) > 0 || len(parsed.requestTrackers) > 0) {
		suppressedFallback = true
	}
	if suppressedFallback {
		parsed.suppressedFallbackTrackers = append([]string(nil), e.extraTrackers...)
	}
	// Core M33: a proxied daemon cannot carry UDP, so any udp:// tracker is dropped
	// from every tier before it can be announced. Announcing it would send a direct
	// UDP packet from the user's real address, which is exactly the leak the proxy
	// exists to prevent.
	e.dropUnproxyableTrackers(parsed)
	return parsed, nil
}

// dropUnproxyableTrackers removes tracker URLs whose transport cannot be proxied.
// It is a no-op unless the M33 proxy is active.
func (e *SwarmEngine) dropUnproxyableTrackers(parsed *parsedExternalTorrent) {
	if e == nil || parsed == nil || e.proxy == nil || !e.proxy.Enabled() {
		return
	}
	filter := func(tiers [][]string) [][]string {
		out := make([][]string, 0, len(tiers))
		for _, tier := range tiers {
			kept := make([]string, 0, len(tier))
			for _, raw := range tier {
				if isUnproxyableTrackerURL(raw) {
					continue
				}
				kept = append(kept, raw)
			}
			if len(kept) > 0 {
				out = append(out, kept)
			}
		}
		return out
	}
	parsed.specTrackerTiers = filter(parsed.specTrackerTiers)
	parsed.cachedMetainfoTrackerTiers = filter(parsed.cachedMetainfoTrackerTiers)
	parsed.fallbackTrackerTiers = filter(parsed.fallbackTrackerTiers)
	keptRequest := make([]string, 0, len(parsed.requestTrackers))
	for _, raw := range parsed.requestTrackers {
		if isUnproxyableTrackerURL(raw) {
			continue
		}
		keptRequest = append(keptRequest, raw)
	}
	parsed.requestTrackers = keptRequest
}

// isUnproxyableTrackerURL reports whether a tracker URL uses UDP, which a SOCKS5
// or HTTP CONNECT tunnel cannot carry.
func isUnproxyableTrackerURL(raw string) bool {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	return strings.EqualFold(parsed.Scheme, "udp")
}

// loadCachedMetainfoTrackerTiers returns tracker tiers from locally cached
// metainfo for the parsed info hash. It never fetches anything from the network
// and never reads trackers from a live torrent.
func (e *SwarmEngine) loadCachedMetainfoTrackerTiers(parsed *parsedExternalTorrent) ([][]string, bool) {
	if e == nil || parsed == nil {
		return nil, false
	}
	mi, ok := e.loadDebridMetaInfo(parsed)
	if !ok || mi == nil {
		return nil, false
	}
	return cleanTrackerTiers(mi.UpvertedAnnounceList()), true
}

// addExternalPublicTorrent is the only place that applies request-supplied and
// configured fallback trackers to a live torrent. AddTorrentSpec merges trackers
// even when the torrent already exists, so applying either before the add would
// mutate group-owned public torrents. Applying them only when isNew is true
// preserves the group/ISOLATED isolation guarantee.
func (e *SwarmEngine) addExternalPublicTorrent(spec *torrent.TorrentSpec, parsed *parsedExternalTorrent) (*torrent.Torrent, bool, error) {
	t, isNew, err := e.publicClient.AddTorrentSpec(spec)
	if err != nil {
		return nil, isNew, err
	}
	if !isNew || parsed == nil {
		return t, isNew, nil
	}
	e.recordExternalTrackerConfiguration(parsed)
	if tiers := requestTrackerTiers(parsed); len(tiers) > 0 {
		t.AddTrackers(tiers)
		if e.logger != nil {
			e.logger.Debug("applied external request trackers",
				"info_hash", parsed.requestedHash,
				"count", len(tiers),
				"plane", "public",
			)
		}
	}
	if len(parsed.fallbackTrackerTiers) > 0 {
		t.AddTrackers(parsed.fallbackTrackerTiers)
		if e.logger != nil {
			e.logger.Debug("applied external tracker fallback",
				"info_hash", parsed.requestedHash,
				"count", len(parsed.fallbackTrackerTiers),
				"plane", "public",
			)
		}
	}
	return t, isNew, nil
}

// recordExternalTrackerConfiguration records the sanitized Milestone 17 tracker
// diagnostics for a brand-new external public swarm. It records the source/magnet
// spec trackers, cached-metainfo trackers, and applied operator fallbacks, and marks
// a suppressed operator fallback as injected + not applied ("disabled"). Nothing is
// recorded for an existing torrent: its tracker configuration is not ours.
func (e *SwarmEngine) recordExternalTrackerConfiguration(parsed *parsedExternalTorrent) {
	if e == nil || parsed == nil {
		return
	}
	infoHashHex := trackerRecordInfoHashHex(parsed)
	if infoHashHex == "" {
		return
	}
	if len(parsed.specTrackerTiers) > 0 {
		e.recordTrackers(infoHashHex, parsed.specTrackerTiers, parsed.specTrackerOrigin, false)
	}
	if len(parsed.cachedMetainfoTrackerTiers) > 0 {
		e.recordTrackers(infoHashHex, parsed.cachedMetainfoTrackerTiers, "metainfo", false)
	}
	if tiers := requestTrackerTiers(parsed); len(tiers) > 0 {
		e.recordTrackers(infoHashHex, tiers, "request", false)
	}
	if len(parsed.fallbackTrackerTiers) > 0 {
		e.recordTrackers(infoHashHex, parsed.fallbackTrackerTiers, "config", true)
	}
	if len(parsed.suppressedFallbackTrackers) > 0 {
		e.recordTrackersWithState(infoHashHex, [][]string{parsed.suppressedFallbackTrackers}, "config", true, false)
	}
}

// parseExternalTorrentSpec is the pure request parser. The optional variadic
// fallback list preserves source compatibility with the original one-argument
// call while allowing unit tests to exercise fallback eligibility directly. The
// engine wrapper supplies cached-metainfo and ISOLATED context.
func parseExternalTorrentSpec(req ExternalTorrentRequest, fallbackTrackers ...[]string) (*parsedExternalTorrent, error) {
	magnetURI := strings.TrimSpace(req.MagnetURI)
	infoHashStr := strings.TrimSpace(req.InfoHash)
	if magnetURI == "" && infoHashStr == "" {
		return nil, fmt.Errorf("%w: magnet_uri or info_hash is required", ErrInvalidExternalTorrent)
	}

	var spec *torrent.TorrentSpec
	if magnetURI != "" {
		parsedSpec, err := torrent.TorrentSpecFromMagnetUri(magnetURI)
		if err != nil {
			// Never echo the raw magnet URI or the wrapped url.Parse error: they can
			// contain tr= tracker URLs, passkeys, and userinfo.
			return nil, fmt.Errorf("%w: malformed magnet_uri", ErrInvalidExternalTorrent)
		}
		if parsedSpec.InfoHash.IsZero() && !parsedSpec.InfoHashV2.Ok {
			return nil, fmt.Errorf("%w: magnet_uri missing btih or btmh infohash", ErrInvalidExternalTorrent)
		}
		spec = parsedSpec
		spec.Trackers = cleanTrackerTiers(spec.Trackers)
	} else {
		spec = &torrent.TorrentSpec{}
	}

	if infoHashStr != "" {
		v1Opt, v2Opt, err := parseExternalInfoHash(infoHashStr)
		if err != nil {
			return nil, err
		}
		if v1Opt.Ok {
			if !spec.InfoHash.IsZero() && spec.InfoHash != v1Opt.Value {
				return nil, fmt.Errorf("%w: info_hash %s conflicts with magnet_uri v1 infohash %s",
					ErrInvalidExternalTorrent, v1Opt.Value.HexString(), spec.InfoHash.HexString())
			}
			// If magnet already specifies a v2 hash and info_hash is its 20-byte truncated prefix,
			// keep InfoHash unset so pure-v2 torrents aren't forced to match a v1 SHA-1 hash.
			if !(spec.InfoHashV2.Ok && v1Opt.Value == *spec.InfoHashV2.Value.ToShort()) {
				spec.InfoHash = v1Opt.Value
			}
		}
		if v2Opt.Ok {
			if spec.InfoHashV2.Ok && spec.InfoHashV2.Value != v2Opt.Value {
				return nil, fmt.Errorf("%w: info_hash %s conflicts with magnet_uri v2 infohash %s",
					ErrInvalidExternalTorrent, v2Opt.Value.HexString(), spec.InfoHashV2.Value.HexString())
			}
			spec.InfoHashV2 = v2Opt
		}
	}

	if spec.InfoHash.IsZero() && !spec.InfoHashV2.Ok {
		return nil, fmt.Errorf("%w: no valid infohash provided", ErrInvalidExternalTorrent)
	}

	// Request-supplied trackers stay out of spec.Trackers so that
	// AddTorrentSpec/MergeSpec can never merge them into an existing (possibly
	// group-owned) public swarm. They are applied only when a brand-new external
	// swarm is created and are still echoed in inspect responses.
	origin := "metainfo"
	if magnetURI != "" {
		origin = "magnet"
	}
	res := &parsedExternalTorrent{
		spec:              spec,
		specTrackerTiers:  cleanTrackerTiers(spec.Trackers),
		specTrackerOrigin: origin,
		requestTrackers:   cleanRequestTrackers(req.Trackers),
	}
	if !spec.InfoHash.IsZero() {
		res.hasV1 = true
		res.v1Hash = spec.InfoHash
		res.shortHash = spec.InfoHash
	}
	if spec.InfoHashV2.Ok {
		res.hasV2 = true
		res.v2Hash = spec.InfoHashV2.Value
		if res.shortHash.IsZero() {
			res.shortHash = *res.v2Hash.ToShort()
		}
		res.requestedHash = res.v2Hash.HexString()
	} else {
		res.requestedHash = res.v1Hash.HexString()
	}
	if len(spec.Trackers) == 0 && len(res.requestTrackers) == 0 && len(fallbackTrackers) > 0 && len(fallbackTrackers[0]) > 0 {
		res.fallbackTrackerTiers = mergeTrackerLists(nil, fallbackTrackers[0])
	}
	return res, nil
}

func parseExternalInfoHash(raw string) (g.Option[metainfo.Hash], g.Option[infohash_v2.T], error) {
	s := strings.TrimSpace(raw)
	lower := strings.ToLower(s)
	switch {
	case strings.HasPrefix(lower, "urn:btih:"):
		s = s[len("urn:btih:"):]
	case strings.HasPrefix(lower, "urn:btmh:1220"):
		s = s[len("urn:btmh:1220"):]
	}
	s = strings.TrimSpace(s)

	switch len(s) {
	case 40:
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != 20 {
			return g.None[metainfo.Hash](), g.None[infohash_v2.T](), fmt.Errorf("%w: invalid 40-char hex info_hash", ErrInvalidExternalTorrent)
		}
		var h metainfo.Hash
		copy(h[:], b)
		if h.IsZero() {
			return g.None[metainfo.Hash](), g.None[infohash_v2.T](), fmt.Errorf("%w: all-zero info_hash", ErrInvalidExternalTorrent)
		}
		return g.Some(h), g.None[infohash_v2.T](), nil

	case 32:
		b, err := base32.StdEncoding.DecodeString(strings.ToUpper(s))
		if err != nil || len(b) != 20 {
			return g.None[metainfo.Hash](), g.None[infohash_v2.T](), fmt.Errorf("%w: invalid 32-char base32 info_hash", ErrInvalidExternalTorrent)
		}
		var h metainfo.Hash
		copy(h[:], b)
		if h.IsZero() {
			return g.None[metainfo.Hash](), g.None[infohash_v2.T](), fmt.Errorf("%w: all-zero info_hash", ErrInvalidExternalTorrent)
		}
		return g.Some(h), g.None[infohash_v2.T](), nil

	case 64:
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != infohash_v2.Size {
			return g.None[metainfo.Hash](), g.None[infohash_v2.T](), fmt.Errorf("%w: invalid 64-char hex info_hash", ErrInvalidExternalTorrent)
		}
		var h2 infohash_v2.T
		copy(h2[:], b)
		if h2.ToShort().IsZero() {
			allZero := true
			for _, v := range h2 {
				if v != 0 {
					allZero = false
					break
				}
			}
			if allZero {
				return g.None[metainfo.Hash](), g.None[infohash_v2.T](), fmt.Errorf("%w: all-zero info_hash", ErrInvalidExternalTorrent)
			}
		}
		return g.None[metainfo.Hash](), g.Some(h2), nil

	default:
		return g.None[metainfo.Hash](), g.None[infohash_v2.T](), fmt.Errorf("%w: unsupported info_hash length %d (expected 40-char hex, 32-char base32, or 64-char v2 hex)", ErrInvalidExternalTorrent, len(s))
	}
}

func cleanTrackerTiers(tiers [][]string) [][]string {
	seen := make(map[string]struct{})
	var out [][]string
	for _, tier := range tiers {
		var cleaned []string
		for _, tr := range tier {
			tr = strings.TrimSpace(tr)
			if tr == "" {
				continue
			}
			if _, dup := seen[tr]; dup {
				continue
			}
			seen[tr] = struct{}{}
			cleaned = append(cleaned, tr)
		}
		if len(cleaned) > 0 {
			out = append(out, cleaned)
		}
	}
	return out
}

// flattenTrackerTiers trims, deduplicates (first occurrence wins), and flattens
// tracker tiers into the flat ordering exposed by the protobuf response. Tier
// structure is preserved everywhere else; only the response is flat.
func flattenTrackerTiers(tiers [][]string) []string {
	cleaned := cleanTrackerTiers(tiers)
	if len(cleaned) == 0 {
		return nil
	}
	total := 0
	for _, tier := range cleaned {
		total += len(tier)
	}
	out := make([]string, 0, total)
	for _, tier := range cleaned {
		out = append(out, tier...)
	}
	return out
}

func mergeTrackerLists(existing [][]string, extra []string) [][]string {
	out := cleanTrackerTiers(existing)
	seen := make(map[string]struct{})
	for _, tier := range out {
		for _, tr := range tier {
			seen[tr] = struct{}{}
		}
	}
	for _, tr := range extra {
		tr = strings.TrimSpace(tr)
		if tr == "" {
			continue
		}
		if _, dup := seen[tr]; dup {
			continue
		}
		seen[tr] = struct{}{}
		out = append(out, []string{tr})
	}
	return out
}

// cleanRequestTrackers trims and deduplicates request-supplied tracker URLs,
// preserving request order. The result is kept out of torrent specs; it is
// applied only to newly created external swarms and echoed in inspect
// responses.
func cleanRequestTrackers(in []string) []string {
	cleaned := cleanTrackerTiers([][]string{in})
	if len(cleaned) == 0 {
		return nil
	}
	return append([]string(nil), cleaned[0]...)
}

// responseTrackerTiers returns the trackers attributable to an inspect response
// for one request: source/magnet and locally cached metainfo trackers followed
// by request-supplied trackers. It never includes operator fallback trackers.
func responseTrackerTiers(parsed *parsedExternalTorrent) [][]string {
	if parsed == nil {
		return nil
	}
	return mergeTrackerLists(parsed.spec.Trackers, parsed.requestTrackers)
}

// requestTrackerTiers flattens request-supplied trackers into announce tiers for
// application to a brand-new external public swarm. It returns nil when the
// request supplied no trackers.
func requestTrackerTiers(parsed *parsedExternalTorrent) [][]string {
	if parsed == nil || len(parsed.requestTrackers) == 0 {
		return nil
	}
	return mergeTrackerLists(nil, parsed.requestTrackers)
}

func cloneExternalSpec(src *torrent.TorrentSpec) *torrent.TorrentSpec {
	cp := *src
	if len(src.Trackers) > 0 {
		cp.Trackers = make([][]string, len(src.Trackers))
		for i, tier := range src.Trackers {
			cp.Trackers[i] = append([]string(nil), tier...)
		}
	}
	if len(src.PeerAddrs) > 0 {
		cp.PeerAddrs = append([]string(nil), src.PeerAddrs...)
	}
	if len(src.Webseeds) > 0 {
		cp.Webseeds = append([]string(nil), src.Webseeds...)
	}
	if len(src.DhtNodes) > 0 {
		cp.DhtNodes = append([]string(nil), src.DhtNodes...)
	}
	if len(src.Sources) > 0 {
		cp.Sources = append([]string(nil), src.Sources...)
	}
	return &cp
}

func mergeOnlyPeersAndTrackers(src *torrent.TorrentSpec) *torrent.TorrentSpec {
	return &torrent.TorrentSpec{
		Trackers:  cleanTrackerTiers(src.Trackers),
		PeerAddrs: append([]string(nil), src.PeerAddrs...),
		DhtNodes:  append([]string(nil), src.DhtNodes...),
	}
}

func waitExternalGotInfo(parentCtx, waitCtx context.Context, t *torrent.Torrent) error {
	select {
	case <-t.GotInfo():
		return nil
	case <-t.Closed():
		return errors.New("external swarm: torrent closed before metadata arrived")
	case <-waitCtx.Done():
		if parentCtx.Err() != nil {
			return parentCtx.Err()
		}
		return fmt.Errorf("%w: %v", ErrExternalInspectTimeout, waitCtx.Err())
	}
}

func canonicalExternalHashes(t *torrent.Torrent) (canonical string, aliases []string) {
	info := t.Info()
	mi := t.Metainfo()
	seen := make(map[string]struct{}, 3)
	addAlias := func(h string) {
		h = strings.ToLower(strings.TrimSpace(h))
		if h == "" {
			return
		}
		if _, ok := seen[h]; ok {
			return
		}
		seen[h] = struct{}{}
		aliases = append(aliases, h)
	}

	if info != nil && len(mi.InfoBytes) > 0 {
		if info.HasV2() {
			v2 := infohash_v2.HashBytes(mi.InfoBytes)
			canonical = v2.HexString()
			addAlias(canonical)
			addAlias(v2.ToShort().HexString())
		}
		if info.HasV1() {
			v1 := mi.HashInfoBytes().HexString()
			if canonical == "" {
				canonical = v1
			}
			addAlias(v1)
		}
	}
	if canonical == "" {
		canonical = t.InfoHash().HexString()
		addAlias(canonical)
	}
	return canonical, aliases
}

func buildExternalTorrentFiles(t *torrent.Torrent) []ExternalTorrentFile {
	files := t.Files()
	out := make([]ExternalTorrentFile, 0, len(files))
	for i, f := range files {
		if isPaddingFile(f) {
			continue
		}
		out = append(out, ExternalTorrentFile{
			FileIndex: i,
			Path:      externalFileDisplayPath(f),
			SizeBytes: uint64(max(f.Length(), 0)),
		})
	}
	return out
}

func isPaddingFile(f *torrent.File) bool {
	if f == nil {
		return false
	}
	return strings.Contains(f.FileInfo().Attr, "p")
}

func externalFileDisplayPath(f *torrent.File) string {
	if f == nil {
		return ""
	}
	p := strings.TrimSpace(f.DisplayPath())
	if p == "" {
		p = strings.TrimSpace(f.Path())
	}
	return path.Clean(strings.TrimPrefix(filepath.ToSlash(p), "/"))
}

var externalAudioExts = map[string]bool{
	".flac": true, ".opus": true, ".ogg": true, ".mp3": true,
	".m4a": true, ".aac": true, ".alac": true, ".wav": true,
	".aiff": true, ".aif": true, ".wv": true, ".ape": true,
	".dsf": true, ".dff": true,
}

func isExternalAudioPath(p string) bool {
	return externalAudioExts[strings.ToLower(path.Ext(strings.TrimSpace(p)))]
}

func filterInspectTorrentFiles(raw []ExternalTorrentFile, audioOnly bool) (filtered []ExternalTorrentFile, totalCount int, audioCount int) {
	totalCount = len(raw)
	if !audioOnly {
		for _, f := range raw {
			if isExternalAudioPath(f.Path) {
				audioCount++
			}
		}
		return raw, totalCount, audioCount
	}
	filtered = make([]ExternalTorrentFile, 0, len(raw))
	for _, f := range raw {
		if isExternalAudioPath(f.Path) {
			audioCount++
			filtered = append(filtered, f)
		}
	}
	return filtered, totalCount, audioCount
}

func recordSelectiveAllowlistLocked(es *externalSwarm, openFileIndex int, allowed []int) {
	if es == nil || len(allowed) == 0 {
		return
	}
	if es.allowedFiles == nil {
		es.allowedFiles = make(map[int]bool, len(allowed)+1)
	}
	if openFileIndex >= 0 {
		es.allowedFiles[openFileIndex] = true
	}
	for _, idx := range allowed {
		if idx >= 0 {
			es.allowedFiles[idx] = true
		}
	}
}

func (e *SwarmEngine) enforceSelectiveSwarmPieceIsolation(es *externalSwarm, files []*torrent.File, info *metainfo.Info) {
	if e == nil || es == nil || es.torrent == nil || info == nil {
		return
	}
	e.mu.Lock()
	var allowed map[int]bool
	if len(es.allowedFiles) > 0 {
		allowed = make(map[int]bool, len(es.allowedFiles))
		for idx, v := range es.allowedFiles {
			if v {
				allowed[idx] = true
			}
		}
	}
	e.mu.Unlock()
	if len(allowed) == 0 {
		return
	}
	fileSpans := make([]selectiveFileSpan, len(files))
	for i, tf := range files {
		if tf != nil && !isPaddingFile(tf) {
			fileSpans[i] = selectiveFileSpan{offset: tf.Offset(), length: tf.Length()}
		}
	}
	keep := computeSelectiveKeepPieces(fileSpans, info.PieceLength, info.NumPieces(), allowed)
	for p, k := range keep {
		if !k {
			es.torrent.Piece(p).SetPriority(torrent.PiecePriorityNone)
		}
	}
}

type selectiveFileSpan struct {
	offset int64
	length int64
}

func computeSelectiveKeepPieces(spans []selectiveFileSpan, pieceLen int64, numPieces int, allowed map[int]bool) []bool {
	if pieceLen <= 0 || numPieces <= 0 {
		return nil
	}
	keep := make([]bool, numPieces)
	for idx, ok := range allowed {
		if !ok || idx < 0 || idx >= len(spans) {
			continue
		}
		sp := spans[idx]
		if sp.length <= 0 {
			continue
		}
		begin := int(sp.offset / pieceLen)
		end := int((sp.offset+sp.length-1)/pieceLen) + 1
		if begin < 0 {
			begin = 0
		}
		if end > numPieces {
			end = numPieces
		}
		for p := begin; p < end; p++ {
			keep[p] = true
		}
	}
	return keep
}
