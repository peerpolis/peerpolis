package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/peerpolis/peerpolis/internal/fsutil"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/time/rate"
)

const (
	debridBlockSize          int64 = 64 * 1024
	debridHeadBytes          int64 = 512 * 1024
	debridTailBytes          int64 = 128 * 1024
	debridReadaheadBytes     int64 = 2 * 1024 * 1024
	debridFetchWorkers             = 2
	debridFetchRetryLimit          = 5
	debridProbeTimeout             = 10 * time.Second
	debridVerifyInterval           = 20 * time.Millisecond
	debridPriorityNow              = 0
	debridPriorityHead             = 1
	debridPriorityTail             = 1
	debridPriorityReadahead        = 2
	debridPrioritySequential       = 3
	// debridDefaultMaxOpenStreamsPerSwarm bounds how many files of one info_hash may
	// be open at once (M28.3). The client pins an album sequentially and keeps at most
	// a handful of streams alive for playback, prefetch and a post-render check, so a
	// full album plus headroom fits comfortably; a torrent with thousands of entries
	// can no longer turn into thousands of streams, goroutines and regions.
	debridDefaultMaxOpenStreamsPerSwarm = 32
)

var (
	// ErrInvalidDebridSource indicates a malformed Debrid request (hash, file index, URL, headers).
	ErrInvalidDebridSource = errors.New("debrid: invalid source request")
	// ErrDebridSchemeNotAllowed indicates a non-HTTPS URL was supplied without loopback test opt-in.
	ErrDebridSchemeNotAllowed = errors.New("debrid: source URL scheme not allowed")
	// ErrDebridLoopbackForbidden indicates plain http:// was used to a non-loopback host.
	ErrDebridLoopbackForbidden = errors.New("debrid: plain http sources must target loopback hosts")
	// ErrDebridTorrentConflict indicates the swarm is already active on publicClient with incompatible storage.
	ErrDebridTorrentConflict = errors.New("debrid: torrent already active with incompatible storage")
	// ErrDebridStreamNotFound indicates no active Debrid stream matches the requested file.
	ErrDebridStreamNotFound = errors.New("debrid: transfer stream not found")
	// ErrDebridStreamClosing indicates the swarm is being torn down by CloseTransfer.
	ErrDebridStreamClosing = errors.New("debrid: transfer is closing")
	// ErrDebridFileIndexOutOfRange (M28.2) indicates the requested file_index cannot
	// exist in the torrent. It is detected synchronously whenever metainfo is cached,
	// so callers get a deterministic error instead of a transfer that fails later.
	ErrDebridFileIndexOutOfRange = errors.New("debrid: file_index out of range for this torrent")
	// ErrDebridStreamFailed (M28.2) indicates a stream already failed and can never
	// produce the requested bytes.
	ErrDebridStreamFailed = errors.New("debrid: transfer failed")
	// ErrDebridStreamLimitReached (M28.3) indicates the per-torrent open-stream cap was
	// reached. The caller may retry after closing another file of the same torrent.
	ErrDebridStreamLimitReached = errors.New("debrid: too many files of this torrent are open")
	// ErrDebridUpstream indicates the Debrid HTTPS source failed.
	ErrDebridUpstream = errors.New("debrid: upstream source failed")
	// ErrDebridSizeMismatch indicates metainfo/upstream size disagreement.
	ErrDebridSizeMismatch = errors.New("debrid: source size does not match torrent file")
	// errDebridCacheClosed indicates a block cache was closed while a requested range
	// was still incomplete, so no further blocks can ever arrive for it.
	errDebridCacheClosed = errors.New("debrid: block cache closed with incomplete blocks")
	// errDebridCoverageLost indicates the regions that covered a piece were detached
	// (a sibling file's stream was closed) while verification was waiting. The piece
	// must be skipped, never hashed from partial bytes.
	errDebridCoverageLost = errors.New("debrid: piece coverage lost")
)

// DebridStreamRequest is the provider-agnostic request for OpenDebridPublicStream. The caller
// (for example a UI client) has already resolved a direct HTTPS URL; no Debrid REST API client
// lives inside the daemon.
type DebridStreamRequest struct {
	InfoHash    string
	MagnetURI   string
	Trackers    []string
	FileIndex   int
	FilePath    string
	SizeBytes   uint64
	HTTPSURL    string
	MimeType    string
	HTTPHeaders map[string]string
	// WaitForSlotMS is the Core M33 bounded wait for a per-torrent open slot.
	// nil = use the engine policy; 0 = never wait (the M28.3 immediate refusal);
	// N > 0 = wait at most min(N, engine max) milliseconds.
	WaitForSlotMS *uint32
	// Provenance is the optional sanitized download source hint (Core M44).
	Provenance library.ProvenanceHint
}

// DebridStreamInfo summarizes an opened Debrid stream ready for loopback HTTP Range delivery.
type DebridStreamInfo struct {
	TransferID string
	InfoHash   string
	FileIndex  int
	FilePath   string
	SizeBytes  uint64
	MimeType   string
	Stats      ExternalSwarmStats
	Status     *pbv1.TransferStatus
	// Milestone 19.1 pre-flight dedupe: true when the requested file is already
	// canonical library content, in which case no stream, torrent or provider call
	// was created and the loopback reader serves the library path directly.
	ServedFromLibrary bool
	LibraryContentID  string
	LibraryPath       string
}

type debridOpenCall struct {
	ready  chan struct{}
	stream *debridStream
	err    error
}

type debridRegion struct {
	fileIndex int
	fileStart int64
	fileLen   int64
	cache     *debridBlockCache
}

type debridSwarm struct {
	engine *SwarmEngine

	mu          sync.RWMutex
	keys        map[string]struct{}
	torrent     *torrent.Torrent
	storage     *debridTorrentStorage
	spillPath   string
	cacheDir    string
	regions     map[int]*debridRegion
	streams     map[int]*debridStream
	canonical   string
	ready       chan struct{}
	readyOnce   sync.Once
	v2WatchOnce sync.Once
	readyErr    error
	closed      bool
	// pendingOpens counts files reserved but not yet registered in streams, so the
	// cap cannot be overshot by concurrent opens of different files.
	pendingOpens int
	// queue is the Core M33 bounded FIFO of callers waiting for an open slot.
	// It is nil until the first caller has to wait (M28.3 callers never allocate).
	queue *openQueue
}

type debridStream struct {
	engine     *SwarmEngine
	swarm      *debridSwarm
	transferID string
	requestKey string
	infoHash   string
	fileIndex  int
	filePath   string
	mimeType   string
	sizeBytes  int64
	sourceURL  *url.URL
	headers    http.Header
	cache      *debridBlockCache
	cacheDir   string
	// downloadLimiter is the Core M33 per-transfer bucket composed with the
	// global download limit. nil keeps the pre-M33 behaviour.
	downloadLimiter *rate.Limiter
	// limiterPacer owns downloadLimiter and is released when the stream closes.
	limiterPacer *ppnet.ConnPacer

	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	readers    int
	lastAccess time.Time
	verified   bool
	seeding    bool
	// Milestone 19.1 promotion state (guarded by mu).
	promotedContentID string
	promotionEnqueued bool
	promotionFailed   bool
	closed            bool
	failed            bool
	// failErr keeps the first failure cause so a reader that arrives after the
	// failure reports why instead of blocking on a pump that no longer runs.
	failErr error

	wg   sync.WaitGroup
	done chan struct{}

	v2HashesOnce  sync.Once
	v2PieceHashes map[int][sha256.Size]byte
	// Core M44: sanitized download source hint propagated to promotion.
	provenance library.ProvenanceHint
}

// OpenDebridPublicStream joins a torrent exclusively on publicClient (NoUpload:false permanently
// enforced), streams the target file from a Debrid HTTPS source into storage/stream_cache/debrid/,
// verifies pieces against torrent metainfo, and seeds verified pieces back to public BitTorrent
// peers. Playback starts immediately over /stream/external/{info_hash}/{file_index}; BEP 9 metadata
// resolution happens asynchronously and upgrades the transfer into reciprocal seeding when ready.
func (e *SwarmEngine) OpenDebridPublicStream(ctx context.Context, req DebridStreamRequest) (*DebridStreamInfo, error) {
	if e == nil {
		return nil, errors.New("debrid: swarm engine is nil")
	}
	if err := e.EgressAllowed(); err != nil {
		return nil, err
	}
	if req.FileIndex < 0 {
		return nil, fmt.Errorf("%w: negative file_index %d", ErrInvalidDebridSource, req.FileIndex)
	}
	sourceURL, err := validateDebridSourceURL(req.HTTPSURL, e.allowLoopbackDebridHTTP)
	if err != nil {
		return nil, err
	}
	headers, err := sanitizeDebridHeaders(req.HTTPHeaders)
	if err != nil {
		return nil, err
	}
	parsed, err := e.parseExternalTorrentSpec(ExternalTorrentRequest{
		MagnetURI: req.MagnetURI,
		InfoHash:  req.InfoHash,
		Trackers:  req.Trackers,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidDebridSource, err)
	}
	// M28.2: when metainfo is already cached the file list is known here, so an
	// impossible selection fails synchronously instead of returning a transfer that
	// later dies in attachRegion (and leaves a dead stream resolvable by hash).
	if err := e.validateDebridFileIndex(parsed, req); err != nil {
		return nil, err
	}
	openKey := parsed.requestedHash + "|" + strconv.Itoa(req.FileIndex)
	if existing := e.lookupDebridStream(parsed, req.FileIndex); existing != nil {
		return existing.info(), nil
	}
	// Milestone 19.1 pre-flight dedupe: if the target file is already canonical library
	// content, answer from the library before any provider probe or swarm work.
	if hit, ok := e.libraryHitForFile(ctx, parsed, req.FileIndex); ok {
		hashes := []string{parsed.requestedHash}
		if parsed.hasV1 {
			hashes = append(hashes, parsed.v1Hash.HexString())
		}
		if parsed.hasV2 {
			hashes = append(hashes, parsed.v2Hash.HexString())
		}
		e.recordLibraryHit(hashes, req.FileIndex, hit)
		e.recordPreflightDedupe(hit.SizeBytes)
		filePath := strings.TrimSpace(hit.FilePath)
		if filePath == "" {
			filePath = strings.TrimSpace(req.FilePath)
		}
		mimeType := strings.TrimSpace(req.MimeType)
		if mimeType == "" {
			mimeType = hit.MimeType
		}
		e.logger.Info("fill served from library",
			"event", "library_dedupe_hit", "plane", "debrid",
			"info_hash", parsed.requestedHash, "file_index", req.FileIndex,
			"content_id", hit.ContentID, "rel_path", hit.FilePath, "bytes", hit.SizeBytes)
		return &DebridStreamInfo{
			InfoHash:          parsed.requestedHash,
			FileIndex:         req.FileIndex,
			FilePath:          filePath,
			SizeBytes:         hit.SizeBytes,
			MimeType:          mimeType,
			ServedFromLibrary: true,
			LibraryContentID:  hit.ContentID,
			LibraryPath:       hit.AbsPath,
		}, nil
	}

	// Core M44: suspend any library-backed seeder currently owning this torrent.
	suspendHashes := []string{parsed.requestedHash, parsed.shortHash.HexString()}
	if parsed.hasV1 {
		suspendHashes = append(suspendHashes, parsed.v1Hash.HexString())
	}
	if parsed.hasV2 {
		suspendHashes = append(suspendHashes, parsed.v2Hash.HexString())
	}
	e.suspendLibrarySeedMount(ctx, suspendHashes...)

	// M28.3 fast path: an existing swarm already at its cap refuses before the probe,
	// so a caller enumerating thousands of files cannot generate thousands of HEADs.
	// It runs after the existing-stream and library-dedupe short-circuits, so re-opening
	// an open file is never refused by the cap.
	//
	// Core M33: when the caller asked to wait (wait_for_slot_ms / engine policy) the
	// refusal becomes a bounded FIFO wait that reserves a slot on grant. Callers that
	// do not ask to wait keep the exact M28.3 immediate-refusal contract.
	maxWait := e.openQueueWait(req.WaitForSlotMS)
	var gateSwarm *debridSwarm
	slotHeld := false
	if swarm := e.lookupDebridSwarm(parsed); swarm != nil {
		gateSwarm = swarm
		held, werr := e.acquireDebridOpenSlot(ctx, swarm, maxWait, e.openQueueMaxDepth)
		if werr != nil {
			return nil, werr
		}
		slotHeld = held
	}
	slotHandedOff := false
	if slotHeld {
		defer func() {
			if !slotHandedOff {
				e.releaseDebridOpenSlot(gateSwarm)
			}
		}()
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errors.New("debrid: swarm engine closed")
	}
	if e.debridClosingLocked(parsed.requestedHash, parsed.shortHash.HexString()) {
		e.mu.Unlock()
		return nil, ErrDebridStreamClosing
	}
	if existing := e.lookupDebridStreamLocked(parsed, req.FileIndex); existing != nil {
		e.mu.Unlock()
		return existing.info(), nil
	}
	if call, ok := e.debridInflight[openKey]; ok {
		e.mu.Unlock()
		select {
		case <-call.ready:
			if call.err != nil {
				return nil, call.err
			}
			if call.stream != nil {
				return call.stream.info(), nil
			}
			return nil, ErrDebridStreamNotFound
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &debridOpenCall{ready: make(chan struct{})}
	e.debridInflight[openKey] = call
	e.mu.Unlock()

	slotHandedOff = true
	stream, err := e.createDebridStream(ctx, parsed, sourceURL, headers, req, slotHeld)
	if err != nil {
		e.mu.Lock()
		delete(e.debridInflight, openKey)
		e.mu.Unlock()
		call.err = err
		close(call.ready)
		return nil, err
	}

	e.mu.Lock()
	if e.closed {
		delete(e.debridInflight, openKey)
		e.mu.Unlock()
		call.err = errors.New("debrid: swarm engine closed")
		// The stream is already registered by createDebridStream: failing it detaches
		// it, fails its transfer and closes its per-file cache.
		stream.fail(call.err)
		close(call.ready)
		return nil, call.err
	}
	if e.debridClosingLocked(parsed.requestedHash, parsed.shortHash.HexString()) {
		delete(e.debridInflight, openKey)
		e.mu.Unlock()
		call.err = ErrDebridStreamClosing
		stream.fail(call.err)
		close(call.ready)
		return nil, call.err
	}
	call.stream = stream
	delete(e.debridInflight, openKey)
	e.mu.Unlock()

	stream.start()
	close(call.ready)
	return stream.info(), nil
}

// lookupDebridStream resolves an active Debrid stream by any known info-hash alias.
func (e *SwarmEngine) lookupDebridStream(parsed *parsedExternalTorrent, fileIndex int) *debridStream {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.lookupDebridStreamLocked(parsed, fileIndex)
}

func (e *SwarmEngine) lookupDebridStreamLocked(parsed *parsedExternalTorrent, fileIndex int) *debridStream {
	if e.debridSwarms == nil {
		return nil
	}
	seen := make(map[*debridSwarm]struct{})
	for _, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		if _, ok := seen[swarm]; ok {
			continue
		}
		seen[swarm] = struct{}{}
		swarm.mu.RLock()
		matches := false
		if parsed != nil {
			for _, alias := range []string{parsed.requestedHash} {
				if _, ok := swarm.keys[alias]; ok {
					matches = true
				}
			}
			if parsed.hasV1 {
				if _, ok := swarm.keys[parsed.v1Hash.HexString()]; ok {
					matches = true
				}
			}
			if parsed.hasV2 {
				if _, ok := swarm.keys[parsed.v2Hash.HexString()]; ok {
					matches = true
				}
			}
		}
		stream := swarm.streams[fileIndex]
		swarm.mu.RUnlock()
		if matches && stream != nil {
			return stream
		}
	}
	return nil
}

func (e *SwarmEngine) createDebridStream(
	rpcCtx context.Context,
	parsed *parsedExternalTorrent,
	sourceURL *url.URL,
	headers http.Header,
	req DebridStreamRequest,
	slotHeld bool,
) (*debridStream, error) {
	if e.publicNoUpload {
		return nil, errors.New("debrid: public reciprocity invariant violated")
	}

	cacheDir := filepath.Join(e.streamCacheDir, "debrid", parsed.requestedHash, strconv.Itoa(req.FileIndex))
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		return nil, fmt.Errorf("debrid: create stream cache dir: %w", err)
	}
	dataPath := filepath.Join(cacheDir, "data.bin")
	dataFile, err := os.OpenFile(dataPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("debrid: open stream cache file: %w", err)
	}
	cleanupFile := true
	defer func() {
		if cleanupFile {
			_ = dataFile.Close()
		}
	}()

	stream := &debridStream{
		engine:     e,
		requestKey: parsed.requestedHash + "|" + strconv.Itoa(req.FileIndex),
		fileIndex:  req.FileIndex,
		filePath:   strings.TrimSpace(req.FilePath),
		mimeType:   strings.TrimSpace(req.MimeType),
		sourceURL:  sourceURL,
		headers:    headers,
		cacheDir:   cacheDir,
		lastAccess: e.clock().UTC(),
		provenance: req.Provenance,
	}
	// Core M33: the per-transfer download cap for this file, composed with the
	// global bucket. The global limiter is applied in series in fetchBlock, so the
	// stricter of the two wins structurally.
	if e.networkLimits != nil {
		stream.limiterPacer = e.networkLimits.NewConnPacer(ppnet.ClassTransfer, ppnet.PlanePublic)
		stream.downloadLimiter = stream.limiterPacer.DownloadLimiter()
	}

	// Resolve the total file size synchronously when the caller did not provide it. A probe failure
	// is tolerated when size_bytes is known; the asynchronous pump reports a sanitized ERROR state.
	probeCtx, cancelProbe := context.WithTimeout(rpcCtx, debridProbeTimeout)
	probedSize, probeErr := stream.probeSize(probeCtx)
	cancelProbe()
	size := int64(req.SizeBytes)
	if probeErr == nil && probedSize > 0 {
		if size > 0 && size != probedSize {
			return nil, fmt.Errorf("%w: requested %d bytes, upstream reports %d", ErrDebridSizeMismatch, size, probedSize)
		}
		size = probedSize
	}
	if size <= 0 {
		if probeErr != nil {
			return nil, probeErr
		}
		return nil, fmt.Errorf("%w: unable to resolve source size", ErrInvalidDebridSource)
	}
	if err := dataFile.Truncate(size); err != nil {
		return nil, fmt.Errorf("debrid: size stream cache file: %w", err)
	}
	stream.sizeBytes = size
	stream.cache = newDebridBlockCache(dataFile, size, func(done uint64) {
		stream.onProgress(done)
	})
	cleanupFile = false

	swarm, err := e.getOrCreateDebridSwarm(parsed, req.FilePath)
	if err != nil {
		_ = dataFile.Close()
		return nil, err
	}
	// M28.3: reserve one open-file slot on this torrent before any transfer, goroutine
	// or region exists, so concurrent opens of different files cannot overshoot the cap.
	// Core M33: when the queue gate already reserved the slot, reuse it instead of
	// counting a second one.
	reserveErr := error(nil)
	if !slotHeld {
		reserveErr = swarm.reserveStreamSlot(e.debridStreamLimit())
	}
	if err := reserveErr; err != nil {
		if stream.cache != nil {
			_ = stream.cache.CloseFile()
		}
		if e.validateStreamCacheDir(cacheDir, "debrid") == nil {
			_ = os.RemoveAll(cacheDir)
		}
		e.logger.Warn("debrid open refused: per-torrent stream limit reached",
			"event", "debrid_open_refused",
			"info_hash", parsed.requestedHash,
			"err", safeDebridErrorMessage(err),
		)
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			// Release the reservation and hand the freed slot to the head waiter so a
			// failed open never stalls the FIFO.
			swarm.releasePendingStreamSlot()
			swarm.mu.Lock()
			swarm.grantNextWaiterLocked(e.debridStreamLimit())
			swarm.mu.Unlock()
		}
	}()
	stream.swarm = swarm
	stream.infoHash = parsed.requestedHash
	if stream.filePath == "" {
		stream.filePath = strconv.Itoa(req.FileIndex)
	}
	if stream.mimeType == "" {
		stream.mimeType = indexer.DetectMimeType(path.Base(stream.filePath))
	}

	transferID := "debrid:" + parsed.requestedHash + ":" + strconv.Itoa(req.FileIndex)
	stream.transferID = transferID
	stream.ctx, stream.cancel = context.WithCancel(e.rootCtx)

	aliases := []string{parsed.requestedHash}
	if parsed.hasV1 {
		aliases = append(aliases, parsed.v1Hash.HexString())
	}
	if parsed.hasV2 {
		aliases = append(aliases, parsed.v2Hash.HexString())
	}
	e.transfers.Register(TransferRegistration{
		TransferID:      transferID,
		InfoHash:        parsed.requestedHash,
		InfoHashAliases: aliases,
		FileIndex:       req.FileIndex,
		FilePath:        stream.filePath,
		SourceKind:      pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID,
		TotalBytes:      uint64(size),
	})
	e.registerTransferBinding(transferID, &transferBinding{
		transferID: transferID,
		kind:       pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID,
		debrid:     stream,
	})
	// Publish the stream and turn the reservation into an open slot in one critical
	// section, so a lookup never observes a half-registered file.
	swarm.mu.Lock()
	swarm.commitStreamLocked(stream, parsed.requestedHash)
	openStreams := len(swarm.streams)
	swarm.mu.Unlock()
	committed = true

	e.logger.Info("opened debrid public stream",
		"transfer_id", transferID,
		"info_hash", parsed.requestedHash,
		"file_index", req.FileIndex,
		"size_bytes", size,
		"open_streams", openStreams,
		"max_open_streams", e.debridStreamLimit(),
		"plane", "public",
		"no_upload", e.publicNoUpload,
	)
	return stream, nil
}

// probeSize sends a HEAD request (falling back to a 1-byte Range GET) to resolve total size.
func (s *debridStream) probeSize(ctx context.Context) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.sourceURL.String(), nil)
	if err != nil {
		return 0, fmt.Errorf("%w: build source request", ErrDebridUpstream)
	}
	req = req.WithContext(debridRequestContext(req.Context(), s.headers))
	applyDebridHeaders(req.Header, s.headers)
	resp, err := s.engine.debridHTTPClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 && resp.ContentLength > 0 {
			return resp.ContentLength, nil
		}
	}
	rangeReq, err := http.NewRequestWithContext(ctx, http.MethodGet, s.sourceURL.String(), nil)
	if err != nil {
		return 0, fmt.Errorf("%w: build source request", ErrDebridUpstream)
	}
	rangeReq = rangeReq.WithContext(debridRequestContext(rangeReq.Context(), s.headers))
	applyDebridHeaders(rangeReq.Header, s.headers)
	rangeReq.Header.Set("Range", "bytes=0-0")
	resp, err = s.engine.debridHTTPClient.Do(rangeReq)
	if err != nil {
		return 0, fmt.Errorf("%w: connect to upstream source", ErrDebridUpstream)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusPartialContent {
		if _, _, total, ok := parseContentRange(resp.Header.Get("Content-Range")); ok && total > 0 {
			return total, nil
		}
	}
	if resp.StatusCode == http.StatusOK && resp.ContentLength > 0 {
		return resp.ContentLength, nil
	}
	if resp.StatusCode >= 400 {
		return 0, fmt.Errorf("%w: upstream status %d", ErrDebridUpstream, resp.StatusCode)
	}
	return 0, fmt.Errorf("%w: upstream did not report content length", ErrDebridUpstream)
}

func (s *debridStream) start() {
	if s == nil || s.engine == nil {
		return
	}
	s.done = make(chan struct{})
	s.wg.Add(2)
	s.engine.debridWG.Add(2)
	go func() {
		defer s.engine.debridWG.Done()
		defer s.wg.Done()
		s.runPump(s.ctx)
	}()
	go func() {
		defer s.engine.debridWG.Done()
		defer s.wg.Done()
		s.waitSwarmReady(s.ctx)
	}()
	go func() {
		s.wg.Wait()
		close(s.done)
	}()
}

func (s *debridStream) info() *DebridStreamInfo {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	infoHash := s.infoHash
	filePath := s.filePath
	mimeType := s.mimeType
	size := s.sizeBytes
	s.mu.Unlock()
	if size <= 0 && s.cache != nil {
		size = s.cache.Size()
	}
	status := s.statusSnapshot()
	var seeders, peers uint32
	if s.swarm != nil {
		s.swarm.mu.RLock()
		t := s.swarm.torrent
		s.swarm.mu.RUnlock()
		if t != nil {
			stats := t.Stats()
			seeders = uint32(max(stats.ConnectedSeeders, 0))
			peers = uint32(max(stats.ActivePeers, 0))
		}
	}
	return &DebridStreamInfo{
		TransferID: s.transferID,
		InfoHash:   infoHash,
		FileIndex:  s.fileIndex,
		FilePath:   filePath,
		SizeBytes:  uint64(max(size, 0)),
		MimeType:   mimeType,
		Stats: ExternalSwarmStats{
			Seeders:  seeders,
			Peers:    peers,
			Leechers: max(peers-seeders, 0),
		},
		Status: status,
	}
}

func (s *debridStream) statusSnapshot() *pbv1.TransferStatus {
	if s == nil || s.engine == nil || s.engine.transfers == nil {
		return nil
	}
	snaps := s.engine.transfers.Snapshot(TransferFilter{TransferID: s.transferID})
	if len(snaps) == 0 {
		return nil
	}
	return snaps[0]
}

func (s *debridStream) onProgress(done uint64) {
	if s == nil || s.engine == nil || s.engine.transfers == nil {
		return
	}
	s.engine.transfers.ObserveDownloadBytes(s.transferID, done)
	s.engine.transfers.UpdateProgress(s.transferID, done, uint64(s.cache.ContiguousReady(s.currentReadOffset())), uint64(s.cache.Size()))
}

func (s *debridStream) currentReadOffset() int64 {
	if s.engine == nil || s.engine.transfers == nil {
		return 0
	}
	return s.engine.transfers.ReadOffset(s.transferID)
}

func (s *debridStream) runPump(ctx context.Context) {
	// Seed the urgent head/tail windows so first-byte and trailing-metadata seeks are fast.
	if size := s.cache.Size(); size > 0 {
		s.cache.Ensure(0, min(debridHeadBytes, size), debridPriorityHead)
		tailStart := max(size-debridTailBytes, 0)
		s.cache.Ensure(tailStart, size-tailStart, debridPriorityTail)
	}
	var wg sync.WaitGroup
	for i := 0; i < debridFetchWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.fetchWorker(ctx)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.sequentialIngest(ctx)
	}()
	wg.Wait()
}

func (s *debridStream) fetchWorker(ctx context.Context) {
	for {
		idx, ok := s.cache.NextBlock(ctx)
		if !ok {
			return
		}
		data, err := s.fetchBlock(ctx, idx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if s.cache.RetryOrFail(idx) {
				s.fail(err)
				return
			}
			continue
		}
		if err := s.cache.CompleteBlock(idx, data); err != nil {
			s.fail(err)
			return
		}
		// onProgress is invoked by the cache completion callback.
	}
}

func (s *debridStream) sequentialIngest(ctx context.Context) {
	var seq int64
	for {
		size := s.cache.Size()
		if size <= 0 {
			if !s.cache.WaitSize(ctx) {
				return
			}
			continue
		}
		if seq >= size {
			s.cache.StopWorkers()
			s.onIngestComplete()
			return
		}
		window := min(debridReadaheadBytes, size-seq)
		s.cache.Ensure(seq, window, debridPrioritySequential)
		if err := s.cache.WaitDone(ctx, seq, min(seq+debridBlockSize, size)); err != nil {
			return
		}
		seq += debridBlockSize
	}
}

func (s *debridStream) fetchBlock(ctx context.Context, idx int64) ([]byte, error) {
	size := s.cache.Size()
	start := idx * debridBlockSize
	end := start + debridBlockSize - 1
	if size > 0 && end >= size {
		end = size - 1
	}
	if end < start {
		return nil, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.sourceURL.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("%w: build block request", ErrDebridUpstream)
	}
	req = req.WithContext(debridRequestContext(req.Context(), s.headers))
	applyDebridHeaders(req.Header, s.headers)
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	resp, err := s.engine.debridHTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: fetch block", ErrDebridUpstream)
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusPartialContent:
		rStart, _, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok || rStart != start {
			return nil, fmt.Errorf("%w: invalid Content-Range", ErrDebridUpstream)
		}
		if size <= 0 && total > 0 {
			if err := s.cache.Resize(total); err != nil {
				return nil, err
			}
		}
	case http.StatusOK:
		if start != 0 {
			return nil, fmt.Errorf("%w: upstream does not honor range requests", ErrDebridUpstream)
		}
		if size <= 0 && resp.ContentLength > 0 {
			if err := s.cache.Resize(resp.ContentLength); err != nil {
				return nil, err
			}
			size = resp.ContentLength
		}
	default:
		return nil, fmt.Errorf("%w: upstream status %d", ErrDebridUpstream, resp.StatusCode)
	}

	want := debridBlockSize
	if size > 0 {
		want = min(want, size-start)
	}
	if want <= 0 {
		return nil, nil
	}
	buf := make([]byte, want)
	var n int
	for n < len(buf) {
		chunk := min(len(buf)-n, 64*1024)
		if werr := waitDebridTokens(ctx, s.downloadLimiter, chunk); werr != nil {
			return nil, werr
		}
		if werr := waitDebridTokens(ctx, s.engine.debridDownloadLimiter, chunk); werr != nil {
			return nil, werr
		}
		read, rerr := resp.Body.Read(buf[n : n+chunk])
		n += read
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return nil, fmt.Errorf("%w: read block body", ErrDebridUpstream)
		}
	}
	return buf[:n], nil
}

func (s *debridStream) onIngestComplete() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	verified := s.verified
	s.mu.Unlock()
	if s.engine != nil && s.engine.transfers != nil {
		s.engine.transfers.UpdateProgress(s.transferID, s.cache.DoneBytes(), s.cache.ContiguousReady(s.currentReadOffset()), uint64(s.cache.Size()))
		if !verified {
			_ = s.engine.transfers.SetState(s.transferID, pbv1.TransferState_TRANSFER_STATE_COMPLETED, "")
		}
	}
}

func (s *debridStream) waitSwarmReady(ctx context.Context) {
	swarm := s.swarm
	if swarm == nil {
		return
	}
	select {
	case <-swarm.ready:
	case <-ctx.Done():
		return
	}
	swarm.mu.RLock()
	readyErr := swarm.readyErr
	swarm.mu.RUnlock()
	if readyErr != nil {
		s.fail(readyErr)
		return
	}
	if err := s.attachRegion(); err != nil {
		s.fail(err)
		return
	}
	s.runVerifier(ctx)
}

func (s *debridStream) attachRegion() error {
	swarm := s.swarm
	if swarm == nil {
		return errors.New("debrid: missing swarm")
	}
	swarm.mu.RLock()
	t := swarm.torrent
	swarm.mu.RUnlock()
	if t == nil || t.Info() == nil {
		return errors.New("debrid: torrent metadata unavailable")
	}
	files := t.Files()
	if s.fileIndex < 0 || s.fileIndex >= len(files) || isPaddingFile(files[s.fileIndex]) {
		return fmt.Errorf("%w: file_index %d out of range [0, %d)", ErrInvalidDebridSource, s.fileIndex, len(files))
	}
	tf := files[s.fileIndex]
	if s.sizeBytes > 0 && tf.Length() != s.sizeBytes {
		return fmt.Errorf("%w: debrid %d bytes, torrent file %d bytes", ErrDebridSizeMismatch, s.sizeBytes, tf.Length())
	}
	region := &debridRegion{
		fileIndex: s.fileIndex,
		fileStart: tf.Offset(),
		fileLen:   tf.Length(),
		cache:     s.cache,
	}
	swarm.mu.Lock()
	if existing, ok := swarm.regions[s.fileIndex]; ok && existing != region {
		swarm.mu.Unlock()
		return fmt.Errorf("%w: file_index %d already attached", ErrDebridTorrentConflict, s.fileIndex)
	}
	swarm.regions[s.fileIndex] = region
	canonical := swarm.canonical
	swarm.mu.Unlock()
	s.mu.Lock()
	s.infoHash = canonical
	s.mu.Unlock()

	piecesRootHex := ""
	if fi := tf.FileInfo(); fi.PiecesRoot.Ok {
		root := fi.PiecesRoot.Unwrap()
		piecesRootHex = hex.EncodeToString(root[:])
	}
	if s.engine != nil && s.engine.transfers != nil {
		s.engine.transfers.SetMetadata(s.transferID, canonical, piecesRootHex, externalFileDisplayPath(tf), uint64(max(tf.Length(), 0)))
	}
	s.engine.registerDebridAliases(swarm)
	s.engine.bindDebridTorrent(s.transferID, t, tf)
	return nil
}

func (s *debridStream) runVerifier(ctx context.Context) {
	if s == nil || s.swarm == nil {
		return
	}
	ticker := time.NewTicker(debridVerifyInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		done, err := s.verifyAvailablePieces(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.fail(err)
			return
		}
		if done {
			s.markSeeding()
			return
		}
	}
}

// verifyAvailablePieces hashes every fully-covered piece through anacrolix/torrent. A piece is only
// eligible once every Debrid block covering its bytes has been written to the stream cache, so the
// library's hash check can never be fooled by partially downloaded data.
func (s *debridStream) verifyAvailablePieces(ctx context.Context) (bool, error) {
	swarm := s.swarm
	swarm.mu.RLock()
	t := swarm.torrent
	swarm.mu.RUnlock()
	if t == nil || t.Info() == nil {
		return false, nil
	}
	files := t.Files()
	if s.fileIndex < 0 || s.fileIndex >= len(files) {
		return false, nil
	}
	tf := files[s.fileIndex]
	info := t.Info()
	pieceLen := info.PieceLength
	if pieceLen <= 0 {
		return false, nil
	}
	fileStart := tf.Offset()
	fileEnd := fileStart + tf.Length()
	begin := tf.BeginPieceIndex()
	end := tf.EndPieceIndex()
	allWhollyVerified := true
	for pi := begin; pi < end; pi++ {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		pStart := int64(pi) * pieceLen
		pEnd := min(pStart+pieceLen, info.TotalLength())
		if pEnd <= pStart {
			continue
		}
		whollyInside := pStart >= fileStart && pEnd <= fileEnd
		if !whollyInside && !swarm.covers(pStart, pEnd) {
			// Boundary piece shared with an un-attached adjacent file: leave incomplete/advertised-safe.
			continue
		}
		state := t.PieceState(pi)
		if state.Complete {
			continue
		}
		hasV1Hash := info.Piece(pi).V1Hash().Ok
		if state.MissingPieceLayerHash && !hasV1Hash {
			// A magnet-resolved v2 torrent may omit BEP 52 piece layers. Since the Debrid source
			// gives us the canonical file bytes, derive the per-piece Merkle roots locally and mark
			// each piece complete only after the derived file root matches the torrent metainfo.
			if s.cache.IsIngestComplete() && s.v2PieceHashes == nil {
				s.v2HashesOnce.Do(func() {
					s.v2PieceHashes = s.deriveV2PieceHashes(t)
				})
			}
			if _, ok := s.v2PieceHashes[pi]; ok && whollyInside {
				if err := s.waitPieceBlocks(ctx, swarm, pStart, pEnd); err != nil {
					if errors.Is(err, errDebridCoverageLost) {
						continue
					}
					return false, err
				}
				_ = s.markPieceCompleteFromDerivedHash(t, pi)
				continue
			}
			// Also accept layers that arrive later from peers.
			swarm.v2WatchOnce.Do(func() { go watchV2PieceLayerHashes(t) })
			allWhollyVerified = false
			continue
		}
		if err := s.waitPieceBlocks(ctx, swarm, pStart, pEnd); err != nil {
			if errors.Is(err, errDebridCoverageLost) {
				continue
			}
			return false, err
		}
		if !whollyInside && !swarm.covers(pStart, pEnd) {
			// A neighbouring region was detached while we waited (its stream was closed),
			// so the piece is no longer fully covered and must not be hashed from bytes
			// that can only be read back from the torrent-wide spill file.
			continue
		}
		piece := t.Piece(pi)
		if err := piece.VerifyDataContext(ctx); err != nil {
			return false, fmt.Errorf("debrid: verify piece %d: %w", pi, err)
		}
		if !t.PieceState(pi).Complete {
			if whollyInside {
				allWhollyVerified = false
			}
			continue
		}
		if whollyInside {
			// Verified successfully below (state is complete).
		}
	}
	// Re-scan for wholly-inside pieces that are still incomplete.
	for pi := begin; pi < end; pi++ {
		pStart := int64(pi) * pieceLen
		pEnd := min(pStart+pieceLen, info.TotalLength())
		if pStart < fileStart || pEnd > fileEnd {
			continue
		}
		if !t.PieceState(pi).Complete {
			allWhollyVerified = false
			break
		}
	}
	return allWhollyVerified, nil
}

// deriveV2PieceHashes derives BEP 52 per-piece Merkle roots from the fully ingested Debrid file
// bytes after validating the file root against the torrent metainfo. It enables real v2 piece
// verification even when BEP 9/magnet metadata omitted the piece layers.
func (s *debridStream) deriveV2PieceHashes(t *torrent.Torrent) map[int][sha256.Size]byte {
	if s == nil || t == nil || t.Info() == nil || !t.Info().HasV2() || s.cache == nil {
		return nil
	}
	if !s.cache.IsIngestComplete() {
		return nil
	}
	info := t.Info()
	files := t.Files()
	if s.fileIndex < 0 || s.fileIndex >= len(files) {
		return nil
	}
	tf := files[s.fileIndex]
	fi := tf.FileInfo()
	if !fi.PiecesRoot.Ok {
		return nil
	}
	fileRoot := fi.PiecesRoot.Unwrap()
	pieceLen := info.PieceLength
	blockSize := int64(merkle.BlockSize)
	if pieceLen < blockSize || tf.Length() <= pieceLen {
		return nil // single-piece file hashes are already fully described by pieces_root.
	}
	blocksPerPiece := int(pieceLen / blockSize)
	if blocksPerPiece <= 0 {
		return nil
	}
	numPieces := int((tf.Length() + pieceLen - 1) / pieceLen)
	blockHashes := make([][sha256.Size]byte, 0, int((tf.Length()+blockSize-1)/blockSize))
	buf := make([]byte, merkle.BlockSize)
	for off := int64(0); off < tf.Length(); off += blockSize {
		chunk := min(blockSize, tf.Length()-off)
		n, err := s.cache.ReadAt(context.Background(), off, buf[:chunk])
		if err != nil || int64(n) != chunk {
			return nil
		}
		// Match anacrolix/torrent (and BEP 52 file-tail) semantics: the final short block is hashed
		// over its actual bytes; missing blocks in the last piece use the zero pad hash below.
		blockHashes = append(blockHashes, sha256.Sum256(buf[:chunk]))
	}
	layerHashes := make([][sha256.Size]byte, numPieces)
	for p := 0; p < numPieces; p++ {
		start := p * blocksPerPiece
		end := min(start+blocksPerPiece, len(blockHashes))
		pieceBlocks := make([][sha256.Size]byte, blocksPerPiece)
		if start < len(blockHashes) {
			copy(pieceBlocks, blockHashes[start:end])
		}
		layerHashes[p] = merkle.Root(pieceBlocks)
	}
	computedRoot := merkle.RootWithPadHash(layerHashes, metainfo.HashForPiecePad(pieceLen))
	var computedV2 infohash_v2.T
	copy(computedV2[:], computedRoot[:])
	if computedV2 != fileRoot {
		s.engine.logger.Warn("debrid v2 piece-layer derivation root mismatch; deferring to swarm metadata",
			"transfer_id", s.transferID,
			"file_index", s.fileIndex,
		)
		return nil
	}
	out := make(map[int][sha256.Size]byte, numPieces)
	fileStart := tf.Offset()
	fileEnd := fileStart + tf.Length()
	for p := 0; p < numPieces; p++ {
		pi := tf.BeginPieceIndex() + p
		pStart := int64(pi) * pieceLen
		pEnd := min(pStart+pieceLen, info.TotalLength())
		if pStart < fileStart || pEnd > fileEnd {
			continue
		}
		out[pi] = layerHashes[p]
	}
	s.engine.logger.Debug("derived BEP 52 piece hashes for debrid transfer",
		"transfer_id", s.transferID,
		"file_index", s.fileIndex,
		"pieces", numPieces,
	)
	return out
}

func (s *debridStream) markPieceCompleteFromDerivedHash(t *torrent.Torrent, pi int) bool {
	piece := t.Piece(pi)
	if err := piece.Storage().MarkComplete(); err != nil {
		return false
	}
	piece.UpdateCompletion()
	return t.PieceState(pi).Complete
}

func (s *debridStream) waitPieceBlocks(ctx context.Context, swarm *debridSwarm, pStart, pEnd int64) error {
	swarm.mu.RLock()
	regions := make([]*debridRegion, 0, len(swarm.regions))
	for _, region := range swarm.regions {
		regions = append(regions, region)
	}
	swarm.mu.RUnlock()
	for _, region := range regions {
		start := max(pStart, region.fileStart)
		end := min(pEnd, region.fileStart+region.fileLen)
		if start >= end {
			continue
		}
		relStart := start - region.fileStart
		relEnd := end - region.fileStart
		region.cache.Ensure(relStart, relEnd-relStart, debridPriorityReadahead)
		if err := region.cache.WaitDone(ctx, relStart, relEnd); err != nil {
			if errors.Is(err, errDebridCacheClosed) {
				// The region's stream was closed while we waited; treat the piece as
				// no longer covered so the verifier can skip it instead of failing.
				return errDebridCoverageLost
			}
			return err
		}
	}
	return nil
}

func (s *debridStream) markSeeding() {
	s.mu.Lock()
	if s.seeding {
		s.mu.Unlock()
		return
	}
	s.seeding = true
	s.verified = true
	infoHash := s.infoHash
	s.mu.Unlock()
	if s.engine != nil && s.engine.transfers != nil {
		s.engine.transfers.UpdateProgress(s.transferID, s.cache.DoneBytes(), s.cache.ContiguousReady(s.currentReadOffset()), uint64(s.cache.Size()))
		_ = s.engine.transfers.SetState(s.transferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, "")
	}
	s.engine.logger.Info("debrid pieces verified; seeding reciprocally",
		"transfer_id", s.transferID,
		"info_hash", infoHash,
		"file_index", s.fileIndex,
	)
	s.enqueuePromotion()
}

// enqueuePromotion schedules verified-fill auto-promotion once the debrid stream has
// reached SEEDING. Promotion links the verified staging inode into the library; it
// never moves the bytes the stream is seeding from.
func (s *debridStream) enqueuePromotion() {
	if s == nil || s.engine == nil || !s.engine.PromotionEnabled() {
		return
	}
	s.mu.Lock()
	if s.promotionEnqueued || s.promotedContentID != "" || s.promotionFailed || s.closed {
		s.mu.Unlock()
		return
	}
	verified := s.verified
	s.mu.Unlock()
	if !verified {
		return
	}
	cand, ok := s.engine.debridPromotionCandidate(s)
	if !ok {
		s.mu.Lock()
		s.promotionFailed = true
		s.mu.Unlock()
		return
	}
	if s.engine.enqueueVerifiedFill(cand) {
		s.mu.Lock()
		s.promotionEnqueued = true
		s.mu.Unlock()
	}
}

// debridPromotionCandidate builds the promotion candidate for one verified stream.
func (e *SwarmEngine) debridPromotionCandidate(s *debridStream) (FillPromotionCandidate, bool) {
	if e == nil || s == nil || s.swarm == nil {
		return FillPromotionCandidate{}, false
	}
	s.mu.Lock()
	if s.failed || !s.verified {
		s.mu.Unlock()
		return FillPromotionCandidate{}, false
	}
	stagingPath := ""
	if s.cacheDir != "" && s.cache != nil {
		stagingPath = filepath.Join(s.cacheDir, "data.bin")
	}
	filePath := s.filePath
	mimeType := s.mimeType
	size := s.sizeBytes
	infoHash := s.infoHash
	transferID := s.transferID
	s.mu.Unlock()
	if stagingPath == "" || size <= 0 || transferID == "" {
		return FillPromotionCandidate{}, false
	}
	s.swarm.mu.RLock()
	t := s.swarm.torrent
	s.swarm.mu.RUnlock()
	if t == nil || t.Info() == nil {
		return FillPromotionCandidate{}, false
	}
	files := t.Files()
	if s.fileIndex < 0 || s.fileIndex >= len(files) || isPaddingFile(files[s.fileIndex]) {
		return FillPromotionCandidate{}, false
	}
	tf := files[s.fileIndex]
	var piecesRoot []byte
	if fi := tf.FileInfo(); fi.PiecesRoot.Ok {
		root := fi.PiecesRoot.Unwrap()
		piecesRoot = append([]byte(nil), root[:]...)
	}
	var infoHashV2 []byte
	if len(infoHash) == sha256.Size*2 {
		if raw, err := hex.DecodeString(infoHash); err == nil && len(raw) == sha256.Size {
			infoHashV2 = raw
		}
	}
	releaseKey := strings.ToLower(strings.TrimSpace(infoHash))
	if releaseKey == "" {
		releaseKey = strings.TrimSpace(t.Info().BestName())
	}
	canonicalHash, _ := canonicalExternalHashes(t)
	linkHash := strings.ToLower(strings.TrimSpace(canonicalHash))
	if linkHash == "" {
		linkHash = strings.ToLower(strings.TrimSpace(infoHash))
	}
	if linkHash == "" && len(infoHashV2) == sha256.Size {
		linkHash = hex.EncodeToString(infoHashV2)
	}
	rawMeta := torrentMetainfoBytes(t)
	e.persistSeedMetainfoForTorrent(t, linkHash)
	s.mu.Lock()
	provenance := s.provenance
	fileIndex := s.fileIndex
	s.mu.Unlock()
	torrentRelPath := ""
	if fileIndex >= 0 && fileIndex < len(files) && files[fileIndex] != nil {
		torrentRelPath = externalFileDisplayPath(files[fileIndex])
	}
	return FillPromotionCandidate{
		TransferID:     transferID,
		Origin:         library.OriginDebrid,
		StagingPath:    stagingPath,
		RelPath:        filePath,
		TorrentName:    t.Info().BestName(),
		MIME:           mimeType,
		SizeBytes:      size,
		PiecesRoot:     piecesRoot,
		InfoHashV2:     infoHashV2,
		ReleaseKey:     releaseKey,
		InfoHash:       linkHash,
		FileIndex:      fileIndex,
		TorrentRelPath: torrentRelPath,
		Metainfo:       rawMeta,
		Provenance:     provenance,
	}, true
}

// prepareDebridTeardownPromotion waits for any in-flight promotion claim and
// snapshots the promotion candidate while swarm.torrent is still attached.
func (e *SwarmEngine) prepareDebridTeardownPromotion(ctx context.Context, s *debridStream) (FillPromotionCandidate, bool) {
	if e == nil || s == nil || !e.PromotionEnabled() {
		return FillPromotionCandidate{}, false
	}
	s.mu.Lock()
	promoted := s.promotedContentID != ""
	enqueued := s.promotionEnqueued
	verified := s.verified
	failed := s.failed
	cacheDir := s.cacheDir
	s.mu.Unlock()
	if promoted || !verified || failed || cacheDir == "" {
		return FillPromotionCandidate{}, false
	}
	if outcome, ok := e.promotionOutcome(s.transferID); ok && outcome.promoted() {
		return FillPromotionCandidate{}, false
	}
	if enqueued && !e.waitPromotionClaim(ctx, cacheDir, 5*time.Second) {
		e.logger.Warn("debrid teardown promotion still in progress; retaining staged bytes",
			"transfer_id", s.transferID, "info_hash", s.infoHash)
	}
	return e.debridPromotionCandidate(s)
}

// runDebridTeardownPromotion runs the quiescent deferred promotion for a captured candidate.
func (e *SwarmEngine) runDebridTeardownPromotion(s *debridStream, cand FillPromotionCandidate) {
	if e == nil || s == nil {
		return
	}
	promoteCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	res := e.PromoteVerifiedFillDeferred(promoteCtx, cand)
	if res.promoted() {
		s.mu.Lock()
		s.promotedContentID = res.ContentID
		s.mu.Unlock()
		e.logger.Info("debrid fill promoted on teardown",
			"transfer_id", s.transferID, "status", res.Status, "content_id", res.ContentID)
		return
	}
	if res.Status == "failed" || res.Status == "deferred" {
		s.mu.Lock()
		s.promotionFailed = true
		s.mu.Unlock()
		e.logger.Warn("debrid fill promotion skipped on teardown",
			"transfer_id", s.transferID, "reason", res.Reason, "status", res.Status)
	}
}

// promoteDebridOnTeardown is the final synchronous promotion attempt before the
// stream-cache directory is reclaimed. It permits the cross-device copy fallback
// because the transfer is already quiescent.
func (e *SwarmEngine) promoteDebridOnTeardown(ctx context.Context, s *debridStream) {
	cand, ok := e.prepareDebridTeardownPromotion(ctx, s)
	if !ok {
		return
	}
	e.runDebridTeardownPromotion(s, cand)
}

func (s *debridStream) fail(err error) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.failed || s.closed {
		s.mu.Unlock()
		return
	}
	s.failed = true
	s.failErr = err
	infoHash := s.infoHash
	s.mu.Unlock()
	// M28.2: a failed stream must stop being resolvable and must never remain the
	// coverage region for its file. Otherwise a reader opened later resolves the dead
	// stream and waits forever on blocks a stopped pump will never produce.
	if s.engine != nil {
		s.engine.detachFailedDebridStream(s)
	}
	if s.engine != nil && s.engine.transfers != nil {
		s.engine.transfers.Fail(s.transferID, safeDebridErrorMessage(err))
	}
	if s.cancel != nil {
		s.cancel()
	}
	// Unblock every waiter (readers and the block pump) on a cache that can never
	// receive another block.
	if s.cache != nil {
		_ = s.cache.CloseFile()
	}
	s.engine.logger.Warn("debrid transfer failed",
		"transfer_id", s.transferID,
		"info_hash", infoHash,
		"file_index", s.fileIndex,
		"err", safeDebridErrorMessage(err),
	)
}

// detachFailedDebridStream removes a failed stream from its swarm and clears the
// pieces its region no longer covers, in the same critical section that drops the
// stream from the resolvable map.
func (e *SwarmEngine) detachFailedDebridStream(s *debridStream) {
	if e == nil || s == nil {
		return
	}
	var (
		swarm     *debridSwarm
		detached  *debridRegion
		remaining []*debridRegion
	)
	e.mu.Lock()
	seen := make(map[*debridSwarm]struct{})
	for _, candidate := range e.debridSwarms {
		if candidate == nil {
			continue
		}
		if _, ok := seen[candidate]; ok {
			continue
		}
		seen[candidate] = struct{}{}
		candidate.mu.Lock()
		if candidate.streams[s.fileIndex] == s {
			swarm = candidate
			delete(candidate.streams, s.fileIndex)
			if region, ok := candidate.detachRegionLocked(s.fileIndex); ok {
				detached = region
				remaining = candidate.remainingRegionsLocked()
			}
			// Core M33: a freed slot goes to the head waiter (FIFO, no starvation).
			candidate.grantNextWaiterLocked(e.debridStreamLimit())
		}
		candidate.mu.Unlock()
		if swarm != nil {
			break
		}
	}
	e.mu.Unlock()
	if detached == nil || swarm == nil {
		return
	}
	swarm.mu.RLock()
	t := swarm.torrent
	swarm.mu.RUnlock()
	if cleared := swarm.clearUncoveredPieces(t, detached.fileIndex, remaining); cleared > 0 {
		e.logger.Info("debrid failed stream detached; unreadable pieces cleared",
			"event", "debrid_failed_stream_detached",
			"info_hash", s.infoHash,
			"file_index", detached.fileIndex,
			"cleared_pieces", cleared)
	}
}

func (s *debridStream) close() {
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
	if s.cancel != nil {
		s.cancel()
	}
	if s.limiterPacer != nil {
		s.limiterPacer.Close()
	}
}

// OpenReader returns an immediate-playback reader backed by the Debrid block cache.
func (s *debridStream) OpenReader(ctx context.Context) (io.ReadSeekCloser, FileMeta, error) {
	if s == nil || s.cache == nil {
		return nil, FileMeta{}, ErrDebridStreamNotFound
	}
	size := s.cache.Size()
	if size <= 0 {
		return nil, FileMeta{}, fmt.Errorf("%w: source size unknown", ErrDebridUpstream)
	}
	s.mu.Lock()
	if s.failed {
		cause := s.failErr
		s.mu.Unlock()
		if cause != nil {
			return nil, FileMeta{}, fmt.Errorf("%w: %v", ErrDebridStreamFailed, cause)
		}
		return nil, FileMeta{}, ErrDebridStreamFailed
	}
	if s.closed {
		s.mu.Unlock()
		return nil, FileMeta{}, ErrDebridStreamNotFound
	}
	s.readers++
	s.lastAccess = s.engine.clock().UTC()
	s.mu.Unlock()
	if s.engine != nil && s.engine.transfers != nil {
		_ = s.engine.transfers.SetState(s.transferID, pbv1.TransferState_TRANSFER_STATE_STREAMING, "")
	}
	meta := FileMeta{
		InfoHashV2:   nil,
		RelativePath: s.filePath,
		FileName:     path.Base(s.filePath),
		SizeBytes:    size,
		MimeType:     s.mimeType,
		ModTime:      s.engine.clock().UTC(),
		Visibility:   pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		Source:       "debrid_cache",
		TransferID:   s.transferID,
	}
	return &debridReadSeekCloser{stream: s, ctx: ctx}, meta, nil
}

func (s *debridStream) releaseReader() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.readers > 0 {
		s.readers--
	}
	readers := s.readers
	seeding := s.seeding
	s.lastAccess = s.engine.clock().UTC()
	s.mu.Unlock()
	if s.engine == nil || s.engine.transfers == nil {
		return
	}
	if readers > 0 {
		return
	}
	if seeding {
		_ = s.engine.transfers.SetState(s.transferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, "")
		return
	}
	if s.cache != nil && s.cache.IsIngestComplete() {
		_ = s.engine.transfers.SetState(s.transferID, pbv1.TransferState_TRANSFER_STATE_COMPLETED, "")
		return
	}
	_ = s.engine.transfers.SetState(s.transferID, pbv1.TransferState_TRANSFER_STATE_DOWNLOADING, "")
}

func (s *debridStream) touch() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.lastAccess = s.engine.clock().UTC()
	s.mu.Unlock()
}

func (s *debridStream) activeReaders() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readers
}

type debridReadSeekCloser struct {
	stream *debridStream
	ctx    context.Context
	mu     sync.Mutex
	pos    int64
	closed bool
}

func (r *debridReadSeekCloser) Read(p []byte) (int, error) {
	r.mu.Lock()
	stream := r.stream
	pos := r.pos
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return 0, os.ErrClosed
	}
	n, err := stream.cache.ReadAt(r.ctx, pos, p)
	r.mu.Lock()
	r.pos += int64(n)
	newPos := r.pos
	r.mu.Unlock()
	if stream.engine != nil && stream.engine.transfers != nil {
		stream.engine.transfers.SetReadOffset(stream.transferID, newPos)
		stream.engine.transfers.UpdateProgress(stream.transferID, stream.cache.DoneBytes(), stream.cache.ContiguousReady(newPos), uint64(stream.cache.Size()))
	}
	return n, err
}

func (r *debridReadSeekCloser) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	size := int64(0)
	if r.stream != nil && r.stream.cache != nil {
		size = r.stream.cache.Size()
	}
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.pos + offset
	case io.SeekEnd:
		next = size + offset
	default:
		return 0, errors.New("debrid: invalid seek whence")
	}
	if next < 0 {
		return 0, errors.New("debrid: negative seek position")
	}
	r.pos = next
	if r.stream != nil && r.stream.engine != nil && r.stream.engine.transfers != nil {
		r.stream.engine.transfers.SetReadOffset(r.stream.transferID, next)
	}
	return next, nil
}

func (r *debridReadSeekCloser) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()
	r.stream.releaseReader()
	return nil
}

// getOrCreateDebridSwarm creates (or returns) the single owned publicClient torrent for an info hash.
func (e *SwarmEngine) getOrCreateDebridSwarm(parsed *parsedExternalTorrent, displayName string) (*debridSwarm, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, errors.New("debrid: swarm engine closed")
	}
	if e.debridClosingLocked(parsed.requestedHash, parsed.shortHash.HexString()) {
		return nil, ErrDebridStreamClosing
	}
	if existing := e.lookupDebridSwarmLocked(parsed); existing != nil {
		return existing, nil
	}

	spec, err := e.buildDebridTorrentSpec(parsed, displayName)
	if err != nil {
		return nil, err
	}
	spec.DeferStorageOpen = true
	spec.DisallowDataDownload = true
	spec.DisallowDataUpload = false // Public Reciprocity Principle: always upload when pieces verify.

	t, isNew, err := e.addExternalPublicTorrent(spec, parsed)
	if err != nil {
		return nil, fmt.Errorf("debrid: add torrent to publicClient: %w", err)
	}
	if !isNew {
		// Another swarm (group share or external public stream) owns this torrent; never replace it.
		return nil, fmt.Errorf("%w: info_hash %s already active on publicClient", ErrDebridTorrentConflict, parsed.requestedHash)
	}

	cacheDir := filepath.Join(e.streamCacheDir, "debrid", parsed.requestedHash)
	if err := os.MkdirAll(cacheDir, 0o750); err != nil {
		t.Drop()
		return nil, fmt.Errorf("debrid: create swarm cache dir: %w", err)
	}
	swarm := &debridSwarm{
		engine:    e,
		keys:      make(map[string]struct{}),
		torrent:   t,
		spillPath: filepath.Join(cacheDir, "data.spill"),
		cacheDir:  cacheDir,
		regions:   make(map[int]*debridRegion),
		streams:   make(map[int]*debridStream),
		ready:     make(chan struct{}),
	}
	for _, key := range []string{parsed.requestedHash} {
		if key != "" {
			swarm.keys[strings.ToLower(key)] = struct{}{}
		}
	}
	if parsed.hasV1 {
		swarm.keys[parsed.v1Hash.HexString()] = struct{}{}
	}
	if parsed.hasV2 {
		swarm.keys[parsed.v2Hash.HexString()] = struct{}{}
	}
	e.debridSwarms[parsed.requestedHash] = swarm
	e.debridWG.Add(1)
	go func() {
		defer e.debridWG.Done()
		e.watchDebridSwarm(swarm)
	}()
	return swarm, nil
}

// lookupDebridSwarm resolves an existing Debrid swarm without creating one.
func (e *SwarmEngine) lookupDebridSwarm(parsed *parsedExternalTorrent) *debridSwarm {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.lookupDebridSwarmLocked(parsed)
}

// atStreamCap reports the current open-file count and whether it reached limit.
func (swarm *debridSwarm) atStreamCap(limit int) (int, bool) {
	if swarm == nil {
		return 0, false
	}
	if limit <= 0 {
		limit = debridDefaultMaxOpenStreamsPerSwarm
	}
	swarm.mu.RLock()
	defer swarm.mu.RUnlock()
	open := len(swarm.streams) + swarm.pendingOpens
	return open, open >= limit
}

// DebridSwarmStreamStats is the per-torrent open-stream diagnostic snapshot (M28.3).
type DebridSwarmStreamStats struct {
	InfoHash     string
	Open         int
	Pending      int
	Limit        int
	Waiting      int
	OldestWaitMS int64
}

// DebridStreamStats reports open and reserved file streams per Debrid torrent. It is a
// read-only accessor over existing swarm state: no new subsystem and no proto field.
func (e *SwarmEngine) DebridStreamStats() []DebridSwarmStreamStats {
	if e == nil {
		return nil
	}
	limit := e.debridStreamLimit()
	e.mu.RLock()
	swarms := make([]*debridSwarm, 0, len(e.debridSwarms))
	seen := make(map[*debridSwarm]struct{}, len(e.debridSwarms))
	hashes := make([]string, 0, len(e.debridSwarms))
	for hash, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		if _, ok := seen[swarm]; ok {
			continue
		}
		seen[swarm] = struct{}{}
		swarms = append(swarms, swarm)
		hashes = append(hashes, hash)
	}
	e.mu.RUnlock()
	out := make([]DebridSwarmStreamStats, 0, len(swarms))
	now := e.clock()
	for i, swarm := range swarms {
		swarm.mu.RLock()
		open, pending := len(swarm.streams), swarm.pendingOpens
		waiting, oldestMS, _, _, _ := snapshotOpenQueueLocked(swarm, now)
		swarm.mu.RUnlock()
		out = append(out, DebridSwarmStreamStats{
			InfoHash: hashes[i], Open: open, Pending: pending, Limit: limit,
			Waiting: waiting, OldestWaitMS: oldestMS,
		})
	}
	return out
}

// openQueueWait resolves the bounded wait for one open. A nil request value uses
// the engine policy; an explicit 0 keeps the M28.3 immediate refusal; a positive
// value is clamped to the engine maximum.
func (e *SwarmEngine) openQueueWait(reqMS *uint32) time.Duration {
	if e == nil {
		return 0
	}
	maxWait := e.openQueueMaxWait
	if reqMS == nil {
		return maxWait
	}
	requested := time.Duration(*reqMS) * time.Millisecond
	if requested <= 0 {
		return 0
	}
	if maxWait <= 0 || requested < maxWait {
		return requested
	}
	return maxWait
}

// debridStreamLimit returns the effective per-torrent open-file cap (M28.3).
func (e *SwarmEngine) debridStreamLimit() int {
	if e != nil && e.debridMaxOpenStreams > 0 {
		return e.debridMaxOpenStreams
	}
	return debridDefaultMaxOpenStreamsPerSwarm
}

// reserveStreamSlot reserves room for one more file of this torrent. It counts both
// registered streams and in-flight reservations, so concurrent opens cannot overshoot
// the cap between the check and the registration.
func (swarm *debridSwarm) reserveStreamSlot(limit int) error {
	if swarm == nil {
		return nil
	}
	if limit <= 0 {
		limit = debridDefaultMaxOpenStreamsPerSwarm
	}
	swarm.mu.Lock()
	defer swarm.mu.Unlock()
	open := len(swarm.streams) + swarm.pendingOpens
	if open >= limit {
		return fmt.Errorf("%w: %d of %d files open for this torrent",
			ErrDebridStreamLimitReached, open, limit)
	}
	swarm.pendingOpens++
	return nil
}

// releasePendingStreamSlot drops an uncommitted reservation.
func (swarm *debridSwarm) releasePendingStreamSlot() {
	if swarm == nil {
		return
	}
	swarm.mu.Lock()
	if swarm.pendingOpens > 0 {
		swarm.pendingOpens--
	}
	swarm.mu.Unlock()
}

// commitStreamLocked publishes a stream and converts its reservation into an open
// slot. The caller must hold swarm.mu.
func (swarm *debridSwarm) commitStreamLocked(stream *debridStream, key string) {
	if swarm == nil || stream == nil {
		return
	}
	swarm.streams[stream.fileIndex] = stream
	if swarm.pendingOpens > 0 {
		swarm.pendingOpens--
	}
	if key != "" {
		swarm.keys[key] = struct{}{}
	}
}

func (e *SwarmEngine) lookupDebridSwarmLocked(parsed *parsedExternalTorrent) *debridSwarm {
	if parsed == nil || e.debridSwarms == nil {
		return nil
	}
	candidates := []string{parsed.requestedHash}
	if parsed.hasV1 {
		candidates = append(candidates, parsed.v1Hash.HexString())
	}
	if parsed.hasV2 {
		candidates = append(candidates, parsed.v2Hash.HexString())
	}
	for _, cand := range candidates {
		if cand == "" {
			continue
		}
		if swarm, ok := e.debridSwarms[strings.ToLower(cand)]; ok && swarm != nil {
			return swarm
		}
	}
	return nil
}

func (e *SwarmEngine) buildDebridTorrentSpec(parsed *parsedExternalTorrent, displayName string) (*torrent.TorrentSpec, error) {
	if mi, ok := e.loadDebridMetaInfo(parsed); ok {
		spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
		if err == nil {
			if spec.DisplayName == "" {
				spec.DisplayName = displayName
			}
			// Source/magnet and locally cached metainfo trackers (already merged
			// into parsed.spec) take priority over the cache's own tier order.
			// Request-supplied trackers are deliberately excluded here: they are
			// applied by addExternalPublicTorrent only after a brand-new external
			// swarm is created, so a Debrid conflict against an existing
			// group/public torrent can never merge them. cleanTrackerTiers
			// preserves tier structure and drops duplicates by first occurrence.
			// Milestone 17: cached metainfo trackers are recorded as origin
			// "metainfo"; request/source trackers are recorded by
			// addExternalPublicTorrent so the diagnostics registry sees the same
			// combined configuration without double-recording request trackers.
			cachedMetainfoTiers := cleanTrackerTiers(spec.Trackers)
			combined := make([][]string, 0, len(parsed.spec.Trackers)+len(spec.Trackers))
			combined = append(combined, parsed.spec.Trackers...)
			combined = append(combined, spec.Trackers...)
			spec.Trackers = cleanTrackerTiers(combined)
			if len(cachedMetainfoTiers) > 0 {
				if infoHashHex := trackerRecordInfoHashHex(parsed); infoHashHex != "" {
					e.recordTrackers(infoHashHex, cachedMetainfoTiers, "metainfo", false)
				}
			}
			return spec, nil
		}
	}
	spec := &torrent.TorrentSpec{
		DisplayName: displayName,
		AddTorrentOpts: torrent.AddTorrentOpts{
			InfoHashV2: parsed.spec.InfoHashV2,
		},
	}
	if parsed.hasV2 {
		spec.AddTorrentOpts.InfoHashV2 = g.Some(parsed.v2Hash)
	}
	if parsed.hasV1 {
		spec.InfoHash = parsed.v1Hash
	}
	spec.Trackers = cleanTrackerTiers(parsed.spec.Trackers)
	spec.PeerAddrs = append([]string(nil), parsed.spec.PeerAddrs...)
	return spec, nil
}

// validateDebridFileIndex rejects a file selection that cannot exist, using the
// locally cached torrent metainfo. Without cached metainfo the file list is only
// known after BEP 9 resolves, so the asynchronous check in attachRegion remains
// the backstop; with it, the caller gets a deterministic error before any provider
// probe, stream, transfer or cache file is created.
func (e *SwarmEngine) validateDebridFileIndex(parsed *parsedExternalTorrent, req DebridStreamRequest) error {
	if e == nil || parsed == nil {
		return nil
	}
	mi, ok := e.loadDebridMetaInfo(parsed)
	if !ok || mi == nil {
		return nil
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return nil
	}
	files := info.UpvertedFiles()
	if req.FileIndex < 0 || req.FileIndex >= len(files) {
		return fmt.Errorf("%w: file_index %d out of range [0,%d)",
			ErrDebridFileIndexOutOfRange, req.FileIndex, len(files))
	}
	file := files[req.FileIndex]
	if strings.Contains(file.Attr, "p") {
		return fmt.Errorf("%w: file_index %d is a padding file", ErrDebridFileIndexOutOfRange, req.FileIndex)
	}
	if req.SizeBytes > 0 && file.Length > 0 && int64(req.SizeBytes) != file.Length {
		return fmt.Errorf("%w: requested %d bytes, torrent file %d bytes",
			ErrDebridSizeMismatch, req.SizeBytes, file.Length)
	}
	return nil
}

func (e *SwarmEngine) loadDebridMetaInfo(parsed *parsedExternalTorrent) (*metainfo.MetaInfo, bool) {
	if e.manifestsDir == "" || parsed == nil {
		return nil, false
	}
	candidates := []string{parsed.requestedHash}
	if parsed.hasV2 {
		candidates = append(candidates, parsed.v2Hash.HexString())
	}
	if parsed.hasV1 {
		candidates = append(candidates, parsed.v1Hash.HexString())
	}
	seen := make(map[string]struct{}, len(candidates))
	for _, cand := range candidates {
		cand = strings.ToLower(strings.TrimSpace(cand))
		if cand == "" {
			continue
		}
		if _, ok := seen[cand]; ok {
			continue
		}
		seen[cand] = struct{}{}
		mi, err := metainfo.LoadFromFile(filepath.Join(e.manifestsDir, cand+".torrent"))
		if err == nil && mi != nil {
			return mi, true
		}
	}
	return nil, false
}

func (e *SwarmEngine) watchDebridSwarm(swarm *debridSwarm) {
	if swarm == nil {
		return
	}
	t := swarm.torrent
	select {
	case <-t.GotInfo():
	case <-t.Closed():
		swarm.setReadyErr(errors.New("debrid: torrent closed before metadata arrived"))
		return
	case <-e.rootCtx.Done():
		return
	}

	canonHash, aliases := canonicalExternalHashes(t)
	swarm.mu.Lock()
	swarm.canonical = canonHash
	for _, alias := range aliases {
		swarm.keys[strings.ToLower(alias)] = struct{}{}
	}
	swarm.mu.Unlock()

	// Cache raw metainfo under ManifestsDir for fast future re-opens (never a private catalog).
	mi := t.Metainfo()
	// Never persist tracker URLs (including request-scoped or configured fallback
	// trackers) into the metainfo cache. The info bytes and piece layers are all
	// that is needed for future opens; trackers are supplied by the current
	// request or the per-process fallback list.
	mi.Announce = ""
	mi.AnnounceList = nil
	var buf bytes.Buffer
	if err := mi.Write(&buf); err == nil && buf.Len() > 0 {
		raw := buf.Bytes()
		_ = e.saveVerifiedMetaInfoAliases(canonHash, raw)
	}

	swarm.mu.Lock()
	spillPath := swarm.spillPath
	swarm.mu.Unlock()
	storage, err := newDebridTorrentStorage(swarm, spillPath, t.Length())
	if err != nil {
		swarm.setReadyErr(err)
		return
	}
	openCtx, cancel := context.WithTimeout(e.rootCtx, 30*time.Second)
	err = t.OpenStorage(openCtx, storage)
	cancel()
	if err != nil {
		_ = storage.Close()
		swarm.setReadyErr(fmt.Errorf("debrid: open torrent storage: %w", err))
		return
	}
	t.AllowDataDownload()
	t.AllowDataUpload()
	if t.Info() != nil && t.Info().HasV2() {
		go watchV2PieceLayerHashes(t)
	}

	swarm.mu.Lock()
	swarm.storage = storage
	swarm.mu.Unlock()
	e.registerDebridAliases(swarm)
	swarm.readyOnce.Do(func() { close(swarm.ready) })
}

func (swarm *debridSwarm) setReadyErr(err error) {
	if swarm == nil {
		return
	}
	swarm.mu.Lock()
	if swarm.readyErr == nil {
		swarm.readyErr = err
	}
	swarm.mu.Unlock()
	swarm.readyOnce.Do(func() { close(swarm.ready) })
}

func (e *SwarmEngine) registerDebridAliases(swarm *debridSwarm) {
	if swarm == nil {
		return
	}
	swarm.mu.RLock()
	aliases := make([]string, 0, len(swarm.keys))
	for k := range swarm.keys {
		aliases = append(aliases, k)
	}
	swarm.mu.RUnlock()
	e.mu.Lock()
	for _, alias := range aliases {
		e.debridSwarms[alias] = swarm
	}
	e.mu.Unlock()
}

func (swarm *debridSwarm) regionAt(abs int64) (*debridRegion, int64, bool) {
	if swarm == nil {
		return nil, 0, false
	}
	swarm.mu.RLock()
	defer swarm.mu.RUnlock()
	for _, region := range swarm.regions {
		if abs >= region.fileStart && abs < region.fileStart+region.fileLen {
			return region, abs - region.fileStart, true
		}
	}
	return nil, 0, false
}

func (swarm *debridSwarm) covers(start, end int64) bool {
	if swarm == nil || end <= start {
		return false
	}
	swarm.mu.RLock()
	regions := make([]*debridRegion, 0, len(swarm.regions))
	for _, region := range swarm.regions {
		regions = append(regions, region)
	}
	swarm.mu.RUnlock()
	sort.Slice(regions, func(i, j int) bool { return regions[i].fileStart < regions[j].fileStart })
	cursor := start
	for _, region := range regions {
		rStart := region.fileStart
		rEnd := region.fileStart + region.fileLen
		if rStart > cursor {
			break
		}
		if rEnd > cursor {
			cursor = rEnd
			if cursor >= end {
				return true
			}
		}
	}
	return cursor >= end
}

// detachRegionLocked removes the region for fileIndex from the shared swarm and returns it.
// The caller must hold swarm.mu. Detaching in the same critical section that removes the
// stream keeps "stream gone, region present" unobservable by a concurrent re-open.
func (swarm *debridSwarm) detachRegionLocked(fileIndex int) (*debridRegion, bool) {
	if swarm == nil {
		return nil, false
	}
	region, ok := swarm.regions[fileIndex]
	if !ok || region == nil {
		return nil, false
	}
	delete(swarm.regions, fileIndex)
	return region, true
}

// remainingRegionsLocked snapshots the regions still attached to the swarm.
// The caller must hold swarm.mu.
func (swarm *debridSwarm) remainingRegionsLocked() []*debridRegion {
	if swarm == nil {
		return nil
	}
	out := make([]*debridRegion, 0, len(swarm.regions))
	for _, region := range swarm.regions {
		if region != nil {
			out = append(out, region)
		}
	}
	return out
}

// clearUncoveredPieces marks every complete piece in the detached file's span as incomplete
// when the regions that remain cannot supply the whole piece range. Without this the swarm
// would keep advertising (and trying to serve from a closing cache) bytes it can no longer
// read. Returns the number of pieces cleared.
func (swarm *debridSwarm) clearUncoveredPieces(t *torrent.Torrent, fileIndex int, remaining []*debridRegion) int {
	if swarm == nil || t == nil || t.Info() == nil {
		return 0
	}
	files := t.Files()
	if fileIndex < 0 || fileIndex >= len(files) {
		return 0
	}
	tf := files[fileIndex]
	if tf == nil {
		return 0
	}
	info := t.Info()
	pieceLen := info.PieceLength
	if pieceLen <= 0 {
		return 0
	}
	sorted := append([]*debridRegion(nil), remaining...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].fileStart < sorted[j].fileStart })
	total := info.TotalLength()
	cleared := 0
	for pi := tf.BeginPieceIndex(); pi < tf.EndPieceIndex(); pi++ {
		pStart := int64(pi) * pieceLen
		pEnd := min(pStart+pieceLen, total)
		if pEnd <= pStart {
			continue
		}
		if !t.PieceState(pi).Complete {
			continue
		}
		if debridRegionsCover(sorted, pStart, pEnd) {
			continue
		}
		piece := t.Piece(pi)
		if err := piece.Storage().MarkNotComplete(); err != nil {
			continue
		}
		piece.UpdateCompletion()
		cleared++
	}
	return cleared
}

// debridRegionsCover reports whether the given regions jointly cover [start, end).
// The slice must be sorted by fileStart.
func debridRegionsCover(regions []*debridRegion, start, end int64) bool {
	if end <= start {
		return false
	}
	cursor := start
	for _, region := range regions {
		if region == nil {
			continue
		}
		rStart := region.fileStart
		rEnd := region.fileStart + region.fileLen
		if rStart > cursor {
			break
		}
		if rEnd > cursor {
			cursor = rEnd
			if cursor >= end {
				return true
			}
		}
	}
	return cursor >= end
}

// ---------------------------------------------------------------------------
// Block cache
// ---------------------------------------------------------------------------

type debridBlockState uint8

const (
	debridBlockPending debridBlockState = iota
	debridBlockFetching
	debridBlockDone
)

type debridBlockCache struct {
	mu     sync.Mutex
	file   *os.File
	size   int64
	states []debridBlockState
	done   int64
	closed bool

	wanted   [4]map[int64]struct{}
	wantPrio map[int64]int
	attempts map[int64]int

	notify      chan struct{}
	ingestDone  bool
	onBlockDone func(done uint64)
}

func newDebridBlockCache(file *os.File, size int64, onDone func(done uint64)) *debridBlockCache {
	c := &debridBlockCache{
		file:        file,
		notify:      make(chan struct{}),
		wantPrio:    make(map[int64]int),
		attempts:    make(map[int64]int),
		onBlockDone: onDone,
	}
	for i := range c.wanted {
		c.wanted[i] = make(map[int64]struct{})
	}
	c.setSizeLocked(size)
	return c
}

func (c *debridBlockCache) setSizeLocked(size int64) {
	if size <= 0 || size == c.size {
		return
	}
	c.size = size
	numBlocks := int((size + debridBlockSize - 1) / debridBlockSize)
	if cap(c.states) >= numBlocks {
		c.states = c.states[:numBlocks]
	} else {
		next := make([]debridBlockState, numBlocks)
		copy(next, c.states)
		c.states = next
	}
}

// Resize updates the known total size and grows the block state table.
func (c *debridBlockCache) Resize(size int64) error {
	if size <= 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.size > 0 && c.size != size {
		return fmt.Errorf("%w: source length changed %d -> %d", ErrDebridSizeMismatch, c.size, size)
	}
	c.setSizeLocked(size)
	if c.file != nil {
		if err := c.file.Truncate(size); err != nil {
			return fmt.Errorf("debrid: resize cache file: %w", err)
		}
	}
	c.broadcastLocked()
	return nil
}

func (c *debridBlockCache) Size() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}

func (c *debridBlockCache) Ensure(off, length int64, priority int) {
	if c == nil || length <= 0 {
		return
	}
	if priority < 0 || priority > debridPrioritySequential {
		priority = debridPrioritySequential
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureLocked(off, length, priority)
}

func (c *debridBlockCache) ensureLocked(off, length int64, priority int) {
	if c.size <= 0 || c.closed {
		return
	}
	if off < 0 {
		off = 0
	}
	end := min(off+length, c.size)
	if end <= off {
		return
	}
	first := off / debridBlockSize
	last := (end + debridBlockSize - 1) / debridBlockSize
	for idx := first; idx < last; idx++ {
		if idx < 0 || idx >= int64(len(c.states)) {
			continue
		}
		if c.states[idx] != debridBlockPending {
			continue
		}
		if existing, ok := c.wantPrio[idx]; ok {
			if priority >= existing {
				continue
			}
			delete(c.wanted[existing], idx)
		}
		c.wanted[priority][idx] = struct{}{}
		c.wantPrio[idx] = priority
	}
	c.broadcastLocked()
}

func (c *debridBlockCache) NextBlock(ctx context.Context) (int64, bool) {
	if c == nil {
		return 0, false
	}
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, false
		}
		for prio := 0; prio < len(c.wanted); prio++ {
			if len(c.wanted[prio]) == 0 {
				continue
			}
			var best int64 = -1
			for idx := range c.wanted[prio] {
				if best == -1 || idx < best {
					best = idx
				}
			}
			delete(c.wanted[prio], best)
			delete(c.wantPrio, best)
			c.states[best] = debridBlockFetching
			c.mu.Unlock()
			return best, true
		}
		ch := c.notify
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, false
		case <-ch:
		}
	}
}

func (c *debridBlockCache) CompleteBlock(idx int64, data []byte) error {
	if c == nil || idx < 0 {
		return nil
	}
	c.mu.Lock()
	if c.closed || idx >= int64(len(c.states)) {
		c.mu.Unlock()
		return nil
	}
	off := idx * debridBlockSize
	c.mu.Unlock()
	if len(data) > 0 {
		if _, err := c.file.WriteAt(data, off); err != nil {
			return fmt.Errorf("debrid: write block cache: %w", err)
		}
	}
	c.mu.Lock()
	if c.states[idx] != debridBlockDone {
		c.states[idx] = debridBlockDone
		c.done += int64(len(data))
	}
	delete(c.attempts, idx)
	done := c.done
	c.broadcastLocked()
	c.mu.Unlock()
	if c.onBlockDone != nil {
		c.onBlockDone(uint64(done))
	}
	return nil
}

// RetryOrFail requeues a failed block or reports that the retry budget is exhausted.
func (c *debridBlockCache) RetryOrFail(idx int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempts[idx]++
	if c.attempts[idx] >= debridFetchRetryLimit {
		c.closed = true
		c.broadcastLocked()
		return true
	}
	if idx < 0 || idx >= int64(len(c.states)) {
		return true
	}
	c.states[idx] = debridBlockPending
	c.wanted[debridPrioritySequential][idx] = struct{}{}
	c.wantPrio[idx] = debridPrioritySequential
	c.broadcastLocked()
	return false
}

func (c *debridBlockCache) WaitDone(ctx context.Context, from, to int64) error {
	if c == nil {
		return nil
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.mu.Lock()
		fromBlock := max(from, 0) / debridBlockSize
		toBlock := (min(to, c.size) + debridBlockSize - 1) / debridBlockSize
		allDone := true
		if c.size <= 0 || toBlock <= fromBlock {
			c.mu.Unlock()
			return nil
		}
		for idx := fromBlock; idx < toBlock; idx++ {
			if idx >= int64(len(c.states)) || c.states[idx] != debridBlockDone {
				allDone = false
				break
			}
		}
		if allDone {
			c.mu.Unlock()
			return nil
		}
		// A closed cache can never complete the requested range: report it instead of
		// blocking forever on a notify channel that will not fire again.
		if c.closed {
			c.mu.Unlock()
			return errDebridCacheClosed
		}
		ch := c.notify
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (c *debridBlockCache) ReadAt(ctx context.Context, off int64, p []byte) (int, error) {
	if c == nil {
		return 0, io.EOF
	}
	size := c.Size()
	if size <= 0 {
		return 0, fmt.Errorf("%w: source size unknown", ErrDebridUpstream)
	}
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if off >= size {
		return 0, io.EOF
	}
	if int64(len(p)) > size-off {
		p = p[:size-off]
	}
	if len(p) == 0 {
		return 0, nil
	}
	// Prioritize requested bytes plus a read-ahead window.
	c.Ensure(off, int64(len(p)), debridPriorityNow)
	c.Ensure(off+int64(len(p)), min(debridReadaheadBytes, size-off-int64(len(p))), debridPriorityReadahead)
	if err := c.WaitDone(ctx, off, off+int64(len(p))); err != nil {
		return 0, err
	}
	n, err := c.readAtDirect(p, off)
	if errors.Is(err, io.EOF) && n > 0 {
		err = nil
	}
	return n, err
}

func (c *debridBlockCache) readAtDirect(p []byte, off int64) (int, error) {
	c.mu.Lock()
	file := c.file
	closed := c.closed && !c.ingestCompleteLocked()
	c.mu.Unlock()
	if file == nil || closed {
		return 0, os.ErrClosed
	}
	return file.ReadAt(p, off)
}

func (c *debridBlockCache) IsIngestComplete() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ingestCompleteLocked()
}

func (c *debridBlockCache) ingestCompleteLocked() bool {
	if c.size <= 0 {
		return false
	}
	for _, st := range c.states {
		if st != debridBlockDone {
			return false
		}
	}
	return true
}

func (c *debridBlockCache) DoneBytes() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return uint64(max(c.done, 0))
}

func (c *debridBlockCache) ContiguousReady(from int64) uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.size <= 0 || from < 0 {
		return 0
	}
	if from >= c.size {
		return 0
	}
	idx := from / debridBlockSize
	var ready int64
	for ; idx < int64(len(c.states)); idx++ {
		if c.states[idx] != debridBlockDone {
			break
		}
		ready += debridBlockSize
	}
	if from+ready > c.size {
		ready = c.size - from
	}
	if ready < 0 {
		ready = 0
	}
	return uint64(ready)
}

func (c *debridBlockCache) blockDone(relOff int64) bool {
	if c == nil || relOff < 0 {
		return false
	}
	idx := relOff / debridBlockSize
	c.mu.Lock()
	defer c.mu.Unlock()
	if idx < 0 || idx >= int64(len(c.states)) {
		return false
	}
	return c.states[idx] == debridBlockDone
}

func (c *debridBlockCache) StopWorkers() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	c.ingestDone = true
	c.broadcastLocked()
	c.mu.Unlock()
}

// CloseFile releases the sparse cache file descriptor after all ingestion/readers have stopped.
func (c *debridBlockCache) CloseFile() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.broadcastLocked()
	if c.file == nil {
		return nil
	}
	file := c.file
	c.file = nil
	return file.Close()
}

func (c *debridBlockCache) WaitSize(ctx context.Context) bool {
	for {
		c.mu.Lock()
		if c.size > 0 {
			c.mu.Unlock()
			return true
		}
		if c.closed {
			c.mu.Unlock()
			return false
		}
		ch := c.notify
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-ch:
		}
	}
}

func (c *debridBlockCache) broadcastLocked() {
	close(c.notify)
	c.notify = make(chan struct{})
}

// ---------------------------------------------------------------------------
// URL validation, header hygiene and redaction
// ---------------------------------------------------------------------------

func validateDebridSourceURL(raw string, allowLoopbackHTTP bool) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: https_url is required", ErrInvalidDebridSource)
	}
	if strings.ContainsAny(trimmed, "\r\n\x00") {
		return nil, fmt.Errorf("%w: invalid characters in https_url", ErrInvalidDebridSource)
	}
	u, err := url.Parse(trimmed)
	if err != nil || !u.IsAbs() {
		return nil, fmt.Errorf("%w: malformed https_url", ErrInvalidDebridSource)
	}
	switch strings.ToLower(u.Scheme) {
	case "https", "http":
		// Validated below.
	default:
		return nil, fmt.Errorf("%w: scheme %q (only https is accepted; loopback http is test-only)", ErrDebridSchemeNotAllowed, u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("%w: malformed https_url", ErrInvalidDebridSource)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: embedded credentials are not allowed in https_url", ErrInvalidDebridSource)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		// Accepted.
	case "http":
		if !allowLoopbackHTTP {
			return nil, fmt.Errorf("%w: plain http is only allowed for loopback test servers", ErrDebridSchemeNotAllowed)
		}
		host := u.Hostname()
		if !isLoopbackHost(host) {
			return nil, fmt.Errorf("%w: host %q", ErrDebridLoopbackForbidden, host)
		}
	}
	u.Fragment = ""
	return u, nil
}

func isLoopbackHost(host string) bool {
	host = strings.Trim(host, "[]")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func redactDebridSource(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return "<redacted-debrid-url>"
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		scheme = "https"
	}
	return scheme + "://" + u.Host + "/..."
}

func sanitizeDebridHeaders(in map[string]string) (http.Header, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make(http.Header, len(in))
	for rawName, rawValue := range in {
		name := strings.TrimSpace(rawName)
		if name == "" || !validHeaderName(name) {
			return nil, fmt.Errorf("%w: invalid http_headers name", ErrInvalidDebridSource)
		}
		value := strings.TrimSpace(rawValue)
		if strings.ContainsAny(value, "\r\n\x00") {
			return nil, fmt.Errorf("%w: invalid http_headers value", ErrInvalidDebridSource)
		}
		switch strings.ToLower(name) {
		case "host", "connection", "content-length", "transfer-encoding", "range", "accept-encoding":
			continue
		}
		out.Set(name, value)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func validHeaderName(name string) bool {
	for _, r := range name {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			continue
		}
		switch r {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		}
		return false
	}
	return true
}

func applyDebridHeaders(dst http.Header, src http.Header) {
	if dst == nil || src == nil {
		return
	}
	for name, values := range src {
		for _, value := range values {
			dst.Add(name, value)
		}
	}
}

type debridSensitiveHeadersKey struct{}

// debridRequestContext records caller-provided header names so redirect handling can strip secrets
// on cross-origin hops without dropping protocol-critical headers such as Range.
func debridRequestContext(ctx context.Context, headers http.Header) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	return context.WithValue(ctx, debridSensitiveHeadersKey{}, names)
}

// newDebridHTTPClient builds the hardened pure-Go HTTP client used for Debrid HTTPS sources.
// Redirects are re-validated and cross-origin redirects never receive caller-provided headers
// (which may contain bearer tokens), preventing secret leakage to CDN/other hosts.
func newDebridHTTPClient(allowLoopbackHTTP bool) *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		ForceAttemptHTTP2:     true,
		DisableCompression:    true,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("debrid: too many redirects")
			}
			if _, err := validateDebridSourceURL(req.URL.String(), allowLoopbackHTTP); err != nil {
				return err
			}
			if len(via) > 0 && !strings.EqualFold(via[0].URL.Host, req.URL.Host) {
				if names, ok := req.Context().Value(debridSensitiveHeadersKey{}).([]string); ok {
					for _, name := range names {
						req.Header.Del(name)
					}
				}
				req.Header.Del("Authorization")
				req.Header.Del("Cookie")
				req.Header.Del("Proxy-Authorization")
			}
			return nil
		},
	}
}

// safeDebridErrorMessage converts internal errors into short, non-secret diagnostics.
func safeDebridErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, ErrDebridSchemeNotAllowed):
		return "source URL scheme not allowed (https required)"
	case errors.Is(err, ErrDebridLoopbackForbidden):
		return "plain http sources must target a loopback host"
	case errors.Is(err, ErrDebridTorrentConflict):
		return "torrent already active with incompatible storage"
	case errors.Is(err, ErrDebridSizeMismatch):
		return "source size does not match torrent metainfo"
	case errors.Is(err, ErrDebridStreamNotFound):
		return "debrid transfer stream not found"
	case errors.Is(err, ErrDebridUpstream):
		return "upstream source request failed"
	case errors.Is(err, context.Canceled):
		return "transfer canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "transfer deadline exceeded"
	case errors.Is(err, ErrInvalidDebridSource):
		return "invalid debrid source request"
	default:
		return sanitizeTransferError("debrid transfer failed")
	}
}

func waitDebridTokens(ctx context.Context, limiter *rate.Limiter, n int) error {
	if limiter == nil || n <= 0 || limiter.Limit() == rate.Inf {
		return nil
	}
	for n > 0 {
		chunk := min(n, limiter.Burst())
		if chunk <= 0 {
			chunk = 1
		}
		if err := limiter.WaitN(ctx, chunk); err != nil {
			return err
		}
		n -= chunk
	}
	return nil
}

// ---------------------------------------------------------------------------
// Transfer bindings, telemetry sampling and cache eviction
// ---------------------------------------------------------------------------

func (e *SwarmEngine) registerTransferBinding(id string, binding *transferBinding) {
	if e == nil || id == "" || binding == nil {
		return
	}
	e.mu.Lock()
	if e.transferBindings == nil {
		e.transferBindings = make(map[string]*transferBinding)
	}
	e.transferBindings[id] = binding
	e.mu.Unlock()
}

// TransferTracker exposes the engine's live transfer registry for gRPC/telemetry consumers.
func (e *SwarmEngine) TransferTracker() *TransferTracker {
	if e == nil {
		return nil
	}
	return e.transfers
}

func (e *SwarmEngine) bindDebridTorrent(id string, t *torrent.Torrent, f *torrent.File) {
	e.mu.Lock()
	if binding, ok := e.transferBindings[id]; ok {
		binding.torrent = t
		binding.file = f
	}
	e.mu.Unlock()
}

func (e *SwarmEngine) unregisterTransferBinding(id string) {
	if e == nil {
		return
	}
	e.mu.Lock()
	delete(e.transferBindings, id)
	e.mu.Unlock()
}

func (e *SwarmEngine) markTransferStreaming(id string) {
	if e == nil || e.transfers == nil || id == "" {
		return
	}
	_ = e.transfers.SetState(id, pbv1.TransferState_TRANSFER_STATE_STREAMING, "")
}

// RunTransferTelemetry periodically samples bound torrents and publishes throttled transfer
// metrics to the TransferTracker. It runs until ctx is canceled or the engine closes.
func (e *SwarmEngine) RunTransferTelemetry(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	interval := e.telemetryInterval
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-e.rootCtx.Done():
			return nil
		case <-ticker.C:
			e.sampleTransferBindings()
			e.evaluateSeedGoals()
			e.maybeFlushLibrarySeedCounters(ctx)
		}
	}
}

func (e *SwarmEngine) sampleTransferBindings() {
	if e == nil || e.transfers == nil {
		return
	}
	e.mu.RLock()
	bindings := make([]transferBinding, 0, len(e.transferBindings))
	for _, binding := range e.transferBindings {
		if binding == nil {
			continue
		}
		bindings = append(bindings, *binding)
	}
	e.mu.RUnlock()
	for i := range bindings {
		binding := &bindings[i]
		if binding.torrent == nil {
			continue
		}
		stats := binding.torrent.Stats()
		e.transfers.ObserveUploadBytes(binding.transferID, uint64(max(stats.BytesWrittenData.Int64(), 0)))
		e.transfers.SetSwarmMetrics(binding.transferID,
			uint32(max(stats.ConnectedSeeders, 0)),
			uint32(max(stats.ActivePeers, 0)))
		if binding.kind == pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID {
			continue
		}
		info := binding.torrent.Info()
		if info == nil {
			continue
		}
		if binding.file != nil {
			total := uint64(max(binding.file.Length(), 0))
			downloaded := uint64(max(binding.file.BytesCompleted(), 0))
			readOffset := e.transfers.ReadOffset(binding.transferID)
			buffer := contiguousFileCompleted(binding.file, readOffset)
			e.transfers.UpdateProgress(binding.transferID, downloaded, buffer, total)
		} else {
			total := uint64(max(binding.torrent.Length(), 0))
			downloaded := uint64(max(binding.torrent.BytesCompleted(), 0))
			e.transfers.UpdateProgress(binding.transferID, downloaded, 0, total)
		}
		complete := binding.torrent.BytesMissing() == 0 && binding.torrent.BytesCompleted() == binding.torrent.Length()
		if complete {
			_ = e.transfers.SetState(binding.transferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, "")
		}
	}
}

func contiguousFileCompleted(f *torrent.File, readOffset int64) uint64 {
	if f == nil || f.Torrent() == nil || f.Torrent().Info() == nil {
		return 0
	}
	pieces := f.State()
	if len(pieces) == 0 {
		return 0
	}
	pieceLen := f.Torrent().Info().PieceLength
	if pieceLen <= 0 {
		return 0
	}
	start := int(readOffset / pieceLen)
	if start < 0 {
		start = 0
	}
	if start >= len(pieces) {
		return 0
	}
	var ready int64
	for i := start; i < len(pieces); i++ {
		if !pieces[i].Complete {
			break
		}
		bytes := pieces[i].Bytes
		if i == start {
			bytes -= readOffset % pieceLen
			if bytes < 0 {
				bytes = 0
			}
		}
		ready += bytes
	}
	return uint64(max(ready, 0))
}

func groupTransferID(groupID string, infoHashV2 []byte) string {
	return "group:" + groupID + ":" + hex.EncodeToString(infoHashV2)
}

func externalTransferID(infoHash string, fileIndex int) string {
	return "external:" + strings.ToLower(infoHash) + ":" + strconv.Itoa(fileIndex)
}

// registerGroupTransfer registers or refreshes a PeerPolis group stream/download transfer.
func (e *SwarmEngine) registerGroupTransfer(groupID string, entry *StreamCatalogEntry, t *torrent.Torrent, tf *torrent.File) string {
	if e == nil || t == nil || entry == nil || len(entry.InfoHashV2) == 0 {
		return ""
	}
	id := groupTransferID(groupID, entry.InfoHashV2)
	aliases := []string{hex.EncodeToString(entry.InfoHashV2)}
	if len(entry.InfoHashV1) == 20 {
		aliases = append(aliases, hex.EncodeToString(entry.InfoHashV1))
	}
	piecesRootHex := ""
	if len(entry.PiecesRoot) > 0 {
		piecesRootHex = hex.EncodeToString(entry.PiecesRoot)
	}
	e.transfers.Register(TransferRegistration{
		TransferID:      id,
		GroupID:         groupID,
		PiecesRootHex:   piecesRootHex,
		InfoHash:        hex.EncodeToString(entry.InfoHashV2),
		InfoHashAliases: aliases,
		FilePath:        entry.RelativePath,
		SourceKind:      pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP,
		TotalBytes:      uint64(max(entry.SizeBytes, 0)),
	})
	e.registerTransferBinding(id, &transferBinding{
		transferID: id,
		kind:       pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP,
		groupID:    groupID,
		torrent:    t,
		file:       tf,
	})
	return id
}

// registerExternalTransfer registers or refreshes an external public torrent stream transfer.
func (e *SwarmEngine) registerExternalTransfer(es *externalSwarm, t *torrent.Torrent, tf *torrent.File, fileIndex int) string {
	if e == nil || es == nil || t == nil || tf == nil {
		return ""
	}
	id := externalTransferID(es.canonicalHash, fileIndex)
	piecesRootHex := ""
	if fi := tf.FileInfo(); fi.PiecesRoot.Ok {
		root := fi.PiecesRoot.Unwrap()
		piecesRootHex = hex.EncodeToString(root[:])
	}
	e.transfers.Register(TransferRegistration{
		TransferID:      id,
		InfoHash:        es.canonicalHash,
		InfoHashAliases: append([]string(nil), es.aliases...),
		PiecesRootHex:   piecesRootHex,
		FileIndex:       fileIndex,
		FilePath:        externalFileDisplayPath(tf),
		SourceKind:      pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT,
		TotalBytes:      uint64(max(tf.Length(), 0)),
	})
	e.registerTransferBinding(id, &transferBinding{
		transferID: id,
		kind:       pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT,
		torrent:    t,
		file:       tf,
		external:   es,
	})
	return id
}

// transferTeardownMode selects the terminal tracker state applied by dropDebridStream.
type transferTeardownMode int

const (
	// teardownComplete is the eviction path: COMPLETED + reclaim (legacy behavior).
	teardownComplete transferTeardownMode = iota
	// teardownCancel is the CloseTransfer path: CANCELED + honor dropCache.
	teardownCancel
)

type debridTeardownResult struct {
	streamFound    bool
	swarmDropped   bool
	reclaimedBytes uint64
	warnings       []string
}

// dropDebridStream stops ingestion for one transfer, drops its torrent when it was the last
// attached file of that info hash, and (depending on mode) reclaims its stream cache.
func (e *SwarmEngine) dropDebridStream(ctx context.Context, transferID string, mode transferTeardownMode, dropCache bool) (debridTeardownResult, error) {
	var res debridTeardownResult
	if e == nil || transferID == "" {
		return res, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		stream    *debridStream
		swarm     *debridSwarm
		drop      bool
		detached  *debridRegion
		remaining []*debridRegion
	)
	e.mu.Lock()
	seen := make(map[*debridSwarm]struct{})
	for _, candidate := range e.debridSwarms {
		if candidate == nil {
			continue
		}
		if _, ok := seen[candidate]; ok {
			continue
		}
		seen[candidate] = struct{}{}
		candidate.mu.Lock()
		matched := false
		for idx, st := range candidate.streams {
			if st != nil && st.transferID == transferID {
				stream = st
				swarm = candidate
				delete(candidate.streams, idx)
				matched = true
			}
		}
		if matched {
			candidate.grantNextWaiterLocked(e.debridStreamLimit())
		}
		if matched {
			if len(candidate.streams) == 0 {
				drop = true
				for key := range candidate.keys {
					if e.debridSwarms[key] == candidate {
						delete(e.debridSwarms, key)
					}
				}
			} else if stream != nil {
				// The swarm survives for sibling files: detach this file's region in the same
				// critical section that removed the stream so a concurrent re-open never
				// observes a stale region and returns ErrDebridTorrentConflict.
				region, ok := candidate.detachRegionLocked(stream.fileIndex)
				if ok {
					detached = region
					remaining = candidate.remainingRegionsLocked()
				}
			}
		}
		candidate.mu.Unlock()
	}
	delete(e.debridInflight, streamRequestKey(stream))
	e.mu.Unlock()

	var (
		pendingDebridCand FillPromotionCandidate
		hasPendingDebrid  bool
	)
	if stream != nil {
		res.streamFound = true
		stream.close()
		if stream.done != nil {
			wait := 5 * time.Second
			if deadline, ok := ctx.Deadline(); ok {
				if remaining := time.Until(deadline); remaining < wait {
					wait = remaining
				}
			}
			if wait < 0 {
				wait = 0
			}
			timer := time.NewTimer(wait)
			select {
			case <-stream.done:
			case <-timer.C:
			case <-ctx.Done():
			}
			timer.Stop()
		}
		if detached != nil && swarm != nil {
			swarm.mu.RLock()
			t := swarm.torrent
			swarm.mu.RUnlock()
			if cleared := swarm.clearUncoveredPieces(t, detached.fileIndex, remaining); cleared > 0 {
				e.logger.Info("debrid region detached; unreadable pieces cleared",
					"event", "debrid_region_detached",
					"transfer_id", transferID,
					"info_hash", stream.infoHash,
					"file_index", detached.fileIndex,
					"cleared_pieces", cleared)
			}
		}
		if stream.cache != nil {
			_ = stream.cache.CloseFile()
		}
		if swarm != nil && drop {
			pendingDebridCand, hasPendingDebrid = e.prepareDebridTeardownPromotion(ctx, stream)
		} else {
			e.promoteDebridOnTeardown(ctx, stream)
		}
		e.unregisterTransferBinding(transferID)
		if e.transfers != nil {
			switch mode {
			case teardownCancel:
				_, _ = e.transfers.Cancel(transferID)
			default:
				e.transfers.Complete(transferID)
			}
		}
		if !drop && mode == teardownComplete && stream.cacheDir != "" {
			// Eviction of one file must reclaim its per-file cache directory even when sibling
			// streams keep the shared swarm alive; otherwise the reported reclaimed bytes are
			// a lie and the directory leaks until the whole swarm drops.
			if e.validateStreamCacheDir(stream.cacheDir, "debrid") != nil {
				res.warnings = append(res.warnings, "stream cache outside managed cache root; not removed")
			} else if !e.waitPromotionClaim(ctx, stream.cacheDir, 2*time.Second) {
				res.warnings = append(res.warnings, "fill promotion in progress; stream cache retained")
			} else {
				res.reclaimedBytes = fsutil.AllocatedDirBytes(stream.cacheDir)
				if err := os.RemoveAll(stream.cacheDir); err != nil && !errors.Is(err, os.ErrNotExist) {
					res.warnings = append(res.warnings, "stream cache removal failed")
					return res, fmt.Errorf("debrid: remove stream cache: %w", err)
				}
			}
		}
	}
	if swarm != nil && drop {
		res.swarmDropped = true
		swarm.mu.Lock()
		t := swarm.torrent
		storage := swarm.storage
		cacheDir := swarm.cacheDir
		swarm.closed = true
		swarm.mu.Unlock()
		if t != nil {
			t.Drop()
		}
		if storage != nil {
			_ = storage.Close()
		}
		if hasPendingDebrid {
			e.runDebridTeardownPromotion(stream, pendingDebridCand)
		}
		if cacheDir != "" && (mode == teardownComplete || dropCache) {
			if e.validateStreamCacheDir(cacheDir, "debrid") != nil {
				res.warnings = append(res.warnings, "stream cache outside managed cache root; not removed")
			} else if !e.waitPromotionClaim(ctx, cacheDir, 2*time.Second) {
				res.warnings = append(res.warnings, "fill promotion in progress; stream cache retained")
			} else {
				res.reclaimedBytes = fsutil.AllocatedDirBytes(cacheDir)
				if err := os.RemoveAll(cacheDir); err != nil && !errors.Is(err, os.ErrNotExist) {
					res.warnings = append(res.warnings, "stream cache removal failed")
					return res, fmt.Errorf("debrid: remove stream cache: %w", err)
				}
			}
		}
	}
	if res.streamFound {
		e.triggerLibrarySeedReconcile()
	}
	return res, nil
}

// debridTransferIDsForHashLocked returns the sorted transfer IDs of every file stream attached
// to the Debrid swarm matching any infohash alias, plus its canonical hash.
func (e *SwarmEngine) debridTransferIDsForHashLocked(hash string) ([]string, string, bool) {
	norm := strings.ToLower(strings.TrimSpace(hash))
	if e == nil || norm == "" {
		return nil, "", false
	}
	seen := make(map[*debridSwarm]struct{})
	for key, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		if _, ok := seen[swarm]; ok {
			continue
		}
		matched := strings.EqualFold(key, norm)
		if !matched {
			swarm.mu.RLock()
			_, matched = swarm.keys[norm]
			swarm.mu.RUnlock()
		}
		if !matched {
			continue
		}
		seen[swarm] = struct{}{}
		canonical := swarm.canonical
		if canonical == "" {
			canonical = key
		}
		var ids []string
		swarm.mu.RLock()
		for _, st := range swarm.streams {
			if st != nil && st.transferID != "" {
				ids = append(ids, st.transferID)
			}
		}
		swarm.mu.RUnlock()
		sort.Strings(ids)
		return ids, strings.ToLower(canonical), true
	}
	return nil, "", false
}

func streamRequestKey(stream *debridStream) string {
	if stream == nil {
		return ""
	}
	return stream.requestKey
}

// lookupDebridStreamByHash resolves an active Debrid stream by any hex alias (v1 or v2).
func (e *SwarmEngine) lookupDebridStreamByHash(infoHashHex string, fileIndex int) *debridStream {
	if e == nil {
		return nil
	}
	norm := strings.ToLower(strings.TrimSpace(infoHashHex))
	if norm == "" {
		return nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	seen := make(map[*debridSwarm]struct{})
	for key, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		if _, ok := seen[swarm]; ok {
			continue
		}
		seen[swarm] = struct{}{}
		swarm.mu.RLock()
		matched := strings.EqualFold(key, norm)
		if !matched {
			if _, ok := swarm.keys[norm]; ok {
				matched = true
			}
		}
		stream := swarm.streams[fileIndex]
		swarm.mu.RUnlock()
		if matched && stream != nil {
			return stream
		}
	}
	return nil
}

func (s *debridStream) lastAccessTime() time.Time {
	if s == nil {
		return time.Time{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastAccess
}

func (e *SwarmEngine) completeGroupTransfer(groupID string, infoHashV2 []byte) {
	if e == nil || e.transfers == nil || len(infoHashV2) == 0 {
		return
	}
	id := groupTransferID(groupID, infoHashV2)
	_ = e.transfers.Complete(id)
	e.unregisterTransferBinding(id)
}

func (e *SwarmEngine) completeExternalTransfers(es *externalSwarm) {
	if e == nil || e.transfers == nil || es == nil {
		return
	}
	e.mu.RLock()
	var ids []string
	for id, binding := range e.transferBindings {
		if binding != nil && binding.external == es {
			ids = append(ids, id)
		}
	}
	e.mu.RUnlock()
	for _, id := range ids {
		_ = e.transfers.Complete(id)
		e.unregisterTransferBinding(id)
	}
}

func parseContentRange(raw string) (start, end, total int64, ok bool) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(strings.ToLower(raw), "bytes ") {
		return 0, 0, 0, false
	}
	spec := strings.TrimSpace(raw[len("bytes "):])
	rangePart, totalPart, found := strings.Cut(spec, "/")
	if !found {
		return 0, 0, 0, false
	}
	startStr, endStr, found := strings.Cut(rangePart, "-")
	if !found {
		return 0, 0, 0, false
	}
	start, err1 := strconv.ParseInt(strings.TrimSpace(startStr), 10, 64)
	end, err2 := strconv.ParseInt(strings.TrimSpace(endStr), 10, 64)
	if err1 != nil || err2 != nil || end < start {
		return 0, 0, 0, false
	}
	if strings.TrimSpace(totalPart) != "*" {
		total, _ = strconv.ParseInt(strings.TrimSpace(totalPart), 10, 64)
	}
	return start, end, total, true
}
