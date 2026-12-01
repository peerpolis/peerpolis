package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

const (
	// DedupBlockSize is the universal BEP 52 leaf hash block size (16 KiB).
	DedupBlockSize int64 = merkle.BlockSize
)

// ErrDedupBlockNotFound indicates that the requested pieces_root or block is not present on disk.
var ErrDedupBlockNotFound = errors.New("dedup store: block not found")

type dedupBlob struct {
	mu              sync.RWMutex
	rootHex         string
	blobPath        string
	size            int64
	totalBlocks     int
	completedBlocks []bool
	openTorrents    int
}

type readOnlyMountSource struct {
	path      string
	sizeBytes int64
}

// DedupStore implements a 100% pure-Go (CGO_ENABLED=0) content-addressed storage backend keyed by
// BEP 52 SHA-256 pieces_root. It is strictly scoped to privateClient (SWARM_VISIBILITY_ISOLATED)
// collective pools so identical files shared across multiple authorized private groups reuse
// completed 16 KiB blocks on disk without duplicating storage, leaking group membership, or
// bridging isolated items into publicClient.
//
// Locking order: always acquire s.mu before blob.mu; never acquire s.mu while holding blob.mu.
type DedupStore struct {
	baseDir string

	mu       sync.RWMutex
	blobs    map[string]*dedupBlob
	refs     map[string]map[string]struct{} // rootHex -> set of holder keys
	roMounts map[string]readOnlyMountSource // rootHex -> user-owned read-only ShareMount file
	closed   bool
}

// NewDedupStore initializes a pure-Go pieces_root deduplication store under <poolDir>/.dedup.
func NewDedupStore(poolDir string) (*DedupStore, error) {
	if poolDir == "" {
		return nil, errors.New("new dedup store: pool_dir is required")
	}
	baseDir := filepath.Join(filepath.Clean(poolDir), ".dedup")
	if err := os.MkdirAll(baseDir, 0o750); err != nil {
		return nil, fmt.Errorf("new dedup store: create dir %q: %w", baseDir, err)
	}
	return &DedupStore{
		baseDir:  baseDir,
		blobs:    make(map[string]*dedupBlob),
		refs:     make(map[string]map[string]struct{}),
		roMounts: make(map[string]readOnlyMountSource),
	}, nil
}

// BaseDir returns the root directory where deduplicated .blob files are persisted.
func (s *DedupStore) BaseDir() string {
	return s.baseDir
}

// BlobPath returns the deterministic sharded on-disk path for piecesRoot.
func (s *DedupStore) BlobPath(piecesRoot []byte) (string, error) {
	if len(piecesRoot) != sha256.Size {
		return "", fmt.Errorf("dedup store: invalid pieces_root length %d", len(piecesRoot))
	}
	rootHex := hex.EncodeToString(piecesRoot)
	return s.blobPathForHex(rootHex), nil
}

func (s *DedupStore) blobPathForHex(rootHex string) string {
	return filepath.Join(s.baseDir, rootHex[:2], rootHex+".blob")
}

// RegisterReadOnlySource records an immutable user-owned ShareMount file backing piecesRoot.
// Private pool swarms needing the same piecesRoot can read directly from it without copying bytes
// or ever deleting/modifying the user's ShareMount file.
func (s *DedupStore) RegisterReadOnlySource(piecesRoot []byte, localPath string, sizeBytes int64) error {
	if len(piecesRoot) != sha256.Size || localPath == "" || sizeBytes <= 0 {
		return nil
	}
	rootHex := hex.EncodeToString(piecesRoot)
	cleanPath := filepath.Clean(localPath)

	s.mu.Lock()
	s.roMounts[rootHex] = readOnlyMountSource{
		path:      cleanPath,
		sizeBytes: sizeBytes,
	}
	blob := s.getOrCreateBlobLocked(rootHex, sizeBytes)
	s.mu.Unlock()

	blob.mu.Lock()
	if blob.size == 0 {
		blob.size = sizeBytes
	}
	blob.ensureBitsetLocked(sizeBytes)
	for i := range blob.completedBlocks {
		blob.completedBlocks[i] = true
	}
	blob.mu.Unlock()
	return nil
}

// AcquireRef records a holder reference (e.g. "lease:<groupID>:<infoHashHex>") on piecesRoot.
func (s *DedupStore) AcquireRef(holderKey string, piecesRoot []byte, sizeBytes int64) (string, error) {
	if holderKey == "" {
		return "", errors.New("dedup store: empty holder key")
	}
	if len(piecesRoot) != sha256.Size {
		return "", fmt.Errorf("dedup store: invalid pieces_root length %d", len(piecesRoot))
	}
	rootHex := hex.EncodeToString(piecesRoot)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.refs[rootHex] == nil {
		s.refs[rootHex] = make(map[string]struct{})
	}
	s.refs[rootHex][holderKey] = struct{}{}
	blob := s.getOrCreateBlobLocked(rootHex, sizeBytes)

	if ro, hasRO := s.roMounts[rootHex]; hasRO {
		return ro.path, nil
	}
	return blob.blobPath, nil
}

// RefCount returns the number of active pool holders referencing piecesRoot.
func (s *DedupStore) RefCount(piecesRoot []byte) int {
	if len(piecesRoot) != sha256.Size {
		return 0
	}
	rootHex := hex.EncodeToString(piecesRoot)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.refs[rootHex])
}

// IsBlobActive reports whether rootHex is actively referenced by a pool lease holder, open in an
// active torrent, or registered as a read-only ShareMount (used by StorageGC to avoid races).
func (s *DedupStore) IsBlobActive(rootHex string) bool {
	if s == nil || rootHex == "" {
		return false
	}
	norm := strings.ToLower(strings.TrimSpace(rootHex))
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, isMount := s.roMounts[norm]; isMount {
		return true
	}
	if len(s.refs[norm]) > 0 {
		return true
	}
	if blob, ok := s.blobs[norm]; ok {
		blob.mu.RLock()
		open := blob.openTorrents > 0
		blob.mu.RUnlock()
		return open
	}
	return false
}

// ActiveRootHexes returns a snapshot of all lowercase 64-char pieces_root hex keys that are
// currently active in DedupStore (referenced, open, or backed by a read-only ShareMount).
func (s *DedupStore) ActiveRootHexes() []string {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	seen := make(map[string]struct{}, len(s.refs)+len(s.roMounts))
	for k := range s.roMounts {
		seen[k] = struct{}{}
	}
	for k, holders := range s.refs {
		if len(holders) > 0 {
			seen[k] = struct{}{}
		}
	}
	for k, blob := range s.blobs {
		blob.mu.RLock()
		open := blob.openTorrents > 0
		blob.mu.RUnlock()
		if open {
			seen[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// InvalidatePiecesRoot clears the in-memory completedBlocks bitset for piecesRoot (never touching
// read-only ShareMounts) so anacrolix/torrent re-verifies pieces from disk and re-fetches any
// corrupted chunks during IntegrityAuditor self-heal.
func (s *DedupStore) InvalidatePiecesRoot(piecesRoot []byte) bool {
	if s == nil || len(piecesRoot) != sha256.Size {
		return false
	}
	rootHex := hex.EncodeToString(piecesRoot)
	s.mu.RLock()
	if _, isMount := s.roMounts[rootHex]; isMount {
		s.mu.RUnlock()
		return false
	}
	blob, ok := s.blobs[rootHex]
	s.mu.RUnlock()
	if !ok {
		return false
	}

	blob.mu.Lock()
	clear(blob.completedBlocks)
	blob.mu.Unlock()
	return true
}

// CompleteFilePath returns the on-disk path for piecesRoot if all 16 KiB blocks are verified
// complete in DedupStore (or registered as a read-only ShareMount) and the file on disk matches expectedSize.
func (s *DedupStore) CompleteFilePath(piecesRoot []byte, expectedSize int64) (string, bool) {
	if len(piecesRoot) != sha256.Size || expectedSize <= 0 {
		return "", false
	}
	rootHex := hex.EncodeToString(piecesRoot)

	s.mu.RLock()
	if ro, ok := s.roMounts[rootHex]; ok {
		s.mu.RUnlock()
		if st, err := os.Stat(ro.path); err == nil && st.Size() == expectedSize {
			return ro.path, true
		}
		return "", false
	}
	blob, ok := s.blobs[rootHex]
	s.mu.RUnlock()
	if !ok {
		return "", false
	}

	blob.mu.RLock()
	defer blob.mu.RUnlock()

	wantBlocks := int((expectedSize + DedupBlockSize - 1) / DedupBlockSize)
	if len(blob.completedBlocks) < wantBlocks {
		return "", false
	}
	for i := 0; i < wantBlocks; i++ {
		if !blob.completedBlocks[i] {
			return "", false
		}
	}
	st, err := os.Stat(blob.blobPath)
	if err != nil || st.Size() != expectedSize {
		return "", false
	}
	return blob.blobPath, true
}

// ReleaseRef decrements the reference for (holderKey, piecesRoot) and deletes the .dedup .blob file
// on disk ONLY when no other group leases reference piecesRoot, no open torrent handles remain,
// and the backing file is not a user-owned ShareMount.
func (s *DedupStore) ReleaseRef(holderKey string, piecesRoot []byte) (deleted bool, err error) {
	if holderKey == "" || len(piecesRoot) != sha256.Size {
		return false, nil
	}
	rootHex := hex.EncodeToString(piecesRoot)

	s.mu.Lock()
	deleted, err = s.releaseRefLocked(holderKey, rootHex)
	s.mu.Unlock()
	return deleted, err
}

// ReleaseHolder releases every pieces_root held by holderKey, unlinking any unreferenced .blob files.
func (s *DedupStore) ReleaseHolder(holderKey string) (int, error) {
	if holderKey == "" {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	var roots []string
	for rootHex, holders := range s.refs {
		if _, ok := holders[holderKey]; ok {
			roots = append(roots, rootHex)
		}
	}

	deletedCount := 0
	var errs []error
	for _, rootHex := range roots {
		del, err := s.releaseRefLocked(holderKey, rootHex)
		if err != nil {
			errs = append(errs, err)
		}
		if del {
			deletedCount++
		}
	}
	return deletedCount, errors.Join(errs...)
}

func (s *DedupStore) releaseRefLocked(holderKey, rootHex string) (bool, error) {
	holders := s.refs[rootHex]
	delete(holders, holderKey)
	if len(holders) > 0 {
		return false, nil
	}
	delete(s.refs, rootHex)

	// Never unlink user-owned ShareMounts.
	if _, isMount := s.roMounts[rootHex]; isMount {
		return false, nil
	}

	blob, ok := s.blobs[rootHex]
	if !ok {
		return false, nil
	}

	blob.mu.Lock()
	if blob.openTorrents > 0 {
		blob.mu.Unlock()
		return false, nil
	}
	blobPath := blob.blobPath
	blob.mu.Unlock()

	delete(s.blobs, rootHex)
	if err := os.Remove(blobPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("dedup store: remove unreferenced blob %q: %w", blobPath, err)
	}
	return true, nil
}

// ReadBlockFromDisk opens the backing file fresh from the filesystem (never using cached bytes or
// stale open file descriptors) and reads raw 16 KiB block blockIndex for Proof-of-Storage audits.
func (s *DedupStore) ReadBlockFromDisk(piecesRoot []byte, blockIndex uint32) ([]byte, error) {
	if len(piecesRoot) != sha256.Size {
		return nil, fmt.Errorf("dedup store: invalid pieces_root length %d", len(piecesRoot))
	}
	rootHex := hex.EncodeToString(piecesRoot)

	s.mu.RLock()
	ro, hasRO := s.roMounts[rootHex]
	blobPath := s.blobPathForHex(rootHex)
	s.mu.RUnlock()

	targetPath := blobPath
	if hasRO {
		targetPath = ro.path
	}
	return ReadFileBlockFromDisk(targetPath, blockIndex)
}

// ReadFileBlockFromDisk reads the raw 16 KiB BEP 52 block at blockIndex directly from localPath.
func ReadFileBlockFromDisk(localPath string, blockIndex uint32) ([]byte, error) {
	if localPath == "" {
		return nil, ErrDedupBlockNotFound
	}
	f, err := os.Open(localPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %v", ErrDedupBlockNotFound, err)
		}
		return nil, fmt.Errorf("read audit block %q: %w", localPath, err)
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat audit block %q: %w", localPath, err)
	}
	offset := int64(blockIndex) * DedupBlockSize
	if offset < 0 || offset >= st.Size() {
		return nil, fmt.Errorf("%w: block_index %d out of range for size %d", ErrDedupBlockNotFound, blockIndex, st.Size())
	}
	want := DedupBlockSize
	if rem := st.Size() - offset; rem < want {
		want = rem
	}
	buf := make([]byte, want)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read audit block %q at %d: %w", localPath, offset, err)
	}
	if int64(n) != want {
		return nil, fmt.Errorf("read audit block %q: short read %d != %d", localPath, n, want)
	}
	return buf, nil
}

// ClientForSwarm creates an anacrolix/torrent storage.ClientImplCloser scoped to holderKey
// (e.g. "lease:<groupID>:<infoHashV2Hex>") backed by this DedupStore.
func (s *DedupStore) ClientForSwarm(holderKey string) storage.ClientImplCloser {
	return &dedupClientStorage{
		store:     s,
		holderKey: holderKey,
	}
}

// Close marks the DedupStore closed.
func (s *DedupStore) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

func (s *DedupStore) getOrCreateBlobLocked(rootHex string, sizeBytes int64) *dedupBlob {
	blob, ok := s.blobs[rootHex]
	if ok {
		if sizeBytes > 0 && blob.size == 0 {
			blob.mu.Lock()
			blob.size = sizeBytes
			blob.ensureBitsetLocked(sizeBytes)
			blob.mu.Unlock()
		}
		return blob
	}
	blob = &dedupBlob{
		rootHex:  rootHex,
		blobPath: s.blobPathForHex(rootHex),
		size:     sizeBytes,
	}
	if sizeBytes > 0 {
		blob.ensureBitsetLocked(sizeBytes)
	}
	s.blobs[rootHex] = blob
	return blob
}

func (b *dedupBlob) ensureBitsetLocked(sizeBytes int64) {
	if sizeBytes <= 0 {
		return
	}
	blocks := int((sizeBytes + DedupBlockSize - 1) / DedupBlockSize)
	if blocks > len(b.completedBlocks) {
		grown := make([]bool, blocks)
		copy(grown, b.completedBlocks)
		b.completedBlocks = grown
		b.totalBlocks = blocks
	}
}

func (b *dedupBlob) blockRange(fileOffset, length int64) (startBlk, endBlk int) {
	if length <= 0 {
		return 0, 0
	}
	startBlk = int(fileOffset / DedupBlockSize)
	endBlk = int((fileOffset + length + DedupBlockSize - 1) / DedupBlockSize)
	if endBlk > b.totalBlocks && b.totalBlocks > 0 {
		endBlk = b.totalBlocks
	}
	return startBlk, endBlk
}

type dedupClientStorage struct {
	store     *DedupStore
	holderKey string
}

type dedupFileSegment struct {
	torrentOffset int64
	length        int64
	rootHex       string
	blob          *dedupBlob
	roPath        string
}

func (c *dedupClientStorage) OpenTorrent(_ context.Context, info *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	files := info.UpvertedFiles()
	segments := make([]dedupFileSegment, 0, len(files))

	c.store.mu.Lock()
	for _, fi := range files {
		if fi.Length == 0 || strings.Contains(fi.Attr, "p") {
			continue
		}
		if !fi.PiecesRoot.Ok {
			c.store.mu.Unlock()
			return storage.TorrentImpl{}, fmt.Errorf("dedup store: file %q missing BEP 52 pieces_root", fi.DisplayPath(info))
		}
		root := fi.PiecesRoot.Unwrap()
		rootHex := root.HexString()

		if c.store.refs[rootHex] == nil {
			c.store.refs[rootHex] = make(map[string]struct{})
		}
		c.store.refs[rootHex][c.holderKey] = struct{}{}

		blob := c.store.getOrCreateBlobLocked(rootHex, fi.Length)
		blob.mu.Lock()
		blob.openTorrents++
		if blob.size == 0 {
			blob.size = fi.Length
		}
		blob.ensureBitsetLocked(fi.Length)
		blob.mu.Unlock()

		var roPath string
		if ro, ok := c.store.roMounts[rootHex]; ok {
			roPath = ro.path
		}

		segments = append(segments, dedupFileSegment{
			torrentOffset: fi.TorrentOffset,
			length:        fi.Length,
			rootHex:       rootHex,
			blob:          blob,
			roPath:        roPath,
		})
	}
	c.store.mu.Unlock()

	sort.Slice(segments, func(i, j int) bool {
		return segments[i].torrentOffset < segments[j].torrentOffset
	})

	dt := &dedupTorrentStorage{
		store:     c.store,
		holderKey: c.holderKey,
		segments:  segments,
	}

	return storage.TorrentImpl{
		Piece: dt.piece,
		PieceWithHash: func(p metainfo.Piece, _ g.Option[[]byte]) storage.PieceImpl {
			return dt.piece(p)
		},
		Close: dt.close,
	}, nil
}

func (c *dedupClientStorage) Close() error {
	return nil
}

type dedupTorrentStorage struct {
	store     *DedupStore
	holderKey string
	segments  []dedupFileSegment

	closeOnce sync.Once
}

func (t *dedupTorrentStorage) findSegment(torrentOffset int64) (*dedupFileSegment, bool) {
	idx := sort.Search(len(t.segments), func(i int) bool {
		return t.segments[i].torrentOffset+t.segments[i].length > torrentOffset
	})
	if idx < len(t.segments) && torrentOffset >= t.segments[idx].torrentOffset {
		return &t.segments[idx], true
	}
	return nil, false
}

func (t *dedupTorrentStorage) piece(p metainfo.Piece) storage.PieceImpl {
	seg, ok := t.findSegment(p.Offset())
	if !ok {
		return zeroPadPieceImpl{}
	}
	fileOff := p.Offset() - seg.torrentOffset
	pieceLen := p.Length()
	if rem := seg.length - fileOff; pieceLen > rem {
		pieceLen = rem
	}
	return &dedupPieceImpl{
		seg:        seg,
		fileOffset: fileOff,
		pieceLen:   pieceLen,
	}
}

func (t *dedupTorrentStorage) close() error {
	t.closeOnce.Do(func() {
		t.store.mu.Lock()
		defer t.store.mu.Unlock()
		for i := range t.segments {
			seg := &t.segments[i]
			seg.blob.mu.Lock()
			if seg.blob.openTorrents > 0 {
				seg.blob.openTorrents--
			}
			openNow := seg.blob.openTorrents
			blobPath := seg.blob.blobPath
			seg.blob.mu.Unlock()

			// If refs were already dropped while this torrent was closing, reap the unreferenced blob now.
			if openNow == 0 && len(t.store.refs[seg.rootHex]) == 0 {
				if _, isMount := t.store.roMounts[seg.rootHex]; !isMount {
					delete(t.store.blobs, seg.rootHex)
					_ = os.Remove(blobPath)
				}
			}
		}
	})
	return nil
}

type dedupPieceImpl struct {
	seg        *dedupFileSegment
	fileOffset int64
	pieceLen   int64
}

func (p *dedupPieceImpl) backingPath() string {
	if p.seg.roPath != "" {
		return p.seg.roPath
	}
	return p.seg.blob.blobPath
}

func (p *dedupPieceImpl) ReadAt(b []byte, off int64) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	absOff := p.fileOffset + off
	if absOff >= p.seg.length {
		// Beyond file end (padding region): zero-fill.
		clear(b)
		return len(b), nil
	}

	p.seg.blob.mu.RLock()
	defer p.seg.blob.mu.RUnlock()

	f, err := os.Open(p.backingPath())
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()

	toRead := len(b)
	if rem := p.seg.length - absOff; int64(toRead) > rem {
		toRead = int(rem)
	}
	n, rerr := f.ReadAt(b[:toRead], absOff)
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		return n, rerr
	}
	if toRead < len(b) {
		clear(b[toRead:])
		return len(b), nil
	}
	if n < len(b) && errors.Is(rerr, io.EOF) {
		return n, io.EOF
	}
	return n, nil
}

func (p *dedupPieceImpl) WriteAt(b []byte, off int64) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	// If backed by an immutable ShareMount, never write into the user's file.
	if p.seg.roPath != "" {
		return len(b), nil
	}
	absOff := p.fileOffset + off
	if absOff >= p.seg.length {
		return len(b), nil
	}

	writeLen := len(b)
	if rem := p.seg.length - absOff; int64(writeLen) > rem {
		writeLen = int(rem)
	}

	p.seg.blob.mu.Lock()
	defer p.seg.blob.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(p.seg.blob.blobPath), 0o750); err != nil {
		return 0, fmt.Errorf("dedup write: mkdir: %w", err)
	}
	f, err := os.OpenFile(p.seg.blob.blobPath, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return 0, fmt.Errorf("dedup write: open blob: %w", err)
	}
	defer func() { _ = f.Close() }()

	n, werr := f.WriteAt(b[:writeLen], absOff)
	if werr != nil {
		return n, werr
	}
	return len(b), nil
}

func (p *dedupPieceImpl) MarkComplete() error {
	p.seg.blob.mu.Lock()
	defer p.seg.blob.mu.Unlock()
	p.seg.blob.ensureBitsetLocked(p.seg.length)
	start, end := p.seg.blob.blockRange(p.fileOffset, p.pieceLen)
	for i := start; i < end; i++ {
		p.seg.blob.completedBlocks[i] = true
	}
	return nil
}

func (p *dedupPieceImpl) MarkNotComplete() error {
	p.seg.blob.mu.Lock()
	defer p.seg.blob.mu.Unlock()
	start, end := p.seg.blob.blockRange(p.fileOffset, p.pieceLen)
	for i := start; i < end; i++ {
		if i < len(p.seg.blob.completedBlocks) {
			p.seg.blob.completedBlocks[i] = false
		}
	}
	return nil
}

func (p *dedupPieceImpl) Completion() storage.Completion {
	p.seg.blob.mu.RLock()
	defer p.seg.blob.mu.RUnlock()

	start, end := p.seg.blob.blockRange(p.fileOffset, p.pieceLen)
	if start >= end {
		return storage.Completion{Complete: true, Ok: true}
	}

	allMarked := true
	for i := start; i < end; i++ {
		if i >= len(p.seg.blob.completedBlocks) || !p.seg.blob.completedBlocks[i] {
			allMarked = false
			break
		}
	}

	st, err := os.Stat(p.backingPath())
	if err != nil {
		// File absent on disk: definitely incomplete.
		return storage.Completion{Complete: false, Ok: true}
	}

	if allMarked && st.Size() >= p.fileOffset+p.pieceLen {
		return storage.Completion{Complete: true, Ok: true}
	}
	// Existing file on disk (e.g. across daemon restart) with unmarked bitset:
	// signal Ok=false so anacrolix/torrent verifies the BEP 52 hash from disk without re-downloading.
	if st.Size() >= p.fileOffset+p.pieceLen {
		return storage.Completion{Complete: false, Ok: false}
	}
	return storage.Completion{Complete: false, Ok: true}
}

type zeroPadPieceImpl struct{}

func (zeroPadPieceImpl) ReadAt(b []byte, _ int64) (int, error) {
	clear(b)
	return len(b), nil
}

func (zeroPadPieceImpl) WriteAt(b []byte, _ int64) (int, error) {
	return len(b), nil
}

func (zeroPadPieceImpl) MarkComplete() error    { return nil }
func (zeroPadPieceImpl) MarkNotComplete() error { return nil }
func (zeroPadPieceImpl) Completion() storage.Completion {
	return storage.Completion{Complete: true, Ok: true}
}
