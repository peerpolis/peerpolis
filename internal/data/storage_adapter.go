package data

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// newReadOnlyMountStorage creates a pure-Go (Zero-CGo) storage.ClientImpl that serves pieces
// directly in-place from a user-owned file or directory without writing, modifying, or creating
// .part / sidecar DB files inside the user's filesystem tree.
func newReadOnlyMountStorage(rootPath string, isDir bool, allowedFiles map[string]struct{}) storage.ClientImplCloser {
	cleanRoot := filepath.Clean(rootPath)
	baseDir := cleanRoot
	if !isDir {
		baseDir = filepath.Dir(cleanRoot)
	}

	allowed := make(map[string]struct{}, len(allowedFiles))
	for k := range allowedFiles {
		allowed[path.Clean(k)] = struct{}{}
	}

	inner := storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   baseDir,
		PieceCompletion: storage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		TorrentDirMaker: func(dir string, _ *metainfo.Info, _ metainfo.Hash) string {
			return dir
		},
		FilePathMaker: func(opts storage.FilePathMakerOpts) string {
			parts := opts.File.BestPath()
			if len(parts) == 0 {
				return opts.Info.BestName()
			}
			return filepath.Join(parts...)
		},
	})

	return &readOnlyClientStorage{
		inner:   inner,
		baseDir: baseDir,
		allowed: allowed,
	}
}

type readOnlyClientStorage struct {
	inner   storage.ClientImplCloser
	baseDir string
	allowed map[string]struct{}
}

func (r *readOnlyClientStorage) OpenTorrent(ctx context.Context, info *metainfo.Info, infoHash metainfo.Hash) (storage.TorrentImpl, error) {
	// Strictly validate that every file in info belongs to the allowed mount file set
	// and cannot escape baseDir via path traversal.
	for _, fi := range info.UpvertedFiles() {
		parts := fi.BestPath()
		if len(parts) == 0 {
			parts = []string{info.BestName()}
		}
		relPOSIX := path.Clean(strings.Join(parts, "/"))
		if relPOSIX == "." || relPOSIX == ".." || strings.HasPrefix(relPOSIX, "../") {
			return storage.TorrentImpl{}, fmt.Errorf("read-only mount storage: invalid relative path %q", relPOSIX)
		}
		if len(r.allowed) > 0 {
			if _, ok := r.allowed[relPOSIX]; !ok {
				return storage.TorrentImpl{}, fmt.Errorf("read-only mount storage: path %q outside authorized mount scope", relPOSIX)
			}
		}
		fullPath := filepath.Join(r.baseDir, filepath.FromSlash(relPOSIX))
		relCheck, err := filepath.Rel(r.baseDir, fullPath)
		if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
			return storage.TorrentImpl{}, fmt.Errorf("read-only mount storage: path %q escapes mount root", relPOSIX)
		}
	}

	ti, err := r.inner.OpenTorrent(ctx, info, infoHash)
	if err != nil {
		return storage.TorrentImpl{}, err
	}

	origPiece := ti.Piece
	ti.Piece = func(p metainfo.Piece) storage.PieceImpl {
		return readOnlyPieceImpl{inner: origPiece(p)}
	}
	if ti.PieceWithHash != nil {
		origPieceWithHash := ti.PieceWithHash
		ti.PieceWithHash = func(p metainfo.Piece, pieceHash g.Option[[]byte]) storage.PieceImpl {
			return readOnlyPieceImpl{inner: origPieceWithHash(p, pieceHash)}
		}
	}
	return ti, nil
}

func (r *readOnlyClientStorage) Close() error {
	return r.inner.Close()
}

type readOnlyPieceImpl struct {
	inner storage.PieceImpl
}

const libraryMappedStorageName = "library mapped storage"

// libraryMappedStorage serves pool content in place from the unified library: it maps every
// torrent-relative file path to its canonical library file instead of a copy under the pool
// lease directory. A torrent file that is missing from the seed plan is rejected when the
// torrent opens, so a partial mapping can never fall through to a pool path. Writes are
// rejected because the library is the daemon's single canonical content store.
type libraryMappedStorage struct {
	inner   storage.ClientImplCloser
	baseDir string
	// files maps torrent-relative POSIX paths to library-relative OS paths.
	files map[string]string
}

// newLibraryMappedStorage builds a read-only storage rooted at baseDir that serves torrent
// files from the canonical library paths in hits (torrent-relative POSIX path -> absolute
// library path). It never creates baseDir or any pool lease directory, and it keeps an
// in-memory piece completion map with part files and mmap disabled.
func newLibraryMappedStorage(baseDir string, hits map[string]string) *libraryMappedStorage {
	cleanBase := filepath.Clean(baseDir)
	m := &libraryMappedStorage{
		baseDir: cleanBase,
		files:   make(map[string]string, len(hits)),
	}
	for key, absPath := range hits {
		rel, err := libraryRelativePath(cleanBase, absPath)
		if err != nil {
			// Unmappable entries surface as misses in OpenTorrent and abort the swarm
			// instead of silently pointing at an unplanned path.
			continue
		}
		m.files[path.Clean(key)] = rel
	}
	m.inner = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   cleanBase,
		PieceCompletion: storage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		TorrentDirMaker: func(dir string, _ *metainfo.Info, _ metainfo.Hash) string {
			return dir
		},
		FilePathMaker: func(opts storage.FilePathMakerOpts) string {
			rel, ok := m.files[torrentFileRelPOSIX(opts.Info, opts.File)]
			if !ok {
				// OpenTorrent rejects misses before the path maker is reached; return an
				// empty path so a future caller can never escape the library root.
				return ""
			}
			return filepath.FromSlash(rel)
		},
	})
	return m
}

func (m *libraryMappedStorage) OpenTorrent(ctx context.Context, info *metainfo.Info, infoHash metainfo.Hash) (storage.TorrentImpl, error) {
	if info == nil {
		return storage.TorrentImpl{}, fmt.Errorf("%s: nil metainfo info", libraryMappedStorageName)
	}
	for _, fi := range info.UpvertedFiles() {
		key := torrentFileRelPOSIX(info, &fi)
		if _, ok := m.files[key]; !ok {
			return storage.TorrentImpl{}, fmt.Errorf("%s: file %q is not present in the library seed plan", libraryMappedStorageName, key)
		}
	}
	ti, err := m.inner.OpenTorrent(ctx, info, infoHash)
	if err != nil {
		return storage.TorrentImpl{}, err
	}
	origPiece := ti.Piece
	ti.Piece = func(p metainfo.Piece) storage.PieceImpl {
		return readOnlyPieceImpl{inner: origPiece(p)}
	}
	if ti.PieceWithHash != nil {
		origPieceWithHash := ti.PieceWithHash
		ti.PieceWithHash = func(p metainfo.Piece, pieceHash g.Option[[]byte]) storage.PieceImpl {
			return readOnlyPieceImpl{inner: origPieceWithHash(p, pieceHash)}
		}
	}
	return ti, nil
}

func (m *libraryMappedStorage) Close() error {
	return m.inner.Close()
}

// relativePath resolves a torrent-relative POSIX file path to its library-relative OS path.
func (m *libraryMappedStorage) relativePath(relPOSIX string) (string, bool) {
	rel, ok := m.files[path.Clean(relPOSIX)]
	return rel, ok
}

// filePath returns the absolute canonical library path that serves the given
// torrent-relative POSIX file path, or an error when the path is not in the seed plan.
func (m *libraryMappedStorage) filePath(relPOSIX string) (string, error) {
	rel, ok := m.relativePath(relPOSIX)
	if !ok {
		return "", fmt.Errorf("%s: file %q is not present in the library seed plan", libraryMappedStorageName, relPOSIX)
	}
	return filepath.Join(m.baseDir, rel), nil
}

// libraryRelativePath maps an absolute canonical library path to a path relative to the
// library root, rejecting anything that escapes it.
func libraryRelativePath(baseDir, absPath string) (string, error) {
	if baseDir == "" {
		return "", fmt.Errorf("%s: library root is empty", libraryMappedStorageName)
	}
	cleanAbs := filepath.Clean(absPath)
	if !filepath.IsAbs(cleanAbs) {
		return "", fmt.Errorf("%s: canonical path %q is not absolute", libraryMappedStorageName, absPath)
	}
	rel, err := filepath.Rel(baseDir, cleanAbs)
	if err != nil {
		return "", fmt.Errorf("%s: canonical path %q: %w", libraryMappedStorageName, absPath, err)
	}
	if rel == "." || rel == ".." || filepath.IsAbs(rel) || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%s: canonical path %q escapes library root %q", libraryMappedStorageName, absPath, baseDir)
	}
	return rel, nil
}

// torrentFileRelPOSIX returns the torrent-relative POSIX path that identifies one metainfo
// file. Indexed PeerPolis manifests use the same path relative to the share root, so plan
// keys line up for both single-file and directory torrents.
func torrentFileRelPOSIX(info *metainfo.Info, fi *metainfo.FileInfo) string {
	if fi == nil {
		return ""
	}
	parts := fi.BestPath()
	if len(parts) == 0 {
		if info == nil {
			return ""
		}
		return path.Clean(info.BestName())
	}
	return path.Clean(strings.Join(parts, "/"))
}

func (p readOnlyPieceImpl) ReadAt(b []byte, off int64) (int, error) {
	return p.inner.ReadAt(b, off)
}

func (p readOnlyPieceImpl) WriteAt(_ []byte, _ int64) (int, error) {
	return 0, fmt.Errorf("read-only mount storage: write rejected: %w", os.ErrPermission)
}

func (p readOnlyPieceImpl) MarkComplete() error {
	return p.inner.MarkComplete()
}

func (p readOnlyPieceImpl) MarkNotComplete() error {
	return p.inner.MarkNotComplete()
}

func (p readOnlyPieceImpl) Completion() storage.Completion {
	return p.inner.Completion()
}

// newDownloadStorage creates a pure-Go (Zero-CGo) writable file storage rooted at destDir
// using in-memory MapPieceCompletion (no CGo SQLite or sidecar DB files).
func newDownloadStorage(destDir string) storage.ClientImplCloser {
	cleanDest := filepath.Clean(destDir)
	return storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   cleanDest,
		PieceCompletion: storage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		TorrentDirMaker: func(dir string, _ *metainfo.Info, _ metainfo.Hash) string {
			return dir
		},
		FilePathMaker: func(opts storage.FilePathMakerOpts) string {
			parts := opts.File.BestPath()
			if len(parts) == 0 {
				return opts.Info.BestName()
			}
			return filepath.Join(parts...)
		},
	})
}

// newExternalStreamStorage wraps newDownloadStorage with strict path confinement inside destDir
// so untrusted external public torrent metainfo cannot escape storage/stream_cache/external/.
func newExternalStreamStorage(destDir string) storage.ClientImplCloser {
	cleanDest := filepath.Clean(destDir)
	return &confinedClientStorage{
		inner:   newDownloadStorage(cleanDest),
		baseDir: cleanDest,
	}
}

type confinedClientStorage struct {
	inner   storage.ClientImplCloser
	baseDir string
}

func (c *confinedClientStorage) OpenTorrent(ctx context.Context, info *metainfo.Info, infoHash metainfo.Hash) (storage.TorrentImpl, error) {
	for _, fi := range info.UpvertedFiles() {
		parts := fi.BestPath()
		if len(parts) == 0 {
			parts = []string{info.BestName()}
		}
		for _, seg := range parts {
			if seg == "" || seg == "." || seg == ".." || strings.ContainsAny(seg, `/\`) {
				return storage.TorrentImpl{}, fmt.Errorf("external stream storage: invalid path component %q", seg)
			}
		}
		relPOSIX := path.Clean(strings.Join(parts, "/"))
		if relPOSIX == "." || relPOSIX == ".." || strings.HasPrefix(relPOSIX, "../") || strings.HasPrefix(relPOSIX, "/") {
			return storage.TorrentImpl{}, fmt.Errorf("external stream storage: invalid relative path %q", relPOSIX)
		}
		fullPath := filepath.Join(c.baseDir, filepath.FromSlash(relPOSIX))
		relCheck, err := filepath.Rel(c.baseDir, fullPath)
		if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) || filepath.IsAbs(relCheck) {
			return storage.TorrentImpl{}, fmt.Errorf("external stream storage: path %q escapes stream_cache root", relPOSIX)
		}
	}
	return c.inner.OpenTorrent(ctx, info, infoHash)
}

func (c *confinedClientStorage) Close() error {
	return c.inner.Close()
}

// newFallbackClientStorage provides a pure-Go default storage for anacrolix/torrent ClientConfig
// so NewClient never falls back to CGo SQLite or writes files into the current working directory.
func newFallbackClientStorage(baseDir string) storage.ClientImplCloser {
	return storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:   filepath.Clean(baseDir),
		PieceCompletion: storage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
	})
}

// debridTorrentStorage is the storage adapter used by a Debrid-ingested publicClient torrent.
//
// Bytes downloaded from the Debrid HTTPS source are written directly into per-file sparse cache
// files (see debridBlockCache). This adapter exposes those same bytes to anacrolix/torrent with
// absolute torrent-offset addressing so the library's own hasher can verify pieces against the
// torrent metainfo (v1 piece hashes, BEP 52 v2 piece layers, or hybrid) and call MarkComplete on
// success. Any bytes outside all attached file regions (multi-file boundary pieces or pieces
// fetched from swarm peers) are kept in a torrent-wide sparse spill file.
type debridTorrentStorage struct {
	swarm *debridSwarm
	spill *os.File

	mu         sync.RWMutex
	closed     bool
	info       *metainfo.Info
	completion map[int]bool
}

func newDebridTorrentStorage(swarm *debridSwarm, spillPath string, totalLength int64) (*debridTorrentStorage, error) {
	f, err := os.OpenFile(spillPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open debrid spill file: %w", err)
	}
	if totalLength > 0 {
		if err := f.Truncate(totalLength); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("size debrid spill file: %w", err)
		}
	}
	return &debridTorrentStorage{
		swarm:      swarm,
		spill:      f,
		completion: make(map[int]bool),
	}, nil
}

func (s *debridTorrentStorage) OpenTorrent(_ context.Context, info *metainfo.Info, _ metainfo.Hash) (storage.TorrentImpl, error) {
	if info == nil {
		return storage.TorrentImpl{}, fmt.Errorf("debrid storage: nil metainfo info")
	}
	s.mu.Lock()
	s.info = info
	if total := info.TotalLength(); total > 0 {
		if err := s.spill.Truncate(total); err != nil {
			s.mu.Unlock()
			return storage.TorrentImpl{}, fmt.Errorf("size debrid spill file: %w", err)
		}
	}
	s.mu.Unlock()
	return storage.TorrentImpl{
		Piece: func(p metainfo.Piece) storage.PieceImpl {
			return &debridPieceImpl{storage: s, piece: p}
		},
		PieceWithHash: func(p metainfo.Piece, _ g.Option[[]byte]) storage.PieceImpl {
			return &debridPieceImpl{storage: s, piece: p}
		},
		Close: s.Close,
	}, nil
}

func (s *debridTorrentStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.spill != nil {
		return s.spill.Close()
	}
	return nil
}

func (s *debridTorrentStorage) readSpill(b []byte, off int64) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.spill == nil {
		return 0, os.ErrClosed
	}
	return s.spill.ReadAt(b, off)
}

func (s *debridTorrentStorage) writeSpill(b []byte, off int64) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.spill == nil {
		return 0, os.ErrClosed
	}
	return s.spill.WriteAt(b, off)
}

func (s *debridTorrentStorage) pieceCompletion(idx int) storage.Completion {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if complete, ok := s.completion[idx]; ok {
		return storage.Completion{Ok: true, Complete: complete}
	}
	// Report "known incomplete" so anacrolix/torrent does not re-hash every piece when storage opens.
	return storage.Completion{Ok: true, Complete: false}
}

type debridPieceImpl struct {
	storage *debridTorrentStorage
	piece   metainfo.Piece
}

func (p *debridPieceImpl) ReadAt(b []byte, off int64) (int, error) {
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if off >= p.piece.Length() {
		return 0, nil
	}
	if max := p.piece.Length() - off; int64(len(b)) > max {
		b = b[:max]
	}
	abs := p.piece.Offset() + off
	total := 0
	region := p.storage.swarm
	for len(b) > 0 {
		r, rel, ok := region.regionAt(abs)
		if !ok {
			chunk := minInt(len(b), int(debridBlockSize))
			n, err := p.storage.readSpill(b[:chunk], abs)
			total += n
			if err != nil && n == 0 {
				return total, err
			}
			b = b[n:]
			abs += int64(n)
			if n == 0 {
				return total, nil
			}
			continue
		}
		regionEnd := r.fileStart + r.fileLen
		for len(b) > 0 && abs < regionEnd {
			blockOff := (rel / debridBlockSize) * debridBlockSize
			chunk := minInt(len(b), int(debridBlockSize-blockOff))
			if chunk <= 0 {
				chunk = minInt(len(b), 1)
			}
			var (
				n   int
				err error
			)
			if r.cache.blockDone(rel) {
				n, err = r.cache.readAtDirect(b[:chunk], rel)
			} else {
				n, err = p.storage.readSpill(b[:chunk], abs)
			}
			total += n
			if err != nil && n == 0 {
				return total, err
			}
			b = b[n:]
			abs += int64(n)
			rel += int64(n)
			if n == 0 {
				return total, nil
			}
		}
	}
	return total, nil
}

func (p *debridPieceImpl) WriteAt(b []byte, off int64) (int, error) {
	if off < 0 {
		return 0, os.ErrInvalid
	}
	abs := p.piece.Offset() + off
	if max := p.piece.Length() - off; int64(len(b)) > max {
		b = b[:max]
	}
	return p.storage.writeSpill(b, abs)
}

func (p *debridPieceImpl) MarkComplete() error {
	p.storage.mu.Lock()
	p.storage.completion[p.piece.Index()] = true
	p.storage.mu.Unlock()
	return nil
}

func (p *debridPieceImpl) MarkNotComplete() error {
	p.storage.mu.Lock()
	p.storage.completion[p.piece.Index()] = false
	p.storage.mu.Unlock()
	return nil
}

func (p *debridPieceImpl) Completion() storage.Completion {
	return p.storage.pieceCompletion(p.piece.Index())
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
