package data

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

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
