package library

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/peerpolis/peerpolis/internal/indexer"
)

// AlbumArtCandidates are the album-directory image names tried in order. Matching is
// case-insensitive and shared with the media server so serving and writing can never
// disagree about what counts as artwork.
var AlbumArtCandidates = []string{
	"cover.jpg", "cover.jpeg", "cover.png", "cover.webp",
	"folder.jpg", "folder.jpeg", "folder.png", "folder.webp",
	"front.jpg", "front.jpeg", "front.png", "front.webp",
	"album.jpg", "album.jpeg", "album.png", "album.webp",
}

// isConventionArtworkRel reports whether rel is a convention artwork file, which the
// scanner must never adopt as a track.
func isConventionArtworkRel(rel string) bool {
	base := strings.ToLower(path.Base(filepath.ToSlash(rel)))
	ext := strings.ToLower(path.Ext(base))
	switch ext {
	case ".jpg", ".jpeg", ".png", ".webp":
	default:
		return false
	}
	switch strings.TrimSuffix(base, ext) {
	case "cover", "folder", "front", "album":
		return true
	}
	return false
}

// shareMounts returns the current share-mount list. A missing provider fails closed.
func (s *Service) shareMounts(ctx context.Context) ([]string, error) {
	if s.opts.ShareMounts == nil {
		return nil, ErrShareMountsUnavailable
	}
	mounts, err := s.opts.ShareMounts(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrShareMountsUnavailable, err)
	}
	return mounts, nil
}

// withinShareMount reports whether abs equals or lives under one of mounts, after
// resolving symlinks on both sides.
func withinShareMount(abs string, mounts []string) bool {
	candidate := filepath.Clean(abs)
	if real, err := filepath.EvalSymlinks(candidate); err == nil {
		candidate = real
	}
	for _, raw := range mounts {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		mount := filepath.Clean(raw)
		if real, err := filepath.EvalSymlinks(mount); err == nil {
			mount = real
		}
		if candidate == mount || isWithin(candidate, mount) {
			return true
		}
	}
	return false
}

// requireWritablePath enforces the Core M36 write guard: the share-mount list must be
// known and the target must not live under a mount or be in active use.
func (s *Service) requireWritablePath(ctx context.Context, abs string) ([]string, error) {
	mounts, err := s.shareMounts(ctx)
	if err != nil {
		return nil, err
	}
	if withinShareMount(abs, mounts) {
		return mounts, fmt.Errorf("%w: %s", ErrShareMountWrite, filepath.Base(abs))
	}
	if s.opts.ActivePath != nil && (s.opts.ActivePath(abs) || s.opts.ActivePath(filepath.Dir(abs))) {
		return mounts, fmt.Errorf("%w: %s", ErrContentInUse, filepath.Base(abs))
	}
	return mounts, nil
}

// conventionArt describes one discovered album image.
type conventionArt struct {
	abs  string
	name string
	mime string
	size int64
	mode os.FileMode
}

// findConventionArt returns the first valid convention image in dir.
func findConventionArt(dir string) (conventionArt, bool) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return conventionArt{}, false
	}
	byLower := make(map[string]string, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		byLower[strings.ToLower(entry.Name())] = entry.Name()
	}
	for _, candidate := range AlbumArtCandidates {
		actual, ok := byLower[candidate]
		if !ok {
			continue
		}
		abs := filepath.Join(dir, actual)
		info, statErr := os.Stat(abs)
		if statErr != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		data := make([]byte, 12)
		f, openErr := os.Open(abs)
		if openErr != nil {
			continue
		}
		n, _ := f.Read(data)
		_ = f.Close()
		mime, ok := indexer.DetectImageMime(data[:n])
		if !ok {
			continue
		}
		return conventionArt{abs: abs, name: actual, mime: mime, size: info.Size(), mode: info.Mode().Perm()}, true
	}
	return conventionArt{}, false
}

// EditArtwork replaces or removes the album-directory artwork. It never touches the
// media bytes, never writes under a ShareMount and refuses a target in active use.
// Apply=false validates and reports the target without writing anything.
func (s *Service) EditArtwork(ctx context.Context, key Key, image []byte, remove, apply bool) (ArtworkEdit, error) {
	var edit ArtworkEdit
	it, abs, _, err := s.Resolve(ctx, key)
	if err != nil {
		return edit, err
	}
	if it == nil {
		return edit, ErrItemNotFound
	}
	relDir := path.Dir(it.RelPath)
	if relDir == "." || relDir == "/" {
		return edit, fmt.Errorf("%w: item is at the library root", ErrInvalidKey)
	}
	dir, derr := ResolveLibraryDir(s.root, relDir)
	if derr != nil {
		return edit, derr
	}
	if _, werr := s.requireWritablePath(ctx, filepath.Dir(abs)); werr != nil {
		return edit, werr
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	edit.Applied = apply
	existing, hasExisting := findConventionArt(dir)
	if remove {
		if !hasExisting {
			edit.Warnings = append(edit.Warnings, "no_convention_art")
			return edit, nil
		}
		edit.FileName = existing.name
		edit.SizeBytes = existing.size
		edit.MimeType = existing.mime
		edit.Changed = true
		if apply {
			if rerr := os.Remove(existing.abs); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				return edit, fmt.Errorf("library artwork: remove %s: %w", existing.name, rerr)
			}
			_ = syncPath(dir)
		}
		return edit, nil
	}

	if int64(len(image)) > maxArtworkUploadBytes {
		return edit, fmt.Errorf("%w: artwork exceeds %d bytes", ErrInvalidKey, maxArtworkUploadBytes)
	}
	mimeType, ok := indexer.DetectImageMime(image)
	if !ok {
		return edit, fmt.Errorf("%w: artwork must be JPEG, PNG or WebP", ErrInvalidKey)
	}
	name := "cover" + imageExtension(mimeType)
	edit.FileName = name
	edit.SizeBytes = int64(len(image))
	edit.MimeType = mimeType
	edit.Changed = true
	if !apply {
		return edit, nil
	}
	mode := os.FileMode(0o644)
	if hasExisting {
		mode = existing.mode
	}
	if werr := writeBytesAtomic(filepath.Join(dir, name), image, mode); werr != nil {
		return edit, werr
	}
	for _, candidate := range AlbumArtCandidates {
		if candidate == name {
			continue
		}
		for _, entry := range mustReadDir(dir) {
			if strings.ToLower(entry.Name()) == candidate && !entry.IsDir() {
				_ = os.Remove(filepath.Join(dir, entry.Name()))
			}
		}
	}
	_ = syncPath(dir)
	if hasExisting && existing.name != name {
		edit.Warnings = append(edit.Warnings, "replaced_file "+existing.name)
	}
	return edit, nil
}

func imageExtension(mimeType string) string {
	switch mimeType {
	case "image/png":
		return ".png"
	case "image/webp":
		return ".webp"
	default:
		return ".jpg"
	}
}

func mustReadDir(dir string) []os.DirEntry {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	return entries
}

// writeBytesAtomic writes data to path through a temp file, fsync, rename and a
// directory sync, preserving mode on the final name.
func writeBytesAtomic(path string, data []byte, mode os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".peerpolis-art-*.tmp")
	if err != nil {
		return fmt.Errorf("library artwork: temp: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("library artwork: chmod: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("library artwork: write: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("library artwork: fsync: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("library artwork: close: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("library artwork: rename: %w", err)
	}
	cleanup = false
	return syncPath(filepath.Dir(path))
}
