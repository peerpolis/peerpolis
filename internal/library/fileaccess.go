package library

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// SecureFilePath resolves rel under root and returns the absolute path of a
// regular file that is guaranteed to live inside root after symlink resolution.
//
// The media server addresses items by opaque object id only, so this guard is the
// only place a filesystem path is produced. It rejects (a) relative paths that
// escape root lexically (JoinRoot), (b) a symlink at the final path component, and
// (c) a path whose real location — after resolving every symlink — is outside the
// real root.
func SecureFilePath(root, rel string) (string, error) {
	if root == "" {
		return "", fmt.Errorf("%w: empty library root", ErrUnsafePath)
	}
	abs, err := JoinRoot(root, rel)
	if err != nil {
		return "", err
	}
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", fmt.Errorf("library: resolve root %q: %w", root, err)
	}
	info, err := os.Lstat(abs)
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrItemNotFound
	}
	if err != nil {
		return "", fmt.Errorf("library: stat %q: %w", abs, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: symlink at %q", ErrUnsafePath, rel)
	}
	if !info.Mode().IsRegular() {
		return "", ErrItemNotFound
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("library: resolve %q: %w", rel, err)
	}
	if real != realRoot && !isWithin(real, realRoot) {
		return "", fmt.Errorf("%w: %q resolves outside the library root", ErrUnsafePath, rel)
	}
	return real, nil
}

// OpenLibraryFile opens a present library file read-only through SecureFilePath.
func OpenLibraryFile(root, rel string) (*os.File, os.FileInfo, error) {
	abs, err := SecureFilePath(root, rel)
	if err != nil {
		return nil, nil, err
	}
	f, err := os.Open(abs)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, ErrItemNotFound
		}
		return nil, nil, fmt.Errorf("library: open %q: %w", rel, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("library: stat open file %q: %w", rel, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, ErrItemNotFound
	}
	return f, info, nil
}

// ResolveLibraryDir resolves a library-relative directory inside root, rejecting
// escapes and symlinks in the same way as SecureFilePath.
func ResolveLibraryDir(root, relDir string) (string, error) {
	if root == "" {
		return "", fmt.Errorf("%w: empty library root", ErrUnsafePath)
	}
	abs, err := JoinRoot(root, relDir)
	if err != nil {
		return "", err
	}
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", fmt.Errorf("library: resolve root %q: %w", root, err)
	}
	info, err := os.Lstat(abs)
	if errors.Is(err, os.ErrNotExist) {
		return "", ErrItemNotFound
	}
	if err != nil {
		return "", fmt.Errorf("library: stat %q: %w", abs, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("%w: symlink at %q", ErrUnsafePath, relDir)
	}
	if !info.IsDir() {
		return "", ErrItemNotFound
	}
	real, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("library: resolve %q: %w", relDir, err)
	}
	if real != realRoot && !isWithin(real, realRoot) {
		return "", fmt.Errorf("%w: %q resolves outside the library root", ErrUnsafePath, relDir)
	}
	return real, nil
}
