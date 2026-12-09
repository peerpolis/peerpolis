// Package fsutil holds small filesystem helpers shared by the data plane, the
// storage layer and diagnostics.
package fsutil

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// AllocatedFileBytes reports the bytes actually allocated on disk for path.
//
// Sparse files — most importantly the Debrid per-torrent spill file, which is
// created by truncating it to the torrent's total length — report their allocated
// blocks rather than their apparent length whenever the platform exposes them.
// Platforms without that information (and unreadable paths) fall back to the
// apparent size, which is the documented conservative fallback.
func AllocatedFileBytes(path string) uint64 {
	info, err := os.Stat(path)
	if err != nil || info == nil || info.IsDir() {
		return 0
	}
	return allocatedBytes(info)
}

// AllocatedDirBytes walks dir and sums AllocatedFileBytes semantics over every
// regular file. Directory entries that cannot be read are skipped, matching
// DirSizeBytes behaviour.
func AllocatedDirBytes(dir string) uint64 {
	if strings.TrimSpace(dir) == "" {
		return 0
	}
	var total uint64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil && info != nil {
			total += allocatedBytes(info)
		}
		return nil
	})
	return total
}

// apparentBytes is the fallback shared by every platform implementation.
func apparentBytes(info os.FileInfo) uint64 {
	if info == nil || info.Size() <= 0 {
		return 0
	}
	return uint64(info.Size())
}
