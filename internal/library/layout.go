package library

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/peerpolis/peerpolis/internal/storage"
)

// ValidateRoot normalizes and validates a candidate library root. The root must be an
// absolute path and must not overlap the daemon's pool, stream cache, manifest store,
// or any user-owned share mount in either direction.
func ValidateRoot(root string, protectedPaths []string) (string, error) {
	trimmed := strings.TrimSpace(root)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty path", ErrRootInvalid)
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("%w: %q must be absolute", ErrRootInvalid, trimmed)
	}
	clean := filepath.Clean(trimmed)
	if clean == string(filepath.Separator) || clean == "." {
		return "", fmt.Errorf("%w: %q is not a usable library root", ErrRootInvalid, trimmed)
	}
	for _, raw := range protectedPaths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		prot, err := filepath.Abs(raw)
		if err != nil {
			continue
		}
		prot = filepath.Clean(prot)
		if pathOverlaps(clean, prot) {
			return "", fmt.Errorf("%w: %q overlaps protected path %q", ErrRootInvalid, clean, prot)
		}
	}
	return clean, nil
}

// pathOverlaps reports whether a and b are equal or one contains the other.
func pathOverlaps(a, b string) bool {
	if a == b {
		return true
	}
	return isWithin(a, b) || isWithin(b, a)
}

// isWithin reports whether child is strictly inside parent.
func isWithin(child, parent string) bool {
	rel, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// EnsureRoot claims the library root, writes the ownership marker when needed, and
// creates the reserved staging directory.
func EnsureRoot(root, storeUUID, userID string) error {
	if storeUUID == "" {
		return fmt.Errorf("library root %q: store uuid is required", root)
	}
	if err := os.MkdirAll(filepath.Dir(root), 0o750); err != nil {
		return fmt.Errorf("library root %q: create parent: %w", root, err)
	}
	if err := storage.ClaimStorageRoot(root, RootMarkerKind, storeUUID, userID, false); err != nil {
		if errors.Is(err, storage.ErrStoragePathNotEmpty) || errors.Is(err, storage.ErrStorageRootUnowned) {
			return fmt.Errorf("%w: %v", ErrRootUnowned, err)
		}
		return fmt.Errorf("library root %q: %w", root, err)
	}
	staging := filepath.Join(root, StagingDirName)
	if err := os.MkdirAll(staging, 0o750); err != nil {
		return fmt.Errorf("library root %q: create staging: %w", root, err)
	}
	same, err := sameDevice(root, staging)
	if err != nil {
		return fmt.Errorf("library root %q: inspect filesystem: %w", root, err)
	}
	if !same {
		return fmt.Errorf("%w: %s vs %s", ErrCrossDevice, root, staging)
	}
	return nil
}

// MarkerState reports the ownership marker state: ok|missing|foreign|unreadable.
func MarkerState(root, storeUUID string) string {
	marker, err := storage.ReadStorageMarker(root)
	if errors.Is(err, storage.ErrNotFound) {
		return "missing"
	}
	if err != nil {
		return "unreadable"
	}
	if storeUUID != "" && marker.StoreUUID != storeUUID {
		return "foreign"
	}
	return "ok"
}

// FreeBytes returns the free bytes on the filesystem holding path, or 0 when unknown.
func FreeBytes(path string) uint64 { return freeBytes(path) }

// IsStagingRel reports whether rel is inside the reserved staging area.
func IsStagingRel(rel string) bool {
	clean := filepath.ToSlash(rel)
	return clean == StagingDirName || strings.HasPrefix(clean, StagingDirName+"/")
}

// IsInternalRel reports whether rel is a reserved/internal library path that the
// scanner must never index.
func IsInternalRel(rel string) bool {
	base := filepath.Base(filepath.ToSlash(rel))
	return IsStagingRel(rel) || base == storage.StorageMarkerName || base == AlbumSidecarName ||
		strings.HasPrefix(base, ".peerpolis-storage-")
}
