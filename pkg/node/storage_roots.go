package node

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/storage"
)

// initializeStorageRoots proves ownership of the configured pool/cache roots before the daemon
// starts writing to them. StorageGC refuses to sweep unmarked roots, so this is also what keeps
// a misplaced cache/pool directory from ever being treated as disposable (Milestone 12).
func initializeStorageRoots(ctx context.Context, repo *storage.Repository, paths config.Paths, storeUUID, userID string, cfg Config) error {
	layout, err := repo.GetStorageLayout(ctx)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("load storage layout: %w", err)
	}

	// An all-empty layout row only carries the freshly generated store UUID; it is not a
	// relocation signal until initializeStorageRoots records concrete roots.
	initialized := layout != nil && layout.PoolDir != "" && layout.CacheDir != ""
	changed := initialized && (filepath.Clean(layout.PoolDir) != filepath.Clean(paths.GroupPoolDir) ||
		filepath.Clean(layout.CacheDir) != filepath.Clean(paths.StreamCacheDir))
	if changed && !cfg.AcceptStorageRelocation {
		return fmt.Errorf(
			"storage layout changed (pool %q -> %q, cache %q -> %q): set AcceptStorageRelocation or run "+
				"peerpolis-cli storage reset --config %s to return to the default layout",
			layout.PoolDir, paths.GroupPoolDir, layout.CacheDir, paths.StreamCacheDir, paths.ConfigPath)
	}

	roots := []struct {
		dir        string
		kind       string
		defaultDir string
	}{
		{paths.GroupPoolDir, "pool", filepath.Join(paths.DataDir, "storage", "group_pool")},
		{paths.StreamCacheDir, "cache", filepath.Join(paths.DataDir, "storage", "stream_cache")},
	}
	for _, root := range roots {
		if root.dir == "" {
			continue
		}
		layoutOwned := layout != nil &&
			(filepath.Clean(layout.PoolDir) == filepath.Clean(root.dir) ||
				filepath.Clean(layout.CacheDir) == filepath.Clean(root.dir))
		isDefault := filepath.Clean(root.dir) == filepath.Clean(root.defaultDir)

		marker, merr := storage.ReadStorageMarker(root.dir)
		switch {
		case merr == nil:
			if marker.StoreUUID != storeUUID {
				return fmt.Errorf("storage root %q belongs to a different peerpolis store (marker %s); "+
					"run peerpolis-cli storage reset --config %s", root.dir, marker.StoreUUID, paths.ConfigPath)
			}
			if marker.Kind != root.kind {
				if werr := storage.WriteStorageMarker(root.dir, storage.StorageMarker{
					Kind: root.kind, StoreUUID: storeUUID, UserID: userID, CreatedAt: marker.CreatedAt,
				}); werr != nil {
					return werr
				}
			}
		case errors.Is(merr, storage.ErrNotFound):
			// Default roots under the data dir are trusted and self-heal their marker; any other
			// root must be empty or match the observed layout.
			if isDefault || layoutOwned {
				if werr := storage.WriteStorageMarker(root.dir, storage.StorageMarker{
					Kind: root.kind, StoreUUID: storeUUID, UserID: userID,
				}); werr != nil {
					return werr
				}
				continue
			}
			if cerr := storage.ClaimStorageRoot(root.dir, root.kind, storeUUID, userID, false); cerr != nil {
				return fmt.Errorf("storage root %q rejected: %w; run peerpolis-cli storage reset --config %s",
					root.dir, cerr, paths.ConfigPath)
			}
		default:
			return merr
		}
	}

	// The observed library root is recorded alongside the pool/cache roots. An empty
	// configured library dir keeps whatever the layout already recorded, and a library
	// relocation is intentionally not rejected here: the ownership-marker check in
	// library.New guards a foreign root instead (relocating pool/cache is a separate,
	// explicit consent in cfg.AcceptStorageRelocation).
	libraryDir := ""
	if strings.TrimSpace(paths.LibraryDir) != "" {
		libraryDir = filepath.Clean(paths.LibraryDir)
	} else if layout != nil {
		libraryDir = layout.LibraryDir
	}
	return repo.UpsertStorageLayout(ctx, storage.StorageLayoutRecord{
		StoreUUID:  storeUUID,
		PoolDir:    filepath.Clean(paths.GroupPoolDir),
		CacheDir:   filepath.Clean(paths.StreamCacheDir),
		LibraryDir: libraryDir,
	})
}

// protectedSharePaths lists every daemon-owned path a user share must never contain or be inside.
func protectedSharePaths(paths config.Paths) []string {
	return []string{
		paths.DataDir,
		paths.IdentityDir,
		paths.DBDir,
		paths.ManifestsDir,
		paths.ConfigPath,
		paths.GRPCSocketPath,
		paths.GroupPoolDir,
		paths.StreamCacheDir,
		paths.ArchiveCacheDir,
		paths.LibraryDir,
	}
}
