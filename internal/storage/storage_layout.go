package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

const (
	// StorageMarkerName is the daemon-owned ownership marker written inside every managed root.
	StorageMarkerName = ".peerpolis-storage"
	// StorageMarkerVersion is the current marker schema version.
	StorageMarkerVersion = 1
)

var (
	// ErrStorageRootUnowned indicates a directory has no ownership marker.
	ErrStorageRootUnowned = errors.New("storage: root has no peerpolis ownership marker")
	// ErrStorageRootForeign indicates a directory belongs to a different peerpolis store.
	ErrStorageRootForeign = errors.New("storage: root belongs to a different peerpolis store")
	// ErrStoragePathNotEmpty indicates a non-empty directory without an ownership marker.
	ErrStoragePathNotEmpty = errors.New("storage: directory is not empty and is not owned by peerpolis")
)

// StorageMarker is the JSON payload of a managed storage root marker file.
type StorageMarker struct {
	Version   int    `json:"version"`
	Kind      string `json:"kind"`
	StoreUUID string `json:"store_uuid"`
	UserID    string `json:"user_id,omitempty"`
	CreatedAt int64  `json:"created_at"`
}

// StorageLayoutRecord mirrors the singleton storage_layout row (observed state, never config).
type StorageLayoutRecord struct {
	StoreUUID string
	PoolDir   string
	CacheDir  string
	// LibraryDir is the observed unified content library root (empty until claimed).
	LibraryDir string
	UpdatedAt  int64
}

// StorageMarkerPath returns the marker path for dir.
func StorageMarkerPath(dir string) string { return filepath.Join(dir, StorageMarkerName) }

// ReadStorageMarker loads the marker in dir, returning ErrNotFound when absent.
func ReadStorageMarker(dir string) (*StorageMarker, error) {
	data, err := os.ReadFile(StorageMarkerPath(dir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("read storage marker %q: %w", dir, err)
	}
	var m StorageMarker
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode storage marker %q: %w", dir, err)
	}
	return &m, nil
}

// WriteStorageMarker atomically writes the ownership marker for dir.
func WriteStorageMarker(dir string, m StorageMarker) error {
	if dir == "" || m.StoreUUID == "" {
		return fmt.Errorf("write storage marker: dir and store_uuid are required")
	}
	if m.Version == 0 {
		m.Version = StorageMarkerVersion
	}
	if m.CreatedAt == 0 {
		m.CreatedAt = time.Now().UTC().Unix()
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("write storage marker %q: mkdir: %w", dir, err)
	}
	data, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("write storage marker %q: encode: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".peerpolis-storage-*.tmp")
	if err != nil {
		return fmt.Errorf("write storage marker %q: temp: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write storage marker %q: write: %w", dir, err)
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write storage marker %q: chmod: %w", dir, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("write storage marker %q: close: %w", dir, err)
	}
	if err := os.Rename(tmpPath, StorageMarkerPath(dir)); err != nil {
		return fmt.Errorf("write storage marker %q: rename: %w", dir, err)
	}
	cleanup = false
	return nil
}

// VerifyManagedRoot fails closed unless dir carries a marker owned by storeUUID.
// StorageGC and the integrity auditor call this before sweeping a root.
func VerifyManagedRoot(dir, storeUUID string) error {
	if dir == "" {
		return nil
	}
	if storeUUID == "" {
		return fmt.Errorf("%w: %s (no store identity)", ErrStorageRootUnowned, dir)
	}
	marker, err := ReadStorageMarker(dir)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrStorageRootUnowned, dir)
	}
	if err != nil {
		return err
	}
	if marker.StoreUUID != storeUUID {
		return fmt.Errorf("%w: %s (marker %s)", ErrStorageRootForeign, dir, marker.StoreUUID)
	}
	return nil
}

// ClaimStorageRoot ensures dir is a peerpolis-managed root owned by storeUUID.
// layoutOwned lets a matching storage_layout row self-heal a missing marker.
func ClaimStorageRoot(dir, kind, storeUUID, userID string, layoutOwned bool) error {
	if dir == "" {
		return fmt.Errorf("claim storage root: dir is required")
	}
	if storeUUID == "" {
		return fmt.Errorf("claim storage root %q: store_uuid is required", dir)
	}
	st, err := os.Stat(dir)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("claim storage root %q: mkdir: %w", dir, err)
		}
		return WriteStorageMarker(dir, StorageMarker{Kind: kind, StoreUUID: storeUUID, UserID: userID})
	}
	if err != nil {
		return fmt.Errorf("claim storage root %q: stat: %w", dir, err)
	}
	if !st.IsDir() {
		return fmt.Errorf("claim storage root %q: not a directory", dir)
	}

	marker, merr := ReadStorageMarker(dir)
	switch {
	case merr == nil:
		if marker.StoreUUID != storeUUID {
			return fmt.Errorf("%w: %s (marker %s)", ErrStorageRootForeign, dir, marker.StoreUUID)
		}
		if marker.Kind != kind {
			return WriteStorageMarker(dir, StorageMarker{Kind: kind, StoreUUID: storeUUID, UserID: userID, CreatedAt: marker.CreatedAt})
		}
		return nil
	case errors.Is(merr, ErrNotFound):
		// Fall through to ownership proof below.
	default:
		return merr
	}

	if layoutOwned {
		return WriteStorageMarker(dir, StorageMarker{Kind: kind, StoreUUID: storeUUID, UserID: userID})
	}

	entries, rerr := os.ReadDir(dir)
	if rerr != nil {
		return fmt.Errorf("claim storage root %q: read dir: %w", dir, rerr)
	}
	if len(entries) > 0 {
		return fmt.Errorf("%w: %s", ErrStoragePathNotEmpty, dir)
	}
	return WriteStorageMarker(dir, StorageMarker{Kind: kind, StoreUUID: storeUUID, UserID: userID})
}

// GetStorageLayout loads the singleton observed-layout row, or ErrNotFound.
func (r *Repository) GetStorageLayout(ctx context.Context) (*StorageLayoutRecord, error) {
	var rec StorageLayoutRecord
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT store_uuid, pool_dir, cache_dir, library_dir, updated_at FROM storage_layout WHERE id = 1`,
	).Scan(&rec.StoreUUID, &rec.PoolDir, &rec.CacheDir, &rec.LibraryDir, &rec.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get storage layout: %w", err)
	}
	return &rec, nil
}

// UpsertStorageLayout persists the observed pool/cache/library roots and store identity.
func (r *Repository) UpsertStorageLayout(ctx context.Context, rec StorageLayoutRecord) error {
	if rec.StoreUUID == "" {
		return fmt.Errorf("upsert storage layout: store_uuid is required")
	}
	at := rec.UpdatedAt
	if at == 0 {
		at = time.Now().UTC().Unix()
	}
	if _, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO storage_layout (id, store_uuid, pool_dir, cache_dir, library_dir, updated_at)
		 VALUES (1, ?, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		     store_uuid = excluded.store_uuid,
		     pool_dir = excluded.pool_dir,
		     cache_dir = excluded.cache_dir,
		     library_dir = excluded.library_dir,
		     updated_at = excluded.updated_at`,
		rec.StoreUUID, rec.PoolDir, rec.CacheDir, rec.LibraryDir, at,
	); err != nil {
		return fmt.Errorf("upsert storage layout: %w", err)
	}
	return nil
}

// EnsureStoreUUID returns the persistent store UUID, generating one on first use.
func EnsureStoreUUID(ctx context.Context, repo *Repository) (string, error) {
	if repo == nil {
		return "", fmt.Errorf("ensure store uuid: repository is required")
	}
	layout, err := repo.GetStorageLayout(ctx)
	if err == nil && layout.StoreUUID != "" {
		return layout.StoreUUID, nil
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return "", err
	}
	uuid, gerr := ppcrypto.GenerateGroupID()
	if gerr != nil {
		return "", fmt.Errorf("ensure store uuid: generate: %w", gerr)
	}
	if err := repo.UpsertStorageLayout(ctx, StorageLayoutRecord{StoreUUID: uuid}); err != nil {
		return "", err
	}
	return uuid, nil
}
