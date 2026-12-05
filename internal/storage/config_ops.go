package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/peerpolis/peerpolis/internal/config"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

var (
	// ErrStoragePathInvalid indicates a malformed or unusable storage path.
	ErrStoragePathInvalid = errors.New("storage: invalid storage path")
	// ErrStoragePathOverlap indicates a storage/share path overlapping a protected directory.
	ErrStoragePathOverlap = errors.New("storage: path overlaps a protected directory")
	// ErrDiskUsageUnsupported indicates the platform has no disk-free syscall support.
	ErrDiskUsageUnsupported = errors.New("storage: disk usage is unsupported on this platform")
)

// DiskUsage is a filesystem-level usage snapshot.
type DiskUsage struct {
	TotalBytes uint64
	FreeBytes  uint64
	UsedBytes  uint64
	Supported  bool
}

// MeasureDiskUsage reports filesystem usage for an existing path.
func MeasureDiskUsage(path string) (DiskUsage, error) {
	du, err := measureDiskUsage(path)
	if err != nil {
		return DiskUsage{}, err
	}
	return du, nil
}

func pathOverlaps(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	return pathWithinRoot(ca, cb) || pathWithinRoot(cb, ca)
}

// ValidateProtectedPath rejects candidate when it is an ancestor or descendant of any protected
// path. Milestone 12 requires symmetric containment so a share of $HOME can never publish the
// daemon's identity keys, database, config or storage roots.
func ValidateProtectedPath(candidate string, protected []string) error {
	if strings.TrimSpace(candidate) == "" {
		return fmt.Errorf("%w: empty path", ErrStoragePathInvalid)
	}
	cleanCandidate := filepath.Clean(candidate)
	if cleanCandidate == string(filepath.Separator) {
		return fmt.Errorf("%w: refusing to share the filesystem root", ErrStoragePathInvalid)
	}
	for _, p := range protected {
		if strings.TrimSpace(p) == "" {
			continue
		}
		if pathOverlaps(cleanCandidate, p) {
			return fmt.Errorf("%w: %q overlaps protected path %q", ErrStoragePathOverlap, cleanCandidate, filepath.Clean(p))
		}
	}
	return nil
}

// StorageConfigServiceConfig configures the daemon storage-path inspection/update service.
type StorageConfigServiceConfig struct {
	ActivePaths config.Paths
	ConfigPath  string
	StoreUUID   string
	LocalUserID string
	Repo        *Repository
	Patch       func(string, config.StoragePathPatch) error
	ReadPaths   func(string) (config.StoragePathOverrides, error)
	LoadConfig  func(string) (config.Config, error)
	Logger      *slog.Logger
}

// StorageConfigService keeps config.toml as the only source of configured paths and reports
// observed ownership/usage for the running daemon.
type StorageConfigService struct {
	activePaths config.Paths
	configPath  string
	storeUUID   string
	localUserID string
	repo        *Repository
	patch       func(string, config.StoragePathPatch) error
	readPaths   func(string) (config.StoragePathOverrides, error)
	loadConfig  func(string) (config.Config, error)
	logger      *slog.Logger
	mu          sync.Mutex
}

// NewStorageConfigService validates the wiring and returns the service.
func NewStorageConfigService(cfg StorageConfigServiceConfig) (*StorageConfigService, error) {
	if cfg.ConfigPath == "" {
		return nil, fmt.Errorf("new storage config service: config path is required")
	}
	if cfg.ActivePaths.DataDir == "" {
		return nil, fmt.Errorf("new storage config service: active data dir is required")
	}
	patch := cfg.Patch
	if patch == nil {
		patch = config.PatchStoragePathsFile
	}
	readPaths := cfg.ReadPaths
	if readPaths == nil {
		readPaths = config.ReadStoragePathsFile
	}
	loadConfig := cfg.LoadConfig
	if loadConfig == nil {
		loadConfig = config.Load
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &StorageConfigService{
		activePaths: cfg.ActivePaths,
		configPath:  cfg.ConfigPath,
		storeUUID:   cfg.StoreUUID,
		localUserID: cfg.LocalUserID,
		repo:        cfg.Repo,
		patch:       patch,
		readPaths:   readPaths,
		loadConfig:  loadConfig,
		logger:      logger,
	}, nil
}

// StoreUUID returns the daemon store identity used by ownership markers.
func (s *StorageConfigService) StoreUUID() string { return s.storeUUID }

func (s *StorageConfigService) defaultPoolDir() string {
	return filepath.Join(s.activePaths.DataDir, "storage", "group_pool")
}

func (s *StorageConfigService) defaultCacheDir() string {
	return filepath.Join(s.activePaths.DataDir, "storage", "stream_cache")
}

func (s *StorageConfigService) pathInfo(ctx context.Context, kind pbv1.StoragePathKind, path, defaultPath string) *pbv1.StoragePathInfo {
	info := &pbv1.StoragePathInfo{Kind: kind, Path: path, DefaultPath: defaultPath}
	if path == "" {
		info.Error = "path is not configured"
		return info
	}
	st, err := os.Stat(path)
	if err != nil {
		info.Error = "path does not exist"
		return info
	}
	info.Exists = true
	if !st.IsDir() {
		info.Error = "path is not a directory"
		return info
	}
	switch kind {
	case pbv1.StoragePathKind_STORAGE_PATH_KIND_DATA_DIR:
		info.Writable = true
		info.Managed = true
	case pbv1.StoragePathKind_STORAGE_PATH_KIND_MANIFESTS_DIR:
		info.Writable = dirWritable(path)
		info.Managed = true
	default:
		info.Writable = dirWritable(path)
		marker, merr := ReadStorageMarker(path)
		switch {
		case merr == nil && marker.StoreUUID == s.storeUUID:
			info.Managed = true
		case merr == nil && marker.StoreUUID != s.storeUUID:
			info.ForeignStoreUuid = marker.StoreUUID
			info.Error = "directory belongs to a different peerpolis store"
		case merr != nil && !errors.Is(merr, ErrNotFound):
			info.Error = "storage ownership marker is unreadable"
		}
	}
	if du, derr := MeasureDiskUsage(path); derr == nil && du.Supported {
		info.FreeBytes = du.FreeBytes
		info.TotalBytes = du.TotalBytes
		info.UsedBytes = du.UsedBytes
	} else if derr != nil && !errors.Is(derr, ErrDiskUsageUnsupported) {
		info.Error = "disk usage unavailable"
	}
	if s.repo != nil && kind == pbv1.StoragePathKind_STORAGE_PATH_KIND_POOL_DIR {
		if tracked, terr := s.repo.SumLeaseBytesWithin(ctx, path); terr == nil {
			info.TrackedBytes = tracked
		}
	}
	return info
}

func dirWritable(dir string) bool {
	f, err := os.CreateTemp(dir, ".peerpolis-probe-*")
	if err != nil {
		return false
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return true
}

// SumLeaseBytesWithin sums storage lease bytes whose local_disk_path is inside root.
func (r *Repository) SumLeaseBytesWithin(ctx context.Context, root string) (uint64, error) {
	leases, err := r.ListStorageLeases(ctx, "", -1)
	if err != nil {
		return 0, err
	}
	var total uint64
	for _, l := range leases {
		if l.LocalDiskPath != "" && pathWithinRoot(root, l.LocalDiskPath) {
			total += l.SizeBytes
		}
	}
	return total, nil
}

func (s *StorageConfigService) buildResponse(ctx context.Context, configured config.StoragePathOverrides) *pbv1.GetStorageConfigResponse {
	activePool := s.activePaths.GroupPoolDir
	activeCache := s.activePaths.StreamCacheDir
	resp := &pbv1.GetStorageConfigResponse{
		Data:               s.pathInfo(ctx, pbv1.StoragePathKind_STORAGE_PATH_KIND_DATA_DIR, s.activePaths.DataDir, s.activePaths.DataDir),
		Pool:               s.pathInfo(ctx, pbv1.StoragePathKind_STORAGE_PATH_KIND_POOL_DIR, activePool, s.defaultPoolDir()),
		Cache:              s.pathInfo(ctx, pbv1.StoragePathKind_STORAGE_PATH_KIND_CACHE_DIR, activeCache, s.defaultCacheDir()),
		Manifests:          s.pathInfo(ctx, pbv1.StoragePathKind_STORAGE_PATH_KIND_MANIFESTS_DIR, s.activePaths.ManifestsDir, filepath.Join(s.activePaths.DataDir, "storage", "manifests")),
		ConfigPath:         s.configPath,
		ActivePoolDir:      activePool,
		ActiveCacheDir:     activeCache,
		ConfiguredPoolDir:  configured.GroupPoolDir,
		ConfiguredCacheDir: configured.StreamCacheDir,
		DataDirReadOnly:    true,
		StoreUuid:          s.storeUUID,
	}
	if resp.ConfiguredPoolDir == "" {
		resp.ConfiguredPoolDir = s.defaultPoolDir()
	}
	if resp.ConfiguredCacheDir == "" {
		resp.ConfiguredCacheDir = s.defaultCacheDir()
	}
	resp.RestartRequired = filepath.Clean(resp.ConfiguredPoolDir) != filepath.Clean(activePool) ||
		filepath.Clean(resp.ConfiguredCacheDir) != filepath.Clean(activeCache)
	if !resp.Pool.Managed {
		resp.Warnings = append(resp.Warnings, "pool directory is not managed by this peerpolis store; storage GC will refuse to sweep it")
	}
	if !resp.Cache.Managed {
		resp.Warnings = append(resp.Warnings, "cache directory is not managed by this peerpolis store; storage GC will refuse to sweep it")
	}
	if resp.RestartRequired {
		resp.Warnings = append(resp.Warnings, "configured storage paths differ from the running daemon; a restart is required")
	}
	if s.repo != nil {
		if detached, derr := s.repo.SumDetachedLeaseBytes(ctx, activePool); derr == nil {
			resp.DetachedLeaseBytes = detached
			if detached > 0 {
				resp.Warnings = append(resp.Warnings, fmt.Sprintf("%d bytes of pool leases live outside the active pool directory (relocated storage)", detached))
			}
		}
	}
	return resp
}

// Get reports active paths, configured paths, usage and ownership state.
func (s *StorageConfigService) Get(ctx context.Context) (*pbv1.GetStorageConfigResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	configured, err := s.readPaths(s.configPath)
	if err != nil {
		return nil, fmt.Errorf("get storage config: %w", err)
	}
	return s.buildResponse(ctx, configured), nil
}

func (s *StorageConfigService) resolve(candidate, kind string, createIfMissing, claim bool) error {
	if !filepath.IsAbs(candidate) {
		return fmt.Errorf("%w: %q must be an absolute path", ErrStoragePathInvalid, candidate)
	}
	clean := filepath.Clean(candidate)
	protected := []string{
		s.activePaths.IdentityDir,
		s.activePaths.DBDir,
		s.activePaths.ManifestsDir,
		s.activePaths.ConfigPath,
	}
	if filepath.Clean(s.activePaths.DataDir) != clean && pathWithinRoot(clean, s.activePaths.DataDir) {
		return fmt.Errorf("%w: %q would contain the daemon data directory", ErrStoragePathOverlap, clean)
	}
	if err := ValidateProtectedPath(clean, protected); err != nil {
		return err
	}
	other := s.activePaths.GroupPoolDir
	if kind == "pool" {
		other = s.activePaths.StreamCacheDir
	}
	if other != "" && pathOverlaps(clean, other) {
		return fmt.Errorf("%w: %q overlaps the other storage root %q", ErrStoragePathOverlap, clean, other)
	}
	if s.repo != nil {
		mounts, merr := s.repo.ListShareMounts(ctxBackground(), "")
		if merr != nil {
			return fmt.Errorf("validate storage root: list share mounts: %w", merr)
		}
		for _, m := range mounts {
			if pathOverlaps(clean, m.LocalPath) {
				return fmt.Errorf("%w: %q overlaps share mount %q", ErrStoragePathOverlap, clean, m.LocalPath)
			}
		}
	}
	st, err := os.Stat(clean)
	exists := true
	if errors.Is(err, os.ErrNotExist) {
		if !createIfMissing {
			return fmt.Errorf("%w: %q does not exist (set create_if_missing to create it)", ErrStoragePathInvalid, clean)
		}
		if !claim {
			// validate_only must not create directories or ownership markers.
			return nil
		}
		exists = false
	} else if err != nil {
		return fmt.Errorf("%w: %q: %v", ErrStoragePathInvalid, clean, err)
	} else if !st.IsDir() {
		return fmt.Errorf("%w: %q is not a directory", ErrStoragePathInvalid, clean)
	}

	layoutOwned := false
	if s.repo != nil {
		if layout, lerr := s.repo.GetStorageLayout(ctxBackground()); lerr == nil {
			layoutOwned = (kind == "pool" && filepath.Clean(layout.PoolDir) == clean) ||
				(kind == "cache" && filepath.Clean(layout.CacheDir) == clean)
		}
	}
	if claim {
		if err := ClaimStorageRoot(clean, kind, s.storeUUID, s.localUserID, layoutOwned); err != nil {
			return err
		}
	} else if exists && !layoutOwned {
		// Dry-run: mirror ClaimStorageRoot without writing anything.
		switch marker, merr := ReadStorageMarker(clean); {
		case merr == nil:
			if marker.StoreUUID != s.storeUUID {
				return fmt.Errorf("%w: %s (marker %s)", ErrStorageRootForeign, clean, marker.StoreUUID)
			}
		case errors.Is(merr, ErrNotFound):
			entries, rerr := os.ReadDir(clean)
			if rerr != nil {
				return fmt.Errorf("validate storage root %q: %w", clean, rerr)
			}
			if len(entries) > 0 {
				return fmt.Errorf("%w: %s", ErrStoragePathNotEmpty, clean)
			}
		default:
			return merr
		}
	}
	if exists && !dirWritable(clean) {
		return fmt.Errorf("%w: %q is not writable", ErrStoragePathInvalid, clean)
	}
	return nil
}

// Set validates and (unless validate_only) persists new storage roots in config.toml.
func (s *StorageConfigService) Set(ctx context.Context, req *pbv1.SetStorageConfigRequest) (*pbv1.SetStorageConfigResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	current, err := s.readPaths(s.configPath)
	if err != nil {
		return nil, fmt.Errorf("set storage config: %w", err)
	}
	next := current
	if req.GetResetPoolDir() {
		next.GroupPoolDir = ""
	} else if v := strings.TrimSpace(req.GetPoolDir()); v != "" {
		next.GroupPoolDir = v
	}
	if req.GetResetCacheDir() {
		next.StreamCacheDir = ""
	} else if v := strings.TrimSpace(req.GetCacheDir()); v != "" {
		next.StreamCacheDir = v
	}
	if req.GetResetPoolDir() && strings.TrimSpace(req.GetPoolDir()) != "" {
		return nil, fmt.Errorf("%w: pool_dir and reset_pool_dir are mutually exclusive", ErrStoragePathInvalid)
	}
	if req.GetResetCacheDir() && strings.TrimSpace(req.GetCacheDir()) != "" {
		return nil, fmt.Errorf("%w: cache_dir and reset_cache_dir are mutually exclusive", ErrStoragePathInvalid)
	}

	claim := !req.GetValidateOnly()
	if next.GroupPoolDir != "" {
		if err := s.resolve(next.GroupPoolDir, "pool", req.GetCreateIfMissing(), claim); err != nil {
			return nil, err
		}
	}
	if next.StreamCacheDir != "" {
		if err := s.resolve(next.StreamCacheDir, "cache", req.GetCreateIfMissing(), claim); err != nil {
			return nil, err
		}
	}

	if req.GetValidateOnly() {
		resp := s.buildResponse(ctx, next)
		return &pbv1.SetStorageConfigResponse{Config: resp, Persisted: false, Warnings: resp.GetWarnings()}, nil
	}

	patch := config.StoragePathPatch{PoolDir: &next.GroupPoolDir, CacheDir: &next.StreamCacheDir}
	if err := s.patch(s.configPath, patch); err != nil {
		return nil, fmt.Errorf("set storage config: persist: %w", err)
	}
	persisted, err := s.readPaths(s.configPath)
	if err != nil {
		return nil, fmt.Errorf("set storage config: reload: %w", err)
	}
	resp := s.buildResponse(ctx, persisted)
	s.logger.Info("storage config updated",
		"pool_dir", persisted.GroupPoolDir,
		"cache_dir", persisted.StreamCacheDir,
		"restart_required", resp.GetRestartRequired(),
	)
	return &pbv1.SetStorageConfigResponse{Config: resp, Persisted: true, Warnings: resp.GetWarnings()}, nil
}

// AcceptRelocation records the configured roots as the new observed layout.
func (s *StorageConfigService) AcceptRelocation(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	configured, err := s.readPaths(s.configPath)
	if err != nil {
		return err
	}
	pool := configured.GroupPoolDir
	if pool == "" {
		pool = s.defaultPoolDir()
	}
	cache := configured.StreamCacheDir
	if cache == "" {
		cache = s.defaultCacheDir()
	}
	if s.repo == nil {
		return fmt.Errorf("accept storage relocation: repository is required")
	}
	rec := StorageLayoutRecord{
		StoreUUID: s.storeUUID,
		PoolDir:   filepath.Clean(pool),
		CacheDir:  filepath.Clean(cache),
	}
	// Preserve the observed unified-library root: relocating pool/cache must never erase
	// library_dir from the singleton layout row.
	layout, lerr := s.repo.GetStorageLayout(ctxBackground())
	if lerr == nil {
		rec.LibraryDir = layout.LibraryDir
	} else if !errors.Is(lerr, ErrNotFound) {
		return fmt.Errorf("accept storage relocation: load layout: %w", lerr)
	}
	return s.repo.UpsertStorageLayout(ctxBackground(), rec)
}

// ctxBackground is a tiny indirection so validation helpers do not require a caller context.
func ctxBackground() context.Context { return context.Background() }
