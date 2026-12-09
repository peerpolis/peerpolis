package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/fsutil"
)

const (
	// DefaultGCInterval is the default background storage GC cadence.
	DefaultGCInterval = 30 * time.Minute
	// DefaultSeedboxGCInterval is the background GC cadence used in HeadlessSeedbox mode.
	DefaultSeedboxGCInterval = 15 * time.Minute
	// DefaultGCGracePeriod protects freshly created in-flight files from being treated as orphans.
	DefaultGCGracePeriod = 5 * time.Minute
)

// StreamCacheCleaner drops idle/expired in-memory stream_cache swarms before disk orphan sweeping.
type StreamCacheCleaner interface {
	CleanStreamCache(ctx context.Context, maxAge time.Duration, maxBytes uint64) (reclaimedBytes uint64, evictedSwarms int, err error)
}

// ActiveStorageSnapshot captures currently active in-memory storage paths and dedup blobs
// owned by SwarmEngine / DedupStore that StorageGC must never unlink.
type ActiveStorageSnapshot struct {
	ActiveStreamDirs []string
	ActivePoolDirs   []string
	ActiveDedupRoots []string
}

// ActiveStorageTracker provides live active-writer/streamer state to prevent GC races.
type ActiveStorageTracker interface {
	ActiveStorageSnapshot() ActiveStorageSnapshot
	IsDedupBlobActive(piecesRootHex string) bool
}

// GCConfig configures background and on-demand StorageGC behavior.
type GCConfig struct {
	GroupPoolDir   string
	StreamCacheDir string
	// ManifestsDir is the signed-manifest store root. The M30.1 staging audit uses
	// it to reclaim orphaned .metainfo-*.tmp files; GC itself never sweeps it.
	ManifestsDir string
	// LibraryDir is the unified content library root. GC never sweeps the library and
	// skips any managed sweep root it overlaps (Milestone 19).
	LibraryDir          string
	StreamCacheMaxAge   time.Duration
	StreamCacheMaxBytes uint64
	GracePeriod         time.Duration
	DisableGracePeriod  bool
	Interval            time.Duration
	Cleaner             StreamCacheCleaner
	Tracker             ActiveStorageTracker
	// StoreUUID and RequireMarker gate every sweep on the .peerpolis-storage ownership
	// marker so a misconfigured root can never be garbage-collected (Milestone 12).
	StoreUUID     string
	RequireMarker bool
	Clock         func() time.Time
	Logger        *slog.Logger
}

// GCResult summarizes a single storage garbage collection run.
type GCResult struct {
	CompletedAt      int64
	ReclaimedBytes   uint64
	ReclaimedFiles   uint32
	StreamCacheBytes uint64
	// DebridSpillBytes is the allocated portion of StreamCacheBytes held by Debrid
	// per-torrent sparse spill files (M28.1).
	DebridSpillBytes uint64
	GroupPoolBytes   uint64
}

// StorageGC scans storage/stream_cache/ and storage/group_pool/ to reclaim expired cache blocks
// and orphaned/unreferenced files without touching ShareMounts, USER_PIN, SELF_BACKUP, or active leases.
type StorageGC struct {
	repo                *Repository
	groupPoolDir        string
	streamCacheDir      string
	libraryDir          string
	manifestsDir        string
	streamCacheMaxAge   time.Duration
	streamCacheMaxBytes uint64
	gracePeriod         time.Duration
	interval            time.Duration
	cleaner             StreamCacheCleaner
	tracker             ActiveStorageTracker
	storeUUID           string
	requireMarker       bool
	clock               func() time.Time
	logger              *slog.Logger

	runMu sync.Mutex

	auditMu        sync.Mutex
	auditStatsMu   sync.RWMutex
	lastAuditStats AuditStats
	hasAuditStats  bool
}

// NewStorageGC creates a race-safe StorageGC bound to repo and the PeerPolis storage directories.
func NewStorageGC(repo *Repository, cfg GCConfig) (*StorageGC, error) {
	if repo == nil {
		return nil, errors.New("new storage gc: repository is required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultGCInterval
	}
	grace := cfg.GracePeriod
	if cfg.DisableGracePeriod {
		grace = 0
	} else if grace <= 0 {
		grace = DefaultGCGracePeriod
	}

	var poolDir, cacheDir string
	if strings.TrimSpace(cfg.GroupPoolDir) != "" {
		if abs, err := filepath.Abs(cfg.GroupPoolDir); err == nil {
			poolDir = filepath.Clean(abs)
		} else {
			poolDir = filepath.Clean(cfg.GroupPoolDir)
		}
	}
	if strings.TrimSpace(cfg.StreamCacheDir) != "" {
		if abs, err := filepath.Abs(cfg.StreamCacheDir); err == nil {
			cacheDir = filepath.Clean(abs)
		} else {
			cacheDir = filepath.Clean(cfg.StreamCacheDir)
		}
	}
	var libraryDir string
	if strings.TrimSpace(cfg.LibraryDir) != "" {
		libraryDir = cleanAbsPath(cfg.LibraryDir)
	}
	var manifestsDir string
	if strings.TrimSpace(cfg.ManifestsDir) != "" {
		manifestsDir = cleanAbsPath(cfg.ManifestsDir)
	}

	return &StorageGC{
		repo:                repo,
		groupPoolDir:        poolDir,
		streamCacheDir:      cacheDir,
		libraryDir:          libraryDir,
		manifestsDir:        manifestsDir,
		streamCacheMaxAge:   cfg.StreamCacheMaxAge,
		streamCacheMaxBytes: cfg.StreamCacheMaxBytes,
		gracePeriod:         grace,
		interval:            interval,
		cleaner:             cfg.Cleaner,
		tracker:             cfg.Tracker,
		storeUUID:           cfg.StoreUUID,
		requireMarker:       cfg.RequireMarker,
		clock:               clock,
		logger:              logger,
	}, nil
}

// Run periodically runs storage garbage collection until ctx is canceled.
func (g *StorageGC) Run(ctx context.Context) error {
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			res, err := g.RunOnce(ctx, false)
			if err != nil && !errors.Is(err, context.Canceled) {
				g.logger.Warn("background storage gc failed", "err", err)
				continue
			}
			if res != nil && res.ReclaimedBytes > 0 {
				g.logger.Info("background storage gc completed",
					"reclaimed_bytes", res.ReclaimedBytes,
					"reclaimed_files", res.ReclaimedFiles,
					"stream_cache_bytes", res.StreamCacheBytes,
					"debrid_spill_bytes", res.DebridSpillBytes,
					"group_pool_bytes", res.GroupPoolBytes,
				)
			}
		}
	}
}

// DiskUsage returns current on-disk byte usage for stream_cache/ and group_pool/.
// stream_cache/ is measured with allocated bytes because it contains the Debrid
// per-torrent spill files, which are sparse: their apparent size can be orders of
// magnitude larger than what they occupy (M28.1).
func (g *StorageGC) DiskUsage() (streamCacheBytes, groupPoolBytes uint64) {
	if g == nil {
		return 0, 0
	}
	return fsutil.AllocatedDirBytes(g.streamCacheDir), DirSizeBytes(g.groupPoolDir)
}

// DebridSpillBytes reports the allocated bytes of every Debrid per-torrent spill file
// under stream_cache/debrid/<info_hash>/data.spill. It is a breakdown of DiskUsage,
// never an addition to it.
func (g *StorageGC) DebridSpillBytes() uint64 {
	if g == nil || strings.TrimSpace(g.streamCacheDir) == "" {
		return 0
	}
	paths, err := filepath.Glob(filepath.Join(g.streamCacheDir, "debrid", "*", "data.spill"))
	if err != nil {
		return 0
	}
	var total uint64
	for _, path := range paths {
		total += fsutil.AllocatedFileBytes(path)
	}
	return total
}

// AuditStaging runs one Core M30.1 staging/temporary-file audit. Empty option
// roots fall back to the GC's configured roots; share mounts are loaded from the
// repository unless the caller supplies them explicitly. The last completed run
// is retained for the diagnostics gauges (LastAuditStats).
func (g *StorageGC) AuditStaging(ctx context.Context, opts AuditOptions) (AuditReport, error) {
	if g == nil {
		return AuditReport{}, errors.New("audit staging: storage gc is nil")
	}

	g.auditMu.Lock()
	defer g.auditMu.Unlock()

	if opts.Clock == nil {
		opts.Clock = g.clock
	}
	if opts.Tracker == nil {
		opts.Tracker = g.tracker
	}
	if opts.StreamCacheDir == "" {
		opts.StreamCacheDir = g.streamCacheDir
	}
	if opts.GroupPoolDir == "" {
		opts.GroupPoolDir = g.groupPoolDir
	}
	if opts.LibraryDir == "" {
		opts.LibraryDir = g.libraryDir
	}
	if opts.ManifestsDir == "" {
		opts.ManifestsDir = g.manifestsDir
	}
	if opts.ShareMounts == nil && g.repo != nil {
		mounts, err := g.repo.ListShareMounts(ctx, "")
		if err != nil {
			return AuditReport{}, fmt.Errorf("audit staging: list share mounts: %w", err)
		}
		for _, mount := range mounts {
			if strings.TrimSpace(mount.LocalPath) != "" {
				opts.ShareMounts = append(opts.ShareMounts, mount.LocalPath)
			}
		}
	}

	report, err := AuditStaging(ctx, opts)
	if report.CompletedAt != 0 {
		g.auditStatsMu.Lock()
		g.lastAuditStats = AuditStats{
			CompletedAt:    report.CompletedAt,
			OrphanFiles:    report.OrphanFiles,
			OrphanBytes:    report.OrphanBytes,
			ReclaimedFiles: report.ReclaimedFiles,
			ReclaimedBytes: report.ReclaimedBytes,
		}
		g.hasAuditStats = true
		g.auditStatsMu.Unlock()
	}
	return report, err
}

// LastAuditStats returns the compact result of the last completed staging audit.
func (g *StorageGC) LastAuditStats() (AuditStats, bool) {
	if g == nil {
		return AuditStats{}, false
	}
	g.auditStatsMu.RLock()
	defer g.auditStatsMu.RUnlock()
	return g.lastAuditStats, g.hasAuditStats
}

// RunOnce executes a single garbage collection pass. When dryRun is true, reclaimable bytes and
// files are counted without unlinking files or mutating persisted telemetry.
func (g *StorageGC) RunOnce(ctx context.Context, dryRun bool) (*GCResult, error) {
	g.runMu.Lock()
	defer g.runMu.Unlock()

	now := g.clock().UTC()
	var (
		reclaimedBytes uint64
		reclaimedFiles uint32
		errs           []error
	)

	// 1. Evict idle/expired active stream_cache swarms cleanly under SwarmEngine's reader lock first.
	if !dryRun && g.cleaner != nil {
		evictedBytes, evictedSwarms, cerr := g.cleaner.CleanStreamCache(ctx, g.streamCacheMaxAge, g.streamCacheMaxBytes)
		if cerr != nil {
			errs = append(errs, fmt.Errorf("clean active stream cache: %w", cerr))
		}
		reclaimedBytes += evictedBytes
		if evictedSwarms > 0 {
			reclaimedFiles += uint32(evictedSwarms)
		}
	}

	// 2. Snapshot protected leases, ShareMounts, and active SwarmEngine / DedupStore state.
	leases, err := g.repo.ListStorageLeases(ctx, "", -1)
	if err != nil {
		return nil, fmt.Errorf("storage gc: list storage leases: %w", err)
	}
	mounts, err := g.repo.ListShareMounts(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("storage gc: list share mounts: %w", err)
	}

	protectedPaths := make(map[string]struct{}, len(leases)+len(mounts))
	protectedRoots := make(map[string]struct{}, len(leases))
	protectedDirs := make([]string, 0, len(mounts))

	for _, m := range mounts {
		if m.LocalPath != "" {
			cleanMount := cleanAbsPath(m.LocalPath)
			protectedPaths[cleanMount] = struct{}{}
			protectedDirs = append(protectedDirs, cleanMount)
		}
	}
	for _, l := range leases {
		if l.LocalDiskPath != "" {
			cleanLeasePath := cleanAbsPath(l.LocalDiskPath)
			protectedPaths[cleanLeasePath] = struct{}{}
			// If a lease path points to a directory (e.g. manifest with 0 explicit file entries),
			// protect the entire subtree.
			if st, serr := os.Stat(cleanLeasePath); serr == nil && st.IsDir() {
				protectedDirs = append(protectedDirs, cleanLeasePath)
			}
		}
		if len(l.PiecesRoot) > 0 {
			protectedRoots[strings.ToLower(hex.EncodeToString(l.PiecesRoot))] = struct{}{}
		}
	}
	// Reference-mode leases seed an existing library file in place. Protect the exact file and
	// the whole library root so GC can never unlink library content (Milestone 19).
	if g.libraryDir != "" {
		protectedDirs = append(protectedDirs, g.libraryDir)
	}
	for _, l := range leases {
		if l.Mode != LeaseModeReference || l.LocalDiskPath == "" {
			continue
		}
		cleanRefPath := cleanAbsPath(l.LocalDiskPath)
		protectedPaths[cleanRefPath] = struct{}{}
		if st, serr := os.Stat(cleanRefPath); serr == nil && st.IsDir() {
			protectedDirs = append(protectedDirs, cleanRefPath)
		}
	}

	// A library root inside a managed sweep root is protected per-path (see protectedDirs);
	// a sweep root inside (or equal to) the library root would delete library content, so that
	// sweep is skipped entirely.
	skipStreamCache := g.sweepRootInsideLibrary(g.streamCacheDir)
	skipGroupPool := g.sweepRootInsideLibrary(g.groupPoolDir)
	if skipStreamCache {
		g.logger.Warn("storage gc: stream_cache root is inside the library root, skipping sweep",
			"library_dir", g.libraryDir, "stream_cache_dir", g.streamCacheDir)
	}
	if skipGroupPool {
		g.logger.Warn("storage gc: group_pool root is inside the library root, skipping sweep",
			"library_dir", g.libraryDir, "group_pool_dir", g.groupPoolDir)
	}
	if g.libraryDir != "" && dirsOverlap(g.streamCacheDir, g.libraryDir) && !skipStreamCache {
		g.logger.Warn("storage gc: library root is inside stream_cache root; its subtree is protected",
			"library_dir", g.libraryDir, "stream_cache_dir", g.streamCacheDir)
	}
	if g.libraryDir != "" && dirsOverlap(g.groupPoolDir, g.libraryDir) && !skipGroupPool {
		g.logger.Warn("storage gc: library root is inside group_pool root; its subtree is protected",
			"library_dir", g.libraryDir, "group_pool_dir", g.groupPoolDir)
	}

	var (
		activeStreamDirs []string
		activePoolDirs   []string
		activeDedupRoots = make(map[string]struct{})
	)
	if g.tracker != nil {
		snap := g.tracker.ActiveStorageSnapshot()
		for _, d := range snap.ActiveStreamDirs {
			if d != "" {
				activeStreamDirs = append(activeStreamDirs, cleanAbsPath(d))
			}
		}
		for _, d := range snap.ActivePoolDirs {
			if d != "" {
				activePoolDirs = append(activePoolDirs, cleanAbsPath(d))
			}
		}
		for _, r := range snap.ActiveDedupRoots {
			if r != "" {
				activeDedupRoots[strings.ToLower(r)] = struct{}{}
			}
		}
	}

	// 3. Sweep orphaned / expired files in storage/stream_cache/.
	if g.streamCacheDir != "" && !skipStreamCache {
		rb, rf, serr := g.sweepStreamCache(ctx, now, dryRun, activeStreamDirs, protectedDirs, protectedPaths)
		reclaimedBytes += rb
		reclaimedFiles += rf
		if serr != nil {
			errs = append(errs, serr)
		}
	}

	// 4. Sweep orphaned / unreferenced files in storage/group_pool/.
	if g.groupPoolDir != "" && !skipGroupPool {
		rb, rf, perr := g.sweepGroupPool(ctx, now, dryRun, activePoolDirs, activeDedupRoots, protectedDirs, protectedPaths, protectedRoots)
		reclaimedBytes += rb
		reclaimedFiles += rf
		if perr != nil {
			errs = append(errs, perr)
		}
	}

	streamBytes := fsutil.AllocatedDirBytes(g.streamCacheDir)
	poolBytes := DirSizeBytes(g.groupPoolDir)
	completedAt := g.clock().UTC().Unix()

	if !dryRun {
		if rerr := g.repo.RecordGCRun(ctx, completedAt, reclaimedBytes, reclaimedFiles); rerr != nil {
			errs = append(errs, fmt.Errorf("record gc telemetry: %w", rerr))
		}
	}

	return &GCResult{
		CompletedAt:      completedAt,
		ReclaimedBytes:   reclaimedBytes,
		ReclaimedFiles:   reclaimedFiles,
		StreamCacheBytes: streamBytes,
		DebridSpillBytes: g.DebridSpillBytes(),
		GroupPoolBytes:   poolBytes,
	}, errors.Join(errs...)
}

func (g *StorageGC) sweepStreamCache(
	ctx context.Context,
	now time.Time,
	dryRun bool,
	activeStreamDirs []string,
	protectedDirs []string,
	protectedPaths map[string]struct{},
) (uint64, uint32, error) {
	if g.requireMarker {
		if err := VerifyManagedRoot(g.streamCacheDir, g.storeUUID); err != nil {
			return 0, 0, fmt.Errorf("stream_cache sweep refused: %w", err)
		}
	}
	if _, err := os.Stat(g.streamCacheDir); errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}

	var (
		reclaimedBytes uint64
		reclaimedFiles uint32
		errs           []error
	)

	walkErr := filepath.WalkDir(g.streamCacheDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}

		cleanPath := cleanAbsPath(path)
		if !isStrictSubpath(g.streamCacheDir, cleanPath) {
			return nil
		}
		// Never reclaim the daemon-owned ownership marker.
		if cleanPath == StorageMarkerPath(g.streamCacheDir) {
			return nil
		}
		if _, prot := protectedPaths[cleanPath]; prot || isWithinAnyDir(cleanPath, protectedDirs) {
			return nil
		}
		if isWithinAnyDir(cleanPath, activeStreamDirs) {
			return nil
		}

		info, ierr := d.Info()
		if ierr != nil {
			if errors.Is(ierr, os.ErrNotExist) {
				return nil
			}
			return nil
		}
		if g.gracePeriod > 0 && now.Sub(info.ModTime()) < g.gracePeriod {
			return nil
		}

		// Re-check live active stream directories immediately before unlinking to prevent races.
		if !dryRun && g.tracker != nil {
			live := g.tracker.ActiveStorageSnapshot()
			if isWithinAnyDir(cleanPath, cleanPaths(live.ActiveStreamDirs)) {
				return nil
			}
		}

		size := uint64(max(info.Size(), 0))
		if !dryRun {
			if rerr := os.Remove(cleanPath); rerr != nil {
				if errors.Is(rerr, os.ErrNotExist) {
					return nil
				}
				errs = append(errs, fmt.Errorf("remove stream_cache orphan %q: %w", cleanPath, rerr))
				return nil
			}
		}
		reclaimedBytes += size
		reclaimedFiles++
		return nil
	})
	if walkErr != nil {
		errs = append(errs, fmt.Errorf("walk stream_cache: %w", walkErr))
	}

	if !dryRun {
		pruneEmptyDirs(g.streamCacheDir, map[string]struct{}{
			g.streamCacheDir: {},
		}, g.libraryPruneDirs())
	}
	return reclaimedBytes, reclaimedFiles, errors.Join(errs...)
}

func (g *StorageGC) sweepGroupPool(
	ctx context.Context,
	now time.Time,
	dryRun bool,
	activePoolDirs []string,
	activeDedupRoots map[string]struct{},
	protectedDirs []string,
	protectedPaths map[string]struct{},
	protectedRoots map[string]struct{},
) (uint64, uint32, error) {
	if g.requireMarker {
		if err := VerifyManagedRoot(g.groupPoolDir, g.storeUUID); err != nil {
			return 0, 0, fmt.Errorf("group_pool sweep refused: %w", err)
		}
	}
	if _, err := os.Stat(g.groupPoolDir); errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}

	dedupDir := filepath.Join(g.groupPoolDir, ".dedup")

	var (
		reclaimedBytes uint64
		reclaimedFiles uint32
		errs           []error
	)

	walkErr := filepath.WalkDir(g.groupPoolDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}

		cleanPath := cleanAbsPath(path)
		if !isStrictSubpath(g.groupPoolDir, cleanPath) {
			return nil
		}
		// Never reclaim the daemon-owned ownership marker.
		if cleanPath == StorageMarkerPath(g.groupPoolDir) {
			return nil
		}
		// Never touch protected ShareMounts, USER_PIN, SELF_BACKUP, or active lease disk paths.
		if _, prot := protectedPaths[cleanPath]; prot || isWithinAnyDir(cleanPath, protectedDirs) {
			return nil
		}
		if isWithinAnyDir(cleanPath, activePoolDirs) {
			return nil
		}

		// Handle deduplicated .dedup/<aa>/<pieces_root_hex>.blob files with reference re-checks.
		var dedupRootHex string
		if isStrictSubpath(dedupDir, cleanPath) {
			base := filepath.Base(cleanPath)
			if strings.HasSuffix(base, ".blob") {
				cand := strings.ToLower(strings.TrimSuffix(base, ".blob"))
				if len(cand) == 64 {
					if _, decErr := hex.DecodeString(cand); decErr == nil {
						dedupRootHex = cand
					}
				}
			}
			if dedupRootHex != "" {
				if _, ok := protectedRoots[dedupRootHex]; ok {
					return nil
				}
				if _, ok := activeDedupRoots[dedupRootHex]; ok {
					return nil
				}
				if g.tracker != nil && g.tracker.IsDedupBlobActive(dedupRootHex) {
					return nil
				}
			}
		}

		info, ierr := d.Info()
		if ierr != nil {
			if errors.Is(ierr, os.ErrNotExist) {
				return nil
			}
			return nil
		}
		if g.gracePeriod > 0 && now.Sub(info.ModTime()) < g.gracePeriod {
			return nil
		}

		// Final TOCTOU safety checks against live state and SQLite before deleting.
		if !dryRun {
			if dedupRootHex != "" {
				if g.tracker != nil && g.tracker.IsDedupBlobActive(dedupRootHex) {
					return nil
				}
				if rootBytes, derr := hex.DecodeString(dedupRootHex); derr == nil {
					if refs, rerr := g.repo.CountPiecesRootReferences(ctx, rootBytes); rerr != nil || refs > 0 {
						return nil
					}
				}
			} else if g.tracker != nil {
				live := g.tracker.ActiveStorageSnapshot()
				if isWithinAnyDir(cleanPath, cleanPaths(live.ActivePoolDirs)) {
					return nil
				}
			}
		}

		size := uint64(max(info.Size(), 0))
		if !dryRun {
			if rerr := os.Remove(cleanPath); rerr != nil {
				if errors.Is(rerr, os.ErrNotExist) {
					return nil
				}
				errs = append(errs, fmt.Errorf("remove group_pool orphan %q: %w", cleanPath, rerr))
				return nil
			}
		}
		reclaimedBytes += size
		reclaimedFiles++
		return nil
	})
	if walkErr != nil {
		errs = append(errs, fmt.Errorf("walk group_pool: %w", walkErr))
	}

	if !dryRun {
		pruneEmptyDirs(g.groupPoolDir, map[string]struct{}{
			g.groupPoolDir: {},
			dedupDir:       {},
		}, g.libraryPruneDirs())
	}

	return reclaimedBytes, reclaimedFiles, errors.Join(errs...)
}

// DirSizeBytes computes the total regular-file byte size under dir, returning 0 if dir is empty or absent.
func DirSizeBytes(dir string) uint64 {
	if strings.TrimSpace(dir) == "" {
		return 0
	}
	var total uint64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		if info, ierr := d.Info(); ierr == nil && info.Size() > 0 {
			total += uint64(info.Size())
		}
		return nil
	})
	return total
}

func cleanAbsPath(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	return filepath.Clean(abs)
}

func cleanPaths(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		if p != "" {
			out = append(out, cleanAbsPath(p))
		}
	}
	return out
}

func isStrictSubpath(root, candidate string) bool {
	if root == "" || candidate == "" {
		return false
	}
	cleanRoot := cleanAbsPath(root)
	cleanCand := cleanAbsPath(candidate)
	if cleanRoot == cleanCand {
		return false
	}
	rel, err := filepath.Rel(cleanRoot, cleanCand)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func isWithinOrEqualDir(root, candidate string) bool {
	if root == "" || candidate == "" {
		return false
	}
	cleanRoot := cleanAbsPath(root)
	cleanCand := cleanAbsPath(candidate)
	if cleanRoot == cleanCand {
		return true
	}
	return isStrictSubpath(cleanRoot, cleanCand)
}

// dirsOverlap reports whether a and b are equal or one contains the other.
func dirsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	return isWithinOrEqualDir(a, b) || isWithinOrEqualDir(b, a)
}

// sweepRootInsideLibrary reports whether sweepRoot is equal to or inside the library root,
// where sweeping could unlink in-place library content.
func (g *StorageGC) sweepRootInsideLibrary(sweepRoot string) bool {
	if g.libraryDir == "" || sweepRoot == "" {
		return false
	}
	return isWithinOrEqualDir(g.libraryDir, sweepRoot)
}

// libraryPruneDirs lists directories whose empty subtrees must never be pruned.
func (g *StorageGC) libraryPruneDirs() []string {
	if g.libraryDir == "" {
		return nil
	}
	return []string{g.libraryDir}
}

func isWithinAnyDir(candidate string, dirs []string) bool {
	for _, d := range dirs {
		if isWithinOrEqualDir(d, candidate) {
			return true
		}
	}
	return false
}

func pruneEmptyDirs(root string, keep map[string]struct{}, protected []string) {
	if root == "" {
		return
	}
	var dirs []string
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		dirs = append(dirs, cleanAbsPath(path))
		return nil
	})
	// Deepest directories first so newly emptied parents are pruned in one pass.
	sort.Slice(dirs, func(i, j int) bool {
		return len(dirs[i]) > len(dirs[j])
	})
	for _, d := range dirs {
		if _, kept := keep[d]; kept {
			continue
		}
		if isWithinAnyDir(d, protected) {
			continue
		}
		entries, err := os.ReadDir(d)
		if err == nil && len(entries) == 0 {
			_ = os.Remove(d)
		}
	}
}
