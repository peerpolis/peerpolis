package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/fsutil"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// DefaultIntegrityAuditInterval is the default background Merkle integrity audit cadence.
	DefaultIntegrityAuditInterval = 6 * time.Hour
	// DefaultSeedboxIntegrityAuditInterval is the audit cadence in HeadlessSeedbox mode.
	DefaultSeedboxIntegrityAuditInterval = 2 * time.Hour

	bep52BlockSize = merkle.BlockSize // 16 KiB
)

// SwarmRepairBridge decouples IntegrityAuditor from internal/data and internal/control so corrupted
// group_pool / stream_cache chunks can be marked dirty and repaired from healthy group peers.
type SwarmRepairBridge interface {
	// RepairPoolFile marks corrupted pieces dirty in DedupStore / SwarmEngine, re-verifies against
	// BEP 52 piece hashes, pulls clean chunks from healthy group peers, and waits for completion.
	RepairPoolFile(ctx context.Context, groupID string, infoHashV2 []byte, piecesRoot []byte) error
	// HandleCorruptedStreamCache repairs an active stream_cache swarm or evicts a corrupted idle copy.
	HandleCorruptedStreamCache(ctx context.Context, groupID string, infoHashV2 []byte, localPath string) (repaired bool, err error)
}

// IntegrityAuditConfig configures periodic and on-demand BEP 52 Merkle integrity audits.
type IntegrityAuditConfig struct {
	GroupPoolDir   string
	StreamCacheDir string
	ManifestsDir   string
	Interval       time.Duration
	RepairBridge   SwarmRepairBridge
	Clock          func() time.Time
	Logger         *slog.Logger
}

// IntegrityAuditResult summarizes a single integrity audit pass.
type IntegrityAuditResult struct {
	CompletedAt        int64
	FilesChecked       uint64
	ChunksChecked      uint64
	CorruptedChunks    uint64
	RepairedChunks     uint64
	UnrepairableChunks uint64
}

// IntegrityAuditor verifies stored group_pool/ and stream_cache/ files directly from disk against
// signed ContentManifest BEP 52 Merkle roots and piece layers, triggering automated re-fetch
// self-healing from healthy group peers when local corruption is detected.
type IntegrityAuditor struct {
	repo           *Repository
	groupPoolDir   string
	streamCacheDir string
	manifestsDir   string
	interval       time.Duration
	repairBridge   SwarmRepairBridge
	clock          func() time.Time
	logger         *slog.Logger

	runMu sync.Mutex
}

// NewIntegrityAuditor constructs an IntegrityAuditor bound to repo and storage directories.
func NewIntegrityAuditor(repo *Repository, cfg IntegrityAuditConfig) (*IntegrityAuditor, error) {
	if repo == nil {
		return nil, errors.New("new integrity auditor: repository is required")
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
		interval = DefaultIntegrityAuditInterval
	}

	var poolDir, cacheDir, manifestsDir string
	if strings.TrimSpace(cfg.GroupPoolDir) != "" {
		poolDir = cleanAbsPath(cfg.GroupPoolDir)
	}
	if strings.TrimSpace(cfg.StreamCacheDir) != "" {
		cacheDir = cleanAbsPath(cfg.StreamCacheDir)
	}
	if strings.TrimSpace(cfg.ManifestsDir) != "" {
		manifestsDir = cleanAbsPath(cfg.ManifestsDir)
	}

	return &IntegrityAuditor{
		repo:           repo,
		groupPoolDir:   poolDir,
		streamCacheDir: cacheDir,
		manifestsDir:   manifestsDir,
		interval:       interval,
		repairBridge:   cfg.RepairBridge,
		clock:          clock,
		logger:         logger,
	}, nil
}

// Run periodically executes full integrity audits (with self-heal enabled) until ctx is canceled.
func (a *IntegrityAuditor) Run(ctx context.Context) error {
	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			res, err := a.RunOnce(ctx, "", true)
			if err != nil && !errors.Is(err, context.Canceled) {
				a.logger.Warn("periodic integrity audit failed", "err", err)
				continue
			}
			if res != nil && res.CorruptedChunks > 0 {
				a.logger.Warn("periodic integrity audit detected corruption",
					"files_checked", res.FilesChecked,
					"corrupted_chunks", res.CorruptedChunks,
					"repaired_chunks", res.RepairedChunks,
					"unrepairable_chunks", res.UnrepairableChunks,
				)
			}
		}
	}
}

// RunOnce scans group_pool/ leases and group stream_cache/ files (optionally filtered to groupID)
// against signed ContentManifest BEP 52 Merkle roots/piece layers. When repair is true, corrupted
// chunks trigger automated re-fetch/self-heal via SwarmRepairBridge and are re-verified from disk.
func (a *IntegrityAuditor) RunOnce(ctx context.Context, groupID string, repair bool) (*IntegrityAuditResult, error) {
	a.runMu.Lock()
	defer a.runMu.Unlock()

	res := &IntegrityAuditResult{}
	var errs []error

	// Cache loaded .torrent piece layers per infoHashV2Hex for the duration of this pass.
	pieceLayersCache := make(map[string]map[string][]byte)
	loadPieceLayer := func(infoHashV2, piecesRoot []byte) []byte {
		if a.manifestsDir == "" || len(infoHashV2) != sha256.Size || len(piecesRoot) != sha256.Size {
			return nil
		}
		ihHex := hex.EncodeToString(infoHashV2)
		layers, loaded := pieceLayersCache[ihHex]
		if !loaded {
			layers = loadTorrentPieceLayers(filepath.Join(a.manifestsDir, ihHex+".torrent"))
			pieceLayersCache[ihHex] = layers
		}
		if layers == nil {
			return nil
		}
		return layers[string(piecesRoot)]
	}

	// 1. Audit group_pool/ storage leases (never mutating read-only ShareMounts).
	leases, err := a.repo.ListStorageLeases(ctx, strings.TrimSpace(groupID), -1)
	if err != nil {
		return nil, fmt.Errorf("integrity audit: list storage leases: %w", err)
	}

	auditedKeys := make(map[string]struct{}, len(leases))
	for _, lease := range leases {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if len(lease.InfoHashV2) != sha256.Size || len(lease.PiecesRoot) != sha256.Size || lease.LocalDiskPath == "" {
			continue
		}
		diskPath := cleanAbsPath(lease.LocalDiskPath)
		if a.groupPoolDir != "" && !isStrictSubpath(a.groupPoolDir, diskPath) {
			// Strictly skip user-owned ShareMount paths outside group_pool/.
			continue
		}

		dedupKey := lease.GroupID + "|" + hex.EncodeToString(lease.InfoHashV2) + "|" + hex.EncodeToString(lease.PiecesRoot) + "|" + diskPath
		if _, seen := auditedKeys[dedupKey]; seen {
			continue
		}
		auditedKeys[dedupKey] = struct{}{}

		manifest, merr := a.repo.GetManifestByInfoHash(ctx, lease.GroupID, lease.InfoHashV2)
		if merr != nil {
			a.logger.Debug("integrity audit: manifest unavailable for lease", "group_id", lease.GroupID, "lease_id", lease.LeaseID, "err", merr)
			continue
		}
		if verr := ppcrypto.VerifyContentManifest(manifest); verr != nil {
			a.logger.Warn("integrity audit: skipping manifest with invalid signature", "group_id", lease.GroupID, "manifest_id", manifest.ManifestId, "err", verr)
			continue
		}

		fe := findManifestFileByRoot(manifest, lease.PiecesRoot)
		if fe == nil || fe.SizeBytes == 0 {
			continue
		}

		pieceLayer := loadPieceLayer(lease.InfoHashV2, fe.PiecesRoot)
		checked, corrupted, verr := VerifyFileBEP52(ctx, diskPath, fe.SizeBytes, manifest.PieceLength, fe.PiecesRoot, pieceLayer)
		if verr != nil {
			errs = append(errs, fmt.Errorf("audit lease %s (%q): %w", lease.LeaseID, diskPath, verr))
			continue
		}
		res.FilesChecked++
		res.ChunksChecked += checked
		if corrupted == 0 {
			continue
		}

		res.CorruptedChunks += corrupted
		a.logger.Warn("integrity audit: detected corrupted group_pool file",
			"group_id", lease.GroupID,
			"path", diskPath,
			"pieces_root", hex.EncodeToString(fe.PiecesRoot),
			"corrupted_chunks", corrupted,
		)

		if !repair || a.repairBridge == nil {
			res.UnrepairableChunks += corrupted
			continue
		}

		if rerr := a.repairBridge.RepairPoolFile(ctx, lease.GroupID, lease.InfoHashV2, fe.PiecesRoot); rerr != nil {
			a.logger.Warn("integrity audit: self-heal repair failed",
				"group_id", lease.GroupID,
				"path", diskPath,
				"err", rerr,
			)
			res.UnrepairableChunks += corrupted
			errs = append(errs, fmt.Errorf("repair group_pool file %q: %w", diskPath, rerr))
			continue
		}

		// Re-verify directly from disk after self-heal to prove restoration succeeded.
		_, remainingCorrupted, revErr := VerifyFileBEP52(ctx, diskPath, fe.SizeBytes, manifest.PieceLength, fe.PiecesRoot, pieceLayer)
		if revErr != nil {
			res.UnrepairableChunks += corrupted
			errs = append(errs, fmt.Errorf("post-repair verify %q: %w", diskPath, revErr))
			continue
		}
		if remainingCorrupted == 0 {
			res.RepairedChunks += corrupted
			a.logger.Info("integrity audit: successfully self-healed corrupted file",
				"group_id", lease.GroupID,
				"path", diskPath,
				"repaired_chunks", corrupted,
			)
		} else {
			if corrupted > remainingCorrupted {
				res.RepairedChunks += corrupted - remainingCorrupted
			}
			res.UnrepairableChunks += remainingCorrupted
		}
	}

	// 2. Audit completed group files under storage/stream_cache/<group_id>/<info_hash_v2_hex>/.
	if a.streamCacheDir != "" {
		if scErr := a.auditStreamCache(ctx, strings.TrimSpace(groupID), repair, loadPieceLayer, res); scErr != nil {
			errs = append(errs, scErr)
		}
	}

	res.CompletedAt = a.clock().UTC().Unix()
	if rerr := a.repo.RecordIntegrityAuditRun(ctx, res.CompletedAt, res.CorruptedChunks, res.RepairedChunks, res.FilesChecked); rerr != nil {
		errs = append(errs, fmt.Errorf("record integrity audit telemetry: %w", rerr))
	}
	return res, errors.Join(errs...)
}

func (a *IntegrityAuditor) auditStreamCache(
	ctx context.Context,
	filterGroupID string,
	repair bool,
	loadPieceLayer func(infoHashV2, piecesRoot []byte) []byte,
	res *IntegrityAuditResult,
) error {
	groupDirs, err := os.ReadDir(a.streamCacheDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read stream_cache dir: %w", err)
	}

	var errs []error
	for _, gd := range groupDirs {
		if !gd.IsDir() {
			continue
		}
		gid := gd.Name()
		// External public streams do not have a signed PeerPolis ContentManifest in SQLite.
		if gid == "external" {
			continue
		}
		if filterGroupID != "" && gid != filterGroupID {
			continue
		}

		groupDirPath := filepath.Join(a.streamCacheDir, gid)
		hashDirs, herr := os.ReadDir(groupDirPath)
		if herr != nil {
			continue
		}
		for _, hd := range hashDirs {
			if !hd.IsDir() || len(hd.Name()) != 64 {
				continue
			}
			infoHashV2, derr := hex.DecodeString(hd.Name())
			if derr != nil || len(infoHashV2) != sha256.Size {
				continue
			}
			manifest, merr := a.repo.GetManifestByInfoHash(ctx, gid, infoHashV2)
			if merr != nil || ppcrypto.VerifyContentManifest(manifest) != nil {
				continue
			}

			swarmDir := filepath.Join(groupDirPath, hd.Name())
			_ = filepath.WalkDir(swarmDir, func(filePath string, d fs.DirEntry, werr error) error {
				if werr != nil || d.IsDir() || !d.Type().IsRegular() {
					return nil
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				rel, rerr := filepath.Rel(swarmDir, filePath)
				if rerr != nil {
					return nil
				}
				fe := findManifestFileByRelPath(manifest, path.Clean(filepath.ToSlash(rel)))
				if fe == nil || len(fe.PiecesRoot) != sha256.Size || fe.SizeBytes == 0 {
					return nil
				}
				info, ierr := d.Info()
				if ierr != nil || uint64(max(info.Size(), 0)) != fe.SizeBytes {
					// Skip partial/in-progress sparse stream caches to avoid false positives.
					return nil
				}

				pieceLayer := loadPieceLayer(infoHashV2, fe.PiecesRoot)
				checked, corrupted, verr := VerifyFileBEP52(ctx, filePath, fe.SizeBytes, manifest.PieceLength, fe.PiecesRoot, pieceLayer)
				if verr != nil {
					errs = append(errs, fmt.Errorf("audit stream_cache %q: %w", filePath, verr))
					return nil
				}
				res.FilesChecked++
				res.ChunksChecked += checked
				if corrupted == 0 {
					return nil
				}

				res.CorruptedChunks += corrupted
				if !repair || a.repairBridge == nil {
					res.UnrepairableChunks += corrupted
					return nil
				}

				repaired, cerr := a.repairBridge.HandleCorruptedStreamCache(ctx, gid, infoHashV2, filePath)
				if cerr != nil {
					errs = append(errs, fmt.Errorf("repair stream_cache %q: %w", filePath, cerr))
					res.UnrepairableChunks += corrupted
					return nil
				}
				if repaired {
					res.RepairedChunks += corrupted
				} else {
					res.UnrepairableChunks += corrupted
				}
				return nil
			})
		}
	}
	return errors.Join(errs...)
}

// VerifyFileBEP52 reads localPath fresh from disk and verifies its BEP 52 SHA-256 Merkle tree
// against expectedSize, pieceLength, expectedPiecesRoot, and optional expectedPieceLayer.
// Returns (chunksChecked, corruptedChunks, err) where err is only non-nil for context/IO failures
// unrelated to missing or truncated target files.
func VerifyFileBEP52(
	ctx context.Context,
	localPath string,
	expectedSize uint64,
	pieceLength uint32,
	expectedPiecesRoot []byte,
	expectedPieceLayer []byte,
) (chunksChecked uint64, corruptedChunks uint64, err error) {
	if len(expectedPiecesRoot) != sha256.Size {
		return 0, 0, fmt.Errorf("verify bep52: invalid expected pieces_root length %d", len(expectedPiecesRoot))
	}
	if expectedSize == 0 {
		return 0, 0, nil
	}
	if pieceLength < bep52BlockSize || (pieceLength&(pieceLength-1)) != 0 {
		pieceLength = bep52BlockSize
	}

	expectedPieces := (expectedSize + uint64(pieceLength) - 1) / uint64(pieceLength)
	if expectedPieces == 0 {
		expectedPieces = 1
	}

	f, openErr := os.Open(localPath)
	if openErr != nil {
		if errors.Is(openErr, os.ErrNotExist) {
			return expectedPieces, expectedPieces, nil
		}
		return 0, 0, fmt.Errorf("open %q: %w", localPath, openErr)
	}
	defer func() { _ = f.Close() }()

	st, statErr := f.Stat()
	if statErr != nil {
		return 0, 0, fmt.Errorf("stat %q: %w", localPath, statErr)
	}
	if uint64(max(st.Size(), 0)) != expectedSize {
		return expectedPieces, expectedPieces, nil
	}

	blocksPerPiece := int(pieceLength / bep52BlockSize)
	buf := make([]byte, bep52BlockSize)
	var allBlockHashes [][sha256.Size]byte

	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		n, rerr := io.ReadFull(f, buf)
		if n > 0 {
			allBlockHashes = append(allBlockHashes, sha256.Sum256(buf[:n]))
		}
		if rerr == io.EOF || errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
		if rerr != nil {
			return 0, 0, fmt.Errorf("read %q: %w", localPath, rerr)
		}
	}

	if expectedSize <= uint64(pieceLength) {
		actualRoot := merkle.RootWithPadHash(allBlockHashes, [sha256.Size]byte{})
		if !bytes.Equal(actualRoot[:], expectedPiecesRoot) {
			return 1, 1, nil
		}
		return 1, 0, nil
	}

	numPieces := (len(allBlockHashes) + blocksPerPiece - 1) / blocksPerPiece
	layerHashes := make([][sha256.Size]byte, numPieces)
	hasLayer := len(expectedPieceLayer) == numPieces*sha256.Size

	var badPieces uint64
	for p := 0; p < numPieces; p++ {
		start := p * blocksPerPiece
		end := start + blocksPerPiece
		if end > len(allBlockHashes) {
			end = len(allBlockHashes)
		}
		pieceBlocks := make([][sha256.Size]byte, blocksPerPiece)
		copy(pieceBlocks, allBlockHashes[start:end])
		layerHashes[p] = merkle.Root(pieceBlocks)

		if hasLayer {
			want := expectedPieceLayer[p*sha256.Size : (p+1)*sha256.Size]
			if !bytes.Equal(layerHashes[p][:], want) {
				badPieces++
			}
		}
	}

	actualRoot := merkle.RootWithPadHash(layerHashes, metainfo.HashForPiecePad(int64(pieceLength)))
	if !bytes.Equal(actualRoot[:], expectedPiecesRoot) && badPieces == 0 {
		badPieces = 1
	}
	return uint64(numPieces), badPieces, nil
}

func loadTorrentPieceLayers(torrentPath string) map[string][]byte {
	mi, err := metainfo.LoadFromFile(torrentPath)
	if err != nil || len(mi.PieceLayers) == 0 {
		return nil
	}
	out := make(map[string][]byte, len(mi.PieceLayers))
	for k, v := range mi.PieceLayers {
		out[k] = []byte(v)
	}
	return out
}

func findManifestFileByRoot(m *pbv1.ContentManifest, piecesRoot []byte) *pbv1.FileEntry {
	if m == nil {
		return nil
	}
	for _, f := range m.Files {
		if bytes.Equal(f.PiecesRoot, piecesRoot) {
			return f
		}
	}
	return nil
}

func findManifestFileByRelPath(m *pbv1.ContentManifest, relPOSIX string) *pbv1.FileEntry {
	if m == nil {
		return nil
	}
	clean := path.Clean(strings.TrimPrefix(relPOSIX, "/"))
	for _, f := range m.Files {
		fClean := path.Clean(strings.TrimPrefix(filepath.ToSlash(f.RelativePath), "/"))
		if fClean == clean || path.Base(fClean) == clean {
			return f
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Core M30.1: staging and temporary-file audit
// ---------------------------------------------------------------------------

const (
	// AuditOwnerStorage classifies peerpolis storage-root temporaries.
	AuditOwnerStorage = "storage"
	// AuditOwnerPromotion classifies library promotion staging temporaries.
	AuditOwnerPromotion = "promotion"
	// AuditOwnerMetainfo classifies manifests-directory temporaries.
	AuditOwnerMetainfo = "metainfo"
	// AuditOwnerDebridSpill classifies Debrid spill directories with no live stream.
	AuditOwnerDebridSpill = "debrid_spill"

	// maxAuditSamples bounds the report samples returned to clients (contract: max 50).
	maxAuditSamples = 50

	auditStorageTempPrefix   = ".peerpolis-storage-"
	auditPromotionTempPrefix = ".peerpolis-promote-"
	auditMetainfoTempPrefix  = ".metainfo-"
	auditTempSuffix          = ".tmp"
)

// AuditOptions configures one staging/temporary-file audit pass.
//
// Empty root fields fall back to the roots configured on StorageGC. A zero Grace
// selects DefaultGCGracePeriod. Tracker and ShareMounts are optional overrides;
// StorageGC fills them from its live tracker and the repository's share mounts.
type AuditOptions struct {
	Fix            bool
	Grace          time.Duration
	Tracker        ActiveStorageTracker
	ShareMounts    []string
	StreamCacheDir string
	GroupPoolDir   string
	LibraryDir     string
	ManifestsDir   string
	Clock          func() time.Time
}

// AuditSample is one bounded, path-free representative of an orphaned temporary.
type AuditSample struct {
	OwnerClass   string
	Bytes        uint64
	ModifiedUnix int64
}

// AuditReport summarizes one staging/temporary-file audit pass. Counters describe
// the orphans that were found; Reclaimed* describe what a Fix pass actually deleted.
type AuditReport struct {
	Fixed          bool
	CompletedAt    int64
	ScannedFiles   uint64
	OrphanFiles    uint64
	OrphanBytes    uint64
	ReclaimedFiles uint64
	ReclaimedBytes uint64
	Samples        []AuditSample
	Protected      []string
}

// AuditStats is the compact last-run view exposed to diagnostics gauges.
type AuditStats struct {
	CompletedAt    int64
	OrphanFiles    uint64
	OrphanBytes    uint64
	ReclaimedFiles uint64
	ReclaimedBytes uint64
}

type auditCandidate struct {
	path         string
	ownerClass   string
	bytes        uint64
	modifiedUnix int64
	isDir        bool
}

// AuditStaging scans the four owner locations, classifies orphaned staging
// temporaries and Debrid spill directories, and (when opts.Fix is true) deletes
// only the classified orphans that no active reader/swarm or ShareMount protects.
// It never follows symlinks.
func AuditStaging(ctx context.Context, opts AuditOptions) (AuditReport, error) {
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	grace := opts.Grace
	if grace <= 0 {
		grace = DefaultGCGracePeriod
	}

	report := AuditReport{Fixed: opts.Fix, CompletedAt: now.Unix()}
	streamDirs, poolDirs, dedupRoots := auditProtectionSnapshot(opts.Tracker)
	shareMounts := cleanPaths(opts.ShareMounts)
	protectedClasses := make(map[string]struct{})
	var candidates []auditCandidate
	var errs []error

	opts.StreamCacheDir = auditCleanRoot(opts.StreamCacheDir)
	opts.GroupPoolDir = auditCleanRoot(opts.GroupPoolDir)
	opts.LibraryDir = auditCleanRoot(opts.LibraryDir)
	opts.ManifestsDir = auditCleanRoot(opts.ManifestsDir)

	debridRoot := ""
	if opts.StreamCacheDir != "" {
		debridRoot = filepath.Join(opts.StreamCacheDir, "debrid")
	}

	for _, root := range auditUniqueRoots(
		opts.StreamCacheDir,
		opts.GroupPoolDir,
		opts.LibraryDir,
		opts.ManifestsDir,
	) {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		if _, statErr := os.Lstat(root); errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		walkErr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}

			cleanPath := cleanAbsPath(p)
			if d.IsDir() {
				if debridRoot == "" || cleanPath == debridRoot || filepath.Dir(cleanPath) != debridRoot {
					return nil
				}
				spillPath := filepath.Join(cleanPath, "data.spill")
				spillInfo, serr := os.Lstat(spillPath)
				if serr != nil || !spillInfo.Mode().IsRegular() {
					// Not a Debrid spill directory; keep walking normally.
					return nil
				}
				report.ScannedFiles++
				modified := spillInfo.ModTime()
				if dirInfo, ierr := d.Info(); ierr == nil && dirInfo.ModTime().After(modified) {
					modified = dirInfo.ModTime()
				}
				if grace > 0 && now.Sub(modified) < grace {
					return fs.SkipDir
				}
				if auditPathProtected(cleanPath, streamDirs, poolDirs, shareMounts, dedupRoots) {
					protectedClasses[AuditOwnerDebridSpill] = struct{}{}
					return fs.SkipDir
				}
				candidates = append(candidates, auditCandidate{
					path:         cleanPath,
					ownerClass:   AuditOwnerDebridSpill,
					bytes:        fsutil.AllocatedDirBytes(cleanPath),
					modifiedUnix: modified.Unix(),
					isDir:        true,
				})
				return fs.SkipDir
			}

			if !d.Type().IsRegular() {
				return nil
			}
			report.ScannedFiles++
			ownerClass := auditFileOwnerClass(cleanPath, opts)
			if ownerClass == "" {
				return nil
			}
			info, ierr := d.Info()
			if ierr != nil {
				if errors.Is(ierr, os.ErrNotExist) {
					return nil
				}
				return nil
			}
			modified := info.ModTime()
			if grace > 0 && now.Sub(modified) < grace {
				return nil
			}
			if auditPathProtected(cleanPath, streamDirs, poolDirs, shareMounts, dedupRoots) {
				protectedClasses[ownerClass] = struct{}{}
				return nil
			}
			candidates = append(candidates, auditCandidate{
				path:         cleanPath,
				ownerClass:   ownerClass,
				bytes:        uint64(max(info.Size(), 0)),
				modifiedUnix: modified.Unix(),
			})
			return nil
		})
		if walkErr != nil {
			if errors.Is(walkErr, context.Canceled) || errors.Is(walkErr, context.DeadlineExceeded) {
				errs = append(errs, walkErr)
				break
			}
			errs = append(errs, fmt.Errorf("walk audit root %q: %w", root, walkErr))
		}
	}

	// Deterministic order keeps samples, protected classes and deletion order stable.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].ownerClass != candidates[j].ownerClass {
			return candidates[i].ownerClass < candidates[j].ownerClass
		}
		if candidates[i].modifiedUnix != candidates[j].modifiedUnix {
			return candidates[i].modifiedUnix < candidates[j].modifiedUnix
		}
		if candidates[i].bytes != candidates[j].bytes {
			return candidates[i].bytes < candidates[j].bytes
		}
		return candidates[i].path < candidates[j].path
	})

	for _, cand := range candidates {
		report.OrphanFiles++
		report.OrphanBytes += cand.bytes
		if len(report.Samples) < maxAuditSamples {
			report.Samples = append(report.Samples, AuditSample{
				OwnerClass:   cand.ownerClass,
				Bytes:        cand.bytes,
				ModifiedUnix: cand.modifiedUnix,
			})
		}
	}

	if opts.Fix {
		for _, cand := range candidates {
			if ctx.Err() != nil {
				errs = append(errs, ctx.Err())
				break
			}
			// Re-check live state immediately before unlinking so a reader that
			// appeared after the scan can never lose its files.
			liveStream, livePool, liveDedup := auditProtectionSnapshot(opts.Tracker)
			if auditPathProtected(cand.path, liveStream, livePool, shareMounts, liveDedup) {
				protectedClasses[cand.ownerClass] = struct{}{}
				continue
			}
			if _, serr := os.Lstat(cand.path); serr != nil {
				if errors.Is(serr, os.ErrNotExist) {
					continue
				}
				errs = append(errs, fmt.Errorf("stat audit orphan %q: %w", cand.path, serr))
				continue
			}
			var rmErr error
			if cand.isDir {
				rmErr = os.RemoveAll(cand.path)
			} else {
				rmErr = os.Remove(cand.path)
			}
			if rmErr != nil {
				if errors.Is(rmErr, os.ErrNotExist) {
					continue
				}
				errs = append(errs, fmt.Errorf("remove audit orphan %q: %w", cand.path, rmErr))
				continue
			}
			report.ReclaimedFiles++
			report.ReclaimedBytes += cand.bytes
		}
	}

	report.Protected = make([]string, 0, len(protectedClasses))
	for class := range protectedClasses {
		report.Protected = append(report.Protected, class)
	}
	sort.Strings(report.Protected)

	return report, errors.Join(errs...)
}

// auditCleanRoot normalizes one optional root, returning "" for an unset root.
func auditCleanRoot(dir string) string {
	if strings.TrimSpace(dir) == "" {
		return ""
	}
	return cleanAbsPath(dir)
}

// auditUniqueRoots cleans roots and drops any root already contained by another,
// so one physical file is never scanned twice.
func auditUniqueRoots(dirs ...string) []string {
	var roots []string
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		clean := cleanAbsPath(dir)
		contained := false
		for _, existing := range roots {
			if isWithinOrEqualDir(existing, clean) {
				contained = true
				break
			}
		}
		if contained {
			continue
		}
		kept := roots[:0]
		for _, existing := range roots {
			if isWithinOrEqualDir(clean, existing) {
				continue
			}
			kept = append(kept, existing)
		}
		roots = append(kept, clean)
	}
	sort.Strings(roots)
	return roots
}

// auditFileOwnerClass classifies a temporary file by its name and owner location.
func auditFileOwnerClass(path string, opts AuditOptions) string {
	base := filepath.Base(path)
	if !strings.HasSuffix(base, auditTempSuffix) {
		return ""
	}
	switch {
	case strings.HasPrefix(base, auditMetainfoTempPrefix) &&
		opts.ManifestsDir != "" && isWithinOrEqualDir(opts.ManifestsDir, path):
		return AuditOwnerMetainfo
	case strings.HasPrefix(base, auditPromotionTempPrefix) &&
		opts.LibraryDir != "" && isWithinOrEqualDir(opts.LibraryDir, path):
		return AuditOwnerPromotion
	case strings.HasPrefix(base, auditStorageTempPrefix) &&
		((opts.StreamCacheDir != "" && isWithinOrEqualDir(opts.StreamCacheDir, path)) ||
			(opts.GroupPoolDir != "" && isWithinOrEqualDir(opts.GroupPoolDir, path)) ||
			(opts.LibraryDir != "" && isWithinOrEqualDir(opts.LibraryDir, path))):
		return AuditOwnerStorage
	}
	return ""
}

// auditProtectionSnapshot captures one point-in-time active-owner view.
func auditProtectionSnapshot(tracker ActiveStorageTracker) (streamDirs, poolDirs []string, dedupRoots map[string]struct{}) {
	if tracker == nil {
		return nil, nil, nil
	}
	snap := tracker.ActiveStorageSnapshot()
	streamDirs = cleanPaths(snap.ActiveStreamDirs)
	poolDirs = cleanPaths(snap.ActivePoolDirs)
	if len(snap.ActiveDedupRoots) > 0 {
		dedupRoots = make(map[string]struct{}, len(snap.ActiveDedupRoots))
		for _, root := range snap.ActiveDedupRoots {
			if trimmed := strings.ToLower(strings.TrimSpace(root)); trimmed != "" {
				dedupRoots[trimmed] = struct{}{}
			}
		}
	}
	return streamDirs, poolDirs, dedupRoots
}

// auditPathProtected reports whether path is owned by a live reader/swarm or
// lies under a ShareMount. Dedup roots are pieces_root hashes, so they protect a
// path only when the path itself (or an ancestor) carries that hash name.
func auditPathProtected(path string, streamDirs, poolDirs, shareMounts []string, dedupRoots map[string]struct{}) bool {
	if isWithinAnyDir(path, streamDirs) ||
		isWithinAnyDir(path, poolDirs) ||
		isWithinAnyDir(path, shareMounts) {
		return true
	}
	return auditPathMatchesDedupRoot(path, dedupRoots)
}

func auditPathMatchesDedupRoot(path string, dedupRoots map[string]struct{}) bool {
	if len(dedupRoots) == 0 {
		return false
	}
	base := strings.ToLower(filepath.Base(path))
	base = strings.TrimSuffix(base, ".blob")
	if _, ok := dedupRoots[base]; ok {
		return true
	}
	dir := filepath.Dir(path)
	for {
		if _, ok := dedupRoots[strings.ToLower(filepath.Base(dir))]; ok {
			return true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return false
		}
		dir = parent
	}
}
