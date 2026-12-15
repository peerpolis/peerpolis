package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// defaultLibraryPinLimit is the page size used when ListLibraryPins.limit is 0.
	defaultLibraryPinLimit = 100
	// maxLibraryPinLimit bounds one ListLibraryPins page.
	maxLibraryPinLimit = 1000
	// libraryReconcileTimeout bounds the best-effort post-download group reconcile.
	libraryReconcileTimeout = 30 * time.Second
	// maxAuditGraceSeconds keeps the wire uint64 from overflowing time.Duration.
	maxAuditGraceSeconds = uint64((1<<63 - 1) / int64(time.Second))
)

// Sentinel conditions surfaced by the library RPC layer before reaching library.Service.
var (
	errLibraryInfoHashRequired = errors.New("library: info_hash is required to resolve by catalog")
	errLibraryInvalidInfoHash  = errors.New("library: info_hash must be a 64-character hexadecimal BEP 52 hash")
	errLibraryV1InfoHash       = errors.New("library: v1 (40-character) info hashes are not supported; use the 64-character BEP 52 info hash")
	errLibraryManifestNotFound = errors.New("library: manifest not found in any local group")
	errLibraryFileIndex        = errors.New("library: file_index is out of range")
	errLibraryFilePiecesRoot   = errors.New("library: manifest file has no 32-byte BEP 52 pieces_root")
	errLibraryRepositoryAbsent = errors.New("library: storage repository is not initialized")
)

// requireLibrary reports Unavailable when the daemon has no unified content library.
func (s *GRPCServer) requireLibrary() error {
	if s.library == nil {
		return status.Error(codes.Unavailable, "content library is not initialized")
	}
	return nil
}

// GetLibraryConfig reports the configured/active library roots, free bytes, and marker state.
func (s *GRPCServer) GetLibraryConfig(_ context.Context, _ *pbv1.GetLibraryConfigRequest) (*pbv1.GetLibraryConfigResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	configured, err := s.configuredLibraryDir()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get library config: %v", err)
	}
	return s.libraryConfigResponse(configured), nil
}

// SetLibraryConfig validates and persists [storage] library_dir (restart-only)
// and/or the [library] auto-promotion policy (applied live when an applier is attached).
func (s *GRPCServer) SetLibraryConfig(_ context.Context, req *pbv1.SetLibraryConfigRequest) (*pbv1.SetLibraryConfigResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	rawDir := strings.TrimSpace(req.GetLibraryDir())
	reqPolicy := req.GetPolicy()
	if rawDir == "" && reqPolicy == nil {
		return nil, status.Error(codes.InvalidArgument, "set library config: library_dir or policy is required")
	}

	var cleanDir string
	if rawDir != "" {
		if !filepath.IsAbs(rawDir) {
			return nil, status.Error(codes.InvalidArgument, "set library config: library_dir must be an absolute path")
		}
		if !req.GetAcceptRelocation() {
			return nil, status.Error(codes.InvalidArgument, "set library config: accept_relocation=true is required to persist a new library root")
		}
		var err error
		cleanDir, err = library.ValidateRoot(rawDir, s.protectedLibraryPaths())
		if err != nil {
			if errors.Is(err, library.ErrRootInvalid) {
				return nil, status.Errorf(codes.InvalidArgument, "set library config: %v", err)
			}
			return nil, status.Errorf(codes.Internal, "set library config: %v", err)
		}
	}

	var nextPolicy config.LibraryConfig
	if reqPolicy != nil {
		nextPolicy = libraryConfigFromProto(reqPolicy)
		// audit_interval_seconds is a restart-only schedule setting and is not part of
		// LibraryPromotionPolicy. Preserve the running value so a policy edit cannot
		// silently disable the in-memory schedule; PatchLibraryConfigFile leaves the
		// on-disk key untouched.
		s.libraryMu.RLock()
		if s.libraryPolicySet {
			nextPolicy.AuditIntervalSeconds = s.libraryPolicy.AuditIntervalSeconds
		}
		s.libraryMu.RUnlock()
		nextPolicy.Normalize()
		if err := nextPolicy.Validate(); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "set library config: %v", err)
		}
	}

	configPath := strings.TrimSpace(s.libraryConfigPath)
	if configPath == "" {
		return nil, status.Error(codes.FailedPrecondition, "set library config: daemon config path is not configured")
	}

	if rawDir != "" {
		patch := config.StoragePathPatch{LibraryDir: &cleanDir}
		if err := config.PatchStoragePathsFile(configPath, patch); err != nil {
			return nil, status.Errorf(codes.Internal, "set library config: persist: %v", err)
		}
	}
	if reqPolicy != nil {
		if err := config.PatchLibraryConfigFile(configPath, nextPolicy); err != nil {
			return nil, status.Errorf(codes.Internal, "set library config: persist policy: %v", err)
		}
		applier := s.getLibraryPolicyApplier()
		if applier != nil {
			if err := applier(nextPolicy); err != nil {
				return nil, status.Errorf(codes.Internal, "set library config: apply policy: %v", err)
			}
		}
		s.libraryMu.Lock()
		s.libraryPolicy = nextPolicy
		s.libraryPolicySet = true
		s.libraryPolicyPendingRestart = applier == nil
		s.libraryMu.Unlock()
	}

	persisted, err := s.configuredLibraryDir()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "set library config: reload: %v", err)
	}
	resp := s.libraryConfigResponse(persisted)
	var warnings []string
	if resp.GetRestartRequired() {
		warnings = append(warnings, "configured library root differs from the running daemon; a restart is required")
	}
	if state := resp.GetMarkerState(); state != "" && state != "ok" {
		warnings = append(warnings, fmt.Sprintf("active library root marker state is %q", state))
	}
	if reqPolicy != nil && resp.GetPolicyRestartRequired() {
		warnings = append(warnings, "library auto-promotion policy persisted; a daemon restart is required to apply it live")
	}
	return &pbv1.SetLibraryConfigResponse{Config: resp, Persisted: true, Warnings: warnings}, nil
}

func (s *GRPCServer) getLibraryPolicyApplier() func(config.LibraryConfig) error {
	s.libraryMu.RLock()
	defer s.libraryMu.RUnlock()
	return s.libraryPolicyApplier
}

// configuredLibraryDir resolves the [storage] library_dir override, defaulting to
// <data_dir>/library derived from the daemon config path.
func (s *GRPCServer) configuredLibraryDir() (string, error) {
	if strings.TrimSpace(s.libraryConfigPath) == "" {
		return s.library.Root(), nil
	}
	ov, err := config.ReadStoragePathsFile(s.libraryConfigPath)
	if err != nil {
		return "", fmt.Errorf("read storage paths: %w", err)
	}
	raw := strings.TrimSpace(ov.LibraryDir)
	if raw == "" {
		raw = filepath.Join(filepath.Dir(s.libraryConfigPath), "library")
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("resolve library_dir %q: %w", raw, err)
	}
	return filepath.Clean(abs), nil
}

// protectedLibraryPaths lists daemon-owned roots a relocated library root must not overlap.
func (s *GRPCServer) protectedLibraryPaths() []string {
	if strings.TrimSpace(s.libraryConfigPath) == "" {
		return nil
	}
	dataDir := filepath.Dir(s.libraryConfigPath)
	poolDir := filepath.Join(dataDir, "storage", "group_pool")
	cacheDir := filepath.Join(dataDir, "storage", "stream_cache")
	manifestsDir := filepath.Join(dataDir, "storage", "manifests")
	if ov, err := config.ReadStoragePathsFile(s.libraryConfigPath); err == nil {
		if strings.TrimSpace(ov.GroupPoolDir) != "" {
			poolDir = ov.GroupPoolDir
		}
		if strings.TrimSpace(ov.StreamCacheDir) != "" {
			cacheDir = ov.StreamCacheDir
		}
	}
	return []string{
		poolDir,
		cacheDir,
		manifestsDir,
		filepath.Join(dataDir, "identity"),
		filepath.Join(dataDir, "db"),
		s.libraryConfigPath,
	}
}

// libraryConfigResponse builds the shared Get/Set config payload.
func (s *GRPCServer) libraryConfigResponse(configured string) *pbv1.GetLibraryConfigResponse {
	active := s.library.Root()
	s.libraryMu.RLock()
	policy := s.libraryPolicy
	policySet := s.libraryPolicySet
	policyRestart := s.libraryPolicyPendingRestart
	s.libraryMu.RUnlock()

	resp := &pbv1.GetLibraryConfigResponse{
		LibraryDir:               configured,
		ActiveLibraryDir:         active,
		FreeBytes:                library.FreeBytes(active),
		RestartRequired:          filepath.Clean(configured) != filepath.Clean(active),
		MarkerState:              s.library.MarkerState(),
		AutoCacheBudgetAuthority: "library",
		PolicyRestartRequired:    policyRestart,
	}
	// Milestone 19.1 / 19.3: report the effective auto-promotion policy and unified budget.
	if policySet {
		resp.AutoPromote = policy.AutoPromote
		resp.AutoPromoteOrigins = append([]string(nil), policy.AutoPromoteOrigins...)
		resp.AutoPromoteMaxFileBytes = policy.AutoPromoteMaxFileBytes
		resp.AutoPromoteMaxAlbumBytes = policy.AutoPromoteMaxAlbumBytes
		resp.AutoPromoteMaxTotalBytes = policy.AutoPromoteMaxTotalBytes
		resp.AutoPromoteMinFreeBytes = policy.AutoPromoteMinFreeBytes
		resp.AutoPromoteMinFreePercent = policy.AutoPromoteMinFreePercent
		resp.AutoPromotePinKind = policy.AutoPromotePinKind
		resp.Policy = libraryPromotionPolicyToProto(policy)
		resp.AutoCacheMaxTotalBytes = policy.AutoPromoteMaxTotalBytes
	}
	return resp
}

func libraryPromotionPolicyToProto(policy config.LibraryConfig) *pbv1.LibraryPromotionPolicy {
	return &pbv1.LibraryPromotionPolicy{
		AutoPromote:               policy.AutoPromote,
		AutoPromoteOrigins:        append([]string(nil), policy.AutoPromoteOrigins...),
		AutoPromoteMaxFileBytes:   policy.AutoPromoteMaxFileBytes,
		AutoPromoteMaxAlbumBytes:  policy.AutoPromoteMaxAlbumBytes,
		AutoPromoteMaxTotalBytes:  policy.AutoPromoteMaxTotalBytes,
		AutoPromoteMinFreeBytes:   policy.AutoPromoteMinFreeBytes,
		AutoPromoteMinFreePercent: policy.AutoPromoteMinFreePercent,
		AutoPromotePinKind:        policy.AutoPromotePinKind,
	}
}

func libraryConfigFromProto(p *pbv1.LibraryPromotionPolicy) config.LibraryConfig {
	return config.LibraryConfig{
		AutoPromote:               p.GetAutoPromote(),
		AutoPromoteOrigins:        append([]string(nil), p.GetAutoPromoteOrigins()...),
		AutoPromoteMaxFileBytes:   p.GetAutoPromoteMaxFileBytes(),
		AutoPromoteMaxAlbumBytes:  p.GetAutoPromoteMaxAlbumBytes(),
		AutoPromoteMaxTotalBytes:  p.GetAutoPromoteMaxTotalBytes(),
		AutoPromoteMinFreeBytes:   p.GetAutoPromoteMinFreeBytes(),
		AutoPromoteMinFreePercent: p.GetAutoPromoteMinFreePercent(),
		AutoPromotePinKind:        p.GetAutoPromotePinKind(),
	}
}

// ResolveLibraryPath resolves one content identity to an absolute library path.
func (s *GRPCServer) ResolveLibraryPath(ctx context.Context, req *pbv1.ResolveLibraryPathRequest) (*pbv1.ResolveLibraryPathResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	key := req.GetKey()
	if key == nil {
		return nil, status.Error(codes.InvalidArgument, "resolve library path: key is required")
	}
	target, err := s.libraryKeyTarget(ctx, key)
	if err != nil {
		return nil, mapLibraryLookupError("resolve library path", err)
	}
	item, abs, ok, err := s.library.Resolve(ctx, target)
	if err != nil {
		return nil, mapLibraryLookupError("resolve library path", err)
	}
	resp := &pbv1.ResolveLibraryPathResponse{Found: ok}
	if item != nil {
		resp.Item = libraryItemToProto(item)
		resp.AbsPath = abs
	}
	return resp, nil
}

// PinLibraryItems retains library content, downloading catalog-known files on demand.
func (s *GRPCServer) PinLibraryItems(ctx context.Context, req *pbv1.PinLibraryItemsRequest) (*pbv1.PinLibraryItemsResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	pinKind := library.PinKind(strings.TrimSpace(req.GetPinKind()))
	if pinKind == "" {
		pinKind = library.PinDeliberate
	}
	if !pinKind.Valid() {
		return nil, status.Errorf(codes.InvalidArgument, "pin library items: invalid pin_kind %q", req.GetPinKind())
	}
	if req.GetExpiresAt() < 0 {
		return nil, status.Error(codes.InvalidArgument, "pin library items: expires_at must not be negative")
	}
	scopeType := strings.TrimSpace(req.GetScopeType())
	scopeID := strings.TrimSpace(req.GetScopeId())
	if (scopeType == "") != (scopeID == "") {
		return nil, status.Error(codes.InvalidArgument, "pin library items: scope_type and scope_id must be set together")
	}

	provenanceHint := libraryProvenanceHintFromProto(req.GetProvenance())
	results := make([]*pbv1.PinLibraryItem, 0, len(req.GetKeys()))
	for _, key := range req.GetKeys() {
		res, err := s.pinLibraryItem(ctx, key, provenanceHint, pinKind, scopeType, scopeID, req.GetExpiresAt())
		if err != nil {
			return nil, err
		}
		if res != nil {
			results = append(results, res)
		}
	}
	return &pbv1.PinLibraryItemsResponse{Results: results}, nil
}

// pinLibraryItem pins one key, promoting it from the data plane when only the catalog knows it.
func (s *GRPCServer) pinLibraryItem(
	ctx context.Context,
	key *pbv1.LibraryKey,
	hint library.ProvenanceHint,
	kind library.PinKind,
	scopeType, scopeID string,
	expiresAt int64,
) (*pbv1.PinLibraryItem, error) {
	if key == nil {
		return nil, status.Error(codes.InvalidArgument, "pin library items: each key must be set")
	}
	target := library.Key{
		ContentID:  strings.TrimSpace(key.GetContentId()),
		PiecesRoot: append([]byte(nil), key.GetPiecesRoot()...),
	}
	if target.ContentID != "" {
		if err := library.ValidateContentID(target.ContentID); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "pin library items: %v", err)
		}
	}
	if err := library.ValidatePiecesRoot(target.PiecesRoot); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "pin library items: %v", err)
	}

	var (
		groupID  string
		manifest *pbv1.ContentManifest
		file     *pbv1.FileEntry
	)
	if target.ContentID == "" && len(target.PiecesRoot) == 0 {
		if strings.TrimSpace(key.GetInfoHash()) == "" {
			return nil, status.Error(codes.InvalidArgument, "pin library items: each key requires content_id, pieces_root, or info_hash")
		}
		if res, handled, err := s.pinExternalHashTarget(ctx, key, hint, kind, scopeType, scopeID, expiresAt); handled || err != nil {
			return res, err
		}
		gid, m, f, err := s.resolveManifestFile(ctx, key)
		if err != nil {
			return nil, mapLibraryLookupError("pin library items", err)
		}
		groupID, manifest, file = gid, m, f
		target.PiecesRoot = append([]byte(nil), f.GetPiecesRoot()...)
	}

	item, abs, ok, err := s.library.Resolve(ctx, target)
	if err != nil {
		return nil, mapLibraryLookupError("pin library items", err)
	}
	if item != nil && ok {
		if aerr := s.library.UpsertProvenance(ctx, item.ContentID, library.ResolveProvenanceHint(hint, item.Origin)); aerr != nil {
			slog.Default().Warn("pin library items: persist provenance failed", "content_id", item.ContentID, "err", aerr)
		}
		if refreshed, rabs, rok, rerr := s.library.Resolve(ctx, target); rerr == nil && refreshed != nil {
			item, abs, ok = refreshed, rabs, rok
		}
		pins, perr := s.library.Pin(ctx, []library.PinRequest{{
			Key:       target,
			PinKind:   kind,
			ScopeType: scopeType,
			ScopeID:   scopeID,
			ExpiresAt: expiresAt,
		}})
		if perr != nil {
			return &pbv1.PinLibraryItem{
				Ok: false, Item: libraryItemToProto(item), AbsPath: abs,
				Error: fmt.Sprintf("pin content: %v", perr),
			}, nil
		}
		if len(pins) != 1 {
			return &pbv1.PinLibraryItem{
				Ok: false, Item: libraryItemToProto(item), AbsPath: abs,
				Error: "pin content: library returned no pin result",
			}, nil
		}
		res := pins[0]
		out := &pbv1.PinLibraryItem{
			Ok:      res.OK,
			PinId:   res.PinID,
			AbsPath: abs,
			Action:  res.Action,
			Error:   res.Error,
		}
		if res.Item != nil {
			out.Item = libraryItemToProto(res.Item)
		} else {
			out.Item = libraryItemToProto(item)
		}
		return out, nil
	}
	if item != nil {
		return &pbv1.PinLibraryItem{
			Ok: false, Item: libraryItemToProto(item), AbsPath: abs,
			Error: "content is missing",
		}, nil
	}
	// A direct key that is not indexed yet still resolves through the local catalog when
	// the request also carries info_hash + file_index.
	if file == nil && strings.TrimSpace(key.GetInfoHash()) != "" {
		gid, m, f, rerr := s.resolveManifestFile(ctx, key)
		if rerr != nil {
			return nil, mapLibraryLookupError("pin library items", rerr)
		}
		if len(target.PiecesRoot) > 0 && !bytes.Equal(target.PiecesRoot, f.GetPiecesRoot()) {
			return &pbv1.PinLibraryItem{
				Ok:    false,
				Error: "catalog file does not match the requested pieces_root",
			}, nil
		}
		groupID, manifest, file = gid, m, f
	}
	if manifest == nil || file == nil {
		return &pbv1.PinLibraryItem{Ok: false, Error: "content not present in library"}, nil
	}
	return s.downloadAndPinLibraryItem(ctx, key, groupID, manifest, file, hint, kind, scopeType, scopeID, expiresAt)
}

// downloadAndPinLibraryItem pulls one catalog file through the data plane into staging,
// promotes it to the library, pins it, and re-seeds the group best-effort.
func (s *GRPCServer) downloadAndPinLibraryItem(
	ctx context.Context,
	key *pbv1.LibraryKey,
	groupID string,
	manifest *pbv1.ContentManifest,
	file *pbv1.FileEntry,
	hint library.ProvenanceHint,
	kind library.PinKind,
	scopeType, scopeID string,
	expiresAt int64,
) (*pbv1.PinLibraryItem, error) {
	if s.swarm == nil {
		return nil, status.Error(codes.Unavailable, "pin library items: data plane is not initialized")
	}
	relPath := strings.TrimSpace(file.GetRelativePath())
	baseName := filepath.Base(filepath.ToSlash(relPath))
	if baseName == "" || baseName == "." || baseName == string(filepath.Separator) {
		baseName = "content"
	}
	if relPath == "" || relPath == "." {
		relPath = baseName
	}
	transferID := libraryPinTransferID(manifest.GetInfoHashV2(), relPath, int(key.GetFileIndex()))
	stage, err := s.library.StageReserve(ctx, library.StageHint{
		TransferID: transferID,
		Name:       baseName,
		MIME:       file.GetMimeType(),
		SizeBytes:  int64(file.GetSizeBytes()),
	})
	if err != nil {
		return &pbv1.PinLibraryItem{Ok: false, Error: fmt.Sprintf("reserve library staging: %v", err)}, nil
	}

	stagedPath := filepath.Join(stage.Dir, baseName)
	stream, meta, err := s.swarm.OpenStream(ctx, groupID, file.GetPiecesRoot())
	if err != nil {
		removeLibraryStage(stage.Dir)
		return &pbv1.PinLibraryItem{Ok: false, Error: fmt.Sprintf("open stream: %v", err)}, nil
	}
	if err := copyLibraryStreamToStage(stream, meta.SizeBytes, stagedPath); err != nil {
		removeLibraryStage(stage.Dir)
		return &pbv1.PinLibraryItem{Ok: false, Error: fmt.Sprintf("download content: %v", err)}, nil
	}

	trackMeta := libraryTrackMeta(file.GetTags(), relPath, file.GetMimeType())
	if trackMeta.MIME == "" {
		trackMeta.MIME = strings.TrimSpace(file.GetMimeType())
	}
	source := library.Source{
		Kind:        library.OriginTorrent,
		TorrentName: manifest.GetTitle(),
		RelPath:     relPath,
		PiecesRoot:  append([]byte(nil), file.GetPiecesRoot()...),
		InfoHashV2:  append([]byte(nil), manifest.GetInfoHashV2()...),
		GroupID:     groupID,
	}
	item, err := s.library.Promote(ctx, stage.TransferID, trackMeta, source)
	if err != nil {
		removeLibraryStage(stage.Dir)
		return &pbv1.PinLibraryItem{Ok: false, Error: fmt.Sprintf("promote content: %v", err)}, nil
	}
	if item == nil {
		return &pbv1.PinLibraryItem{Ok: false, Error: "promote content: library returned no item"}, nil
	}

	if aerr := s.library.UpsertProvenance(ctx, item.ContentID, library.ResolveProvenanceHint(hint, library.OriginTorrent)); aerr != nil {
		slog.Default().Warn("pin library items: persist provenance failed", "content_id", item.ContentID, "err", aerr)
	}
	// Pin the promoted item by its content identity: Promote may have deduplicated onto an
	// existing item whose pieces_root is unknown, and the content id is always authoritative.
	pinTarget := library.Key{ContentID: item.ContentID}
	pins, err := s.library.Pin(ctx, []library.PinRequest{{
		Key:       pinTarget,
		PinKind:   kind,
		ScopeType: scopeType,
		ScopeID:   scopeID,
		ExpiresAt: expiresAt,
	}})
	if err != nil {
		return &pbv1.PinLibraryItem{Ok: false, Item: libraryItemToProto(item), Error: fmt.Sprintf("pin content: %v", err)}, nil
	}
	if len(pins) != 1 {
		return &pbv1.PinLibraryItem{Ok: false, Item: libraryItemToProto(item), Error: "pin content: library returned no pin result"}, nil
	}
	res := pins[0]
	abs, aerr := s.library.AbsPath(item)
	if aerr != nil {
		abs = ""
	}
	out := &pbv1.PinLibraryItem{
		Ok:      res.OK,
		PinId:   res.PinID,
		AbsPath: abs,
		Action:  "downloaded",
		Error:   res.Error,
	}
	if res.Item != nil {
		out.Item = libraryItemToProto(res.Item)
	} else {
		out.Item = libraryItemToProto(item)
	}
	if out.Ok {
		s.reconcileLibraryGroupAsync(ctx, groupID)
	}
	return out, nil
}

// copyLibraryStreamToStage copies exactly sizeBytes from stream into a new staged file.
func copyLibraryStreamToStage(stream io.ReadSeekCloser, sizeBytes int64, stagedPath string) error {
	if stream == nil {
		return errors.New("stream is nil")
	}
	defer func() { _ = stream.Close() }()
	if sizeBytes <= 0 {
		return errors.New("stream reported an unknown size")
	}
	out, err := os.OpenFile(stagedPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return fmt.Errorf("create staged file: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(stagedPath)
		}
	}()
	written, copyErr := io.CopyN(out, stream, sizeBytes)
	if copyErr != nil {
		_ = out.Close()
		return fmt.Errorf("copy %d bytes (got %d): %w", sizeBytes, written, copyErr)
	}
	if written != sizeBytes {
		_ = out.Close()
		return fmt.Errorf("copied %d of %d bytes", written, sizeBytes)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return fmt.Errorf("fsync staged file: %w", err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("close staged file: %w", err)
	}
	cleanup = false
	return nil
}

// reconcileLibraryGroupAsync re-seeds a group after a successful pin without blocking the RPC.
func (s *GRPCServer) reconcileLibraryGroupAsync(ctx context.Context, groupID string) {
	engine := s.contracts
	if engine == nil || strings.TrimSpace(groupID) == "" {
		return
	}
	baseCtx := context.WithoutCancel(ctx)
	go func() {
		rctx, cancel := context.WithTimeout(baseCtx, libraryReconcileTimeout)
		defer cancel()
		if err := engine.ReconcileGroup(rctx, groupID); err != nil && !errors.Is(err, context.Canceled) {
			slog.Default().Warn("library pin: group reconcile failed", "group_id", groupID, "err", err)
		}
	}()
}

// UnpinLibraryItems removes pins by id or content and reports the remaining pin count.
func (s *GRPCServer) UnpinLibraryItems(ctx context.Context, req *pbv1.UnpinLibraryItemsRequest) (*pbv1.UnpinLibraryItemsResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	if len(req.GetPinIds()) == 0 && len(req.GetContentIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "unpin library items: pin_ids or content_ids is required")
	}
	for _, pinID := range req.GetPinIds() {
		if strings.TrimSpace(pinID) == "" {
			return nil, status.Error(codes.InvalidArgument, "unpin library items: pin_ids must not contain empty ids")
		}
	}
	removedByPin, err := s.library.Unpin(ctx, req.GetPinIds())
	if err != nil {
		return nil, mapLibraryLookupError("unpin library items", err)
	}
	removedByContent, err := s.library.UnpinByContent(ctx, req.GetContentIds())
	if err != nil {
		return nil, mapLibraryLookupError("unpin library items", err)
	}
	stats, err := s.library.Stats(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "unpin library items: load stats: %v", err)
	}
	s.reconcileLibrarySeedsAsync(ctx)
	remaining := stats.PinsDeliberate + stats.PinsAutoCache + stats.PinsPrefetch + stats.PinsPoolSeed
	return &pbv1.UnpinLibraryItemsResponse{
		Removed:       uint32(removedByPin + removedByContent),
		RemainingPins: uint32(remaining),
	}, nil
}

// ListLibraryPins pages through durable pins joined with their items.
func (s *GRPCServer) ListLibraryPins(ctx context.Context, req *pbv1.ListLibraryPinsRequest) (*pbv1.ListLibraryPinsResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	kind := library.PinKind(strings.TrimSpace(req.GetPinKind()))
	if kind != "" && !kind.Valid() {
		return nil, status.Errorf(codes.InvalidArgument, "list library pins: invalid pin_kind %q", req.GetPinKind())
	}
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = defaultLibraryPinLimit
	}
	if limit > maxLibraryPinLimit {
		limit = maxLibraryPinLimit
	}
	pins, next, err := s.library.ListPins(ctx, kind, strings.TrimSpace(req.GetCursor()), limit)
	if err != nil {
		if errors.Is(err, library.ErrInvalidKey) {
			return nil, status.Errorf(codes.InvalidArgument, "list library pins: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "list library pins: %v", err)
	}
	out := make([]*pbv1.LibraryPinInfo, 0, len(pins))
	for _, pin := range pins {
		info := &pbv1.LibraryPinInfo{
			PinId:     pin.PinID,
			ContentId: pin.ContentID,
			PinKind:   string(pin.PinKind),
			ScopeType: pin.ScopeType,
			ScopeId:   pin.ScopeID,
			ExpiresAt: pin.ExpiresAt,
			CreatedAt: pin.CreatedAt,
		}
		if pin.Item != nil {
			item := libraryItemToProto(pin.Item)
			refs, rerr := s.library.Store().ListRefs(ctx, pin.ContentID)
			if rerr != nil {
				return nil, status.Errorf(codes.Internal, "list library pins: refs for %s: %v", pin.ContentID, rerr)
			}
			item.Shared = len(refs) > 1
			info.Item = item
		}
		out = append(out, info)
	}
	return &pbv1.ListLibraryPinsResponse{Pins: out, NextCursor: next}, nil
}

// ScanLibraryRoot reconciles the on-disk library tree with the index.
func (s *GRPCServer) ScanLibraryRoot(ctx context.Context, req *pbv1.ScanLibraryRootRequest) (*pbv1.ScanLibraryRootResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	report, err := s.library.ScanRoot(ctx, req.GetDryRun())
	if err != nil {
		return nil, mapLibraryLookupError("scan library root", err)
	}
	return &pbv1.ScanLibraryRootResponse{
		Scanned:    report.Scanned,
		Reattached: report.Reattached,
		Missing:    report.Missing,
		Orphans:    report.Orphans,
		Warnings:   report.Warnings,
	}, nil
}

// GetLibraryStats reports aggregate library, pin, and reference counts.
func (s *GRPCServer) GetLibraryStats(ctx context.Context, _ *pbv1.GetLibraryStatsRequest) (*pbv1.GetLibraryStatsResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	stats, err := s.library.Stats(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get library stats: %v", err)
	}
	return &pbv1.GetLibraryStatsResponse{
		LibraryDir:               stats.LibraryDir,
		Items:                    stats.Items,
		Bytes:                    stats.Bytes,
		DedupeHits:               stats.DedupeHits,
		DuplicatesPreventedBytes: stats.DuplicatesPreventedBytes,
		Missing:                  stats.Missing,
		PinsDeliberate:           stats.PinsDeliberate,
		PinsAutoCache:            stats.PinsAutoCache,
		PinsPrefetch:             stats.PinsPrefetch,
		ReferenceLeases:          stats.ReferenceLeases,
	}, nil
}

// ImportLibraryLegacy ingests the client's old flat offline directory into the library.
func (s *GRPCServer) ImportLibraryLegacy(ctx context.Context, req *pbv1.ImportLibraryLegacyRequest) (*pbv1.ImportLibraryLegacyResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	entries := make([]library.ImportEntry, 0, len(req.GetEntries()))
	for _, entry := range req.GetEntries() {
		if entry == nil {
			return nil, status.Error(codes.InvalidArgument, "import library legacy: entries must not be nil")
		}
		entries = append(entries, library.ImportEntry{
			Path:          strings.TrimSpace(entry.GetPath()),
			Artist:        entry.GetArtist(),
			AlbumArtist:   entry.GetAlbumArtist(),
			Album:         entry.GetAlbum(),
			Title:         entry.GetTitle(),
			TrackNo:       int(entry.GetTrackNo()),
			DiscNo:        int(entry.GetDiscNo()),
			Year:          int(entry.GetYear()),
			RecordingMBID: entry.GetRecordingMbid(),
			ScopeType:     strings.TrimSpace(entry.GetScopeType()),
			ScopeID:       strings.TrimSpace(entry.GetScopeId()),
			PinID:         strings.TrimSpace(entry.GetPinId()),
		})
	}
	results, err := s.library.ImportLegacy(ctx, entries)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "import library legacy: %v", err)
	}
	out := make([]*pbv1.ImportLibraryLegacyResult, 0, len(results))
	for _, res := range results {
		mapped := &pbv1.ImportLibraryLegacyResult{
			PinId:   res.PinID,
			Status:  res.Status,
			AbsPath: res.AbsPath,
			Error:   res.Error,
		}
		if res.Item != nil {
			mapped.Item = libraryItemToProto(res.Item)
		}
		out = append(out, mapped)
	}
	return &pbv1.ImportLibraryLegacyResponse{Results: out}, nil
}

// ConsolidateLibrary converts copy-mode pool leases into in-place reference leases.
func (s *GRPCServer) ConsolidateLibrary(ctx context.Context, req *pbv1.ConsolidateLibraryRequest) (*pbv1.ConsolidateLibraryResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	report, err := s.library.Consolidate(ctx, req.GetDryRun())
	if err != nil {
		return nil, mapLibraryLookupError("consolidate library", err)
	}
	return &pbv1.ConsolidateLibraryResponse{
		Scanned:   report.Scanned,
		Converted: report.Converted,
		Imported:  report.Imported,
		Deleted:   report.Deleted,
		Skipped:   report.Skipped,
		Warnings:  report.Warnings,
	}, nil
}

// VerifyLibraryRefs reports (and optionally repairs) reference-count drift.
func (s *GRPCServer) VerifyLibraryRefs(ctx context.Context, req *pbv1.VerifyLibraryRefsRequest) (*pbv1.VerifyLibraryRefsResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	report, err := s.library.VerifyRefs(ctx, req.GetRepair())
	if err != nil {
		return nil, mapLibraryLookupError("verify library refs", err)
	}
	return &pbv1.VerifyLibraryRefsResponse{
		Checked:  report.Checked,
		Drift:    report.Drift,
		Repaired: report.Repaired,
		Details:  report.Details,
	}, nil
}

// AuditLibrary reports (and with fix, reclaims) orphaned staging temporaries and,
// when requested, reattaches moved library items and audits pins/refs.
// Dry run is the default; active readers/swarms and ShareMounts are never touched.
func (s *GRPCServer) AuditLibrary(ctx context.Context, req *pbv1.AuditLibraryRequest) (*pbv1.AuditLibraryResponse, error) {
	if s.storageGC == nil {
		return nil, status.Error(codes.FailedPrecondition, "audit library: storage gc is not initialized")
	}
	if req.GetGraceSeconds() > maxAuditGraceSeconds {
		return nil, status.Errorf(codes.InvalidArgument, "audit library: grace_seconds %d is too large", req.GetGraceSeconds())
	}
	opts := library.AuditOptions{
		Fix:        req.GetFix(),
		Grace:      time.Duration(req.GetGraceSeconds()) * time.Second,
		Reattach:   req.GetReattach(),
		RepairRefs: req.GetRepairRefs(),
	}
	if s.libraryAuditor == nil && (opts.Reattach || opts.RepairRefs) {
		return nil, status.Error(codes.FailedPrecondition, "audit library: library auditor is not initialized")
	}
	if s.libraryAuditor != nil {
		report, err := s.libraryAuditor.Trigger(ctx, opts)
		if err != nil {
			switch {
			case errors.Is(err, library.ErrAuditAlreadyRunning):
				return nil, status.Error(codes.Aborted, "audit library: already running")
			case errors.Is(err, context.DeadlineExceeded):
				return nil, status.Errorf(codes.DeadlineExceeded, "audit library: %v", err)
			case errors.Is(err, context.Canceled):
				return nil, status.Errorf(codes.Canceled, "audit library: %v", err)
			case errors.Is(err, library.ErrRootInvalid), errors.Is(err, library.ErrRootUnowned):
				return nil, status.Errorf(codes.FailedPrecondition, "audit library: %v", err)
			default:
				return nil, status.Errorf(codes.Internal, "audit library: %v", err)
			}
		}
		return auditReportToProto(report), nil
	}

	// Staging-only fallback for servers that predate M30.2 or tests that attach
	// only the storage GC. The new flags are rejected above.
	stagingOpts := storage.AuditOptions{
		Fix:   opts.Fix,
		Grace: opts.Grace,
	}
	// Prefer the active library root (it can be relocated at runtime) over the
	// root captured when the storage GC was constructed.
	if s.library != nil {
		stagingOpts.LibraryDir = s.library.Root()
	}
	report, err := s.storageGC.AuditStaging(ctx, stagingOpts)
	if err != nil {
		return nil, mapLibraryLookupError("audit library", err)
	}
	return auditReportToProto(library.AuditReport{
		Fixed:   report.Fixed,
		Staging: report,
	}), nil
}

// auditReportToProto maps the combined M30.2 report onto the additive response.
func auditReportToProto(report library.AuditReport) *pbv1.AuditLibraryResponse {
	staging := report.Staging
	resp := &pbv1.AuditLibraryResponse{
		Fixed:               report.Fixed,
		ScannedFiles:        staging.ScannedFiles,
		OrphanFiles:         staging.OrphanFiles,
		OrphanBytes:         staging.OrphanBytes,
		ReclaimedFiles:      staging.ReclaimedFiles,
		ReclaimedBytes:      staging.ReclaimedBytes,
		Protected:           append([]string(nil), staging.Protected...),
		ReattachedItems:     report.Scan.Reattached,
		MissingItems:        report.Scan.Missing,
		DanglingPins:        report.Pins.Dangling,
		ExpiredPins:         report.Pins.Expired,
		RefsChecked:         report.Refs.Checked,
		RefsDrift:           report.Refs.Drift,
		RefsRepaired:        report.Refs.Repaired,
		Truncated:           report.Scan.Truncated,
		HashedFiles:         report.Scan.HashedFiles,
		HashedBytes:         report.Scan.HashedBytes,
		Warnings:            append([]string(nil), report.Warnings...),
		LibraryScannedFiles: uint64(report.Scan.Scanned),
		DuplicateFiles:      report.Scan.Orphans,
		MissingBytesPins:    report.Pins.MissingBytes,
	}
	if len(staging.Samples) > 0 {
		resp.Samples = make([]*pbv1.AuditLibrarySample, 0, len(staging.Samples))
		for _, sample := range staging.Samples {
			resp.Samples = append(resp.Samples, &pbv1.AuditLibrarySample{
				OwnerClass:   sample.OwnerClass,
				Bytes:        sample.Bytes,
				ModifiedUnix: sample.ModifiedUnix,
			})
		}
	}
	return resp
}

// libraryKeyTarget resolves a proto key to a library.Resolve key, using the local catalog
// when only an info_hash + file_index pair is supplied.
func (s *GRPCServer) libraryKeyTarget(ctx context.Context, key *pbv1.LibraryKey) (library.Key, error) {
	target := library.Key{
		ContentID:  strings.TrimSpace(key.GetContentId()),
		PiecesRoot: append([]byte(nil), key.GetPiecesRoot()...),
	}
	if target.ContentID != "" || len(target.PiecesRoot) > 0 {
		if target.ContentID != "" {
			if err := library.ValidateContentID(target.ContentID); err != nil {
				return library.Key{}, err
			}
		}
		if err := library.ValidatePiecesRoot(target.PiecesRoot); err != nil {
			return library.Key{}, err
		}
		return target, nil
	}
	if strings.TrimSpace(key.GetInfoHash()) == "" {
		return library.Key{}, errLibraryInfoHashRequired
	}
	_, _, file, err := s.resolveManifestFile(ctx, key)
	if err != nil {
		return library.Key{}, err
	}
	return library.Key{PiecesRoot: append([]byte(nil), file.GetPiecesRoot()...)}, nil
}

// resolveManifestFile locates the manifest owning key.info_hash and returns its group,
// manifest, and selected file entry.
func (s *GRPCServer) resolveManifestFile(ctx context.Context, key *pbv1.LibraryKey) (string, *pbv1.ContentManifest, *pbv1.FileEntry, error) {
	raw := strings.ToLower(strings.TrimSpace(key.GetInfoHash()))
	if raw == "" {
		return "", nil, nil, errLibraryInfoHashRequired
	}
	if len(raw) == 40 {
		if _, err := hex.DecodeString(raw); err != nil {
			return "", nil, nil, fmt.Errorf("%w: %v", errLibraryInvalidInfoHash, err)
		}
		return "", nil, nil, errLibraryV1InfoHash
	}
	if len(raw) != sha256.Size*2 {
		return "", nil, nil, errLibraryInvalidInfoHash
	}
	infoHash, err := hex.DecodeString(raw)
	if err != nil || len(infoHash) != sha256.Size {
		return "", nil, nil, errLibraryInvalidInfoHash
	}
	if s.repo == nil {
		return "", nil, nil, errLibraryRepositoryAbsent
	}
	groups, err := s.repo.ListGroups(ctx)
	if err != nil {
		return "", nil, nil, fmt.Errorf("list groups: %w", err)
	}
	var (
		groupID  string
		manifest *pbv1.ContentManifest
	)
	for _, group := range groups {
		found, merr := s.repo.GetManifestByInfoHash(ctx, group.GroupID, infoHash)
		if errors.Is(merr, storage.ErrNotFound) {
			continue
		}
		if merr != nil {
			return "", nil, nil, fmt.Errorf("lookup manifest in group %s: %w", group.GroupID, merr)
		}
		groupID, manifest = group.GroupID, found
		break
	}
	if manifest == nil {
		return "", nil, nil, fmt.Errorf("%w: %s", errLibraryManifestNotFound, raw)
	}
	index := int(key.GetFileIndex())
	if index < 0 || index >= len(manifest.GetFiles()) {
		return "", nil, nil, fmt.Errorf("%w: got %d, manifest has %d files", errLibraryFileIndex, index, len(manifest.GetFiles()))
	}
	file := manifest.GetFiles()[index]
	if file == nil || len(file.GetPiecesRoot()) != sha256.Size {
		return "", nil, nil, errLibraryFilePiecesRoot
	}
	return groupID, manifest, file, nil
}

// mapLibraryLookupError converts library sentinel errors into gRPC statuses.
func mapLibraryLookupError(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, library.ErrInvalidKey), errors.Is(err, errLibraryInfoHashRequired),
		errors.Is(err, errLibraryInvalidInfoHash), errors.Is(err, errLibraryFileIndex),
		errors.Is(err, errLibraryFilePiecesRoot):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, errLibraryV1InfoHash), errors.Is(err, errLibraryManifestNotFound),
		errors.Is(err, library.ErrItemNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, errLibraryRepositoryAbsent):
		return status.Errorf(codes.FailedPrecondition, "%s: %v", op, err)
	case errors.Is(err, context.DeadlineExceeded):
		return status.Errorf(codes.DeadlineExceeded, "%s: %v", op, err)
	case errors.Is(err, context.Canceled):
		return status.Errorf(codes.Canceled, "%s: %v", op, err)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}

// libraryItemToProto maps one library item onto the wire type.
func libraryItemToProto(item *library.Item) *pbv1.LibraryItemInfo {
	if item == nil {
		return nil
	}
	out := &pbv1.LibraryItemInfo{
		ItemId:         item.ItemID,
		ContentId:      item.ContentID,
		PiecesRoot:     append([]byte(nil), item.PiecesRoot...),
		RelPath:        item.RelPath,
		SizeBytes:      uint64(max(item.SizeBytes, 0)),
		MimeType:       item.MIMEType,
		Artist:         item.Artist,
		AlbumArtist:    item.AlbumArtist,
		Album:          item.Album,
		Title:          item.Title,
		TrackNo:        uint32(max(item.TrackNo, 0)),
		DiscNo:         uint32(max(item.DiscNo, 0)),
		Year:           uint32(max(item.Year, 0)),
		Origin:         string(item.Origin),
		State:          string(item.State),
		CreatedAt:      item.CreatedAt,
		LastVerifiedAt: item.LastVerifiedAt,
		Shared:         item.Shared,
		Codec:          item.Codec,
		BitrateKbps:    item.BitrateKbps,
		SampleRateHz:   item.SampleRateHz,
		BitDepth:       item.BitDepth,
		Channels:       item.Channels,
		SeedingActive:  item.SeedingActive,
		UploadedBytes:  item.UploadedBytes,
		SeedLinksCount: item.SeedLinksCount,
	}
	if item.Provenance != nil {
		out.Provenance = &pbv1.LibraryProvenanceHint{
			ProviderKind:   item.Provenance.ProviderKind,
			ProviderName:   item.Provenance.ProviderName,
			Delivery:       item.Provenance.Delivery,
			DebridProvider: item.Provenance.DebridProvider,
			ReleaseTitle:   item.Provenance.ReleaseTitle,
		}
	}
	return out
}

func libraryProvenanceHintFromProto(in *pbv1.LibraryProvenanceHint) library.ProvenanceHint {
	if in == nil {
		return library.ProvenanceHint{}
	}
	return library.ProvenanceHint{
		ProviderKind:   in.GetProviderKind(),
		ProviderName:   in.GetProviderName(),
		Delivery:       in.GetDelivery(),
		DebridProvider: in.GetDebridProvider(),
		ReleaseTitle:   in.GetReleaseTitle(),
	}
}

// pinExternalHashTarget resolves a 40-char v1 or 64-char v2 info_hash + file_index
// against durable library_seed_links first and then an active external/debrid
// swarm through the M43 verified promotion path.
func (s *GRPCServer) pinExternalHashTarget(
	ctx context.Context,
	key *pbv1.LibraryKey,
	hint library.ProvenanceHint,
	kind library.PinKind,
	scopeType, scopeID string,
	expiresAt int64,
) (*pbv1.PinLibraryItem, bool, error) {
	hash := strings.ToLower(strings.TrimSpace(key.GetInfoHash()))
	if len(hash) != 40 && len(hash) != 64 {
		return nil, false, nil
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return nil, false, nil
	}
	index := int(key.GetFileIndex())
	if index < 0 {
		return nil, true, status.Error(codes.InvalidArgument, "pin library items: file_index must not be negative")
	}
	link, item, abs, ok, err := s.library.FindSeedLink(ctx, hash, index)
	if err != nil {
		return nil, true, mapLibraryLookupError("pin library items", err)
	}
	if !ok && len(hash) == 40 && s.swarm != nil {
		if canonical := s.swarm.ResolveSeedLinkInfoHash(hash); canonical != "" && canonical != hash {
			link, item, abs, ok, err = s.library.FindSeedLink(ctx, canonical, index)
			if err != nil {
				return nil, true, mapLibraryLookupError("pin library items", err)
			}
		}
	}
	if ok && item != nil {
		return s.pinResolvedLibraryItem(ctx, item, abs, hint, kind, scopeType, scopeID, expiresAt, "existing")
	}
	if link != nil && item != nil && !ok {
		return &pbv1.PinLibraryItem{
			Ok: false, Item: libraryItemToProto(item), AbsPath: abs,
			Error: "content is missing",
		}, true, nil
	}
	if s.swarm != nil {
		res, perr := s.swarm.PromoteActiveExternalForLibrary(ctx, hash, index, hint, kind)
		if perr == nil && res.Promoted() && res.ContentID != "" {
			refreshed, rabs, rok, rerr := s.library.Resolve(ctx, library.Key{ContentID: res.ContentID})
			if rerr == nil && refreshed != nil && rok {
				if aerr := s.library.UpsertProvenance(ctx, refreshed.ContentID, library.ResolveProvenanceHint(hint, refreshed.Origin)); aerr != nil {
					slog.Default().Warn("pin library items: persist provenance failed", "content_id", refreshed.ContentID, "err", aerr)
				}
				if again, abs2, _, rerr2 := s.library.Resolve(ctx, library.Key{ContentID: res.ContentID}); rerr2 == nil && again != nil {
					refreshed, rabs = again, abs2
				}
				return s.pinResolvedLibraryItem(ctx, refreshed, rabs, hint, kind, scopeType, scopeID, expiresAt, "downloaded")
			}
		}
		if perr != nil && !errors.Is(perr, data.ErrExternalStreamNotFound) && !errors.Is(perr, data.ErrInvalidExternalTorrent) {
			return &pbv1.PinLibraryItem{Ok: false, Error: fmt.Sprintf("promote external content: %v", perr)}, true, nil
		}
	}
	return nil, false, nil
}

func (s *GRPCServer) pinResolvedLibraryItem(
	ctx context.Context,
	item *library.Item,
	abs string,
	hint library.ProvenanceHint,
	kind library.PinKind,
	scopeType, scopeID string,
	expiresAt int64,
	action string,
) (*pbv1.PinLibraryItem, bool, error) {
	if item == nil {
		return nil, true, status.Error(codes.NotFound, "pin library items: content not found")
	}
	if aerr := s.library.UpsertProvenance(ctx, item.ContentID, library.ResolveProvenanceHint(hint, item.Origin)); aerr != nil {
		slog.Default().Warn("pin library items: persist provenance failed", "content_id", item.ContentID, "err", aerr)
	}
	target := library.Key{ContentID: item.ContentID}
	if refreshed, rabs, rok, rerr := s.library.Resolve(ctx, target); rerr == nil && refreshed != nil && rok {
		item, abs = refreshed, rabs
	}
	pins, perr := s.library.Pin(ctx, []library.PinRequest{{
		Key:       target,
		PinKind:   kind,
		ScopeType: scopeType,
		ScopeID:   scopeID,
		ExpiresAt: expiresAt,
	}})
	if perr != nil {
		return &pbv1.PinLibraryItem{
			Ok: false, Item: libraryItemToProto(item), AbsPath: abs,
			Error: fmt.Sprintf("pin content: %v", perr),
		}, true, nil
	}
	if len(pins) != 1 {
		return &pbv1.PinLibraryItem{
			Ok: false, Item: libraryItemToProto(item), AbsPath: abs,
			Error: "pin content: library returned no pin result",
		}, true, nil
	}
	res := pins[0]
	out := &pbv1.PinLibraryItem{
		Ok:      res.OK,
		PinId:   res.PinID,
		AbsPath: abs,
		Action:  action,
		Error:   res.Error,
	}
	if res.Item != nil {
		out.Item = libraryItemToProto(res.Item)
	} else {
		out.Item = libraryItemToProto(item)
	}
	s.reconcileLibrarySeedsAsync(ctx)
	return out, true, nil
}

func (s *GRPCServer) reconcileLibrarySeedsAsync(ctx context.Context) {
	if s.swarm == nil {
		return
	}
	base := context.WithoutCancel(ctx)
	go func() {
		rctx, cancel := context.WithTimeout(base, 30*time.Second)
		defer cancel()
		if err := s.swarm.ReconcileLibraryExternalSeeds(rctx); err != nil && !errors.Is(err, context.Canceled) {
			slog.Default().Debug("library pin: seed reconcile failed", "err", err)
		}
	}()
}

// GetLibrarySourceStats reports redacted per-source library and seeding stats.
func (s *GRPCServer) GetLibrarySourceStats(ctx context.Context, _ *pbv1.GetLibrarySourceStatsRequest) (*pbv1.GetLibrarySourceStatsResponse, error) {
	if err := s.requireLibrary(); err != nil {
		return nil, err
	}
	stats, err := s.library.GetSourceStats(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get library source stats: %v", err)
	}
	resp := &pbv1.GetLibrarySourceStatsResponse{
		TotalTracks:             stats.TotalTracks,
		TotalBytes:              stats.TotalBytes,
		KnownProvenanceTracks:   stats.KnownProvenanceTracks,
		UnknownProvenanceTracks: stats.UnknownProvenanceTracks,
		TotalSeedingTracks:      stats.TotalSeedingTracks,
		TotalUploadedBytes:      stats.TotalUploadedBytes,
	}
	for _, src := range stats.Sources {
		resp.Sources = append(resp.Sources, &pbv1.LibrarySourceStatEntry{
			ProviderKind:   src.ProviderKind,
			ProviderName:   src.ProviderName,
			Delivery:       src.Delivery,
			DebridProvider: src.DebridProvider,
			TrackCount:     src.TrackCount,
			TotalBytes:     src.TotalBytes,
			LosslessTracks: src.LosslessTracks,
			LossyTracks:    src.LossyTracks,
			HiResTracks:    src.HiResTracks,
			AvgBitrateKbps: src.AvgBitrateKbps,
			DominantCodec:  src.DominantCodec,
			SeedingTracks:  src.SeedingTracks,
			UploadedBytes:  src.UploadedBytes,
		})
	}
	return resp, nil
}

// libraryPinTransferID builds a staging-safe deterministic transfer identifier.
func libraryPinTransferID(infoHash []byte, relPath string, fileIndex int) string {
	suffix := ""
	if len(infoHash) >= 8 {
		suffix = hex.EncodeToString(infoHash[:8])
	} else if len(infoHash) > 0 {
		suffix = hex.EncodeToString(infoHash)
	}
	if suffix == "" {
		sum := sha256.Sum256([]byte(relPath))
		suffix = hex.EncodeToString(sum[:8])
	}
	return "pin-" + suffix + "-" + strconv.Itoa(fileIndex)
}

// libraryTrackMeta maps catalog tags onto naming metadata for one manifest file.
// The mapping lives in internal/library so the fill-promotion path names promoted
// bytes exactly like an explicit catalog pin.
func libraryTrackMeta(tags map[string]string, relPath, mimeType string) library.TrackMeta {
	return library.TrackMetaFromTags(tags, relPath, mimeType)
}

// removeLibraryStage deletes a staging transfer directory best-effort.
func removeLibraryStage(dir string) {
	if strings.TrimSpace(dir) == "" {
		return
	}
	_ = os.RemoveAll(dir)
}
