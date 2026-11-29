package control

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/contract"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// ChannelIndexRequest passes channel release indexing parameters across the Control/Data Plane boundary.
type ChannelIndexRequest struct {
	GroupID              string
	LocalPath            string
	Title                string
	SwarmVisibility      pbv1.SwarmVisibility
	RequestProactiveSeed bool
	CreatedAt            int64
}

// ChannelSwarmBridge abstracts Data Plane (SwarmEngine) operations needed by ChannelService
// without importing internal/data.
type ChannelSwarmBridge interface {
	IndexAndSeedForChannel(ctx context.Context, req ChannelIndexRequest) (*pbv1.ContentManifest, error)
	EnsureChannelSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) error
}

// ChannelService defines the SPEC.md Section 6.2 multi-author Push Channel interface.
type ChannelService interface {
	CreateChannel(ctx context.Context, name string, groupIDs []string, maintainers [][]byte) (*pbv1.Channel, error)
	PublishRelease(ctx context.Context, channelID string, localPath string, notes string, proactiveSeed bool, visibility pbv1.SwarmVisibility) (*pbv1.ChannelReleaseEvent, error)
	SetSubscription(ctx context.Context, channelID string, subscribed bool, autoSeed bool) error
}

// ChannelManagerConfig configures ChannelManager wiring and storage paths.
type ChannelManagerConfig struct {
	GroupPoolDir          string
	Swarm                 ChannelSwarmBridge
	Clock                 func() time.Time
	Logger                *slog.Logger
	DisableDirectAutoSeed bool
}

// ChannelManager implements ChannelService and manages multi-author Push Channels bound to one
// or more groups, including M3 subscription auto-seeding on incoming CHANNEL_RELEASE events.
type ChannelManager struct {
	groups                *GroupManager
	repo                  *storage.Repository
	swarm                 ChannelSwarmBridge
	poolDir               string
	clock                 func() time.Time
	logger                *slog.Logger
	disableDirectAutoSeed bool
}

var _ ChannelService = (*ChannelManager)(nil)

// NewChannelManager constructs a ChannelManager and registers its incoming release hook on gm.
func NewChannelManager(gm *GroupManager, repo *storage.Repository, cfg ChannelManagerConfig) (*ChannelManager, error) {
	if gm == nil || repo == nil {
		return nil, errors.New("new channel manager: group manager and repository are required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = gm.clock
	}
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	cm := &ChannelManager{
		groups:                gm,
		repo:                  repo,
		swarm:                 cfg.Swarm,
		poolDir:               cfg.GroupPoolDir,
		clock:                 clock,
		logger:                logger,
		disableDirectAutoSeed: cfg.DisableDirectAutoSeed,
	}
	if !cfg.DisableDirectAutoSeed {
		gm.SetChannelReleaseHook(cm.HandleIncomingRelease)
	}
	return cm, nil
}

// CreateChannel creates a new multi-author Push Channel bound to groupIDs, signed by the local
// user, and broadcasts CHANNEL_UPSERT across all bound groups.
func (cm *ChannelManager) CreateChannel(
	ctx context.Context,
	name string,
	groupIDs []string,
	maintainers [][]byte,
) (*pbv1.Channel, error) {
	return cm.CreateChannelWithDescription(ctx, name, "", groupIDs, maintainers)
}

// CreateChannelWithDescription creates a new multi-author Push Channel with an optional description.
func (cm *ChannelManager) CreateChannelWithDescription(
	ctx context.Context,
	name string,
	description string,
	groupIDs []string,
	maintainers [][]byte,
) (*pbv1.Channel, error) {
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		return nil, errors.New("create channel: name must not be empty")
	}

	boundGroups := dedupeAndSortStrings(groupIDs)
	if len(boundGroups) == 0 {
		return nil, errors.New("create channel: at least one bound group_id is required")
	}
	for _, gid := range boundGroups {
		if _, err := cm.repo.GetGroup(ctx, gid); err != nil {
			return nil, fmt.Errorf("create channel: bound group %s: %w", gid, err)
		}
	}

	normMaintainers, err := normalizeMaintainerKeys(cm.groups.identity.UserPublicKey(), maintainers)
	if err != nil {
		return nil, fmt.Errorf("create channel: %w", err)
	}

	channelID, err := ppcrypto.GenerateChannelID()
	if err != nil {
		return nil, fmt.Errorf("create channel: %w", err)
	}

	ch := &pbv1.Channel{
		ChannelId:         channelID,
		Name:              trimmedName,
		Description:       strings.TrimSpace(description),
		BoundGroupIds:     boundGroups,
		MaintainerPubKeys: normMaintainers,
		Version:           1,
	}
	if err := cm.groups.identity.SignChannel(ch); err != nil {
		return nil, fmt.Errorf("create channel: sign: %w", err)
	}

	payload, err := ppcrypto.MarshalDeterministic(ch)
	if err != nil {
		return nil, fmt.Errorf("create channel: marshal: %w", err)
	}

	for _, gid := range boundGroups {
		if _, err := cm.groups.PublishEvent(ctx, gid, "CHANNEL_UPSERT", payload); err != nil {
			return nil, fmt.Errorf("create channel: publish upsert to group %s: %w", gid, err)
		}
	}

	return ch, nil
}

// PublishRelease verifies local maintainer authorization and SwarmVisibility governance across EVERY
// bound group, indexes/seeds localPath via SwarmEngine, signs a monotonic ChannelReleaseEvent,
// and broadcasts CHANNEL_RELEASE across all bound groups.
func (cm *ChannelManager) PublishRelease(
	ctx context.Context,
	channelID string,
	localPath string,
	notes string,
	proactiveSeed bool,
	visibility pbv1.SwarmVisibility,
) (*pbv1.ChannelReleaseEvent, error) {
	if channelID == "" {
		return nil, errors.New("publish release: channel_id is required")
	}
	if strings.TrimSpace(localPath) == "" {
		return nil, errors.New("publish release: local_path is required")
	}
	if cm.swarm == nil {
		return nil, errors.New("publish release: data plane swarm bridge is not configured")
	}

	chRec, err := cm.repo.GetChannel(ctx, channelID)
	if err != nil {
		return nil, fmt.Errorf("publish release %s: load channel: %w", channelID, err)
	}
	ch := chRec.Channel
	if len(ch.BoundGroupIds) == 0 {
		return nil, fmt.Errorf("publish release %s: channel has no bound groups", channelID)
	}

	// Enforce multi-maintainer authorization before touching disk, SQLite, or SwarmEngine.
	localPub := cm.groups.identity.UserPublicKey()
	if !ppcrypto.HasMaintainerKey(ch.MaintainerPubKeys, localPub) {
		return nil, fmt.Errorf("publish release %s: local identity is not an authorized maintainer", channelID)
	}

	// Resolve and validate SwarmVisibility against EVERY bound group's active GroupContract.
	resolvedVis, err := cm.resolveAndValidateChannelVisibility(ctx, ch.BoundGroupIds, visibility)
	if err != nil {
		return nil, fmt.Errorf("publish release %s: %w", channelID, err)
	}

	absPath, err := filepath.Abs(localPath)
	if err != nil {
		return nil, fmt.Errorf("publish release %s: resolve path %q: %w", channelID, localPath, err)
	}
	absPath = filepath.Clean(absPath)

	nowUnix := cm.clock().UTC().Unix()
	var manifest *pbv1.ContentManifest
	for i, gid := range ch.BoundGroupIds {
		m, ierr := cm.swarm.IndexAndSeedForChannel(ctx, ChannelIndexRequest{
			GroupID:              gid,
			LocalPath:            absPath,
			Title:                filepath.Base(absPath),
			SwarmVisibility:      resolvedVis,
			RequestProactiveSeed: proactiveSeed,
			CreatedAt:            nowUnix,
		})
		if ierr != nil {
			return nil, fmt.Errorf("publish release %s: index and seed group %s: %w", channelID, gid, ierr)
		}
		if i == 0 {
			manifest = m
		}
	}

	maxSeq, err := cm.repo.MaxChannelSequence(ctx, channelID)
	if err != nil {
		return nil, fmt.Errorf("publish release %s: load max sequence: %w", channelID, err)
	}

	rel := &pbv1.ChannelReleaseEvent{
		ChannelId:            channelID,
		SequenceNumber:       maxSeq + 1,
		Manifest:             manifest,
		ReleaseNotes:         strings.TrimSpace(notes),
		RequestProactiveSeed: proactiveSeed,
		PublishedAt:          nowUnix,
	}
	if err := cm.groups.identity.SignChannelRelease(rel); err != nil {
		return nil, fmt.Errorf("publish release %s: sign: %w", channelID, err)
	}

	relBytes, err := ppcrypto.MarshalDeterministic(rel)
	if err != nil {
		return nil, fmt.Errorf("publish release %s: marshal: %w", channelID, err)
	}

	for _, gid := range ch.BoundGroupIds {
		if _, err := cm.groups.PublishEvent(ctx, gid, "CHANNEL_RELEASE", relBytes); err != nil {
			return nil, fmt.Errorf("publish release %s: publish event to group %s: %w", channelID, gid, err)
		}
	}

	return rel, nil
}

// SetSubscription updates local subscribed/auto_seed settings for channelID.
// When both subscribed and autoSeed are enabled, triggers best-effort auto-seeding for known releases.
func (cm *ChannelManager) SetSubscription(ctx context.Context, channelID string, subscribed bool, autoSeed bool) error {
	if err := cm.repo.SetChannelSubscription(ctx, channelID, subscribed, autoSeed); err != nil {
		return fmt.Errorf("set channel subscription %s: %w", channelID, err)
	}
	if !cm.disableDirectAutoSeed && subscribed && autoSeed && cm.swarm != nil {
		releases, err := cm.repo.ListChannelReleases(ctx, channelID, 0)
		if err != nil {
			cm.logger.Warn("channel auto-seed catch-up: list releases failed", "channel_id", channelID, "err", err)
			return nil
		}
		for _, rec := range releases {
			cm.HandleIncomingRelease(ctx, rec.GroupID, rec.Release)
		}
	}
	return nil
}

// GetChannel retrieves a channel with local subscription metadata.
func (cm *ChannelManager) GetChannel(ctx context.Context, channelID string) (*storage.ChannelRecord, error) {
	return cm.repo.GetChannel(ctx, channelID)
}

// ListChannels lists persisted channels, optionally filtered by groupID.
func (cm *ChannelManager) ListChannels(ctx context.Context, groupID string) ([]storage.ChannelRecord, error) {
	return cm.repo.ListChannels(ctx, groupID)
}

// ListChannelReleases returns persisted releases for channelID ordered newest-first.
func (cm *ChannelManager) ListChannelReleases(ctx context.Context, channelID string, limit int) ([]storage.ChannelReleaseRecord, error) {
	if _, err := cm.repo.GetChannel(ctx, channelID); err != nil {
		return nil, fmt.Errorf("list channel releases %s: %w", channelID, err)
	}
	return cm.repo.ListChannelReleases(ctx, channelID, limit)
}

// HandleIncomingRelease triggers M3 auto-seeding via SwarmEngine.EnsureSwarm into a deterministic
// local channel pool directory whenever the local peer has subscribed=true and auto_seed=true.
func (cm *ChannelManager) HandleIncomingRelease(ctx context.Context, groupID string, rel *pbv1.ChannelReleaseEvent) {
	if cm.swarm == nil || rel == nil || rel.Manifest == nil || len(rel.Manifest.InfoHashV2) != sha256.Size {
		return
	}

	chRec, err := cm.repo.GetChannel(ctx, rel.ChannelId)
	if err != nil || !chRec.Subscribed || !chRec.AutoSeed {
		return
	}

	// Skip duplicate pool download when this node itself is the publishing maintainer already seeding in-place.
	if bytes.Equal(rel.MaintainerPubKey, cm.groups.identity.UserPublicKey()) {
		return
	}
	if cm.poolDir == "" {
		cm.logger.Warn("channel auto-seed skipped: group pool directory not configured", "channel_id", rel.ChannelId)
		return
	}

	destDir := cm.ChannelReleaseDir(groupID, rel.ChannelId, rel.Manifest.InfoHashV2)
	if err := cm.swarm.EnsureChannelSwarm(ctx, groupID, rel.Manifest, destDir); err != nil {
		cm.logger.Warn("channel auto-seed ensure swarm failed",
			"group_id", groupID,
			"channel_id", rel.ChannelId,
			"release_id", rel.ReleaseId,
			"err", err,
		)
		return
	}

	var expiresAt int64
	if _, activeContract, cerr := cm.groups.GetGroupAndContract(ctx, groupID); cerr == nil &&
		activeContract != nil && activeContract.DefaultRetentionSeconds > 0 {
		expiresAt = cm.clock().UTC().Unix() + int64(activeContract.DefaultRetentionSeconds)
	}
	nowUnix := cm.clock().UTC().Unix()

	if len(rel.Manifest.Files) == 0 {
		_ = cm.repo.UpsertStorageLease(ctx, storage.StorageLeaseRecord{
			LeaseID:       deriveChannelLeaseID(groupID, rel.ChannelId, rel.Manifest.InfoHashV2, nil),
			GroupID:       groupID,
			InfoHashV2:    rel.Manifest.InfoHashV2,
			PiecesRoot:    []byte{},
			LeaseType:     storage.LeaseTypeChannelAutoSeed,
			SizeBytes:     rel.Manifest.TotalSizeBytes,
			LocalDiskPath: destDir,
			CreatedAt:     nowUnix,
			ExpiresAt:     expiresAt,
			LastServedAt:  nowUnix,
			ChannelID:     rel.ChannelId,
		})
		return
	}

	for _, f := range rel.Manifest.Files {
		fileDiskPath := filepath.Join(destDir, filepath.FromSlash(f.RelativePath))
		if rel.Manifest.IsDirectory && rel.Manifest.Title != "" {
			fileDiskPath = filepath.Join(destDir, rel.Manifest.Title, filepath.FromSlash(f.RelativePath))
		}
		if lerr := cm.repo.UpsertStorageLease(ctx, storage.StorageLeaseRecord{
			LeaseID:       deriveChannelLeaseID(groupID, rel.ChannelId, rel.Manifest.InfoHashV2, f.PiecesRoot),
			GroupID:       groupID,
			InfoHashV2:    rel.Manifest.InfoHashV2,
			PiecesRoot:    f.PiecesRoot,
			LeaseType:     storage.LeaseTypeChannelAutoSeed,
			SizeBytes:     f.SizeBytes,
			LocalDiskPath: fileDiskPath,
			CreatedAt:     nowUnix,
			ExpiresAt:     expiresAt,
			LastServedAt:  nowUnix,
			ChannelID:     rel.ChannelId,
		}); lerr != nil {
			cm.logger.Warn("channel auto-seed record lease failed",
				"group_id", groupID,
				"channel_id", rel.ChannelId,
				"file", f.RelativePath,
				"err", lerr,
			)
		}
	}
}

// ChannelReleaseDir returns the deterministic local pool directory for an auto-seeded channel release.
func (cm *ChannelManager) ChannelReleaseDir(groupID, channelID string, infoHashV2 []byte) string {
	return filepath.Join(cm.poolDir, "channels", groupID, channelID, hex.EncodeToString(infoHashV2))
}

func (cm *ChannelManager) resolveAndValidateChannelVisibility(
	ctx context.Context,
	boundGroupIDs []string,
	requested pbv1.SwarmVisibility,
) (pbv1.SwarmVisibility, error) {
	type groupAndContract struct {
		group    *storage.GroupRecord
		contract *pbv1.GroupContract
	}

	loaded := make([]groupAndContract, 0, len(boundGroupIDs))
	for _, gid := range boundGroupIDs {
		g, c, err := cm.groups.GetGroupAndContract(ctx, gid)
		if err != nil {
			return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, fmt.Errorf("load bound group %s: %w", gid, err)
		}
		loaded = append(loaded, groupAndContract{group: g, contract: c})
	}

	target := requested
	if target == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		// Choose the strictest compatible default across all bound groups:
		// if all groups resolve to the same default, use it; otherwise fall back to ISOLATED.
		var candidate pbv1.SwarmVisibility
		allSame := true
		for i, gc := range loaded {
			resolved, err := contract.ResolveSwarmVisibility(gc.group.Tier, gc.contract, pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED)
			if err != nil {
				return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, fmt.Errorf("bound group %s: %w", gc.group.GroupID, err)
			}
			if i == 0 {
				candidate = resolved
			} else if resolved != candidate {
				allSame = false
			}
		}
		if allSame {
			target = candidate
		} else {
			target = pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED
		}
	}

	// Enforce ValidateSwarmVisibility on EVERY bound group before allowing publication.
	for _, gc := range loaded {
		if err := contract.ValidateSwarmVisibility(gc.group.Tier, gc.contract, target); err != nil {
			return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, fmt.Errorf("bound group %s: %w", gc.group.GroupID, err)
		}
	}
	return target, nil
}

func normalizeMaintainerKeys(creatorPub ed25519.PublicKey, extras [][]byte) ([][]byte, error) {
	if len(creatorPub) != ed25519.PublicKeySize {
		return nil, errors.New("invalid creator user public key")
	}

	seen := make(map[string]struct{}, len(extras)+1)
	out := make([][]byte, 0, len(extras)+1)

	addKey := func(k []byte) error {
		if len(k) != ed25519.PublicKeySize {
			return fmt.Errorf("invalid maintainer public key length %d (want %d)", len(k), ed25519.PublicKeySize)
		}
		hk := hex.EncodeToString(k)
		if _, dup := seen[hk]; dup {
			return nil
		}
		seen[hk] = struct{}{}
		out = append(out, append([]byte(nil), k...))
		return nil
	}

	if err := addKey(creatorPub); err != nil {
		return nil, err
	}
	for _, k := range extras {
		if err := addKey(k); err != nil {
			return nil, err
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i], out[j]) < 0
	})
	return out, nil
}

func dedupeAndSortStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	sort.Strings(out)
	return out
}

func deriveChannelLeaseID(groupID, channelID string, infoHashV2, piecesRoot []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte("channel-auto-seed|"))
	_, _ = h.Write([]byte(groupID))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(channelID))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write(infoHashV2)
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write(piecesRoot)
	return hex.EncodeToString(h.Sum(nil)[:16])
}
