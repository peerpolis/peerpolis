package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultGlobalShareRetryInterval = 60 * time.Second

// GlobalShareReconcilerConfig wires the single writer of derived (global-share materialized) mounts.
type GlobalShareReconcilerConfig struct {
	Repo           *storage.Repository
	Groups         *control.GroupManager
	Swarm          *data.SwarmEngine
	Watcher        *indexer.Watcher
	LocalUserID    string
	ProtectedPaths []string
	Clock          func() time.Time
	RetryInterval  time.Duration
	Logger         *slog.Logger
}

// GlobalShareReconciler materializes global shared folders into eligible groups.
//
// Exactly one goroutine (or one RPC holding the mutex) mutates derived mounts at a time, so the
// derived share_mounts rows always have a single writer (Milestone 12 invariant D1).
type GlobalShareReconciler struct {
	repo           *storage.Repository
	groups         *control.GroupManager
	swarm          *data.SwarmEngine
	watcher        *indexer.Watcher
	localUserID    string
	protectedPaths []string
	clock          func() time.Time
	retryInterval  time.Duration
	logger         *slog.Logger

	mu      sync.Mutex
	queue   chan string
	dirtyMu sync.Mutex
	dirty   map[string]struct{}
}

// NewGlobalShareReconciler validates the wiring.
func NewGlobalShareReconciler(cfg GlobalShareReconcilerConfig) (*GlobalShareReconciler, error) {
	if cfg.Repo == nil {
		return nil, errors.New("new global share reconciler: repository is required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	interval := cfg.RetryInterval
	if interval <= 0 {
		interval = defaultGlobalShareRetryInterval
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &GlobalShareReconciler{
		repo:           cfg.Repo,
		groups:         cfg.Groups,
		swarm:          cfg.Swarm,
		watcher:        cfg.Watcher,
		localUserID:    cfg.LocalUserID,
		protectedPaths: append([]string(nil), cfg.ProtectedPaths...),
		clock:          clock,
		retryInterval:  interval,
		logger:         logger,
		queue:          make(chan string, 64),
		dirty:          make(map[string]struct{}),
	}, nil
}

// ProtectedPaths returns the protected daemon directories used by path guards.
func (r *GlobalShareReconciler) ProtectedPaths() []string {
	return append([]string(nil), r.protectedPaths...)
}

// EnqueueGroup schedules an asynchronous reconcile for groupID. It never blocks and coalesces
// duplicates, so it is safe to call from fsnotify handlers and control-plane callbacks.
func (r *GlobalShareReconciler) EnqueueGroup(groupID string) {
	if r == nil || groupID == "" {
		return
	}
	r.dirtyMu.Lock()
	if _, exists := r.dirty[groupID]; exists {
		r.dirtyMu.Unlock()
		return
	}
	r.dirty[groupID] = struct{}{}
	r.dirtyMu.Unlock()
	select {
	case r.queue <- groupID:
	default:
		// Queue full: the dirty marker makes the retry ticker reconcile all groups.
	}
}

func (r *GlobalShareReconciler) dequeue(groupID string) {
	r.dirtyMu.Lock()
	delete(r.dirty, groupID)
	r.dirtyMu.Unlock()
}

// OnGroupJoined implements control.GroupLifecycleHook.
func (r *GlobalShareReconciler) OnGroupJoined(_ context.Context, groupID string) {
	r.EnqueueGroup(groupID)
}

// OnMountChanged is invoked by the mount watcher for derived mounts.
func (r *GlobalShareReconciler) OnMountChanged(_ context.Context, groupID, _ string) {
	r.EnqueueGroup(groupID)
}

// HandleGroupEvent re-evaluates a group when its contract or key epoch changes.
func (r *GlobalShareReconciler) HandleGroupEvent(_ context.Context, groupID string, ev *pbv1.GroupEvent) {
	// Only visibility- and key-affecting events change a materialization decision. Membership
	// updates for remote users do not, so they must not cause reconciliation churn.
	switch ev.GetEventType() {
	case "CONTRACT_UPDATE", "KEY_ROTATION":
		r.EnqueueGroup(groupID)
	}
}

// Run drains queued group reconciles and periodically retries pending/error states until ctx ends.
func (r *GlobalShareReconciler) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.retryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case groupID := <-r.queue:
			r.dequeue(groupID)
			if _, err := r.ReconcileGroup(ctx, groupID); err != nil && !errors.Is(err, context.Canceled) {
				r.logger.Warn("global share reconcile failed", "group_id", groupID, "err", err)
			}
		case <-ticker.C:
			if err := r.retryPending(ctx); err != nil && !errors.Is(err, context.Canceled) {
				r.logger.Warn("global share retry pass failed", "err", err)
			}
		}
	}
}

func (r *GlobalShareReconciler) retryPending(ctx context.Context) error {
	shares, err := r.repo.ListGlobalShareMounts(ctx)
	if err != nil {
		return err
	}
	needsRetry := false
	for _, share := range shares {
		states, serr := r.repo.ListGlobalShareGroupStates(ctx, share.GlobalShareID)
		if serr != nil {
			return serr
		}
		for _, st := range states {
			switch st.State {
			case pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_PENDING,
				pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ERROR:
				needsRetry = true
			}
			if st.PendingRevokeManifestID != "" {
				needsRetry = true
			}
		}
	}
	if !needsRetry {
		return nil
	}
	_, err = r.ReconcileAll(ctx)
	return err
}

// ReconcileAll reconciles every global share against every joined group.
func (r *GlobalShareReconciler) ReconcileAll(ctx context.Context) ([]*pbv1.GlobalShareGroupState, error) {
	shares, err := r.repo.ListGlobalShareMounts(ctx)
	if err != nil {
		return nil, err
	}
	if len(shares) == 0 {
		return nil, nil
	}
	groups, err := r.repo.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var (
		out  []*pbv1.GlobalShareGroupState
		errs []error
	)
	for _, share := range shares {
		states, serr := r.reconcileShareLocked(ctx, share, groups)
		out = append(out, states...)
		if serr != nil {
			errs = append(errs, serr)
		}
	}
	return out, errors.Join(errs...)
}

// ReconcileGroup reconciles every global share against one group.
func (r *GlobalShareReconciler) ReconcileGroup(ctx context.Context, groupID string) ([]*pbv1.GlobalShareGroupState, error) {
	if groupID == "" {
		return nil, errors.New("reconcile group: group_id is required")
	}
	shares, err := r.repo.ListGlobalShareMounts(ctx)
	if err != nil {
		return nil, err
	}
	if len(shares) == 0 {
		return nil, nil
	}
	group, err := r.repo.GetGroup(ctx, groupID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var (
		out  []*pbv1.GlobalShareGroupState
		errs []error
	)
	for _, share := range shares {
		states, serr := r.reconcileShareLocked(ctx, share, []storage.GroupRecord{*group})
		out = append(out, states...)
		if serr != nil {
			errs = append(errs, serr)
		}
	}
	return out, errors.Join(errs...)
}

// ReconcileShare reconciles one global share against every joined group.
func (r *GlobalShareReconciler) ReconcileShare(ctx context.Context, globalShareID string) ([]*pbv1.GlobalShareGroupState, error) {
	share, err := r.repo.GetGlobalShareMount(ctx, globalShareID)
	if err != nil {
		return nil, err
	}
	groups, err := r.repo.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reconcileShareLocked(ctx, *share, groups)
}

func (r *GlobalShareReconciler) reconcileShareLocked(ctx context.Context, share storage.GlobalShareRecord, groups []storage.GroupRecord) ([]*pbv1.GlobalShareGroupState, error) {
	derived, err := r.repo.ListDerivedShareMounts(ctx, share.GlobalShareID)
	if err != nil {
		return nil, err
	}
	derivedByGroup := make(map[string]storage.ShareMountRecord, len(derived))
	for _, m := range derived {
		derivedByGroup[m.GroupID] = m
	}

	var (
		out  []*pbv1.GlobalShareGroupState
		errs []error
	)
	for i := range groups {
		group := groups[i]
		st, serr := r.reconcileOneLocked(ctx, share, group, derivedByGroup[group.GroupID])
		if st != nil {
			out = append(out, st)
		}
		if serr != nil {
			errs = append(errs, fmt.Errorf("group %s: %w", group.GroupID, serr))
		}
	}
	return out, errors.Join(errs...)
}

func (r *GlobalShareReconciler) decideForGroup(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord) (control.GlobalShareGroupDecision, *bool, error) {
	localMember := true
	if r.localUserID != "" {
		if _, err := r.repo.GetGroupMember(ctx, group.GroupID, r.localUserID); err != nil {
			if !errors.Is(err, storage.ErrNotFound) {
				return control.GlobalShareGroupDecision{}, nil, err
			}
			localMember = false
		}
	}

	var override *bool
	if o, err := r.repo.GetGroupShareOverride(ctx, share.GlobalShareID, group.GroupID); err == nil {
		v := o.Enabled
		override = &v
	} else if !errors.Is(err, storage.ErrNotFound) {
		return control.GlobalShareGroupDecision{}, nil, err
	}

	shadowed, err := r.repo.HasExplicitShareMount(ctx, share.LocalPath, group.GroupID)
	if err != nil {
		return control.GlobalShareGroupDecision{}, nil, err
	}

	var activeContract *pbv1.GroupContract
	if group.Tier != pbv1.GroupTier_GROUP_TIER_SELF {
		c, cerr := r.repo.GetActiveGroupContract(ctx, group.GroupID)
		if cerr != nil && !errors.Is(cerr, storage.ErrNotFound) {
			return control.GlobalShareGroupDecision{}, nil, cerr
		}
		activeContract = c
	}

	decision, derr := control.DecideGlobalShareForGroup(control.GlobalShareGroupPolicyInput{
		Tier:                    group.Tier,
		Contract:                activeContract,
		GroupName:               group.Name,
		LocalMember:             localMember,
		Override:                override,
		ShadowedByExplicitMount: shadowed,
		ProtectedPath:           r.pathIsProtected(share.LocalPath),
	})
	return decision, override, derr
}

func (r *GlobalShareReconciler) reconcileOneLocked(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord, derived storage.ShareMountRecord) (*pbv1.GlobalShareGroupState, error) {
	now := r.clock().UTC().Unix()

	prev, err := r.repo.GetGlobalShareGroupState(ctx, share.GlobalShareID, group.GroupID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return nil, err
	}
	if prev == nil {
		prev = &storage.GlobalShareGroupStateRecord{
			GlobalShareID: share.GlobalShareID,
			GroupID:       group.GroupID,
		}
	}
	if prev, err = r.repairPendingRevokeLocked(ctx, share, group, prev); err != nil {
		return nil, err
	}

	decision, override, derr := r.decideForGroup(ctx, share, group)
	if derr != nil {
		return r.persistExcludedLocked(ctx, share, group, prev, override,
			pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_POLICY_VIOLATION, derr.Error(), now)
	}
	if !decision.Enabled {
		return r.persistExcludedLocked(ctx, share, group, prev, override, decision.ExclusionReason, "", now)
	}

	// Unchanged and healthy: keep the existing materialization untouched.
	if derived.GlobalShareID == share.GlobalShareID &&
		derived.GroupID == group.GroupID &&
		derived.SwarmVisibility == decision.Visibility &&
		prev.ManifestID != "" &&
		prev.PendingRevokeManifestID == "" &&
		r.swarmHealthy(ctx, group.GroupID, derived.InfoHashV2) {
		if files, ferr := r.repo.HasManifestFiles(ctx, group.GroupID, prev.ManifestID); ferr == nil && files {
			st := storage.GlobalShareGroupStateRecord{
				GlobalShareID:       share.GlobalShareID,
				GroupID:             group.GroupID,
				Enabled:             true,
				State:               pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE,
				ExclusionReason:     pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
				EffectiveVisibility: derived.SwarmVisibility,
				DerivedMountID:      derived.MountID,
				ManifestID:          prev.ManifestID,
				InfoHashV2:          derived.InfoHashV2,
				MaterializedAt:      prev.MaterializedAt,
				UpdatedAt:           now,
			}
			if err := r.repo.UpsertGlobalShareGroupState(ctx, st); err != nil {
				return nil, err
			}
			r.ensureWatcher(group.GroupID, share.LocalPath)
			return r.stateToProto(ctx, share, group, st, override), nil
		}
	}

	return r.materializeLocked(ctx, share, group, prev, override, decision.Visibility, now)
}

func (r *GlobalShareReconciler) repairPendingRevokeLocked(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord, prev *storage.GlobalShareGroupStateRecord) (*storage.GlobalShareGroupStateRecord, error) {
	if prev.PendingRevokeManifestID == "" {
		return prev, nil
	}
	manifestID := prev.PendingRevokeManifestID
	prev.PendingRevokeManifestID = ""
	prev.UpdatedAt = r.clock().UTC().Unix()
	if err := r.repo.UpsertGlobalShareGroupState(ctx, *prev); err != nil {
		return prev, err
	}
	if r.groups == nil {
		return prev, nil
	}
	if _, err := r.groups.RevokeManifest(ctx, group.GroupID, manifestID); err != nil {
		prev.PendingRevokeManifestID = manifestID
		prev.LastError = fmt.Sprintf("manifest revoke failed: %v", err)
		if uerr := r.repo.UpsertGlobalShareGroupState(ctx, *prev); uerr != nil {
			return prev, uerr
		}
		r.logger.Warn("global share manifest revoke failed", "global_share_id", share.GlobalShareID, "group_id", group.GroupID, "err", err)
	}
	return prev, nil
}

func (r *GlobalShareReconciler) materializeLocked(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord, prev *storage.GlobalShareGroupStateRecord, override *bool, visibility pbv1.SwarmVisibility, now int64) (*pbv1.GlobalShareGroupState, error) {
	if r.swarm == nil {
		return nil, errors.New("data plane is not initialized")
	}
	// Always drop the previous swarm first: closes read-only storage, unregisters the old
	// SwarmAuthToken, and guarantees a plane change never leaves a public swarm behind.
	if len(prev.InfoHashV2) == 32 {
		_ = r.swarm.DropSwarm(ctx, group.GroupID, prev.InfoHashV2, false)
	}

	excludes, err := r.repo.ListChildMountsOtherGroups(ctx, share.LocalPath, group.GroupID)
	if err != nil {
		return nil, err
	}

	manifest, err := r.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:              group.GroupID,
		LocalPath:            share.LocalPath,
		Title:                share.Title,
		SwarmVisibility:      visibility,
		GenerateHybrid:       visibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: share.RequestProactiveSeed,
		ExcludeSubpaths:      excludes,
		CreatedAt:            share.CreatedAt,
	})
	if err != nil {
		return r.persistErrorLocked(ctx, share, group, prev, override, fmt.Errorf("index and seed: %w", err), visibility, now)
	}

	if perr := r.assertManifestSafe(manifest, share.LocalPath); perr != nil {
		_ = r.swarm.DropSwarm(ctx, group.GroupID, manifest.InfoHashV2, false)
		return r.persistExcludedLocked(ctx, share, group, prev, override,
			pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_PROTECTED_PATH, perr.Error(), now)
	}

	mountID := storage.DeriveDerivedMountID(share.GlobalShareID, group.GroupID)
	derived := storage.ShareMountRecord{
		MountID:              mountID,
		LocalPath:            share.LocalPath,
		GroupID:              group.GroupID,
		RequestProactiveSeed: share.RequestProactiveSeed,
		SwarmVisibility:      manifest.SwarmVisibility,
		InfoHashV2:           manifest.InfoHashV2,
		InfoHashV1:           manifest.InfoHashV1,
		LastIndexedAt:        now,
		GlobalShareID:        share.GlobalShareID,
	}
	// Persist the FK-validated derived row BEFORE publishing: a removed global share can then
	// never produce a ghost MANIFEST_PUBLISH.
	if err := r.repo.UpsertDerivedShareMount(ctx, derived); err != nil {
		_ = r.swarm.DropSwarm(ctx, group.GroupID, manifest.InfoHashV2, false)
		if errors.Is(err, storage.ErrGlobalShareShadowed) {
			return r.persistExcludedLocked(ctx, share, group, prev, override,
				pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_SHADOWED_BY_EXPLICIT_MOUNT, "", now)
		}
		return r.persistErrorLocked(ctx, share, group, prev, override, fmt.Errorf("persist derived mount: %w", err), visibility, now)
	}

	if r.groups != nil {
		if _, perr := r.groups.PublishManifest(ctx, group.GroupID, manifest); perr != nil {
			return r.persistErrorLocked(ctx, share, group, prev, override, fmt.Errorf("publish manifest: %w", perr), visibility, now)
		}
	}

	st := storage.GlobalShareGroupStateRecord{
		GlobalShareID:           share.GlobalShareID,
		GroupID:                 group.GroupID,
		Enabled:                 true,
		State:                   pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE,
		ExclusionReason:         pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		EffectiveVisibility:     manifest.SwarmVisibility,
		DerivedMountID:          mountID,
		ManifestID:              manifest.ManifestId,
		PendingRevokeManifestID: prev.ManifestID,
		InfoHashV2:              manifest.InfoHashV2,
		MaterializedAt:          now,
		UpdatedAt:               now,
	}
	if st.PendingRevokeManifestID == manifest.ManifestId {
		st.PendingRevokeManifestID = ""
	}
	if err := r.repo.UpsertGlobalShareGroupState(ctx, st); err != nil {
		return nil, err
	}
	if st.PendingRevokeManifestID != "" {
		if prev, rerr := r.repairPendingRevokeLocked(ctx, share, group, &st); rerr != nil {
			return nil, rerr
		} else if prev != nil && prev.LastError != "" {
			st.LastError = prev.LastError
		}
	}
	if err := r.repo.TouchGlobalShareIndexed(ctx, share.GlobalShareID, now); err != nil {
		return nil, err
	}
	r.ensureWatcher(group.GroupID, share.LocalPath)
	return r.stateToProto(ctx, share, group, st, override), nil
}

func (r *GlobalShareReconciler) persistExcludedLocked(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord, prev *storage.GlobalShareGroupStateRecord, override *bool, reason pbv1.GlobalShareExclusionReason, lastErr string, now int64) (*pbv1.GlobalShareGroupState, error) {
	if r.swarm != nil && len(prev.InfoHashV2) == 32 {
		_ = r.swarm.DropSwarm(ctx, group.GroupID, prev.InfoHashV2, false)
	}
	if _, derr := r.repo.DeleteDerivedShareMount(ctx, share.GlobalShareID, group.GroupID); derr != nil && !errors.Is(derr, storage.ErrNotFound) {
		return nil, derr
	}
	r.removeWatcher(group.GroupID, share.LocalPath)

	st := storage.GlobalShareGroupStateRecord{
		GlobalShareID:           share.GlobalShareID,
		GroupID:                 group.GroupID,
		Enabled:                 false,
		State:                   pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_EXCLUDED,
		ExclusionReason:         reason,
		EffectiveVisibility:     pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PendingRevokeManifestID: prev.ManifestID,
		LastError:               lastErr,
		UpdatedAt:               now,
	}
	if err := r.repo.UpsertGlobalShareGroupState(ctx, st); err != nil {
		return nil, err
	}
	if st.PendingRevokeManifestID != "" {
		if repaired, rerr := r.repairPendingRevokeLocked(ctx, share, group, &st); rerr != nil {
			return nil, rerr
		} else if repaired != nil {
			st = *repaired
		}
	}
	return r.stateToProto(ctx, share, group, st, override), nil
}

func (r *GlobalShareReconciler) persistErrorLocked(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord, prev *storage.GlobalShareGroupStateRecord, override *bool, cause error, visibility pbv1.SwarmVisibility, now int64) (*pbv1.GlobalShareGroupState, error) {
	st := storage.GlobalShareGroupStateRecord{
		GlobalShareID:       share.GlobalShareID,
		GroupID:             group.GroupID,
		Enabled:             true,
		State:               pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ERROR,
		ExclusionReason:     pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		EffectiveVisibility: visibility,
		ManifestID:          prev.ManifestID,
		InfoHashV2:          prev.InfoHashV2,
		LastError:           cause.Error(),
		UpdatedAt:           now,
	}
	if err := r.repo.UpsertGlobalShareGroupState(ctx, st); err != nil {
		return nil, err
	}
	r.logger.Warn("global share materialization failed",
		"global_share_id", share.GlobalShareID,
		"group_id", group.GroupID,
		"visibility", visibility.String(),
		"err", st.LastError,
	)
	return r.stateToProto(ctx, share, group, st, override), cause
}

func (r *GlobalShareReconciler) swarmHealthy(ctx context.Context, groupID string, infoHash []byte) bool {
	if r.swarm == nil || len(infoHash) != 32 {
		return false
	}
	_, err := r.swarm.SwarmHealth(ctx, groupID, infoHash)
	return err == nil
}

func (r *GlobalShareReconciler) ensureWatcher(groupID, localPath string) {
	if r.watcher == nil {
		return
	}
	_ = r.watcher.AddMount(indexer.WatchTarget{GroupID: groupID, LocalPath: localPath})
}

func (r *GlobalShareReconciler) removeWatcher(groupID, localPath string) {
	if r.watcher == nil {
		return
	}
	r.watcher.RemoveMount(groupID, localPath)
}

func (r *GlobalShareReconciler) pathIsProtected(path string) bool {
	if path == "" {
		return true
	}
	return storage.ValidateProtectedPath(path, r.protectedPaths) != nil
}

func (r *GlobalShareReconciler) assertManifestSafe(manifest *pbv1.ContentManifest, root string) error {
	if manifest == nil {
		return errors.New("nil manifest")
	}
	for _, f := range manifest.Files {
		p := root
		if manifest.IsDirectory {
			p = filepath.Join(root, filepath.FromSlash(f.RelativePath))
		}
		if err := storage.ValidateProtectedPath(p, r.protectedPaths); err != nil {
			return fmt.Errorf("manifest contains protected path: %w", err)
		}
	}
	if err := storage.ValidateProtectedPath(root, r.protectedPaths); err != nil {
		return err
	}
	return nil
}

func (r *GlobalShareReconciler) overrideFor(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord) *bool {
	o, err := r.repo.GetGroupShareOverride(ctx, share.GlobalShareID, group.GroupID)
	if err != nil {
		return nil
	}
	v := o.Enabled
	return &v
}

func (r *GlobalShareReconciler) warningFor(ctx context.Context, groupID string, st storage.GlobalShareGroupStateRecord) string {
	if len(st.InfoHashV2) != 32 {
		return ""
	}
	if st.EffectiveVisibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		if n, err := r.repo.CountOtherGroupBridgedMountsByInfoHash(ctx, st.InfoHashV2, groupID); err == nil && n > 0 {
			return fmt.Sprintf("same content is published to the public swarm by %d other group(s); its info_hash_v2 is publicly derivable", n)
		}
		return ""
	}
	if n, err := r.repo.CountOtherGroupIsolatedMountsByInfoHash(ctx, st.InfoHashV2, groupID); err == nil && n > 0 {
		return fmt.Sprintf("same content is ISOLATED in %d other group(s); this share is publicly announced", n)
	}
	return ""
}

func (r *GlobalShareReconciler) stateToProto(ctx context.Context, share storage.GlobalShareRecord, group storage.GroupRecord, st storage.GlobalShareGroupStateRecord, override *bool) *pbv1.GlobalShareGroupState {
	return &pbv1.GlobalShareGroupState{
		GlobalShareId:       share.GlobalShareID,
		GroupId:             group.GroupID,
		GroupName:           group.Name,
		Tier:                group.Tier,
		Enabled:             st.Enabled,
		Overridden:          override != nil,
		ExclusionReason:     st.ExclusionReason,
		State:               st.State,
		EffectiveVisibility: st.EffectiveVisibility,
		ManifestId:          st.ManifestID,
		DerivedMountId:      st.DerivedMountID,
		LastError:           st.LastError,
		MaterializedAt:      st.MaterializedAt,
		UpdatedAt:           st.UpdatedAt,
		Warning:             r.warningFor(ctx, group.GroupID, st),
	}
}

func globalShareToProto(share storage.GlobalShareRecord, states []*pbv1.GlobalShareGroupState) *pbv1.GlobalShareMountInfo {
	info := &pbv1.GlobalShareMountInfo{
		GlobalShareId:        share.GlobalShareID,
		LocalPath:            share.LocalPath,
		Title:                share.Title,
		RequestProactiveSeed: share.RequestProactiveSeed,
		CreatedAt:            share.CreatedAt,
		UpdatedAt:            share.UpdatedAt,
		LastIndexedAt:        share.LastIndexedAt,
	}
	for _, st := range states {
		switch st.GetState() {
		case pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE:
			info.ActiveGroupCount++
		case pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_PENDING:
			info.PendingGroupCount++
		case pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ERROR:
			info.ErrorGroupCount++
		case pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_EXCLUDED:
			info.ExcludedGroupCount++
		}
	}
	return info
}

// AddGlobalShare registers (or updates) a global share and materializes it unless skipped.
func (r *GlobalShareReconciler) AddGlobalShare(ctx context.Context, req *pbv1.AddGlobalShareMountRequest) (*pbv1.AddGlobalShareMountResponse, error) {
	absPath, err := normalizeLocalMountPath(strings.TrimSpace(req.GetLocalPath()))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", storage.ErrStoragePathInvalid, err)
	}
	if err := storage.ValidateProtectedPath(absPath, r.protectedPaths); err != nil {
		return nil, err
	}
	if _, err := statSharePath(absPath); err != nil {
		return nil, err
	}

	now := r.clock().UTC().Unix()
	record := storage.GlobalShareRecord{
		GlobalShareID:        storage.DeriveGlobalShareID(absPath),
		LocalPath:            absPath,
		Title:                strings.TrimSpace(req.GetTitle()),
		RequestProactiveSeed: req.GetRequestProactiveSeed(),
		CreatedAt:            now,
		UpdatedAt:            now,
	}
	if existing, gerr := r.repo.GetGlobalShareMountByPath(ctx, absPath); gerr == nil {
		record.CreatedAt = existing.CreatedAt
		record.LastIndexedAt = existing.LastIndexedAt
		if record.Title == "" {
			record.Title = existing.Title
		}
	} else if !errors.Is(gerr, storage.ErrGlobalShareNotFound) {
		return nil, gerr
	}

	if req.GetPreviewOnly() {
		groups, lerr := r.repo.ListGroups(ctx)
		if lerr != nil {
			return nil, lerr
		}
		resp := &pbv1.AddGlobalShareMountResponse{Persisted: false}
		var states []*pbv1.GlobalShareGroupState
		for i := range groups {
			decision, override, derr := r.decideForGroup(ctx, record, groups[i])
			if derr != nil {
				continue
			}
			st := storage.GlobalShareGroupStateRecord{
				GlobalShareID:       record.GlobalShareID,
				GroupID:             groups[i].GroupID,
				Enabled:             decision.Enabled,
				State:               pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_PENDING,
				ExclusionReason:     decision.ExclusionReason,
				EffectiveVisibility: decision.Visibility,
				UpdatedAt:           now,
			}
			states = append(states, r.stateToProto(ctx, record, groups[i], st, override))
		}
		resp.Groups = states
		resp.Share = globalShareToProto(record, states)
		resp.Warnings = append(resp.Warnings, r.publishWarnings(states)...)
		return resp, nil
	}

	persisted, err := r.repo.UpsertGlobalShareMount(ctx, record)
	if err != nil {
		return nil, err
	}

	var states []*pbv1.GlobalShareGroupState
	if req.GetSkipMaterialization() {
		groups, lerr := r.repo.ListGroups(ctx)
		if lerr != nil {
			return nil, lerr
		}
		r.mu.Lock()
		for i := range groups {
			decision, override, derr := r.decideForGroup(ctx, *persisted, groups[i])
			if derr != nil || !decision.Enabled {
				continue
			}
			ps := storage.GlobalShareGroupStateRecord{
				GlobalShareID:       persisted.GlobalShareID,
				GroupID:             groups[i].GroupID,
				Enabled:             true,
				State:               pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_PENDING,
				ExclusionReason:     pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
				EffectiveVisibility: decision.Visibility,
				UpdatedAt:           now,
			}
			if uerr := r.repo.UpsertGlobalShareGroupState(ctx, ps); uerr == nil {
				states = append(states, r.stateToProto(ctx, *persisted, groups[i], ps, override))
			}
		}
		r.mu.Unlock()
	} else {
		states, err = r.ReconcileShare(ctx, persisted.GlobalShareID)
		if err != nil && len(states) == 0 {
			return nil, err
		}
	}

	resp := &pbv1.AddGlobalShareMountResponse{
		Share:     globalShareToProto(*persisted, states),
		Groups:    states,
		Persisted: true,
	}
	resp.Warnings = append(resp.Warnings, r.publishWarnings(states)...)
	return resp, nil
}

func (r *GlobalShareReconciler) publishWarnings(states []*pbv1.GlobalShareGroupState) []string {
	var bridged []string
	for _, st := range states {
		if st.GetState() == pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE &&
			st.GetEffectiveVisibility() != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
			bridged = append(bridged, st.GetGroupId())
		}
	}
	if len(bridged) == 0 {
		return nil
	}
	return []string{fmt.Sprintf("this share will be published to the public BitTorrent swarm in %d group(s): %s",
		len(bridged), strings.Join(bridged, ", "))}
}

// ListGlobalShares returns global shares plus their per-group materialization states.
func (r *GlobalShareReconciler) ListGlobalShares(ctx context.Context, globalShareID, groupID string) (*pbv1.ListGlobalShareMountsResponse, error) {
	var shares []storage.GlobalShareRecord
	if globalShareID != "" {
		share, err := r.repo.GetGlobalShareMount(ctx, globalShareID)
		if err != nil {
			return nil, err
		}
		shares = []storage.GlobalShareRecord{*share}
	} else {
		all, err := r.repo.ListGlobalShareMounts(ctx)
		if err != nil {
			return nil, err
		}
		shares = all
	}
	groups, err := r.repo.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	groupByID := make(map[string]storage.GroupRecord, len(groups))
	for _, g := range groups {
		groupByID[g.GroupID] = g
	}

	resp := &pbv1.ListGlobalShareMountsResponse{}
	for _, share := range shares {
		records, serr := r.repo.ListGlobalShareGroupStates(ctx, share.GlobalShareID)
		if serr != nil {
			return nil, serr
		}
		var states []*pbv1.GlobalShareGroupState
		for _, rec := range records {
			if groupID != "" && rec.GroupID != groupID {
				continue
			}
			g, ok := groupByID[rec.GroupID]
			if !ok {
				continue
			}
			override := r.overrideFor(ctx, share, g)
			states = append(states, r.stateToProto(ctx, share, g, rec, override))
		}
		resp.Shares = append(resp.Shares, globalShareToProto(share, states))
		resp.Groups = append(resp.Groups, states...)
	}
	return resp, nil
}

// RemoveGlobalShare revokes manifests, drops swarms and deletes a global share.
func (r *GlobalShareReconciler) RemoveGlobalShare(ctx context.Context, req *pbv1.RemoveGlobalShareMountRequest) (*pbv1.RemoveGlobalShareMountResponse, error) {
	var (
		share *storage.GlobalShareRecord
		err   error
	)
	switch {
	case strings.TrimSpace(req.GetGlobalShareId()) != "":
		share, err = r.repo.GetGlobalShareMount(ctx, strings.TrimSpace(req.GetGlobalShareId()))
	case strings.TrimSpace(req.GetLocalPath()) != "":
		abs, nerr := normalizeLocalMountPath(strings.TrimSpace(req.GetLocalPath()))
		if nerr != nil {
			return nil, fmt.Errorf("%w: %v", storage.ErrStoragePathInvalid, nerr)
		}
		share, err = r.repo.GetGlobalShareMountByPath(ctx, abs)
	default:
		return nil, fmt.Errorf("%w: global_share_id or local_path is required", storage.ErrStoragePathInvalid)
	}
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	derived, err := r.repo.ListDerivedShareMounts(ctx, share.GlobalShareID)
	if err != nil {
		return nil, err
	}
	states, err := r.repo.ListGlobalShareGroupStates(ctx, share.GlobalShareID)
	if err != nil {
		return nil, err
	}
	stateByGroup := make(map[string]storage.GlobalShareGroupStateRecord, len(states))
	for _, st := range states {
		stateByGroup[st.GroupID] = st
	}

	revoked := 0
	// Revoke first: abort with nothing changed if a revoke fails.
	if !req.GetKeepManifests() && r.groups != nil {
		for _, m := range derived {
			st := stateByGroup[m.GroupID]
			if st.ManifestID == "" {
				continue
			}
			other, cerr := r.repo.CountShareMountsByInfoHash(ctx, m.GroupID, m.InfoHashV2, m.MountID)
			if cerr != nil {
				return nil, cerr
			}
			if other > 0 {
				continue
			}
			if _, rerr := r.groups.RevokeManifest(ctx, m.GroupID, st.ManifestID); rerr != nil {
				return nil, fmt.Errorf("revoke manifest in group %s: %w", m.GroupID, rerr)
			}
			revoked++
		}
	}

	for _, m := range derived {
		if r.swarm != nil && len(m.InfoHashV2) == 32 {
			_ = r.swarm.DropSwarm(ctx, m.GroupID, m.InfoHashV2, false)
		}
		r.removeWatcher(m.GroupID, share.LocalPath)
		if _, derr := r.repo.DeleteDerivedShareMount(ctx, share.GlobalShareID, m.GroupID); derr != nil && !errors.Is(derr, storage.ErrNotFound) {
			return nil, derr
		}
	}

	removed, err := r.repo.DeleteGlobalShareMount(ctx, share.GlobalShareID)
	if err != nil {
		return nil, err
	}

	resp := &pbv1.RemoveGlobalShareMountResponse{
		RemovedShare:      globalShareToProto(*removed, nil),
		RevokedGroupCount: uint32(revoked),
	}
	for _, st := range states {
		resp.Groups = append(resp.Groups, &pbv1.GlobalShareGroupState{
			GlobalShareId:   removed.GlobalShareID,
			GroupId:         st.GroupID,
			State:           pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_EXCLUDED,
			ExclusionReason: pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_NONE,
		})
	}
	return resp, nil
}

// SetOverride applies an ENABLE/DISABLE/CLEAR action and reconciles the affected group.
func (r *GlobalShareReconciler) SetOverride(ctx context.Context, req *pbv1.SetGroupShareOverrideRequest) (*pbv1.SetGroupShareOverrideResponse, error) {
	if req.GetAction() == pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_UNSPECIFIED {
		return nil, fmt.Errorf("%w: action is required", storage.ErrStoragePathInvalid)
	}
	globalShareID := strings.TrimSpace(req.GetGlobalShareId())
	groupID := strings.TrimSpace(req.GetGroupId())
	if globalShareID == "" || groupID == "" {
		return nil, fmt.Errorf("%w: global_share_id and group_id are required", storage.ErrStoragePathInvalid)
	}
	share, err := r.repo.GetGlobalShareMount(ctx, globalShareID)
	if err != nil {
		return nil, err
	}
	group, err := r.repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, err
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF &&
		req.GetAction() != pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_CLEAR {
		return nil, fmt.Errorf("%w: GROUP_TIER_SELF never receives global shares", storage.ErrStoragePathInvalid)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	prev, perr := r.repo.GetGlobalShareGroupState(ctx, globalShareID, groupID)
	if perr != nil && !errors.Is(perr, storage.ErrNotFound) {
		return nil, perr
	}

	now := r.clock().UTC().Unix()
	switch req.GetAction() {
	case pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_ENABLE:
		err = r.repo.SetGroupShareOverride(ctx, globalShareID, groupID, true, now)
	case pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_DISABLE:
		err = r.repo.SetGroupShareOverride(ctx, globalShareID, groupID, false, now)
	case pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_CLEAR:
		err = r.repo.DeleteGroupShareOverride(ctx, globalShareID, groupID)
		if errors.Is(err, storage.ErrNotFound) {
			err = nil
		}
	}
	if err != nil {
		return nil, err
	}

	states, rerr := r.reconcileShareLocked(ctx, *share, []storage.GroupRecord{*group})
	resp := &pbv1.SetGroupShareOverrideResponse{}
	if prev != nil {
		resp.ManifestRevoked = prev.State == pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE
	}
	for _, st := range states {
		if st.GetGroupId() != groupID {
			continue
		}
		resp.Group = st
		resp.ManifestPublished = st.GetState() == pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE
		if resp.ManifestRevoked && resp.ManifestPublished {
			resp.ManifestRevoked = false
		}
	}
	if rerr != nil && resp.Group == nil {
		return nil, rerr
	}
	return resp, nil
}

// ClaimPathForExplicit converts a derived mount to an explicit mount, returning the stale derived
// manifest ID so the caller can revoke it after publishing the explicit manifest.
func (r *GlobalShareReconciler) ClaimPathForExplicit(ctx context.Context, m storage.ShareMountRecord) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.repo.ClaimPathForExplicit(ctx, m)
}

// RevokeStaleManifest revokes a previously published derived manifest after an explicit claim.
func (r *GlobalShareReconciler) RevokeStaleManifest(ctx context.Context, groupID, manifestID string) error {
	if manifestID == "" || r.groups == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, err := r.groups.RevokeManifest(ctx, groupID, manifestID); err != nil {
		return fmt.Errorf("revoke stale derived manifest: %w", err)
	}
	return nil
}

// statSharePath validates that a global-share path exists and is a file or directory.
func statSharePath(path string) (os.FileInfo, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %q: %v", storage.ErrStoragePathInvalid, path, err)
	}
	if !st.IsDir() && !st.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: %q is neither a regular file nor a directory", storage.ErrStoragePathInvalid, path)
	}
	return st, nil
}

// mapGlobalShareError translates storage/control errors into gRPC status codes.
func mapGlobalShareError(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storage.ErrStoragePathInvalid), errors.Is(err, storage.ErrStoragePathOverlap):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, storage.ErrGlobalShareNotFound):
		return status.Errorf(codes.NotFound, "%s: global share not found", op)
	case errors.Is(err, storage.ErrNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, storage.ErrGlobalShareHasDerivedMounts), errors.Is(err, storage.ErrGlobalShareShadowed):
		return status.Errorf(codes.FailedPrecondition, "%s: %v", op, err)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}
