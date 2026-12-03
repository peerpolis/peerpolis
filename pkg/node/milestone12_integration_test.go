package node

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func createM12Group(t *testing.T, ctx context.Context, client pbv1.DaemonServiceClient, name string, tier pbv1.GroupTier, allowBridge bool, defVis pbv1.SwarmVisibility) string {
	t.Helper()
	resp, err := client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name:                   name,
		Tier:                   tier,
		AllowPublicSwarmBridge: allowBridge,
		DefaultSwarmVisibility: defVis,
	})
	if err != nil {
		t.Fatalf("CreateGroup(%s): %v", name, err)
	}
	return resp.GetGroup().GetGroupId()
}

func findM12GroupByTier(t *testing.T, ctx context.Context, client pbv1.DaemonServiceClient, tier pbv1.GroupTier) *pbv1.GroupSummary {
	t.Helper()
	resp, err := client.ListGroups(ctx, &pbv1.ListGroupsRequest{})
	if err != nil {
		t.Fatalf("ListGroups: %v", err)
	}
	for _, g := range resp.GetGroups() {
		if g.GetTier() == tier {
			return g
		}
	}
	return nil
}

func writeM12ShareFile(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("mkdir share: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "track.flac"), []byte("peerpolis-m12-global-share-bytes"), 0o600); err != nil {
		t.Fatalf("write share file: %v", err)
	}
}

func globalMountForGroup(t *testing.T, ctx context.Context, client pbv1.DaemonServiceClient, groupID string) *pbv1.ShareMountInfo {
	t.Helper()
	resp, err := client.ListShares(ctx, &pbv1.ListSharesRequest{GroupId: groupID})
	if err != nil {
		t.Fatalf("ListShares(%s): %v", groupID, err)
	}
	for _, m := range resp.GetMounts() {
		if m.GetOrigin() == pbv1.ShareMountOrigin_SHARE_MOUNT_ORIGIN_GLOBAL {
			return m
		}
	}
	return nil
}

// TestMilestone12GlobalSharePropagationAndOverride proves the SPEC M12 verification scenario:
// one global folder propagates into 2 private groups, inherits each contract's visibility,
// per-group exclusion revokes only Group B, and SELF/PUBLIC are excluded automatically.
func TestMilestone12GlobalSharePropagationAndOverride(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	_, client := startHermeticM9Node(t, Config{DeviceName: "m12-propagate"})

	lockedGroup := createM12Group(t, ctx, client, "m12-locked",
		pbv1.GroupTier_GROUP_TIER_PRIVATE, false, pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED)
	bridgedGroup := createM12Group(t, ctx, client, "m12-bridged",
		pbv1.GroupTier_GROUP_TIER_PRIVATE, true, pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL)
	if _, err := client.JoinGroup(ctx, &pbv1.JoinGroupRequest{PublicGroup: true}); err != nil {
		t.Fatalf("JoinGroup(public): %v", err)
	}
	selfGroup := findM12GroupByTier(t, ctx, client, pbv1.GroupTier_GROUP_TIER_SELF)
	if selfGroup == nil {
		t.Fatalf("expected a SELF group")
	}
	publicGroup := findM12GroupByTier(t, ctx, client, pbv1.GroupTier_GROUP_TIER_PUBLIC)
	if publicGroup == nil {
		t.Fatalf("expected a PUBLIC group")
	}

	shareDir := filepath.Join(t.TempDir(), "music")
	writeM12ShareFile(t, shareDir)

	addResp, err := client.AddGlobalShareMount(ctx, &pbv1.AddGlobalShareMountRequest{
		LocalPath: shareDir,
		Title:     "M12 Global Music",
	})
	if err != nil {
		t.Fatalf("AddGlobalShareMount: %v", err)
	}
	if !addResp.GetPersisted() || addResp.GetShare().GetGlobalShareId() == "" {
		t.Fatalf("unexpected add response: %+v", addResp)
	}
	shareID := addResp.GetShare().GetGlobalShareId()

	stateFor := func(groupID string) *pbv1.GlobalShareGroupState {
		for _, g := range addResp.GetGroups() {
			if g.GetGroupId() == groupID {
				return g
			}
		}
		return nil
	}

	lockedState := stateFor(lockedGroup)
	if lockedState == nil || !lockedState.GetEnabled() ||
		lockedState.GetState() != pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE ||
		lockedState.GetEffectiveVisibility() != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		t.Fatalf("locked group state: %+v", lockedState)
	}
	if lockedState.GetManifestId() == "" {
		t.Fatalf("locked group manifest_id is empty")
	}
	bridgedState := stateFor(bridgedGroup)
	if bridgedState == nil || bridgedState.GetEffectiveVisibility() != pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL {
		t.Fatalf("bridged group state: %+v", bridgedState)
	}
	selfState := stateFor(selfGroup.GetGroupId())
	if selfState == nil || selfState.GetEnabled() ||
		selfState.GetExclusionReason() != pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_TIER_SELF {
		t.Fatalf("SELF group must be excluded: %+v", selfState)
	}
	publicState := stateFor(publicGroup.GetGroupId())
	if publicState == nil || publicState.GetEnabled() ||
		publicState.GetExclusionReason() != pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_TIER_PUBLIC_NOT_OPTED_IN {
		t.Fatalf("PUBLIC group must be excluded without opt-in: %+v", publicState)
	}
	if len(addResp.GetWarnings()) == 0 {
		t.Fatalf("expected a public-publish warning, got none")
	}

	// Derived mounts exist in both private groups and only there.
	lockedMount := globalMountForGroup(t, ctx, client, lockedGroup)
	if lockedMount == nil || lockedMount.GetLocalPath() != shareDir {
		t.Fatalf("locked global mount: %+v", lockedMount)
	}
	bridgedMount := globalMountForGroup(t, ctx, client, bridgedGroup)
	if bridgedMount == nil {
		t.Fatalf("bridged global mount missing")
	}
	if globalMountForGroup(t, ctx, client, selfGroup.GetGroupId()) != nil {
		t.Fatalf("SELF group must never receive a global mount")
	}
	if globalMountForGroup(t, ctx, client, publicGroup.GetGroupId()) != nil {
		t.Fatalf("PUBLIC group must not auto-mount a global share")
	}

	// Plane selection is the security-critical assertion: locked stays on privateClient.
	lockedSwarm, err := client.GetSwarmStatus(ctx, &pbv1.GetSwarmStatusRequest{
		GroupId: lockedGroup, InfoHashV2Hex: lockedMount.GetInfoHashV2Hex(),
	})
	if err != nil {
		t.Fatalf("GetSwarmStatus(locked): %v", err)
	}
	if lockedSwarm.GetStatus().GetClientPlane() != "private" {
		t.Fatalf("locked group must seed on privateClient, got %q", lockedSwarm.GetStatus().GetClientPlane())
	}
	bridgedSwarm, err := client.GetSwarmStatus(ctx, &pbv1.GetSwarmStatusRequest{
		GroupId: bridgedGroup, InfoHashV2Hex: bridgedMount.GetInfoHashV2Hex(),
	})
	if err != nil {
		t.Fatalf("GetSwarmStatus(bridged): %v", err)
	}
	if bridgedSwarm.GetStatus().GetClientPlane() != "public" {
		t.Fatalf("bridge-enabled group must seed on publicClient, got %q", bridgedSwarm.GetStatus().GetClientPlane())
	}

	// Per-group exclusion revokes Group B only.
	disableResp, err := client.SetGroupShareOverride(ctx, &pbv1.SetGroupShareOverrideRequest{
		GlobalShareId: shareID,
		GroupId:       bridgedGroup,
		Action:        pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_DISABLE,
	})
	if err != nil {
		t.Fatalf("SetGroupShareOverride(DISABLE): %v", err)
	}
	if disableResp.GetGroup().GetEnabled() {
		t.Fatalf("group B should be disabled: %+v", disableResp.GetGroup())
	}
	if globalMountForGroup(t, ctx, client, bridgedGroup) != nil {
		t.Fatalf("group B mount must be removed on disable")
	}
	if _, err := client.GetSwarmStatus(ctx, &pbv1.GetSwarmStatusRequest{
		GroupId: bridgedGroup, InfoHashV2Hex: bridgedMount.GetInfoHashV2Hex(),
	}); err == nil {
		t.Fatalf("group B public swarm must be dropped on disable")
	}
	if globalMountForGroup(t, ctx, client, lockedGroup) == nil {
		t.Fatalf("group A mount must survive group B exclusion")
	}
	lockedShares, err := client.ListShares(ctx, &pbv1.ListSharesRequest{GroupId: lockedGroup})
	if err != nil || len(lockedShares.GetManifests()) == 0 {
		t.Fatalf("group A catalog must stay populated: resp=%v err=%v", lockedShares, err)
	}

	// Re-enable republishes only Group B.
	enableResp, err := client.SetGroupShareOverride(ctx, &pbv1.SetGroupShareOverrideRequest{
		GlobalShareId: shareID,
		GroupId:       bridgedGroup,
		Action:        pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_ENABLE,
	})
	if err != nil {
		t.Fatalf("SetGroupShareOverride(ENABLE): %v", err)
	}
	if !enableResp.GetGroup().GetEnabled() || enableResp.GetManifestPublished() == false {
		t.Fatalf("group B should be re-materialized: %+v", enableResp)
	}
	if globalMountForGroup(t, ctx, client, bridgedGroup) == nil {
		t.Fatalf("group B mount must return after enable")
	}

	// Explicit PUBLIC opt-in pins PUBLIC_OPEN.
	publicEnable, err := client.SetGroupShareOverride(ctx, &pbv1.SetGroupShareOverrideRequest{
		GlobalShareId: shareID,
		GroupId:       publicGroup.GetGroupId(),
		Action:        pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_ENABLE,
	})
	if err != nil {
		t.Fatalf("SetGroupShareOverride(PUBLIC enable): %v", err)
	}
	if publicEnable.GetGroup().GetEffectiveVisibility() != pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN {
		t.Fatalf("PUBLIC opt-in must be PUBLIC_OPEN: %+v", publicEnable.GetGroup())
	}

	// Removal revokes every active group, drops the swarms and never deletes user files.
	removeResp, err := client.RemoveGlobalShareMount(ctx, &pbv1.RemoveGlobalShareMountRequest{GlobalShareId: shareID})
	if err != nil {
		t.Fatalf("RemoveGlobalShareMount: %v", err)
	}
	if removeResp.GetRevokedGroupCount() < 2 {
		t.Fatalf("expected at least 2 manifest revocations, got %d", removeResp.GetRevokedGroupCount())
	}
	for _, gid := range []string{lockedGroup, bridgedGroup, publicGroup.GetGroupId()} {
		if globalMountForGroup(t, ctx, client, gid) != nil {
			t.Fatalf("derived mount in group %s must be gone after removal", gid)
		}
	}
	if _, err := os.Stat(filepath.Join(shareDir, "track.flac")); err != nil {
		t.Fatalf("global-share removal must never delete user files: %v", err)
	}
	remaining, err := client.ListGlobalShareMounts(ctx, &pbv1.ListGlobalShareMountsRequest{})
	if err != nil {
		t.Fatalf("ListGlobalShareMounts after removal: %v", err)
	}
	if len(remaining.GetShares()) != 0 {
		t.Fatalf("global share must be deleted, got %+v", remaining.GetShares())
	}
	lockedCatalog, err := client.ListShares(ctx, &pbv1.ListSharesRequest{GroupId: lockedGroup})
	if err != nil {
		t.Fatalf("ListShares after removal: %v", err)
	}
	if len(lockedCatalog.GetManifests()) != 0 {
		t.Fatalf("revoked manifest must leave the catalog: %+v", lockedCatalog.GetManifests())
	}
}

// TestMilestone12ProvenanceAndStorageConfig proves an explicit mount survives global-share
// removal, user files are never deleted, and storage path updates are validated + restart-gated.
func TestMilestone12ProvenanceAndStorageConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	dataDir := t.TempDir()
	node1, client := startHermeticM9Node(t, Config{DeviceName: "m12-provenance", DataDir: dataDir})

	groupID := createM12Group(t, ctx, client, "m12-explicit",
		pbv1.GroupTier_GROUP_TIER_PRIVATE, false, pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED)

	shareDir := filepath.Join(t.TempDir(), "books")
	writeM12ShareFile(t, shareDir)
	shareFile := filepath.Join(shareDir, "track.flac")

	// Explicit mount first.
	explicitResp, err := client.AddShareMount(ctx, &pbv1.AddShareRequest{
		GroupId:   groupID,
		LocalPath: shareDir,
	})
	if err != nil {
		t.Fatalf("AddShareMount: %v", err)
	}
	explicitMountID := explicitResp.GetMount().GetMountId()
	if explicitResp.GetMount().GetOrigin() != pbv1.ShareMountOrigin_SHARE_MOUNT_ORIGIN_EXPLICIT {
		t.Fatalf("explicit mount origin: %v", explicitResp.GetMount().GetOrigin())
	}

	// Then register the same path globally: the group is shadowed, the explicit mount wins.
	addResp, err := client.AddGlobalShareMount(ctx, &pbv1.AddGlobalShareMountRequest{LocalPath: shareDir})
	if err != nil {
		t.Fatalf("AddGlobalShareMount: %v", err)
	}
	shareID := addResp.GetShare().GetGlobalShareId()
	var shadowed *pbv1.GlobalShareGroupState
	for _, g := range addResp.GetGroups() {
		if g.GetGroupId() == groupID {
			shadowed = g
		}
	}
	if shadowed == nil || shadowed.GetEnabled() ||
		shadowed.GetExclusionReason() != pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_SHADOWED_BY_EXPLICIT_MOUNT {
		t.Fatalf("expected SHADOWED_BY_EXPLICIT_MOUNT, got %+v", shadowed)
	}
	if m := globalMountForGroup(t, ctx, client, groupID); m != nil {
		t.Fatalf("a shadowed group must not carry a derived mount: %+v", m)
	}

	// Removing the global share must not touch the explicit mount or the user file.
	if _, err := client.RemoveGlobalShareMount(ctx, &pbv1.RemoveGlobalShareMountRequest{GlobalShareId: shareID}); err != nil {
		t.Fatalf("RemoveGlobalShareMount: %v", err)
	}
	shares, err := client.ListShares(ctx, &pbv1.ListSharesRequest{GroupId: groupID})
	if err != nil {
		t.Fatalf("ListShares: %v", err)
	}
	var found *pbv1.ShareMountInfo
	for _, m := range shares.GetMounts() {
		if m.GetMountId() == explicitMountID {
			found = m
		}
	}
	if found == nil || found.GetOrigin() != pbv1.ShareMountOrigin_SHARE_MOUNT_ORIGIN_EXPLICIT {
		t.Fatalf("explicit mount must survive global-share removal: %+v", shares.GetMounts())
	}
	if _, err := os.Stat(shareFile); err != nil {
		t.Fatalf("user share file must never be deleted: %v", err)
	}

	// Storage config: validate-only persists nothing, a real set is restart-gated.
	before, err := client.GetStorageConfig(ctx, &pbv1.GetStorageConfigRequest{})
	if err != nil {
		t.Fatalf("GetStorageConfig: %v", err)
	}
	if before.GetPool().GetPath() == "" || before.GetStoreUuid() == "" {
		t.Fatalf("unexpected storage config: %+v", before)
	}
	newPool := filepath.Join(t.TempDir(), "pool2")
	validateResp, err := client.SetStorageConfig(ctx, &pbv1.SetStorageConfigRequest{
		PoolDir:         newPool,
		CreateIfMissing: true,
		ValidateOnly:    true,
	})
	if err != nil {
		t.Fatalf("SetStorageConfig(validate_only): %v", err)
	}
	if validateResp.GetPersisted() || validateResp.GetConfig().GetConfiguredPoolDir() != newPool {
		t.Fatalf("validate_only must not persist: %+v", validateResp)
	}
	if _, err := os.Stat(pathsConfigPath(t, dataDir)); err == nil {
		// config.toml may already exist; assert it does not mention the candidate pool.
		data, rerr := os.ReadFile(pathsConfigPath(t, dataDir))
		if rerr == nil && strings.Contains(string(data), newPool) {
			t.Fatalf("validate_only wrote the candidate pool dir to config.toml")
		}
	}

	applyResp, err := client.SetStorageConfig(ctx, &pbv1.SetStorageConfigRequest{
		PoolDir:         newPool,
		CreateIfMissing: true,
	})
	if err != nil {
		t.Fatalf("SetStorageConfig: %v", err)
	}
	if !applyResp.GetPersisted() || !applyResp.GetConfig().GetRestartRequired() {
		t.Fatalf("apply must persist and report restart_required: %+v", applyResp)
	}
	if applyResp.GetConfig().GetActivePoolDir() != before.GetActivePoolDir() {
		t.Fatalf("active pool dir must not change before restart")
	}

	// Restart with relocation accepted: the new pool dir becomes active.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = node1.Stop(stopCtx)
	stopCancel()

	_, client2 := startHermeticM9Node(t, Config{
		DeviceName:              "m12-provenance",
		DataDir:                 dataDir,
		AcceptStorageRelocation: true,
	})
	after, err := client2.GetStorageConfig(ctx, &pbv1.GetStorageConfigRequest{})
	if err != nil {
		t.Fatalf("GetStorageConfig after restart: %v", err)
	}
	if filepath.Clean(after.GetActivePoolDir()) != filepath.Clean(newPool) {
		t.Fatalf("active pool after restart = %q, want %q", after.GetActivePoolDir(), newPool)
	}
	if after.GetRestartRequired() {
		t.Fatalf("restart_required should clear after restart: %+v", after)
	}
}

func pathsConfigPath(t *testing.T, dataDir string) string {
	t.Helper()
	paths, err := config.ResolvePaths(dataDir)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	return paths.ConfigPath
}
