package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func newGlobalShareTestRepo(t *testing.T) *Repository {
	t.Helper()
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	return NewRepository(db)
}

func createTestGroup(t *testing.T, repo *Repository, groupID string, tier pbv1.GroupTier) {
	t.Helper()
	if err := repo.CreateGroup(context.Background(), GroupRecord{
		GroupID:   groupID,
		Name:      groupID,
		Tier:      tier,
		KeyEpoch:  1,
		CreatedAt: 1,
	}); err != nil {
		t.Fatalf("CreateGroup(%s): %v", groupID, err)
	}
}

func TestDeriveGlobalShareIDs(t *testing.T) {
	a := DeriveGlobalShareID("/srv/music")
	if a != DeriveGlobalShareID("/srv/music/") {
		t.Fatalf("global share id must be stable across path cleaning")
	}
	if a == DeriveGlobalShareID("/srv/other") {
		t.Fatalf("different paths must derive different ids")
	}
	derived := DeriveDerivedMountID(a, "group-1")
	if derived == DeriveDerivedMountID(a, "group-2") {
		t.Fatalf("derived mount ids must be group-scoped")
	}
	if len(derived) != 32 {
		t.Fatalf("derived mount id length = %d, want 32 hex chars", len(derived))
	}
}

func TestGlobalShareCRUDAndProvenance(t *testing.T) {
	ctx := context.Background()
	repo := newGlobalShareTestRepo(t)
	createTestGroup(t, repo, "g1", pbv1.GroupTier_GROUP_TIER_PRIVATE)
	createTestGroup(t, repo, "g2", pbv1.GroupTier_GROUP_TIER_PRIVATE)

	path := filepath.Join(t.TempDir(), "music")
	if err := os.MkdirAll(path, 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	shareID := DeriveGlobalShareID(path)

	share, err := repo.UpsertGlobalShareMount(ctx, GlobalShareRecord{
		GlobalShareID: shareID,
		LocalPath:     path,
		Title:         "Music",
		CreatedAt:     100,
		UpdatedAt:     100,
	})
	if err != nil {
		t.Fatalf("UpsertGlobalShareMount: %v", err)
	}
	if share.GlobalShareID != shareID || share.CreatedAt != 100 {
		t.Fatalf("unexpected share: %+v", share)
	}

	// Re-upserting keeps created_at stable (derived manifest IDs must not churn).
	share, err = repo.UpsertGlobalShareMount(ctx, GlobalShareRecord{
		GlobalShareID: shareID,
		LocalPath:     path,
		Title:         "Music v2",
		CreatedAt:     500,
		UpdatedAt:     500,
	})
	if err != nil {
		t.Fatalf("UpsertGlobalShareMount(update): %v", err)
	}
	if share.CreatedAt != 100 || share.Title != "Music v2" {
		t.Fatalf("created_at must be preserved on update: %+v", share)
	}

	derivedID := DeriveDerivedMountID(shareID, "g1")
	if err := repo.UpsertDerivedShareMount(ctx, ShareMountRecord{
		MountID:         derivedID,
		LocalPath:       path,
		GroupID:         "g1",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		InfoHashV2:      make([]byte, 32),
		LastIndexedAt:   100,
		GlobalShareID:   shareID,
	}); err != nil {
		t.Fatalf("UpsertDerivedShareMount: %v", err)
	}
	mounts, err := repo.ListShareMounts(ctx, "g1")
	if err != nil || len(mounts) != 1 || !mounts[0].IsDerived() || mounts[0].GlobalShareID != shareID {
		t.Fatalf("derived mount provenance lost: %+v err=%v", mounts, err)
	}

	// A global share with derived mounts may not be deleted (FK RESTRICT, clear error).
	if _, err := repo.DeleteGlobalShareMount(ctx, shareID); !errors.Is(err, ErrGlobalShareHasDerivedMounts) {
		t.Fatalf("DeleteGlobalShareMount with derived mounts: err=%v, want ErrGlobalShareHasDerivedMounts", err)
	}

	// Explicit claim must replace the derived row, preserve the share state and return the
	// previously published manifest ID so the caller can revoke it.
	if err := repo.UpsertGlobalShareGroupState(ctx, GlobalShareGroupStateRecord{
		GlobalShareID:       shareID,
		GroupID:             "g1",
		Enabled:             true,
		State:               pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_ACTIVE,
		EffectiveVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		DerivedMountID:      derivedID,
		ManifestID:          "manifest-1",
		InfoHashV2:          make([]byte, 32),
		UpdatedAt:           100,
	}); err != nil {
		t.Fatalf("UpsertGlobalShareGroupState: %v", err)
	}
	explicitMountID := "explicit-mount-id"
	prevManifest, err := repo.ClaimPathForExplicit(ctx, ShareMountRecord{
		MountID:         explicitMountID,
		LocalPath:       path,
		GroupID:         "g1",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		InfoHashV2:      make([]byte, 32),
		LastIndexedAt:   200,
	})
	if err != nil {
		t.Fatalf("ClaimPathForExplicit: %v", err)
	}
	if prevManifest != "manifest-1" {
		t.Fatalf("prevManifest = %q, want manifest-1", prevManifest)
	}
	mounts, err = repo.ListShareMounts(ctx, "g1")
	if err != nil || len(mounts) != 1 {
		t.Fatalf("mounts after claim: %+v err=%v", mounts, err)
	}
	if mounts[0].IsDerived() || mounts[0].MountID != explicitMountID {
		t.Fatalf("claim must produce an explicit row: %+v", mounts[0])
	}
	st, err := repo.GetGlobalShareGroupState(ctx, shareID, "g1")
	if err != nil {
		t.Fatalf("GetGlobalShareGroupState: %v", err)
	}
	if st.State != pbv1.GlobalShareMaterializationState_GLOBAL_SHARE_MATERIALIZATION_STATE_EXCLUDED ||
		st.ExclusionReason != pbv1.GlobalShareExclusionReason_GLOBAL_SHARE_EXCLUSION_REASON_SHADOWED_BY_EXPLICIT_MOUNT ||
		st.PendingRevokeManifestID != "manifest-1" {
		t.Fatalf("unexpected shadowed state: %+v", st)
	}

	// A derived upsert must never convert the explicit row back into a derived one.
	if err := repo.UpsertDerivedShareMount(ctx, ShareMountRecord{
		MountID:       DeriveDerivedMountID(shareID, "g1"),
		LocalPath:     path,
		GroupID:       "g1",
		GlobalShareID: shareID,
	}); !errors.Is(err, ErrGlobalShareShadowed) {
		t.Fatalf("UpsertDerivedShareMount over explicit row: err=%v, want ErrGlobalShareShadowed", err)
	}

	// Overrides round-trip and can be cleared.
	if err := repo.SetGroupShareOverride(ctx, shareID, "g2", false, 300); err != nil {
		t.Fatalf("SetGroupShareOverride: %v", err)
	}
	ov, err := repo.GetGroupShareOverride(ctx, shareID, "g2")
	if err != nil || ov.Enabled {
		t.Fatalf("override: %+v err=%v", ov, err)
	}
	if err := repo.DeleteGroupShareOverride(ctx, shareID, "g2"); err != nil {
		t.Fatalf("DeleteGroupShareOverride: %v", err)
	}
	if _, err := repo.GetGroupShareOverride(ctx, shareID, "g2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("override should be gone, err=%v", err)
	}

	// Delete works once derived rows are gone (the explicit row is not derived).
	if err := repo.DeleteGlobalShareGroupState(ctx, shareID, "g1"); err != nil {
		t.Fatalf("DeleteGlobalShareGroupState: %v", err)
	}
	if _, err := repo.DeleteGlobalShareMount(ctx, shareID); err != nil {
		t.Fatalf("DeleteGlobalShareMount: %v", err)
	}
}

func TestStorageMarkerOwnership(t *testing.T) {
	dir := t.TempDir()
	if err := WriteStorageMarker(dir, StorageMarker{Kind: "pool", StoreUUID: "store-a"}); err != nil {
		t.Fatalf("WriteStorageMarker: %v", err)
	}
	if err := VerifyManagedRoot(dir, "store-a"); err != nil {
		t.Fatalf("VerifyManagedRoot(own): %v", err)
	}
	if err := VerifyManagedRoot(dir, "store-b"); !errors.Is(err, ErrStorageRootForeign) {
		t.Fatalf("VerifyManagedRoot(foreign): err=%v", err)
	}

	unowned := t.TempDir()
	if err := os.WriteFile(filepath.Join(unowned, "user-file.txt"), []byte("data"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := VerifyManagedRoot(unowned, "store-a"); !errors.Is(err, ErrStorageRootUnowned) {
		t.Fatalf("VerifyManagedRoot(unowned): err=%v", err)
	}
	// A non-empty unmarked directory may never be claimed.
	if err := ClaimStorageRoot(unowned, "pool", "store-a", "user", false); !errors.Is(err, ErrStoragePathNotEmpty) {
		t.Fatalf("ClaimStorageRoot(non-empty): err=%v", err)
	}
	// A foreign marker is never overwritten.
	foreign := t.TempDir()
	if err := WriteStorageMarker(foreign, StorageMarker{Kind: "pool", StoreUUID: "store-b"}); err != nil {
		t.Fatalf("WriteStorageMarker(foreign): %v", err)
	}
	if err := ClaimStorageRoot(foreign, "pool", "store-a", "user", false); !errors.Is(err, ErrStorageRootForeign) {
		t.Fatalf("ClaimStorageRoot(foreign): err=%v", err)
	}
	// Empty directories are claimable; layout ownership self-heals a missing marker.
	empty := t.TempDir()
	if err := ClaimStorageRoot(empty, "cache", "store-a", "user", false); err != nil {
		t.Fatalf("ClaimStorageRoot(empty): %v", err)
	}
	selfHeal := t.TempDir()
	if err := ClaimStorageRoot(selfHeal, "pool", "store-a", "user", true); err != nil {
		t.Fatalf("ClaimStorageRoot(layout-owned): %v", err)
	}
}

func TestGCRefusesUnownedStorageRoot(t *testing.T) {
	ctx := context.Background()
	repo := newGlobalShareTestRepo(t)

	poolDir := t.TempDir()
	cacheDir := t.TempDir()
	orphan := filepath.Join(cacheDir, "orphan.bin")
	if err := os.WriteFile(orphan, []byte("keep-me"), 0o600); err != nil {
		t.Fatalf("write orphan: %v", err)
	}

	gc, err := NewStorageGC(repo, GCConfig{
		GroupPoolDir:       poolDir,
		StreamCacheDir:     cacheDir,
		StoreUUID:          "store-a",
		RequireMarker:      true,
		DisableGracePeriod: true,
	})
	if err != nil {
		t.Fatalf("NewStorageGC: %v", err)
	}
	if _, err := gc.RunOnce(ctx, false); err == nil {
		t.Fatalf("RunOnce must refuse an unowned storage root")
	}
	if _, err := os.Stat(orphan); err != nil {
		t.Fatalf("user file inside an unowned root must not be deleted: %v", err)
	}

	// With ownership markers the sweep proceeds.
	if err := WriteStorageMarker(poolDir, StorageMarker{Kind: "pool", StoreUUID: "store-a"}); err != nil {
		t.Fatalf("marker pool: %v", err)
	}
	if err := WriteStorageMarker(cacheDir, StorageMarker{Kind: "cache", StoreUUID: "store-a"}); err != nil {
		t.Fatalf("marker cache: %v", err)
	}
	if _, err := gc.RunOnce(ctx, false); err != nil {
		t.Fatalf("RunOnce with owned roots: %v", err)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owned cache orphan should be reclaimed, err=%v", err)
	}
}

func TestValidateProtectedPathSymmetric(t *testing.T) {
	protected := []string{"/data/peerpolis"}
	cases := []struct {
		name    string
		path    string
		wantErr bool
	}{
		{"exact", "/data/peerpolis", true},
		{"descendant", "/data/peerpolis/identity", true},
		{"ancestor", "/data", true},
		{"home", "/home/user", false},
		{"sibling", "/data/other", false},
		{"root", string(filepath.Separator), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateProtectedPath(tc.path, protected)
			if tc.wantErr && err == nil {
				t.Fatalf("ValidateProtectedPath(%q) = nil, want error", tc.path)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("ValidateProtectedPath(%q) = %v, want nil", tc.path, err)
			}
		})
	}
}

func TestMigration007Schema(t *testing.T) {
	ctx := context.Background()
	repo := newGlobalShareTestRepo(t)
	_ = repo

	tables := map[string]bool{}
	rows, err := repo.db.SQL().QueryContext(ctx,
		`SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		t.Fatalf("query sqlite_master: %v", err)
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table: %v", err)
		}
		tables[name] = true
	}
	_ = rows.Close()
	for _, want := range []string{"global_share_mounts", "global_share_group_states", "group_share_overrides", "storage_layout"} {
		if !tables[want] {
			t.Fatalf("migration 007 missing table %q", want)
		}
	}

	var count int
	if err := repo.db.SQL().QueryRowContext(ctx,
		`SELECT COUNT(1) FROM pragma_table_info('share_mounts') WHERE name = 'global_share_id'`).Scan(&count); err != nil {
		t.Fatalf("pragma table_info: %v", err)
	}
	if count != 1 {
		t.Fatalf("share_mounts.global_share_id column missing")
	}
	if err := repo.db.SQL().QueryRowContext(ctx, `PRAGMA foreign_key_check`).Scan(new(any)); err == nil {
		t.Fatalf("foreign_key_check should return no rows")
	}
}
