package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func openTestRepo(t *testing.T) (*Repository, *DB) {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return NewRepository(db), db
}

func makeSignedTestEvent(t *testing.T, id *ppcrypto.Identity, groupID string, parents []string, ts int64, eventType string, payload []byte) *pbv1.GroupEvent {
	t.Helper()
	ev := &pbv1.GroupEvent{
		GroupId:        groupID,
		KeyEpoch:       1,
		ParentEventIds: parents,
		Timestamp:      ts,
		EventType:      eventType,
		Payload:        payload,
	}
	if err := id.SignGroupEvent(ev); err != nil {
		t.Fatalf("SignGroupEvent: %v", err)
	}
	return ev
}

func TestRepositoryGroupsAndMembers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, _ := openTestRepo(t)

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	alice, err := ppcrypto.GenerateIdentity("alice-laptop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	if err := repo.UpsertPeer(ctx, PeerRecord{
		UserID:      alice.UserID(),
		UserPubKey:  alice.UserPublicKey(),
		DisplayName: "Alice",
		FirstSeenAt: 1000,
		LastSeenAt:  1000,
	}); err != nil {
		t.Fatalf("UpsertPeer: %v", err)
	}

	secret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}
	if err := repo.CreateGroup(ctx, GroupRecord{
		GroupID:           "grp-private",
		Name:              "Jazz Club",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:          1,
		GroupSecret:       secret,
		LocalPoolCapBytes: 1024,
		CreatedAt:         1001,
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	if err := repo.UpsertGroupMember(ctx, GroupMemberRecord{
		GroupID:          "grp-private",
		UserID:           alice.UserID(),
		Role:             pbv1.GroupRole_GROUP_ROLE_ADMIN,
		ContractAccepted: true,
		JoinedAt:         1001,
	}); err != nil {
		t.Fatalf("UpsertGroupMember: %v", err)
	}

	got, err := repo.GetGroup(ctx, "grp-private")
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	if got.Name != "Jazz Club" || got.Tier != pbv1.GroupTier_GROUP_TIER_PRIVATE || !bytes.Equal(got.GroupSecret, secret) {
		t.Fatalf("unexpected group record: %+v", got)
	}

	members, err := repo.ListGroupMembers(ctx, "grp-private")
	if err != nil {
		t.Fatalf("ListGroupMembers: %v", err)
	}
	if len(members) != 1 || members[0].UserID != alice.UserID() || members[0].Role != pbv1.GroupRole_GROUP_ROLE_ADMIN {
		t.Fatalf("unexpected members: %+v", members)
	}
}

func TestRepositoryGroupEventHeadsAndOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	alice, err := ppcrypto.GenerateIdentity("alice-box", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	secret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}

	setupGroup := func(t *testing.T) *Repository {
		t.Helper()
		repo, _ := openTestRepo(t)
		if err := repo.CreateGroup(ctx, GroupRecord{
			GroupID:     "grp-dag",
			Name:        "DAG Test",
			Tier:        pbv1.GroupTier_GROUP_TIER_PRIVATE,
			KeyEpoch:    1,
			GroupSecret: secret,
			CreatedAt:   1000,
		}); err != nil {
			t.Fatalf("CreateGroup: %v", err)
		}
		return repo
	}

	// Build DAG: E1 -> {E2a, E2b} -> E3
	e1 := makeSignedTestEvent(t, alice, "grp-dag", nil, 1001, "NOTE", []byte("e1"))
	e2a := makeSignedTestEvent(t, alice, "grp-dag", []string{e1.EventId}, 1002, "NOTE", []byte("e2a"))
	e2b := makeSignedTestEvent(t, alice, "grp-dag", []string{e1.EventId}, 1003, "NOTE", []byte("e2b"))
	e3 := makeSignedTestEvent(t, alice, "grp-dag", []string{e2a.EventId, e2b.EventId}, 1004, "NOTE", []byte("e3"))

	t.Run("in-order linear fork merge and idempotency", func(t *testing.T) {
		t.Parallel()
		repo := setupGroup(t)

		inserted, err := repo.InsertGroupEvent(ctx, e1, alice.UserID())
		if err != nil || !inserted {
			t.Fatalf("insert e1: inserted=%v err=%v", inserted, err)
		}
		// Duplicate insert is a no-op.
		inserted, err = repo.InsertGroupEvent(ctx, e1, alice.UserID())
		if err != nil || inserted {
			t.Fatalf("duplicate insert e1: inserted=%v err=%v", inserted, err)
		}

		heads, err := repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		if !reflect.DeepEqual(heads, []string{e1.EventId}) {
			t.Fatalf("heads after e1 = %v, want [%s]", heads, e1.EventId)
		}

		if _, err := repo.InsertGroupEvent(ctx, e2a, alice.UserID()); err != nil {
			t.Fatalf("insert e2a: %v", err)
		}
		if _, err := repo.InsertGroupEvent(ctx, e2b, alice.UserID()); err != nil {
			t.Fatalf("insert e2b: %v", err)
		}

		heads, err = repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		wantForkHeads := []string{e2a.EventId, e2b.EventId}
		if wantForkHeads[0] > wantForkHeads[1] {
			wantForkHeads[0], wantForkHeads[1] = wantForkHeads[1], wantForkHeads[0]
		}
		if !reflect.DeepEqual(heads, wantForkHeads) {
			t.Fatalf("heads after fork = %v, want %v", heads, wantForkHeads)
		}

		if _, err := repo.InsertGroupEvent(ctx, e3, alice.UserID()); err != nil {
			t.Fatalf("insert e3: %v", err)
		}
		heads, err = repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		if !reflect.DeepEqual(heads, []string{e3.EventId}) {
			t.Fatalf("heads after merge = %v, want [%s]", heads, e3.EventId)
		}

		// Verify GetMissingEvents returns ancestors strictly before descendants.
		missing, err := repo.GetMissingEvents(ctx, "grp-dag", map[string]struct{}{e1.EventId: {}})
		if err != nil {
			t.Fatalf("GetMissingEvents: %v", err)
		}
		if len(missing) != 3 {
			t.Fatalf("missing len = %d, want 3", len(missing))
		}
		if missing[2].EventId != e3.EventId {
			t.Fatalf("expected merge event e3 last, got %s", missing[2].EventId)
		}
	})

	t.Run("out-of-order arrival converges deterministically", func(t *testing.T) {
		t.Parallel()
		repo := setupGroup(t)

		// Insert children before parents.
		for _, ev := range []*pbv1.GroupEvent{e3, e2b, e2a, e1} {
			if _, err := repo.InsertGroupEvent(ctx, ev, alice.UserID()); err != nil {
				t.Fatalf("insert %s: %v", ev.EventId, err)
			}
		}

		heads, err := repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		if !reflect.DeepEqual(heads, []string{e3.EventId}) {
			t.Fatalf("out-of-order heads = %v, want [%s]", heads, e3.EventId)
		}
	})
}

func TestMilestone2ContractsMountsAndCatalog(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	db, err := Open(ctx, filepath.Join(t.TempDir(), "m2.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()

	repo := NewRepository(db)
	secret1, _ := ppcrypto.GenerateGroupSecret()
	secret2, _ := ppcrypto.GenerateGroupSecret()
	for _, g := range []GroupRecord{
		{GroupID: "g1", Name: "Work", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, KeyEpoch: 1, GroupSecret: secret1, CreatedAt: 100},
		{GroupID: "g2", Name: "Projects", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, KeyEpoch: 1, GroupSecret: secret2, CreatedAt: 101},
	} {
		if err := repo.CreateGroup(ctx, g); err != nil {
			t.Fatalf("CreateGroup %s: %v", g.GroupID, err)
		}
	}

	c1 := &pbv1.GroupContract{
		ContractId:             "g1:v1",
		GroupId:                "g1",
		Version:                1,
		EffectiveAt:            100,
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	if err := repo.UpsertGroupContract(ctx, c1); err != nil {
		t.Fatalf("UpsertGroupContract c1: %v", err)
	}
	c2 := &pbv1.GroupContract{
		ContractId:             "g1:v2",
		GroupId:                "g1",
		Version:                2,
		EffectiveAt:            200,
		AllowPublicSwarmBridge: true,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	}
	if err := repo.UpsertGroupContract(ctx, c2); err != nil {
		t.Fatalf("UpsertGroupContract c2: %v", err)
	}
	active, err := repo.GetActiveGroupContract(ctx, "g1")
	if err != nil {
		t.Fatalf("GetActiveGroupContract: %v", err)
	}
	if active.Version != 2 || !active.AllowPublicSwarmBridge || active.DefaultSwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL {
		t.Fatalf("unexpected active contract: %+v", active)
	}

	base := t.TempDir()
	workPath := filepath.Join(base, "work")
	projPath := filepath.Join(workPath, "projects")
	v2Hash := make([]byte, 32)
	v2Hash[0] = 0x11
	v1Hash := make([]byte, 20)
	v1Hash[0] = 0x22

	if err := repo.UpsertShareMount(ctx, ShareMountRecord{
		MountID:         "m1",
		LocalPath:       workPath,
		GroupID:         "g1",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		InfoHashV2:      v2Hash,
		LastIndexedAt:   100,
	}); err != nil {
		t.Fatalf("UpsertShareMount m1: %v", err)
	}
	if err := repo.UpsertShareMount(ctx, ShareMountRecord{
		MountID:         "m2",
		LocalPath:       projPath,
		GroupID:         "g2",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		InfoHashV2:      v2Hash,
		InfoHashV1:      v1Hash,
		LastIndexedAt:   101,
	}); err != nil {
		t.Fatalf("UpsertShareMount m2: %v", err)
	}

	excludes, err := repo.ListChildMountsOtherGroups(ctx, workPath, "g1")
	if err != nil {
		t.Fatalf("ListChildMountsOtherGroups: %v", err)
	}
	if !reflect.DeepEqual(excludes, []string{filepath.Clean(projPath)}) {
		t.Fatalf("excludes = %v, want [%s]", excludes, projPath)
	}

	ancestors, err := repo.ListAncestorMountsOtherGroups(ctx, projPath, "g2")
	if err != nil {
		t.Fatalf("ListAncestorMountsOtherGroups: %v", err)
	}
	if len(ancestors) != 1 || ancestors[0].GroupID != "g1" {
		t.Fatalf("ancestors = %+v, want [g1]", ancestors)
	}

	manifest := &pbv1.ContentManifest{
		ManifestId:      "man-1",
		InfoHashV2:      v2Hash,
		InfoHashV1:      v1Hash,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		CreatedAt:       300,
		Files: []*pbv1.FileEntry{
			{RelativePath: "readme.txt", SizeBytes: 128, PiecesRoot: v2Hash, MimeType: "text/plain"},
		},
	}
	if err := repo.IndexManifestFiles(ctx, "g2", "user-alice", manifest); err != nil {
		t.Fatalf("IndexManifestFiles: %v", err)
	}
	catalog, err := repo.ListCatalogManifests(ctx, "g2")
	if err != nil {
		t.Fatalf("ListCatalogManifests: %v", err)
	}
	if len(catalog) != 1 || catalog[0].FileCount != 1 || catalog[0].TotalSizeBytes != 128 || len(catalog[0].InfoHashV1) != 20 {
		t.Fatalf("unexpected catalog summary: %+v", catalog)
	}
}

func TestMilestone4StorageLeasesAndAccounting(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	db, err := Open(ctx, filepath.Join(t.TempDir(), "m4.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := NewRepository(db)

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	alice, err := ppcrypto.GenerateIdentity("alice", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	if err := repo.UpsertPeer(ctx, PeerRecord{
		UserID: alice.UserID(), UserPubKey: alice.UserPublicKey(), FirstSeenAt: now.Unix(), LastSeenAt: now.Unix(),
	}); err != nil {
		t.Fatalf("UpsertPeer: %v", err)
	}

	secret, _ := ppcrypto.GenerateGroupSecret()
	if err := repo.CreateGroup(ctx, GroupRecord{
		GroupID: "g-m4", Name: "PoolGroup", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch: 1, GroupSecret: secret, LocalPoolCapBytes: 1024, CreatedAt: now.Unix(),
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	if err := repo.UpdateGroupPoolCap(ctx, "g-m4", 4096); err != nil {
		t.Fatalf("UpdateGroupPoolCap: %v", err)
	}
	g, err := repo.GetGroup(ctx, "g-m4")
	if err != nil || g.LocalPoolCapBytes != 4096 {
		t.Fatalf("expected updated cap 4096, got %+v err=%v", g, err)
	}

	h1 := make([]byte, 32)
	h1[0] = 0xAA
	root1 := make([]byte, 32)
	root1[0] = 0xBB

	if err := repo.UpsertStorageLease(ctx, StorageLeaseRecord{
		LeaseID: "l1", GroupID: "g-m4", InfoHashV2: h1, PiecesRoot: root1,
		LeaseType: LeaseTypeProactivePool, SizeBytes: 512, LocalDiskPath: "/tmp/l1.blob",
		CreatedAt: 100, ExpiresAt: 200, LastServedAt: 100, ChannelID: "ch-1", ServeCount: 1,
	}); err != nil {
		t.Fatalf("UpsertStorageLease: %v", err)
	}
	if err := repo.TouchStorageLeaseServed(ctx, "g-m4", h1, 150, 3); err != nil {
		t.Fatalf("TouchStorageLeaseServed: %v", err)
	}
	gotLease, err := repo.GetStorageLease(ctx, "l1")
	if err != nil || gotLease.LastServedAt != 150 || gotLease.ServeCount != 4 || gotLease.ChannelID != "ch-1" {
		t.Fatalf("unexpected touched lease: %+v err=%v", gotLease, err)
	}
	sumBytes, err := repo.SumGroupPoolBytes(ctx, "g-m4")
	if err != nil || sumBytes != 512 {
		t.Fatalf("SumGroupPoolBytes=%d err=%v, want 512", sumBytes, err)
	}
	refs, err := repo.CountPiecesRootReferences(ctx, root1)
	if err != nil || refs != 1 {
		t.Fatalf("CountPiecesRootReferences=%d err=%v, want 1", refs, err)
	}
	if err := repo.DeleteStorageLeasesByInfoHash(ctx, "g-m4", h1); err != nil {
		t.Fatalf("DeleteStorageLeasesByInfoHash: %v", err)
	}
	if _, err := repo.GetStorageLease(ctx, "l1"); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}

	// Accounting CRUD.
	if err := repo.AddPeerTransferBytes(ctx, "g-m4", alice.UserID(), 1000, 2000, 100); err != nil {
		t.Fatalf("AddPeerTransferBytes: %v", err)
	}
	if err := repo.AddPeerGBHours(ctx, "g-m4", alice.UserID(), 3.5, 110); err != nil {
		t.Fatalf("AddPeerGBHours: %v", err)
	}
	missed, err := repo.IncrementMissedAudits(ctx, "g-m4", alice.UserID(), 120)
	if err != nil || missed != 1 {
		t.Fatalf("IncrementMissedAudits=%d err=%v", missed, err)
	}
	if err := repo.SetMissedAudits(ctx, "g-m4", alice.UserID(), 2, true, 130); err != nil {
		t.Fatalf("SetMissedAudits: %v", err)
	}
	acct, err := repo.GetPeerAccounting(ctx, "g-m4", alice.UserID())
	if err != nil {
		t.Fatalf("GetPeerAccounting: %v", err)
	}
	if acct.BytesUploaded != 1000 || acct.BytesDownloaded != 2000 || acct.GBHoursSeeded != 0 || acct.MissedAudits != 2 {
		t.Fatalf("unexpected accounting row: %+v", acct)
	}
}
