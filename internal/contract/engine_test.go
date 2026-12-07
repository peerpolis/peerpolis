package contract

import (
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func setupUnitEngine(t *testing.T, clock func() time.Time) (*Engine, *storage.Repository, *ppcrypto.Identity, string) {
	t.Helper()
	ctx := context.Background()
	tmp := t.TempDir()
	poolDir := filepath.Join(tmp, "group_pool")
	if err := os.MkdirAll(poolDir, 0o750); err != nil {
		t.Fatalf("mkdir pool: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(tmp, "engine.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	repo := storage.NewRepository(db)

	id, err := ppcrypto.GenerateIdentity("unit-node", clock(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	_ = repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID: id.UserID(), UserPubKey: id.UserPublicKey(), FirstSeenAt: clock().Unix(), LastSeenAt: clock().Unix(),
	})

	eng, err := NewEngine(nil, id, repo, nil, nil, EngineConfig{
		GroupPoolDir: poolDir,
		Clock:        clock,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	t.Cleanup(eng.Close)
	return eng, repo, id, poolDir
}

func TestEnforcePoolQuotas_AllPoliciesAndProtections(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return curTime }

	policies := []struct {
		name            string
		policy          pbv1.PoolEvictionPolicy
		expectEvictedID string
	}{
		{
			name:            "TTL_THEN_LRU evicts least recently served",
			policy:          pbv1.PoolEvictionPolicy_POOL_EVICTION_TTL_THEN_LRU,
			expectEvictedID: "lease-b", // lease-a has newer last_served_at
		},
		{
			name:            "TTL_THEN_OLDEST evicts oldest created",
			policy:          pbv1.PoolEvictionPolicy_POOL_EVICTION_TTL_THEN_OLDEST,
			expectEvictedID: "lease-a", // lease-a created earliest
		},
		{
			name:            "LOWEST_DEMAND evicts lowest serve_count",
			policy:          pbv1.PoolEvictionPolicy_POOL_EVICTION_LOWEST_DEMAND,
			expectEvictedID: "lease-c", // lease-c has serve_count=0
		},
	}

	for _, tc := range policies {
		t.Run(tc.name, func(t *testing.T) {
			eng, repo, _, poolDir := setupUnitEngine(t, clock)
			groupID := "grp-evict"

			// Cap = 200 bytes -> 3 leases of 100 bytes each => must evict 1 (+ 1 expired lease first).
			if err := repo.CreateGroup(ctx, storage.GroupRecord{
				GroupID: groupID, Name: "Evict", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
				KeyEpoch: 1, GroupSecret: make([]byte, 32), LocalPoolCapBytes: 200, CreatedAt: curTime.Unix(),
			}); err != nil {
				t.Fatalf("CreateGroup: %v", err)
			}
			if err := repo.UpsertGroupContract(ctx, &pbv1.GroupContract{
				ContractId:     groupID + ":v1",
				GroupId:        groupID,
				Version:        1,
				EvictionPolicy: tc.policy,
				EffectiveAt:    curTime.Unix(),
			}); err != nil {
				t.Fatalf("UpsertGroupContract: %v", err)
			}

			// Create a user-owned ShareMount file outside poolDir (MUST NEVER BE DELETED).
			sharePath := filepath.Join(t.TempDir(), "user-owned.txt")
			if err := os.WriteFile(sharePath, []byte("precious"), 0o600); err != nil {
				t.Fatalf("write share: %v", err)
			}
			_ = repo.UpsertShareMount(ctx, storage.ShareMountRecord{
				MountID: "m1", LocalPath: sharePath, GroupID: groupID, LastIndexedAt: curTime.Unix(),
			})

			makeLeaseFile := func(name string) string {
				p := filepath.Join(poolDir, name)
				_ = os.WriteFile(p, make([]byte, 100), 0o640)
				return p
			}

			hExp := sha256.Sum256([]byte("expired"))
			hPin := sha256.Sum256([]byte("user-pin"))
			hA := sha256.Sum256([]byte("item-a"))
			hB := sha256.Sum256([]byte("item-b"))
			hC := sha256.Sum256([]byte("item-c"))

			pinPath := makeLeaseFile("pin.bin")
			expPath := makeLeaseFile("exp.bin")

			leases := []storage.StorageLeaseRecord{
				{
					LeaseID: "lease-pin", GroupID: groupID, InfoHashV2: hPin[:], PiecesRoot: hPin[:],
					LeaseType: storage.LeaseTypeUserPin, SizeBytes: 500, LocalDiskPath: pinPath,
					CreatedAt: curTime.Add(-10 * time.Hour).Unix(), LastServedAt: curTime.Add(-10 * time.Hour).Unix(),
				},
				{
					LeaseID: "lease-expired", GroupID: groupID, InfoHashV2: hExp[:], PiecesRoot: hExp[:],
					LeaseType: storage.LeaseTypeProactivePool, SizeBytes: 100, LocalDiskPath: expPath,
					CreatedAt: curTime.Add(-5 * time.Hour).Unix(), ExpiresAt: curTime.Add(-1 * time.Minute).Unix(),
					LastServedAt: curTime.Unix(), ServeCount: 99,
				},
				{
					LeaseID: "lease-a", GroupID: groupID, InfoHashV2: hA[:], PiecesRoot: hA[:],
					LeaseType: storage.LeaseTypeProactivePool, SizeBytes: 100, LocalDiskPath: makeLeaseFile("a.bin"),
					CreatedAt: curTime.Add(-3 * time.Hour).Unix(), LastServedAt: curTime.Add(-10 * time.Minute).Unix(),
					ServeCount: 10,
				},
				{
					LeaseID: "lease-b", GroupID: groupID, InfoHashV2: hB[:], PiecesRoot: hB[:],
					LeaseType: storage.LeaseTypeProactivePool, SizeBytes: 100, LocalDiskPath: makeLeaseFile("b.bin"),
					CreatedAt: curTime.Add(-2 * time.Hour).Unix(), LastServedAt: curTime.Add(-2 * time.Hour).Unix(),
					ServeCount: 5,
				},
				{
					LeaseID: "lease-c", GroupID: groupID, InfoHashV2: hC[:], PiecesRoot: hC[:],
					LeaseType: storage.LeaseTypeProactivePool, SizeBytes: 100, LocalDiskPath: makeLeaseFile("c.bin"),
					CreatedAt: curTime.Add(-1 * time.Hour).Unix(), LastServedAt: curTime.Add(-5 * time.Minute).Unix(),
					ServeCount: 0,
				},
			}
			for _, l := range leases {
				if err := repo.UpsertStorageLease(ctx, l); err != nil {
					t.Fatalf("UpsertStorageLease %s: %v", l.LeaseID, err)
				}
			}

			reclaimed, err := eng.EnforcePoolQuotas(ctx, groupID)
			if err != nil {
				t.Fatalf("EnforcePoolQuotas: %v", err)
			}
			if reclaimed != 200 { // 100 (expired) + 100 (policy evicted)
				t.Fatalf("reclaimed=%d, want 200", reclaimed)
			}

			// Verify expired lease and policy-targeted lease are gone.
			if _, err := repo.GetStorageLease(ctx, "lease-expired"); err != storage.ErrNotFound {
				t.Fatalf("expected lease-expired to be evicted, got err=%v", err)
			}
			if _, err := repo.GetStorageLease(ctx, tc.expectEvictedID); err != storage.ErrNotFound {
				t.Fatalf("expected %s to be evicted under %s, got err=%v", tc.expectEvictedID, tc.policy, err)
			}

			// Verify USER_PIN and ShareMount remain untouched on disk and in DB.
			if _, err := repo.GetStorageLease(ctx, "lease-pin"); err != nil {
				t.Fatalf("USER_PIN lease must never be evicted: %v", err)
			}
			if _, err := os.Stat(pinPath); err != nil {
				t.Fatalf("USER_PIN file must remain on disk: %v", err)
			}
			if _, err := os.Stat(sharePath); err != nil {
				t.Fatalf("ShareMount file must never be deleted: %v", err)
			}
		})
	}
}

func TestEnforcePoolQuotas_MaxPooledReleasesPerChannel(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	eng, repo, _, poolDir := setupUnitEngine(t, func() time.Time { return now })

	groupID := "grp-ch-cap"
	_ = repo.CreateGroup(ctx, storage.GroupRecord{
		GroupID: groupID, Name: "ChCap", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch: 1, GroupSecret: make([]byte, 32), LocalPoolCapBytes: 10 << 20, CreatedAt: now.Unix(),
	})
	_ = repo.UpsertGroupContract(ctx, &pbv1.GroupContract{
		ContractId:                  groupID + ":v1",
		GroupId:                     groupID,
		Version:                     1,
		MaxPooledReleasesPerChannel: 2,
		EffectiveAt:                 now.Unix(),
	})

	for i := 1; i <= 3; i++ {
		h := sha256.Sum256([]byte{byte(i)})
		p := filepath.Join(poolDir, "ch-"+string(rune('0'+i))+".bin")
		_ = os.WriteFile(p, make([]byte, 100), 0o640)
		_ = repo.UpsertStorageLease(ctx, storage.StorageLeaseRecord{
			LeaseID:       "ch-lease-" + string(rune('0'+i)),
			GroupID:       groupID,
			InfoHashV2:    h[:],
			PiecesRoot:    h[:],
			LeaseType:     storage.LeaseTypeChannelAutoSeed,
			SizeBytes:     100,
			LocalDiskPath: p,
			CreatedAt:     now.Add(time.Duration(i) * time.Minute).Unix(),
			LastServedAt:  now.Add(time.Duration(i) * time.Minute).Unix(),
			ChannelID:     "chan-1",
		})
	}

	reclaimed, err := eng.EnforcePoolQuotas(ctx, groupID)
	if err != nil {
		t.Fatalf("EnforcePoolQuotas: %v", err)
	}
	if reclaimed != 100 {
		t.Fatalf("expected 100 bytes reclaimed for oldest excess channel release, got %d", reclaimed)
	}
	if _, err := repo.GetStorageLease(ctx, "ch-lease-1"); err != storage.ErrNotFound {
		t.Fatalf("expected oldest ch-lease-1 evicted")
	}
	if _, err := repo.GetStorageLease(ctx, "ch-lease-2"); err != nil {
		t.Fatalf("expected ch-lease-2 kept: %v", err)
	}
	if _, err := repo.GetStorageLease(ctx, "ch-lease-3"); err != nil {
		t.Fatalf("expected ch-lease-3 kept: %v", err)
	}
}

type fakePoolSwarmHandle struct{}

func (h *fakePoolSwarmHandle) WaitComplete(context.Context) error { return nil }
func (h *fakePoolSwarmHandle) Stats() SwarmHealthSnapshot         { return SwarmHealthSnapshot{Complete: true} }

type orderCheckingControl struct {
	peerID string
}

func (c *orderCheckingControl) OnlineGroupUsers(context.Context, string) ([]string, error) {
	return nil, nil
}
func (c *orderCheckingControl) ObservedSeeders(string, []byte, time.Duration) []ObservedSeeder {
	return []ObservedSeeder{{PeerID: c.peerID}}
}
func (c *orderCheckingControl) PeerUserID(string) (string, bool) { return "", false }
func (c *orderCheckingControl) UserPeerIDs(string) []string      { return nil }
func (c *orderCheckingControl) PublishEvent(context.Context, string, string, []byte) (*pbv1.GroupEvent, error) {
	return nil, nil
}

type orderCheckingSwarm struct {
	repo           *storage.Repository
	dedupBlobPath  string
	leaseAtAddPeer int
	ensureCalled   bool
	addPeerCalled  bool
}

func (s *orderCheckingSwarm) EnsurePoolSwarm(context.Context, string, *pbv1.ContentManifest, string) (PoolSwarmHandle, error) {
	s.ensureCalled = true
	return &fakePoolSwarmHandle{}, nil
}

func (s *orderCheckingSwarm) AddGroupPeer(ctx context.Context, groupID string, infoHashV2 []byte, _ string, _ []string, _ bool) error {
	s.addPeerCalled = true
	leases, err := s.repo.GetStorageLeasesByInfoHash(ctx, groupID, infoHashV2)
	if err != nil {
		return err
	}
	s.leaseAtAddPeer = len(leases)
	return nil
}

func (s *orderCheckingSwarm) DropSwarm(context.Context, string, []byte, bool) error { return nil }
func (s *orderCheckingSwarm) SwarmHealth(context.Context, string, []byte) (SwarmHealthSnapshot, error) {
	return SwarmHealthSnapshot{Complete: true}, nil
}
func (s *orderCheckingSwarm) DedupBlobPath([]byte) (string, bool) {
	return s.dedupBlobPath, s.dedupBlobPath != ""
}
func (s *orderCheckingSwarm) ReadDedupBlock([]byte, uint32) ([]byte, error) {
	return nil, os.ErrNotExist
}

func TestStartPoolSeed_PersistsLeasesBeforeAddGroupPeer(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tmp := t.TempDir()
	poolDir := filepath.Join(tmp, "group_pool")
	if err := os.MkdirAll(poolDir, 0o750); err != nil {
		t.Fatalf("mkdir pool: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(tmp, "engine.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	repo := storage.NewRepository(db)

	id, err := ppcrypto.GenerateIdentity("unit-node", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	groupID := "grp-lease-order"
	grp := storage.GroupRecord{
		GroupID:           groupID,
		Name:              "Order",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:          1,
		GroupSecret:       make([]byte, 32),
		LocalPoolCapBytes: 1 << 20,
		CreatedAt:         now.Unix(),
	}
	if err := repo.CreateGroup(ctx, grp); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	blobPath := filepath.Join(poolDir, "dedup", "shared.blob")
	swarmMock := &orderCheckingSwarm{repo: repo, dedupBlobPath: blobPath}
	ctrlMock := &orderCheckingControl{peerID: "peer-1"}
	eng, err := NewEngine(nil, id, repo, ctrlMock, swarmMock, EngineConfig{
		GroupPoolDir: poolDir,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	t.Cleanup(eng.Close)

	infoHash := sha256.Sum256([]byte("manifest-info"))
	piecesRoot := sha256.Sum256([]byte("pieces-root"))
	manifest := &pbv1.ContentManifest{
		InfoHashV2:      infoHash[:],
		TotalSizeBytes:  4096,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		Files: []*pbv1.FileEntry{
			{RelativePath: "file.bin", SizeBytes: 4096, PiecesRoot: piecesRoot[:]},
		},
	}

	if err := eng.startPoolSeed(ctx, &grp, &pbv1.GroupContract{
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}, manifest, storage.LeaseTypeProactivePool, ""); err != nil {
		t.Fatalf("startPoolSeed: %v", err)
	}

	if !swarmMock.ensureCalled || !swarmMock.addPeerCalled {
		t.Fatalf("expected EnsurePoolSwarm and AddGroupPeer called, got ensure=%v addPeer=%v", swarmMock.ensureCalled, swarmMock.addPeerCalled)
	}
	if swarmMock.leaseAtAddPeer != 1 {
		t.Fatalf("expected 1 persisted lease visible before AddGroupPeer, got %d", swarmMock.leaseAtAddPeer)
	}
	leases, err := repo.GetStorageLeasesByInfoHash(ctx, groupID, infoHash[:])
	if err != nil || len(leases) != 1 || leases[0].LocalDiskPath != blobPath {
		t.Fatalf("expected persisted dedup lease path %q, got leases=%+v err=%v", blobPath, leases, err)
	}
}
