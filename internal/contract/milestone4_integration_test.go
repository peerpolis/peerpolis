package contract_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type testClock struct {
	mu  sync.RWMutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t.UTC()}
}

func (c *testClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type m4GroupCtxAdapter struct {
	gm *control.GroupManager
}

func (a *m4GroupCtxAdapter) GetGroupContext(ctx context.Context, groupID string) (*data.GroupContext, error) {
	g, c, err := a.gm.GetGroupAndContract(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return &data.GroupContext{
		GroupID:     g.GroupID,
		Tier:        g.Tier,
		GroupSecret: g.GroupSecret,
		Contract:    c,
	}, nil
}

type m4ControlAdapter struct {
	gm *control.GroupManager
}

func (a *m4ControlAdapter) OnlineGroupUsers(ctx context.Context, groupID string) ([]string, error) {
	return a.gm.OnlineGroupUsers(ctx, groupID)
}

func (a *m4ControlAdapter) ObservedSeeders(groupID string, infoHashV2 []byte, maxAge time.Duration) []contract.ObservedSeeder {
	raw := a.gm.ObservedSeeders(groupID, infoHashV2, maxAge)
	out := make([]contract.ObservedSeeder, 0, len(raw))
	for _, r := range raw {
		out = append(out, contract.ObservedSeeder{
			GroupID:     r.GroupID,
			InfoHashV2:  r.InfoHashV2,
			PeerID:      r.PeerID,
			UserID:      r.UserID,
			DirectAddrs: r.DirectAddrs,
			Timestamp:   r.Timestamp,
		})
	}
	return out
}

func (a *m4ControlAdapter) PeerUserID(peerID string) (string, bool) {
	return a.gm.PeerUserID(peerID)
}

func (a *m4ControlAdapter) UserPeerIDs(userID string) []string {
	return a.gm.UserPeerIDs(userID)
}

func (a *m4ControlAdapter) PublishEvent(ctx context.Context, groupID string, eventType string, payload []byte) (*pbv1.GroupEvent, error) {
	return a.gm.PublishEvent(ctx, groupID, eventType, payload)
}

type m4SwarmHandleAdapter struct {
	h data.SwarmHandle
}

func (a *m4SwarmHandleAdapter) WaitComplete(ctx context.Context) error {
	return a.h.WaitComplete(ctx)
}

func (a *m4SwarmHandleAdapter) Stats() contract.SwarmHealthSnapshot {
	return toHealth(a.h.Stats())
}

type m4SwarmAdapter struct {
	engine *data.SwarmEngine
}

func (a *m4SwarmAdapter) EnsurePoolSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) (contract.PoolSwarmHandle, error) {
	h, err := a.engine.EnsurePoolSwarm(ctx, groupID, manifest, destDir)
	if err != nil {
		return nil, err
	}
	return &m4SwarmHandleAdapter{h: h}, nil
}

func (a *m4SwarmAdapter) AddGroupPeer(ctx context.Context, groupID string, infoHashV2 []byte, libp2pPeerID string, directAddrs []string, isSeeder bool) error {
	return a.engine.AddGroupPeer(ctx, groupID, infoHashV2, data.PeerEndpoint{
		Libp2pPeerID: libp2pPeerID,
		DirectAddrs:  directAddrs,
		IsSeeder:     isSeeder,
	})
}

func (a *m4SwarmAdapter) DropSwarm(ctx context.Context, groupID string, infoHashV2 []byte, deleteData bool) error {
	return a.engine.DropSwarm(ctx, groupID, infoHashV2, deleteData)
}

func (a *m4SwarmAdapter) SwarmHealth(ctx context.Context, groupID string, infoHashV2 []byte) (contract.SwarmHealthSnapshot, error) {
	st, err := a.engine.SwarmHealth(ctx, groupID, infoHashV2)
	if err != nil {
		return contract.SwarmHealthSnapshot{}, err
	}
	return toHealth(st), nil
}

func (a *m4SwarmAdapter) DedupBlobPath(piecesRoot []byte) (string, bool) {
	ds := a.engine.DedupStore()
	if ds == nil {
		return "", false
	}
	p, err := ds.BlobPath(piecesRoot)
	if err != nil {
		return "", false
	}
	return p, true
}

func (a *m4SwarmAdapter) ReadDedupBlock(piecesRoot []byte, blockIndex uint32) ([]byte, error) {
	ds := a.engine.DedupStore()
	if ds == nil {
		return nil, os.ErrNotExist
	}
	return ds.ReadBlockFromDisk(piecesRoot, blockIndex)
}

func toHealth(st data.SwarmStats) contract.SwarmHealthSnapshot {
	return contract.SwarmHealthSnapshot{
		GroupID:          st.GroupID,
		InfoHashV2Hex:    st.InfoHashV2Hex,
		TotalBytes:       st.TotalBytes,
		CompletedBytes:   st.CompletedBytes,
		BytesUploaded:    st.BytesUploaded,
		BytesDownloaded:  st.BytesDownloaded,
		ActivePeers:      st.ActivePeers,
		ConnectedSeeders: st.ConnectedSeeders,
		IsSeeding:        st.IsSeeding,
		Complete:         st.Complete,
	}
}

type m4TestNode struct {
	name      string
	paths     config.Paths
	identity  *ppcrypto.Identity
	db        *storage.DB
	repo      *storage.Repository
	host      *control.Host
	groups    *control.GroupManager
	auth      *data.AuthTransport
	dedup     *data.DedupStore
	swarm     *data.SwarmEngine
	contracts *contract.Engine

	stopOnce sync.Once
}

func (n *m4TestNode) shutdown() {
	n.stopOnce.Do(func() {
		if n.contracts != nil {
			n.contracts.Close()
		}
		if n.swarm != nil {
			_ = n.swarm.Close()
		}
		if n.dedup != nil {
			_ = n.dedup.Close()
		}
		if n.groups != nil {
			_ = n.groups.Close()
		}
		if n.host != nil {
			_ = n.host.Close()
		}
		if n.db != nil {
			_ = n.db.Close(context.Background())
		}
	})
}

func startM4TestNode(t *testing.T, name string, id *ppcrypto.Identity, clk *testClock, autoSelf bool) *m4TestNode {
	t.Helper()
	return startM4TestNodeWithReconcile(t, name, id, clk, autoSelf, 100*time.Millisecond)
}

func startM4TestNodeWithReconcile(t *testing.T, name string, id *ppcrypto.Identity, clk *testClock, autoSelf bool, reconcileInterval time.Duration) *m4TestNode {
	t.Helper()
	ctx := context.Background()

	dataDir := filepath.Join(t.TempDir(), name)
	paths, err := config.ResolvePaths(dataDir)
	if err != nil {
		t.Fatalf("ResolvePaths %s: %v", name, err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs %s: %v", name, err)
	}

	if id == nil {
		id, err = ppcrypto.GenerateIdentity(name, clk.Now(), 0)
		if err != nil {
			t.Fatalf("GenerateIdentity %s: %v", name, err)
		}
	}

	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open %s: %v", name, err)
	}
	repo := storage.NewRepository(db)

	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
		EnableMDNS:  false,
		EnableDHT:   false,
		EnableNAT:   false,
	})
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("NewHost %s: %v", name, err)
	}

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{
		Clock:               clk.Now,
		AutoEnsureSelfGroup: autoSelf,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}

	auth, err := data.NewAuthTransport(h.Raw(), data.AuthTransportConfig{
		DirectListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewAuthTransport %s: %v", name, err)
	}

	dedup, err := data.NewDedupStore(paths.GroupPoolDir)
	if err != nil {
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewDedupStore %s: %v", name, err)
	}

	engine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         paths.ManifestsDir,
		DedupStore:           dedup,
		Auth:                 auth,
		Groups:               &m4GroupCtxAdapter{gm: gm},
		PublishPEX:           gm.PublishPrivatePEX,
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: false,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
	})
	if err != nil {
		_ = dedup.Close()
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewSwarmEngine %s: %v", name, err)
	}

	gm.SetPrivatePEXHandler(func(ctx context.Context, ann *pbv1.PrivatePEXAnnouncement) {
		_ = engine.AddGroupPeer(ctx, ann.GroupId, ann.InfoHashV2, data.PeerEndpoint{
			Libp2pPeerID: ann.Libp2PPeerId,
			DirectAddrs:  ann.DirectAddrs,
			IsSeeder:     ann.IsSeeder,
		})
	})

	ce, err := contract.NewEngine(
		h.Raw(),
		id,
		repo,
		&m4ControlAdapter{gm: gm},
		&m4SwarmAdapter{engine: engine},
		contract.EngineConfig{
			GroupPoolDir:      paths.GroupPoolDir,
			ReconcileInterval: reconcileInterval,
			AuditTimeout:      3 * time.Second,
			PEXSeedTTL:        2 * time.Hour,
			Clock:             clk.Now,
		},
	)
	if err != nil {
		_ = engine.Close()
		_ = dedup.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewEngine %s: %v", name, err)
	}

	gm.SetEventHook(ce.HandleGroupEvent)
	auth.SetPeerAdmissionFunc(ce.ValidatePeerDownloadAllowed)

	node := &m4TestNode{
		name:      name,
		paths:     paths,
		identity:  id,
		db:        db,
		repo:      repo,
		host:      h,
		groups:    gm,
		auth:      auth,
		dedup:     dedup,
		swarm:     engine,
		contracts: ce,
	}
	t.Cleanup(node.shutdown)
	return node
}

func connectMesh(t *testing.T, groupID string, nodes ...*m4TestNode) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < len(nodes); i++ {
		for j := i + 1; j < len(nodes); j++ {
			addrs := nodes[j].host.FullAddrs()
			if len(addrs) == 0 {
				t.Fatalf("node %s has no listen addrs", nodes[j].name)
			}
			pid, err := nodes[i].host.ConnectMultiaddr(ctx, addrs[0])
			if err != nil {
				t.Fatalf("connect %s -> %s: %v", nodes[i].name, nodes[j].name, err)
			}
			if groupID != "" {
				var lastErr error
				budget := waitBudget(t, 10*time.Second)
				deadline := time.Now().Add(budget)
				for {
					lastErr = nodes[i].groups.SyncGroupWithPeer(ctx, groupID, pid)
					if lastErr == nil {
						break
					}
					if !time.Now().Before(deadline) {
						t.Fatalf("sync %s <-> %s for group %s after %v: %v", nodes[i].name, nodes[j].name, groupID, budget, lastErr)
					}
					time.Sleep(25 * time.Millisecond)
				}
			}
		}
	}
	if groupID != "" && len(nodes) > 1 {
		for _, n := range nodes {
			waitUntil(t, 5*time.Second, n.name+" gossipsub topic peers for "+groupID, func() bool {
				p, _ := n.groups.ActiveGroupPeers(ctx, groupID)
				return len(p) >= 1
			})
		}
	}
}

func waitBudget(t *testing.T, timeout time.Duration) time.Duration {
	t.Helper()
	budget := timeout
	if budget < 20*time.Second {
		budget = 20 * time.Second
	}
	if dl, ok := t.Deadline(); ok {
		if remaining := time.Until(dl) - 5*time.Second; remaining > 0 && remaining < budget {
			budget = remaining
		}
	}
	return budget
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	budget := waitBudget(t, timeout)
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", budget, desc)
}

func waitForCompletedPoolLease(
	t *testing.T,
	ctx context.Context,
	node *m4TestNode,
	groupID string,
	infoHashV2 []byte,
	timeout time.Duration,
) {
	t.Helper()
	waitUntil(t, timeout, node.name+" completes pool lease for "+groupID, func() bool {
		st, err := node.swarm.SwarmHealth(ctx, groupID, infoHashV2)
		if err != nil || !st.Complete {
			return false
		}
		leases, lerr := node.repo.GetStorageLeasesByInfoHash(ctx, groupID, infoHashV2)
		return lerr == nil && len(leases) == 1
	})
}

func writeRandomFile(t *testing.T, path string, size int) ([]byte, [32]byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	if filepath.Ext(path) == ".flac" && len(buf) >= 4 {
		copy(buf[:4], "fLaC")
	}
	if err := os.WriteFile(path, buf, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return buf, sha256.Sum256(buf)
}

func sha256File(t *testing.T, path string) [32]byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return sha256.Sum256(b)
}

// Integration Test A: 4-Node Push-to-Pool Survival.
// Node A publishes a multi-piece directory with request_proactive_seed=true in a 4-node private group
// (proactive_seed_target=2). After the 2 HRW-selected pool peers complete seeding into group_pool/,
// Node A shuts down completely and the remaining 4th node downloads the full directory from the
// collective pool seeders with verified SHA-256 integrity.
func TestM4_PushToPoolSurvival(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))

	nodeA := startM4TestNode(t, "node-a", nil, clk, false)
	nodeB := startM4TestNode(t, "node-b", nil, clk, false)
	nodeC := startM4TestNode(t, "node-c", nil, clk, false)
	nodeD := startM4TestNode(t, "node-d", nil, clk, false)

	summary, err := nodeA.groups.CreateGroup(ctx, "collective-studio", pbv1.GroupTier_GROUP_TIER_PRIVATE, 20<<20)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := summary.GroupId

	if _, err := nodeA.groups.PublishContractUpdate(ctx, groupID, &pbv1.GroupContract{
		Version:                2,
		AllowProactivePush:     true,
		ProactiveSeedTarget:    2,
		MaxProactivePushBytes:  10 << 20,
		TargetRedundancyFactor: 2,
		RedundancyWindowHours:  1,
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); err != nil {
		t.Fatalf("PublishContractUpdate: %v", err)
	}

	invite, _, err := nodeA.groups.CreateInvite(ctx, groupID, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}

	peers := []*m4TestNode{nodeB, nodeC, nodeD}
	for _, n := range peers {
		if _, err := n.groups.JoinGroupWithInvite(ctx, []byte(invite)); err != nil {
			t.Fatalf("%s JoinGroupWithInvite: %v", n.name, err)
		}
		if _, err := n.groups.SetGroupPoolCap(ctx, groupID, 20<<20); err != nil {
			t.Fatalf("%s SetGroupPoolCap: %v", n.name, err)
		}
	}

	connectMesh(t, groupID, nodeA, nodeB, nodeC, nodeD)

	// Confirm every peer sees all 4 online group members for deterministic HRW ranking.
	for _, n := range []*m4TestNode{nodeA, nodeB, nodeC, nodeD} {
		waitUntil(t, 5*time.Second, n.name+" sees 4 online users", func() bool {
			u, err := n.groups.OnlineGroupUsers(ctx, groupID)
			return err == nil && len(u) == 4
		})
	}

	// Create a multi-piece directory on Node A.
	shareDir := filepath.Join(t.TempDir(), "release-pack")
	_, hash1 := writeRandomFile(t, filepath.Join(shareDir, "track01.bin"), 96*1024)
	_, hash2 := writeRandomFile(t, filepath.Join(shareDir, "track02.bin"), 80*1024)
	_, hash3 := writeRandomFile(t, filepath.Join(shareDir, "docs", "liner.bin"), 48*1024)

	manifest, err := nodeA.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:              groupID,
		LocalPath:            shareDir,
		Title:                "release-pack",
		SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: true,
		PieceLength:          16 * 1024,
	})
	if err != nil {
		t.Fatalf("Node A IndexAndSeed: %v", err)
	}
	if err := nodeA.repo.UpsertShareMount(ctx, storage.ShareMountRecord{
		MountID: "m-a", LocalPath: shareDir, GroupID: groupID,
		RequestProactiveSeed: true, SwarmVisibility: manifest.SwarmVisibility,
		InfoHashV2: manifest.InfoHashV2, LastIndexedAt: clk.Now().Unix(),
	}); err != nil {
		t.Fatalf("UpsertShareMount: %v", err)
	}
	if _, err := nodeA.groups.PublishManifest(ctx, groupID, manifest); err != nil {
		t.Fatalf("Node A PublishManifest: %v", err)
	}

	// Ensure all peers receive the MANIFEST_PUBLISH event (sync fallback in case GossipSub mesh is warming up)
	// and announce Node A's seeder endpoint.
	connectMesh(t, groupID, nodeA, nodeB, nodeC, nodeD)
	_ = nodeA.groups.PublishPrivatePEX(ctx, groupID, manifest.InfoHashV2, nodeA.auth.DirectAddrs(), true)

	// Identify the exact 2 HRW-selected pool seeders and the 4th non-selected downloader node.
	allUserIDs := []string{nodeA.identity.UserID(), nodeB.identity.UserID(), nodeC.identity.UserID(), nodeD.identity.UserID()}
	selectedIDs := contract.SelectProactiveSeeders(manifest.InfoHashV2, nodeA.identity.UserID(), allUserIDs, 2)
	if len(selectedIDs) != 2 {
		t.Fatalf("expected 2 HRW-selected seeders, got %v", selectedIDs)
	}
	selectedSet := map[string]bool{selectedIDs[0]: true, selectedIDs[1]: true}

	var (
		poolSeeders []*m4TestNode
		downloader  *m4TestNode
	)
	for _, n := range peers {
		if selectedSet[n.identity.UserID()] {
			poolSeeders = append(poolSeeders, n)
		} else {
			downloader = n
		}
	}
	if len(poolSeeders) != 2 || downloader == nil {
		t.Fatalf("failed partitioning HRW seeders (%d) and downloader (%v)", len(poolSeeders), downloader)
	}

	// Wait until both HRW-selected pool peers finish downloading into group_pool/ and begin seeding.
	for _, s := range poolSeeders {
		deadline := time.Now().Add(waitBudget(t, 20*time.Second))
		for {
			st, err := s.swarm.SwarmHealth(ctx, groupID, manifest.InfoHashV2)
			leases, lerr := s.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2)
			if err == nil && st.Complete && st.IsSeeding && lerr == nil && len(leases) == 3 && leases[0].LeaseType == storage.LeaseTypeProactivePool {
				break
			}
			if time.Now().After(deadline) {
				stA, errA := nodeA.swarm.SwarmHealth(ctx, groupID, manifest.InfoHashV2)
				t.Fatalf("timed out waiting for %s PROACTIVE_POOL: s.health=%+v (err=%v) leases=%d nodeA.health=%+v (err=%v)",
					s.name, st, err, len(leases), stA, errA)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}

	// Confirm the 4th non-selected node did NOT proactively pull the item.
	if leases, _ := downloader.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2); len(leases) != 0 {
		t.Fatalf("expected non-selected peer %s to hold 0 proactive leases, got %d", downloader.name, len(leases))
	}

	// SHUT DOWN PUBLISHER NODE A COMPLETELY!
	nodeA.shutdown()

	// Re-announce pool seeders via PrivatePEX so downloader immediately discovers the collective pool seeders.
	for _, s := range poolSeeders {
		_ = s.groups.PublishPrivatePEX(ctx, groupID, manifest.InfoHashV2, s.auth.DirectAddrs(), true)
	}

	// Verify the 4th node downloads the full directory from the 2 collective pool seeders with Node A offline!
	destDir := filepath.Join(t.TempDir(), "downloaded")
	handle, err := downloader.swarm.EnsureSwarm(ctx, groupID, manifest, destDir)
	if err != nil {
		t.Fatalf("downloader EnsureSwarm: %v", err)
	}
	// Inject pool seeders directly if GossipSub announcement raced with EnsureSwarm.
	for _, s := range poolSeeders {
		_ = downloader.swarm.AddGroupPeer(ctx, groupID, manifest.InfoHashV2, data.PeerEndpoint{
			Libp2pPeerID: s.host.PeerID().String(),
			DirectAddrs:  s.auth.DirectAddrs(),
			IsSeeder:     true,
		})
	}

	dlCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := handle.WaitComplete(dlCtx); err != nil {
		t.Fatalf("downloader WaitComplete from collective pool seeders failed: %v", err)
	}

	if got := sha256File(t, filepath.Join(destDir, "track01.bin")); got != hash1 {
		t.Fatalf("track01.bin SHA-256 mismatch")
	}
	if got := sha256File(t, filepath.Join(destDir, "track02.bin")); got != hash2 {
		t.Fatalf("track02.bin SHA-256 mismatch")
	}
	if got := sha256File(t, filepath.Join(destDir, "docs", "liner.bin")); got != hash3 {
		t.Fatalf("docs/liner.bin SHA-256 mismatch")
	}
}

// Integration Test B: Proof-of-Storage Audit & Redundancy Healing.
// Peer B hosts a pooled lease and passes an initial /peerpolis/audit/1.0.0 challenge;
// Peer B's pooled file is then deleted on disk; subsequent audit challenges fail until
// missed_audits >= max_missed_audits, revoking Peer B's credit and triggering Peer C's
// Redundancy Healer after redundancy_window_hours to restore target_redundancy_factor.
func TestM4_StorageAuditAndRedundancyHealing(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))

	nodeA := startM4TestNode(t, "pub-a", nil, clk, false)
	nodeB := startM4TestNode(t, "peer-b", nil, clk, false)
	nodeC := startM4TestNode(t, "peer-c", nil, clk, false)

	summary, err := nodeA.groups.CreateGroup(ctx, "audited-pool", pbv1.GroupTier_GROUP_TIER_PRIVATE, 10<<20)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := summary.GroupId

	if _, err := nodeA.groups.PublishContractUpdate(ctx, groupID, &pbv1.GroupContract{
		Version:                 2,
		AllowProactivePush:      true,
		ProactiveSeedTarget:     1,
		MaxProactivePushBytes:   10 << 20,
		TargetRedundancyFactor:  2, // publisher A + 1 healthy pool seeder
		RedundancyWindowHours:   1,
		RatioPolicy:             pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO,
		MinRatioRequired:        0.8,
		PoolStorageCreditWeight: 1.0,
		EnableStorageAudits:     true,
		AuditIntervalSeconds:    60,
		MaxMissedAudits:         2,
		AllowPublicSwarmBridge:  false,
		DefaultSwarmVisibility:  pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); err != nil {
		t.Fatalf("PublishContractUpdate: %v", err)
	}

	invite, _, err := nodeA.groups.CreateInvite(ctx, groupID, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	for _, n := range []*m4TestNode{nodeB, nodeC} {
		if _, err := n.groups.JoinGroupWithInvite(ctx, []byte(invite)); err != nil {
			t.Fatalf("%s join: %v", n.name, err)
		}
		if _, err := n.groups.SetGroupPoolCap(ctx, groupID, 10<<20); err != nil {
			t.Fatalf("%s set cap: %v", n.name, err)
		}
	}
	connectMesh(t, groupID, nodeA, nodeB, nodeC)

	for _, n := range []*m4TestNode{nodeA, nodeB, nodeC} {
		waitUntil(t, 5*time.Second, n.name+" sees 3 online users", func() bool {
			u, err := n.groups.OnlineGroupUsers(ctx, groupID)
			return err == nil && len(u) == 3
		})
	}

	srcFile := filepath.Join(t.TempDir(), "audited.bin")
	writeRandomFile(t, srcFile, 64*1024) // 4 blocks of 16 KiB

	manifest, err := nodeA.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:              groupID,
		LocalPath:            srcFile,
		Title:                "audited.bin",
		SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: true,
		PieceLength:          16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexAndSeed: %v", err)
	}
	_ = nodeA.repo.UpsertShareMount(ctx, storage.ShareMountRecord{
		MountID: "m-audit", LocalPath: srcFile, GroupID: groupID,
		RequestProactiveSeed: true, SwarmVisibility: manifest.SwarmVisibility,
		InfoHashV2: manifest.InfoHashV2, LastIndexedAt: clk.Now().Unix(),
	})
	if _, err := nodeA.groups.PublishManifest(ctx, groupID, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	connectMesh(t, groupID, nodeA, nodeB, nodeC)
	_ = nodeA.groups.PublishPrivatePEX(ctx, groupID, manifest.InfoHashV2, nodeA.auth.DirectAddrs(), true)

	// Identify HRW #1 (initial pool seeder) and HRW #2 (healer).
	top1 := contract.SelectProactiveSeeders(manifest.InfoHashV2, nodeA.identity.UserID(), []string{
		nodeA.identity.UserID(), nodeB.identity.UserID(), nodeC.identity.UserID(),
	}, 1)
	var seederNode, healerNode *m4TestNode
	if top1[0] == nodeB.identity.UserID() {
		seederNode, healerNode = nodeB, nodeC
	} else {
		seederNode, healerNode = nodeC, nodeB
	}

	waitForCompletedPoolLease(t, ctx, seederNode, groupID, manifest.InfoHashV2, 15*time.Second)

	// Ensure seederNode's PrivatePEX announcement has reached both A and healerNode.
	_ = seederNode.groups.PublishPrivatePEX(ctx, groupID, manifest.InfoHashV2, seederNode.auth.DirectAddrs(), true)
	waitUntil(t, 5*time.Second, "nodeA observes seederNode in PrivatePEX", func() bool {
		for _, obs := range nodeA.groups.ObservedSeeders(groupID, manifest.InfoHashV2, time.Hour) {
			if obs.UserID == seederNode.identity.UserID() {
				return true
			}
		}
		return false
	})

	// Seed initial GB-hours credit for seederNode on nodeA so we can verify audit failure revokes it.
	if err := nodeA.repo.AddPeerGBHours(ctx, groupID, seederNode.identity.UserID(), 5.0, clk.Now().Unix()); err != nil {
		t.Fatalf("seed initial GB-hours: %v", err)
	}

	// 1. Initial audit passes cleanly.
	audit1, err := nodeA.contracts.RunAuditCycleWithStats(ctx, groupID, true)
	if err != nil {
		t.Fatalf("initial RunAuditCycleWithStats: %v", err)
	}
	if audit1.ChallengesSent == 0 || audit1.ChallengesPassed == 0 || audit1.ChallengesFailed != 0 {
		t.Fatalf("expected initial audit pass, got %+v", audit1)
	}

	// 2. Delete seederNode's pooled file on disk (simulating dishonest/corrupted pool storage).
	leases, err := seederNode.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2)
	if err != nil || len(leases) != 1 {
		t.Fatalf("load seederNode lease: %v (len=%d)", err, len(leases))
	}
	if err := os.Remove(leases[0].LocalDiskPath); err != nil {
		t.Fatalf("remove pooled file %q: %v", leases[0].LocalDiskPath, err)
	}

	// Strike 1 (advance mock clock past 60s audit interval).
	clk.Advance(2 * time.Minute)
	audit2, err := nodeA.contracts.RunAuditCycleWithStats(ctx, groupID, false)
	if err != nil {
		t.Fatalf("audit strike 1: %v", err)
	}
	if audit2.ChallengesFailed != 1 || audit2.CreditsRevoked != 0 {
		t.Fatalf("expected 1 failure and 0 revocations on strike 1, got %+v", audit2)
	}

	// Strike 2 -> hits max_missed_audits=2 -> revokes storage credit and broadcasts AUDIT_REVOCATION!
	clk.Advance(2 * time.Minute)
	audit3, err := nodeA.contracts.RunAuditCycleWithStats(ctx, groupID, false)
	if err != nil {
		t.Fatalf("audit strike 2: %v", err)
	}
	if audit3.ChallengesFailed != 1 || audit3.CreditsRevoked != 1 || audit3.LeasesFlagged != 1 {
		t.Fatalf("expected credit revocation on strike 2, got %+v", audit3)
	}

	acctA, err := nodeA.repo.GetPeerAccounting(ctx, groupID, seederNode.identity.UserID())
	if err != nil {
		t.Fatalf("GetPeerAccounting on nodeA: %v", err)
	}
	if acctA.MissedAudits < 2 || acctA.GBHoursSeeded != 0 {
		t.Fatalf("expected missed_audits>=2 and gb_hours_seeded==0 after revocation, got %+v", acctA)
	}

	// Ensure healerNode receives the AUDIT_REVOCATION event via DAG sync.
	connectMesh(t, groupID, nodeA, nodeB, nodeC)
	waitUntil(t, 5*time.Second, "healerNode receives AUDIT_REVOCATION", func() bool {
		rec, err := healerNode.repo.GetPeerAccounting(ctx, groupID, seederNode.identity.UserID())
		return err == nil && rec.MissedAudits >= 2
	})

	// 3. Redundancy Healer observes under-replication (only publisher A is healthy -> 1 < target 2).
	// Before redundancy_window_hours (1h) elapses, healerNode MUST wait (no premature pull).
	_ = nodeA.groups.PublishPrivatePEX(ctx, groupID, manifest.InfoHashV2, nodeA.auth.DirectAddrs(), true)
	if err := healerNode.contracts.RunRedundancyHealCycle(ctx, groupID); err != nil {
		t.Fatalf("healerNode initial RunRedundancyHealCycle: %v", err)
	}
	if hl, _ := healerNode.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2); len(hl) != 0 {
		t.Fatalf("healerNode pulled prematurely before redundancy_window_hours elapsed")
	}

	// Advance mock clock past redundancy_window_hours (1 hour) and run heal cycle -> healerNode pulls & seeds!
	clk.Advance(61 * time.Minute)
	_ = nodeA.groups.PublishPrivatePEX(ctx, groupID, manifest.InfoHashV2, nodeA.auth.DirectAddrs(), true)
	if err := healerNode.contracts.RunRedundancyHealCycle(ctx, groupID); err != nil {
		t.Fatalf("healerNode post-window RunRedundancyHealCycle: %v", err)
	}

	waitUntil(t, 15*time.Second, "healerNode completes REDUNDANCY_HEAL seeding", func() bool {
		st, err := healerNode.swarm.SwarmHealth(ctx, groupID, manifest.InfoHashV2)
		if err != nil || !st.Complete || !st.IsSeeding {
			return false
		}
		hl, lerr := healerNode.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2)
		return lerr == nil && len(hl) == 1 && hl[0].LeaseType == storage.LeaseTypeRedundancyHeal
	})
}

// Integration Test C: Tier 0 Self-Group Personal Backup.
// Two devices sharing the same UserKey (distinct NodeKeys + valid DeviceCertificates) automatically
// replicate a mounted personal folder in SWARM_VISIBILITY_ISOLATED (SELF_BACKUP lease) without
// involving or admitting any external peer.
func TestM4_Tier0SelfGroupPersonalBackup(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))

	idDev1, err := ppcrypto.GenerateIdentity("laptop", clk.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity dev1: %v", err)
	}
	idDev2, err := idDev1.DeriveDeviceIdentity("home-nas", clk.Now(), 0)
	if err != nil {
		t.Fatalf("DeriveDeviceIdentity dev2: %v", err)
	}
	idExternal, err := ppcrypto.GenerateIdentity("stranger", clk.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity stranger: %v", err)
	}

	dev1 := startM4TestNode(t, "dev1", idDev1, clk, true)
	dev2 := startM4TestNode(t, "dev2", idDev2, clk, true)
	stranger := startM4TestNode(t, "stranger", idExternal, clk, true)

	selfGroupID, err := idDev1.SelfGroupID()
	if err != nil {
		t.Fatalf("SelfGroupID: %v", err)
	}
	selfGroupID2, _ := idDev2.SelfGroupID()
	if selfGroupID != selfGroupID2 {
		t.Fatalf("expected matching Tier 0 SelfGroupID across devices")
	}

	connectMesh(t, selfGroupID, dev1, dev2)

	personalDir := filepath.Join(t.TempDir(), "personal-docs")
	orig1, hash1 := writeRandomFile(t, filepath.Join(personalDir, "taxes.pdf"), 40*1024)
	orig2, hash2 := writeRandomFile(t, filepath.Join(personalDir, "photos", "trip.bin"), 32*1024)
	_ = orig1
	_ = orig2

	manifest, err := dev1.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:         selfGroupID,
		LocalPath:       personalDir,
		Title:           "personal-docs",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("dev1 IndexAndSeed: %v", err)
	}
	_ = dev1.repo.UpsertShareMount(ctx, storage.ShareMountRecord{
		MountID: "m-self", LocalPath: personalDir, GroupID: selfGroupID,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		InfoHashV2:      manifest.InfoHashV2, LastIndexedAt: clk.Now().Unix(),
	})
	if _, err := dev1.groups.PublishManifest(ctx, selfGroupID, manifest); err != nil {
		t.Fatalf("dev1 PublishManifest: %v", err)
	}
	connectMesh(t, selfGroupID, dev1, dev2)
	_ = dev1.groups.PublishPrivatePEX(ctx, selfGroupID, manifest.InfoHashV2, dev1.auth.DirectAddrs(), true)

	// Device 2 automatically mirrors the folder into group_pool/ under SELF_BACKUP leases.
	deadline := time.Now().Add(waitBudget(t, 15*time.Second))
	for {
		st, err := dev2.swarm.SwarmHealth(ctx, selfGroupID, manifest.InfoHashV2)
		leases, lerr := dev2.repo.GetStorageLeasesByInfoHash(ctx, selfGroupID, manifest.InfoHashV2)
		if err == nil && st.Complete && st.IsSeeding && lerr == nil && len(leases) == 2 && leases[0].LeaseType == storage.LeaseTypeSelfBackup {
			break
		}
		if time.Now().After(deadline) {
			st1, err1 := dev1.swarm.SwarmHealth(ctx, selfGroupID, manifest.InfoHashV2)
			manifests2, _ := dev2.repo.ListGroupManifests(ctx, selfGroupID)
			obs2 := dev2.groups.ObservedSeeders(selfGroupID, manifest.InfoHashV2, time.Hour)
			t.Fatalf("timed out waiting for dev2 SELF_BACKUP: dev2.health=%+v (err=%v) dev2.leases=%d dev2.manifests=%d dev2.obs=%d dev1.health=%+v (err=%v)",
				st, err, len(leases), len(manifests2), len(obs2), st1, err1)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Verify byte-for-byte integrity of both replicated files on Device 2 and zero publicClient usage.
	if dev1.swarm.PublicTorrentCount() != 0 || dev2.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("Tier 0 Self-Group must NEVER touch publicClient")
	}
	dev2Leases, err := dev2.repo.GetStorageLeasesByInfoHash(ctx, selfGroupID, manifest.InfoHashV2)
	if err != nil || len(dev2Leases) != 2 {
		t.Fatalf("dev2 leases: %v", err)
	}
	foundHashes := map[[32]byte]bool{}
	for _, l := range dev2Leases {
		foundHashes[sha256File(t, l.LocalDiskPath)] = true
	}
	if !foundHashes[hash1] || !foundHashes[hash2] {
		t.Fatalf("replicated Tier 0 files did not match original SHA-256 hashes")
	}

	// Verify external stranger with a different UserKey is strictly rejected from Tier 0.
	allowed, err := dev1.contracts.ValidateDownloadAllowed(ctx, selfGroupID, stranger.identity.UserID())
	if err != nil || allowed {
		t.Fatalf("expected stranger rejected from Tier 0 ValidateDownloadAllowed, got allowed=%v err=%v", allowed, err)
	}
}

// Integration Test D: Pool Quota Eviction & Cross-Swarm Deduplication.
// Verifies that exceeding local_pool_cap_bytes evicts the LRU pooled lease cleanly (preserving
// USER_PIN & ShareMount), and that an identical file shared across two authorized ISOLATED private
// groups is stored once by pieces_root (never leaking to publicClient) and remains intact & auditable
// in Group 2 when evicted from Group 1.
func TestM4_PoolQuotaEvictionAndCrossSwarmDedup(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC))

	nodeA := startM4TestNodeWithReconcile(t, "pub-a", nil, clk, false, time.Hour)
	nodeB := startM4TestNodeWithReconcile(t, "pool-b", nil, clk, false, time.Hour)

	// Create TWO separate ISOLATED private groups with proactive push enabled.
	createPrivateGroup := func(name string, capB uint64) string {
		sum, err := nodeA.groups.CreateGroup(ctx, name, pbv1.GroupTier_GROUP_TIER_PRIVATE, 10<<20)
		if err != nil {
			t.Fatalf("CreateGroup %s: %v", name, err)
		}
		gid := sum.GroupId
		if _, err := nodeA.groups.PublishContractUpdate(ctx, gid, &pbv1.GroupContract{
			Version:                2,
			AllowProactivePush:     true,
			ProactiveSeedTarget:    1,
			MaxProactivePushBytes:  10 << 20,
			EvictionPolicy:         pbv1.PoolEvictionPolicy_POOL_EVICTION_TTL_THEN_LRU,
			EnableStorageAudits:    true,
			AuditIntervalSeconds:   60,
			MaxMissedAudits:        2,
			AllowPublicSwarmBridge: false,
			DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		}); err != nil {
			t.Fatalf("PublishContractUpdate %s: %v", name, err)
		}
		inv, _, err := nodeA.groups.CreateInvite(ctx, gid, time.Hour)
		if err != nil {
			t.Fatalf("CreateInvite %s: %v", name, err)
		}
		if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(inv)); err != nil {
			t.Fatalf("nodeB join %s: %v", name, err)
		}
		if _, err := nodeB.groups.SetGroupPoolCap(ctx, gid, capB); err != nil {
			t.Fatalf("nodeB set cap %s: %v", name, err)
		}
		connectMesh(t, gid, nodeA, nodeB)
		waitUntil(t, 5*time.Second, "gossipsub mesh ready for "+name, func() bool {
			pa, _ := nodeA.groups.ActiveGroupPeers(ctx, gid)
			pb, _ := nodeB.groups.ActiveGroupPeers(ctx, gid)
			return len(pa) >= 1 && len(pb) >= 1
		})
		return gid
	}

	group1 := createPrivateGroup("company-alpha", 10<<20)
	group2 := createPrivateGroup("creative-beta", 10<<20)

	// Part 1: Publish an identical 48 KiB file into BOTH Group 1 and Group 2.
	sharedPath := filepath.Join(t.TempDir(), "identical-master.bin")
	_, origHash := writeRandomFile(t, sharedPath, 48*1024)

	publishFile := func(gid, title string, pieceLen uint32) *pbv1.ContentManifest {
		m, err := nodeA.swarm.IndexAndSeed(ctx, data.IndexRequest{
			GroupID:              gid,
			LocalPath:            sharedPath,
			Title:                title,
			SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			RequestProactiveSeed: true,
			PieceLength:          pieceLen,
		})
		if err != nil {
			t.Fatalf("IndexAndSeed %s: %v", gid, err)
		}
		_ = nodeA.repo.UpsertShareMount(ctx, storage.ShareMountRecord{
			MountID:   "m-" + gid + "-" + hex.EncodeToString(m.InfoHashV2[:4]),
			LocalPath: sharedPath, GroupID: gid, RequestProactiveSeed: true,
			SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			InfoHashV2:      m.InfoHashV2, LastIndexedAt: clk.Now().Unix(),
		})
		if _, err := nodeA.groups.PublishManifest(ctx, gid, m); err != nil {
			t.Fatalf("PublishManifest %s: %v", gid, err)
		}
		connectMesh(t, gid, nodeA, nodeB)
		_ = nodeA.groups.PublishPrivatePEX(ctx, gid, m.InfoHashV2, nodeA.auth.DirectAddrs(), true)
		return m
	}

	// Use different piece lengths across Group 1 (16 KiB) and Group 2 (32 KiB) so info_hash_v2 differs
	// while BEP 52 per-file pieces_root is identical!
	m1 := publishFile(group1, "master-g1.bin", 16*1024)
	waitForCompletedPoolLease(t, ctx, nodeB, group1, m1.InfoHashV2, 15*time.Second)

	m2 := publishFile(group2, "master-g2.bin", 32*1024)

	piecesRoot := m1.Files[0].PiecesRoot
	if !bytes.Equal(piecesRoot, m2.Files[0].PiecesRoot) {
		t.Fatalf("expected identical pieces_root across Group 1 and Group 2")
	}

	waitForCompletedPoolLease(t, ctx, nodeB, group2, m2.InfoHashV2, 15*time.Second)

	// Verify single physical .blob file on disk (ref-count == 2) and zero publicClient exposure.
	if nodeB.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("expected PublicTorrentCount=0 for ISOLATED deduped swarms, got %d", nodeB.swarm.PublicTorrentCount())
	}
	if rc := nodeB.dedup.RefCount(piecesRoot); rc != 2 {
		t.Fatalf("expected DedupStore RefCount=2 across Group 1 and Group 2, got %d", rc)
	}
	leases1, _ := nodeB.repo.GetStorageLeasesByInfoHash(ctx, group1, m1.InfoHashV2)
	leases2, _ := nodeB.repo.GetStorageLeasesByInfoHash(ctx, group2, m2.InfoHashV2)
	if len(leases1) != 1 || len(leases2) != 1 {
		t.Fatalf("expected 1 lease in each group, got g1=%d g2=%d", len(leases1), len(leases2))
	}
	if leases1[0].LocalDiskPath != leases2[0].LocalDiskPath {
		t.Fatalf("expected single shared dedup path, got %q vs %q", leases1[0].LocalDiskPath, leases2[0].LocalDiskPath)
	}
	if got := sha256File(t, leases1[0].LocalDiskPath); got != origHash {
		t.Fatalf("deduped blob SHA-256 mismatch")
	}

	// Part 2: Quota Eviction in Group 1 (with USER_PIN & ShareMount protected).
	// Add a second 48 KiB file into Group 1 and cap Group 1 to 64 KiB so the older/LRU m1 lease is evicted!
	clk.Advance(5 * time.Minute)
	extraPath := filepath.Join(t.TempDir(), "second-g1.bin")
	writeRandomFile(t, extraPath, 48*1024)
	mExtra, err := nodeA.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID: group1, LocalPath: extraPath, Title: "second-g1.bin",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, RequestProactiveSeed: true, PieceLength: 16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexAndSeed extra: %v", err)
	}
	if _, err := nodeA.groups.PublishManifest(ctx, group1, mExtra); err != nil {
		t.Fatalf("PublishManifest extra: %v", err)
	}
	connectMesh(t, group1, nodeA, nodeB)
	_ = nodeA.groups.PublishPrivatePEX(ctx, group1, mExtra.InfoHashV2, nodeA.auth.DirectAddrs(), true)

	waitForCompletedPoolLease(t, ctx, nodeB, group1, mExtra.InfoHashV2, 15*time.Second)

	// Add a protected USER_PIN lease in Group 1 and tighten cap to 64 KiB -> m1 (oldest/LRU) must be evicted!
	pinHash := sha256.Sum256([]byte("pinned-important"))
	pinFile := filepath.Join(nodeB.paths.GroupPoolDir, "pinned.bin")
	if err := os.WriteFile(pinFile, []byte("keep-me"), 0o600); err != nil {
		t.Fatalf("write USER_PIN file: %v", err)
	}
	if err := nodeB.repo.UpsertStorageLease(ctx, storage.StorageLeaseRecord{
		LeaseID: "pin-g1", GroupID: group1, InfoHashV2: pinHash[:], PiecesRoot: pinHash[:],
		LeaseType: storage.LeaseTypeUserPin, SizeBytes: 100 << 10, LocalDiskPath: pinFile,
		CreatedAt: clk.Now().Add(-24 * time.Hour).Unix(), LastServedAt: clk.Now().Add(-24 * time.Hour).Unix(),
	}); err != nil {
		t.Fatalf("upsert USER_PIN lease: %v", err)
	}

	if _, err := nodeB.groups.SetGroupPoolCap(ctx, group1, 64*1024); err != nil {
		t.Fatalf("tighten group1 pool cap: %v", err)
	}
	reclaimed, err := nodeB.contracts.EnforcePoolQuotas(ctx, group1)
	if err != nil {
		t.Fatalf("EnforcePoolQuotas group1: %v", err)
	}
	if reclaimed < 48*1024 {
		t.Fatalf("expected at least 48 KiB reclaimed from Group 1, got %d", reclaimed)
	}

	// Verify m1 was evicted from Group 1 while USER_PIN and mExtra remain.
	if rem1, _ := nodeB.repo.GetStorageLeasesByInfoHash(ctx, group1, m1.InfoHashV2); len(rem1) != 0 {
		t.Fatalf("expected LRU lease m1 evicted from Group 1, still found %d", len(rem1))
	}
	if remExtra, err := nodeB.repo.GetStorageLeasesByInfoHash(ctx, group1, mExtra.InfoHashV2); err != nil || len(remExtra) != 1 {
		t.Fatalf("expected mExtra lease to remain in Group 1, got len=%d err=%v", len(remExtra), err)
	}
	if _, err := nodeB.repo.GetStorageLease(ctx, "pin-g1"); err != nil {
		t.Fatalf("USER_PIN lease must survive quota eviction: %v", err)
	}

	// CRITICAL DEDUP CHECK: Evicting m1 from Group 1 MUST NOT delete the shared .blob still needed by Group 2!
	if rc := nodeB.dedup.RefCount(piecesRoot); rc != 1 {
		t.Fatalf("expected DedupStore RefCount=1 after Group 1 eviction, got %d", rc)
	}
	if got := sha256File(t, leases2[0].LocalDiskPath); got != origHash {
		t.Fatalf("shared dedup blob corrupted or deleted after Group 1 eviction")
	}

	// Verify Group 2 on Node B still passes a live /peerpolis/audit/1.0.0 challenge from Node A!
	_ = nodeB.groups.PublishPrivatePEX(ctx, group2, m2.InfoHashV2, nodeB.auth.DirectAddrs(), true)
	waitUntil(t, 5*time.Second, "nodeA observes nodeB seeding Group 2", func() bool {
		for _, obs := range nodeA.groups.ObservedSeeders(group2, m2.InfoHashV2, time.Hour) {
			if obs.UserID == nodeB.identity.UserID() {
				return true
			}
		}
		return false
	})
	auditG2, err := nodeA.contracts.RunAuditCycleWithStats(ctx, group2, true)
	if err != nil {
		t.Fatalf("Group 2 audit after Group 1 eviction: %v", err)
	}
	if auditG2.ChallengesSent == 0 || auditG2.ChallengesPassed == 0 || auditG2.ChallengesFailed != 0 {
		t.Fatalf("expected Group 2 audit to pass after Group 1 eviction, got %+v", auditG2)
	}
}
