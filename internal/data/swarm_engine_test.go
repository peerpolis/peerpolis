package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type m2TestNode struct {
	t        *testing.T
	dataDir  string
	identity *ppcrypto.Identity
	db       *storage.DB
	repo     *storage.Repository
	host     *control.Host
	groups   *control.GroupManager
	auth     *AuthTransport
	swarm    *SwarmEngine
}

type testGroupContextProvider struct {
	gm *control.GroupManager
}

func (p *testGroupContextProvider) GetGroupContext(ctx context.Context, groupID string) (*GroupContext, error) {
	g, c, err := p.gm.GetGroupAndContract(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return &GroupContext{
		GroupID:     g.GroupID,
		Tier:        g.Tier,
		GroupSecret: g.GroupSecret,
		Contract:    c,
	}, nil
}

func startM2TestNode(t *testing.T, name string, autoSelf bool) *m2TestNode {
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

	id, err := ppcrypto.GenerateIdentity(name, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity %s: %v", name, err)
	}

	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open %s: %v", name, err)
	}
	repo := storage.NewRepository(db)

	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{
			"/ip4/127.0.0.1/tcp/0",
		},
		EnableMDNS: false,
		EnableDHT:  false,
		EnableNAT:  false,
	})
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("NewHost %s: %v", name, err)
	}

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{
		AutoEnsureSelfGroup: autoSelf,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}

	auth, err := NewAuthTransport(h.Raw(), AuthTransportConfig{
		DirectListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewAuthTransport %s: %v", name, err)
	}

	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:                  id,
		ManifestsDir:              paths.ManifestsDir,
		Auth:                      auth,
		Groups:                    &testGroupContextProvider{gm: gm},
		PublishPEX:                gm.PublishPrivatePEX,
		PublicListenAddr:          "127.0.0.1:0",
		EnablePublicDHT:           false, // Hermetic test: no external internet DHT
		EnablePublicTrackers:      false, // Hermetic test: no external internet trackers
		EnablePublicPEX:           true,
		DisablePublicUTP:          true,
		DisablePublicIPv6:         true,
		AllowLoopbackDebridHTTP:   true,
		TransferTelemetryInterval: 25 * time.Millisecond,
	})
	if err != nil {
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewSwarmEngine %s: %v", name, err)
	}

	gm.SetPrivatePEXHandler(func(ctx context.Context, ann *pbv1.PrivatePEXAnnouncement) {
		_ = engine.AddGroupPeer(ctx, ann.GroupId, ann.InfoHashV2, PeerEndpoint{
			Libp2pPeerID: ann.Libp2PPeerId,
			DirectAddrs:  ann.DirectAddrs,
			IsSeeder:     ann.IsSeeder,
		})
	})

	return &m2TestNode{
		t:        t,
		dataDir:  dataDir,
		identity: id,
		db:       db,
		repo:     repo,
		host:     h,
		groups:   gm,
		auth:     auth,
		swarm:    engine,
	}
}

func (n *m2TestNode) stop() {
	if n.swarm != nil {
		_ = n.swarm.Close()
		n.swarm = nil
	}
	if n.groups != nil {
		_ = n.groups.Close()
		n.groups = nil
	}
	if n.host != nil {
		_ = n.host.Close()
		n.host = nil
	}
	if n.db != nil {
		_ = n.db.Close(context.Background())
		n.db = nil
	}
}

func (n *m2TestNode) shareDirectory(ctx context.Context, groupID, dirPath string, vis pbv1.SwarmVisibility, hybrid bool) *pbv1.ContentManifest {
	n.t.Helper()
	absPath, err := filepath.Abs(dirPath)
	if err != nil {
		n.t.Fatalf("abs %s: %v", dirPath, err)
	}
	absPath = filepath.Clean(absPath)
	if resolved, rerr := filepath.EvalSymlinks(absPath); rerr == nil {
		absPath = filepath.Clean(resolved)
	}

	excludes, err := n.repo.ListChildMountsOtherGroups(ctx, absPath, groupID)
	if err != nil {
		n.t.Fatalf("ListChildMountsOtherGroups: %v", err)
	}

	manifest, err := n.swarm.IndexAndSeed(ctx, IndexRequest{
		GroupID:         groupID,
		LocalPath:       absPath,
		SwarmVisibility: vis,
		GenerateHybrid:  hybrid,
		ExcludeSubpaths: excludes,
	})
	if err != nil {
		n.t.Fatalf("IndexAndSeed %s: %v", absPath, err)
	}

	mountHash := sha256.Sum256([]byte(groupID + "|" + absPath))
	if err := n.repo.UpsertShareMount(ctx, storage.ShareMountRecord{
		MountID:         hex.EncodeToString(mountHash[:16]),
		LocalPath:       absPath,
		GroupID:         groupID,
		SwarmVisibility: manifest.SwarmVisibility,
		InfoHashV2:      manifest.InfoHashV2,
		InfoHashV1:      manifest.InfoHashV1,
		LastIndexedAt:   manifest.CreatedAt,
	}); err != nil {
		n.t.Fatalf("UpsertShareMount: %v", err)
	}

	if _, err := n.groups.PublishManifest(ctx, groupID, manifest); err != nil {
		n.t.Fatalf("PublishManifest: %v", err)
	}
	return manifest
}

func sha256File(t *testing.T, p string) [32]byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return sha256.Sum256(b)
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// Integration Test A (3-node ISOLATED):
// Node A shares /work (ISOLATED) with Group 1 and /work/projects (ISOLATED) with Group 2.
// Node B (Group 1 only) receives MANIFEST_PUBLISH + PrivatePEX and downloads /work completely
// over /peerpolis/bt/1.0.0 with SHA-256 verification without seeing /work/projects.
// Unauthorized Node C holding Node A's raw info_hash_v2, libp2p PeerID, and direct TCP endpoint
// is rejected at handshake and downloads 0 bytes.
func TestMilestone2IsolatedTransferAndUnauthorizedRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	nodeA := startM2TestNode(t, "nodeA-iso", false)
	defer nodeA.stop()
	nodeB := startM2TestNode(t, "nodeB-iso", false)
	defer nodeB.stop()
	nodeC := startM2TestNode(t, "nodeC-unauth", false)
	defer nodeC.stop()

	// Create Group 1 (A + B) and Group 2 (A only), both locked ISOLATED.
	group1, err := nodeA.groups.CreateGroup(ctx, "Group 1 Work", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup 1: %v", err)
	}
	group2, err := nodeA.groups.CreateGroup(ctx, "Group 2 Projects", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup 2: %v", err)
	}

	invite1, _, err := nodeA.groups.CreateInvite(ctx, group1.GroupId, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite 1: %v", err)
	}
	if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(invite1)); err != nil {
		t.Fatalf("Node B JoinGroup 1: %v", err)
	}

	// Wait for GossipSub mesh between A and B on Group 1.
	waitForCondition(t, 5*time.Second, "GossipSub mesh A<->B on Group 1", func() bool {
		pA, _ := nodeA.groups.ActiveGroupPeers(ctx, group1.GroupId)
		pB, _ := nodeB.groups.ActiveGroupPeers(ctx, group1.GroupId)
		return len(pA) >= 1 && len(pB) >= 1
	})

	// Prepare /work and nested /work/projects inside t.TempDir().
	workDir := filepath.Join(t.TempDir(), "work")
	docsDir := filepath.Join(workDir, "docs")
	projectsDir := filepath.Join(workDir, "projects")
	for _, d := range []string{docsDir, projectsDir} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatalf("MkdirAll %s: %v", d, err)
		}
	}

	readmePath := filepath.Join(workDir, "readme.txt")
	specPath := filepath.Join(docsDir, "spec.bin")
	secretPath := filepath.Join(projectsDir, "secret.txt")

	specData := make([]byte, 96*1024+511)
	if _, err := rand.Read(specData); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	if err := os.WriteFile(readmePath, []byte("Group 1 shared readme content"), 0o640); err != nil {
		t.Fatalf("write readme: %v", err)
	}
	if err := os.WriteFile(specPath, specData, 0o640); err != nil {
		t.Fatalf("write spec.bin: %v", err)
	}
	if err := os.WriteFile(secretPath, []byte("GROUP-2-TOP-SECRET-PROJECT"), 0o640); err != nil {
		t.Fatalf("write secret.txt: %v", err)
	}

	// Register Group 2 mount (/work/projects) and Group 1 mount (/work).
	manifestG2 := nodeA.shareDirectory(ctx, group2.GroupId, projectsDir, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, false)
	manifestG1 := nodeA.shareDirectory(ctx, group1.GroupId, workDir, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, false)

	// Verify independent swarms and subdirectory permission boundary.
	if bytes.Equal(manifestG1.InfoHashV2, manifestG2.InfoHashV2) {
		t.Fatalf("Group 1 and Group 2 mounts must have independent info_hash_v2 values")
	}
	for _, fe := range manifestG1.Files {
		if fe.RelativePath == "projects/secret.txt" {
			t.Fatalf("Group 2 file %q leaked into Group 1 manifest", fe.RelativePath)
		}
	}
	if nodeA.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("ISOLATED shares must never touch publicClient; got %d public torrents", nodeA.swarm.PublicTorrentCount())
	}
	if nodeA.swarm.PrivateTorrentCount() != 2 {
		t.Fatalf("expected 2 isolated torrents on Node A privateClient, got %d", nodeA.swarm.PrivateTorrentCount())
	}

	// Wait for Node B to receive MANIFEST_PUBLISH over Group 1.
	var discoveredB *pbv1.ContentManifest
	waitForCondition(t, 5*time.Second, "Node B receives Group 1 MANIFEST_PUBLISH", func() bool {
		m, err := nodeB.repo.GetManifestByInfoHash(ctx, group1.GroupId, manifestG1.InfoHashV2)
		if err == nil && m != nil {
			discoveredB = m
			return true
		}
		return false
	})

	// Re-broadcast PrivatePEX from Node A so Node B receives Node A's libp2p PeerID endpoint cleanly.
	if err := nodeA.groups.PublishPrivatePEX(ctx, group1.GroupId, manifestG1.InfoHashV2, nodeA.auth.DirectAddrs(), true); err != nil {
		t.Fatalf("Node A PublishPrivatePEX: %v", err)
	}

	// Node B joins the ISOLATED swarm and downloads /work into its destination directory.
	destB := filepath.Join(t.TempDir(), "nodeB-download")
	handleB, err := nodeB.swarm.EnsureSwarm(ctx, group1.GroupId, discoveredB, destB)
	if err != nil {
		t.Fatalf("Node B EnsureSwarm: %v", err)
	}
	if handleB.ClientPlane() != "private" {
		t.Fatalf("Node B client plane = %q, want private", handleB.ClientPlane())
	}
	if err := handleB.WaitComplete(ctx); err != nil {
		t.Fatalf("Node B WaitComplete: %v", err)
	}

	// Verify byte-for-byte SHA-256 integrity on Node B and confirm projects/secret.txt was NOT downloaded.
	if sha256File(t, filepath.Join(destB, "readme.txt")) != sha256File(t, readmePath) {
		t.Fatalf("Node B downloaded readme.txt SHA-256 mismatch")
	}
	if sha256File(t, filepath.Join(destB, "docs", "spec.bin")) != sha256File(t, specPath) {
		t.Fatalf("Node B downloaded docs/spec.bin SHA-256 mismatch")
	}
	if _, err := os.Stat(filepath.Join(destB, "projects", "secret.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Group 2 secret file unexpectedly present in Node B download dir")
	}

	// Unauthorized Node C attempts to connect to Node A using leaked info_hash_v2 + PeerID + direct TCP addr.
	if _, err := nodeC.host.ConnectMultiaddr(ctx, nodeA.host.FullAddrs()[0]); err != nil {
		t.Fatalf("connect C -> A libp2p: %v", err)
	}

	// Attack 1: Node C opens /peerpolis/bt/1.0.0 to Node A with a forged/wrong-group SwarmAuthToken.
	forgedSecret, _ := ppcrypto.GenerateGroupSecret()
	forgedToken := ppcrypto.DeriveSwarmAuthToken(forgedSecret, manifestG1.InfoHashV2)
	sC, err := nodeC.host.Raw().NewStream(ctx, nodeA.host.PeerID(), BTProtocolID)
	if err != nil {
		t.Fatalf("Node C open /peerpolis/bt/1.0.0 stream: %v", err)
	}
	cStreamConn := newStreamConn(sC, nodeC.auth.Addr(), &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1})
	if err := performClientAuthHandshake(cStreamConn, manifestG1.InfoHashV2, forgedToken); !errors.Is(err, ErrAuthRejected) {
		_ = sC.Reset()
		t.Fatalf("Node C forged /peerpolis/bt/1.0.0 handshake expected ErrAuthRejected, got %v", err)
	}
	_ = sC.Reset()

	// Attack 2: Node C dials Node A's direct AuthTransport TCP port with a plain raw BitTorrent handshake.
	rawConn, err := net.DialTimeout("tcp", nodeA.auth.DirectAddr(), 2*time.Second)
	if err != nil {
		t.Fatalf("Node C dial Node A direct TCP: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	_ = rawConn.SetDeadline(time.Now().Add(2 * time.Second))

	btHandshake := make([]byte, 68)
	btHandshake[0] = 19
	copy(btHandshake[1:20], "BitTorrent protocol")
	copy(btHandshake[28:48], manifestG1.InfoHashV2[:20])
	if _, err := rawConn.Write(btHandshake); err != nil {
		t.Fatalf("Node C write raw BT handshake: %v", err)
	}
	nBytes, rerr := io.ReadFull(rawConn, make([]byte, 1))
	if nBytes != 0 || rerr == nil {
		t.Fatalf("unauthorized Node C received %d bytes (err=%v), want 0 bytes and immediate close", nBytes, rerr)
	}
}

// Integration Test B (Governance Lock):
// Attempting to publish or join HYBRID_RECIPROCAL or PUBLIC_OPEN in a GROUP_TIER_SELF group
// or a GROUP_TIER_PRIVATE group with allow_public_swarm_bridge = false fails cleanly before
// touching publicClient.
func TestMilestone2GovernanceLockRejectsPublicBridge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	nodeA := startM2TestNode(t, "nodeA-gov", true)
	defer nodeA.stop()

	sampleDir := filepath.Join(t.TempDir(), "sample")
	if err := os.MkdirAll(sampleDir, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sampleDir, "demo.txt"), []byte("confidential demo"), 0o640); err != nil {
		t.Fatalf("write demo.txt: %v", err)
	}

	selfGroupID, err := nodeA.identity.SelfGroupID()
	if err != nil {
		t.Fatalf("SelfGroupID: %v", err)
	}

	// 1. GROUP_TIER_SELF rejects HYBRID_RECIPROCAL and PUBLIC_OPEN on IndexAndSeed.
	for _, vis := range []pbv1.SwarmVisibility{
		pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
	} {
		_, err := nodeA.swarm.IndexAndSeed(ctx, IndexRequest{
			GroupID:         selfGroupID,
			LocalPath:       sampleDir,
			SwarmVisibility: vis,
		})
		if !errors.Is(err, contract.ErrSelfGroupBridgeForbidden) {
			t.Fatalf("SELF IndexAndSeed(%s) err = %v, want ErrSelfGroupBridgeForbidden", vis, err)
		}
	}

	// Creating a SELF group with allow_public_swarm_bridge = true must also fail.
	if _, err := nodeA.groups.CreateGroupWithPolicy(
		ctx,
		"Invalid Self Bridge",
		pbv1.GroupTier_GROUP_TIER_SELF,
		0,
		true,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	); !errors.Is(err, contract.ErrSelfGroupBridgeForbidden) {
		t.Fatalf("CreateGroupWithPolicy(SELF, bridge=true) err = %v, want ErrSelfGroupBridgeForbidden", err)
	}

	// 2. GROUP_TIER_PRIVATE with allow_public_swarm_bridge = false rejects HYBRID_RECIPROCAL and PUBLIC_OPEN.
	lockedGroup, err := nodeA.groups.CreateGroupWithPolicy(
		ctx,
		"Company Confidential",
		pbv1.GroupTier_GROUP_TIER_PRIVATE,
		0,
		false,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	)
	if err != nil {
		t.Fatalf("CreateGroupWithPolicy locked: %v", err)
	}

	if _, err := nodeA.swarm.IndexAndSeed(ctx, IndexRequest{
		GroupID:         lockedGroup.GroupId,
		LocalPath:       sampleDir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	}); !errors.Is(err, contract.ErrPublicSwarmBridgeDisabled) {
		t.Fatalf("locked PRIVATE IndexAndSeed(HYBRID) err = %v, want ErrPublicSwarmBridgeDisabled", err)
	}

	if _, err := nodeA.swarm.IndexAndSeed(ctx, IndexRequest{
		GroupID:         lockedGroup.GroupId,
		LocalPath:       sampleDir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
	}); !errors.Is(err, contract.ErrVisibilityPolicyViolation) {
		t.Fatalf("locked PRIVATE IndexAndSeed(PUBLIC_OPEN) err = %v, want ErrVisibilityPolicyViolation", err)
	}

	// 3. EnsureSwarm also rejects a non-compliant manifest before touching publicClient.
	fakeHash := make([]byte, 32)
	fakeHash[0] = 0x42
	if _, err := nodeA.swarm.EnsureSwarm(ctx, lockedGroup.GroupId, &pbv1.ContentManifest{
		InfoHashV2:      fakeHash,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	}, t.TempDir()); !errors.Is(err, contract.ErrPublicSwarmBridgeDisabled) {
		t.Fatalf("locked PRIVATE EnsureSwarm(HYBRID) err = %v, want ErrPublicSwarmBridgeDisabled", err)
	}

	// Confirm publicClient was never touched.
	if nodeA.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("expected 0 torrents on publicClient after rejected requests, got %d", nodeA.swarm.PublicTorrentCount())
	}
}

// Integration Test C (HYBRID_RECIPROCAL + Public Reciprocity):
// In a private group with allow_public_swarm_bridge = true, Node A publishes a HYBRID_RECIPROCAL
// directory routed to publicClient. An external plain anacrolix/torrent client (non-PeerPolis)
// connects via standard BT handshake and downloads the full content reciprocally; Node B (group
// member) downloads via publicClient + PrivatePEX, Node A shuts down, and a second external plain
// BitTorrent client downloads the full content reciprocally from Node B's publicClient.
func TestMilestone2HybridReciprocalPublicInteroperability(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	nodeA := startM2TestNode(t, "nodeA-hybrid", false)
	defer nodeA.stop()
	nodeB := startM2TestNode(t, "nodeB-hybrid", false)
	defer nodeB.stop()

	group, err := nodeA.groups.CreateGroupWithPolicy(
		ctx,
		"Jazz Collectors Hybrid",
		pbv1.GroupTier_GROUP_TIER_PRIVATE,
		0,
		true, // allow_public_swarm_bridge = true
		pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	)
	if err != nil {
		t.Fatalf("CreateGroupWithPolicy hybrid: %v", err)
	}

	invite, _, err := nodeA.groups.CreateInvite(ctx, group.GroupId, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(invite)); err != nil {
		t.Fatalf("Node B JoinGroup: %v", err)
	}

	// Verify Node B synced the contract with allow_public_swarm_bridge = true.
	waitForCondition(t, 5*time.Second, "Node B receives active hybrid GroupContract", func() bool {
		c, err := nodeB.repo.GetActiveGroupContract(ctx, group.GroupId)
		return err == nil && c != nil && c.AllowPublicSwarmBridge
	})

	// Prepare shared album directory.
	albumDir := filepath.Join(t.TempDir(), "cc-jazz-album")
	if err := os.MkdirAll(albumDir, 0o750); err != nil {
		t.Fatalf("MkdirAll albumDir: %v", err)
	}
	track1 := make([]byte, 48*1024+333)
	track2 := make([]byte, 32*1024+777)
	_, _ = rand.Read(track1)
	_, _ = rand.Read(track2)
	track1Path := filepath.Join(albumDir, "01-blue.bin")
	track2Path := filepath.Join(albumDir, "02-green.bin")
	if err := os.WriteFile(track1Path, track1, 0o640); err != nil {
		t.Fatalf("write track1: %v", err)
	}
	if err := os.WriteFile(track2Path, track2, 0o640); err != nil {
		t.Fatalf("write track2: %v", err)
	}

	// Node A publishes HYBRID_RECIPROCAL (with hybrid v1+v2 metainfo) -> routes exclusively to publicClient.
	manifest := nodeA.shareDirectory(ctx, group.GroupId, albumDir, pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL, true)

	if nodeA.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("HYBRID_RECIPROCAL must not be added to privateClient; got %d", nodeA.swarm.PrivateTorrentCount())
	}
	if nodeA.swarm.PublicTorrentCount() != 1 {
		t.Fatalf("expected 1 torrent on Node A publicClient, got %d", nodeA.swarm.PublicTorrentCount())
	}
	if len(manifest.InfoHashV1) != 20 || len(manifest.InfoHashV2) != 32 {
		t.Fatalf("expected hybrid v1+v2 hashes, got len(v1)=%d len(v2)=%d", len(manifest.InfoHashV1), len(manifest.InfoHashV2))
	}

	miBytes, err := nodeA.swarm.GetMetaInfoBytes(manifest.InfoHashV2)
	if err != nil {
		t.Fatalf("GetMetaInfoBytes: %v", err)
	}

	// Confirm the .torrent metainfo exposes zero GroupSecret or GroupID control-plane metadata.
	groupRecA, _ := nodeA.repo.GetGroup(ctx, group.GroupId)
	if bytes.Contains(miBytes, groupRecA.GroupSecret) {
		t.Fatal("CRITICAL: GroupSecret leaked into public .torrent metainfo bytes")
	}
	if bytes.Contains(miBytes, []byte(group.GroupId)) {
		t.Fatal("CRITICAL: private GroupID leaked into public .torrent metainfo bytes")
	}

	// 1. External plain BitTorrent client #1 (not a PeerPolis member) downloads from Node A's publicClient.
	extDir1 := filepath.Join(t.TempDir(), "external-bt-1")
	downloadViaPlainBTClient(t, ctx, miBytes, nodeA.swarm.PublicListenAddr(), extDir1)

	if sha256File(t, filepath.Join(extDir1, "01-blue.bin")) != sha256File(t, track1Path) {
		t.Fatalf("external BT client #1 track1 SHA-256 mismatch")
	}
	if sha256File(t, filepath.Join(extDir1, "02-green.bin")) != sha256File(t, track2Path) {
		t.Fatalf("external BT client #1 track2 SHA-256 mismatch")
	}

	// 2. Node B (group member) receives MANIFEST_PUBLISH + PrivatePEX and downloads via publicClient.
	var discoveredB *pbv1.ContentManifest
	waitForCondition(t, 5*time.Second, "Node B receives hybrid MANIFEST_PUBLISH", func() bool {
		m, err := nodeB.repo.GetManifestByInfoHash(ctx, group.GroupId, manifest.InfoHashV2)
		if err == nil && m != nil {
			discoveredB = m
			return true
		}
		return false
	})

	if err := nodeA.groups.PublishPrivatePEX(ctx, group.GroupId, manifest.InfoHashV2, []string{nodeA.swarm.PublicListenAddr()}, true); err != nil {
		t.Fatalf("Node A PublishPrivatePEX (hybrid): %v", err)
	}

	destB := filepath.Join(t.TempDir(), "nodeB-hybrid-dl")
	handleB, err := nodeB.swarm.EnsureSwarm(ctx, group.GroupId, discoveredB, destB)
	if err != nil {
		t.Fatalf("Node B EnsureSwarm (hybrid): %v", err)
	}
	if handleB.ClientPlane() != "public" {
		t.Fatalf("Node B hybrid client plane = %q, want public", handleB.ClientPlane())
	}
	if err := handleB.WaitComplete(ctx); err != nil {
		t.Fatalf("Node B WaitComplete (hybrid): %v", err)
	}
	if nodeB.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("Node B privateClient must remain at 0 torrents for hybrid swarm")
	}
	if sha256File(t, filepath.Join(destB, "01-blue.bin")) != sha256File(t, track1Path) {
		t.Fatalf("Node B hybrid track1 SHA-256 mismatch")
	}

	// 3. Prove mandatory Public Reciprocity on Node B: shut down Node A completely and verify
	// a second external plain BitTorrent client downloads the full content directly from Node B's publicClient.
	nodeA.stop()

	extDir2 := filepath.Join(t.TempDir(), "external-bt-2")
	downloadViaPlainBTClient(t, ctx, miBytes, nodeB.swarm.PublicListenAddr(), extDir2)

	if sha256File(t, filepath.Join(extDir2, "01-blue.bin")) != sha256File(t, track1Path) {
		t.Fatalf("external BT client #2 (from Node B) track1 SHA-256 mismatch")
	}
	if sha256File(t, filepath.Join(extDir2, "02-green.bin")) != sha256File(t, track2Path) {
		t.Fatalf("external BT client #2 (from Node B) track2 SHA-256 mismatch")
	}
}

func downloadViaPlainBTClient(t *testing.T, ctx context.Context, metaInfoBytes []byte, peerTCPAddr, destDir string) {
	t.Helper()
	if err := os.MkdirAll(destDir, 0o750); err != nil {
		t.Fatalf("MkdirAll plain BT dest: %v", err)
	}

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = destDir
	cfg.DefaultStorage = newDownloadStorage(destDir)
	cfg.SetListenAddr("127.0.0.1:0")
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisableUTP = true
	cfg.DisableIPv6 = true
	cfg.DisableWebtorrent = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableAcceptRateLimiting = true
	cfg.Seed = true
	cfg.NoUpload = false
	cfg.Slogger = slog.New(slog.DiscardHandler)

	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("plain BT NewClient: %v", err)
	}
	defer cl.Close()

	mi, err := metainfo.Load(bytes.NewReader(metaInfoBytes))
	if err != nil {
		t.Fatalf("plain BT metainfo.Load: %v", err)
	}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("plain BT TorrentSpecFromMetaInfoErr: %v", err)
	}
	spec.Storage = newDownloadStorage(destDir)

	tor, _, err := cl.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("plain BT AddTorrentSpec: %v", err)
	}
	defer tor.Drop()

	select {
	case <-tor.GotInfo():
	case <-ctx.Done():
		t.Fatalf("plain BT timed out waiting for info: %v", ctx.Err())
	}

	tcpAddr, err := net.ResolveTCPAddr("tcp", peerTCPAddr)
	if err != nil {
		t.Fatalf("resolve peer TCP addr %q: %v", peerTCPAddr, err)
	}
	tor.AddPeers([]torrent.PeerInfo{{
		Addr:    tcpAddr,
		Source:  torrent.PeerSourceDirect,
		Trusted: true,
	}})
	tor.DownloadAll()

	waitForCondition(t, 15*time.Second, "plain BT client completes download", func() bool {
		return tor.BytesMissing() == 0 && tor.BytesCompleted() == tor.Length()
	})
}
