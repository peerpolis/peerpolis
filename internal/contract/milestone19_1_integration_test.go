package contract_test

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// m191TestNode is a full in-process node (host, group manager, auth transport,
// swarm engine, contract engine) with a real unified library wired into both the
// data plane and the contract engine.
type m191TestNode struct {
	m4TestNode
	library *library.Service
}

// startM191TestNode mirrors startM4TestNode and additionally claims a temp library
// root, wires it as the data-plane resolver and contract EngineConfig.Library, and
// uses a discard logger.
func startM191TestNode(t *testing.T, name string, id *ppcrypto.Identity, clk *testClock) *m191TestNode {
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
		generated, gerr := ppcrypto.GenerateIdentity(name, clk.Now(), 0)
		if gerr != nil {
			t.Fatalf("GenerateIdentity %s: %v", name, gerr)
		}
		id = generated
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open %s: %v", name, err)
	}
	repo := storage.NewRepository(db)
	libStore, err := library.NewStore(db)
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("library store %s: %v", name, err)
	}
	libSvc, err := library.New(paths.LibraryDir, libStore, library.Options{
		StoreUUID:  "m191-store-" + name,
		UserID:     id.UserID(),
		Clock:      clk.Now,
		Logger:     logger,
		StagingTTL: time.Hour,
	})
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("library new %s: %v", name, err)
	}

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
		Clock: clk.Now,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}
	auth, err := data.NewAuthTransport(h.Raw(), data.AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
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
		StreamCacheDir:       paths.StreamCacheDir,
		DedupStore:           dedup,
		Auth:                 auth,
		Groups:               &m4GroupCtxAdapter{gm: gm},
		PublishPEX:           gm.PublishPrivatePEX,
		Library:              libSvc,
		Logger:               logger,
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
			Library:           libSvc,
			ReconcileInterval: 100 * time.Millisecond,
			AuditTimeout:      3 * time.Second,
			PEXSeedTTL:        2 * time.Hour,
			Clock:             clk.Now,
			Logger:            logger,
		},
	)
	if err != nil {
		_ = engine.Close()
		_ = dedup.Close()
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewEngine %s: %v", name, err)
	}
	gm.SetEventHook(ce.HandleGroupEvent)
	auth.SetPeerAdmissionFunc(ce.ValidatePeerDownloadAllowed)

	node := &m191TestNode{
		m4TestNode: m4TestNode{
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
		},
		library: libSvc,
	}
	t.Cleanup(node.shutdown)
	return node
}

// filesShareInode reports whether both paths resolve to the same file.
func filesShareInode(t *testing.T, a, b string) bool {
	t.Helper()
	sa, serr := os.Stat(a)
	if serr != nil {
		t.Fatalf("stat %q: %v", a, serr)
	}
	sb, serr := os.Stat(b)
	if serr != nil {
		t.Fatalf("stat %q: %v", b, serr)
	}
	return os.SameFile(sa, sb)
}

// countRegularFilesUnder counts non-internal regular files under root.
func countRegularFilesUnder(t *testing.T, root string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		if library.IsInternalRel(rel) {
			return nil
		}
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("walk %q: %v", root, err)
	}
	return count
}

// waitM191Lease waits for the contract engine to record reference leases.
func waitM191Lease(t *testing.T, ctx context.Context, node *m191TestNode, groupID string, infoHash []byte, timeout time.Duration) []storage.StorageLeaseRecord {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var leases []storage.StorageLeaseRecord
	for {
		rows, err := node.repo.GetStorageLeasesByInfoHash(ctx, groupID, infoHash)
		if err == nil && len(rows) > 0 {
			leases = rows
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for storage leases: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	return leases
}

func TestM19_1ReferenceLeaseSeedsLibraryAcrossTwoNodes(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock(time.Date(2026, 12, 6, 15, 0, 0, 0, time.UTC))
	identityA, err := ppcrypto.GenerateIdentity("m191-a", clk.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity A: %v", err)
	}
	identityB, err := ppcrypto.GenerateIdentity("m191-b", clk.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity B: %v", err)
	}

	nodeA := startM191TestNode(t, "node-a", identityA, clk)
	nodeB := startM191TestNode(t, "node-b", identityB, clk)

	summary, err := nodeA.groups.CreateGroup(ctx, "m191-group", pbv1.GroupTier_GROUP_TIER_PRIVATE, 20<<20)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := summary.GroupId
	if _, err := nodeA.groups.PublishContractUpdate(ctx, groupID, &pbv1.GroupContract{
		Version:                2,
		AllowProactivePush:     true,
		ProactiveSeedTarget:    1,
		MaxProactivePushBytes:  10 << 20,
		TargetRedundancyFactor: 1,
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
	if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(invite)); err != nil {
		t.Fatalf("JoinGroupWithInvite: %v", err)
	}
	if _, err := nodeB.groups.SetGroupPoolCap(ctx, groupID, 20<<20); err != nil {
		t.Fatalf("SetGroupPoolCap: %v", err)
	}
	connectMesh(t, groupID, &nodeA.m4TestNode, &nodeB.m4TestNode)
	waitUntil(t, 5*time.Second, "both nodes see two online users", func() bool {
		u, uerr := nodeA.groups.OnlineGroupUsers(ctx, groupID)
		return uerr == nil && len(u) == 2
	})

	// Publisher B indexes and temporarily seeds a one-file share. B's mount swarm is
	// the BEP 9 metadata source A needs to seed library bytes for an info hash; B is
	// dropped before the download so the transfer can only come from A's library.
	srcDir := filepath.Join(t.TempDir(), "release")
	if err := os.MkdirAll(srcDir, 0o750); err != nil {
		t.Fatalf("mkdir release: %v", err)
	}
	payload, hash := writeRandomFile(t, filepath.Join(srcDir, "track01.flac"), 96*1024)
	manifest, err := nodeB.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:              groupID,
		LocalPath:            srcDir,
		Title:                "m191-release",
		SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: true,
		PieceLength:          16 * 1024,
	})
	if err != nil {
		t.Fatalf("B IndexAndSeed: %v", err)
	}
	if len(manifest.GetFiles()) != 1 {
		t.Fatalf("manifest files = %d, want 1", len(manifest.GetFiles()))
	}
	piecesRoot := manifest.GetFiles()[0].GetPiecesRoot()
	if len(piecesRoot) != sha256.Size {
		t.Fatalf("pieces_root length = %d, want 32", len(piecesRoot))
	}
	// A already knows B as a group peer, so its library-backed pool swarm can fetch
	// the BEP 9 info dictionary from B before verifying its own canonical bytes.
	if err := nodeA.swarm.AddGroupPeer(ctx, groupID, manifest.InfoHashV2, data.PeerEndpoint{
		Libp2pPeerID: nodeB.host.PeerID().String(),
		DirectAddrs:  nodeB.auth.DirectAddrs(),
		IsSeeder:     true,
	}); err != nil {
		t.Fatalf("A AddGroupPeer(B): %v", err)
	}

	// A imports the same bytes into its library through the M19.1 promotion primitives.
	stage, err := nodeA.library.StageReserve(ctx, library.StageHint{
		TransferID: "fillpromo-m191-test",
		Name:       "track01.flac",
		SizeBytes:  int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("StageReserve: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stage.Dir, "track01.flac"), payload, 0o640); err != nil {
		t.Fatalf("write staged payload: %v", err)
	}
	report, err := nodeA.library.IngestStaged(ctx, library.IngestRequest{
		TransferID: stage.TransferID,
		Origin:     library.OriginDebrid,
		OriginRef:  "m191-info-hash",
		Entries: []library.IngestEntry{{
			RelPath:    "track01.flac",
			Meta:       library.TrackMeta{Artist: "M191 Artist", Album: "M191 Album", Title: "Track One", MIME: "audio/flac"},
			PinKind:    library.PinAutoCache,
			ScopeType:  "debrid",
			ScopeID:    "m191-info-hash",
			PiecesRoot: append([]byte(nil), piecesRoot...),
		}},
	})
	if err != nil {
		t.Fatalf("IngestStaged: %v", err)
	}
	if len(report.Results) != 1 || report.Results[0].Status != "imported" {
		t.Fatalf("unexpected ingest report: %+v", report.Results)
	}
	canonical := report.Results[0].AbsPath
	contentID := report.Results[0].ContentID
	if countRegularFilesUnder(t, nodeA.library.Root()) != 1 {
		t.Fatalf("A library file count = %d, want 1", countRegularFilesUnder(t, nodeA.library.Root()))
	}
	// B publishes the manifest; A (a non-publisher pool seeder) resolves it against
	// its library and records reference leases pointing at the canonical path.
	if _, err := nodeB.groups.PublishManifest(ctx, groupID, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	connectMesh(t, groupID, &nodeA.m4TestNode, &nodeB.m4TestNode)
	if err := nodeA.contracts.ReconcileGroup(ctx, groupID); err != nil {
		t.Fatalf("ReconcileGroup A: %v", err)
	}
	leases := waitM191Lease(t, ctx, nodeA, groupID, manifest.InfoHashV2, 10*time.Second)
	if len(leases) != 1 {
		t.Fatalf("lease count = %d, want 1", len(leases))
	}
	lease := leases[0]
	if lease.Mode != storage.LeaseModeReference {
		t.Fatalf("lease mode = %q, want reference", lease.Mode)
	}
	if lease.ContentID != contentID {
		t.Fatalf("lease content id = %q, want %q", lease.ContentID, contentID)
	}
	if filepath.Clean(lease.LocalDiskPath) != filepath.Clean(canonical) {
		t.Fatalf("lease path = %q, want %q", lease.LocalDiskPath, canonical)
	}
	if poolBytes, perr := nodeA.repo.SumGroupPoolBytes(ctx, groupID); perr != nil || poolBytes != 0 {
		t.Fatalf("pool bytes = %d err=%v, want 0", poolBytes, perr)
	}
	refs, err := nodeA.library.Store().ListRefs(ctx, contentID)
	if err != nil {
		t.Fatalf("list refs: %v", err)
	}
	foundLeaseRef := false
	for _, ref := range refs {
		if ref == "lease/"+lease.LeaseID {
			foundLeaseRef = true
		}
	}
	if !foundLeaseRef {
		t.Fatalf("library refs %v do not include lease/%s", refs, lease.LeaseID)
	}

	// A's library-backed seeder must hash its canonical file and advertise completion
	// before B can download from it (metadata came from B's temporary mount swarm).
	waitUntil(t, 30*time.Second, "A library-backed seeder complete", func() bool {
		st, serr := nodeA.swarm.SwarmHealth(ctx, groupID, manifest.InfoHashV2)
		return serr == nil && st.Complete && st.IsSeeding
	})
	// Drop B's temporary mount swarm and delete its bytes: B must now fetch from A.
	if err := nodeB.swarm.DropSwarm(ctx, groupID, manifest.InfoHashV2, true); err != nil {
		t.Fatalf("B DropSwarm publisher mount: %v", err)
	}
	if err := os.RemoveAll(srcDir); err != nil {
		t.Fatalf("remove publisher source dir: %v", err)
	}

	// B downloads the content from A and verifies the bytes.
	destB := filepath.Join(t.TempDir(), "node-b-download")
	if err := nodeB.swarm.AddGroupPeer(ctx, groupID, manifest.InfoHashV2, data.PeerEndpoint{
		Libp2pPeerID: nodeA.host.PeerID().String(),
		DirectAddrs:  nodeA.auth.DirectAddrs(),
		IsSeeder:     true,
	}); err != nil {
		t.Fatalf("AddGroupPeer: %v", err)
	}
	handleB, err := nodeB.swarm.EnsureSwarm(ctx, groupID, manifest, destB)
	if err != nil {
		t.Fatalf("B EnsureSwarm: %v", err)
	}
	if err := handleB.WaitComplete(ctx); err != nil {
		t.Fatalf("B WaitComplete: %v", err)
	}
	downloadPath := filepath.Join(destB, manifest.GetFiles()[0].GetRelativePath())
	if got := sha256File(t, downloadPath); got != hash {
		t.Fatal("B downloaded bytes do not match the source payload")
	}
	if countRegularFilesUnder(t, nodeB.library.Root()) != 0 {
		t.Fatal("B library must stay empty (consumer, not copier)")
	}
	// B's catalog knows the manifest.
	stored, err := nodeB.repo.GetManifestByInfoHash(ctx, groupID, manifest.InfoHashV2)
	if err != nil || stored == nil || len(stored.GetFiles()) != 1 {
		t.Fatalf("B catalog manifest = %+v err=%v", stored, err)
	}

	// A still holds exactly one physical copy and seeds it in place.
	if countRegularFilesUnder(t, nodeA.library.Root()) != 1 {
		t.Fatalf("A library file count after transfer = %d, want 1", countRegularFilesUnder(t, nodeA.library.Root()))
	}
	statBefore, err := os.Stat(canonical)
	if err != nil {
		t.Fatalf("stat canonical: %v", err)
	}
	if !filesShareInode(t, canonical, lease.LocalDiskPath) {
		t.Fatal("lease must point at the canonical inode")
	}
	if poolFiles := countRegularFilesUnder(t, nodeA.paths.GroupPoolDir); poolFiles != 0 {
		t.Fatalf("A pool dir holds %d files, want 0 (reference lease must not copy)", poolFiles)
	}

	// Continued seeding: drop B's copy and swarm, download again from A.
	if err := nodeB.swarm.DropSwarm(ctx, groupID, manifest.InfoHashV2, true); err != nil {
		t.Fatalf("DropSwarm B: %v", err)
	}
	if err := os.RemoveAll(destB); err != nil {
		t.Fatalf("remove B download: %v", err)
	}
	// Re-inject A's endpoint: dropping B's swarm also dropped the injected peer route,
	// so a new torrent needs the group seed endpoint again.
	if err := nodeB.swarm.AddGroupPeer(ctx, groupID, manifest.InfoHashV2, data.PeerEndpoint{
		Libp2pPeerID: nodeA.host.PeerID().String(),
		DirectAddrs:  nodeA.auth.DirectAddrs(),
		IsSeeder:     true,
	}); err != nil {
		t.Fatalf("B AddGroupPeer(A) second download: %v", err)
	}
	destB2 := filepath.Join(t.TempDir(), "node-b-download-2")
	handleB2, err := nodeB.swarm.EnsureSwarm(ctx, groupID, manifest, destB2)
	if err != nil {
		t.Fatalf("B second EnsureSwarm: %v", err)
	}
	if err := handleB2.WaitComplete(ctx); err != nil {
		t.Fatalf("B second WaitComplete: %v", err)
	}
	downloadPath2 := filepath.Join(destB2, manifest.GetFiles()[0].GetRelativePath())
	if got := sha256File(t, downloadPath2); got != hash {
		t.Fatal("B second download does not match the source payload")
	}
	statAfter, err := os.Stat(canonical)
	if err != nil {
		t.Fatalf("stat canonical after second download: %v", err)
	}
	if statAfter.Size() != statBefore.Size() || !statAfter.ModTime().Equal(statBefore.ModTime()) {
		t.Fatal("A's canonical library file was rewritten while seeding")
	}

	// Promotion is idempotent: re-ingesting the same bytes dedupes to one item/file.
	stage2, err := nodeA.library.StageReserve(ctx, library.StageHint{TransferID: "fillpromo-m191-test-2", Name: "track01.flac"})
	if err != nil {
		t.Fatalf("second StageReserve: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stage2.Dir, "track01.flac"), payload, 0o640); err != nil {
		t.Fatalf("write second staged payload: %v", err)
	}
	report2, err := nodeA.library.IngestStaged(ctx, library.IngestRequest{
		TransferID: stage2.TransferID,
		Origin:     library.OriginDebrid,
		OriginRef:  "m191-info-hash",
		Entries: []library.IngestEntry{{
			RelPath:    "track01.flac",
			Meta:       library.TrackMeta{Artist: "M191 Artist", Album: "M191 Album", Title: "Track One", MIME: "audio/flac"},
			PinKind:    library.PinAutoCache,
			ScopeType:  "debrid",
			ScopeID:    "m191-info-hash",
			PiecesRoot: append([]byte(nil), piecesRoot...),
		}},
	})
	if err != nil {
		t.Fatalf("second IngestStaged: %v", err)
	}
	if len(report2.Results) != 1 || report2.Results[0].Status != "duplicate" {
		t.Fatalf("second ingest status = %+v, want duplicate", report2.Results)
	}
	if countRegularFilesUnder(t, nodeA.library.Root()) != 1 {
		t.Fatal("duplicate promotion created a second physical library file")
	}
}
