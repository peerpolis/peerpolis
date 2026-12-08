package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type m3TestNode struct {
	t        *testing.T
	paths    config.Paths
	identity *ppcrypto.Identity
	db       *storage.DB
	repo     *storage.Repository
	host     *control.Host
	groups   *control.GroupManager
	auth     *AuthTransport
	swarm    *SwarmEngine
	search   *search.LocalFTSIndex
	channels *control.ChannelManager
}

type m3ChannelSwarmAdapter struct {
	engine *SwarmEngine
}

func (a *m3ChannelSwarmAdapter) IndexAndSeedForChannel(ctx context.Context, req control.ChannelIndexRequest) (*pbv1.ContentManifest, error) {
	return a.engine.IndexAndSeed(ctx, IndexRequest{
		GroupID:              req.GroupID,
		LocalPath:            req.LocalPath,
		Title:                req.Title,
		SwarmVisibility:      req.SwarmVisibility,
		GenerateHybrid:       req.SwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: req.RequestProactiveSeed,
		CreatedAt:            req.CreatedAt,
	})
}

func (a *m3ChannelSwarmAdapter) EnsureChannelSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) error {
	_, err := a.engine.EnsureSwarm(ctx, groupID, manifest, destDir)
	return err
}

func startM3TestNode(t *testing.T, name string) *m3TestNode {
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

	searchIdx, err := search.NewLocalFTSIndex(repo)
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("NewLocalFTSIndex %s: %v", name, err)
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
		AutoEnsureSelfGroup: false,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}
	gm.SetCatalogIndexer(searchIdx)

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
		Identity:             id,
		ManifestsDir:         paths.ManifestsDir,
		Auth:                 auth,
		Groups:               &testGroupContextProvider{gm: gm},
		PublishPEX:           gm.PublishPrivatePEX,
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: false,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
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

	chMgr, err := control.NewChannelManager(gm, repo, control.ChannelManagerConfig{
		GroupPoolDir: paths.GroupPoolDir,
		Swarm:        &m3ChannelSwarmAdapter{engine: engine},
	})
	if err != nil {
		_ = engine.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewChannelManager %s: %v", name, err)
	}

	node := &m3TestNode{
		t:        t,
		paths:    paths,
		identity: id,
		db:       db,
		repo:     repo,
		host:     h,
		groups:   gm,
		auth:     auth,
		swarm:    engine,
		search:   searchIdx,
		channels: chMgr,
	}
	t.Cleanup(func() {
		_ = node.swarm.Close()
		_ = node.groups.Close()
		_ = node.host.Close()
		_ = node.db.Close(context.Background())
	})
	return node
}

func makeSyntheticFLACFile(t *testing.T, path string, comments map[string]string, payloadBytes int) []byte {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteString("fLaC")

	// STREAMINFO (44100 Hz, 120 seconds)
	var streamInfo [34]byte
	var sr uint32 = 44100
	var samples uint64 = 44100 * 120
	streamInfo[10] = byte((sr >> 12) & 0xFF)
	streamInfo[11] = byte((sr >> 4) & 0xFF)
	streamInfo[12] = byte((sr & 0x0F) << 4)
	streamInfo[13] = byte((samples >> 32) & 0x0F)
	binary.BigEndian.PutUint32(streamInfo[14:18], uint32(samples&0xFFFFFFFF))
	buf.Write([]byte{0x00, 0x00, 0x00, 34})
	buf.Write(streamInfo[:])

	// VORBIS_COMMENT
	var vc bytes.Buffer
	vendor := "PeerPolisM3Test"
	_ = binary.Write(&vc, binary.LittleEndian, uint32(len(vendor)))
	vc.WriteString(vendor)
	_ = binary.Write(&vc, binary.LittleEndian, uint32(len(comments)))
	for k, v := range comments {
		entry := k + "=" + v
		_ = binary.Write(&vc, binary.LittleEndian, uint32(len(entry)))
		vc.WriteString(entry)
	}
	vcBytes := vc.Bytes()
	buf.Write([]byte{0x84, byte(len(vcBytes) >> 16), byte(len(vcBytes) >> 8), byte(len(vcBytes))})
	buf.Write(vcBytes)

	// Deterministic pseudo-audio payload so BEP 52 Merkle hashing & byte-for-byte checks are meaningful.
	audio := make([]byte, payloadBytes)
	for i := range audio {
		audio[i] = byte((i*31 + 17) & 0xFF)
	}
	buf.Write(audio)

	full := buf.Bytes()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, full, 0o644); err != nil {
		t.Fatalf("write flac %s: %v", path, err)
	}
	return full
}

func makeSyntheticMP3File(t *testing.T, path, artist, album, title string) {
	t.Helper()
	var body bytes.Buffer
	writeFrame := func(id, val string) {
		payload := append([]byte{0x03}, []byte(val)...)
		body.WriteString(id)
		_ = binary.Write(&body, binary.BigEndian, uint32(len(payload)))
		body.Write([]byte{0x00, 0x00})
		body.Write(payload)
	}
	writeFrame("TPE1", artist)
	writeFrame("TALB", album)
	writeFrame("TIT2", title)
	writeFrame("TCON", "Bossa Nova")

	var out bytes.Buffer
	out.WriteString("ID3")
	out.Write([]byte{3, 0, 0})
	sz := uint32(body.Len())
	out.Write([]byte{
		byte((sz >> 21) & 0x7F),
		byte((sz >> 14) & 0x7F),
		byte((sz >> 7) & 0x7F),
		byte(sz & 0x7F),
	})
	out.Write(body.Bytes())
	out.Write([]byte{0xFF, 0xFB, 0x90, 0x00})
	out.Write(bytes.Repeat([]byte{0x5A}, 4096))

	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatalf("write mp3 %s: %v", path, err)
	}
}

func waitCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// Integration Test A (Cross-Group Pull Search):
// Node A shares tagged audio in Group 1 (jazz_club) and docs in Group 2 (work).
// Node B (member of both) searches across all groups and with group filter, confirming exact scoping.
// Node C (member of Group 1 only) sees Group 1 items and zero cross-leak from Group 2.
func TestMilestone3CrossGroupPullSearch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	nodeA := startM3TestNode(t, "node-a")
	nodeB := startM3TestNode(t, "node-b")
	nodeC := startM3TestNode(t, "node-c")

	jazzGrp, err := nodeA.groups.CreateGroup(ctx, "jazz_club", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup jazz_club: %v", err)
	}
	workGrp, err := nodeA.groups.CreateGroup(ctx, "work", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup work: %v", err)
	}

	jazzInv, _, err := nodeA.groups.CreateInvite(ctx, jazzGrp.GroupId, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite jazz: %v", err)
	}
	workInv, _, err := nodeA.groups.CreateInvite(ctx, workGrp.GroupId, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite work: %v", err)
	}

	// Node B joins BOTH groups; Node C joins jazz_club ONLY.
	if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(jazzInv)); err != nil {
		t.Fatalf("Node B join jazz_club: %v", err)
	}
	if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(workInv)); err != nil {
		t.Fatalf("Node B join work: %v", err)
	}
	if _, err := nodeC.groups.JoinGroupWithInvite(ctx, []byte(jazzInv)); err != nil {
		t.Fatalf("Node C join jazz_club: %v", err)
	}

	// Prepare local files on Node A.
	jazzDir := filepath.Join(t.TempDir(), "jazz")
	makeSyntheticFLACFile(t, filepath.Join(jazzDir, "01-So-What.flac"), map[string]string{
		"ARTIST":      "Miles Davis",
		"ALBUM":       "Kind of Blue",
		"TITLE":       "So What",
		"GENRE":       "Modal Jazz",
		"TRACKNUMBER": "1",
	}, 8192)
	makeSyntheticMP3File(t, filepath.Join(jazzDir, "02-Desafinado.mp3"), "João Gilberto", "Chega de Saudade", "Desafinado")

	workDir := filepath.Join(t.TempDir(), "work")
	if err := os.MkdirAll(workDir, 0o750); err != nil {
		t.Fatalf("mkdir workDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "quarterly-budget-2026.txt"), []byte("confidential financial summary"), 0o644); err != nil {
		t.Fatalf("write work file: %v", err)
	}

	jazzManifest, err := nodeA.swarm.IndexAndSeed(ctx, IndexRequest{
		GroupID:         jazzGrp.GroupId,
		LocalPath:       jazzDir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("IndexAndSeed jazz: %v", err)
	}
	if _, err := nodeA.groups.PublishManifest(ctx, jazzGrp.GroupId, jazzManifest); err != nil {
		t.Fatalf("PublishManifest jazz: %v", err)
	}

	workManifest, err := nodeA.swarm.IndexAndSeed(ctx, IndexRequest{
		GroupID:         workGrp.GroupId,
		LocalPath:       workDir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("IndexAndSeed work: %v", err)
	}
	if _, err := nodeA.groups.PublishManifest(ctx, workGrp.GroupId, workManifest); err != nil {
		t.Fatalf("PublishManifest work: %v", err)
	}

	// Sync DAGs explicitly to ensure deterministic convergence without GossipSub mesh timing flakiness.
	if err := nodeB.groups.SyncGroupWithPeer(ctx, jazzGrp.GroupId, nodeA.host.PeerID()); err != nil {
		t.Fatalf("Node B sync jazz: %v", err)
	}
	if err := nodeB.groups.SyncGroupWithPeer(ctx, workGrp.GroupId, nodeA.host.PeerID()); err != nil {
		t.Fatalf("Node B sync work: %v", err)
	}
	if err := nodeC.groups.SyncGroupWithPeer(ctx, jazzGrp.GroupId, nodeA.host.PeerID()); err != nil {
		t.Fatalf("Node C sync jazz: %v", err)
	}

	// Node B: search "Miles Davis" across all groups -> hits jazz_club with extracted FLAC tags.
	hitsMiles, err := nodeB.search.Query(ctx, search.SearchRequest{Query: `"Miles Davis"`})
	if err != nil {
		t.Fatalf("Node B search Miles Davis: %v", err)
	}
	if len(hitsMiles) != 1 || hitsMiles[0].GroupID != jazzGrp.GroupId || hitsMiles[0].Tags["artist"] != "Miles Davis" {
		t.Fatalf("Node B Miles Davis hits = %+v, want 1 hit in jazz_club", hitsMiles)
	}

	// Node B: diacritic-insensitive search "joao" -> hits João Gilberto MP3 in jazz_club.
	hitsJoao, err := nodeB.search.Query(ctx, search.SearchRequest{Query: "joao"})
	if err != nil {
		t.Fatalf("Node B search joao: %v", err)
	}
	if len(hitsJoao) != 1 || hitsJoao[0].FileName != "02-Desafinado.mp3" {
		t.Fatalf("Node B joao hits = %+v, want 02-Desafinado.mp3", hitsJoao)
	}

	// Node B: search "quarterly" across all groups -> hits work; filtered to jazz_club -> 0 hits.
	hitsWorkAll, err := nodeB.search.Query(ctx, search.SearchRequest{Query: "quarterly"})
	if err != nil {
		t.Fatalf("Node B search quarterly: %v", err)
	}
	if len(hitsWorkAll) != 1 || hitsWorkAll[0].GroupID != workGrp.GroupId {
		t.Fatalf("Node B quarterly all groups = %+v, want 1 hit in work", hitsWorkAll)
	}
	hitsWorkFiltered, err := nodeB.search.Query(ctx, search.SearchRequest{
		Query:    "quarterly",
		GroupIDs: []string{jazzGrp.GroupId},
	})
	if err != nil {
		t.Fatalf("Node B search quarterly in jazz_club: %v", err)
	}
	if len(hitsWorkFiltered) != 0 {
		t.Fatalf("expected 0 hits for quarterly scoped to jazz_club, got %d", len(hitsWorkFiltered))
	}

	// Node C (jazz_club only): sees Miles Davis, ZERO cross-leak from work group.
	hitsCMiles, err := nodeC.search.Query(ctx, search.SearchRequest{Query: `"Miles Davis"`})
	if err != nil || len(hitsCMiles) != 1 {
		t.Fatalf("Node C Miles Davis = %d (err=%v), want 1", len(hitsCMiles), err)
	}
	hitsCWork, err := nodeC.search.Query(ctx, search.SearchRequest{Query: "quarterly"})
	if err != nil || len(hitsCWork) != 0 {
		t.Fatalf("Node C leaked work group file: hits=%d err=%v", len(hitsCWork), err)
	}

	// Revocation lifecycle: Node A revokes workManifest -> disappears from Node B's FTS5 index.
	if _, err := nodeA.groups.RevokeManifest(ctx, workGrp.GroupId, workManifest.ManifestId); err != nil {
		t.Fatalf("Node A RevokeManifest: %v", err)
	}
	if err := nodeB.groups.SyncGroupWithPeer(ctx, workGrp.GroupId, nodeA.host.PeerID()); err != nil {
		t.Fatalf("Node B sync work after revoke: %v", err)
	}
	hitsAfterRevoke, err := nodeB.search.Query(ctx, search.SearchRequest{Query: "quarterly"})
	if err != nil || len(hitsAfterRevoke) != 0 {
		t.Fatalf("expected 0 hits on Node B after MANIFEST_REVOKE, got %d (err=%v)", len(hitsAfterRevoke), err)
	}
}

// Integration Test B (Multi-Author Push Channel + Auto-Seed + Unauthorized Publish Rejection):
// Node A creates a Channel bound to Group 1 listing both Node A and Node B as maintainers.
// Node C subscribes with auto_seed=true.
// Node B (co-maintainer, not original creator) publishes a release which propagates to Nodes A & C,
// indexes into Node C's FTS5 catalog, and automatically downloads via SwarmEngine onto Node C.
// An unauthorized publish attempt by Node C is rejected locally and on Nodes A & B.
func TestMilestone3MultiAuthorChannelAutoSeed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	nodeA := startM3TestNode(t, "node-a")
	nodeB := startM3TestNode(t, "node-b")
	nodeC := startM3TestNode(t, "node-c")

	grp, err := nodeA.groups.CreateGroup(ctx, "Indie Band Circle", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	inv, _, err := nodeA.groups.CreateInvite(ctx, grp.GroupId, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}

	if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(inv)); err != nil {
		t.Fatalf("Node B join: %v", err)
	}
	if _, err := nodeC.groups.JoinGroupWithInvite(ctx, []byte(inv)); err != nil {
		t.Fatalf("Node C join: %v", err)
	}
	// Connect Node C directly to Node B as well so libp2p GossipSub/BT stream routes exist across all 3 peers.
	if _, err := nodeC.host.ConnectMultiaddr(ctx, nodeB.host.FullAddrs()[0]); err != nil {
		t.Fatalf("Node C connect to Node B: %v", err)
	}

	// Node A creates a channel listing BOTH Node A and Node B as maintainers (Node C is NOT a maintainer).
	ch, err := nodeA.channels.CreateChannelWithDescription(
		ctx,
		"Late Night Trio",
		"Multi-author album releases",
		[]string{grp.GroupId},
		[][]byte{nodeB.identity.UserPublicKey()},
	)
	if err != nil {
		t.Fatalf("Node A CreateChannel: %v", err)
	}

	// Propagate CHANNEL_UPSERT to Nodes B and C. Wait until Node C's storage reflects
	// the replicated channel record cleanly even if an automatic join-time sync was
	// in-flight when SyncGroupWithPeer ran.
	if err := nodeB.groups.SyncGroupWithPeer(ctx, grp.GroupId, nodeA.host.PeerID()); err != nil {
		t.Fatalf("Node B sync channel upsert: %v", err)
	}
	syncDeadline := time.Now().Add(15 * time.Second)
	for {
		_ = nodeC.groups.SyncGroupWithPeer(ctx, grp.GroupId, nodeA.host.PeerID())
		if _, gerr := nodeC.channels.GetChannel(ctx, ch.ChannelId); gerr == nil {
			break
		} else if time.Now().After(syncDeadline) {
			t.Fatalf("Node C channel %s not visible after sync: %v", ch.ChannelId, gerr)
		}
		time.Sleep(35 * time.Millisecond)
	}

	// Node C subscribes with auto_seed=true before Node B publishes.
	if err := nodeC.channels.SetSubscription(ctx, ch.ChannelId, true, true); err != nil {
		t.Fatalf("Node C SetSubscription: %v", err)
	}

	// Node B (co-maintainer, NOT original creator) publishes a 64 KiB tagged FLAC release.
	releaseFile := filepath.Join(t.TempDir(), "01-waltz-for-debby.flac")
	expectedBytes := makeSyntheticFLACFile(t, releaseFile, map[string]string{
		"ARTIST":      "Bill Evans Trio",
		"ALBUM":       "Waltz for Debby",
		"TITLE":       "My Foolish Heart",
		"GENRE":       "Jazz",
		"TRACKNUMBER": "1",
	}, 64*1024)
	expectedHash := sha256.Sum256(expectedBytes)

	rel, err := nodeB.channels.PublishRelease(
		ctx,
		ch.ChannelId,
		releaseFile,
		"Live at the Village Vanguard",
		true,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	)
	if err != nil {
		t.Fatalf("Node B co-maintainer PublishRelease failed: %v", err)
	}
	if rel.SequenceNumber != 1 {
		t.Fatalf("release sequence_number = %d, want 1", rel.SequenceNumber)
	}

	// Sync Node A and Node C with Node B so CHANNEL_RELEASE converges deterministically even if GossipSub mesh is warming up.
	if err := nodeA.groups.SyncGroupWithPeer(ctx, grp.GroupId, nodeB.host.PeerID()); err != nil {
		t.Fatalf("Node A sync release from Node B: %v", err)
	}
	if err := nodeC.groups.SyncGroupWithPeer(ctx, grp.GroupId, nodeB.host.PeerID()); err != nil {
		t.Fatalf("Node C sync release from Node B: %v", err)
	}

	// Ensure Node C has Node B's PrivatePEX peer endpoint (covers case where GossipSub PEX fired before mesh converged).
	if err := nodeC.swarm.AddGroupPeer(ctx, grp.GroupId, rel.Manifest.InfoHashV2, PeerEndpoint{
		Libp2pPeerID: nodeB.host.PeerID().String(),
		DirectAddrs:  nodeB.auth.DirectAddrs(),
		IsSeeder:     true,
	}); err != nil {
		t.Fatalf("AddGroupPeer Node B -> Node C: %v", err)
	}

	// 1. Verify Node C's FTS5 catalog indexed the channel release with extracted FLAC tags.
	hitsC, err := nodeC.search.Query(ctx, search.SearchRequest{Query: `"Bill Evans"`})
	if err != nil {
		t.Fatalf("Node C FTS5 search Bill Evans: %v", err)
	}
	if len(hitsC) != 1 || hitsC[0].GroupID != grp.GroupId || hitsC[0].Tags["album"] != "Waltz for Debby" {
		t.Fatalf("Node C search hits = %+v, want 1 hit for Waltz for Debby", hitsC)
	}

	// 2. Verify Node C automatically downloaded the full release via SwarmEngine into its deterministic channel pool directory.
	expectedDestDir := nodeC.channels.ChannelReleaseDir(grp.GroupId, ch.ChannelId, rel.Manifest.InfoHashV2)
	downloadedPath := filepath.Join(expectedDestDir, "01-waltz-for-debby.flac")

	waitCondition(t, 25*time.Second, "Node C channel auto-seed swarm completion", func() bool {
		st, herr := nodeC.swarm.SwarmHealth(ctx, grp.GroupId, rel.Manifest.InfoHashV2)
		if herr != nil || !st.Complete {
			return false
		}
		got, rerr := os.ReadFile(downloadedPath)
		if rerr != nil {
			return false
		}
		return sha256.Sum256(got) == expectedHash
	})

	// Confirm Node C recorded a storage_leases entry with lease_type = CHANNEL_AUTO_SEED (3).
	leases, err := nodeC.repo.ListStorageLeases(ctx, grp.GroupId, storage.LeaseTypeChannelAutoSeed)
	if err != nil {
		t.Fatalf("Node C ListStorageLeases: %v", err)
	}
	if len(leases) == 0 {
		t.Fatal("expected at least 1 CHANNEL_AUTO_SEED storage lease on Node C")
	}

	// Confirm Node A also received and persisted Node B's release.
	releasesA, err := nodeA.channels.ListChannelReleases(ctx, ch.ChannelId, 10)
	if err != nil || len(releasesA) != 1 || releasesA[0].Release.ReleaseId != rel.ReleaseId {
		t.Fatalf("Node A releases = %+v (err=%v), want 1 release matching Node B", releasesA, err)
	}

	// 3. Unauthorized Node C publish attempt must fail locally AND be rejected on wire ingestion by Nodes A & B.
	rogueFile := filepath.Join(t.TempDir(), "unauthorized.flac")
	makeSyntheticFLACFile(t, rogueFile, map[string]string{"ARTIST": "Imposter"}, 4096)

	if _, err := nodeC.channels.PublishRelease(
		ctx, ch.ChannelId, rogueFile, "forged local attempt", false,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	); err == nil {
		t.Fatal("expected unauthorized Node C PublishRelease to be rejected locally")
	}

	// Node C manually crafts and signs a forged CHANNEL_RELEASE GroupEvent and sends it to Nodes A and B.
	groupRecC, err := nodeC.repo.GetGroup(ctx, grp.GroupId)
	if err != nil {
		t.Fatalf("Node C GetGroup: %v", err)
	}
	forgedManifest := &pbv1.ContentManifest{
		InfoHashV2:      bytes.Repeat([]byte{0xEE}, 32),
		PieceLength:     16384,
		Title:           "Forged Album",
		TotalSizeBytes:  1024,
		Files:           []*pbv1.FileEntry{{RelativePath: "imposter.flac", SizeBytes: 1024, PiecesRoot: bytes.Repeat([]byte{0xED}, 32)}},
		CreatedAt:       time.Now().UTC().Unix(),
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	if err := nodeC.identity.SignContentManifest(forgedManifest); err != nil {
		t.Fatalf("SignContentManifest forged: %v", err)
	}
	forgedRel := &pbv1.ChannelReleaseEvent{
		ChannelId:      ch.ChannelId,
		SequenceNumber: 2,
		Manifest:       forgedManifest,
		ReleaseNotes:   "forged wire release",
		PublishedAt:    time.Now().UTC().Unix(),
	}
	if err := nodeC.identity.SignChannelRelease(forgedRel); err != nil {
		t.Fatalf("SignChannelRelease forged: %v", err)
	}
	forgedPayload, err := ppcrypto.MarshalDeterministic(forgedRel)
	if err != nil {
		t.Fatalf("marshal forged release: %v", err)
	}
	forgedEv := &pbv1.GroupEvent{
		GroupId:   grp.GroupId,
		KeyEpoch:  groupRecC.KeyEpoch,
		Timestamp: time.Now().UTC().Unix(),
		EventType: "CHANNEL_RELEASE",
		Payload:   forgedPayload,
	}
	if err := nodeC.identity.SignGroupEvent(forgedEv); err != nil {
		t.Fatalf("SignGroupEvent forged: %v", err)
	}
	forgedEvBytes, _ := ppcrypto.MarshalDeterministic(forgedEv)
	forgedEnv, err := ppcrypto.SealGroupEnvelope(grp.GroupId, groupRecC.KeyEpoch, groupRecC.GroupSecret, forgedEvBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope forged: %v", err)
	}

	if _, err := nodeA.groups.IngestEnvelope(ctx, grp.GroupId, forgedEnv, nodeC.host.PeerID()); err == nil {
		t.Fatal("expected Node A to reject forged CHANNEL_RELEASE from unauthorized Node C")
	}
	if _, err := nodeB.groups.IngestEnvelope(ctx, grp.GroupId, forgedEnv, nodeC.host.PeerID()); err == nil {
		t.Fatal("expected Node B to reject forged CHANNEL_RELEASE from unauthorized Node C")
	}

	// Confirm forged release did not touch SQLite releases, FTS5 catalog, or SwarmEngine on Nodes A & B.
	for _, pair := range []struct {
		name string
		n    *m3TestNode
	}{{"Node A", nodeA}, {"Node B", nodeB}} {
		rels, rerr := pair.n.channels.ListChannelReleases(ctx, ch.ChannelId, 10)
		if rerr != nil || len(rels) != 1 {
			t.Fatalf("%s persisted unauthorized release: count=%d err=%v", pair.name, len(rels), rerr)
		}
		impHits, serr := pair.n.search.Query(ctx, search.SearchRequest{Query: "imposter"})
		if serr != nil || len(impHits) != 0 {
			t.Fatalf("%s indexed unauthorized release into FTS5: hits=%d err=%v", pair.name, len(impHits), serr)
		}
		if _, herr := pair.n.swarm.SwarmHealth(ctx, grp.GroupId, forgedManifest.InfoHashV2); herr == nil {
			t.Fatalf("%s unexpectedly started swarm for forged release %s", pair.name, hex.EncodeToString(forgedManifest.InfoHashV2))
		}
	}
}
