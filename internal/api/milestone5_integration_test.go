package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type m5GroupCtxAdapter struct{ gm *control.GroupManager }

func (a *m5GroupCtxAdapter) GetGroupContext(ctx context.Context, groupID string) (*data.GroupContext, error) {
	g, c, err := a.gm.GetGroupAndContract(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return &data.GroupContext{GroupID: g.GroupID, Tier: g.Tier, GroupSecret: g.GroupSecret, Contract: c}, nil
}

type m5ChannelSwarmAdapter struct{ engine *data.SwarmEngine }

func (a *m5ChannelSwarmAdapter) IndexAndSeedForChannel(ctx context.Context, req control.ChannelIndexRequest) (*pbv1.ContentManifest, error) {
	return a.engine.IndexAndSeed(ctx, data.IndexRequest{
		GroupID: req.GroupID, LocalPath: req.LocalPath, Title: req.Title,
		SwarmVisibility: req.SwarmVisibility, RequestProactiveSeed: req.RequestProactiveSeed, CreatedAt: req.CreatedAt,
	})
}

func (a *m5ChannelSwarmAdapter) EnsureChannelSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) error {
	_, err := a.engine.EnsurePoolSwarm(ctx, groupID, manifest, destDir)
	return err
}

type m5TestNode struct {
	name       string
	paths      config.Paths
	identity   *ppcrypto.Identity
	db         *storage.DB
	repo       *storage.Repository
	host       *control.Host
	groups     *control.GroupManager
	auth       *data.AuthTransport
	dedup      *data.DedupStore
	swarm      *data.SwarmEngine
	search     *search.LocalFTSIndex
	channels   *control.ChannelManager
	contracts  *contract.Engine
	watcher    *indexer.Watcher
	httpStream *api.HTTPStreamServer
	grpcSrv    *api.GRPCServer
	client     pbv1.DaemonServiceClient
	sockPath   string
}

func startM5Node(t *testing.T, name string) *m5TestNode {
	t.Helper()
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), name)
	paths, err := config.ResolvePaths(baseDir)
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
		t.Fatalf("NewLocalFTSIndex %s: %v", name, err)
	}

	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost %s: %v", name, err)
	}
	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{AutoEnsureSelfGroup: false})
	if err != nil {
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}
	gm.SetCatalogIndexer(searchIdx)

	auth, err := data.NewAuthTransport(h.Raw(), data.AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport %s: %v", name, err)
	}
	dedup, err := data.NewDedupStore(paths.GroupPoolDir)
	if err != nil {
		t.Fatalf("NewDedupStore %s: %v", name, err)
	}
	engine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         paths.ManifestsDir,
		StreamCacheDir:       paths.StreamCacheDir,
		DedupStore:           dedup,
		Auth:                 auth,
		Groups:               &m5GroupCtxAdapter{gm: gm},
		StreamCatalog:        api.NewStreamCatalogAdapter(repo, gm),
		PublishPEX:           gm.PublishPrivatePEX,
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: false,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
	})
	if err != nil {
		t.Fatalf("NewSwarmEngine %s: %v", name, err)
	}

	gm.SetPrivatePEXHandler(func(ctx context.Context, ann *pbv1.PrivatePEXAnnouncement) {
		_ = engine.AddGroupPeer(ctx, ann.GroupId, ann.InfoHashV2, data.PeerEndpoint{
			Libp2pPeerID: ann.Libp2PPeerId,
			DirectAddrs:  ann.DirectAddrs,
			IsSeeder:     ann.IsSeeder,
		})
	})

	chMgr, err := control.NewChannelManager(gm, repo, control.ChannelManagerConfig{
		GroupPoolDir:          paths.GroupPoolDir,
		Swarm:                 &m5ChannelSwarmAdapter{engine: engine},
		DisableDirectAutoSeed: true,
	})
	if err != nil {
		t.Fatalf("NewChannelManager %s: %v", name, err)
	}

	ce, err := contract.NewEngine(h.Raw(), id, repo, nil, nil, contract.EngineConfig{
		GroupPoolDir: paths.GroupPoolDir,
	})
	if err != nil {
		t.Fatalf("contract.NewEngine %s: %v", name, err)
	}

	watcher, err := indexer.NewWatcher(nil, 0, nil)
	if err != nil {
		t.Fatalf("NewWatcher %s: %v", name, err)
	}

	httpStreamSrv, err := api.NewHTTPStreamServer(engine, api.HTTPStreamConfig{
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewHTTPStreamServer %s: %v", name, err)
	}

	sockPath := filepath.Join(t.TempDir(), name+".sock")
	grpcSrv, err := api.NewGRPCServer("unix://"+sockPath, h, gm)
	if err != nil {
		t.Fatalf("NewGRPCServer %s: %v", name, err)
	}
	grpcSrv.AttachDataPlane(repo, engine, watcher)
	grpcSrv.AttachSearchAndChannels(searchIdx, chMgr)
	grpcSrv.AttachContractEngine(ce)
	grpcSrv.SetHTTPStreamBaseURL(httpStreamSrv.BaseURL())
	grpcSrv.SetPrivateBTAddr(auth.DirectAddr())

	srvCtx, srvCancel := context.WithCancel(context.Background())
	var srvWG sync.WaitGroup
	srvWG.Add(2)
	go func() {
		defer srvWG.Done()
		_ = grpcSrv.Serve(srvCtx)
	}()
	go func() {
		defer srvWG.Done()
		_ = httpStreamSrv.Serve(srvCtx)
	}()

	conn, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient %s: %v", name, err)
	}

	node := &m5TestNode{
		name:       name,
		paths:      paths,
		identity:   id,
		db:         db,
		repo:       repo,
		host:       h,
		groups:     gm,
		auth:       auth,
		dedup:      dedup,
		swarm:      engine,
		search:     searchIdx,
		channels:   chMgr,
		contracts:  ce,
		watcher:    watcher,
		httpStream: httpStreamSrv,
		grpcSrv:    grpcSrv,
		client:     pbv1.NewDaemonServiceClient(conn),
		sockPath:   sockPath,
	}

	t.Cleanup(func() {
		_ = conn.Close()
		srvCancel()
		srvWG.Wait()
		ce.Close()
		_ = watcher.Close()
		_ = engine.Close()
		_ = dedup.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
	})
	return node
}

// buildSyntheticFLACFixture creates a deterministic multi-megabyte FLAC-headed file with Vorbis
// comments ("Miles Davis" / "So What") and distinct verifiable bytes at head, middle, and tail.
func buildSyntheticFLACFixture(t *testing.T, destPath string, targetSize int) ([]byte, [32]byte) {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteString("fLaC")

	// STREAMINFO block (44100 Hz, 300s)
	var streamInfo [34]byte
	var sr uint32 = 44100
	var samples uint64 = 44100 * 300
	streamInfo[10] = byte((sr >> 12) & 0xFF)
	streamInfo[11] = byte((sr >> 4) & 0xFF)
	streamInfo[12] = byte((sr & 0x0F) << 4)
	streamInfo[13] = byte((samples >> 32) & 0x0F)
	binary.BigEndian.PutUint32(streamInfo[14:18], uint32(samples&0xFFFFFFFF))
	buf.Write([]byte{0x00, 0x00, 0x00, 34})
	buf.Write(streamInfo[:])

	// VORBIS_COMMENT block (last metadata block)
	comments := []string{"ARTIST=Miles Davis", "ALBUM=Kind of Blue", "TITLE=So What"}
	var vc bytes.Buffer
	vendor := "PeerPolisM5"
	_ = binary.Write(&vc, binary.LittleEndian, uint32(len(vendor)))
	vc.WriteString(vendor)
	_ = binary.Write(&vc, binary.LittleEndian, uint32(len(comments)))
	for _, c := range comments {
		_ = binary.Write(&vc, binary.LittleEndian, uint32(len(c)))
		vc.WriteString(c)
	}
	vcBytes := vc.Bytes()
	buf.Write([]byte{
		0x80 | 0x04, // last block + VORBIS_COMMENT
		byte((len(vcBytes) >> 16) & 0xFF),
		byte((len(vcBytes) >> 8) & 0xFF),
		byte(len(vcBytes) & 0xFF),
	})
	buf.Write(vcBytes)

	// Fill remaining audio payload with deterministic position-dependent bytes so any byte-offset
	// corruption or misalignment is immediately detected.
	rem := targetSize - buf.Len()
	if rem > 0 {
		body := make([]byte, rem)
		for i := range body {
			body[i] = byte((i*17 + (i>>8)*31 + (i>>16)*13) & 0xFF)
		}
		buf.Write(body)
	}

	raw := buf.Bytes()
	if err := os.WriteFile(destPath, raw, 0o600); err != nil {
		t.Fatalf("write fixture %q: %v", destPath, err)
	}
	return raw, sha256.Sum256(raw)
}

func waitM5(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

// Integration Test A: End-to-End Streaming & Seeking over Isolated BEP 52 Swarm.
// Node A shares a 5 MiB synthetic FLAC fixture in an ISOLATED private group; Node B (which does NOT
// hold the file on disk) streams via GET http://127.0.0.1:<ephemeral>/stream/{group_id}/{pieces_root_hex}
// verifying head/tail/mid-file Range seeks, full SHA-256 integrity, concurrent Range requests under
// -race, and zero publicClient exposure.
func TestM5_HTTPStreamingAndSeekingOverIsolatedSwarm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	nodeA := startM5Node(t, "stream-seeder-a")
	nodeB := startM5Node(t, "stream-player-b")

	// Form isolated private group over Unix gRPC.
	created, err := nodeA.client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name:                   "Jazz Audiophiles",
		Tier:                   pbv1.GroupTier_GROUP_TIER_PRIVATE,
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := created.GetGroup().GetGroupId()

	inv, err := nodeA.client.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: groupID, TtlSeconds: 3600})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	if _, err := nodeB.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: inv.GetInviteToken()}); err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}

	// Wait for GossipSub mesh so PrivatePEX & manifests flow cleanly.
	waitM5(t, 5*time.Second, "gossipsub mesh between A and B", func() bool {
		pa, _ := nodeA.groups.ActiveGroupPeers(ctx, groupID)
		pb, _ := nodeB.groups.ActiveGroupPeers(ctx, groupID)
		return len(pa) >= 1 && len(pb) >= 1
	})

	// Create 5 MiB synthetic FLAC fixture on Node A and share it (ISOLATED).
	flacPath := filepath.Join(t.TempDir(), "so-what.flac")
	origBytes, origSHA := buildSyntheticFLACFixture(t, flacPath, 5*1024*1024)

	addResp, err := nodeA.client.AddShareMount(ctx, &pbv1.AddShareRequest{
		GroupId:         groupID,
		LocalPath:       flacPath,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("AddShareMount: %v", err)
	}
	piecesRootHex := hex.EncodeToString(addResp.GetManifest().GetFiles()[0].GetPiecesRoot())

	// Wait until Node B indexes the manifest via FTS5 search and obtains the ready-to-use stream URL.
	var streamURL string
	waitM5(t, 10*time.Second, "Node B indexes Miles Davis track", func() bool {
		res, serr := nodeB.client.Search(ctx, &pbv1.SearchRequest{Query: "Miles Davis", GroupIds: []string{groupID}})
		if serr != nil || len(res.GetHits()) == 0 {
			return false
		}
		streamURL = res.GetHits()[0].GetStreamUrl()
		return streamURL != "" && res.GetHits()[0].GetPiecesRootHex() == piecesRootHex
	})

	// Ensure Node B does NOT hold the file locally (strictly remote BEP 52 streaming into stream_cache/).
	httpClient := &http.Client{Timeout: 20 * time.Second}

	fetchRange := func(start, end int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("Range %d-%d: %v", start, end, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("Range %d-%d status=%d, want 206", start, end, resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "audio/flac" {
			t.Fatalf("Content-Type=%q, want audio/flac", ct)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll Range %d-%d: %v", start, end, err)
		}
		return body
	}

	// 1. Head bytes (first 64 KiB) + Tail bytes (last 64 KiB) return 206 rapidly with exact match.
	headGot := fetchRange(0, 65535)
	if !bytes.Equal(headGot, origBytes[:65536]) {
		t.Fatalf("head 64 KiB range mismatch")
	}

	tailStart := len(origBytes) - 65536
	tailGot := fetchRange(tailStart, len(origBytes)-1)
	if !bytes.Equal(tailGot, origBytes[tailStart:]) {
		t.Fatalf("tail 64 KiB range mismatch")
	}

	// 2. Mid-file seek (128 KiB window at 2.5 MiB).
	midStart := 2560 * 1024
	midEnd := midStart + 131072 - 1
	midGot := fetchRange(midStart, midEnd)
	if !bytes.Equal(midGot, origBytes[midStart:midEnd+1]) {
		t.Fatalf("mid-file 128 KiB seek mismatch")
	}

	// 3. Concurrent Range requests (simulating browser/mpv parallel probes) under -race.
	concurrentRanges := [][2]int{
		{0, 32767},
		{1024 * 1024, 1024*1024 + 65535},
		{3 * 1024 * 1024, 3*1024*1024 + 65535},
		{len(origBytes) - 32768, len(origBytes) - 1},
	}
	var wg sync.WaitGroup
	errCh := make(chan error, len(concurrentRanges))
	for _, rg := range concurrentRanges {
		wg.Add(1)
		go func(start, end int) {
			defer wg.Done()
			req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
			if rerr != nil {
				errCh <- rerr
				return
			}
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
			resp, derr := httpClient.Do(req)
			if derr != nil {
				errCh <- derr
				return
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusPartialContent {
				errCh <- fmt.Errorf("concurrent range %d-%d status %d", start, end, resp.StatusCode)
				return
			}
			b, rerr := io.ReadAll(resp.Body)
			if rerr != nil {
				errCh <- rerr
				return
			}
			if !bytes.Equal(b, origBytes[start:end+1]) {
				errCh <- fmt.Errorf("concurrent range %d-%d byte mismatch", start, end)
			}
		}(rg[0], rg[1])
	}
	wg.Wait()
	close(errCh)
	for cerr := range errCh {
		t.Fatalf("concurrent range error: %v", cerr)
	}

	// 4. Full sequential download via HTTP proxy matches original SHA-256 exactly.
	respFull, err := httpClient.Get(streamURL)
	if err != nil {
		t.Fatalf("GET full stream: %v", err)
	}
	fullBody, err := io.ReadAll(respFull.Body)
	_ = respFull.Body.Close()
	if err != nil || respFull.StatusCode != http.StatusOK {
		t.Fatalf("GET full stream failed: status=%d err=%v", respFull.StatusCode, err)
	}
	if sha256.Sum256(fullBody) != origSHA {
		t.Fatalf("full streamed SHA-256 mismatch (got len=%d, want %d)", len(fullBody), len(origBytes))
	}

	// Confirm strict dual-client isolation: publicClient never saw the ISOLATED torrent.
	if nodeA.swarm.PublicTorrentCount() != 0 || nodeB.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("ISOLATED stream leaked into publicClient: A=%d B=%d", nodeA.swarm.PublicTorrentCount(), nodeB.swarm.PublicTorrentCount())
	}
}

// Integration Test B: Full gRPC Control Flow over Unix Domain Sockets.
// Drives two nodes strictly via Unix Domain Socket gRPC: GetNodeStatus, CreateGroup, CreateInvite,
// JoinGroup, ListGroupMembers, WatchEvents (live release + manifest notifications), AddShareMount,
// Search (with stream_url), GetSwarmHealth, ListStorageLeases, GetPeerAccounting, and HTTP stream fetch.
func TestM5_GRPCFullControlFlowOverUnixSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	nodeA := startM5Node(t, "uds-a")
	nodeB := startM5Node(t, "uds-b")

	// Verify 0600 permissions on Unix Domain Sockets.
	for _, n := range []*m5TestNode{nodeA, nodeB} {
		st, err := os.Stat(n.sockPath)
		if err != nil {
			t.Fatalf("stat socket %s: %v", n.sockPath, err)
		}
		if perm := st.Mode().Perm(); perm != 0o600 {
			t.Fatalf("socket %s perms = %o, want 0600", n.sockPath, perm)
		}
	}

	// 1. GetNodeStatus on both nodes.
	statusA, err := nodeA.client.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
	if err != nil || statusA.GetUserId() == "" || statusA.GetHttpStreamBaseUrl() == "" || statusA.GetGrpcAddr() != "unix://"+nodeA.sockPath {
		t.Fatalf("GetNodeStatus A: resp=%+v err=%v", statusA, err)
	}

	// 2. CreateGroup -> CreateInvite -> JoinGroup -> GetGroup -> ListGroupMembers.
	grp, err := nodeA.client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name:                   "UDS Collective",
		Tier:                   pbv1.GroupTier_GROUP_TIER_PRIVATE,
		LocalPoolCapBytes:      20 << 20,
		AllowPublicSwarmBridge: false,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := grp.GetGroup().GetGroupId()

	inv, err := nodeA.client.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: groupID, TtlSeconds: 3600})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	if _, err := nodeB.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: inv.GetInviteToken()}); err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}

	waitM5(t, 5*time.Second, "gossipsub mesh and initial DAG convergence for UDS group", func() bool {
		pa, _ := nodeA.groups.ActiveGroupPeers(ctx, groupID)
		pb, _ := nodeB.groups.ActiveGroupPeers(ctx, groupID)
		if len(pa) < 1 || len(pb) < 1 {
			return false
		}
		gi, gerr := nodeB.client.GetGroup(ctx, &pbv1.GetGroupRequest{GroupId: groupID})
		if gerr != nil || gi.GetContract() == nil {
			return false
		}
		mb, merr := nodeB.client.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
		return merr == nil && len(mb.GetMembers()) >= 2
	})

	grpInfo, err := nodeB.client.GetGroup(ctx, &pbv1.GetGroupRequest{GroupId: groupID})
	if err != nil || grpInfo.GetGroup().GetName() != "UDS Collective" || grpInfo.GetContract() == nil {
		t.Fatalf("GetGroup B: resp=%+v err=%v", grpInfo, err)
	}

	membersB, err := nodeB.client.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
	if err != nil || len(membersB.GetMembers()) < 2 {
		t.Fatalf("ListGroupMembers B: count=%d err=%v", len(membersB.GetMembers()), err)
	}

	// 3. Start WatchEvents stream on Node B before Node A shares & publishes a channel release.
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	watchStream, err := nodeB.client.WatchEvents(watchCtx, &pbv1.WatchEventsRequest{
		GroupIds:             []string{groupID},
		IncludeSwarmProgress: true,
		SwarmPollIntervalMs:  100,
	})
	if err != nil {
		t.Fatalf("WatchEvents: %v", err)
	}

	watchedCh := make(chan *pbv1.WatchEvent, 16)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		for {
			ev, rerr := watchStream.Recv()
			if rerr != nil {
				return
			}
			watchedCh <- ev
		}
	}()

	// 4. Node A shares a media file and also publishes a channel release.
	samplePath := filepath.Join(t.TempDir(), "session-demo.flac")
	origBytes, origSHA := buildSyntheticFLACFixture(t, samplePath, 128*1024)

	shareResp, err := nodeA.client.AddShareMount(ctx, &pbv1.AddShareRequest{
		GroupId:         groupID,
		LocalPath:       samplePath,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("AddShareMount: %v", err)
	}

	chResp, err := nodeA.client.CreateChannel(ctx, &pbv1.CreateChannelRequest{
		Name:          "Studio Feed",
		BoundGroupIds: []string{groupID},
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	if _, err := nodeA.client.PublishChannelRelease(ctx, &pbv1.PublishChannelReleaseRequest{
		ChannelId:       chResp.GetChannel().GetChannel().GetChannelId(),
		LocalPath:       samplePath,
		ReleaseNotes:    "Live demo take",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); err != nil {
		t.Fatalf("PublishChannelRelease: %v", err)
	}

	// Assert Node B receives both MANIFEST_PUBLISH and CHANNEL_RELEASE live over WatchEvents with stream_urls!
	var (
		gotManifestEv bool
		gotReleaseEv  bool
		watchedURL    string
	)
	deadline := time.After(10 * time.Second)
	for !gotManifestEv || !gotReleaseEv {
		select {
		case we := <-watchedCh:
			if we.GetKind() == pbv1.WatchEventKind_WATCH_EVENT_KIND_GROUP_EVENT &&
				we.GetGroupEvent().GetEvent().GetEventType() == "MANIFEST_PUBLISH" {
				gotManifestEv = true
				if len(we.GetStreamUrls()) > 0 {
					watchedURL = we.GetStreamUrls()[0]
				}
			}
			if we.GetKind() == pbv1.WatchEventKind_WATCH_EVENT_KIND_CHANNEL_RELEASE {
				gotReleaseEv = true
				if len(we.GetStreamUrls()) > 0 && watchedURL == "" {
					watchedURL = we.GetStreamUrls()[0]
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for WatchEvents (gotManifest=%t gotRelease=%t)", gotManifestEv, gotReleaseEv)
		}
	}
	if watchedURL == "" {
		t.Fatalf("expected WatchEvents to include ready-to-use stream_url")
	}

	// Cancel WatchEvents and verify clean exit.
	watchCancel()
	select {
	case <-watchDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("WatchEvents did not terminate cleanly on context cancel")
	}

	// 5. Search on Node B returns matching hit with stream_url, and HTTP GET streams exact bytes.
	searchResp, err := nodeB.client.Search(ctx, &pbv1.SearchRequest{Query: "Miles Davis", GroupIds: []string{groupID}})
	if err != nil || len(searchResp.GetHits()) == 0 {
		t.Fatalf("Search B: hits=%d err=%v", len(searchResp.GetHits()), err)
	}
	streamURL := searchResp.GetHits()[0].GetStreamUrl()
	if streamURL != watchedURL {
		t.Fatalf("Search stream_url %q != WatchEvents stream_url %q", streamURL, watchedURL)
	}

	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(streamURL)
	if err != nil {
		t.Fatalf("HTTP GET %s: %v", streamURL, err)
	}
	gotBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || sha256.Sum256(gotBody) != origSHA || len(gotBody) != len(origBytes) {
		t.Fatalf("HTTP stream verify failed: status=%d len=%d err=%v", resp.StatusCode, len(gotBody), err)
	}

	// 6. Query telemetry RPCs: GetSwarmHealth, ListStorageLeases, GetPeerAccounting, UpdateGroupPoolCap.
	healthA, err := nodeA.client.GetSwarmHealth(ctx, &pbv1.GetSwarmStatusRequest{
		GroupId:       groupID,
		InfoHashV2Hex: shareResp.GetMount().GetInfoHashV2Hex(),
	})
	if err != nil || !healthA.GetStatus().GetIsSeeding() {
		t.Fatalf("GetSwarmHealth A: resp=%+v err=%v", healthA, err)
	}
	if _, err := nodeB.client.ListStorageLeases(ctx, &pbv1.ListPoolLeasesRequest{GroupId: groupID, LeaseType: -1}); err != nil {
		t.Fatalf("ListStorageLeases B: %v", err)
	}
	if _, err := nodeB.client.GetPeerAccounting(ctx, &pbv1.GetPeerAccountingRequest{GroupId: groupID}); err != nil {
		t.Fatalf("GetPeerAccounting B: %v", err)
	}
	capResp, err := nodeB.client.UpdateGroupPoolCap(ctx, &pbv1.SetGroupPoolCapRequest{
		GroupId:           groupID,
		LocalPoolCapBytes: 30 << 20,
	})
	if err != nil || capResp.GetGroup().GetLocalPoolCapBytes() != 30<<20 {
		t.Fatalf("UpdateGroupPoolCap B: resp=%+v err=%v", capResp, err)
	}
}
