package api

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func startTestDaemon(t *testing.T, deviceName string, grpcListenAddr string) (pbv1.DaemonServiceClient, func()) {
	t.Helper()
	ctx := context.Background()
	id, err := ppcrypto.GenerateIdentity(deviceName, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	repo := storage.NewRepository(db)

	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/quic-v1", "/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("NewHost: %v", err)
	}

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{
		AutoEnsureSelfGroup: true,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager: %v", err)
	}

	srv, err := NewGRPCServer(grpcListenAddr, h, gm)
	if err != nil {
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGRPCServer: %v", err)
	}

	srvCtx, srvCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(srvCtx)
	}()

	target := "passthrough:///" + srv.Addr()
	if len(grpcListenAddr) >= 7 && grpcListenAddr[:7] == "unix://" {
		target = grpcListenAddr
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srvCancel()
		<-serveDone
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("grpc.NewClient: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		srvCancel()
		<-serveDone
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
	}
	return pbv1.NewDaemonServiceClient(conn), cleanup
}

func TestGRPCServerMilestone1EndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Node A listens on ephemeral TCP loopback; Node B listens on Unix Domain Socket.
	clientA, cleanupA := startTestDaemon(t, "daemon-a", "127.0.0.1:0")
	defer cleanupA()

	sockPath := filepath.Join(t.TempDir(), "peerpolis.sock")
	clientB, cleanupB := startTestDaemon(t, "daemon-b", "unix://"+sockPath)
	defer cleanupB()

	pingA, err := clientA.Ping(ctx, &pbv1.PingRequest{})
	if err != nil || pingA.GetVersion() == "" {
		t.Fatalf("Ping A: resp=%v err=%v", pingA, err)
	}
	idA, err := clientA.GetIdentity(ctx, &pbv1.GetIdentityRequest{})
	if err != nil || idA.GetUserId() == "" || len(idA.GetListenAddrs()) == 0 {
		t.Fatalf("GetIdentity A: resp=%v err=%v", idA, err)
	}

	created, err := clientA.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "Studio Team",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := created.GetGroup().GetGroupId()

	invResp, err := clientA.CreateInvite(ctx, &pbv1.CreateInviteRequest{
		GroupId:    groupID,
		TtlSeconds: 3600,
	})
	if err != nil || invResp.GetInviteToken() == "" {
		t.Fatalf("CreateInvite: resp=%v err=%v", invResp, err)
	}

	joined, err := clientB.JoinGroup(ctx, &pbv1.JoinGroupRequest{
		InviteToken: invResp.GetInviteToken(),
	})
	if err != nil || joined.GetGroup().GetGroupId() != groupID {
		t.Fatalf("JoinGroup: resp=%v err=%v", joined, err)
	}

	pubResp, err := clientA.PublishGroupEvent(ctx, &pbv1.PublishGroupEventRequest{
		GroupId:   groupID,
		EventType: "RELEASE_NOTE",
		Payload:   []byte("v1-session"),
	})
	if err != nil || pubResp.GetEvent().GetEventId() == "" {
		t.Fatalf("PublishGroupEvent: resp=%v err=%v", pubResp, err)
	}

	groupsB, err := clientB.ListGroups(ctx, &pbv1.ListGroupsRequest{})
	if err != nil {
		t.Fatalf("ListGroups B: %v", err)
	}
	foundGroup := false
	for _, g := range groupsB.GetGroups() {
		if g.GetGroupId() == groupID {
			foundGroup = true
		}
	}
	if !foundGroup {
		t.Fatalf("expected group %s in Node B ListGroups, got %v", groupID, groupsB.GetGroups())
	}

	eventsA, err := clientA.ListGroupEvents(ctx, &pbv1.ListGroupEventsRequest{
		GroupId:   groupID,
		HeadsOnly: true,
	})
	if err != nil || len(eventsA.GetEvents()) == 0 {
		t.Fatalf("ListGroupEvents A heads_only: resp=%v err=%v", eventsA, err)
	}
}

type testGroupCtxAdapter struct {
	gm *control.GroupManager
}

func (a *testGroupCtxAdapter) GetGroupContext(ctx context.Context, groupID string) (*data.GroupContext, error) {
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

type testChannelSwarmBridge struct {
	engine *data.SwarmEngine
}

func (b *testChannelSwarmBridge) IndexAndSeedForChannel(ctx context.Context, req control.ChannelIndexRequest) (*pbv1.ContentManifest, error) {
	return b.engine.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:              req.GroupID,
		LocalPath:            req.LocalPath,
		Title:                req.Title,
		SwarmVisibility:      req.SwarmVisibility,
		RequestProactiveSeed: req.RequestProactiveSeed,
		CreatedAt:            req.CreatedAt,
	})
}

func (b *testChannelSwarmBridge) EnsureChannelSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) error {
	_, err := b.engine.EnsureSwarm(ctx, groupID, manifest, destDir)
	return err
}

func TestGRPCServerMilestone3SearchAndChannels(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	id, err := ppcrypto.GenerateIdentity("m3-grpc-node", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(baseDir, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := storage.NewRepository(db)

	searchIdx, err := search.NewLocalFTSIndex(repo)
	if err != nil {
		t.Fatalf("NewLocalFTSIndex: %v", err)
	}

	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{AutoEnsureSelfGroup: false})
	if err != nil {
		t.Fatalf("NewGroupManager: %v", err)
	}
	defer func() { _ = gm.Close() }()
	gm.SetCatalogIndexer(searchIdx)

	auth, err := data.NewAuthTransport(h.Raw(), data.AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	engine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(baseDir, "manifests"),
		Auth:                 auth,
		Groups:               &testGroupCtxAdapter{gm: gm},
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
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	defer func() { _ = engine.Close() }()

	chMgr, err := control.NewChannelManager(gm, repo, control.ChannelManagerConfig{
		GroupPoolDir: filepath.Join(baseDir, "group_pool"),
		Swarm:        &testChannelSwarmBridge{engine: engine},
	})
	if err != nil {
		t.Fatalf("NewChannelManager: %v", err)
	}

	srv, err := NewGRPCServer("127.0.0.1:0", h, gm)
	if err != nil {
		t.Fatalf("NewGRPCServer: %v", err)
	}
	srv.AttachDataPlane(repo, engine, nil)
	srv.AttachSearchAndChannels(searchIdx, chMgr)

	srvCtx, srvCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(srvCtx)
	}()
	defer func() {
		srvCancel()
		<-serveDone
	}()

	conn, err := grpc.NewClient("passthrough:///"+srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := pbv1.NewDaemonServiceClient(conn)

	grpResp, err := client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "Music Guild",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := grpResp.GetGroup().GetGroupId()

	chResp, err := client.CreateChannel(ctx, &pbv1.CreateChannelRequest{
		Name:          "Guild Releases",
		Description:   "Weekly sessions",
		BoundGroupIds: []string{groupID},
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	channelID := chResp.GetChannel().GetChannel().GetChannelId()

	listCh, err := client.ListChannels(ctx, &pbv1.ListChannelsRequest{GroupId: groupID})
	if err != nil || len(listCh.GetChannels()) != 1 {
		t.Fatalf("ListChannels: count=%d err=%v", len(listCh.GetChannels()), err)
	}

	subResp, err := client.SetChannelSubscription(ctx, &pbv1.SetChannelSubscriptionRequest{
		ChannelId:  channelID,
		Subscribed: true,
		AutoSeed:   true,
	})
	if err != nil || !subResp.GetChannel().GetSubscribed() || !subResp.GetChannel().GetAutoSeed() {
		t.Fatalf("SetChannelSubscription: resp=%v err=%v", subResp, err)
	}

	samplePath := filepath.Join(t.TempDir(), "miles-davis-session.txt")
	if err := os.WriteFile(samplePath, []byte("Miles Davis rehearsal notes"), 0o644); err != nil {
		t.Fatalf("write sample file: %v", err)
	}

	pubResp, err := client.PublishChannelRelease(ctx, &pbv1.PublishChannelReleaseRequest{
		ChannelId:            channelID,
		LocalPath:            samplePath,
		ReleaseNotes:         "Session #1",
		RequestProactiveSeed: false,
		SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil || pubResp.GetRelease().GetSequenceNumber() != 1 {
		t.Fatalf("PublishChannelRelease: resp=%v err=%v", pubResp, err)
	}

	relList, err := client.ListChannelReleases(ctx, &pbv1.ListChannelReleasesRequest{
		ChannelId: channelID,
		Limit:     10,
	})
	if err != nil || len(relList.GetReleases()) != 1 {
		t.Fatalf("ListChannelReleases: count=%d err=%v", len(relList.GetReleases()), err)
	}

	searchResp, err := client.Search(ctx, &pbv1.SearchRequest{
		Query:    "miles",
		GroupIds: []string{groupID},
	})
	if err != nil || len(searchResp.GetHits()) != 1 || searchResp.GetHits()[0].GetFileName() != "miles-davis-session.txt" {
		t.Fatalf("Search: hits=%+v err=%v", searchResp.GetHits(), err)
	}

	// Milestone 4 gRPC controls: attach ContractEngine and verify SetGroupPoolCap, GetContractStatus, ListPoolLeases, TriggerPoolAudit.
	ce, err := contract.NewEngine(h.Raw(), id, repo, nil, nil, contract.EngineConfig{
		GroupPoolDir: filepath.Join(baseDir, "group_pool"),
	})
	if err != nil {
		t.Fatalf("contract.NewEngine: %v", err)
	}
	defer ce.Close()
	srv.AttachContractEngine(ce)

	capResp, err := client.SetGroupPoolCap(ctx, &pbv1.SetGroupPoolCapRequest{
		GroupId:           groupID,
		LocalPoolCapBytes: 50 << 20,
	})
	if err != nil || capResp.GetGroup().GetLocalPoolCapBytes() != 50<<20 {
		t.Fatalf("SetGroupPoolCap: resp=%v err=%v", capResp, err)
	}

	statusResp, err := client.GetContractStatus(ctx, &pbv1.GetContractStatusRequest{GroupId: groupID})
	if err != nil || statusResp.GetLocalPoolCapBytes() != 50<<20 || statusResp.GetContract() == nil {
		t.Fatalf("GetContractStatus: resp=%v err=%v", statusResp, err)
	}

	leasesResp, err := client.ListPoolLeases(ctx, &pbv1.ListPoolLeasesRequest{GroupId: groupID, LeaseType: -1})
	if err != nil || leasesResp.GetTotalPoolBytes() != 0 {
		t.Fatalf("ListPoolLeases: resp=%v err=%v", leasesResp, err)
	}

	auditResp, err := client.TriggerPoolAudit(ctx, &pbv1.TriggerPoolAuditRequest{GroupId: groupID})
	if err != nil || auditResp.GetGroupId() != groupID {
		t.Fatalf("TriggerPoolAudit: resp=%v err=%v", auditResp, err)
	}
}

func TestGRPCServerMilestone5UnixSocketAndControls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()
	sockPath := filepath.Join(baseDir, "runtime", "peerpolis.sock")

	// Pre-create a stale Unix socket file (bound and immediately closed without removal).
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		t.Fatalf("mkdir runtime dir: %v", err)
	}
	staleLn, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("create stale socket: %v", err)
	}
	if ul, ok := staleLn.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	_ = staleLn.Close()
	if _, err := os.Stat(sockPath); err != nil {
		t.Fatalf("expected stale socket file to exist before daemon start: %v", err)
	}

	id, err := ppcrypto.GenerateIdentity("m5-unit-node", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(baseDir, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := storage.NewRepository(db)

	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{AutoEnsureSelfGroup: true})
	if err != nil {
		t.Fatalf("NewGroupManager: %v", err)
	}
	defer func() { _ = gm.Close() }()

	auth, err := data.NewAuthTransport(h.Raw(), data.AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	engine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(baseDir, "manifests"),
		StreamCacheDir:       filepath.Join(baseDir, "stream_cache"),
		Auth:                 auth,
		Groups:               &testGroupCtxAdapter{gm: gm},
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
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	defer func() { _ = engine.Close() }()

	// Starting the gRPC server must cleanly replace the stale socket and set 0600 permissions.
	srv, err := NewGRPCServer("unix://"+sockPath, h, gm)
	if err != nil {
		t.Fatalf("NewGRPCServer (stale recovery): %v", err)
	}
	srv.AttachDataPlane(repo, engine, nil)
	srv.SetHTTPStreamBaseURL("http://127.0.0.1:17420")

	fi, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("stat active unix socket: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("unix socket mode = %o, want 0600", perm)
	}

	// A second server targeting the same active socket must be rejected without clobbering it.
	if dupSrv, dupErr := NewGRPCServer("unix://"+sockPath, h, gm); dupErr == nil {
		dupSrv.Stop()
		t.Fatal("expected duplicate NewGRPCServer on active Unix socket to fail")
	} else if !strings.Contains(dupErr.Error(), "already active") {
		t.Fatalf("unexpected duplicate socket error: %v", dupErr)
	}

	srvCtx, srvCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(srvCtx)
	}()

	conn, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srvCancel()
		<-serveDone
		t.Fatalf("grpc.NewClient: %v", err)
	}
	client := pbv1.NewDaemonServiceClient(conn)

	// 1. GetNodeStatus
	statusResp, err := client.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
	if err != nil {
		t.Fatalf("GetNodeStatus: %v", err)
	}
	if statusResp.GetUserId() != id.UserID() || statusResp.GetHttpStreamBaseUrl() != "http://127.0.0.1:17420" {
		t.Fatalf("unexpected GetNodeStatus: %+v", statusResp)
	}
	if statusResp.GetGrpcAddr() != "unix://"+sockPath {
		t.Fatalf("grpc_addr = %q, want unix://%s", statusResp.GetGrpcAddr(), sockPath)
	}

	// 2. CreateGroup + GetGroup + ListGroupMembers + RotateGroupKey
	created, err := client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "Rotate Test Group",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := created.GetGroup().GetGroupId()

	gotGroup, err := client.GetGroup(ctx, &pbv1.GetGroupRequest{GroupId: groupID})
	if err != nil || gotGroup.GetGroup().GetName() != "Rotate Test Group" || gotGroup.GetContract() == nil {
		t.Fatalf("GetGroup: resp=%v err=%v", gotGroup, err)
	}

	members, err := client.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
	if err != nil || len(members.GetMembers()) != 1 || members.GetMembers()[0].GetUserId() != id.UserID() {
		t.Fatalf("ListGroupMembers: resp=%v err=%v", members, err)
	}

	// Register a second member with a real Ed25519 key so RotateGroupKey exercises X25519 envelope sealing.
	peerID2, err := ppcrypto.GenerateIdentity("m5-peer-2", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity peer 2: %v", err)
	}
	if err := repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID:      peerID2.UserID(),
		UserPubKey:  peerID2.UserPublicKey(),
		DisplayName: "m5-peer-2",
		FirstSeenAt: time.Now().UTC().Unix(),
		LastSeenAt:  time.Now().UTC().Unix(),
	}); err != nil {
		t.Fatalf("UpsertPeer peer 2: %v", err)
	}
	if err := repo.UpsertGroupMember(ctx, storage.GroupMemberRecord{
		GroupID:          groupID,
		UserID:           peerID2.UserID(),
		Role:             pbv1.GroupRole_GROUP_ROLE_MEMBER,
		ContractAccepted: true,
		JoinedAt:         time.Now().UTC().Unix(),
	}); err != nil {
		t.Fatalf("UpsertGroupMember peer 2: %v", err)
	}

	rotResp, err := client.RotateGroupKey(ctx, &pbv1.RotateGroupKeyRequest{
		GroupId: groupID,
	})
	if err != nil {
		t.Fatalf("RotateGroupKey: %v", err)
	}
	if rotResp.GetNewKeyEpoch() != 2 || rotResp.GetRecipientsSealed() != 1 {
		t.Fatalf("RotateGroupKey unexpected result: %+v", rotResp)
	}

	// Rotating GROUP_TIER_SELF must be rejected.
	groupsList, err := client.ListGroups(ctx, &pbv1.ListGroupsRequest{})
	if err != nil {
		t.Fatalf("ListGroups: %v", err)
	}
	var selfGroupID string
	for _, g := range groupsList.GetGroups() {
		if g.GetTier() == pbv1.GroupTier_GROUP_TIER_SELF {
			selfGroupID = g.GetGroupId()
			break
		}
	}
	if selfGroupID == "" {
		t.Fatal("expected auto-created GROUP_TIER_SELF")
	}
	if _, err := client.RotateGroupKey(ctx, &pbv1.RotateGroupKeyRequest{GroupId: selfGroupID}); err == nil {
		t.Fatal("expected RotateGroupKey on GROUP_TIER_SELF to fail")
	}

	// 3. AddShareMount + ListShareMounts + RemoveShareMount (file on disk preserved).
	sampleFile := filepath.Join(baseDir, "shares", "track.txt")
	if err := os.MkdirAll(filepath.Dir(sampleFile), 0o755); err != nil {
		t.Fatalf("mkdir shares: %v", err)
	}
	if err := os.WriteFile(sampleFile, []byte("milestone-5 share mount sample"), 0o644); err != nil {
		t.Fatalf("write sampleFile: %v", err)
	}

	addMount, err := client.AddShareMount(ctx, &pbv1.AddShareRequest{
		GroupId:         groupID,
		LocalPath:       sampleFile,
		Title:           "Track Sample",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil || addMount.GetManifest() == nil {
		t.Fatalf("AddShareMount: resp=%v err=%v", addMount, err)
	}

	listMounts, err := client.ListShareMounts(ctx, &pbv1.ListSharesRequest{GroupId: groupID})
	if err != nil || len(listMounts.GetMounts()) != 1 {
		t.Fatalf("ListShareMounts: resp=%v err=%v", listMounts, err)
	}

	rmMount, err := client.RemoveShareMount(ctx, &pbv1.RemoveShareMountRequest{
		GroupId:        groupID,
		LocalPath:      sampleFile,
		RevokeManifest: true,
	})
	if err != nil || rmMount.GetRemovedMount() == nil || !rmMount.GetManifestRevoked() {
		t.Fatalf("RemoveShareMount: resp=%v err=%v", rmMount, err)
	}
	// ShareMounts are strictly read-only from the daemon's perspective: file must remain on disk.
	if _, err := os.Stat(sampleFile); err != nil {
		t.Fatalf("RemoveShareMount unexpectedly deleted user file: %v", err)
	}

	// 4. WatchEvents clean stream + cancellation.
	watchCtx, watchCancel := context.WithCancel(ctx)
	watchStream, err := client.WatchEvents(watchCtx, &pbv1.WatchEventsRequest{
		GroupIds:             []string{groupID},
		IncludeSwarmProgress: true,
		SwarmPollIntervalMs:  200,
	})
	if err != nil {
		t.Fatalf("WatchEvents: %v", err)
	}

	// Trigger a group event and verify receipt.
	pubDone := make(chan error, 1)
	go func() {
		time.Sleep(50 * time.Millisecond)
		_, perr := client.PublishGroupEvent(ctx, &pbv1.PublishGroupEventRequest{
			GroupId:   groupID,
			EventType: "CUSTOM_NOTE",
			Payload:   []byte("live-notification"),
		})
		pubDone <- perr
	}()

	gotEvent := false
	for !gotEvent {
		ev, recvErr := watchStream.Recv()
		if recvErr != nil {
			t.Fatalf("WatchEvents.Recv: %v", recvErr)
		}
		if ge := ev.GetGroupEvent(); ge != nil && ge.GetEvent().GetEventType() == "CUSTOM_NOTE" {
			gotEvent = true
		}
	}
	if err := <-pubDone; err != nil {
		t.Fatalf("PublishGroupEvent: %v", err)
	}

	watchCancel()
	_, err = watchStream.Recv()
	if err == nil || (err != io.EOF && status.Code(err) != codes.Canceled) {
		t.Fatalf("expected Canceled/EOF after watchCancel, got %v", err)
	}

	// Shut down server and confirm Unix socket file is cleaned up.
	_ = conn.Close()
	srvCancel()
	<-serveDone
	if _, err := os.Stat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected unix socket %s to be removed on shutdown, stat err=%v", sockPath, err)
	}
}
