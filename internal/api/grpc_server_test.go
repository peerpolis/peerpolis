package api

import (
	"context"
	"os"
	"path/filepath"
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
	"google.golang.org/grpc/credentials/insecure"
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
