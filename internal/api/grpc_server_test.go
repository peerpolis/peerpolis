package api

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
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
