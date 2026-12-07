package api

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/source"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type noopTransferLookup struct{}

func (noopTransferLookup) Get(string) *pbv1.TransferStatus { return nil }
func (noopTransferLookup) Snapshot(data.TransferFilter) []*pbv1.TransferStatus {
	return nil
}

type noopRetention struct{}

func (noopRetention) RetainDebridSource(string, int, time.Time) error { return nil }
func (noopRetention) ReleaseDebridSource(string, int)                 {}

func TestGroupChannelsToProto(t *testing.T) {
	at := time.Now().UTC().Truncate(time.Millisecond)
	preEpoch := time.UnixMilli(-12345).UTC()
	channels := []source.GroupDiscoveryChannel{
		{GroupID: "g1", TopicDerived: true, TopicJoined: true, Advertising: true, LastPublish: at, State: "active"},
		{GroupID: "g2", TopicDerived: false, State: "unavailable", Reason: "no_secret"},
		{GroupID: "g3", TopicDerived: true, TopicJoined: false, LastPublish: preEpoch, State: "inactive", Reason: "topic_not_joined"},
	}
	out := groupChannelsToProto(channels)
	if len(out) != 3 {
		t.Fatalf("proto channels = %+v", out)
	}
	if out[0].GetGroupId() != "g1" || !out[0].GetTopicDerived() || !out[0].GetTopicJoined() ||
		!out[0].GetAdvertising() || out[0].GetLastPublishMs() != at.UnixMilli() || out[0].GetState() != "active" {
		t.Fatalf("g1 = %+v", out[0])
	}
	if out[1].GetGroupId() != "g2" || out[1].GetState() != "unavailable" || out[1].GetReason() != "no_secret" || out[1].GetLastPublishMs() != 0 {
		t.Fatalf("g2 = %+v (last_publish_ms=%d, want 0)", out[1], out[1].GetLastPublishMs())
	}
	if out[2].GetGroupId() != "g3" || out[2].GetLastPublishMs() != 0 {
		t.Fatalf("g3 = %+v (last_publish_ms=%d, want 0)", out[2], out[2].GetLastPublishMs())
	}
}

func TestDebridSourceDiscoveryConfigLastPublishZeroOverGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	id, err := ppcrypto.GenerateIdentity("api-discovery-test", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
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

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{
		AutoEnsureSelfGroup: true,
	})
	if err != nil {
		t.Fatalf("NewGroupManager: %v", err)
	}
	defer func() { _ = gm.Close() }()

	privActive, err := gm.CreateGroup(ctx, "friends-active", pbv1.GroupTier_GROUP_TIER_PRIVATE, 1<<20)
	if err != nil {
		t.Fatalf("CreateGroup(active): %v", err)
	}
	privJoined, err := gm.CreateGroup(ctx, "friends-joined", pbv1.GroupTier_GROUP_TIER_PRIVATE, 1<<20)
	if err != nil {
		t.Fatalf("CreateGroup(joined): %v", err)
	}

	sourceSvc, err := source.New(source.Config{
		Enabled: false,
		Policy:  "open",
	}, source.Deps{
		Host:          h,
		Identity:      id,
		Transfers:     noopTransferLookup{},
		Retention:     noopRetention{},
		ManifestsDir:  t.TempDir(),
		PublicBTAddrs: func() []string { return nil },
		Groups:        gm,
	})
	if err != nil {
		t.Fatalf("source.New: %v", err)
	}
	sourceSvc.Start()
	defer func() { _ = sourceSvc.Close() }()

	srv, err := NewGRPCServer("127.0.0.1:0", h, gm)
	if err != nil {
		t.Fatalf("NewGRPCServer: %v", err)
	}
	srv.AttachDebridSource(sourceSvc, filepath.Join(t.TempDir(), "config.toml"))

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

	const unjoinedID = "unjoined-group"
	setResp, err := client.SetDebridSourceDiscoveryConfig(ctx, &pbv1.SetDebridSourceDiscoveryConfigRequest{
		DiscoveryGroups: []string{privActive.GetGroupId(), privJoined.GetGroupId(), unjoinedID},
		AdvertiseGroups: []string{privActive.GetGroupId()},
	})
	if err != nil {
		t.Fatalf("SetDebridSourceDiscoveryConfig: %v", err)
	}
	getResp, err := client.GetDebridSourceDiscoveryConfig(ctx, &pbv1.GetDebridSourceDiscoveryConfigRequest{})
	if err != nil {
		t.Fatalf("GetDebridSourceDiscoveryConfig: %v", err)
	}

	for _, tc := range []struct {
		name     string
		channels []*pbv1.DebridSourceGroupChannel
	}{
		{name: "set", channels: setResp.GetGroupChannels()},
		{name: "get", channels: getResp.GetGroupChannels()},
	} {
		if len(tc.channels) != 3 {
			t.Fatalf("%s channels len = %d, want 3 (%+v)", tc.name, len(tc.channels), tc.channels)
		}
		byID := make(map[string]*pbv1.DebridSourceGroupChannel, len(tc.channels))
		for _, ch := range tc.channels {
			byID[ch.GetGroupId()] = ch
			if ch.GetLastPublishMs() != 0 {
				t.Fatalf("%s group %s last_publish_ms = %d, want 0", tc.name, ch.GetGroupId(), ch.GetLastPublishMs())
			}
		}
		if byID[privActive.GetGroupId()].GetState() != "active" {
			t.Fatalf("%s active group state = %+v, want active", tc.name, byID[privActive.GetGroupId()])
		}
		if byID[privJoined.GetGroupId()].GetState() != "joined" {
			t.Fatalf("%s joined group state = %+v, want joined", tc.name, byID[privJoined.GetGroupId()])
		}
		if byID[unjoinedID].GetState() != "unavailable" || byID[unjoinedID].GetReason() != "not_joined" {
			t.Fatalf("%s unjoined group = %+v, want unavailable/not_joined", tc.name, byID[unjoinedID])
		}
	}
}
