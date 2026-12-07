package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fakeM1843DiscoveryClient struct {
	pbv1.DaemonServiceClient
	resp *pbv1.GetDebridSourceDiscoveryConfigResponse
}

func (f *fakeM1843DiscoveryClient) GetDebridSourceDiscoveryConfig(_ context.Context, _ *pbv1.GetDebridSourceDiscoveryConfigRequest, _ ...grpc.CallOption) (*pbv1.GetDebridSourceDiscoveryConfigResponse, error) {
	return f.resp, nil
}

func TestM1843CLISourceDiscoveryTextAndJSON(t *testing.T) {
	const publishedTS int64 = 1733616000123
	client := &fakeM1843DiscoveryClient{
		resp: &pbv1.GetDebridSourceDiscoveryConfigResponse{
			DiscoveryGroups: []string{"g-pub", "g-never"},
			AdvertiseGroups: []string{"g-pub"},
			GroupChannels: []*pbv1.DebridSourceGroupChannel{
				{
					GroupId:       "g-never",
					TopicDerived:  true,
					TopicJoined:   true,
					Advertising:   false,
					LastPublishMs: 0,
					State:         "joined",
				},
				{
					GroupId:       "g-pub",
					TopicDerived:  true,
					TopicJoined:   true,
					Advertising:   true,
					LastPublishMs: publishedTS,
					State:         "active",
				},
			},
		},
	}

	var out bytes.Buffer
	if err := runSourceCommand(context.Background(), client, []string{"discovery"}, false, &out); err != nil {
		t.Fatalf("runSourceCommand discovery text: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"group=g-never state=joined reason= topic_derived=true joined=true advertising=false last_publish_ms=0",
		"group=g-pub state=active reason= topic_derived=true joined=true advertising=true last_publish_ms=1733616000123",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("source discovery text missing %q:\n%s", want, text)
		}
	}

	out.Reset()
	if err := runSourceCommand(context.Background(), client, []string{"discovery"}, true, &out); err != nil {
		t.Fatalf("runSourceCommand discovery json: %v", err)
	}
	var decoded pbv1.GetDebridSourceDiscoveryConfigResponse
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode source discovery json: %v\n%s", err, out.String())
	}
	if len(decoded.GetGroupChannels()) != 2 ||
		decoded.GetGroupChannels()[0].GetLastPublishMs() != 0 ||
		decoded.GetGroupChannels()[1].GetLastPublishMs() != publishedTS {
		t.Fatalf("decoded group channels = %+v", decoded.GetGroupChannels())
	}
}

func TestM1843CLISourceDiscoveryEndToEndZeroLastPublish(t *testing.T) {
	n := startCLITestNode(t, "cli-m18-4-3")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := pbv1.NewDaemonServiceClient(conn)

	grp, err := client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "cli-discovery-group",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	privID := grp.GetGroup().GetGroupId()
	const unjoinedID = "unjoined-group"

	if _, err := client.SetDebridSourceDiscoveryConfig(ctx, &pbv1.SetDebridSourceDiscoveryConfigRequest{
		DiscoveryGroups: []string{privID, unjoinedID},
	}); err != nil {
		t.Fatalf("SetDebridSourceDiscoveryConfig: %v", err)
	}

	var out bytes.Buffer
	if err := run([]string{"--addr", n.GRPCAddr(), "source", "discovery"}, &out); err != nil {
		t.Fatalf("cli source discovery text: %v", err)
	}
	text := out.String()
	if strings.Contains(text, "last_publish_ms=-") {
		t.Fatalf("unexpected negative last_publish_ms in CLI output:\n%s", text)
	}
	for _, want := range []string{
		"group=" + privID + " state=joined reason= topic_derived=true joined=true advertising=false last_publish_ms=0",
		"group=" + unjoinedID + " state=unavailable reason=not_joined topic_derived=false joined=false advertising=false last_publish_ms=0",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("cli source discovery text missing %q:\n%s", want, text)
		}
	}

	out.Reset()
	if err := run([]string{"--addr", n.GRPCAddr(), "--json", "source", "discovery"}, &out); err != nil {
		t.Fatalf("cli source discovery json: %v", err)
	}
	var resp pbv1.GetDebridSourceDiscoveryConfigResponse
	if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
		t.Fatalf("decode cli source discovery json: %v\n%s", err, out.String())
	}
	if len(resp.GetGroupChannels()) != 2 {
		t.Fatalf("expected 2 group channels, got %+v", resp.GetGroupChannels())
	}
	for _, ch := range resp.GetGroupChannels() {
		if ch.GetLastPublishMs() != 0 {
			t.Fatalf("group %s last_publish_ms = %d, want 0", ch.GetGroupId(), ch.GetLastPublishMs())
		}
	}
}
