package api

import (
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/source"
)

func TestGroupChannelsToProto(t *testing.T) {
	at := time.Now().UTC().Truncate(time.Millisecond)
	channels := []source.GroupDiscoveryChannel{
		{GroupID: "g1", TopicDerived: true, TopicJoined: true, Advertising: true, LastPublish: at, State: "active"},
		{GroupID: "g2", TopicDerived: false, State: "unavailable", Reason: "no_secret"},
	}
	out := groupChannelsToProto(channels)
	if len(out) != 2 {
		t.Fatalf("proto channels = %+v", out)
	}
	if out[0].GetGroupId() != "g1" || !out[0].GetTopicDerived() || !out[0].GetTopicJoined() ||
		!out[0].GetAdvertising() || out[0].GetLastPublishMs() != at.UnixMilli() || out[0].GetState() != "active" {
		t.Fatalf("g1 = %+v", out[0])
	}
	if out[1].GetGroupId() != "g2" || out[1].GetState() != "unavailable" || out[1].GetReason() != "no_secret" {
		t.Fatalf("g2 = %+v", out[1])
	}
}
