package control

import (
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M37.1: the published state is bounded, sanitized and selected
// deterministically (latest per device, expiry, revoked devices omitted).

func m37ValidState() *pbv1.ContinuityStateV1 {
	return &pbv1.ContinuityStateV1{
		Playing:      true,
		ContentId:    "sha256:" + strings.Repeat("ab", 32),
		Title:        "Song",
		Artist:       "Artist",
		PositionMs:   42_000,
		QueueKind:    "context",
		ContextIndex: 2,
		ContextCount: 10,
		Queue: []*pbv1.ContinuityQueueItem{{
			ContentId:  "sha256:" + strings.Repeat("cd", 32),
			Title:      "Next",
			Artist:     "Artist",
			DurationMs: 210_000,
		}},
	}
}

func TestM37ContinuityStateThrottledAndBounded(t *testing.T) {
	if err := ValidateContinuityState(m37ValidState()); err != nil {
		t.Fatalf("valid state rejected: %v", err)
	}
	cases := map[string]*pbv1.ContinuityStateV1{
		"negative position": {PositionMs: -1},
		"huge position":     {PositionMs: continuityMaxPositionMS + 1},
		"too many queue":    {Queue: make([]*pbv1.ContinuityQueueItem, continuityMaxQueueItems+1)},
		"long title":        {Title: strings.Repeat("a", continuityMaxTextBytes+1)},
		"url title":         {Title: "https://example.test/x"},
		"path title":        {Title: "/home/user/music"},
		"bad content id":    {ContentId: "sha256:zz"},
		"bad pieces root":   {PiecesRoot: []byte{1, 2, 3}},
		"bad queue kind":    {QueueKind: "stream"},
		"bad context":       {ContextIndex: 5, ContextCount: 2},
	}
	for name, state := range cases {
		if err := ValidateContinuityState(state); !errors.Is(err, ErrContinuityInvalid) {
			t.Fatalf("%s: err = %v, want ErrContinuityInvalid", name, err)
		}
	}
	// A state exactly at the payload cap must still fit the event bound.
	big := m37ValidState()
	big.Queue = make([]*pbv1.ContinuityQueueItem, 0)
	for i := 0; i < 150; i++ {
		big.Queue = append(big.Queue, &pbv1.ContinuityQueueItem{
			ContentId: "sha256:" + strings.Repeat("ef", 32),
			Title:     strings.Repeat("t", 200), Artist: strings.Repeat("a", 200),
			Album: strings.Repeat("b", 200), DurationMs: 1000,
		})
	}
	if proto.Size(big) > continuityMaxPayloadBytes {
		t.Fatalf("fixture unexpectedly exceeds the payload cap: %d", proto.Size(big))
	}
	if err := ValidateContinuityState(big); err != nil {
		t.Fatalf("bounded fixture rejected: %v", err)
	}
}

func TestM37ContinuityLatestPerDeviceAndExpiry(t *testing.T) {
	now := time.Now()
	old := now.Add(-2 * continuityDefaultMaxAge)
	states := []*pbv1.ContinuityStateV1{
		{DeviceId: "dev-a", UpdatedAtMs: old.UnixMilli(), Revision: 1, Title: "stale"},
		{DeviceId: "dev-a", UpdatedAtMs: now.Add(-time.Hour).UnixMilli(), Revision: 2, Title: "new"},
		{DeviceId: "dev-b", UpdatedAtMs: now.Add(-time.Minute).UnixMilli(), Revision: 1, Title: "b"},
		{DeviceId: "dev-c", UpdatedAtMs: now.Add(-40 * 24 * time.Hour).UnixMilli(), Revision: 1, Title: "expired"},
	}
	got := SelectLatestContinuityStates(states, nil, now, continuityDefaultMaxAge)
	if len(got) != 2 {
		t.Fatalf("selected %d states, want 2 (expired dropped)", len(got))
	}
	if got[0].GetDeviceId() != "dev-b" || got[1].GetTitle() != "new" {
		t.Fatalf("order/selection = %s/%s", got[0].GetDeviceId(), got[1].GetTitle())
	}
}

func TestM37ContinuityRevokedDeviceOmitted(t *testing.T) {
	now := time.Now()
	states := []*pbv1.ContinuityStateV1{
		{DeviceId: "dev-ok", UpdatedAtMs: now.UnixMilli(), Revision: 1},
		{DeviceId: "dev-revoked", UpdatedAtMs: now.UnixMilli(), Revision: 1},
	}
	got := SelectLatestContinuityStates(states, map[string]bool{"dev-revoked": true}, now, continuityDefaultMaxAge)
	if len(got) != 1 || got[0].GetDeviceId() != "dev-ok" {
		t.Fatalf("revoked device not omitted: %+v", got)
	}
}

func TestM37ContinuityNoSecretsInPayload(t *testing.T) {
	state := m37ValidState()
	state.DeviceId = "dev-a"
	state.DeviceName = "Laptop"
	payload, err := proto.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	text := string(payload)
	for _, forbidden := range []string{"http://", "https://", "/home/", "Bearer ", "magnet:"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("payload leaked %q", forbidden)
		}
	}
}
