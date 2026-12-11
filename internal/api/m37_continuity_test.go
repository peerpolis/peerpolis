package api

import (
	"context"
	"strings"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func m37State(playing bool, title string) *pbv1.ContinuityStateV1 {
	return &pbv1.ContinuityStateV1{
		Playing:      playing,
		ContentId:    "sha256:" + strings.Repeat("ab", 32),
		Title:        title,
		Artist:       "Artist",
		PositionMs:   40_000,
		QueueKind:    "context",
		ContextCount: 3,
	}
}

func TestM37ContinuityGRPC(t *testing.T) {
	client, cleanup := startTestDaemon(t, "continuity-device", "127.0.0.1:0")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: m37State(false, "Song")})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if resp.GetRevision() == 0 || resp.GetUpdatedAtMs() == 0 || resp.GetThrottled() {
		t.Fatalf("publish response = %+v", resp)
	}
	got, err := client.GetContinuityState(ctx, &pbv1.GetContinuityStateRequest{MaxAgeDays: 30})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got.GetStates()) != 1 {
		t.Fatalf("states = %d, want 1", len(got.GetStates()))
	}
	state := got.GetStates()[0]
	if state.GetDeviceName() != "continuity-device" || state.GetDeviceId() == "" ||
		state.GetTitle() != "Song" || state.GetContentId() == "" {
		t.Fatalf("state = %+v", state)
	}
}

func TestM37ContinuityStatePublishedOnPauseAndTrackChange(t *testing.T) {
	client, cleanup := startTestDaemon(t, "continuity-device", "127.0.0.1:0")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	first, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: m37State(true, "Song A")})
	if err != nil {
		t.Fatalf("publish playing: %v", err)
	}
	// A track change inside the throttle window must still publish.
	trackB := m37State(true, "Song B")
	trackB.ContentId = "sha256:" + strings.Repeat("cd", 32)
	second, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: trackB})
	if err != nil {
		t.Fatalf("publish track change: %v", err)
	}
	if second.GetThrottled() || second.GetRevision() <= first.GetRevision() {
		t.Fatalf("track change throttled: first=%+v second=%+v", first, second)
	}
	paused, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: m37State(false, "Song B")})
	if err != nil || paused.GetThrottled() {
		t.Fatalf("pause publish = %+v, err=%v", paused, err)
	}
}

func TestM37ContinuityThrottledAndBoundedGRPC(t *testing.T) {
	client, cleanup := startTestDaemon(t, "continuity-device", "127.0.0.1:0")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: m37State(true, "Song")}); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	second, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: m37State(true, "Song")})
	if err != nil {
		t.Fatalf("second publish: %v", err)
	}
	if !second.GetThrottled() {
		t.Fatalf("unchanged playing state was not throttled: %+v", second)
	}
	bad := m37State(true, "Song")
	bad.PositionMs = -1
	if _, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: bad}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid state = %v, want InvalidArgument", err)
	}
	oversized := m37State(true, "Song")
	oversized.Queue = make([]*pbv1.ContinuityQueueItem, 201)
	if _, err := client.PublishContinuityState(ctx, &pbv1.PublishContinuityStateRequest{State: oversized}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized queue = %v, want InvalidArgument", err)
	}
}
