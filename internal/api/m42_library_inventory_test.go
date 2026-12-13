package api

import (
	"context"
	"strings"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func m42Inventory() *pbv1.LibraryInventoryStateV1 {
	return &pbv1.LibraryInventoryStateV1{
		// A caller-supplied identity/revision must be overwritten by the daemon.
		DeviceId:   "spoofed-device",
		DeviceName: "spoofed-name",
		Revision:   999,
		Entries: []*pbv1.LibraryInventoryEntryV1{{
			TrackKey:       "track:artist|song",
			RecordingMbid:  "11111111-1111-1111-1111-111111111111",
			Title:          "Song",
			Artist:         "Artist",
			Album:          "Album",
			ContentId:      "sha256:" + strings.Repeat("ab", 32),
			SizeBytes:      42,
			Codec:          "FLAC",
			SampleRateHz:   96_000,
			BitDepth:       24,
			Channels:       2,
			PinKind:        "deliberate",
			VersionCount:   1,
			VerifiedAtUnix: 1_760_000_000,
		}},
		TotalTracks: 1,
		TotalBytes:  42,
	}
}

func TestM42LibraryInventoryGRPC(t *testing.T) {
	client, cleanup := startTestDaemon(t, "inventory-device", "127.0.0.1:0")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := client.PublishLibraryInventoryState(ctx, &pbv1.PublishLibraryInventoryStateRequest{State: m42Inventory()})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if resp.GetRevision() == 0 || resp.GetUpdatedAtMs() == 0 || resp.GetThrottled() {
		t.Fatalf("publish response = %+v", resp)
	}
	got, err := client.GetLibraryInventoryState(ctx, &pbv1.GetLibraryInventoryStateRequest{MaxAgeDays: 30})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got.GetStates()) != 1 {
		t.Fatalf("states = %d, want 1", len(got.GetStates()))
	}
	state := got.GetStates()[0]
	if state.GetDeviceName() != "inventory-device" || state.GetDeviceId() == "" ||
		state.GetDeviceId() == "spoofed-device" || state.GetDeviceName() == "spoofed-name" ||
		state.GetRevision() == 999 {
		t.Fatalf("daemon identity not enforced: %+v", state)
	}
	if len(state.GetEntries()) != 1 || state.GetEntries()[0].GetTitle() != "Song" ||
		state.GetEntries()[0].GetSampleRateHz() != 96_000 {
		t.Fatalf("entries not preserved: %+v", state.GetEntries())
	}
}

func TestM42LibraryInventoryThrottledAndValidated(t *testing.T) {
	client, cleanup := startTestDaemon(t, "inventory-device", "127.0.0.1:0")
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := client.PublishLibraryInventoryState(ctx, &pbv1.PublishLibraryInventoryStateRequest{State: m42Inventory()}); err != nil {
		t.Fatalf("first publish: %v", err)
	}
	second, err := client.PublishLibraryInventoryState(ctx, &pbv1.PublishLibraryInventoryStateRequest{State: m42Inventory()})
	if err != nil {
		t.Fatalf("second publish: %v", err)
	}
	if !second.GetThrottled() {
		t.Fatalf("identical inventory within the throttle window must be throttled: %+v", second)
	}

	bad := m42Inventory()
	bad.Entries[0].Title = "/home/user/secret.flac"
	if _, err := client.PublishLibraryInventoryState(ctx, &pbv1.PublishLibraryInventoryStateRequest{State: bad}); err == nil {
		t.Fatal("path-bearing inventory must be rejected")
	}
}
