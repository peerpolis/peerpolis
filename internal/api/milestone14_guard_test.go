package api

import (
	"context"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// TestM14GroupMergeGuardCapability verifies the positive daemon-side signal the
// M14 Option B client uses to enable managed tracker injection.
func TestM14GroupMergeGuardCapability(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client, cleanup := startTestDaemon(t, "m14-guard-daemon", "127.0.0.1:0")
	defer cleanup()

	status, err := client.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
	if err != nil {
		t.Fatalf("GetNodeStatus: %v", err)
	}
	if !status.GetTrackerGroupMergeGuard() {
		t.Fatal("GetNodeStatus.tracker_group_merge_guard = false, want true")
	}
}
