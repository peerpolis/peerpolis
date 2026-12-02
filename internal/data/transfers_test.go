package data

import (
	"context"
	"io"
	"log/slog"
	"runtime"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func newTestTracker(clock func() time.Time) *TransferTracker {
	return NewTransferTracker(time.Minute, clock, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestTransferStateMachine(t *testing.T) {
	t.Parallel()
	tracker := newTestTracker(nil)
	defer tracker.Close()
	status := tracker.Register(TransferRegistration{
		TransferID: "t1",
		SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID,
		TotalBytes: 100,
	})
	if status.GetState() != pbv1.TransferState_TRANSFER_STATE_BUFFERING {
		t.Fatalf("initial state=%v, want BUFFERING", status.GetState())
	}
	if !tracker.SetState("t1", pbv1.TransferState_TRANSFER_STATE_STREAMING, "") {
		t.Fatal("BUFFERING -> STREAMING should be allowed")
	}
	if tracker.SetState("t1", pbv1.TransferState_TRANSFER_STATE_BUFFERING, "") {
		t.Fatal("STREAMING -> BUFFERING should be rejected")
	}
	if !tracker.SetState("t1", pbv1.TransferState_TRANSFER_STATE_SEEDING, "") {
		t.Fatal("STREAMING -> SEEDING should be allowed")
	}
	if !tracker.SetState("t1", pbv1.TransferState_TRANSFER_STATE_ERROR, "upstream failed") {
		t.Fatal("SEEDING -> ERROR should be allowed")
	}
	if tracker.SetState("t1", pbv1.TransferState_TRANSFER_STATE_STREAMING, "") {
		t.Fatal("ERROR is terminal")
	}
	if got := tracker.Get("t1"); got.GetErrorMessage() != "upstream failed" {
		t.Fatalf("error_message=%q", got.GetErrorMessage())
	}
}

func TestTransferCompletedCanUpgradeToSeeding(t *testing.T) {
	t.Parallel()
	tracker := newTestTracker(nil)
	defer tracker.Close()
	tracker.Register(TransferRegistration{TransferID: "t2", SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID})
	if !tracker.SetState("t2", pbv1.TransferState_TRANSFER_STATE_COMPLETED, "") {
		t.Fatal("BUFFERING -> COMPLETED should be allowed")
	}
	if !tracker.SetState("t2", pbv1.TransferState_TRANSFER_STATE_SEEDING, "") {
		t.Fatal("late BEP 9 metadata must upgrade COMPLETED -> SEEDING")
	}
}

func TestTransferBufferReadyAndRollingRates(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0)
	clock := func() time.Time { return now }
	tracker := newTestTracker(clock)
	defer tracker.Close()
	tracker.Register(TransferRegistration{TransferID: "rates", TotalBytes: 10000, SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID})

	tracker.UpdateProgress("rates", 1000, 4096, 10000)
	if got := tracker.Get("rates"); got.GetBytesDownloaded() != 1000 || got.GetBufferReadyBytes() != 4096 || got.GetTotalBytes() != 10000 {
		t.Fatalf("unexpected progress: %+v", got)
	}
	tracker.ObserveDownloadBytes("rates", 1000)
	now = now.Add(time.Second)
	tracker.ObserveDownloadBytes("rates", 3000) // instant 2000 B/s, EWMA 50% from 0 => 1000
	if got := tracker.Get("rates").GetDownloadBps(); got < 900 || got > 1100 {
		t.Fatalf("download_bps=%d, want ~1000", got)
	}
	now = now.Add(time.Second)
	tracker.ObserveDownloadBytes("rates", 3000) // no growth => EWMA decays toward zero
	if got := tracker.Get("rates").GetDownloadBps(); got >= 600 {
		t.Fatalf("download_bps=%d, want decayed below 600", got)
	}

	tracker.ObserveUploadBytes("rates", 100)
	now = now.Add(time.Second)
	tracker.ObserveUploadBytes("rates", 2100) // 2000 B/s => ~1000 after smoothing
	if got := tracker.Get("rates").GetUploadBps(); got < 900 || got > 1100 {
		t.Fatalf("upload_bps=%d, want ~1000", got)
	}
}

func TestTransferFilterMatchesAliasesAndKinds(t *testing.T) {
	t.Parallel()
	tracker := newTestTracker(nil)
	defer tracker.Close()
	tracker.Register(TransferRegistration{
		TransferID:      "alias",
		InfoHash:        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		InfoHashAliases: []string{"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
		PiecesRootHex:   "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		SourceKind:      pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID,
	})
	if got := tracker.Snapshot(TransferFilter{InfoHashAliases: []string{"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"}}); len(got) != 1 {
		t.Fatalf("v1 alias filter matched %d transfers, want 1", len(got))
	}
	if got := tracker.Snapshot(TransferFilter{SourceKinds: []pbv1.TransferSourceKind{pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID}}); len(got) != 1 {
		t.Fatalf("kind filter matched %d transfers", len(got))
	}
	if got := tracker.Snapshot(TransferFilter{SourceKinds: []pbv1.TransferSourceKind{pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT}}); len(got) != 0 {
		t.Fatalf("external kind filter matched %d transfers, want 0", len(got))
	}
}

func TestWatchTransfersThrottleImmediateStateAndCancel(t *testing.T) {
	tracker := newTestTracker(nil)
	defer tracker.Close()

	baseline := runtimeGoroutines()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := tracker.Subscribe(ctx, TransferFilter{TransferID: "watch"}, 60*time.Millisecond)
	tracker.Register(TransferRegistration{TransferID: "watch", TotalBytes: 1_000_000, SourceKind: pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID})

	var (
		received []*pbv1.TransferStatusEvent
	)

	// Many rapid progress observations must be coalesced by the 60ms throttle.
	for i := uint64(1); i <= 100; i++ {
		tracker.ObserveDownloadBytes("watch", i*1024)
	}
	collectUntil := time.After(230 * time.Millisecond)
collect:
	for {
		select {
		case ev := <-events:
			received = append(received, ev)
		case <-collectUntil:
			break collect
		}
	}
	progressCount := len(received)
	if progressCount == 0 {
		t.Fatal("expected at least one throttled progress event")
	}
	if progressCount > 20 {
		t.Fatalf("received %d progress events for 100 rapid updates; throttling ineffective", progressCount)
	}

	// A state transition must be emitted promptly even inside the throttle window.
	if !tracker.SetState("watch", pbv1.TransferState_TRANSFER_STATE_STREAMING, "") {
		t.Fatal("set streaming: invalid transition")
	}
	deadline := time.After(2 * time.Second)
	sawState := false
	for !sawState {
		select {
		case <-deadline:
			t.Fatal("did not observe immediate STATE_CHANGED event")
		case ev := <-events:
			if ev.GetKind() == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_STATE_CHANGED &&
				ev.GetStatus().GetState() == pbv1.TransferState_TRANSFER_STATE_STREAMING {
				sawState = true
			}
			received = append(received, ev)
		}
	}

	cancel()
	deadlineClose := time.After(2 * time.Second)
	for {
		select {
		case _, ok := <-events:
			if !ok {
				waitForGoroutines(t, baseline, 2*time.Second)
				return
			}
		case <-deadlineClose:
			t.Fatal("subscriber channel was not closed after context cancellation")
		}
	}
}

func TestTransferTrackerCloseClosesSubscriptions(t *testing.T) {
	tracker := newTestTracker(nil)
	events := tracker.Subscribe(context.Background(), TransferFilter{}, 50*time.Millisecond)
	tracker.Close()
	select {
	case _, ok := <-events:
		if ok {
			// Drain a queued event and wait for closure.
			select {
			case <-events:
			case <-time.After(2 * time.Second):
				t.Fatal("subscription did not close after tracker.Close")
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not close after tracker.Close")
	}
}

func runtimeGoroutines() int {
	return runtime.NumGoroutine()
}

func waitForGoroutines(t *testing.T, baseline int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseline+2 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("goroutine leak: baseline=%d now=%d", baseline, runtime.NumGoroutine())
}
