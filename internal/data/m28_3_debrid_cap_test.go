package data

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Core M28.3: one info_hash may only have a bounded number of files open at once. The
// cap is reserved before any transfer/goroutine/region exists, released when a file is
// closed or evicted, and it never affects another torrent.

func m28_3Open(t *testing.T, ctx context.Context, engine *SwarmEngine, fx *m28Fixture, index int) error {
	t.Helper()
	f := fx.files[index]
	_, err := engine.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  fx.v1Hex,
		FileIndex: index,
		FilePath:  f.spec.name,
		SizeBytes: uint64(len(f.data)),
		HTTPSURL:  fx.url(index),
		MimeType:  "audio/flac",
	})
	return err
}

func m28_3Streams(t *testing.T, engine *SwarmEngine, hash string) int {
	t.Helper()
	for _, stats := range engine.DebridStreamStats() {
		if stats.InfoHash == hash {
			return stats.Open
		}
	}
	return 0
}

func m28_3Stats(t *testing.T, engine *SwarmEngine, hash string) (DebridSwarmStreamStats, bool) {
	t.Helper()
	for _, stats := range engine.DebridStreamStats() {
		if stats.InfoHash == hash {
			return stats, true
		}
	}
	return DebridSwarmStreamStats{}, false
}

func TestM28_3ConcurrentOpenCapPerSwarm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-3-cap", false)
	defer node.stop()
	node.swarm.debridMaxOpenStreams = 2
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 64*1024 + 11},
		m28FileSpec{name: "01-track.flac", size: 64*1024 + 22},
		m28FileSpec{name: "02-track.flac", size: 64*1024 + 33},
	)

	if err := m28_3Open(t, ctx, node.swarm, fx, 0); err != nil {
		t.Fatalf("m28.3: open 0: %v", err)
	}
	if err := m28_3Open(t, ctx, node.swarm, fx, 1); err != nil {
		t.Fatalf("m28.3: open 1: %v", err)
	}
	err := m28_3Open(t, ctx, node.swarm, fx, 2)
	if !errors.Is(err, ErrDebridStreamLimitReached) {
		t.Fatalf("m28.3: third open error = %v, want ErrDebridStreamLimitReached", err)
	}
	if got := m28_3Streams(t, node.swarm, fx.v1Hex); got != 2 {
		t.Fatalf("m28.3: open streams = %d, want 2", got)
	}
	// The refused file must leave nothing behind: no stream, no region, no transfer,
	// no per-file cache directory.
	if stream := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 2); stream != nil {
		t.Fatal("m28.3: refused open left a resolvable stream")
	}
	swarm := m28Swarm(t, node.swarm, fx.v1Hex)
	swarm.mu.RLock()
	_, hasRegion := swarm.regions[2]
	pending := swarm.pendingOpens
	swarm.mu.RUnlock()
	if hasRegion || pending != 0 {
		t.Fatalf("m28.3: refused open left state (region=%v pending=%d)", hasRegion, pending)
	}
	if snap := node.swarm.TransferTracker().Snapshot(TransferFilter{InfoHashAliases: []string{fx.v1Hex}}); len(snap) != 2 {
		t.Fatalf("m28.3: transfer count = %d, want 2 (only the accepted files)", len(snap))
	}
	if _, statErr := os.Stat(filepath.Join(node.swarm.streamCacheDir, "debrid", fx.v1Hex, "2")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("m28.3: refused open left a cache directory (%v)", statErr)
	}
	// The refused file's source was never read.
	if ranges := fx.files[2].rangeSnapshot(); len(ranges) != 0 {
		t.Fatalf("m28.3: refused open read the source: %v", ranges)
	}
}

func TestM28_3CapReleasesOnCloseAndEviction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-3-release", false)
	defer node.stop()
	node.swarm.debridMaxOpenStreams = 1
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 64*1024 + 11},
		m28FileSpec{name: "01-track.flac", size: 64*1024 + 22},
	)

	first, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash: fx.v1Hex, FileIndex: 0, FilePath: fx.files[0].spec.name,
		SizeBytes: uint64(len(fx.files[0].data)), HTTPSURL: fx.url(0), MimeType: "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28.3: open 0: %v", err)
	}
	if err := m28_3Open(t, ctx, node.swarm, fx, 1); !errors.Is(err, ErrDebridStreamLimitReached) {
		t.Fatalf("m28.3: second open with cap 1 error = %v", err)
	}

	// Closing the first file frees its slot.
	if _, err := node.swarm.dropDebridStream(ctx, first.TransferID, teardownCancel, false); err != nil {
		t.Fatalf("m28.3: close first transfer: %v", err)
	}
	if got := m28_3Streams(t, node.swarm, fx.v1Hex); got != 0 {
		t.Fatalf("m28.3: close left %d streams", got)
	}
	if err := m28_3Open(t, ctx, node.swarm, fx, 1); err != nil {
		t.Fatalf("m28.3: open after close: %v", err)
	}

	// Eviction (the same teardown path CleanStreamCache uses) also frees the slot.
	second, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash: fx.v1Hex, FileIndex: 1, FilePath: fx.files[1].spec.name,
		SizeBytes: uint64(len(fx.files[1].data)), HTTPSURL: fx.url(1), MimeType: "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28.3: reopen for eviction: %v", err)
	}
	if _, err := node.swarm.dropDebridStream(ctx, second.TransferID, teardownComplete, false); err != nil {
		t.Fatalf("m28.3: evict transfer: %v", err)
	}
	if err := m28_3Open(t, ctx, node.swarm, fx, 0); err != nil {
		t.Fatalf("m28.3: open after eviction: %v", err)
	}
}

func TestM28_3CapDoesNotAffectOtherTorrents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-3-isolation", false)
	defer node.stop()
	node.swarm.debridMaxOpenStreams = 1

	first := m28NewFixture(t, node,
		m28FileSpec{name: "a0.flac", size: 64*1024 + 11},
		m28FileSpec{name: "a1.flac", size: 64*1024 + 22},
	)
	second := m28NewFixture(t, node,
		m28FileSpec{name: "b0.flac", size: 64*1024 + 33},
	)
	if err := m28_3Open(t, ctx, node.swarm, first, 0); err != nil {
		t.Fatalf("m28.3: open first torrent: %v", err)
	}
	if err := m28_3Open(t, ctx, node.swarm, first, 1); !errors.Is(err, ErrDebridStreamLimitReached) {
		t.Fatalf("m28.3: same torrent above cap error = %v", err)
	}
	if err := m28_3Open(t, ctx, node.swarm, second, 0); err != nil {
		t.Fatalf("m28.3: another torrent must not be capped: %v", err)
	}
}

func TestM28_3DefaultCapIsBoundedAndDocumented(t *testing.T) {
	node := startM2TestNode(t, "m28-3-default", false)
	defer node.stop()
	if got := node.swarm.debridStreamLimit(); got != debridDefaultMaxOpenStreamsPerSwarm {
		t.Fatalf("m28.3: default cap = %d, want %d", got, debridDefaultMaxOpenStreamsPerSwarm)
	}
	if debridDefaultMaxOpenStreamsPerSwarm < 2 || debridDefaultMaxOpenStreamsPerSwarm > 256 {
		t.Fatalf("m28.3: default cap %d is outside the safe range", debridDefaultMaxOpenStreamsPerSwarm)
	}
	node.swarm.debridMaxOpenStreams = 5
	if got := node.swarm.debridStreamLimit(); got != 5 {
		t.Fatalf("m28.3: configured cap = %d, want 5", got)
	}
}

// The refusal must be observable to the transfer telemetry surface as a stable state,
// not as a stuck stream: no transfer is registered for the refused file.
func TestM28_3RefusalNeverCreatesATransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-3-no-transfer", false)
	defer node.stop()
	node.swarm.debridMaxOpenStreams = 1
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 64*1024 + 11},
		m28FileSpec{name: "01-track.flac", size: 64*1024 + 22},
	)
	if err := m28_3Open(t, ctx, node.swarm, fx, 0); err != nil {
		t.Fatalf("m28.3: open 0: %v", err)
	}
	err := m28_3Open(t, ctx, node.swarm, fx, 1)
	if !errors.Is(err, ErrDebridStreamLimitReached) {
		t.Fatalf("m28.3: refusal error = %v", err)
	}
	if transferID := "debrid:" + fx.v1Hex + ":1"; node.swarm.TransferTracker().Get(transferID) != nil {
		t.Fatalf("m28.3: refused open created transfer %s", transferID)
	}
	if got := node.swarm.TransferTracker().Snapshot(TransferFilter{InfoHashAliases: []string{fx.v1Hex}}); len(got) != 1 {
		t.Fatalf("m28.3: transfers = %d, want 1", len(got))
	}
}

// The diagnostic snapshot must reflect open streams and the effective cap, and a
// refusal must not leave a pending reservation behind.
func TestM28_3StreamStatsExposeOpenPendingAndLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-3-stats", false)
	defer node.stop()
	node.swarm.debridMaxOpenStreams = 2
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 64*1024 + 11},
		m28FileSpec{name: "01-track.flac", size: 64*1024 + 22},
		m28FileSpec{name: "02-track.flac", size: 64*1024 + 33},
	)
	if err := m28_3Open(t, ctx, node.swarm, fx, 0); err != nil {
		t.Fatalf("m28.3: open 0: %v", err)
	}
	if err := m28_3Open(t, ctx, node.swarm, fx, 1); err != nil {
		t.Fatalf("m28.3: open 1: %v", err)
	}
	stats, ok := m28_3Stats(t, node.swarm, fx.v1Hex)
	if !ok {
		t.Fatal("m28.3: stats missing for the open torrent")
	}
	if stats.Open != 2 || stats.Pending != 0 || stats.Limit != 2 {
		t.Fatalf("m28.3: stats = %+v, want open=2 pending=0 limit=2", stats)
	}
	if err := m28_3Open(t, ctx, node.swarm, fx, 2); !errors.Is(err, ErrDebridStreamLimitReached) {
		t.Fatalf("m28.3: refusal error = %v", err)
	}
	stats, _ = m28_3Stats(t, node.swarm, fx.v1Hex)
	if stats.Open != 2 || stats.Pending != 0 {
		t.Fatalf("m28.3: refusal leaked state: %+v", stats)
	}
}
