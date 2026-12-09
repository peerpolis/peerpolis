package data

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/fsutil"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M28.1: the Debrid per-torrent spill file is sparse and lives one level above
// the per-file stream directories, so it used to be invisible to CleanStreamCache and
// inflated the storage total wherever the whole tree was walked. Accounting must use
// allocated bytes and include it in the cache budget.

func m28_1WaitSpill(t *testing.T, engine *SwarmEngine, hash string) string {
	t.Helper()
	path := filepath.Join(engine.streamCacheDir, "debrid", hash, "data.spill")
	deadline := time.Now().Add(20 * time.Second)
	for {
		if info, err := os.Stat(path); err == nil && info.Size() > 0 {
			return path
		}
		if time.Now().After(deadline) {
			t.Fatalf("m28.1: spill file %s was not created", path)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// m28_1TouchSpill allocates a few blocks in the sparse spill file so its allocated size
// is non-zero while its apparent size stays the torrent's total length.
func m28_1TouchSpill(t *testing.T, path string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("m28.1: open spill: %v", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt([]byte("peerpolis-spill-probe"), 0); err != nil {
		t.Fatalf("m28.1: write spill: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("m28.1: sync spill: %v", err)
	}
}

func m28_1SpillSizes(t *testing.T, path string) (allocated, apparent uint64) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("m28.1: stat spill: %v", err)
	}
	apparent = uint64(info.Size())
	allocated = fsutil.AllocatedFileBytes(path)
	if allocated >= apparent {
		t.Skipf("filesystem does not report sparse allocation (allocated=%d apparent=%d)", allocated, apparent)
	}
	if allocated == 0 {
		t.Fatalf("m28.1: spilled file reports zero allocated bytes after a write")
	}
	return allocated, apparent
}

func TestM28_1SpillCountsAgainstTheCacheBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-1-budget", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 2*1024*1024 + 11},
	)
	stream := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitTransfer(t, node.swarm, stream.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second)

	spillPath := m28_1WaitSpill(t, node.swarm, fx.v1Hex)
	m28_1TouchSpill(t, spillPath)
	spillAllocated, spillApparent := m28_1SpillSizes(t, spillPath)

	live := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 0)
	if live == nil {
		t.Fatal("m28.1: stream vanished")
	}
	perFile := fsutil.AllocatedDirBytes(live.cacheDir)
	if perFile == 0 {
		t.Fatal("m28.1: per-file cache reports zero bytes")
	}

	// Budget above the allocated total: nothing may be evicted, even though the sparse
	// spill's apparent size is far above the budget. This is the allocated-vs-apparent proof.
	if _, evicted, err := node.swarm.CleanStreamCache(ctx, 0, perFile+spillAllocated+1); err != nil {
		t.Fatalf("m28.1: clean (allocated budget): %v", err)
	} else if evicted != 0 {
		t.Fatalf("m28.1: sparse spill apparent size (%d) inflated the budget; evicted %d", spillApparent, evicted)
	}
	if node.swarm.lookupDebridStreamByHash(fx.v1Hex, 0) == nil {
		t.Fatal("m28.1: live stream evicted under an allocated-aware budget")
	}

	// Budget one byte below per-file + allocated spill: the spill must be what pushes the
	// total over, so this evicts. Without spill accounting the total would fit.
	reclaimed, evicted, err := node.swarm.CleanStreamCache(ctx, 0, perFile+spillAllocated-1)
	if err != nil {
		t.Fatalf("m28.1: clean (tight budget): %v", err)
	}
	if evicted == 0 {
		t.Fatal("m28.1: Debrid spill bytes were not counted against the cache budget")
	}
	if reclaimed == 0 {
		t.Fatal("m28.1: eviction reclaimed zero bytes")
	}
	if _, err := os.Stat(filepath.Dir(spillPath)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("m28.1: eviction left the swarm directory behind (%v)", err)
	}
}

func TestM28_1SpillNeverEvictedWhileActive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-1-active", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 512*1024 + 7},
	)
	stream := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitTransfer(t, node.swarm, stream.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second)
	spillPath := m28_1WaitSpill(t, node.swarm, fx.v1Hex)

	live := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 0)
	if live == nil {
		t.Fatal("m28.1: stream vanished")
	}
	reader, _, err := live.OpenReader(ctx)
	if err != nil {
		t.Fatalf("m28.1: open reader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	// Aggressive TTL and budget: an active reader must still protect its stream and the
	// swarm's spill file.
	if _, evicted, err := node.swarm.CleanStreamCache(ctx, time.Nanosecond, 1); err != nil {
		t.Fatalf("m28.1: clean: %v", err)
	} else if evicted != 0 {
		t.Fatalf("m28.1: active stream evicted (evicted=%d)", evicted)
	}
	if _, err := os.Stat(spillPath); err != nil {
		t.Fatalf("m28.1: spill of a live swarm was reclaimed: %v", err)
	}
}

func TestM28_1CacheBudgetReclaimDropsSpillIdempotently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-1-reclaim", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 512*1024 + 7},
	)
	stream := m28Open(t, ctx, node.swarm, fx, 0)
	m28WaitTransfer(t, node.swarm, stream.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second)
	spillPath := m28_1WaitSpill(t, node.swarm, fx.v1Hex)

	// A failed stream detaches from the swarm (M28.2), leaving a dead swarm with no
	// streams and a spill file nobody can serve.
	live := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 0)
	if live == nil {
		t.Fatal("m28.1: stream vanished")
	}
	live.fail(errors.New("m28.1 synthetic failure"))

	reclaimed, _, err := node.swarm.CleanStreamCache(ctx, 0, 0)
	if err != nil {
		t.Fatalf("m28.1: clean: %v", err)
	}
	if reclaimed == 0 {
		t.Fatal("m28.1: dead swarm's spill was not reclaimed")
	}
	if _, err := os.Stat(filepath.Dir(spillPath)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("m28.1: dead swarm directory survived reclamation (%v)", err)
	}
	again, evicted, err := node.swarm.CleanStreamCache(ctx, 0, 0)
	if err != nil {
		t.Fatalf("m28.1: second clean: %v", err)
	}
	if again != 0 || evicted != 0 {
		t.Fatalf("m28.1: reclamation is not idempotent (bytes=%d evicted=%d)", again, evicted)
	}
	if stream.TransferID == "" {
		t.Fatal("m28.1: unexpected empty transfer id")
	}
}
