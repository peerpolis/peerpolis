package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/indexer"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestDedupStore_CrossGroupReuseRefCountingAndIsolation(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	poolDir := filepath.Join(tmp, "group_pool")
	srcDir := filepath.Join(tmp, "src")
	if err := os.MkdirAll(srcDir, 0o750); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}

	// Create a 48 KiB file (3 BEP 52 blocks of 16 KiB).
	payload := make([]byte, 48*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	srcFile := filepath.Join(srcDir, "shared-asset.bin")
	if err := os.WriteFile(srcFile, payload, 0o600); err != nil {
		t.Fatalf("write srcFile: %v", err)
	}

	id, err := ppcrypto.GenerateIdentity("dedup-node", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	// Index the same file with TWO different piece lengths (16 KiB in Group 1, 32 KiB in Group 2).
	// BEP 52 guarantees identical per-file pieces_root regardless of piece_length!
	idx1, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       srcFile,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath 1: %v", err)
	}
	idx2, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       srcFile,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PieceLength:     32 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath 2: %v", err)
	}

	root1 := idx1.Manifest.Files[0].PiecesRoot
	root2 := idx2.Manifest.Files[0].PiecesRoot
	if !bytes.Equal(root1, root2) {
		t.Fatalf("expected identical BEP 52 pieces_root across different piece lengths")
	}

	store, err := NewDedupStore(poolDir)
	if err != nil {
		t.Fatalf("NewDedupStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	// Open torrent 1 (Group 1, 16 KiB pieces) and write all pieces.
	info1, err := idx1.MetaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("UnmarshalInfo 1: %v", err)
	}
	client1 := store.ClientForSwarm("lease:group1:" + idx1.InfoHashV2.HexString())
	tor1, err := client1.OpenTorrent(ctx, &info1, idx1.MetaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("OpenTorrent 1: %v", err)
	}

	for i := 0; i < info1.NumPieces(); i++ {
		p := info1.Piece(i)
		pi := tor1.Piece(p)
		start := p.Offset()
		end := start + p.Length()
		if _, err := pi.WriteAt(payload[start:end], 0); err != nil {
			t.Fatalf("WriteAt piece %d: %v", i, err)
		}
		if err := pi.MarkComplete(); err != nil {
			t.Fatalf("MarkComplete piece %d: %v", i, err)
		}
	}

	// Open torrent 2 (Group 2, 32 KiB pieces): MUST immediately observe 100% completion from DedupStore!
	info2, err := idx2.MetaInfo.UnmarshalInfo()
	if err != nil {
		t.Fatalf("UnmarshalInfo 2: %v", err)
	}
	client2 := store.ClientForSwarm("lease:group2:" + idx2.InfoHashV2.HexString())
	tor2, err := client2.OpenTorrent(ctx, &info2, idx2.MetaInfo.HashInfoBytes())
	if err != nil {
		t.Fatalf("OpenTorrent 2: %v", err)
	}

	if rc := store.RefCount(root1); rc != 2 {
		t.Fatalf("expected RefCount=2 across Group 1 and Group 2, got %d", rc)
	}

	for i := 0; i < info2.NumPieces(); i++ {
		p := info2.Piece(i)
		pi := tor2.Piece(p)
		comp := pi.Completion()
		if !comp.Ok || !comp.Complete {
			t.Fatalf("Group 2 piece %d expected instant dedup completion, got %+v", i, comp)
		}
		buf := make([]byte, p.Length())
		if _, err := pi.ReadAt(buf, 0); err != nil {
			t.Fatalf("Group 2 ReadAt piece %d: %v", i, err)
		}
		if !bytes.Equal(buf, payload[p.Offset():p.Offset()+p.Length()]) {
			t.Fatalf("Group 2 piece %d bytes mismatch", i)
		}
	}

	// Concurrent reads across both torrents under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := info2.Piece(idx % info2.NumPieces())
			buf := make([]byte, p.Length())
			if _, rerr := tor2.Piece(p).ReadAt(buf, 0); rerr != nil {
				t.Errorf("concurrent ReadAt failed: %v", rerr)
			}
		}(g)
	}
	wg.Wait()

	// Evict Group 1: close tor1 and release Group 1 holder -> blob MUST survive because Group 2 holds ref!
	_ = tor1.Close()
	if delCount, err := store.ReleaseHolder("lease:group1:" + idx1.InfoHashV2.HexString()); err != nil || delCount != 0 {
		t.Fatalf("expected 0 blobs deleted while Group 2 holds ref, got del=%d err=%v", delCount, err)
	}
	if rc := store.RefCount(root1); rc != 1 {
		t.Fatalf("expected RefCount=1 after Group 1 release, got %d", rc)
	}
	blobPath, err := store.BlobPath(root1)
	if err != nil {
		t.Fatalf("BlobPath: %v", err)
	}
	if _, err := os.Stat(blobPath); err != nil {
		t.Fatalf("expected dedup blob to remain intact for Group 2: %v", err)
	}

	// Verify ReadBlockFromDisk still returns exact bytes for Group 2 audits.
	blk2, err := store.ReadBlockFromDisk(root1, 2)
	if err != nil {
		t.Fatalf("ReadBlockFromDisk block 2: %v", err)
	}
	if !bytes.Equal(blk2, payload[32*1024:48*1024]) {
		t.Fatalf("ReadBlockFromDisk block 2 mismatch")
	}

	// Now release Group 2 -> ref-count drops to 0 and .blob file is cleanly unlinked.
	_ = tor2.Close()
	if delCount, err := store.ReleaseHolder("lease:group2:" + idx2.InfoHashV2.HexString()); err != nil || delCount != 1 {
		t.Fatalf("expected 1 blob deleted after final holder release, got del=%d err=%v", delCount, err)
	}
	if _, err := os.Stat(blobPath); !os.IsNotExist(err) {
		t.Fatalf("expected unreferenced blob removed from disk, stat err=%v", err)
	}

	// Verify ShareMount read-only sources are NEVER deleted even when all pool holders release.
	if err := store.RegisterReadOnlySource(root1, srcFile, int64(len(payload))); err != nil {
		t.Fatalf("RegisterReadOnlySource: %v", err)
	}
	if _, err := store.AcquireRef("lease:group3:abc", root1, int64(len(payload))); err != nil {
		t.Fatalf("AcquireRef: %v", err)
	}
	if del, err := store.ReleaseRef("lease:group3:abc", root1); err != nil || del {
		t.Fatalf("expected ShareMount never deleted on ReleaseRef, got del=%v err=%v", del, err)
	}
	if _, err := os.Stat(srcFile); err != nil {
		t.Fatalf("ShareMount file was unexpectedly removed: %v", err)
	}
}
