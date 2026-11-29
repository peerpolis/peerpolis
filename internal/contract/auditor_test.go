package contract

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type staticBlockReader struct {
	blocks map[uint32][]byte
	delay  time.Duration
}

func (r *staticBlockReader) ReadLocalBlock(_ context.Context, _ string, _ []byte, blockIndex uint32) ([]byte, error) {
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	b, ok := r.blocks[blockIndex]
	if !ok {
		return nil, os.ErrNotExist
	}
	return append([]byte(nil), b...), nil
}

func TestAuditor_ChallengeSuccessFailureAndTimeout(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	idA, err := ppcrypto.GenerateIdentity("node-a", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity A: %v", err)
	}
	idB, err := ppcrypto.GenerateIdentity("node-b", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity B: %v", err)
	}

	privA, _ := libp2pcrypto.UnmarshalEd25519PrivateKey(idA.NodePrivateKey())
	privB, _ := libp2pcrypto.UnmarshalEd25519PrivateKey(idB.NodePrivateKey())
	hostA, err := libp2p.New(libp2p.Identity(privA), libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("libp2p A: %v", err)
	}
	defer func() { _ = hostA.Close() }()

	hostB, err := libp2p.New(libp2p.Identity(privB), libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("libp2p B: %v", err)
	}
	defer func() { _ = hostB.Close() }()

	if err := hostA.Connect(ctx, peer.AddrInfo{ID: hostB.ID(), Addrs: hostB.Addrs()}); err != nil {
		t.Fatalf("connect A->B: %v", err)
	}

	dbA, err := storage.Open(ctx, filepath.Join(t.TempDir(), "a.db"))
	if err != nil {
		t.Fatalf("open dbA: %v", err)
	}
	defer func() { _ = dbA.Close(context.Background()) }()
	repoA := storage.NewRepository(dbA)

	dbB, err := storage.Open(ctx, filepath.Join(t.TempDir(), "b.db"))
	if err != nil {
		t.Fatalf("open dbB: %v", err)
	}
	defer func() { _ = dbB.Close(context.Background()) }()
	repoB := storage.NewRepository(dbB)

	secret, _ := ppcrypto.GenerateGroupSecret()
	groupRec := storage.GroupRecord{
		GroupID: "grp-audit", Name: "Audit", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch: 1, GroupSecret: secret, CreatedAt: now.Unix(),
	}
	for _, repo := range []*storage.Repository{repoA, repoB} {
		_ = repo.CreateGroup(ctx, groupRec)
		_ = repo.UpsertPeer(ctx, storage.PeerRecord{UserID: idA.UserID(), UserPubKey: idA.UserPublicKey(), FirstSeenAt: now.Unix(), LastSeenAt: now.Unix()})
		_ = repo.UpsertPeer(ctx, storage.PeerRecord{UserID: idB.UserID(), UserPubKey: idB.UserPublicKey(), FirstSeenAt: now.Unix(), LastSeenAt: now.Unix()})
	}

	block0 := bytes.Repeat([]byte("A"), AuditBlockSize)
	block1 := bytes.Repeat([]byte("B"), 4096) // partial trailing block
	piecesRoot := sha256.Sum256(append(block0, block1...))

	readerB := &staticBlockReader{
		blocks: map[uint32][]byte{
			0: block0,
			1: block1,
		},
	}

	audA, err := NewAuditor(hostA, idA, repoA, nil, AuditorConfig{Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewAuditor A: %v", err)
	}
	defer audA.Close()

	audB, err := NewAuditor(hostB, idB, repoB, readerB, AuditorConfig{Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewAuditor B: %v", err)
	}
	defer audB.Close()

	// 1. Valid full 16 KiB block challenge succeeds.
	res, err := audA.ChallengePeer(ctx, "grp-audit", hostB.ID(), idB.UserID(), piecesRoot[:], 0, block0)
	if err != nil || !res.Passed {
		t.Fatalf("expected block 0 audit pass, got res=%+v err=%v", res, err)
	}

	// 2. Valid trailing partial block challenge succeeds.
	res, err = audA.ChallengePeer(ctx, "grp-audit", hostB.ID(), idB.UserID(), piecesRoot[:], 1, block1)
	if err != nil || !res.Passed {
		t.Fatalf("expected block 1 audit pass, got res=%+v err=%v", res, err)
	}

	// 3. Corrupted block on B fails proof_hash verification.
	corrupted := append([]byte(nil), block0...)
	corrupted[100] ^= 0xFF
	readerB.blocks[0] = corrupted
	res, err = audA.ChallengePeer(ctx, "grp-audit", hostB.ID(), idB.UserID(), piecesRoot[:], 0, block0)
	if err != nil || res.Passed {
		t.Fatalf("expected corrupted block to fail audit, got res=%+v err=%v", res, err)
	}

	// 4. Deleted block on B fails immediately.
	delete(readerB.blocks, 0)
	res, err = audA.ChallengePeer(ctx, "grp-audit", hostB.ID(), idB.UserID(), piecesRoot[:], 0, block0)
	if err != nil || res.Passed {
		t.Fatalf("expected deleted block to fail audit, got res=%+v err=%v", res, err)
	}

	// 5. Timeout enforcement with short configured timeout (120ms vs 500ms stalled responder).
	hostB.SetStreamHandler(AuditProtocolID, func(s network.Stream) {
		defer func() { _ = s.Close() }()
		time.Sleep(500 * time.Millisecond)
	})
	audFast, err := NewAuditor(hostA, idA, repoA, nil, AuditorConfig{Timeout: 120 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewAuditor fast: %v", err)
	}
	defer audFast.Close()

	res, err = audFast.ChallengePeer(ctx, "grp-audit", hostB.ID(), idB.UserID(), piecesRoot[:], 1, block1)
	if err != nil || res.Passed {
		t.Fatalf("expected stalled responder to fail within timeout, got res=%+v err=%v", res, err)
	}
	if res.Duration > 450*time.Millisecond {
		t.Fatalf("audit timeout took too long: %v", res.Duration)
	}
}
