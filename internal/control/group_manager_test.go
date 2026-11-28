package control

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

func TestGroupManagerRejectsTamperedWrongEpochAndBadSignature(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	id, err := ppcrypto.GenerateIdentity("validator-node", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := storage.NewRepository(db)

	h, err := NewHost(ctx, id, HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/quic-v1", "/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()

	gm, err := NewGroupManager(ctx, h, repo, GroupManagerConfig{
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewGroupManager: %v", err)
	}
	defer func() { _ = gm.Close() }()

	summary, err := gm.CreateGroup(ctx, "Security Test", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	group, err := repo.GetGroup(ctx, summary.GroupId)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}

	makeValidEvent := func(payload string) *pbv1.GroupEvent {
		ev := &pbv1.GroupEvent{
			GroupId:   group.GroupID,
			KeyEpoch:  group.KeyEpoch,
			Timestamp: now.Unix(),
			EventType: "TEST_NOTE",
			Payload:   []byte(payload),
		}
		if err := id.SignGroupEvent(ev); err != nil {
			t.Fatalf("SignGroupEvent: %v", err)
		}
		return ev
	}

	baselineCount, err := repo.CountGroupEvents(ctx, group.GroupID)
	if err != nil {
		t.Fatalf("CountGroupEvents: %v", err)
	}

	// 1. Tampered ciphertext must be rejected.
	ev1 := makeValidEvent("tampered-ciphertext")
	ev1Bytes, _ := ppcrypto.MarshalDeterministic(ev1)
	tamperedEnv, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, ev1Bytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope: %v", err)
	}
	tamperedEnv.Ciphertext[0] ^= 0xFF
	if _, err := gm.IngestEnvelope(ctx, group.GroupID, tamperedEnv, ""); err == nil {
		t.Fatal("expected tampered ciphertext envelope to be rejected")
	}

	// 2. Wrong key_epoch (even validly sealed with current GroupSecret) must be rejected.
	evWrongEpoch := makeValidEvent("wrong-epoch")
	evWrongEpoch.KeyEpoch = group.KeyEpoch + 1
	_ = id.SignGroupEvent(evWrongEpoch)
	evWrongEpochBytes, _ := ppcrypto.MarshalDeterministic(evWrongEpoch)
	wrongEpochEnv, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch+1, group.GroupSecret, evWrongEpochBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope wrong epoch: %v", err)
	}
	if _, err := gm.IngestEnvelope(ctx, group.GroupID, wrongEpochEnv, ""); err == nil {
		t.Fatal("expected wrong key_epoch envelope to be rejected")
	}

	// 3. Valid envelope carrying an event with corrupted Ed25519 signature must be rejected.
	badSigEv := makeValidEvent("bad-sig")
	badSigEv.Signature[0] ^= 0xAA
	badSigBytes, _ := ppcrypto.MarshalDeterministic(badSigEv)
	badSigEnv, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, badSigBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope bad sig: %v", err)
	}
	if _, err := gm.IngestEnvelope(ctx, group.GroupID, badSigEnv, ""); err == nil {
		t.Fatal("expected invalid GroupEvent signature to be rejected")
	}

	// 4. Valid envelope carrying an event with tampered payload (event_id mismatch) must be rejected.
	tamperedEv := proto.Clone(makeValidEvent("original")).(*pbv1.GroupEvent)
	tamperedEv.Payload = []byte("mutated")
	tamperedEvBytes, _ := ppcrypto.MarshalDeterministic(tamperedEv)
	tamperedEvEnv, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, tamperedEvBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope tampered event: %v", err)
	}
	if _, err := gm.IngestEnvelope(ctx, group.GroupID, tamperedEvEnv, ""); err == nil {
		t.Fatal("expected tampered GroupEvent payload to be rejected")
	}

	afterCount, err := repo.CountGroupEvents(ctx, group.GroupID)
	if err != nil {
		t.Fatalf("CountGroupEvents after rejections: %v", err)
	}
	if afterCount != baselineCount {
		t.Fatalf("SQLite event count mutated by rejected messages: got %d, want %d", afterCount, baselineCount)
	}
}

func TestRendezvousKeyTopicRollover(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	var (
		clockMu sync.Mutex
		now     = time.Date(2026, 11, 28, 23, 59, 0, 0, time.UTC)
	)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	id, err := ppcrypto.GenerateIdentity("rotator", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := storage.NewRepository(db)

	h, err := NewHost(ctx, id, HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/quic-v1", "/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()

	gm, err := NewGroupManager(ctx, h, repo, GroupManagerConfig{Clock: getNow})
	if err != nil {
		t.Fatalf("NewGroupManager: %v", err)
	}
	defer func() { _ = gm.Close() }()

	summary, err := gm.CreateGroup(ctx, "Rotating Topic", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	topicDay1, ok := gm.ActiveTopicName(summary.GroupId)
	if !ok {
		t.Fatal("expected active topic on day 1")
	}

	// Advance clock across UTC midnight boundary.
	clockMu.Lock()
	now = now.Add(2 * time.Minute)
	clockMu.Unlock()

	if err := gm.CheckTopicRotation(ctx); err != nil {
		t.Fatalf("CheckTopicRotation: %v", err)
	}

	topicDay2, ok := gm.ActiveTopicName(summary.GroupId)
	if !ok {
		t.Fatal("expected active topic on day 2")
	}
	if topicDay1 == topicDay2 {
		t.Fatalf("expected GossipSub topic to rotate across UTC day boundary, remained %q", topicDay1)
	}
}

func TestPrivatePEXSigningAndDecoding(t *testing.T) {
	ctx := context.Background()
	id, err := ppcrypto.GenerateIdentity("pex-node", time.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	h, err := NewHost(ctx, id, HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()

	infoHash := make([]byte, 32)
	for i := range infoHash {
		infoHash[i] = byte(i + 1)
	}
	ann := &pbv1.PrivatePEXAnnouncement{
		GroupId:      "group-pex-1",
		InfoHashV2:   infoHash,
		Libp2PPeerId: h.PeerID().String(),
		DirectAddrs:  []string{"127.0.0.1:42000"},
		IsSeeder:     true,
		Timestamp:    time.Now().UTC().Unix(),
	}
	if err := id.SignPrivatePEXAnnouncement(ann); err != nil {
		t.Fatalf("SignPrivatePEXAnnouncement: %v", err)
	}

	wire, err := EncodePrivatePEXPlaintext(ann)
	if err != nil {
		t.Fatalf("EncodePrivatePEXPlaintext: %v", err)
	}
	decoded, err := DecodePrivatePEXPlaintext(wire)
	if err != nil {
		t.Fatalf("DecodePrivatePEXPlaintext: %v", err)
	}
	if decoded.GroupId != ann.GroupId || decoded.Libp2PPeerId != ann.Libp2PPeerId || !decoded.IsSeeder {
		t.Fatalf("decoded PrivatePEX mismatch: %+v", decoded)
	}

	// Tampered direct_addrs must fail signature verification.
	tampered := &pbv1.PrivatePEXAnnouncement{
		GroupId:      ann.GroupId,
		InfoHashV2:   ann.InfoHashV2,
		Libp2PPeerId: ann.Libp2PPeerId,
		DirectAddrs:  []string{"127.0.0.1:6666"},
		IsSeeder:     ann.IsSeeder,
		Timestamp:    ann.Timestamp,
		Signature:    ann.Signature,
	}
	tamperedWire, err := EncodePrivatePEXPlaintext(tampered)
	if err != nil {
		t.Fatalf("EncodePrivatePEXPlaintext tampered: %v", err)
	}
	if _, err := DecodePrivatePEXPlaintext(tamperedWire); err == nil {
		t.Fatal("expected DecodePrivatePEXPlaintext to reject tampered announcement")
	}
}

func TestManifestPublishPolicyRejectionInIngestEnvelope(t *testing.T) {
	ctx := context.Background()
	id, err := ppcrypto.GenerateIdentity("policy-node", time.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "policy.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := storage.NewRepository(db)

	h, err := NewHost(ctx, id, HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()

	gm, err := NewGroupManager(ctx, h, repo, GroupManagerConfig{})
	if err != nil {
		t.Fatalf("NewGroupManager: %v", err)
	}
	defer func() { _ = gm.Close() }()

	// Private group with allow_public_swarm_bridge = false (default).
	summary, err := gm.CreateGroup(ctx, "Locked Private Group", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupRec, err := repo.GetGroup(ctx, summary.GroupId)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}

	infoHash := make([]byte, 32)
	infoHash[0] = 0xAA
	badManifest := &pbv1.ContentManifest{
		InfoHashV2:      infoHash,
		PieceLength:     16384,
		Title:           "unauthorized-hybrid",
		TotalSizeBytes:  1024,
		CreatedAt:       time.Now().UTC().Unix(),
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		Files: []*pbv1.FileEntry{{
			RelativePath: "leak.txt",
			SizeBytes:    1024,
			PiecesRoot:   infoHash,
		}},
	}
	if err := id.SignContentManifest(badManifest); err != nil {
		t.Fatalf("SignContentManifest: %v", err)
	}
	manifestBytes, err := ppcrypto.MarshalDeterministic(badManifest)
	if err != nil {
		t.Fatalf("MarshalDeterministic manifest: %v", err)
	}

	ev := &pbv1.GroupEvent{
		GroupId:   summary.GroupId,
		KeyEpoch:  groupRec.KeyEpoch,
		Timestamp: time.Now().UTC().Unix(),
		EventType: "MANIFEST_PUBLISH",
		Payload:   manifestBytes,
	}
	if err := id.SignGroupEvent(ev); err != nil {
		t.Fatalf("SignGroupEvent: %v", err)
	}
	evBytes, err := ppcrypto.MarshalDeterministic(ev)
	if err != nil {
		t.Fatalf("MarshalDeterministic event: %v", err)
	}
	env, err := ppcrypto.SealGroupEnvelope(groupRec.GroupID, groupRec.KeyEpoch, groupRec.GroupSecret, evBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope: %v", err)
	}

	if _, err := gm.IngestEnvelope(ctx, groupRec.GroupID, env, ""); err == nil {
		t.Fatal("expected IngestEnvelope to reject HYBRID_RECIPROCAL manifest in locked private group")
	}

	manifests, err := repo.ListCatalogManifests(ctx, groupRec.GroupID)
	if err != nil {
		t.Fatalf("ListCatalogManifests: %v", err)
	}
	if len(manifests) != 0 {
		t.Fatalf("expected 0 catalog manifests after policy rejection, got %d", len(manifests))
	}
}
