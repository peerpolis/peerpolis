package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/contract"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type stubChannelSwarmBridge struct {
	identity    *ppcrypto.Identity
	indexCalls  int
	ensureCalls int
	lastDestDir string
}

func (s *stubChannelSwarmBridge) IndexAndSeedForChannel(_ context.Context, req ChannelIndexRequest) (*pbv1.ContentManifest, error) {
	s.indexCalls++
	sum := sha256.Sum256([]byte(req.LocalPath + "|" + req.SwarmVisibility.String()))
	m := &pbv1.ContentManifest{
		InfoHashV2:           sum[:],
		PieceLength:          16384,
		Title:                req.Title,
		IsDirectory:          false,
		RequestProactiveSeed: req.RequestProactiveSeed,
		TotalSizeBytes:       128,
		Files: []*pbv1.FileEntry{
			{
				RelativePath: filepath.Base(req.LocalPath),
				SizeBytes:    128,
				PiecesRoot:   sum[:],
				MimeType:     "audio/flac",
				Tags:         map[string]string{"artist": "Miles Davis", "title": "So What"},
			},
		},
		CreatedAt:       req.CreatedAt,
		SwarmVisibility: req.SwarmVisibility,
	}
	if err := s.identity.SignContentManifest(m); err != nil {
		return nil, err
	}
	return m, nil
}

func (s *stubChannelSwarmBridge) EnsureChannelSwarm(_ context.Context, _ string, _ *pbv1.ContentManifest, destDir string) error {
	s.ensureCalls++
	s.lastDestDir = destDir
	return nil
}

func startChannelUnitNode(t *testing.T, name string) (*ppcrypto.Identity, *storage.Repository, *GroupManager, *ChannelManager, *search.LocalFTSIndex, *stubChannelSwarmBridge) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()

	id, err := ppcrypto.GenerateIdentity(name, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity %s: %v", name, err)
	}
	db, err := storage.Open(ctx, filepath.Join(dir, "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open %s: %v", name, err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	repo := storage.NewRepository(db)
	searchIdx, err := search.NewLocalFTSIndex(repo)
	if err != nil {
		t.Fatalf("NewLocalFTSIndex: %v", err)
	}

	h, err := NewHost(ctx, id, HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
		EnableMDNS:  false,
		EnableDHT:   false,
		EnableNAT:   false,
	})
	if err != nil {
		t.Fatalf("NewHost %s: %v", name, err)
	}
	t.Cleanup(func() { _ = h.Close() })

	gm, err := NewGroupManager(ctx, h, repo, GroupManagerConfig{AutoEnsureSelfGroup: false})
	if err != nil {
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}
	t.Cleanup(func() { _ = gm.Close() })
	gm.SetCatalogIndexer(searchIdx)

	bridge := &stubChannelSwarmBridge{identity: id}
	cm, err := NewChannelManager(gm, repo, ChannelManagerConfig{
		GroupPoolDir: filepath.Join(dir, "group_pool"),
		Swarm:        bridge,
	})
	if err != nil {
		t.Fatalf("NewChannelManager %s: %v", name, err)
	}

	return id, repo, gm, cm, searchIdx, bridge
}

func TestChannelCryptoSigningAndAuthorization(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	idA, err := ppcrypto.GenerateIdentity("alice", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity A: %v", err)
	}
	idB, err := ppcrypto.GenerateIdentity("bob", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity B: %v", err)
	}
	idC, err := ppcrypto.GenerateIdentity("carol", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity C: %v", err)
	}

	chID, err := ppcrypto.GenerateChannelID()
	if err != nil {
		t.Fatalf("GenerateChannelID: %v", err)
	}
	ch := &pbv1.Channel{
		ChannelId:         chID,
		Name:              "Jazz Collective",
		Description:       "Curated modal jazz releases",
		BoundGroupIds:     []string{"grp-1"},
		MaintainerPubKeys: [][]byte{idA.UserPublicKey(), idB.UserPublicKey()},
		Version:           1,
	}
	if err := idA.SignChannel(ch); err != nil {
		t.Fatalf("SignChannel: %v", err)
	}
	if err := ppcrypto.VerifyChannel(idA.UserPublicKey(), ch); err != nil {
		t.Fatalf("VerifyChannel valid: %v", err)
	}

	// Tampered channel name must fail verification.
	tamperedCh := &pbv1.Channel{
		ChannelId:         ch.ChannelId,
		Name:              "Hijacked Name",
		Description:       ch.Description,
		BoundGroupIds:     ch.BoundGroupIds,
		MaintainerPubKeys: ch.MaintainerPubKeys,
		Version:           ch.Version,
		Signature:         ch.Signature,
	}
	if err := ppcrypto.VerifyChannel(idA.UserPublicKey(), tamperedCh); err == nil {
		t.Fatal("expected tampered channel verification to fail")
	}

	// Co-maintainer B signs a valid release.
	manifestB := &pbv1.ContentManifest{
		InfoHashV2:      bytes.Repeat([]byte{0x44}, 32),
		PieceLength:     16384,
		Title:           "Blue Train",
		TotalSizeBytes:  512,
		CreatedAt:       now.Unix(),
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	if err := idB.SignContentManifest(manifestB); err != nil {
		t.Fatalf("SignContentManifest B: %v", err)
	}
	relB := &pbv1.ChannelReleaseEvent{
		ChannelId:      ch.ChannelId,
		SequenceNumber: 1,
		Manifest:       manifestB,
		ReleaseNotes:   "First release from co-maintainer B",
		PublishedAt:    now.Unix(),
	}
	if err := idB.SignChannelRelease(relB); err != nil {
		t.Fatalf("SignChannelRelease B: %v", err)
	}
	if err := ppcrypto.VerifyChannelRelease(relB, ch); err != nil {
		t.Fatalf("VerifyChannelRelease co-maintainer B failed: %v", err)
	}

	// Tampered release notes must fail verification.
	relBTampered := &pbv1.ChannelReleaseEvent{
		ReleaseId:           relB.ReleaseId,
		ChannelId:           relB.ChannelId,
		SequenceNumber:      relB.SequenceNumber,
		Manifest:            relB.Manifest,
		ReleaseNotes:        "Tampered notes",
		PublishedAt:         relB.PublishedAt,
		MaintainerPubKey:    relB.MaintainerPubKey,
		MaintainerSignature: relB.MaintainerSignature,
	}
	if err := ppcrypto.VerifyChannelRelease(relBTampered, ch); err == nil {
		t.Fatal("expected tampered release verification to fail")
	}

	// Unauthorized non-maintainer C signing a release must be rejected.
	manifestC := &pbv1.ContentManifest{
		InfoHashV2:      bytes.Repeat([]byte{0x55}, 32),
		PieceLength:     16384,
		Title:           "Unauthorized Spam",
		TotalSizeBytes:  64,
		CreatedAt:       now.Unix(),
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	if err := idC.SignContentManifest(manifestC); err != nil {
		t.Fatalf("SignContentManifest C: %v", err)
	}
	relC := &pbv1.ChannelReleaseEvent{
		ChannelId:      ch.ChannelId,
		SequenceNumber: 2,
		Manifest:       manifestC,
		ReleaseNotes:   "Spoofed release",
		PublishedAt:    now.Unix(),
	}
	if err := idC.SignChannelRelease(relC); err != nil {
		t.Fatalf("SignChannelRelease C: %v", err)
	}
	if err := ppcrypto.VerifyChannelRelease(relC, ch); err == nil {
		t.Fatal("expected unauthorized non-maintainer C release to be rejected")
	}
}

func TestChannelPublishEnforcesGovernanceLockAcrossAllBoundGroups(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, repo, gm, cm, _, bridge := startChannelUnitNode(t, "publisher")

	// Group 1 allows HYBRID_RECIPROCAL; Group 2 is strictly locked to ISOLATED (allow_public_swarm_bridge=false).
	gOpen, err := gm.CreateGroupWithPolicy(
		ctx, "Open Jazz", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0,
		true, pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	)
	if err != nil {
		t.Fatalf("CreateGroupWithPolicy open: %v", err)
	}
	gLocked, err := gm.CreateGroupWithPolicy(
		ctx, "Locked Studio", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0,
		false, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	)
	if err != nil {
		t.Fatalf("CreateGroupWithPolicy locked: %v", err)
	}

	ch, err := cm.CreateChannel(ctx, "Multi-Group Feed", []string{gOpen.GroupId, gLocked.GroupId}, nil)
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}

	releaseFile := filepath.Join(t.TempDir(), "track.flac")
	if err := os.WriteFile(releaseFile, []byte("synthetic-audio-bytes"), 0o644); err != nil {
		t.Fatalf("write release file: %v", err)
	}

	// Explicitly requesting HYBRID_RECIPROCAL must fail because gLocked has allow_public_swarm_bridge=false.
	_, err = cm.PublishRelease(
		ctx, ch.ChannelId, releaseFile, "attempt hybrid leak", false,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
	)
	if !errors.Is(err, contract.ErrPublicSwarmBridgeDisabled) {
		t.Fatalf("expected ErrPublicSwarmBridgeDisabled, got: %v", err)
	}
	if bridge.indexCalls != 0 {
		t.Fatalf("SwarmEngine.IndexAndSeed should not be called on rejected visibility (calls=%d)", bridge.indexCalls)
	}
	releases, err := repo.ListChannelReleases(ctx, ch.ChannelId, 0)
	if err != nil {
		t.Fatalf("ListChannelReleases: %v", err)
	}
	if len(releases) != 0 {
		t.Fatalf("expected 0 releases persisted after policy rejection, got %d", len(releases))
	}

	// Publishing with UNSPECIFIED resolves safely to ISOLATED across the mixed pair and succeeds.
	rel, err := cm.PublishRelease(
		ctx, ch.ChannelId, releaseFile, "safe isolated release", false,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED,
	)
	if err != nil {
		t.Fatalf("PublishRelease safe fallback: %v", err)
	}
	if rel.Manifest.SwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		t.Fatalf("resolved visibility = %s, want ISOLATED", rel.Manifest.SwarmVisibility)
	}
	if rel.SequenceNumber != 1 {
		t.Fatalf("sequence_number = %d, want 1", rel.SequenceNumber)
	}
}

func TestInboundChannelReleaseRejectsUnauthorizedAndNonMonotonic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	idA, repoA, gmA, cmA, searchA, bridgeA := startChannelUnitNode(t, "node-a")
	idRogue, err := ppcrypto.GenerateIdentity("rogue", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity rogue: %v", err)
	}

	g, err := gmA.CreateGroup(ctx, "Private Circle", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	ch, err := cmA.CreateChannel(ctx, "Band Feed", []string{g.GroupId}, nil)
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	if err := cmA.SetSubscription(ctx, ch.ChannelId, true, true); err != nil {
		t.Fatalf("SetSubscription: %v", err)
	}

	// 1. Rogue user crafts and signs a valid GroupEvent containing a CHANNEL_RELEASE with rogue's key.
	groupRec, err := repoA.GetGroup(ctx, g.GroupId)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	rogueManifest := &pbv1.ContentManifest{
		InfoHashV2:      bytes.Repeat([]byte{0x99}, 32),
		PieceLength:     16384,
		Title:           "Rogue Drop",
		TotalSizeBytes:  100,
		Files:           []*pbv1.FileEntry{{RelativePath: "rogue.mp3", SizeBytes: 100, PiecesRoot: bytes.Repeat([]byte{0x98}, 32)}},
		CreatedAt:       time.Now().UTC().Unix(),
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	if err := idRogue.SignContentManifest(rogueManifest); err != nil {
		t.Fatalf("SignContentManifest rogue: %v", err)
	}
	rogueRel := &pbv1.ChannelReleaseEvent{
		ChannelId:      ch.ChannelId,
		SequenceNumber: 1,
		Manifest:       rogueManifest,
		ReleaseNotes:   "unauthorized",
		PublishedAt:    time.Now().UTC().Unix(),
	}
	if err := idRogue.SignChannelRelease(rogueRel); err != nil {
		t.Fatalf("SignChannelRelease rogue: %v", err)
	}
	roguePayload, err := ppcrypto.MarshalDeterministic(rogueRel)
	if err != nil {
		t.Fatalf("marshal rogue release: %v", err)
	}
	rogueEv := &pbv1.GroupEvent{
		GroupId:   g.GroupId,
		KeyEpoch:  groupRec.KeyEpoch,
		Timestamp: time.Now().UTC().Unix(),
		EventType: "CHANNEL_RELEASE",
		Payload:   roguePayload,
	}
	if err := idRogue.SignGroupEvent(rogueEv); err != nil {
		t.Fatalf("SignGroupEvent rogue: %v", err)
	}
	rogueEvBytes, _ := ppcrypto.MarshalDeterministic(rogueEv)
	rogueEnv, err := ppcrypto.SealGroupEnvelope(g.GroupId, groupRec.KeyEpoch, groupRec.GroupSecret, rogueEvBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope rogue: %v", err)
	}

	if _, err := gmA.IngestEnvelope(ctx, g.GroupId, rogueEnv, ""); err == nil {
		t.Fatal("expected unauthorized CHANNEL_RELEASE to be rejected")
	}
	if bridgeA.ensureCalls != 0 {
		t.Fatalf("SwarmEngine must not be invoked for rejected release (calls=%d)", bridgeA.ensureCalls)
	}
	hits, err := searchA.Query(ctx, search.SearchRequest{Query: "rogue"})
	if err != nil || len(hits) != 0 {
		t.Fatalf("rejected release must not enter FTS5 catalog (hits=%d, err=%v)", len(hits), err)
	}

	// 2. Publish legitimate seq=1, then attempt replay with non-monotonic seq=1 (different release_id).
	sampleFile := filepath.Join(t.TempDir(), "legit.flac")
	if err := os.WriteFile(sampleFile, []byte("legit-bytes"), 0o644); err != nil {
		t.Fatalf("write sample: %v", err)
	}
	if _, err := cmA.PublishRelease(ctx, ch.ChannelId, sampleFile, "v1", false, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED); err != nil {
		t.Fatalf("PublishRelease v1: %v", err)
	}

	dupSeqManifest := &pbv1.ContentManifest{
		InfoHashV2:      bytes.Repeat([]byte{0x77}, 32),
		PieceLength:     16384,
		Title:           "Downgrade",
		TotalSizeBytes:  64,
		CreatedAt:       time.Now().UTC().Unix() + 1,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	if err := idA.SignContentManifest(dupSeqManifest); err != nil {
		t.Fatalf("SignContentManifest dupSeq: %v", err)
	}
	dupSeqRel := &pbv1.ChannelReleaseEvent{
		ChannelId:      ch.ChannelId,
		SequenceNumber: 1, // non-monotonic!
		Manifest:       dupSeqManifest,
		ReleaseNotes:   "reused sequence",
		PublishedAt:    time.Now().UTC().Unix() + 1,
	}
	if err := idA.SignChannelRelease(dupSeqRel); err != nil {
		t.Fatalf("SignChannelRelease dupSeq: %v", err)
	}
	dupPayload, _ := ppcrypto.MarshalDeterministic(dupSeqRel)
	if _, err := gmA.PublishEvent(ctx, g.GroupId, "CHANNEL_RELEASE", dupPayload); err == nil {
		t.Fatal("expected non-monotonic sequence_number=1 release to be rejected")
	}

	// 3. Verify MANIFEST_REVOKE removes files from FTS5 catalog.
	beforeHits, err := searchA.Query(ctx, search.SearchRequest{Query: "Miles Davis"})
	if err != nil || len(beforeHits) != 1 {
		t.Fatalf("expected 1 hit before revoke, got %d (err=%v)", len(beforeHits), err)
	}
	if _, err := gmA.RevokeManifest(ctx, g.GroupId, beforeHits[0].ManifestID); err != nil {
		t.Fatalf("RevokeManifest: %v", err)
	}
	afterHits, err := searchA.Query(ctx, search.SearchRequest{Query: "Miles Davis"})
	if err != nil || len(afterHits) != 0 {
		t.Fatalf("expected 0 hits after MANIFEST_REVOKE, got %d (err=%v)", len(afterHits), err)
	}
}

func TestChannelReleaseConcurrentIngestIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	idA, repoA, gmA, cmA, _, _ := startChannelUnitNode(t, "concurrent-node-a")

	g, err := gmA.CreateGroup(ctx, "Concurrent Release Group", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	createdCh, err := cmA.CreateChannel(ctx, "Concurrent Channel", []string{g.GroupId}, nil)
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}

	var hookCalls atomic.Int32
	gmA.SetChannelReleaseHook(func(_ context.Context, _ string, _ *pbv1.ChannelReleaseEvent) {
		hookCalls.Add(1)
	})

	groupRec, err := repoA.GetGroup(ctx, g.GroupId)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}

	manifest := &pbv1.ContentManifest{
		InfoHashV2:      bytes.Repeat([]byte{0x42}, 32),
		PieceLength:     16384,
		Title:           "Concurrent Drop",
		TotalSizeBytes:  128,
		Files:           []*pbv1.FileEntry{{RelativePath: "track.flac", SizeBytes: 128, PiecesRoot: bytes.Repeat([]byte{0x43}, 32)}},
		CreatedAt:       time.Now().UTC().Unix(),
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	if err := idA.SignContentManifest(manifest); err != nil {
		t.Fatalf("SignContentManifest: %v", err)
	}
	rel := &pbv1.ChannelReleaseEvent{
		ChannelId:      createdCh.ChannelId,
		SequenceNumber: 1,
		Manifest:       manifest,
		ReleaseNotes:   "simultaneous gossipsub + sync delivery",
		PublishedAt:    time.Now().UTC().Unix(),
	}
	if err := idA.SignChannelRelease(rel); err != nil {
		t.Fatalf("SignChannelRelease: %v", err)
	}
	relPayload, err := ppcrypto.MarshalDeterministic(rel)
	if err != nil {
		t.Fatalf("MarshalDeterministic release: %v", err)
	}
	ev := &pbv1.GroupEvent{
		GroupId:   g.GroupId,
		KeyEpoch:  groupRec.KeyEpoch,
		Timestamp: time.Now().UTC().Unix(),
		EventType: "CHANNEL_RELEASE",
		Payload:   relPayload,
	}
	if err := idA.SignGroupEvent(ev); err != nil {
		t.Fatalf("SignGroupEvent: %v", err)
	}
	evBytes, err := ppcrypto.MarshalDeterministic(ev)
	if err != nil {
		t.Fatalf("MarshalDeterministic event: %v", err)
	}
	env, err := ppcrypto.SealGroupEnvelope(g.GroupId, groupRec.KeyEpoch, groupRec.GroupSecret, evBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope: %v", err)
	}

	const workers = 16
	start := make(chan struct{})
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, ierr := gmA.IngestEnvelope(ctx, g.GroupId, env, ""); ierr != nil {
				errCh <- ierr
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)

	for ierr := range errCh {
		t.Fatalf("concurrent IngestEnvelope failed: %v", ierr)
	}
	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("channelReleaseHook called %d times, want exactly 1", got)
	}
	releases, err := repoA.ListChannelReleases(ctx, createdCh.ChannelId, 10)
	if err != nil || len(releases) != 1 || releases[0].Release.SequenceNumber != 1 {
		t.Fatalf("ListChannelReleases: releases=%+v err=%v", releases, err)
	}
}
