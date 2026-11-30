package search

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

func TestBloomFilterNormalizationAndNoFalseNegatives(t *testing.T) {
	t.Parallel()

	tokens := NormalizeSearchTokens(`João Gilberto — "Chega de Saudade" (01-Desafinado.flac)!`)
	want := []string{"joao", "gilberto", "chega", "de", "saudade", "01", "desafinado", "flac"}
	if len(tokens) != len(want) {
		t.Fatalf("NormalizeSearchTokens len = %d (%v), want %d (%v)", len(tokens), tokens, len(want), want)
	}
	for i := range want {
		if tokens[i] != want[i] {
			t.Fatalf("token[%d] = %q, want %q", i, tokens[i], want[i])
		}
	}

	const count = 400
	bf := NewBloomFilterForCount(count)
	inserted := make([]string, 0, count+3)
	for i := 0; i < count; i++ {
		tok := fmt.Sprintf("track-%04d", i)
		bf.Add(tok)
		inserted = append(inserted, tok)
	}
	bf.Add("João Gilberto")
	bf.Add("Kind of Blue")
	bf.Add("audio/flac")

	// Zero false negatives guarantee for every inserted token and normalized variant.
	for _, tok := range inserted {
		if !bf.Contains(tok) {
			t.Fatalf("false negative for inserted token %q", tok)
		}
	}
	if !bf.ContainsAll([]string{"joao", "gilberto", "kind", "blue", "flac"}) {
		t.Fatalf("expected ContainsAll to match normalized diacritic & multi-word tokens")
	}
	if bf.Contains("definitely-absent-xyzzy-token-999999") {
		t.Fatalf("unexpected match for absent token")
	}

	// Verify signed BloomFilterSummary round-trip and tamper rejection.
	id, err := ppcrypto.GenerateIdentity("bloom-leaf", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	summary := &pbv1.BloomFilterSummary{
		GroupId:    control.PublicGroupID,
		PeerId:     "12D3KooWExamplePeer",
		Bitset:     append([]byte(nil), bf.Bits...),
		NumBits:    bf.NumBits,
		NumHashes:  bf.NumHashes,
		ItemCount:  bf.ItemCount,
		Generation: 1,
		UpdatedAt:  time.Now().UTC().Unix(),
	}
	if err := id.SignBloomFilterSummary(summary); err != nil {
		t.Fatalf("SignBloomFilterSummary: %v", err)
	}
	if err := ppcrypto.VerifyBloomFilterSummary(id.NodePublicKey(), summary); err != nil {
		t.Fatalf("VerifyBloomFilterSummary: %v", err)
	}

	rebuilt, err := BloomFilterFromSummary(summary)
	if err != nil {
		t.Fatalf("BloomFilterFromSummary: %v", err)
	}
	if !rebuilt.ContainsAll([]string{"joao", "gilberto", "track", "0399"}) {
		t.Fatalf("rebuilt BloomFilter missed expected tokens")
	}

	tampered := proto.Clone(summary).(*pbv1.BloomFilterSummary)
	tampered.Bitset[0] ^= 0xFF
	if err := ppcrypto.VerifyBloomFilterSummary(id.NodePublicKey(), tampered); err == nil {
		t.Fatalf("expected VerifyBloomFilterSummary to reject tampered bitset")
	}
}

func TestQueryDedupCacheLoopPreventionAndBounds(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0).UTC()
	cache := NewQueryDedupCache(3, 30*time.Second)

	if cache.MarkSeen("q1", now) {
		t.Fatalf("first q1 should not be marked seen")
	}
	if !cache.MarkSeen("q1", now.Add(5*time.Second)) {
		t.Fatalf("duplicate q1 within TTL must be detected")
	}

	// Fill beyond capacity (maxEntries = 3) and ensure bounded size.
	_ = cache.MarkSeen("q2", now.Add(6*time.Second))
	_ = cache.MarkSeen("q3", now.Add(7*time.Second))
	_ = cache.MarkSeen("q4", now.Add(8*time.Second))
	if cache.Len() != 3 {
		t.Fatalf("cache Len = %d, want bounded 3", cache.Len())
	}
	// q1 was evicted as oldest, q4 remains seen.
	if !cache.MarkSeen("q4", now.Add(9*time.Second)) {
		t.Fatalf("q4 should still be seen")
	}

	// After TTL elapses, previously seen entries expire and can be accepted again.
	later := now.Add(45 * time.Second)
	if cache.MarkSeen("q4", later) {
		t.Fatalf("q4 should have expired after TTL")
	}
	if cache.Len() != 1 {
		t.Fatalf("cache Len after expiry sweep = %d, want 1", cache.Len())
	}
}

func setupLoopbackRouterNode(t *testing.T, name string, isUltrapeer bool) (*control.Host, *storage.Repository, *LocalFTSIndex, *UltrapeerRouter, *control.GroupManager) {
	t.Helper()
	ctx := context.Background()

	id, err := ppcrypto.GenerateIdentity(name, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity %s: %v", name, err)
	}
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open %s: %v", name, err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	repo := storage.NewRepository(db)
	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
		EnableMDNS:  false,
		EnableDHT:   false,
		EnableNAT:   false,
	})
	if err != nil {
		t.Fatalf("NewHost %s: %v", name, err)
	}
	t.Cleanup(func() { _ = h.Close() })

	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{
		AutoEnsureSelfGroup: false,
	})
	if err != nil {
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}
	t.Cleanup(func() { _ = gm.Close() })

	fts, err := NewLocalFTSIndex(repo)
	if err != nil {
		t.Fatalf("NewLocalFTSIndex %s: %v", name, err)
	}
	router, err := NewUltrapeerRouter(h.Raw(), id, repo, UltrapeerConfig{
		IsUltrapeer: isUltrapeer,
		DefaultTTL:  3,
	})
	if err != nil {
		t.Fatalf("NewUltrapeerRouter %s: %v", name, err)
	}
	t.Cleanup(func() { _ = router.Close() })

	fts.SetFederatedSearcher(router)
	gm.SetCatalogIndexer(fts)
	return h, repo, fts, router, gm
}

func connectHosts(t *testing.T, a, b *control.Host) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	addrs := b.FullAddrs()
	if len(addrs) == 0 {
		t.Fatalf("host %s has no listen addrs", b.PeerID())
	}
	if _, err := a.ConnectMultiaddr(ctx, addrs[0]); err != nil {
		t.Fatalf("connect %s -> %s: %v", a.PeerID(), b.PeerID(), err)
	}
}

func TestUltrapeerDropsZeroTTLQuery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	hostA, _, _, routerA, gmA := setupLoopbackRouterNode(t, "requester", false)
	hostB, _, _, routerB, gmB := setupLoopbackRouterNode(t, "ultrapeer", true)

	if _, err := gmA.EnsurePublicGroup(ctx, "", 0, nil); err != nil {
		t.Fatalf("gmA EnsurePublicGroup: %v", err)
	}
	if _, err := gmB.EnsurePublicGroup(ctx, "", 0, nil); err != nil {
		t.Fatalf("gmB EnsurePublicGroup: %v", err)
	}
	connectHosts(t, hostA, hostB)

	// Publish a matching manifest directly on Ultrapeer B.
	m := makeSignedManifest(t, hostB.Identity(), "Zero TTL Album", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, 0x55, []*pbv1.FileEntry{
		{
			RelativePath: "Miles Davis/So-What.flac",
			SizeBytes:    1024,
			PiecesRoot:   bytes.Repeat([]byte{0x56}, 32),
			MimeType:     "audio/flac",
			Tags:         map[string]string{"artist": "Miles Davis"},
		},
	})
	if _, err := gmB.PublishManifest(ctx, control.PublicGroupID, m); err != nil {
		t.Fatalf("gmB PublishManifest: %v", err)
	}

	// Send query with TTL=0; Ultrapeer B must drop it immediately with zero results.
	resp, err := routerA.SendRawQuery(ctx, hostB.PeerID(), &pbv1.UltrapeerSearchQuery{
		QueryId:      "ttl-zero-query-1",
		GroupId:      control.PublicGroupID,
		Query:        "Miles Davis",
		Tokens:       []string{"miles", "davis"},
		Ttl:          0,
		Limit:        10,
		OriginPeerId: hostA.PeerID().String(),
		IssuedAt:     time.Now().UTC().Unix(),
	})
	if err != nil {
		t.Fatalf("SendRawQuery TTL=0: %v", err)
	}
	if len(resp.GetManifests()) != 0 {
		t.Fatalf("expected 0 manifests for TTL=0 query, got %d", len(resp.GetManifests()))
	}
	if routerB.DroppedZeroTTL() != 1 {
		t.Fatalf("routerB.DroppedZeroTTL() = %d, want 1", routerB.DroppedZeroTTL())
	}
	if routerB.ProcessedQueries() != 0 {
		t.Fatalf("routerB.ProcessedQueries() = %d, want 0", routerB.ProcessedQueries())
	}
}

func TestUltrapeerRejectsTamperedAndUnsignedManifests(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	hostLeaf, _, ftsLeaf, routerLeaf, gmLeaf := setupLoopbackRouterNode(t, "honest-leaf", false)
	hostRogue, _, _, routerRogue, _ := setupLoopbackRouterNode(t, "rogue-peer", true)

	if _, err := gmLeaf.EnsurePublicGroup(ctx, "", 0, nil); err != nil {
		t.Fatalf("gmLeaf EnsurePublicGroup: %v", err)
	}
	connectHosts(t, hostLeaf, hostRogue)
	routerLeaf.AddUltrapeer(hostRogue.PeerID())

	// Replace rogue's /peerpolis/search/1.0.0 handler with a malicious handler returning:
	// 1) An unsigned ContentManifest
	// 2) A signed manifest whose FileEntry was tampered after signing
	// 3) A manifest with mismatched manifest_id
	_ = routerRogue.Close()
	validID, err := ppcrypto.GenerateIdentity("honest-publisher", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity publisher: %v", err)
	}

	unsignedManifest := &pbv1.ContentManifest{
		ManifestId:      "unsigned-fake-id",
		OwnerUserKey:    validID.UserPublicKey(),
		InfoHashV2:      bytes.Repeat([]byte{0x71}, 32),
		PieceLength:     16384,
		Title:           "Unsigned Jazz",
		TotalSizeBytes:  1024,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		Files: []*pbv1.FileEntry{
			{
				RelativePath: "Miles Davis/unsigned.flac",
				SizeBytes:    1024,
				PiecesRoot:   bytes.Repeat([]byte{0x81}, 32),
				MimeType:     "audio/flac",
				Tags:         map[string]string{"artist": "Miles Davis"},
			},
		},
	}

	tamperedManifest := makeSignedManifest(t, validID, "Original Title", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, 0x72, []*pbv1.FileEntry{
		{
			RelativePath: "Miles Davis/tampered.flac",
			SizeBytes:    2048,
			PiecesRoot:   bytes.Repeat([]byte{0x82}, 32),
			MimeType:     "audio/flac",
			Tags:         map[string]string{"artist": "Miles Davis"},
		},
	})
	tamperedManifest.Title = "Tampered Evil Title"

	badIDManifest := makeSignedManifest(t, validID, "Bad ID", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, 0x73, []*pbv1.FileEntry{
		{
			RelativePath: "Miles Davis/bad-id.flac",
			SizeBytes:    2048,
			PiecesRoot:   bytes.Repeat([]byte{0x83}, 32),
			MimeType:     "audio/flac",
			Tags:         map[string]string{"artist": "Miles Davis"},
		},
	})
	badIDManifest.ManifestId = "deadbeef"

	badSigManifest := makeSignedManifest(t, validID, "Bad Sig", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, 0x74, []*pbv1.FileEntry{
		{
			RelativePath: "Miles Davis/bad-sig.flac",
			SizeBytes:    2048,
			PiecesRoot:   bytes.Repeat([]byte{0x84}, 32),
			MimeType:     "audio/flac",
			Tags:         map[string]string{"artist": "Miles Davis"},
		},
	})
	badSigManifest.OwnerSignature[0] ^= 0xFF

	hostRogue.Raw().SetStreamHandler(SearchProtocolID, func(s network.Stream) {
		defer func() { _ = s.Close() }()
		reader := bufio.NewReader(s)
		kind, body, rerr := readRawSearchFrame(reader)
		if rerr != nil || kind != searchFramePlainQuery {
			return
		}
		var q pbv1.UltrapeerSearchQuery
		if err := proto.Unmarshal(body, &q); err != nil {
			return
		}
		resp := &pbv1.UltrapeerSearchResponse{
			QueryId:         q.QueryId,
			GroupId:         q.GroupId,
			ResponderPeerId: hostRogue.PeerID().String(),
			Manifests:       []*pbv1.ContentManifest{unsignedManifest, tamperedManifest, badIDManifest, badSigManifest},
		}
		_ = writeSearchFrame(s, nil, searchFramePlainResp, resp)
	})

	hits, err := ftsLeaf.Query(ctx, SearchRequest{
		Query:    "Miles Davis",
		GroupIDs: []string{control.PublicGroupID},
	})
	if err != nil {
		t.Fatalf("ftsLeaf.Query: %v", err)
	}
	if len(hits) != 0 {
		t.Fatalf("expected 0 hits from rogue peer with tampered/unsigned manifests, got %d: %+v", len(hits), hits)
	}
	if routerLeaf.RejectedManifests() != 4 {
		t.Fatalf("routerLeaf.RejectedManifests() = %d, want 4", routerLeaf.RejectedManifests())
	}
}

type stubFederatedSearcher struct {
	hits []SearchHit
}

func (s *stubFederatedSearcher) SearchGroup(_ context.Context, _ *storage.GroupRecord, _ SearchRequest) ([]SearchHit, error) {
	return s.hits, nil
}

func (s *stubFederatedSearcher) NotifyCatalogUpdated(_ context.Context, _ string) {}

func TestLocalFTSMergeAndDeduplication(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, idx, id := setupSearchTestEnv(t)

	if err := repo.CreateGroup(ctx, storage.GroupRecord{
		GroupID:   control.PublicGroupID,
		Name:      "PeerPolis Public",
		Tier:      pbv1.GroupTier_GROUP_TIER_PUBLIC,
		KeyEpoch:  1,
		CreatedAt: 1000,
	}); err != nil {
		t.Fatalf("CreateGroup public: %v", err)
	}

	localManifest := makeSignedManifest(t, id, "Local Jazz", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, 0x91, []*pbv1.FileEntry{
		{
			RelativePath: "Miles Davis/Kind of Blue/01-So-What.flac",
			SizeBytes:    10000,
			PiecesRoot:   bytes.Repeat([]byte{0x92}, 32),
			MimeType:     "audio/flac",
			Tags:         map[string]string{"artist": "Miles Davis"},
		},
	})
	if err := idx.IndexManifest(ctx, control.PublicGroupID, localManifest); err != nil {
		t.Fatalf("IndexManifest: %v", err)
	}

	// Stub returns a duplicate of the local hit plus a distinct remote hit.
	idx.SetFederatedSearcher(&stubFederatedSearcher{
		hits: []SearchHit{
			{
				GroupID:         control.PublicGroupID,
				GroupName:       "PeerPolis Public",
				ManifestID:      localManifest.ManifestId,
				RelativePath:    "Miles Davis/Kind of Blue/01-So-What.flac",
				FileName:        "01-So-What.flac",
				MimeType:        "audio/flac",
				SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
				Remote:          true,
				SourcePeerID:    peer.ID("remote-dup").String(),
			},
			{
				GroupID:         control.PublicGroupID,
				GroupName:       "PeerPolis Public",
				ManifestID:      "remote-manifest-2",
				RelativePath:    "Miles Davis/Bitches Brew/01-Pharaohs-Dance.flac",
				FileName:        "01-Pharaohs-Dance.flac",
				MimeType:        "audio/flac",
				SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
				Remote:          true,
				SourcePeerID:    "remote-peer-2",
			},
		},
	})

	hits, err := idx.Query(ctx, SearchRequest{
		Query:    "Miles Davis",
		GroupIDs: []string{control.PublicGroupID},
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("Query merged: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("merged hits len = %d, want 2 (deduplicated)", len(hits))
	}
	if hits[0].Remote {
		t.Fatalf("expected local hit to take precedence over duplicate remote hit: %+v", hits[0])
	}
	if !hits[1].Remote || hits[1].ManifestID != "remote-manifest-2" {
		t.Fatalf("expected second hit to be remote-manifest-2, got %+v", hits[1])
	}
}
